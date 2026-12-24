"""validate.py on synthetic tables written with the real storage layer."""

from datetime import date
from decimal import Decimal

import pytest

from market_data_collector import validate as v
from market_data_collector.events import CheckResult, DepthUpdate, Status, Trade
from market_data_collector.instruments import Instrument
from market_data_collector.storage import Tables

BTC = Instrument("BTCUSDT", Decimal("0.10"), Decimal("0.001"))
DAY = date(2026, 10, 26)
START, END = v.day_bounds(DAY)
S = v.NS_PER_S


def depth(ts, u):
    return DepthUpdate("BTCUSDT", u, u, u - 1, ts // 1_000_000 - 50, 0, ts, 0, ((1, 1),), ())


def write_day(tmp_path, statuses, depth_times=(), trades=(), checks=()):
    tables = Tables(tmp_path, "binance_usdm", "RUN")
    for ts, state, reason in statuses:
        tables.status(Status("BTCUSDT", "full", ts, state, reason))
    for u, ts in enumerate(depth_times, start=1):
        tables.depth_update(depth(ts, u), BTC, "full")
    for trade_id, ts in trades:
        tables.trade(Trade("BTCUSDT", trade_id, 0, ts, 0, 1, 1, 1), BTC)
    for ts, mismatches in checks:
        tables.check(CheckResult("BTCUSDT", "full", ts, 1, 1, 20, 0, mismatches))
    tables.close()
    return v.report(tmp_path, "binance_usdm", DAY)


def test_full_day_live_passes(tmp_path):
    result = write_day(
        tmp_path,
        [(START - S, "live", "snapshot 1")],  # went live the day before
        depth_times=range(START, END, 5 * S),
    )
    (book,) = result["books"]
    # No closing status row: live is counted until the last depth row + 1 s (conservative).
    assert book["live_seconds"] == 86_400 - 5 + 1
    assert book["duplicate_update_ids"] == 0
    assert book["latency_ms"]["p50"] == 50
    assert result["passed"]


def test_gap_resync_counts_and_latency(tmp_path):
    result = write_day(
        tmp_path,
        [
            (START, "live", "snapshot 1"),
            (START + 3600 * S, "down", "depth: OrderBookGapError: expected pu=1"),
            (START + 3600 * S + 2 * S, "buffering", "tick 0.10"),
            (START + 3600 * S + 3 * S, "live", "snapshot 2"),
        ],
        depth_times=range(START, END, 10 * S),
    )
    (book,) = result["books"]
    assert book["resyncs"] == {"OrderBookGapError": 1}
    assert book["resync_latency_s"]["p50"] == 3.0
    # 3 s resyncing, and the last 9 s after the last depth row (+1 s) are not counted.
    assert book["live_seconds"] == 86_400 - 3 - 9


def test_killed_process_counts_only_until_its_last_data(tmp_path):
    # Live at 00:00, data until 06:00, then the process died (no closing row) and a new
    # run started at 12:00.
    result = write_day(
        tmp_path,
        [(START, "live", "snapshot 1"), (START + 43_200 * S, "down", "start")],
        depth_times=range(START, START + 21_600 * S, 60 * S),
    )
    (book,) = result["books"]
    assert book["live_seconds"] == pytest.approx(21_600 - 60 + 1, abs=1)
    assert not result["passed"]


def test_silence_while_live_is_reported(tmp_path):
    times = [*range(START, START + 100 * S, S), *range(START + 200 * S, END, S)]
    result = write_day(tmp_path, [(START, "live", "snapshot 1")], depth_times=times)
    (book,) = result["books"]
    assert book["silences"] == 1
    assert book["longest_silence_s"] == pytest.approx(101, abs=0.1)


def test_trade_id_jumps_and_check_mismatch_fail_the_report(tmp_path):
    result = write_day(
        tmp_path,
        [(START, "live", "snapshot 1")],
        depth_times=range(START, END, 60 * S),
        trades=[(1, START + S), (2, START + 2 * S), (5, START + 3 * S)],
        checks=[(START + 10 * S, 0), (START + 20 * S, 2)],
    )
    (symbol,) = result["symbols"]
    assert (symbol["trade_id_jumps"], symbol["missed_trade_ids"]) == (1, 2)
    assert (symbol["checks"], symbol["check_mismatches"]) == (2, 2)
    assert result["failures"] == ["BTCUSDT: 2 REST-consistency mismatches"]
    assert "FAIL" in v.render(result)


def test_empty_data_dir_reports_nothing(tmp_path):
    result = v.report(tmp_path, "binance_usdm", DAY)
    assert result["books"] == [] and result["passed"]
