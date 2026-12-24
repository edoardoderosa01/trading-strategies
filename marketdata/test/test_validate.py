"""validate.py on synthetic tables written with the real storage layer."""

import json
from datetime import date
from decimal import Decimal

import pytest

from market_data_collector import storage
from market_data_collector import validate as v
from market_data_collector.core import make_record
from market_data_collector.events import CheckResult, DepthUpdate, Status, Trade
from market_data_collector.instruments import Instrument
from market_data_collector.storage import RawArchive, Tables

BTC = Instrument("BTCUSDT", Decimal("0.10"), Decimal("0.001"))
DAY = date(2026, 10, 26)
START, END = v.day_bounds(DAY)
S = v.NS_PER_S


def depth(ts, u):
    return DepthUpdate("BTCUSDT", u, u, u - 1, ts // 1_000_000 - 50, 0, ts, 0, ((1, 1),), ())


def write_start(tmp_path, ts, streams, also_at=(), run_id="RUN"):
    """The raw side of a run: its "start" record, and a record at each time in also_at."""
    raw = RawArchive(tmp_path, "binance_usdm", run_id)
    start = {"symbols": ["BTCUSDT"], "streams": list(streams)}
    raw.write(make_record("start", ts, None, json.dumps(start)))
    for later in also_at:
        raw.write(make_record("ws", later, 0, "{}"))
    raw.close()


def write_day(tmp_path, statuses, depth_times=(), trades=(), checks=(), streams=("depth",)):
    write_start(tmp_path, START, streams)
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
    assert result["failures"] == [
        "BTCUSDT: 2 trades missed while live",
        "BTCUSDT: 2 REST-consistency mismatches",
    ]
    assert "FAIL" in v.render(result)


def test_trades_missed_during_a_disconnect_do_not_fail(tmp_path):
    result = write_day(
        tmp_path,
        [
            (START, "live", "snapshot 1"),
            (START + 10 * S, "down", "disconnect: shutdown"),
            (START + 13 * S, "live", "snapshot 2"),
        ],
        depth_times=range(START, END, 60 * S),
        trades=[(1, START + 9 * S), (5, START + 14 * S)],
    )
    (symbol,) = result["symbols"]
    assert (symbol["missed_trade_ids"], symbol["missed_while_live"]) == (3, 0)
    assert result["passed"]


def test_a_day_without_data_fails(tmp_path):
    result = v.report(tmp_path, "binance_usdm", DAY)
    assert result["books"] == [] and not result["passed"]
    assert "no raw data" in result["failures"][0]


def test_a_requested_stream_without_data_fails(tmp_path):
    result = write_day(
        tmp_path,
        [(START, "live", "snapshot 1")],
        depth_times=range(START, END, 5 * S),
        trades=[(1, START + S)],
        streams=("depth", "trades", "funding"),
    )
    assert result["failures"] == ["BTCUSDT: no funding data"]


def test_books_are_not_judged_when_depth_was_not_requested(tmp_path):
    result = write_day(
        tmp_path, [(START, "down", "start")], trades=[(1, START + S)], streams=("trades",)
    )
    assert result["books"] == [] and result["passed"]


def test_state_is_known_when_the_run_started_days_before(tmp_path):
    # The only status rows are 3 days old: nothing changed since.
    live_since = START - 3 * v.DAY_NS
    write_start(tmp_path, live_since, ["depth"], also_at=[START + S])
    tables = Tables(tmp_path, "binance_usdm", "RUN")
    tables.status(Status("BTCUSDT", "full", live_since, "live", "snapshot 1"))
    for u, ts in enumerate(range(START, END, 5 * S), start=1):
        tables.depth_update(depth(ts, u), BTC, "full")
    tables.close()
    result = v.report(tmp_path, "binance_usdm", DAY)
    assert result["passed"], result["failures"]


def test_messages_split_across_row_groups_are_counted_once(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "PARQUET_ROW_GROUP_ROWS", 4)
    monkeypatch.setattr(v, "READ_ROWS", 3)
    tables = Tables(tmp_path, "binance_usdm", "RUN")
    for u in range(1, 21):  # 5 rows per message: batches cut through messages
        ts = START + u * S
        levels = tuple((price, 1) for price in range(1, 6))
        event = DepthUpdate("BTCUSDT", u, u, u - 1, ts // 1_000_000 - u, 0, ts, 0, levels, ())
        tables.depth_update(event, BTC, "full")
    tables.close()
    paths = v.table_files(tmp_path, "depth", "binance_usdm", DAY)[("BTCUSDT", "full")]
    messages = v.depth_messages(paths, START, END)
    assert messages.final_update_id.tolist() == list(range(1, 21))
    histogram = v.LatencyHistogram()
    histogram.add(messages.recv_ts_ns, messages.exch_event_ts_ms)
    assert histogram.percentiles() == {"p50": 10, "p99": 20, "max": 20}
