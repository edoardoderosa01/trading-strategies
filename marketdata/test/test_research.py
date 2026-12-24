"""research.py on synthetic tables written with the real storage layer."""

import math
from decimal import Decimal

import pandas as pd
import pytest

from market_data_collector import research as r
from market_data_collector.events import BookSnapshot, DepthUpdate, Status, TopOfBook, Trade
from market_data_collector.instruments import Instrument
from market_data_collector.storage import NS_PER_HOUR, Tables

BTC = Instrument("BTCUSDT", Decimal("0.10"), Decimal("0.001"))
T0 = 493_000 * NS_PER_HOUR  # 2026-03-29 16:00 UTC
S = 1_000_000_000


def update(ts, u, bids=(), asks=()):
    return DepthUpdate("BTCUSDT", u, u, u - 1, 0, 0, ts, 0, tuple(bids), tuple(asks))


@pytest.fixture
def root(tmp_path):
    tables = Tables(tmp_path, "binance_usdm", "RUN")
    snap = BookSnapshot("BTCUSDT", 10, T0 + S, ((1000, 1000), (999, 2000)), ((1001, 500),))
    tables.depth_snapshot(snap, BTC, "full")
    tables.status(Status("BTCUSDT", "full", T0 + S, "live", "snapshot 10"))
    tables.depth_update(update(T0 + 3 * S, 11, bids=[(1000, 0)]), BTC, "full")  # best bid leaves
    tables.depth_update(update(T0 + 5 * S + 1, 12, asks=[(1001, 700)]), BTC, "full")
    tables.status(Status("BTCUSDT", "full", T0 + 7 * S, "down", "OrderBookGapError"))
    later = BookSnapshot("BTCUSDT", 50, T0 + 9 * S, ((990, 1000),), ((995, 1000),))
    tables.depth_snapshot(later, BTC, "full")
    tables.status(Status("BTCUSDT", "full", T0 + 9 * S, "live", "snapshot 50"))
    tables.trade(Trade("BTCUSDT", 1, 0, T0 + 2 * S, 0, 1000, 250, -1), BTC)
    tables.top_of_book(TopOfBook("BTCUSDT", T0 + 2 * S, 0, (1000, 1000), (1001, 500)), BTC)
    tables.close()
    return tmp_path


def test_book_frames_sample_as_of_receive_time(root):
    book = r.book_frames(root, "binance_usdm", "BTCUSDT", "full", T0, T0 + 11 * S, "1s", 2)
    at = {int((t.value - T0) / S): row for t, row in book.iterrows()}
    assert math.isnan(at[0]["mid"])  # before the first snapshot
    assert (at[1]["bid_px_1"], at[1]["bid_qty_1"]) == pytest.approx((100.0, 1.0))
    assert at[1]["bid_px_2"] == pytest.approx(99.9)
    assert at[3]["bid_px_1"] == pytest.approx(99.9)  # update received exactly at t counts
    assert at[5]["ask_qty_1"] == pytest.approx(0.5)  # received 1 ns after t: not yet
    assert at[6]["ask_qty_1"] == pytest.approx(0.7)
    assert math.isnan(at[7]["mid"]) and math.isnan(at[8]["mid"])  # down until next snapshot
    assert at[9]["mid"] == pytest.approx(99.25)
    assert at[10]["spread"] == pytest.approx(0.5)


def test_a_tick_size_change_inside_the_window_keeps_every_price_right(tmp_path):
    finer = Instrument("BTCUSDT", Decimal("0.01"), Decimal("0.0001"))
    tables = Tables(tmp_path, "binance_usdm", "RUN")
    before = BookSnapshot("BTCUSDT", 10, T0 + S, ((1000, 1000),), ((1001, 500),))
    tables.depth_snapshot(before, BTC, "full")
    tables.trade(Trade("BTCUSDT", 1, 0, T0 + S, 0, 1000, 250, 1), BTC)
    tables.status(Status("BTCUSDT", "full", T0 + 3 * S, "down", "InstrumentError"))
    after = BookSnapshot("BTCUSDT", 20, T0 + 4 * S, ((10003, 20000),), ((10005, 5000),))
    tables.depth_snapshot(after, finer, "full")
    tables.trade(Trade("BTCUSDT", 2, 0, T0 + 5 * S, 0, 10003, 2500, 1), finer)
    tables.close()

    book = r.book_frames(tmp_path, "binance_usdm", "BTCUSDT", "full", T0, T0 + 6 * S, "1s", 1)
    columns = ["bid_px_1", "bid_qty_1", "ask_px_1"]
    assert book[columns].iloc[2].tolist() == pytest.approx([100.0, 1.0, 100.1])
    assert math.isnan(book["mid"].iloc[3])
    assert book[columns].iloc[5].tolist() == pytest.approx([100.03, 2.0, 100.05])
    trades = r.trades(tmp_path, "binance_usdm", "BTCUSDT", T0, T0 + 6 * S)
    assert trades["price"].tolist() == pytest.approx([100.0, 100.03])
    assert trades["qty"].tolist() == pytest.approx([0.25, 0.25])


def test_trades_and_bbo_have_float_prices_and_receive_time(root):
    trades = r.trades(root, "binance_usdm", "BTCUSDT", T0, T0 + 10 * S)
    assert trades[["price", "qty", "signed_qty"]].iloc[0].tolist() == pytest.approx(
        [100, 0.25, -0.25]
    )
    assert trades["time"].iloc[0] == pd.Timestamp(T0 + 2 * S, tz="UTC")
    bbo = r.bbo(root, "binance_usdm", "BTCUSDT", T0, T0 + 10 * S)
    assert bbo[["mid", "spread"]].iloc[0].tolist() == pytest.approx([100.05, 0.1])


def test_scan_filters_by_receive_time(root):
    assert len(r.scan(root, "trades", "binance_usdm", "BTCUSDT", T0, T0 + 2 * S)) == 0
    assert len(r.scan(root, "trades", "binance_usdm", "BTCUSDT", T0, T0 + 2 * S + 1)) == 1


def test_asof_join_never_uses_later_rows():
    grid = pd.DataFrame({"time": pd.to_datetime([1, 5, 10], unit="s", utc=True)})
    right = pd.DataFrame({"time": pd.to_datetime([2, 5, 11], unit="s", utc=True), "x": [1, 2, 3]})
    joined = r.asof(grid, right)
    assert joined["x"].tolist()[1:] == [2, 2]
    assert math.isnan(joined["x"].iloc[0])


def test_to_ns_accepts_strings_and_assumes_utc():
    assert r.to_ns("2026-03-29 16:00") == T0
    assert r.to_ns(pd.Timestamp("2026-03-29 18:00", tz="Europe/Rome")) == T0
