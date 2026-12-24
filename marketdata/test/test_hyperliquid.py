"""Hyperliquid border (formats) and core (decisions). Payloads captured live 2026-10-26."""

import json
from decimal import Decimal

import pytest

from market_data_collector import hyperliquid as hl
from market_data_collector.core import make_record
from market_data_collector.events import BookSnapshot
from market_data_collector.hyperliquid_core import HyperliquidCore
from market_data_collector.instruments import InstrumentError
from market_data_collector.orderbook import diff_snapshots
from market_data_collector.parsing import MessageParseError
from market_data_collector.storage import NS_PER_HOUR

T0 = 493_000 * NS_PER_HOUR
META = {"universe": [{"szDecimals": 5, "name": "BTC"}, {"szDecimals": 4, "name": "ETH"}]}
BTC = hl.parse_instrument(META, "BTC")


def lvl(px, sz, n=1):
    return {"px": px, "sz": sz, "n": n}


def l2(bids, asks, time=1793028055917, coin="BTC"):
    return {"coin": coin, "time": time, "levels": [bids, asks]}


# --- border ---


def test_instrument_grid_from_sz_decimals():
    assert (BTC.tick_size, BTC.step_size) == (Decimal("0.1"), Decimal("0.00001"))
    eth = hl.parse_instrument(META, "ETH")
    assert (eth.tick_size, eth.step_size) == (Decimal("0.01"), Decimal("0.0001"))


def test_unknown_coin_is_an_instrument_error():
    with pytest.raises(InstrumentError):
        hl.parse_instrument(META, "DOGE")


def test_integer_price_beyond_five_significant_figures_is_on_the_grid():
    assert BTC.to_ticks("123456") == 1234560  # "integer prices are always allowed"


def test_subscriptions_put_fast_l2book_on_its_own_connection():
    subs = hl.subscriptions(["BTC"], ["depth", "bbo", "trades", "funding"])
    fast = [json.loads(s)["subscription"] for s in subs["fast"]]
    main = [json.loads(s)["subscription"] for s in subs["main"]]
    assert fast == [{"type": "l2Book", "coin": "BTC", "fast": True}]
    assert [s["type"] for s in main] == ["l2Book", "bbo", "trades", "activeAssetCtx"]


def test_subscriptions_without_depth_open_one_connection():
    assert list(hl.subscriptions(["BTC"], ["trades"])) == ["main"]


@pytest.mark.parametrize(
    ("conn", "book"), [("main", "top20"), ("fast", "top5")]
)  # fmt: skip
def test_unwrap_names_the_book_by_connection(conn, book):
    payload = {"channel": "l2Book", "data": l2([], [])}
    assert hl.unwrap(payload, conn)[:2] == (book, "BTC")


@pytest.mark.parametrize(
    "payload",
    [{"channel": "pong"}, {"channel": "subscriptionResponse", "data": {"method": "subscribe"}}],
)
def test_control_messages_are_recognised(payload):
    assert hl.unwrap(payload, "main")[0] == "control"


def test_unknown_channel_raises():
    with pytest.raises(MessageParseError):
        hl.unwrap({"channel": "candle", "data": {}}, "main")


def test_l2book_levels_and_order_counts():
    snap = hl.parse_l2book(
        l2([lvl("80632.0", "5.35395", 16)], [lvl("80633.0", "0.5", 4)]), BTC, 1, 2
    )
    assert snap.bids == ((806320, 535395),)
    assert snap.asks == ((806330, 50000),)
    assert (snap.bid_orders, snap.ask_orders) == ((16,), (4,))
    assert snap.exch_event_ts_ms == 1793028055917
    assert snap.last_update_id is None


def test_bbo_side_may_be_empty():
    tob = hl.parse_bbo(
        {"coin": "BTC", "time": 5, "bbo": [None, lvl("80693.0", "1", 25)]}, BTC, 1, 2
    )
    assert tob.bid is None
    assert (tob.ask, tob.ask_orders) == ((806930, 100000), 25)


def test_trade_side_b_is_a_taker_buy():
    raw = {"coin": "BTC", "side": "B", "px": "80636.0", "sz": "0.22", "time": 7, "tid": 11}
    (trade,) = hl.parse_trades([raw], BTC, 1, 2)
    assert (trade.aggressor, trade.price_ticks, trade.qty_steps, trade.trade_id) == (
        1,
        806360,
        22000,
        11,
    )
    (sell,) = hl.parse_trades([{**raw, "side": "A"}], BTC, 1, 2)
    assert sell.aggressor == -1


def test_asset_ctx_exact_decimals():
    ctx = {
        "funding": "0.0000125", "openInterest": "42379.79808", "prevDayPx": "80542.0",
        "dayNtlVlm": "2240926284.8482489586", "premium": "-0.0002107874",
        "oraclePx": "80650.0", "markPx": "80619.0", "midPx": "80632.5",
    }  # fmt: skip
    funding = hl.parse_asset_ctx({"coin": "BTC", "ctx": ctx}, "BTC", 1, 2)
    assert funding.funding_rate == Decimal("0.0000125")
    assert funding.premium == Decimal("-0.0002107874")
    assert funding.index_px == Decimal("80650.0")
    assert funding.exch_event_ts_ms is None


# --- snapshot diff ---


def snap(bids, asks, bid_n=None, ask_n=None):
    bid_n = bid_n or tuple(1 for _ in bids)
    ask_n = ask_n or tuple(1 for _ in asks)
    return BookSnapshot(
        "BTC", None, 0, tuple(bids), tuple(asks), bid_orders=bid_n, ask_orders=ask_n
    )


def test_diff_reports_changes_and_removals_best_first():
    old = snap([(100, 5), (99, 1)], [(101, 2)])
    new = snap([(100, 6), (98, 3)], [(101, 2)])
    bids, asks, bid_orders, _ = diff_snapshots(old, new)
    assert bids == ((100, 6), (99, 0), (98, 3))
    assert bid_orders == (1, 0, 1)
    assert asks == ()


def test_diff_detects_order_count_change_at_same_size():
    old = snap([(100, 5)], [], bid_n=(3,))
    new = snap([(100, 5)], [], bid_n=(4,))
    assert diff_snapshots(old, new)[0] == ((100, 5),)


# --- core ---


class Collect:
    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        return lambda *args: self.calls.append((name, args))

    def of(self, name):
        return [args for call, args in self.calls if call == name]


def ws(payload, conn="main", ts=T0):
    return make_record("ws", ts, ts, json.dumps(payload), conn=conn)


def started(coins=("BTC",)):
    sink = Collect()
    core = HyperliquidCore(list(coins), sink)
    core.on_record(make_record("start", T0, None, "{}"))
    (req,) = core.on_record(make_record("connect", T0, None, "{}"))
    payload = json.dumps(hl.instrument_payload(META, "BTC"))
    core.on_record(make_record("instrument", T0, None, payload, symbol="BTC", epoch=req.epoch))
    return core, sink


def book_msg(bids, asks, time, conn="main"):
    return ws({"channel": "l2Book", "data": l2(bids, asks, time)}, conn=conn)


def test_first_snapshot_starts_the_book_then_deltas():
    core, sink = started()
    core.on_record(book_msg([lvl("100.0", "1")], [lvl("101.0", "1")], 1_000))
    core.on_record(book_msg([lvl("100.0", "2")], [lvl("101.0", "1")], 2_000))
    ((first, _, book),) = sink.of("depth_snapshot")
    assert book == "top20" and first.bids == ((1000, 100000),)
    ((delta, _, _),) = sink.of("depth_delta")
    assert delta.bids == ((1000, 200000),) and delta.asks == ()
    assert core.live_books() == [("BTC", "top20")]


def test_fast_and_slow_books_are_separate():
    core, sink = started()
    core.on_record(book_msg([lvl("100.0", "1")], [], 1_000, conn="fast"))
    core.on_record(book_msg([lvl("100.0", "1")], [], 1_000, conn="main"))
    assert [args[2] for args in sink.of("depth_snapshot")] == ["top5", "top20"]


def test_time_gap_writes_stale_status_but_keeps_the_book():
    core, sink = started()
    core.on_record(book_msg([lvl("100.0", "1")], [], 1_000, conn="fast"))
    core.on_record(book_msg([lvl("100.0", "2")], [], 10_000, conn="fast"))
    states = [s.state for (s,) in sink.of("status")]
    assert states[-1] == "stale"
    assert len(sink.of("depth_delta")) == 1


def test_normal_top20_pace_is_not_stale():
    core, sink = started()
    core.on_record(book_msg([lvl("100.0", "1")], [], 1_000))
    core.on_record(book_msg([lvl("100.0", "2")], [], 1_000 + 18_600))  # measured 2026-12-24
    assert "stale" not in [s.state for (s,) in sink.of("status")]


def test_repeated_snapshot_writes_nothing_and_a_late_one_is_kept_as_received():
    # No sequence numbers: a duplicate changes nothing, and the book is always the last
    # snapshot received, even if its exchange time is older.
    core, sink = started()
    core.on_record(book_msg([lvl("100.0", "1")], [], 2_000))
    core.on_record(book_msg([lvl("100.0", "1")], [], 2_000))
    assert sink.of("depth_delta") == []
    core.on_record(book_msg([lvl("100.0", "7")], [], 1_000))
    ((delta, _, _),) = sink.of("depth_delta")
    assert delta.bids == ((1000, 700000),)


def test_first_snapshot_of_a_new_hour_is_written_whole():
    core, sink = started()
    core.on_record(book_msg([lvl("100.0", "1")], [], 1_000))
    core.on_record(
        ws({"channel": "l2Book", "data": l2([lvl("100.0", "1")], [], 2_000)}, ts=T0 + NS_PER_HOUR)
    )
    assert len(sink.of("depth_snapshot")) == 2
    assert sink.of("depth_delta") == []


def test_first_trades_message_after_subscribing_is_skipped():
    core, sink = started()
    trade = {"coin": "BTC", "side": "B", "px": "100.0", "sz": "1", "time": 1, "tid": 1}
    core.on_record(ws({"channel": "trades", "data": [trade]}))  # backfill
    core.on_record(ws({"channel": "trades", "data": [trade, {**trade, "tid": 2}]}))
    assert [t[0].trade_id for t in sink.of("trade")] == [1, 2]
    core.on_record(make_record("connect", T0, None, "{}"))
    core.on_record(ws({"channel": "trades", "data": [trade]}))  # backfill after reconnect
    assert len(sink.of("trade")) == 2


def test_crossed_feed_is_recorded_not_fatal():
    core, sink = started()
    core.on_record(book_msg([lvl("101.0", "1")], [lvl("100.0", "1")], 1_000))
    assert "crossed_feed" in [s.state for (s,) in sink.of("status")]


def test_off_grid_price_takes_the_coin_down():
    core, _ = started()
    core.on_record(book_msg([lvl("100.0", "1")], [], 1_000))
    (req,) = core.on_record(book_msg([lvl("100.05", "1")], [], 2_000))
    assert (req.kind, req.failures) == ("instrument", 1)
    assert core.live_books() == []


def test_disconnect_takes_books_down():
    core, sink = started()
    core.on_record(book_msg([lvl("100.0", "1")], [], 1_000))
    core.on_record(make_record("disconnect", T0, None, "StreamStaleError"))
    assert core.live_books() == []
    assert [s.state for (s,) in sink.of("status")][-1] == "down"
