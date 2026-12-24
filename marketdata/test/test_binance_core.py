"""
The Binance venue core as a pure state machine: records in, table rows and REST requests out.
No network and no event loop: this is exactly what replay runs.
"""

import json

import pytest

from market_data_collector.binance_core import SNAPSHOT_MAX_TRIES, BinanceCore
from market_data_collector.core import Request, make_record
from market_data_collector.orderbook import CrossedBookError
from market_data_collector.parsing import MessageParseError
from market_data_collector.storage import NS_PER_HOUR

T0 = 493_000 * NS_PER_HOUR


def info(symbol, tick="0.10"):
    return {
        "symbols": [
            {
                "symbol": symbol,
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": tick},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001"},
                ],
            }
        ]
    }


class Collect:
    """A Sink that remembers what it was given."""

    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        return lambda *args: self.calls.append((name, args))

    def of(self, name):
        return [args for call, args in self.calls if call == name]

    def states(self, symbol):
        return [s.state for (s,) in self.of("status") if s.symbol == symbol]


def ws(data, ts=T0):
    stream = f"{data['s'].lower()}@{data['e']}"
    return make_record("ws", ts, ts, json.dumps({"stream": stream, "data": data}), conn="public")


def depth(symbol, first, final, prev, bids=(), asks=(), ts=T0):
    data = {
        "e": "depthUpdate", "E": 1, "T": 1, "s": symbol,
        "U": first, "u": final, "pu": prev,
        "b": [list(level) for level in bids], "a": [list(level) for level in asks],
    }  # fmt: skip
    return ws(data, ts)


def rest(kind, symbol, epoch, payload, ts=T0):
    return make_record(kind, ts, None, json.dumps(payload), symbol=symbol, epoch=epoch)


def snapshot(last_id, bids=(("99.0", "1"),), asks=(("100.0", "1"),)):
    return {
        "lastUpdateId": last_id,
        "bids": [list(b) for b in bids],
        "asks": [list(a) for a in asks],
    }


def start(symbols=("BTCUSDT", "ETHUSDT")):
    sink = Collect()
    core = BinanceCore(list(symbols), sink)
    core.on_record(make_record("start", T0, None, "{}"))
    requests = core.on_record(make_record("connect", T0, None, "{}"))
    return core, sink, {r.symbol: r for r in requests}


def go_live(core, symbol, requests, last_id=10, first=(9, 11, 8)):
    """instrument -> first event -> aligned snapshot; returns the snapshot request."""
    epoch = requests[symbol].epoch
    assert core.on_record(rest("instrument", symbol, epoch, info(symbol))) == []
    (snap_req,) = core.on_record(depth(symbol, *first))
    assert snap_req == Request("snapshot", symbol, epoch)
    assert core.on_record(rest("snapshot", symbol, epoch, snapshot(last_id))) == []
    return snap_req


def test_connect_requests_an_instrument_per_symbol():
    _, sink, requests = start()
    assert sorted(requests) == ["BTCUSDT", "ETHUSDT"]
    assert all(r.kind == "instrument" and r.failures == 0 for r in requests.values())
    assert sink.states("BTCUSDT") == ["down"]


def test_sync_goes_live_and_applies_the_first_event():
    core, sink, requests = start()
    go_live(core, "BTCUSDT", requests)
    assert sink.states("BTCUSDT") == ["down", "buffering", "live"]
    assert len(sink.of("depth_snapshot")) == 1
    (update,) = sink.of("depth_update")
    assert update[0].final_update_id == 11
    assert core.live_books() == [("BTCUSDT", "full")]


def test_old_buffered_events_are_dropped_not_recorded():
    core, sink, requests = start()
    epoch = requests["BTCUSDT"].epoch
    core.on_record(rest("instrument", "BTCUSDT", epoch, info("BTCUSDT")))
    core.on_record(depth("BTCUSDT", 1, 5, 0))  # older than the snapshot
    core.on_record(depth("BTCUSDT", 6, 12, 5))  # covers lastUpdateId 10
    core.on_record(rest("snapshot", "BTCUSDT", epoch, snapshot(10)))
    assert [u[0].final_update_id for u in sink.of("depth_update")] == [12]


def test_snapshot_older_than_stream_is_refetched_then_gives_up():
    core, sink, requests = start()
    epoch = requests["BTCUSDT"].epoch
    core.on_record(rest("instrument", "BTCUSDT", epoch, info("BTCUSDT")))
    core.on_record(depth("BTCUSDT", 50, 55, 49))
    for _ in range(SNAPSHOT_MAX_TRIES - 1):
        (req,) = core.on_record(rest("snapshot", "BTCUSDT", epoch, snapshot(40)))
        assert req.kind == "snapshot" and req.retry
    (req,) = core.on_record(rest("snapshot", "BTCUSDT", epoch, snapshot(40)))
    assert req.kind == "instrument" and req.failures == 1
    assert sink.states("BTCUSDT")[-1] == "down"


def test_gap_resyncs_only_that_symbol():
    core, sink, requests = start()
    go_live(core, "BTCUSDT", requests)
    go_live(core, "ETHUSDT", requests)
    (req,) = core.on_record(depth("BTCUSDT", 12, 13, 99))  # pu does not chain
    assert req == Request("instrument", "BTCUSDT", req.epoch, failures=1)
    assert sink.states("BTCUSDT")[-1] == "down"
    core.on_record(depth("ETHUSDT", 12, 13, 11))  # ETH keeps going
    assert core.live_books() == [("ETHUSDT", "full")]
    assert sink.of("depth_update")[-1][0].symbol == "ETHUSDT"


def test_response_from_a_dead_attempt_is_ignored():
    core, sink, requests = start()
    old_epoch = requests["BTCUSDT"].epoch
    core.on_record(rest("instrument", "BTCUSDT", old_epoch, info("BTCUSDT")))
    core.on_record(depth("BTCUSDT", 9, 11, 8))
    core.on_record(depth("BTCUSDT", 1, 2, 99, bids=[("abc", "1")]))  # malformed: goes down
    assert core.on_record(rest("snapshot", "BTCUSDT", old_epoch, snapshot(10))) == []
    assert sink.of("depth_snapshot") == []


def test_trades_bbo_and_funding_are_recorded_independently_of_depth_sync():
    core, sink, requests = start(["BTCUSDT"])
    mark = {"e": "markPriceUpdate", "E": 1, "s": "BTCUSDT", "p": "1.5", "i": "1.4", "r": "0"}
    mark["T"] = 2
    core.on_record(ws(mark))  # no instrument needed
    trade = {
        "e": "aggTrade", "E": 1, "a": 7, "s": "BTCUSDT", "p": "100.0", "q": "1",
        "f": 1, "l": 1, "T": 1, "m": True,
    }  # fmt: skip
    core.on_record(ws(trade))  # before any instrument: raw only
    assert sink.of("trade") == []
    core.on_record(rest("instrument", "BTCUSDT", requests["BTCUSDT"].epoch, info("BTCUSDT")))
    core.on_record(ws(trade))  # depth is only buffering, trades are recorded anyway
    ticker = {
        "e": "bookTicker", "u": 5, "s": "BTCUSDT", "b": "99.0", "B": "1", "a": "100.0",
        "A": "2", "T": 1, "E": 1,
    }  # fmt: skip
    core.on_record(ws(ticker))
    assert len(sink.of("funding")) == 1
    assert [t[0].trade_id for t in sink.of("trade")] == [7]
    assert sink.of("top_of_book")[0][0].ask == (1000, 2000)
    assert core.counts[("BTCUSDT", "trades")] == 2


def test_off_grid_trade_takes_the_book_down_to_refresh_the_instrument():
    core, sink, requests = start(["BTCUSDT"])
    go_live(core, "BTCUSDT", requests)
    trade = {
        "e": "aggTrade", "E": 1, "a": 7, "s": "BTCUSDT", "p": "100.05", "q": "1",
        "f": 1, "l": 1, "T": 1, "m": True,
    }  # fmt: skip
    (req,) = core.on_record(ws(trade))
    assert req.kind == "instrument"
    assert sink.states("BTCUSDT")[-1] == "down"


@pytest.mark.parametrize(
    "text", ["not json", '{"result": null, "id": 1}', '{"data": {"e": "aggTrade", "s": "XRPUSDT"}}']
)
def test_unroutable_message_escapes_as_connection_error(text):
    core, _, _ = start()
    with pytest.raises(MessageParseError):
        core.on_record(make_record("ws", T0, T0, text, conn="public"))


def test_disconnect_takes_every_live_book_down():
    core, sink, requests = start()
    go_live(core, "BTCUSDT", requests)
    core.on_record(make_record("disconnect", T0, None, "StreamStaleError"))
    assert core.live_books() == []
    assert sink.states("BTCUSDT")[-1] == "down"


def test_crossed_book_is_fatal():
    core, _, requests = start(["BTCUSDT"])
    go_live(core, "BTCUSDT", requests)
    with pytest.raises(CrossedBookError):
        core.on_record(depth("BTCUSDT", 12, 13, 11, bids=[("100.0", "1")]))


def test_rest_check_runs_when_the_book_catches_up():
    core, sink, requests = start(["BTCUSDT"])
    go_live(core, "BTCUSDT", requests)  # book at update id 11
    (check_req,) = core.check_requests()
    assert check_req == Request("check", "BTCUSDT", requests["BTCUSDT"].epoch)
    core.on_record(rest("check", "BTCUSDT", check_req.epoch, snapshot(12)))
    assert sink.of("check") == []  # REST is ahead of the stream: wait
    core.on_record(depth("BTCUSDT", 12, 12, 11))
    (check,) = (args[0] for args in sink.of("check"))
    assert (check.snapshot_update_id, check.book_update_id, check.mismatches) == (12, 12, 0)
    assert check.levels_compared == 2


def test_checkpoint_written_when_the_hour_changes():
    core, sink, requests = start(["BTCUSDT"])
    go_live(core, "BTCUSDT", requests)
    core.on_record(depth("BTCUSDT", 12, 12, 11, ts=T0 + NS_PER_HOUR))
    snapshots = [args[0] for args in sink.of("depth_snapshot")]
    assert len(snapshots) == 2
    assert snapshots[1].last_update_id == 11  # the book as it was before the new event
    assert snapshots[1].recv_ts_ns == T0 + NS_PER_HOUR


CHAIN = [(12 + 2 * i, 13 + 2 * i, 11 + 2 * i) for i in range(5)]  # (U, u, pu) after u=11


def damaged_chains():
    for i in range(len(CHAIN)):
        yield "dropped", i, CHAIN[:i] + CHAIN[i + 1 :]
        yield "duplicated", i, CHAIN[: i + 1] + CHAIN[i:]
        if i + 1 < len(CHAIN):
            yield "reordered", i, [*CHAIN[:i], CHAIN[i + 1], CHAIN[i], *CHAIN[i + 2 :]]


@pytest.mark.parametrize(("damage", "at", "chain"), list(damaged_chains()))
def test_damaged_stream_never_reaches_a_live_book(damage, at, chain):
    """Only an unbroken prefix of the true chain is recorded, then the book goes down."""
    core, sink, requests = start()
    go_live(core, "BTCUSDT", requests)
    resyncs = [r for ids in chain for r in core.on_record(depth("BTCUSDT", *ids))]

    recorded = [args[0].final_update_id for args in sink.of("depth_update")]
    intact = at + 1 if damage == "duplicated" else at
    assert recorded == [11, *(final for _, final, _ in CHAIN[:intact])]
    if damage == "dropped" and at == len(CHAIN) - 1:
        assert core.live_books() == [("BTCUSDT", "full")]  # nothing after it can reveal it yet
    else:
        assert core.live_books() == []
        assert [r.kind for r in resyncs] == ["instrument"]
