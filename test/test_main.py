import asyncio
import json
import os
import signal
from decimal import Decimal
from importlib.metadata import entry_points

import pytest

from market_data_collector import main as m
from market_data_collector.events import BookSnapshot, DepthUpdate
from market_data_collector.instruments import Instrument, InstrumentError
from market_data_collector.orderbook import CrossedBookError, OrderBook, OrderBookGapError
from market_data_collector.recorder import WriterError
from market_data_collector.rest_client import ExchangeInfoError, SnapshotError
from market_data_collector.websocket_client import (
    QueueOverflowError,
    StreamClosedError,
    StreamStaleError,
)

FAKE_EXCHANGE_INFO = {
    "symbols": [
        {
            "symbol": "BTCUSDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                {"filterType": "LOT_SIZE", "stepSize": "0.001"},
            ],
        }
    ]
}


@pytest.fixture(autouse=True)
def fake_exchange_info(monkeypatch, tmp_path):
    """Keep every test in this file off the network, and its files in a temporary directory."""
    monkeypatch.setattr(m, "get_exchange_info", lambda: FAKE_EXCHANGE_INFO)
    monkeypatch.setattr(m, "DATA_DIR", tmp_path)


def test_reader_failure_surface_as_stream_closed(monkeypatch):
    """
    Test that if the reader task fails, it raises a StreamClosedError.
    """

    async def failed_reader(url, queue):
        raise ValueError("Socket died")

    monkeypatch.setattr(m, "connect_to_websocket", failed_reader)
    monkeypatch.setattr(
        m,
        "get_snapshot",
        lambda symbol, limit: {"bids": [], "asks": [], "lastUpdateId": 1},
    )
    monkeypatch.setattr(m, "QUEUE_TIMEOUT", 0.1)

    with pytest.raises(StreamClosedError):
        asyncio.run(m.bootstrap_and_consume())


def test_silent_stream_raises_stale(monkeypatch):
    """
    Test that if the reader task is silent, it raises a StreamStaleError
    after QUEUE_TIMEOUT seconds.
    """

    async def silent_reader(url, queue):
        await asyncio.sleep(3600)

    monkeypatch.setattr(m, "connect_to_websocket", silent_reader)
    monkeypatch.setattr(
        m,
        "get_snapshot",
        lambda symbol, limit: {"bids": [], "asks": [], "lastUpdateId": 1},
    )
    monkeypatch.setattr(m, "QUEUE_TIMEOUT", 0.1)

    with pytest.raises(StreamStaleError):
        asyncio.run(m.bootstrap_and_consume())


def test_reader_overflow_keeps_its_type(monkeypatch):
    async def overflowing_reader(url, queue):
        raise QueueOverflowError("Queue full")

    monkeypatch.setattr(m, "connect_to_websocket", overflowing_reader)
    monkeypatch.setattr(
        m,
        "get_snapshot",
        lambda symbol, limit: {"bids": [], "asks": [], "lastUpdateId": 1},
    )
    monkeypatch.setattr(m, "QUEUE_TIMEOUT", 0.1)

    with pytest.raises(QueueOverflowError):
        asyncio.run(m.bootstrap_and_consume())


class StopLoop(Exception):
    """Not handled by main(): the only way for the test to end its infinite loop."""


def test_backoff_grows_then_resets_after_live(monkeypatch):
    script = [
        (False, SnapshotError("binance down")),
        (False, OrderBookGapError("stale snapshot")),
        (True, StreamClosedError("24h disconnect")),
        (False, StopLoop("end of test")),
    ]

    async def fake_bootstrap(symbol, speed, n_events, live, recorder):
        went_live, error = script.pop(0)
        if went_live:
            live.set()
        raise error

    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(m, "bootstrap_and_consume", fake_bootstrap)
    monkeypatch.setattr(m.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(m.random, "uniform", lambda a, b: 1.0)

    with pytest.raises(StopLoop):
        asyncio.run(m.main())

    assert sleeps == [2, 4, 2]


def make_reader(events):
    async def fake_reader(url, queue):
        for event in events:
            queue.put_nowait((0, 0, json.dumps(event)))
        await asyncio.sleep(3600)

    return fake_reader


def raw_event(first_id, final_id, prev_final_id, bids=(), asks=()):
    """A valid Binance depthUpdate message, as the reader would enqueue it."""
    return {
        "e": "depthUpdate",
        "E": 0,
        "T": 0,
        "s": "BTCUSDT",
        "U": first_id,
        "u": final_id,
        "pu": prev_final_id,
        "b": [list(level) for level in bids],
        "a": [list(level) for level in asks],
    }


def test_crossed_book_raises(monkeypatch):
    snapshot = {"bids": [["101", "1"]], "asks": [["100", "1"]], "lastUpdateId": 10}
    events = [raw_event(9, 11, 8)]

    monkeypatch.setattr(m, "connect_to_websocket", make_reader(events))
    monkeypatch.setattr(m, "get_snapshot", lambda symbol, limit: snapshot)

    with pytest.raises(CrossedBookError):
        asyncio.run(m.bootstrap_and_consume())


def test_old_events_skipped_and_book_goes_live(monkeypatch):
    snapshot = {"bids": [["99", "1"]], "asks": [["100", "1"]], "lastUpdateId": 10}
    events = [
        raw_event(5, 9, 4, bids=[["98", "1"]]),
        raw_event(9, 11, 9),
    ]
    live = asyncio.Event()

    monkeypatch.setattr(m, "connect_to_websocket", make_reader(events))
    monkeypatch.setattr(m, "get_snapshot", lambda symbol, limit: snapshot)

    asyncio.run(m.bootstrap_and_consume(n_events=1, live=live))

    assert live.is_set()


def test_empty_side_does_not_crash_cross_check(monkeypatch):
    snapshot = {"bids": [["99", "1"]], "asks": [], "lastUpdateId": 10}
    events = [raw_event(9, 11, 8)]

    monkeypatch.setattr(m, "connect_to_websocket", make_reader(events))
    monkeypatch.setattr(m, "get_snapshot", lambda symbol, limit: snapshot)

    asyncio.run(m.bootstrap_and_consume(n_events=1))


def test_crossed_book_stops_main_without_retry(monkeypatch):
    async def fake_bootstrap(symbol, speed, n_events, live, recorder):
        raise CrossedBookError("bad book")

    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(m, "bootstrap_and_consume", fake_bootstrap)
    monkeypatch.setattr(m.asyncio, "sleep", fake_sleep)

    with pytest.raises(CrossedBookError):
        asyncio.run(m.main())

    assert sleeps == []


def test_old_snapshot_is_refetched_without_reconnecting(monkeypatch):
    snapshots = [
        {"bids": [], "asks": [], "lastUpdateId": 5},
        {"bids": [], "asks": [], "lastUpdateId": 10},
    ]
    calls = []

    def fake_get_snapshot(symbol, limit):
        calls.append(symbol)
        return snapshots.pop(0)

    events = [raw_event(9, 11, 8)]
    live = asyncio.Event()

    monkeypatch.setattr(m, "connect_to_websocket", make_reader(events))
    monkeypatch.setattr(m, "get_snapshot", fake_get_snapshot)
    monkeypatch.setattr(m, "SNAPSHOT_RETRY_DELAY", 0)

    asyncio.run(m.bootstrap_and_consume(n_events=1, live=live))

    assert len(calls) == 2
    assert live.is_set()


def test_snapshot_never_aligned_raises_snapshot_error(monkeypatch):
    calls = []

    def always_old_snapshot(symbol, limit):
        calls.append(symbol)
        return {"bids": [], "asks": [], "lastUpdateId": 5}

    events = [raw_event(9, 11, 8)]

    monkeypatch.setattr(m, "connect_to_websocket", make_reader(events))
    monkeypatch.setattr(m, "get_snapshot", always_old_snapshot)
    monkeypatch.setattr(m, "SNAPSHOT_RETRY_DELAY", 0)

    with pytest.raises(SnapshotError):
        asyncio.run(m.bootstrap_and_consume())

    assert len(calls) == m.SNAPSHOT_MAX_TRIES


def test_runs_until_error_when_no_event_limit(monkeypatch):
    snapshot = {"bids": [["99", "1"]], "asks": [["100", "1"]], "lastUpdateId": 10}
    events = [
        raw_event(9, 11, 8),
        raw_event(12, 13, 11),
        raw_event(14, 15, 13),
    ]
    live = asyncio.Event()

    monkeypatch.setattr(m, "connect_to_websocket", make_reader(events))
    monkeypatch.setattr(m, "get_snapshot", lambda symbol, limit: snapshot)
    monkeypatch.setattr(m, "QUEUE_TIMEOUT", 0.1)

    with pytest.raises(StreamStaleError):
        asyncio.run(m.bootstrap_and_consume(live=live))

    assert live.is_set()


def test_console_script_points_to_run():
    (entry_point,) = entry_points(group="console_scripts", name="market-data-collector")
    assert entry_point.load() is m.run


@pytest.mark.parametrize("error", [ExchangeInfoError("down"), InstrumentError("off grid")])
def test_instrument_errors_are_retried(monkeypatch, error):
    script = iter([error, StopLoop("end of test")])

    async def fake_bootstrap(symbol, speed, n_events, live, recorder):
        raise next(script)

    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(m, "bootstrap_and_consume", fake_bootstrap)
    monkeypatch.setattr(m.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(m.random, "uniform", lambda a, b: 1.0)

    with pytest.raises(StopLoop):
        asyncio.run(m.main())

    assert sleeps == [2]


def test_dead_reader_is_detected_without_waiting_for_timeout(monkeypatch):
    async def failed_reader(url, queue):
        raise ValueError("Socket died")

    monkeypatch.setattr(m, "connect_to_websocket", failed_reader)
    monkeypatch.setattr(m, "QUEUE_TIMEOUT", 30)

    async def run_with_deadline():
        # Must fail well before QUEUE_TIMEOUT: waiting on the queue alone would take 30 s.
        await asyncio.wait_for(m.bootstrap_and_consume(), timeout=2)

    with pytest.raises(StreamClosedError):
        asyncio.run(run_with_deadline())


def test_heartbeat_line_shows_top_of_book_in_exchange_units():
    btc = Instrument("BTCUSDT", Decimal("0.10"), Decimal("0.001"))
    book = OrderBook()
    book.load_snapshot(
        BookSnapshot("BTCUSDT", 10, 0, bids=((812801, 8822),), asks=((812803, 1500),))
    )
    event = DepthUpdate("BTCUSDT", 9, 11, 8, 1_000, 1_000, 1_250_000_000, 0, (), ())

    line = m.heartbeat_line(book, btc, event, processed=42)

    assert "42 events" in line
    assert "bid 81280.10 x 8.822" in line
    assert "ask 81280.30 x 1.500" in line
    assert "spread 2 ticks" in line
    assert "recv-exch 250 ms" in line


def test_writer_error_is_fatal_not_retried(monkeypatch):
    async def fake_bootstrap(symbol, speed, n_events, live, recorder):
        raise WriterError("disk full")

    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(m, "bootstrap_and_consume", fake_bootstrap)
    monkeypatch.setattr(m.asyncio, "sleep", fake_sleep)

    with pytest.raises(WriterError):
        asyncio.run(m.main())

    assert sleeps == []


def test_sigterm_closes_files_cleanly(monkeypatch, tmp_path):
    async def recording_bootstrap(symbol, speed, n_events, live, recorder):
        recorder.raw("depth", 1_000, 0, "{}")
        os.kill(os.getpid(), signal.SIGTERM)  # what systemd sends on stop
        await asyncio.Event().wait()  # would run forever without the signal

    monkeypatch.setattr(m, "bootstrap_and_consume", recording_bootstrap)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(m.main(data_dir=tmp_path))

    assert list(tmp_path.rglob("*.jsonl.zst"))  # published under its final name
    assert not list(tmp_path.rglob("*.part"))
