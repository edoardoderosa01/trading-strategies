"""
The live runner and supervisor. No network: readers and REST calls are faked; the venue core
is the real one unless a test replaces it.
"""

import asyncio
import json
import os
import signal
import time
from importlib.metadata import entry_points

import pytest

from market_data_collector import main as m
from market_data_collector.core import Request, make_record
from market_data_collector.metrics import Heartbeat
from market_data_collector.orderbook import CrossedBookError
from market_data_collector.recorder import WriterError
from market_data_collector.rest_client import SnapshotError
from market_data_collector.storage import raw_files, read_raw
from market_data_collector.venues import BinanceAdapter
from market_data_collector.websocket_client import (
    QueueOverflowError,
    StreamClosedError,
    StreamStaleError,
)

EXCHANGE_INFO = {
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


def depth_text(first, final, prev, bids=(), asks=()):
    data = {
        "e": "depthUpdate", "E": 1, "T": 1, "s": "BTCUSDT", "U": first, "u": final,
        "pu": prev, "b": [list(b) for b in bids], "a": [list(a) for a in asks],
    }  # fmt: skip
    return json.dumps({"stream": "btcusdt@depth@100ms", "data": data})


class FakeAdapter(BinanceAdapter):
    """The real Binance adapter and core, with scripted REST responses."""

    def __init__(self, snapshots=(), fetch_errors=0):
        self.snapshots = list(snapshots)
        self.fetch_errors = fetch_errors
        self.requests = []

    def fetch(self, request):
        self.requests.append(request)
        if self.fetch_errors:
            self.fetch_errors -= 1
            raise SnapshotError("binance down")
        if request.kind == "instrument":
            return EXCHANGE_INFO
        return self.snapshots.pop(0)


def scripted_readers(texts_by_conn, delay_s=0.3):
    """
    Fake read_connection: after delay_s (live, messages keep flowing while the instrument
    is fetched; here the script would be over before it arrives), puts each scripted message
    as a ws record, then waits forever.
    """

    async def fake(name, url, queue, subscribe=(), keepalive=None, stale_after_s=10):
        forever = asyncio.Event()  # not asyncio.sleep: some tests patch it
        if texts_by_conn.get(name):
            await asyncio.to_thread(time.sleep, delay_s)  # a real wait, even if sleep is patched
        for i, text in enumerate(texts_by_conn.get(name, [])):
            queue.put_nowait(make_record("ws", 1_000 + i, i, text, conn=name))
        await forever.wait()

    return fake


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch, tmp_path):
    """Keep every test fast, off the network, and its files in a temporary directory."""
    monkeypatch.setattr(m, "DATA_DIR", tmp_path)
    monkeypatch.setattr(m, "SNAPSHOT_RETRY_DELAY", 0)
    monkeypatch.setattr(m.random, "uniform", lambda a, b: 1.0)


def use(monkeypatch, adapter):
    monkeypatch.setitem(m.ADAPTERS, "binance_usdm", adapter)


def archived(tmp_path):
    return [r for f in raw_files(tmp_path, "binance_usdm") for r in read_raw(f)]


# --- next_record ---


def run_next_record(reader_coro):
    async def scenario():
        queue = asyncio.Queue()
        reader = asyncio.create_task(reader_coro, name="public")
        return await asyncio.wait_for(m.next_record(queue, {reader}), timeout=2)

    return asyncio.run(scenario())


def test_dead_reader_surfaces_as_stream_closed_at_once():
    async def died():
        raise ValueError("socket died")

    with pytest.raises(StreamClosedError):
        run_next_record(died())


@pytest.mark.parametrize("error", [QueueOverflowError("full"), StreamStaleError("silent")])
def test_reader_stream_errors_keep_their_type(error):
    async def failed():
        raise error

    with pytest.raises(type(error)):
        run_next_record(failed())


# --- one connection attempt, end to end ---


def test_records_are_archived_in_the_order_the_core_saw_them(monkeypatch, tmp_path):
    adapter = FakeAdapter(snapshots=[{"lastUpdateId": 10, "bids": [["99.0", "1"]], "asks": []}])
    use(monkeypatch, adapter)
    texts = [depth_text(9, 11, 8), depth_text(12, 13, 11)]
    monkeypatch.setattr(m, "read_connection", scripted_readers({"public": texts}))

    asyncio.run(m.main(symbols=["BTCUSDT"], kinds=["depth"], data_dir=tmp_path, n_records=4))

    kinds = [r["kind"] for r in archived(tmp_path)]
    assert kinds == ["start", "connect", "instrument", "ws", "ws", "snapshot", "disconnect"]
    assert [r.kind for r in adapter.requests] == ["instrument", "snapshot"]


def test_rest_failures_are_retried_inside_the_attempt(monkeypatch, tmp_path):
    adapter = FakeAdapter(fetch_errors=2)
    use(monkeypatch, adapter)
    sleeps = []
    real_sleep = asyncio.sleep

    async def fast_sleep(seconds):
        sleeps.append(seconds)
        await real_sleep(0)

    monkeypatch.setattr(m.asyncio, "sleep", fast_sleep)
    monkeypatch.setattr(m, "read_connection", scripted_readers({}))

    asyncio.run(m.main(symbols=["BTCUSDT"], kinds=["depth"], data_dir=tmp_path, n_records=1))

    backoffs = [s for s in sleeps if s not in (m.HEARTBEAT_EVERY_S, m.CHECK_EVERY_S)]
    assert backoffs[:2] == [2, 4]  # backoff between the failed calls (not the timers)
    assert [r["kind"] for r in archived(tmp_path)][2] == "instrument"


# --- supervisor ---


class StopLoop(Exception):
    """Not handled by main(): the only way for a test to end its infinite loop."""


class FakeCore:
    """Records what it was given; live_books() answers from the current script step."""

    def __init__(self):
        self.records = []
        self.live = False
        self.counts = {}
        self.latency_ms = {}

    def on_record(self, record):
        self.records.append(record["kind"])
        return []

    def check_requests(self):
        return []

    def live_books(self):
        return [("BTCUSDT", "full")] if self.live else []

    def summary(self):
        return []


def supervise(monkeypatch, tmp_path, script):
    """Run main() with run_connections replaced by a script of (went_live, error)."""
    core = FakeCore()
    adapter = FakeAdapter()
    adapter.new_core = lambda symbols, sink: core
    use(monkeypatch, adapter)

    async def fake_run_connections(adapter, core_, recorder, options):
        went_live, error = script.pop(0)
        core.live = went_live
        raise error

    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(m, "run_connections", fake_run_connections)
    monkeypatch.setattr(m.asyncio, "sleep", fake_sleep)
    return core, sleeps


def test_backoff_grows_then_resets_after_live(monkeypatch, tmp_path):
    script = [
        (False, StreamClosedError("refused")),
        (False, StreamStaleError("silent")),
        (True, StreamClosedError("24h disconnect")),
        (False, StopLoop("end of test")),
    ]
    core, sleeps = supervise(monkeypatch, tmp_path, script)
    with pytest.raises(StopLoop):
        asyncio.run(m.main(data_dir=tmp_path))
    assert sleeps == [2, 4, 2]
    assert core.records.count("disconnect") == 3


@pytest.mark.parametrize("error", [CrossedBookError("bug"), WriterError("disk full")])
def test_fatal_errors_are_not_retried(monkeypatch, tmp_path, error):
    _, sleeps = supervise(monkeypatch, tmp_path, [(True, error)])
    with pytest.raises(type(error)):
        asyncio.run(m.main(data_dir=tmp_path))
    assert sleeps == []


def test_sigterm_closes_files_and_archives_the_shutdown(monkeypatch, tmp_path):
    use(monkeypatch, FakeAdapter())

    async def until_signal(adapter, core, recorder, options):
        os.kill(os.getpid(), signal.SIGTERM)  # what systemd sends on stop
        await asyncio.Event().wait()  # would run forever without the signal

    monkeypatch.setattr(m, "run_connections", until_signal)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(m.main(symbols=["BTCUSDT"], data_dir=tmp_path))

    assert not list(tmp_path.rglob("*.part"))
    records = archived(tmp_path)
    assert (records[-1]["kind"], records[-1]["data"]) == ("disconnect", "shutdown")
    assert list(tmp_path.rglob("status/**/*.parquet"))  # the "down" rows were published


# --- Fetcher ---


def test_fetched_response_enters_the_queue_with_symbol_and_epoch():
    async def scenario():
        queue = asyncio.Queue()
        fetcher = m.Fetcher(FakeAdapter(), queue)
        fetcher.submit([Request("instrument", "BTCUSDT", epoch=7)])
        return await asyncio.wait_for(queue.get(), timeout=2)

    record = asyncio.run(scenario())
    assert (record["kind"], record["symbol"], record["epoch"]) == ("instrument", "BTCUSDT", 7)
    assert json.loads(record["data"]) == EXCHANGE_INFO


# --- entry points ---


def test_console_scripts_point_to_entry_functions():
    (collector,) = entry_points(group="console_scripts", name="market-data-collector")
    (replay,) = entry_points(group="console_scripts", name="market-data-replay")
    assert collector.load() is m.run
    assert replay.value == "market_data_collector.replay:cli"


def test_cli_defaults_and_lists():
    args = m.parse_args(["--venue", "binance_usdm", "--symbols", "BTCUSDT,ETHUSDT"])
    assert args.symbols.split(",") == ["BTCUSDT", "ETHUSDT"]
    assert args.streams is None


def test_heartbeat_reports_rates_latency_and_disk(tmp_path):
    core = FakeCore()
    core.counts = {("BTCUSDT", "depth"): 0}
    core.latency_ms = {"depth": [5, 7, 9]}
    heartbeat = Heartbeat(core, tmp_path)
    core.counts = {("BTCUSDT", "depth"): 600}
    heartbeat._last_mono -= 60
    lines = asyncio.run(heartbeat.lines(queue_size=3, writer_queue=4))
    assert "BTCUSDT depth 10.0/s" in lines[0]
    assert "queue 3, writer queue 4" in lines[0]
    assert "depth 7/9/9" in lines[1]
    assert lines[2].startswith("disk free")
    assert core.latency_ms == {}  # samples are consumed


def test_disk_monitor_reports_rate_and_warns(tmp_path, monkeypatch, caplog):
    from market_data_collector import metrics

    usages = iter([(100, 90, 10), (100, 94, 6)])  # total, used, free (bytes)
    monkeypatch.setattr(
        metrics.shutil, "disk_usage", lambda path: metrics.shutil._ntuple_diskusage(*next(usages))
    )
    disk = metrics.DiskMonitor(tmp_path)
    disk.check()
    disk._last = (disk._last[0] - 2, disk._last[1])  # pretend 2 s passed
    text = disk.check()
    assert "free 0.0 GB (6.0 %)" in text
    assert "Disk filling up" in caplog.text
