"""
Acceptance test for persistence: the tables rebuilt from the raw archive equal the tables
the live pipeline wrote (real Recorder, writer thread), table by table, row by row.

The live side feeds records exactly as main.run_connections does (main.handle: archive,
then core.on_record), with REST responses built from the Requests the core returns.
"""

import json
import signal
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from market_data_collector import main as m
from market_data_collector import replay
from market_data_collector.binance_core import BinanceCore
from market_data_collector.core import make_record
from market_data_collector.orderbook import CrossedBookError
from market_data_collector.recorder import Recorder
from market_data_collector.storage import NS_PER_HOUR

T0 = 493_000 * NS_PER_HOUR
GRID = {"BTCUSDT": ("0.10", "0.001"), "ETHUSDT": ("0.01", "0.001")}


def info(symbol):
    tick, step = GRID[symbol]
    filters = [
        {"filterType": "PRICE_FILTER", "tickSize": tick},
        {"filterType": "LOT_SIZE", "stepSize": step},
    ]
    return {"symbols": [{"symbol": symbol, "filters": filters}]}


class Live:
    """Feeds records through main.handle with a real Recorder; tracks requested epochs."""

    def __init__(self, recorder):
        self.recorder = recorder
        self.core = BinanceCore(["BTCUSDT", "ETHUSDT"], recorder)
        self.ts = T0
        self.epoch = {}

    def feed(self, record):
        for request in m.handle(record, self.core, self.recorder):
            self.epoch[(request.symbol, request.kind)] = request.epoch

    def tick(self, step=1_000_000):
        self.ts += step
        return self.ts

    def control(self, kind, data="{}"):
        self.feed(make_record(kind, self.tick(), None, data))

    def rest(self, kind, symbol, payload, epoch=None):
        epoch = self.epoch[(symbol, kind)] if epoch is None else epoch
        ts = self.tick()
        self.feed(make_record(kind, ts, None, json.dumps(payload), symbol=symbol, epoch=epoch))

    def ws(self, data, conn="public"):
        ts = self.tick()
        text = json.dumps({"stream": f"{data['s'].lower()}@x", "data": data})
        self.feed(make_record("ws", ts, ts, text, conn=conn))

    def depth(self, symbol, first, final, prev, bids=(), asks=()):
        self.ws(
            {
                "e": "depthUpdate", "E": 1, "T": 1, "s": symbol, "U": first, "u": final,
                "pu": prev, "b": [list(b) for b in bids], "a": [list(a) for a in asks],
            }
        )  # fmt: skip


def snapshot(last_id, bids, asks):
    return {"lastUpdateId": last_id, "E": 2, "T": 2, "bids": bids, "asks": asks}


def run_live(root):
    with Recorder(root, "binance_usdm", run_id="LIVE") as recorder:
        live = Live(recorder)
        live.control("start", json.dumps({"symbols": ["BTCUSDT", "ETHUSDT"]}))
        live.control("connect")
        live.rest("instrument", "BTCUSDT", info("BTCUSDT"))
        live.rest("instrument", "ETHUSDT", info("ETHUSDT"))
        # BTC: first event, a snapshot too old (re-fetched), then an aligned one.
        live.depth("BTCUSDT", 9, 11, 8, bids=[["99.0", "3.000"]])
        live.rest("snapshot", "BTCUSDT", snapshot(5, [], []))
        live.rest(
            "snapshot", "BTCUSDT", snapshot(10, [["99.0", "1"], ["98.0", "2"]], [["100.0", "1"]])
        )
        # ETH: an event older than its snapshot is dropped, the next one aligns.
        live.depth("ETHUSDT", 1, 4, 0)
        live.depth("ETHUSDT", 5, 8, 4, asks=[["2000.00", "1"]])
        live.rest("snapshot", "ETHUSDT", snapshot(6, [["1999.99", "1"]], [["2000.01", "1"]]))
        # Streams that need no sync.
        live.ws(
            {"e": "aggTrade", "E": 3, "a": 1, "s": "BTCUSDT", "p": "100.0", "q": "0.5",
             "f": 1, "l": 2, "T": 3, "m": True},
            conn="market",
        )  # fmt: skip
        live.ws(
            {"e": "bookTicker", "u": 12, "s": "BTCUSDT", "b": "99.0", "B": "3", "a": "100.0",
             "A": "1", "T": 3, "E": 3}
        )  # fmt: skip
        live.ws(
            {"e": "markPriceUpdate", "E": 3, "s": "ETHUSDT", "p": "2000.12345678",
             "i": "2000.1", "r": "0.0001", "T": 9},
            conn="market",
        )  # fmt: skip
        # BTC: a delete, then a gap: only BTC resyncs.
        live.depth("BTCUSDT", 12, 14, 11, bids=[["98.0", "0"]])
        old_epoch = live.epoch[("BTCUSDT", "snapshot")]
        live.depth("BTCUSDT", 15, 16, 99)
        live.rest("snapshot", "BTCUSDT", snapshot(15, [], []), epoch=old_epoch)  # stale: ignored
        live.depth("ETHUSDT", 9, 9, 8, bids=[["1999.98", "4"]])  # ETH unaffected
        live.rest("instrument", "BTCUSDT", info("BTCUSDT"))
        live.depth("BTCUSDT", 20, 22, 19)
        live.rest("snapshot", "BTCUSDT", snapshot(21, [["90.0", "1"]], [["91.0", "1"]]))
        # A REST-consistency check on ETH (matches the book: no mismatch).
        live.rest("check", "ETHUSDT", snapshot(9, [["1999.99", "1"], ["1999.98", "4"]],
                                               [["2000.00", "1"], ["2000.01", "1"]]),
                  epoch=live.epoch[("ETHUSDT", "snapshot")])  # fmt: skip
        # Next hour: a checkpoint precedes the event in the new file.
        live.tick(NS_PER_HOUR)
        live.depth("ETHUSDT", 10, 10, 9, asks=[["2000.02", "2"]])
        # Connection lost and back.
        live.control("disconnect", "StreamStaleError")
        live.control("connect")
        live.rest("instrument", "ETHUSDT", info("ETHUSDT"))
        live.depth("ETHUSDT", 30, 31, 29)
        live.rest("snapshot", "ETHUSDT", snapshot(30, [["1999.00", "1"]], [["2001.00", "1"]]))
        live.control("disconnect", "shutdown")
    return root


def tables(root):
    """Every parquet table partition as one table (files concatenated in path order)."""
    out = {}
    for path in sorted((root / "parquet").rglob("*.parquet")):
        rel = path.relative_to(root / "parquet")
        key = "/".join(p for p in rel.parts[:-1] if not p.startswith("date="))
        out.setdefault(key, []).append(pq.read_table(path))
    return {key: pa.concat_tables(parts) for key, parts in out.items()}


def test_replay_reproduces_every_live_table_exactly(tmp_path):
    live = tables(run_live(tmp_path / "data"))

    replay.replay_archive(tmp_path / "data", tmp_path / "replayed", "binance_usdm")
    replayed = tables(tmp_path / "replayed")

    assert sorted(replayed) == sorted(live)
    for key in live:
        assert replayed[key].equals(live[key]), key
    # Sanity on what was recorded.
    assert sorted(k.split("/")[0] for k in live) == [
        "bbo", "checks", "depth", "depth", "funding", "status", "status", "trades"
    ]  # fmt: skip
    (check,) = live["checks/venue=binance_usdm/symbol=ETHUSDT"].to_pylist()
    # 1999.98 was last set by the event with u=9 = the snapshot's id: excluded, because
    # Binance's own sync rule re-applies an event with u == lastUpdateId (not surely inside).
    assert (check["mismatches"], check["levels_compared"], check["levels_excluded"]) == (0, 3, 1)
    btc_states = live["status/venue=binance_usdm/symbol=BTCUSDT"].column("state").to_pylist()
    # start, sync, gap, resync, disconnect (BTC is not resynced after the reconnect, so the
    # final shutdown finds it already down and writes no row).
    assert btc_states == ["down", "buffering", "live", "down", "buffering", "live", "down"]
    eth_depth = live["depth/venue=binance_usdm/symbol=ETHUSDT/book=full"]
    # snapshot rows: first snapshot (2 levels) + hourly checkpoint (2 bids + 2 asks) + the
    # snapshot after the reconnect (2)
    assert eth_depth.column("is_snapshot").to_pylist().count(True) == 2 + 4 + 2


def test_replay_reads_an_unfinished_part_file(tmp_path):
    data = run_live(tmp_path / "data")
    for raw_file in (data / "raw").rglob("*.jsonl.zst"):
        raw_file.rename(raw_file.with_name(raw_file.name + ".part"))  # as if killed

    replay.replay_archive(data, tmp_path / "replayed", "binance_usdm")

    live, replayed = tables(data), tables(tmp_path / "replayed")
    assert all(replayed[key].equals(live[key]) for key in live)


def test_records_before_the_first_start_are_skipped():
    class Collect:
        def __getattr__(self, name):
            return lambda *args: None

    records = [make_record("connect", T0, None, "{}")]
    assert replay.replay_records(records, "binance_usdm", Collect()) == 1


# --- one day ---

DAY = date(2026, 3, 29)  # T0 is 16:00 UTC on this day


def run_across_midnight(root, run_id="LIVE"):
    """One run with an ETH update and a BTC trade every 30 minutes, from 16:00 to 04:00."""
    with Recorder(root, "binance_usdm", run_id=run_id) as recorder:
        live = Live(recorder)
        live.control("start", json.dumps({"symbols": ["BTCUSDT", "ETHUSDT"]}))
        live.control("connect")
        live.rest("instrument", "BTCUSDT", info("BTCUSDT"))
        live.rest("instrument", "ETHUSDT", info("ETHUSDT"))
        live.depth("ETHUSDT", 1, 2, 0)
        live.rest("snapshot", "ETHUSDT", snapshot(1, [["1999.00", "1"]], [["2001.00", "1"]]))
        for i in range(24):
            live.tick(NS_PER_HOUR // 2)
            live.depth("ETHUSDT", 3 + i, 3 + i, 2 + i, bids=[["1998.00", str(1 + i)]])
            live.ws(
                {"e": "aggTrade", "E": 3, "a": i, "s": "BTCUSDT", "p": "100.0", "q": "0.5",
                 "nq": "0.4", "f": i, "l": i, "T": 3, "m": True},
                conn="market",
            )  # fmt: skip
        live.control("disconnect", "shutdown")
    return root


@pytest.mark.parametrize("day", [DAY, DAY + timedelta(days=1)])
def test_one_day_is_rebuilt_identically_and_alone(tmp_path, day):
    data = run_across_midnight(tmp_path / "data")
    out = tmp_path / "out"
    replay.replay_archive(data, out, "binance_usdm", day)
    assert replay.compare_tables(data, out, "binance_usdm", day) == []
    dates = {path.parent.name for path in (out / "parquet").rglob("*.parquet")}
    assert dates == {f"date={day}"}


def test_check_reports_differences(tmp_path):
    data = run_across_midnight(tmp_path / "data")
    out = tmp_path / "out"
    replay.replay_archive(data, out, "binance_usdm", DAY)
    trades = sorted((out / "parquet" / "trades").rglob("*.parquet"))
    rows = pq.read_table(trades[0])
    pq.write_table(rows.slice(1), trades[0])  # one row lost
    trades[1].unlink()
    problems = replay.compare_tables(data, out, "binance_usdm", DAY)
    assert [p.split(":")[0] for p in problems] == ["live file not rebuilt", "rows differ"]


def test_day_without_raw_data_is_a_problem_not_a_match(tmp_path):
    data = run_across_midnight(tmp_path / "data")
    other = DAY + timedelta(days=9)
    replay.replay_archive(data, tmp_path / "out", "binance_usdm", other)
    assert replay.compare_tables(data, tmp_path / "out", "binance_usdm", other)


def test_replay_refuses_to_write_over_the_live_tables(tmp_path):
    with pytest.raises(ValueError, match="another folder"):
        replay.replay_archive(tmp_path, tmp_path, "binance_usdm")


def test_a_crossed_run_is_rebuilt_as_live_and_does_not_block_the_next(tmp_path):
    data = tmp_path / "data"
    with Recorder(data, "binance_usdm", run_id="A") as recorder:
        live = Live(recorder)
        live.control("start", json.dumps({"symbols": ["BTCUSDT", "ETHUSDT"]}))
        live.control("connect")
        live.rest("instrument", "ETHUSDT", info("ETHUSDT"))
        live.depth("ETHUSDT", 1, 2, 0)
        live.rest("snapshot", "ETHUSDT", snapshot(1, [["1999.00", "1"]], [["2001.00", "1"]]))
        with pytest.raises(CrossedBookError):
            live.depth("ETHUSDT", 3, 3, 2, bids=[["2002.00", "1"]])
        live.control("disconnect", "fatal CrossedBookError")  # what main.main archives
    run_across_midnight(data, run_id="B")

    replay.replay_archive(data, tmp_path / "out", "binance_usdm")
    assert replay.compare_tables(data, tmp_path / "out", "binance_usdm") == []
    names = {path.name for path in (tmp_path / "out").rglob("*.parquet")}
    assert {name.split("-")[2] for name in names} == {"A.parquet", "B.parquet"}


# --- a real kill ---

WRITE_UNTIL_KILLED = """
import json, sys, time
from pathlib import Path
from market_data_collector import recorder as rec
from test_replay import Live, NS_PER_HOUR, info, snapshot

rec.RAW_FLUSH_EVERY_NS = 5_000_000  # 5 ms instead of 60 s, to test many kill points
with rec.Recorder(Path(sys.argv[1]), "binance_usdm", run_id="KILLED") as recorder:
    live = Live(recorder)
    live.control("start", json.dumps({"symbols": ["BTCUSDT", "ETHUSDT"]}))
    live.control("connect")
    live.rest("instrument", "ETHUSDT", info("ETHUSDT"))
    live.depth("ETHUSDT", 1, 2, 0)
    live.rest("snapshot", "ETHUSDT", snapshot(1, [["1999.00", "1"]], [["2001.00", "1"]]))
    u = 2
    while True:
        live.tick(NS_PER_HOUR // 100)
        live.depth("ETHUSDT", u + 1, u + 1, u, bids=[["1998.00", str(1 + u % 7)]])
        u += 1
        while recorder.queue_size() > 100:
            time.sleep(0.0005)
        if u == 400:
            print("ready", flush=True)
"""


@pytest.mark.parametrize("extra_ms", [0, 7, 31])
def test_sigkill_while_writing_loses_no_finished_hour(tmp_path, extra_ms):
    data = tmp_path / "data"
    child = subprocess.Popen(
        [sys.executable, "-c", WRITE_UNTIL_KILLED, str(data)],
        cwd=Path(__file__).parent,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout.readline() == "ready\n"
        with pytest.raises(subprocess.TimeoutExpired):
            child.wait(timeout=extra_ms / 1000)
    finally:
        child.kill()
        child.wait()
        child.stdout.close()
    assert child.returncode == -signal.SIGKILL

    finished = [pq.read_table(path) for path in data.rglob("depth/**/*.parquet")]
    assert len(finished) >= 3 and all(t.num_rows for t in finished)  # no half-written file
    assert list(data.rglob("*.part"))  # it really was writing
    replay.replay_archive(data, tmp_path / "out", "binance_usdm")
    assert replay.compare_tables(data, tmp_path / "out", "binance_usdm") == []
