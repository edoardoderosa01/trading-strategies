"""
The slice 5 acceptance test: parquet rebuilt from the raw archive equals the parquet the
live pipeline wrote, row for row, including dropped old events, a re-fetched snapshot,
deletes and a second attempt after a gap.
"""

import asyncio
import contextlib
import json

import pyarrow as pa
import pyarrow.parquet as pq

from market_data_collector import main as m
from market_data_collector import replay
from market_data_collector.orderbook import OrderBookGapError
from market_data_collector.recorder import Recorder
from market_data_collector.storage import NS_PER_HOUR

T0 = 493_000 * NS_PER_HOUR

EXCHANGE_INFO = {
    "symbols": [
        {"symbol": "ETHUSDT", "filters": []},
        {
            "symbol": "BTCUSDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                {"filterType": "LOT_SIZE", "stepSize": "0.001"},
            ],
        },
    ]
}


def raw_event(first_id, final_id, prev_final_id, bids=(), asks=()):
    return {
        "e": "depthUpdate",
        "E": 1,
        "T": 1,
        "s": "BTCUSDT",
        "U": first_id,
        "u": final_id,
        "pu": prev_final_id,
        "b": [list(level) for level in bids],
        "a": [list(level) for level in asks],
    }


def make_reader(events, start_ns):
    async def fake_reader(url, queue):
        for i, event in enumerate(events):
            queue.put_nowait((start_ns + i, start_ns + i, json.dumps(event)))
        await asyncio.sleep(3600)

    return fake_reader


def read_dir(path):
    """All parquet files under path as one table, in file order (one hour here)."""
    files = sorted(path.rglob("*.parquet"))
    return pa.concat_tables([pq.read_table(f) for f in files])


def run_live(monkeypatch, tmp_path):
    """Two attempts through the real consumer and a real Recorder; return the data root."""
    snapshots = iter(
        [
            {"lastUpdateId": 5, "E": 1, "T": 1, "bids": [], "asks": []},  # too old: re-fetched
            {
                "lastUpdateId": 10,
                "E": 2,
                "T": 2,
                "bids": [["99.0", "1.000"], ["98.0", "2.000"]],
                "asks": [["100.0", "1.000"]],
            },
            {"lastUpdateId": 50, "E": 3, "T": 3, "bids": [["90.0", "1"]], "asks": [["91.0", "1"]]},
        ]
    )
    monkeypatch.setattr(m, "get_exchange_info", lambda: EXCHANGE_INFO)
    monkeypatch.setattr(m, "get_snapshot", lambda symbol, limit: next(snapshots))
    monkeypatch.setattr(m, "SNAPSHOT_RETRY_DELAY", 0)
    # REST receive times come from time.time_ns(): pin them inside the test's hour.
    monkeypatch.setattr(m.time, "time_ns", lambda: T0 + 500)

    attempt_1 = [
        raw_event(9, 11, 8, bids=[["99.0", "3.000"]]),  # first event: aligns with snapshot 10
        raw_event(12, 14, 11, bids=[["98.0", "0"]]),  # delete a level
        raw_event(15, 16, 99),  # gap: pu does not chain, the attempt ends
    ]
    attempt_2 = [
        raw_event(40, 45, 39),  # older than snapshot 50: dropped, not recorded
        raw_event(48, 52, 47, asks=[["91.0", "0"], ["92.0", "4"]]),
        raw_event(53, 55, 52, bids=[["90.5", "1"]]),
    ]

    with Recorder(tmp_path, "binance_usdm", "BTCUSDT", run_id="LIVE") as recorder:
        monkeypatch.setattr(m, "connect_to_websocket", make_reader(attempt_1, T0))
        with contextlib.suppress(OrderBookGapError):  # attempt 1 ends on its gap
            asyncio.run(m.bootstrap_and_consume(recorder=recorder))
        monkeypatch.setattr(m, "connect_to_websocket", make_reader(attempt_2, T0 + 1_000))
        asyncio.run(m.bootstrap_and_consume(n_events=2, recorder=recorder))
    return tmp_path


def test_replay_reproduces_live_parquet_exactly(monkeypatch, tmp_path):
    data = run_live(monkeypatch, tmp_path / "data")
    live = read_dir(data / "parquet")

    replay.replay_archive(data, tmp_path / "replayed", "binance_usdm", "BTCUSDT")
    replayed = read_dir(tmp_path / "replayed" / "parquet")

    assert replayed.equals(live)
    # Sanity on what was recorded: 2 snapshots (3 + 2 levels) and 4 applied events (5 levels);
    # the stale snapshot, the gap event and the old event are not in the table.
    assert live.num_rows == 3 + 2 + 5
    assert live.column("is_snapshot").to_pylist().count(True) == 5


def test_replay_reads_an_unfinished_part_file(monkeypatch, tmp_path):
    data = run_live(monkeypatch, tmp_path / "data")
    (raw_file,) = (data / "raw").rglob("*.jsonl.zst")
    raw_file.rename(raw_file.with_name(raw_file.name + ".part"))  # as if killed before closing

    replay.replay_archive(data, tmp_path / "replayed", "binance_usdm", "BTCUSDT")

    assert read_dir(tmp_path / "replayed" / "parquet").equals(read_dir(data / "parquet"))


def test_attempt_after_parse_error_is_skipped_until_next_instrument():
    instrument = {"kind": "instrument", "recv_ts_ns": T0, "recv_mono_ns": None}
    instrument["data"] = json.dumps({"symbols": [EXCHANGE_INFO["symbols"][1]]})
    records = [
        instrument,
        {"kind": "depth", "recv_ts_ns": T0, "recv_mono_ns": 0, "data": "not json"},
        {
            "kind": "snapshot",
            "recv_ts_ns": T0,
            "recv_mono_ns": None,
            "data": json.dumps({"lastUpdateId": 10, "bids": [], "asks": []}),
        },
    ]

    class Collect:
        def __init__(self):
            self.calls = []

        def snapshot(self, snapshot, instrument):
            self.calls.append("snapshot")

        def update(self, event, instrument):
            self.calls.append("update")

    sink = Collect()
    assert replay.replay_records(records, "BTCUSDT", sink) == 3
    assert sink.calls == []  # live, the attempt died at the bad message: nothing was loaded
