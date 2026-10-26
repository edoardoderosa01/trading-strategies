from decimal import Decimal

import pyarrow.parquet as pq

from market_data_collector import storage
from market_data_collector.events import BookSnapshot, DepthUpdate
from market_data_collector.instruments import Instrument

BTC = Instrument("BTCUSDT", Decimal("0.10"), Decimal("0.001"))
HOUR = storage.NS_PER_HOUR
T0 = 493_000 * HOUR  # 2026-03-29T16:00Z, a whole hour


def update(recv_ts_ns, bids=(), asks=()):
    return DepthUpdate("BTCUSDT", 9, 11, 8, 1_000, 999, recv_ts_ns, 7, tuple(bids), tuple(asks))


def raw_record(recv_ts_ns, data="{}"):
    return {"kind": "depth", "recv_ts_ns": recv_ts_ns, "recv_mono_ns": 0, "data": data}


# --- rows ---


def test_update_rows_one_per_level_bids_first():
    columns = storage.update_columns(
        update(T0, bids=[(100, 1)], asks=[(101, 2), (102, 0)]), BTC, "v"
    )
    assert columns["side"] == [1, -1, -1]
    assert columns["price_ticks"] == [100, 101, 102]
    assert columns["qty_steps"] == [1, 2, 0]  # 0 kept: it is a delete
    assert columns["final_update_id"] == [11, 11, 11]
    assert columns["is_snapshot"] == [False] * 3
    assert columns["tick_size"] == ["0.10"] * 3


def test_snapshot_rows_have_null_update_chain():
    snapshot = BookSnapshot("BTCUSDT", 50, T0, bids=((100, 1),), asks=((101, 1),))
    columns = storage.snapshot_columns(snapshot, BTC, "v")
    assert columns["final_update_id"] == [50, 50]
    assert columns["first_update_id"] == [None, None]
    assert columns["prev_final_update_id"] == [None, None]
    assert columns["is_snapshot"] == [True, True]


# --- paths ---


def test_partition_path_is_hive_style_utc_hour(tmp_path):
    path = storage.partition_path(tmp_path, "binance_usdm", "BTCUSDT", T0 // HOUR, "RUN", ".x")
    assert path == (
        tmp_path / "venue=binance_usdm" / "symbol=BTCUSDT" / "date=2026-03-29" / "part-16-RUN.x"
    )


# --- raw archive ---


def test_raw_archive_rotates_hourly_and_publishes_on_close(tmp_path):
    archive = storage.RawArchive(tmp_path, "v", "S", "RUN")
    archive.write(raw_record(T0 + 1, '{"a": 1}'))
    archive.write(raw_record(T0 + HOUR + 1, '{"a": 2}'))  # next hour: first file is closed
    archive.close()

    files = storage.raw_files(tmp_path, "v", "S")
    assert [f.name for f in files] == ["part-16-RUN.jsonl.zst", "part-17-RUN.jsonl.zst"]
    assert [r["data"] for f in files for r in storage.read_raw(f)] == ['{"a": 1}', '{"a": 2}']
    assert not list(tmp_path.rglob("*.part"))


def test_clock_stepping_back_stays_in_current_file(tmp_path):
    archive = storage.RawArchive(tmp_path, "v", "S", "RUN")
    archive.write(raw_record(T0 + HOUR + 5))
    archive.write(raw_record(T0 + HOUR - 5))  # wall clock went back into the previous hour
    archive.close()

    files = storage.raw_files(tmp_path, "v", "S")
    assert [f.name for f in files] == ["part-17-RUN.jsonl.zst"]
    assert len(list(storage.read_raw(files[0]))) == 2


def test_raw_survives_a_kill_up_to_the_last_flush(tmp_path):
    archive = storage.RawArchive(tmp_path, "v", "S", "RUN")
    archive.write(raw_record(T0, '{"kept": true}'))
    archive.flush()
    archive.write(raw_record(T0, '{"lost": true}'))  # never flushed or closed: process "killed"

    (part,) = storage.raw_files(tmp_path, "v", "S")
    assert part.name.endswith(".part")
    assert [r["data"] for r in storage.read_raw(part)] == ['{"kept": true}']


# --- parquet ---


def test_parquet_round_trip_with_schema(tmp_path):
    archive = storage.ParquetArchive(tmp_path, "v", "BTCUSDT", "RUN")
    archive.write(storage.update_columns(update(T0, bids=[(100, 1)]), BTC, "v"), T0)
    archive.close()

    (path,) = tmp_path.rglob("*.parquet")
    table = pq.read_table(path)
    assert table.schema.equals(storage.DEPTH_SCHEMA)
    assert table.to_pydict()["price_ticks"] == [100]


def test_parquet_hour_without_rows_creates_no_file(tmp_path):
    archive = storage.ParquetArchive(tmp_path, "v", "S", "RUN")
    archive.close()
    assert not list(tmp_path.rglob("*"))
