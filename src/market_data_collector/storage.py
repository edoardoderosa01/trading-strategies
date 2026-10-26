"""
On-disk formats: the raw archive (JSON lines, zstd) and the normalised depth table (parquet).

Plain synchronous code with no threads and no event loop: the recorder's writer thread uses
it live, and replay uses it offline, so both produce files the same way.

Layout (hive-style partitions, readable by pyarrow.dataset / polars / duckdb):
    <root>/raw/venue=<v>/symbol=<s>/date=YYYY-MM-DD/part-HH-<run_id>.jsonl.zst
    <root>/parquet/depth/venue=<v>/symbol=<s>/date=YYYY-MM-DD/part-HH-<run_id>.parquet
HH is the UTC hour of recv_ts_ns. run_id (the process start time) keeps two runs in the same
hour from overwriting each other.

Crash safety: files are written as "<name>.part" and atomically renamed when their hour is
closed, so a final name always means a complete file. After a hard kill:
- raw .part files are readable up to the last flush (at most RAW_FLUSH_EVERY_NS of loss);
- parquet .part files are unreadable (no footer), but parquet is derived data: replay
  rebuilds it from the raw archive.
"""

import io
import json
import logging
import os
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd

from market_data_collector.events import BookSnapshot, DepthUpdate, Level
from market_data_collector.instruments import Instrument

logger = logging.getLogger(__name__)

NS_PER_HOUR = 3_600 * 1_000_000_000
RAW_FLUSH_EVERY_NS = 60 * 1_000_000_000  # raw data on disk is at most this old after a kill
PARQUET_ROW_GROUP_ROWS = 100_000  # rows buffered before a parquet row group is written
ZSTD_LEVEL = 3  # fast; raw JSON compresses well even at low levels

# One row per price level. Snapshot rows (is_snapshot=True) restate the whole book at
# final_update_id = the snapshot's lastUpdateId; a consumer rebuilding the book clears it
# when it meets them, then applies the following delta rows in file order.
DEPTH_SCHEMA = pa.schema(
    [
        pa.field("recv_ts_ns", pa.int64(), nullable=False),  # local wall clock, UTC
        pa.field("recv_mono_ns", pa.int64()),  # monotonic; null on snapshot rows
        pa.field("exch_event_ts_ms", pa.int64()),  # Binance E
        pa.field("exch_txn_ts_ms", pa.int64()),  # Binance T
        pa.field("venue", pa.string(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("first_update_id", pa.int64()),  # U; null on snapshot rows
        pa.field("final_update_id", pa.int64(), nullable=False),  # u, or snapshot lastUpdateId
        pa.field("prev_final_update_id", pa.int64()),  # pu; null on snapshot rows
        pa.field("side", pa.int8(), nullable=False),  # +1 bid, -1 ask
        pa.field("price_ticks", pa.int64(), nullable=False),
        pa.field("qty_steps", pa.int64(), nullable=False),  # absolute quantity; 0 = delete
        pa.field("is_snapshot", pa.bool_(), nullable=False),
        pa.field("tick_size", pa.string(), nullable=False),  # price = price_ticks * tick_size
        pa.field("step_size", pa.string(), nullable=False),  # qty = qty_steps * step_size
    ]
)

Columns = dict[str, list[Any]]


# --- rows ---


def _level_columns(
    bids: tuple[Level, ...], asks: tuple[Level, ...], constants: dict[str, Any]
) -> Columns:
    """
    Columns for one message: one row per level, bids then asks, same constants on every row.
    """
    n_rows = len(bids) + len(asks)
    columns: Columns = {name: [value] * n_rows for name, value in constants.items()}
    columns["side"] = [1] * len(bids) + [-1] * len(asks)
    columns["price_ticks"] = [price for price, _ in bids] + [price for price, _ in asks]
    columns["qty_steps"] = [qty for _, qty in bids] + [qty for _, qty in asks]
    return columns


def update_columns(event: DepthUpdate, instrument: Instrument, venue: str) -> Columns:
    """Rows of one applied diff-depth event. O(k) for k levels."""
    return _level_columns(
        event.bids,
        event.asks,
        {
            "recv_ts_ns": event.recv_ts_ns,
            "recv_mono_ns": event.recv_mono_ns,
            "exch_event_ts_ms": event.exch_event_ts_ms,
            "exch_txn_ts_ms": event.exch_txn_ts_ms,
            "venue": venue,
            "symbol": event.symbol,
            "first_update_id": event.first_update_id,
            "final_update_id": event.final_update_id,
            "prev_final_update_id": event.prev_final_update_id,
            "is_snapshot": False,
            "tick_size": str(instrument.tick_size),
            "step_size": str(instrument.step_size),
        },
    )


def snapshot_columns(snapshot: BookSnapshot, instrument: Instrument, venue: str) -> Columns:
    """Rows of one loaded REST snapshot. O(L) for L levels."""
    return _level_columns(
        snapshot.bids,
        snapshot.asks,
        {
            "recv_ts_ns": snapshot.recv_ts_ns,
            "recv_mono_ns": None,
            "exch_event_ts_ms": snapshot.exch_event_ts_ms,
            "exch_txn_ts_ms": snapshot.exch_txn_ts_ms,
            "venue": venue,
            "symbol": snapshot.symbol,
            "first_update_id": None,
            "final_update_id": snapshot.last_update_id,
            "prev_final_update_id": None,
            "is_snapshot": True,
            "tick_size": str(instrument.tick_size),
            "step_size": str(instrument.step_size),
        },
    )


# --- paths ---


def hour_of(recv_ts_ns: int) -> int:
    """Hours since the Unix epoch (UTC) of a nanosecond timestamp."""
    return recv_ts_ns // NS_PER_HOUR


def partition_path(
    base: Path, venue: str, symbol: str, hour: int, run_id: str, suffix: str
) -> Path:
    """Final path of one hourly file, e.g. .../date=2026-10-19/part-16-<run_id>.parquet."""
    start = datetime.fromtimestamp(hour * 3_600, tz=UTC)
    return (
        base
        / f"venue={venue}"
        / f"symbol={symbol}"
        / f"date={start:%Y-%m-%d}"
        / f"part-{start:%H}-{run_id}{suffix}"
    )


def _part(path: Path) -> Path:
    """Temporary name of a file while it is being written."""
    return path.with_name(path.name + ".part")


def _publish(part_path: Path, final_path: Path) -> None:
    """fsync, then atomically rename .part -> final (os.replace is atomic on one filesystem)."""
    with open(part_path, "rb+") as fh:
        os.fsync(fh.fileno())
    os.replace(part_path, final_path)


# --- hourly files ---


class _HourlyFile:
    """
    Routes writes to one file per UTC hour of recv_ts_ns. Hours only move forward: if the
    wall clock steps back, writes stay in the current file instead of reopening a closed one.
    """

    def __init__(self, base: Path, venue: str, symbol: str, run_id: str, suffix: str) -> None:
        self._base, self._venue, self._symbol = base, venue, symbol
        self._run_id, self._suffix = run_id, suffix
        self._hour: int | None = None
        self._final_path: Path | None = None

    def _route(self, recv_ts_ns: int) -> None:
        hour = hour_of(recv_ts_ns)
        if self._hour is not None and hour <= self._hour:
            return
        if self._final_path is not None:
            self._close_file()
        self._hour = hour
        self._final_path = partition_path(
            self._base, self._venue, self._symbol, hour, self._run_id, self._suffix
        )
        self._final_path.parent.mkdir(parents=True, exist_ok=True)
        self._open_file(_part(self._final_path))

    def close(self) -> None:
        """Finish and publish the open file, if any."""
        if self._final_path is not None:
            self._close_file()
            self._final_path = None

    def _open_file(self, part_path: Path) -> None:
        raise NotImplementedError

    def _close_file(self) -> None:
        raise NotImplementedError


class RawArchive(_HourlyFile):
    """
    Raw archive: one JSON object per line, zstd-compressed, hourly.
    Record: {"kind": "depth"|"snapshot"|"instrument", "recv_ts_ns", "recv_mono_ns", "data"},
    where data is the payload text (WebSocket text verbatim; REST JSON re-serialised compactly).
    """

    def __init__(self, root: Path, venue: str, symbol: str, run_id: str) -> None:
        super().__init__(root / "raw", venue, symbol, run_id, ".jsonl.zst")
        self._fh: Any = None
        self._writer: Any = None  # zstd stream writer wrapping self._fh

    def write(self, record: dict[str, Any]) -> None:
        self._route(record["recv_ts_ns"])
        line = json.dumps(record, separators=(",", ":")) + "\n"
        self._writer.write(line.encode())

    def flush(self) -> None:
        """
        End the current zstd block and push it to disk, so everything written so far
        survives a kill. Called periodically by the writer thread.
        """
        if self._writer is not None:
            self._writer.flush(zstd.FLUSH_BLOCK)
            os.fsync(self._fh.fileno())

    def _open_file(self, part_path: Path) -> None:
        self._fh = open(part_path, "wb")  # noqa: SIM115 - stays open for the whole hour
        self._writer = zstd.ZstdCompressor(level=ZSTD_LEVEL).stream_writer(self._fh)

    def _close_file(self) -> None:
        self._writer.close()  # ends the zstd frame and closes the file
        self._writer = None
        assert self._final_path is not None
        _publish(_part(self._final_path), self._final_path)


class ParquetArchive(_HourlyFile):
    """
    Normalised depth table, hourly, schema DEPTH_SCHEMA. Rows are buffered and written as
    row groups of PARQUET_ROW_GROUP_ROWS; the file is readable only after close (footer).
    """

    def __init__(self, root: Path, venue: str, symbol: str, run_id: str) -> None:
        super().__init__(root / "parquet" / "depth", venue, symbol, run_id, ".parquet")
        self._writer: pq.ParquetWriter | None = None
        self._buffer: Columns = {name: [] for name in DEPTH_SCHEMA.names}
        self._buffered_rows = 0

    def write(self, columns: Columns, recv_ts_ns: int) -> None:
        self._route(recv_ts_ns)
        for name in DEPTH_SCHEMA.names:
            self._buffer[name].extend(columns[name])
        self._buffered_rows += len(columns["side"])
        if self._buffered_rows >= PARQUET_ROW_GROUP_ROWS:
            self._write_row_group()

    def _write_row_group(self) -> None:
        if self._buffered_rows == 0 or self._writer is None:
            return
        self._writer.write_batch(pa.RecordBatch.from_pydict(self._buffer, schema=DEPTH_SCHEMA))
        self._buffer = {name: [] for name in DEPTH_SCHEMA.names}
        self._buffered_rows = 0

    def _open_file(self, part_path: Path) -> None:
        self._writer = pq.ParquetWriter(part_path, DEPTH_SCHEMA, compression="zstd")

    def _close_file(self) -> None:
        self._write_row_group()
        assert self._writer is not None and self._final_path is not None
        self._writer.close()  # writes the footer: only now is the file readable
        self._writer = None
        _publish(_part(self._final_path), self._final_path)


# --- reading ---


def raw_files(root: Path, venue: str, symbol: str) -> list[Path]:
    """
    All raw files of one venue/symbol, finished and unfinished (.part), in time order:
    date directory, then hour, then run start time, all of which sort as text.
    """
    base = root / "raw" / f"venue={venue}" / f"symbol={symbol}"
    files = list(base.glob("date=*/part-*.jsonl.zst")) + list(
        base.glob("date=*/part-*.jsonl.zst.part")
    )
    return sorted(files, key=lambda path: str(path).removesuffix(".part"))


def read_raw(path: Path) -> Iterator[dict[str, Any]]:
    """
    Yield the records of one raw file. A .part file left by a hard kill ends after the last
    flush; reading stops cleanly there instead of failing.
    """
    with open(path, "rb") as fh:
        reader = zstd.ZstdDecompressor().stream_reader(fh, read_across_frames=True)
        text = io.TextIOWrapper(reader, encoding="utf-8")
        try:
            for line in text:
                if not line.endswith("\n"):
                    logger.warning(f"{path}: truncated last line ignored")
                    return
                yield json.loads(line)
        except zstd.ZstdError as e:
            logger.warning(f"{path}: compressed stream ends early ({e}), stopping there")
