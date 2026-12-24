"""
On-disk formats: the raw archive (JSON lines, zstd) and the normalised tables (parquet).

Plain synchronous code with no threads and no event loop: the recorder's writer thread uses
it live, and replay uses it offline, so both produce files the same way.

Layout (hive-style partitions, readable by pyarrow.dataset / polars / duckdb):
    <root>/raw/venue=<v>/date=YYYY-MM-DD/part-HH-<run_id>.jsonl.zst
    <root>/parquet/depth/venue=<v>/symbol=<s>/book=<b>/date=YYYY-MM-DD/part-HH-<run_id>.parquet
    <root>/parquet/<table>/venue=<v>/symbol=<s>/date=YYYY-MM-DD/part-HH-<run_id>.parquet
for <table> in trades, bbo, funding, status, checks. HH is the UTC hour of recv_ts_ns.
run_id (the process start time) keeps two runs in the same hour from overwriting each other.
The raw archive is per venue, not per symbol: it is the exact sequence of records one
process saw, which is what replay needs to reproduce its decisions.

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
from collections.abc import Iterator, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd

from market_data_collector.events import (
    BookDelta,
    BookSnapshot,
    CheckResult,
    DepthUpdate,
    Funding,
    Level,
    OrderCounts,
    Status,
    TopOfBook,
    Trade,
)
from market_data_collector.instruments import Instrument

logger = logging.getLogger(__name__)

NS_PER_HOUR = 3_600 * 1_000_000_000
RAW_FLUSH_EVERY_NS = 60 * 1_000_000_000  # raw data on disk is at most this old after a kill
PARQUET_ROW_GROUP_ROWS = 100_000  # rows buffered before a parquet row group is written
# Raw JSON: level 9 is ~13x vs ~10.5x at level 3 for ~0.7 % of one core at Binance's full
# rate (measured 2026-10-26); levels above 9 gain almost nothing.
ZSTD_LEVEL = 9

# Exact decimals for values that are not on a price grid (mark/index prices, funding rates).
# Parsers reject more than DECIMAL_SCALE fractional digits, so writing never has to round.
DECIMAL_SCALE = 18
DECIMAL = pa.decimal128(38, DECIMAL_SCALE)


def _f(name: str, kind: pa.DataType, nullable: bool = True) -> pa.Field:
    return pa.field(name, kind, nullable=nullable)


_RECV = [_f("recv_ts_ns", pa.int64(), False), _f("recv_mono_ns", pa.int64())]
_KEY = [_f("venue", pa.string(), False), _f("symbol", pa.string(), False)]
_GRID = [_f("tick_size", pa.string(), False), _f("step_size", pa.string(), False)]

# One row per price level. Snapshot rows (is_snapshot=True) restate the whole visible book:
# a consumer rebuilding the book clears it when it meets a block of them, then applies the
# following delta rows in file order. Every hourly file starts with a checkpoint snapshot
# when the book was live at that moment, so each file can be read on its own.
DEPTH_SCHEMA = pa.schema(
    [
        *_RECV,
        _f("exch_event_ts_ms", pa.int64()),  # Binance E; Hyperliquid time
        _f("exch_txn_ts_ms", pa.int64()),  # Binance T
        *_KEY,
        _f("book", pa.string(), False),  # "full" (Binance diff depth), "top20", "top5"
        _f("first_update_id", pa.int64()),  # Binance U; null on snapshot rows and Hyperliquid
        _f("final_update_id", pa.int64()),  # Binance u, or the snapshot's lastUpdateId
        _f("prev_final_update_id", pa.int64()),  # Binance pu
        _f("side", pa.int8(), False),  # +1 bid, -1 ask
        _f("price_ticks", pa.int64(), False),
        _f("qty_steps", pa.int64(), False),  # absolute quantity; 0 = level removed
        _f("n_orders", pa.int32()),  # orders at the level (Hyperliquid only)
        _f("is_snapshot", pa.bool_(), False),
        *_GRID,  # price = price_ticks * tick_size, qty = qty_steps * step_size
    ]
)

TRADES_SCHEMA = pa.schema(
    [
        *_RECV,
        _f("exch_event_ts_ms", pa.int64()),
        _f("exch_trade_ts_ms", pa.int64(), False),
        *_KEY,
        _f("trade_id", pa.int64(), False),
        _f("first_trade_id", pa.int64()),
        _f("last_trade_id", pa.int64()),
        _f("price_ticks", pa.int64(), False),
        _f("qty_steps", pa.int64(), False),
        _f("qty_ex_rpi_steps", pa.int64()),  # Binance nq; null on Hyperliquid
        _f("aggressor", pa.int8(), False),  # +1 taker bought, -1 taker sold
        *_GRID,
    ]
)

BBO_SCHEMA = pa.schema(
    [
        *_RECV,
        _f("exch_event_ts_ms", pa.int64()),
        _f("exch_txn_ts_ms", pa.int64()),
        *_KEY,
        _f("update_id", pa.int64()),
        _f("bid_price_ticks", pa.int64()),
        _f("bid_qty_steps", pa.int64()),
        _f("ask_price_ticks", pa.int64()),
        _f("ask_qty_steps", pa.int64()),
        _f("bid_orders", pa.int32()),
        _f("ask_orders", pa.int32()),
        *_GRID,
    ]
)

FUNDING_SCHEMA = pa.schema(
    [
        *_RECV,
        _f("exch_event_ts_ms", pa.int64()),
        *_KEY,
        _f("mark_px", DECIMAL),
        _f("index_px", DECIMAL),
        _f("mid_px", DECIMAL),
        _f("funding_rate", DECIMAL),  # venue-native rate per funding interval
        _f("premium", DECIMAL),
        _f("open_interest", DECIMAL),
        _f("next_funding_ts_ms", pa.int64()),
    ]
)

STATUS_SCHEMA = pa.schema(
    [
        _f("recv_ts_ns", pa.int64(), False),
        *_KEY,
        _f("book", pa.string(), False),
        _f("state", pa.string(), False),
        _f("reason", pa.string(), False),
    ]
)

CHECKS_SCHEMA = pa.schema(
    [
        _f("recv_ts_ns", pa.int64(), False),
        *_KEY,
        _f("book", pa.string(), False),
        _f("snapshot_update_id", pa.int64(), False),
        _f("book_update_id", pa.int64(), False),
        _f("levels_compared", pa.int32(), False),
        _f("levels_excluded", pa.int32(), False),
        _f("mismatches", pa.int32(), False),
        _f("detail", pa.string()),
    ]
)

SCHEMAS = {
    "depth": DEPTH_SCHEMA,
    "trades": TRADES_SCHEMA,
    "bbo": BBO_SCHEMA,
    "funding": FUNDING_SCHEMA,
    "status": STATUS_SCHEMA,
    "checks": CHECKS_SCHEMA,
}

# Time-series tables (one row per message) compress ~2x better with delta encoding of the
# integer columns: timestamps and ids grow by small steps. Depth is better with the default
# dictionary encoding (prices jump between levels within a message). Measured 2026-10-26.
DELTA_ENCODED_TABLES = {"bbo", "trades", "funding"}

Columns = dict[str, list[Any]]


def _writer_options(table: str) -> dict[str, Any]:
    if table not in DELTA_ENCODED_TABLES:
        return {}
    schema = SCHEMAS[table]
    ints = [f.name for f in schema if pa.types.is_integer(f.type)]
    return {
        "use_dictionary": [name for name in schema.names if name not in ints],
        "column_encoding": dict.fromkeys(ints, "DELTA_BINARY_PACKED"),
    }


# --- rows ---


def _level_columns(
    bids: tuple[Level, ...],
    asks: tuple[Level, ...],
    bid_orders: OrderCounts,
    ask_orders: OrderCounts,
    constants: dict[str, Any],
) -> Columns:
    """
    Columns for one book message: one row per level, bids then asks, same constants on
    every row. O(k) for k levels.
    """
    n_rows = len(bids) + len(asks)
    columns: Columns = {name: [value] * n_rows for name, value in constants.items()}
    columns["side"] = [1] * len(bids) + [-1] * len(asks)
    columns["price_ticks"] = [price for price, _ in bids] + [price for price, _ in asks]
    columns["qty_steps"] = [qty for _, qty in bids] + [qty for _, qty in asks]
    columns["n_orders"] = list(bid_orders or [None] * len(bids)) + list(
        ask_orders or [None] * len(asks)
    )
    return columns


def _grid(instrument: Instrument) -> dict[str, str]:
    return {"tick_size": str(instrument.tick_size), "step_size": str(instrument.step_size)}


def update_columns(event: DepthUpdate, instrument: Instrument, venue: str, book: str) -> Columns:
    """Rows of one applied Binance diff-depth event."""
    return _level_columns(
        event.bids,
        event.asks,
        None,
        None,
        {
            "recv_ts_ns": event.recv_ts_ns,
            "recv_mono_ns": event.recv_mono_ns,
            "exch_event_ts_ms": event.exch_event_ts_ms,
            "exch_txn_ts_ms": event.exch_txn_ts_ms,
            "venue": venue,
            "symbol": event.symbol,
            "book": book,
            "first_update_id": event.first_update_id,
            "final_update_id": event.final_update_id,
            "prev_final_update_id": event.prev_final_update_id,
            "is_snapshot": False,
            **_grid(instrument),
        },
    )


def delta_columns(delta: BookDelta, instrument: Instrument, venue: str, book: str) -> Columns:
    """Rows of one derived delta (consecutive snapshots of a snapshot-only feed)."""
    return _level_columns(
        delta.bids,
        delta.asks,
        delta.bid_orders,
        delta.ask_orders,
        {
            "recv_ts_ns": delta.recv_ts_ns,
            "recv_mono_ns": delta.recv_mono_ns,
            "exch_event_ts_ms": delta.exch_event_ts_ms,
            "exch_txn_ts_ms": None,
            "venue": venue,
            "symbol": delta.symbol,
            "book": book,
            "first_update_id": None,
            "final_update_id": None,
            "prev_final_update_id": None,
            "is_snapshot": False,
            **_grid(instrument),
        },
    )


def snapshot_columns(
    snapshot: BookSnapshot, instrument: Instrument, venue: str, book: str
) -> Columns:
    """Rows of one loaded snapshot or checkpoint. O(L) for L levels."""
    return _level_columns(
        snapshot.bids,
        snapshot.asks,
        snapshot.bid_orders,
        snapshot.ask_orders,
        {
            "recv_ts_ns": snapshot.recv_ts_ns,
            "recv_mono_ns": snapshot.recv_mono_ns,
            "exch_event_ts_ms": snapshot.exch_event_ts_ms,
            "exch_txn_ts_ms": snapshot.exch_txn_ts_ms,
            "venue": venue,
            "symbol": snapshot.symbol,
            "book": book,
            "first_update_id": None,
            "final_update_id": snapshot.last_update_id,
            "prev_final_update_id": None,
            "is_snapshot": True,
            **_grid(instrument),
        },
    )


def _one_row(values: dict[str, Any]) -> Columns:
    return {name: [value] for name, value in values.items()}


def trade_columns(trade: Trade, instrument: Instrument, venue: str) -> Columns:
    return _one_row(
        {
            "recv_ts_ns": trade.recv_ts_ns,
            "recv_mono_ns": trade.recv_mono_ns,
            "exch_event_ts_ms": trade.exch_event_ts_ms,
            "exch_trade_ts_ms": trade.exch_trade_ts_ms,
            "venue": venue,
            "symbol": trade.symbol,
            "trade_id": trade.trade_id,
            "first_trade_id": trade.first_trade_id,
            "last_trade_id": trade.last_trade_id,
            "price_ticks": trade.price_ticks,
            "qty_steps": trade.qty_steps,
            "qty_ex_rpi_steps": trade.qty_ex_rpi_steps,
            "aggressor": trade.aggressor,
            **_grid(instrument),
        }
    )


def bbo_columns(tob: TopOfBook, instrument: Instrument, venue: str) -> Columns:
    bid = tob.bid or (None, None)
    ask = tob.ask or (None, None)
    return _one_row(
        {
            "recv_ts_ns": tob.recv_ts_ns,
            "recv_mono_ns": tob.recv_mono_ns,
            "exch_event_ts_ms": tob.exch_event_ts_ms,
            "exch_txn_ts_ms": tob.exch_txn_ts_ms,
            "venue": venue,
            "symbol": tob.symbol,
            "update_id": tob.update_id,
            "bid_price_ticks": bid[0],
            "bid_qty_steps": bid[1],
            "ask_price_ticks": ask[0],
            "ask_qty_steps": ask[1],
            "bid_orders": tob.bid_orders,
            "ask_orders": tob.ask_orders,
            **_grid(instrument),
        }
    )


def funding_columns(funding: Funding, venue: str) -> Columns:
    return _one_row(
        {
            "recv_ts_ns": funding.recv_ts_ns,
            "recv_mono_ns": funding.recv_mono_ns,
            "exch_event_ts_ms": funding.exch_event_ts_ms,
            "venue": venue,
            "symbol": funding.symbol,
            "mark_px": funding.mark_px,
            "index_px": funding.index_px,
            "mid_px": funding.mid_px,
            "funding_rate": funding.funding_rate,
            "premium": funding.premium,
            "open_interest": funding.open_interest,
            "next_funding_ts_ms": funding.next_funding_ts_ms,
        }
    )


def status_columns(status: Status, venue: str) -> Columns:
    return _one_row(
        {
            "recv_ts_ns": status.recv_ts_ns,
            "venue": venue,
            "symbol": status.symbol,
            "book": status.book,
            "state": status.state,
            "reason": status.reason,
        }
    )


def check_columns(check: CheckResult, venue: str) -> Columns:
    return _one_row(
        {
            "recv_ts_ns": check.recv_ts_ns,
            "venue": venue,
            "symbol": check.symbol,
            "book": check.book,
            "snapshot_update_id": check.snapshot_update_id,
            "book_update_id": check.book_update_id,
            "levels_compared": check.levels_compared,
            "levels_excluded": check.levels_excluded,
            "mismatches": check.mismatches,
            "detail": check.detail,
        }
    )


def decimal_fits(value: Decimal) -> bool:
    """True if value is finite and has at most DECIMAL_SCALE fractional digits."""
    if not value.is_finite():
        return False
    exponent = value.as_tuple().exponent
    return isinstance(exponent, int) and exponent >= -DECIMAL_SCALE


# --- paths ---


def hour_of(recv_ts_ns: int) -> int:
    """Hours since the Unix epoch (UTC) of a nanosecond timestamp."""
    return recv_ts_ns // NS_PER_HOUR


def partition_path(
    base: Path, partitions: Sequence[tuple[str, str]], hour: int, run_id: str, suffix: str
) -> Path:
    """Final path of one hourly file, e.g. .../venue=v/date=2026-10-19/part-16-<run_id>.parquet."""
    start = datetime.fromtimestamp(hour * 3_600, tz=UTC)
    path = base
    for key, value in partitions:
        path = path / f"{key}={value}"
    return path / f"date={start:%Y-%m-%d}" / f"part-{start:%H}-{run_id}{suffix}"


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

    def __init__(
        self, base: Path, partitions: Sequence[tuple[str, str]], run_id: str, suffix: str
    ) -> None:
        self._base, self._partitions = base, tuple(partitions)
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
            self._base, self._partitions, hour, self._run_id, self._suffix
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
    Raw archive of one venue: one JSON object per line, zstd-compressed, hourly.
    Record: {"kind", "recv_ts_ns", "recv_mono_ns", "data", ...}, where data is the payload
    text (WebSocket text verbatim; REST JSON re-serialised compactly). Kinds: core.py.
    """

    def __init__(self, root: Path, venue: str, run_id: str) -> None:
        super().__init__(root / "raw", [("venue", venue)], run_id, ".jsonl.zst")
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
    One table partition (e.g. depth of BTCUSDT, book "full"), hourly. Rows are buffered and
    written as row groups of PARQUET_ROW_GROUP_ROWS; a file is readable only after close.
    """

    def __init__(
        self,
        root: Path,
        table: str,
        partitions: Sequence[tuple[str, str]],
        run_id: str,
    ) -> None:
        super().__init__(root / "parquet" / table, partitions, run_id, ".parquet")
        self._schema = SCHEMAS[table]
        self._options = _writer_options(table)
        self._writer: pq.ParquetWriter | None = None
        self._buffer: Columns = {name: [] for name in self._schema.names}
        self._buffered_rows = 0

    def write(self, columns: Columns, recv_ts_ns: int) -> None:
        self._route(recv_ts_ns)
        for name in self._schema.names:
            self._buffer[name].extend(columns[name])
        self._buffered_rows += len(columns["recv_ts_ns"])
        if self._buffered_rows >= PARQUET_ROW_GROUP_ROWS:
            self._write_row_group()

    def _write_row_group(self) -> None:
        if self._buffered_rows == 0 or self._writer is None:
            return
        batch = pa.RecordBatch.from_pydict(self._buffer, schema=self._schema)
        self._writer.write_batch(batch)
        self._buffer = {name: [] for name in self._schema.names}
        self._buffered_rows = 0

    def _open_file(self, part_path: Path) -> None:
        self._writer = pq.ParquetWriter(
            part_path, self._schema, compression="zstd", **self._options
        )

    def _close_file(self) -> None:
        self._write_row_group()
        assert self._writer is not None and self._final_path is not None
        self._writer.close()  # writes the footer: only now is the file readable
        self._writer = None
        _publish(_part(self._final_path), self._final_path)


class Tables:
    """
    All parquet tables of one venue and run: one ParquetArchive per table partition, opened
    on first use. Implements the venue cores' Sink interface synchronously: replay calls it
    directly, the live Recorder calls it from its writer thread.

    first_hour (hours since the epoch, replay only): rows before it are not written, unless
    that partition has already started, which is where a live clock stepping back puts them.
    """

    def __init__(self, root: Path, venue: str, run_id: str, first_hour: int | None = None) -> None:
        self._root, self.venue, self._run_id = root, venue, run_id
        self._first_hour = first_hour
        self._archives: dict[tuple[str, str, str | None], ParquetArchive] = {}

    def _write(
        self, table: str, symbol: str, book: str | None, columns: Columns, recv_ts_ns: int
    ) -> None:
        key = (table, symbol, book)
        archive = self._archives.get(key)
        if archive is None:
            if self._first_hour is not None and hour_of(recv_ts_ns) < self._first_hour:
                return
            partitions = [("venue", self.venue), ("symbol", symbol)]
            if book is not None:
                partitions.append(("book", book))
            archive = ParquetArchive(self._root, table, partitions, self._run_id)
            self._archives[key] = archive
        archive.write(columns, recv_ts_ns)

    def depth_snapshot(self, snapshot: BookSnapshot, instrument: Instrument, book: str) -> None:
        columns = snapshot_columns(snapshot, instrument, self.venue, book)
        self._write("depth", snapshot.symbol, book, columns, snapshot.recv_ts_ns)

    def depth_update(self, event: DepthUpdate, instrument: Instrument, book: str) -> None:
        columns = update_columns(event, instrument, self.venue, book)
        self._write("depth", event.symbol, book, columns, event.recv_ts_ns)

    def depth_delta(self, delta: BookDelta, instrument: Instrument, book: str) -> None:
        columns = delta_columns(delta, instrument, self.venue, book)
        self._write("depth", delta.symbol, book, columns, delta.recv_ts_ns)

    def trade(self, trade: Trade, instrument: Instrument) -> None:
        columns = trade_columns(trade, instrument, self.venue)
        self._write("trades", trade.symbol, None, columns, trade.recv_ts_ns)

    def top_of_book(self, tob: TopOfBook, instrument: Instrument) -> None:
        columns = bbo_columns(tob, instrument, self.venue)
        self._write("bbo", tob.symbol, None, columns, tob.recv_ts_ns)

    def funding(self, funding: Funding) -> None:
        columns = funding_columns(funding, self.venue)
        self._write("funding", funding.symbol, None, columns, funding.recv_ts_ns)

    def status(self, status: Status) -> None:
        columns = status_columns(status, self.venue)
        self._write("status", status.symbol, None, columns, status.recv_ts_ns)

    def check(self, check: CheckResult) -> None:
        columns = check_columns(check, self.venue)
        self._write("checks", check.symbol, None, columns, check.recv_ts_ns)

    def close(self) -> None:
        """Publish every open file. Closes all of them even if one fails, then re-raises."""
        first_error: Exception | None = None
        for archive in self._archives.values():
            try:
                archive.close()
            except Exception as e:  # noqa: BLE001 - keep closing the others
                logger.critical(f"Closing {archive._final_path} failed: {e!r}")
                first_error = first_error or e
        if first_error is not None:
            raise first_error


# --- reading ---


def unfinished_files(root: Path) -> list[Path]:
    """
    .part files under root: left by a run that was killed (crash, power loss, SIGKILL).
    Raw ones are readable up to their last flush; parquet ones have no footer and must be
    rebuilt with replay. Call it before a new run starts writing.
    """
    return sorted(root.rglob("*.part")) if root.exists() else []


def raw_files(root: Path, venue: str) -> list[Path]:
    """
    All raw files of one venue, finished and unfinished (.part), in time order:
    date directory, then hour, then run start time, all of which sort as text.
    """
    base = root / "raw" / f"venue={venue}"
    files = list(base.glob("date=*/part-*.jsonl.zst")) + list(
        base.glob("date=*/part-*.jsonl.zst.part")
    )
    return sorted(files, key=lambda path: str(path).removesuffix(".part"))


def raw_runs(root: Path, venue: str) -> dict[str, list[Path]]:
    """
    Raw files grouped by run (one collector process), in time order. A run is the unit of
    replay: its first record is "start", and nothing in it depends on another run.
    """
    runs: dict[str, list[Path]] = {}
    for path in raw_files(root, venue):
        run_id = path.name.removesuffix(".part").removesuffix(".jsonl.zst").split("-", 2)[2]
        runs.setdefault(run_id, []).append(path)
    return runs


def file_date(path: Path) -> date:
    """UTC date of an hourly file, from its date=YYYY-MM-DD directory."""
    return date.fromisoformat(path.parent.name.removeprefix("date="))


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
