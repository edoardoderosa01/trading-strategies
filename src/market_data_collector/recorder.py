"""
Persistence off the event loop: the loop hands records and events to a queue, one writer
thread compresses them and writes the files.

Why a thread: disk writes, zstd and parquet encoding block. Done on the event loop they
would delay message handling and receive timestamps. queue.Queue is thread-safe, and
put_nowait never blocks the loop. The events handed over are frozen dataclasses; raw record
dicts are never modified after they are queued, so the two threads can share them safely.

Failure policy: if the writer thread fails (disk full, permissions) or falls so far behind
that its queue fills, data is being lost. That is not retryable, so the next call from the
loop raises WriterError and the collector stops with an error.
"""

import logging
import queue
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any

from market_data_collector.core import Record
from market_data_collector.events import (
    BookDelta,
    BookSnapshot,
    CheckResult,
    DepthUpdate,
    Funding,
    Status,
    TopOfBook,
    Trade,
)
from market_data_collector.instruments import Instrument
from market_data_collector.storage import RAW_FLUSH_EVERY_NS, RawArchive, Tables

logger = logging.getLogger(__name__)

WRITER_QUEUE_MAX = 500_000  # items before WriterError (~3 min at the busiest Binance rate)
CLOSE_TIMEOUT_S = 120  # max wait for the writer thread to drain and close files

_STOP = object()  # sentinel: tells the writer thread to finish


class WriterError(Exception):
    """Persistence failed or fell behind: data would be lost, so the collector must stop"""


def new_run_id() -> str:
    """UTC start time of this process, e.g. 20261019T163030Z; sorts chronologically."""
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


class Recorder:
    """
    Raw archive + parquet tables of one venue, written by a thread. Implements core.Sink.
    Use as a context manager: `with Recorder(...) as recorder:` starts the writer thread,
    and leaving the block drains the queue and publishes every open file.
    """

    def __init__(
        self,
        root: Path,
        venue: str,
        run_id: str | None = None,
        max_queue: int = WRITER_QUEUE_MAX,
    ) -> None:
        self.run_id = run_id or new_run_id()
        self.venue = venue
        self._raw = RawArchive(root, venue, self.run_id)
        self._tables = Tables(root, venue, self.run_id)
        self._queue: queue.Queue[Any] = queue.Queue(maxsize=max_queue)
        self._thread = threading.Thread(target=self._run, name=f"recorder-{venue}", daemon=True)
        self._error: BaseException | None = None

    # --- called from the event loop (must never block) ---

    def raw(self, record: Record) -> None:
        """Archive one record (core.py) before anything is decided from it."""
        self._put(("raw", record))

    def depth_snapshot(self, snapshot: BookSnapshot, instrument: Instrument, book: str) -> None:
        self._put(("depth_snapshot", snapshot, instrument, book))

    def depth_update(self, event: DepthUpdate, instrument: Instrument, book: str) -> None:
        self._put(("depth_update", event, instrument, book))

    def depth_delta(self, delta: BookDelta, instrument: Instrument, book: str) -> None:
        self._put(("depth_delta", delta, instrument, book))

    def trade(self, trade: Trade, instrument: Instrument) -> None:
        self._put(("trade", trade, instrument))

    def top_of_book(self, tob: TopOfBook, instrument: Instrument) -> None:
        self._put(("top_of_book", tob, instrument))

    def funding(self, funding: Funding) -> None:
        self._put(("funding", funding))

    def status(self, status: Status) -> None:
        self._put(("status", status))

    def check(self, check: CheckResult) -> None:
        self._put(("check", check))

    def queue_size(self) -> int:
        return self._queue.qsize()

    def _put(self, item: tuple[Any, ...]) -> None:
        if self._error is not None:
            raise WriterError(f"writer thread failed: {self._error!r}") from self._error
        try:
            self._queue.put_nowait(item)
        except queue.Full as e:
            raise WriterError(f"writer queue full ({self._queue.maxsize} items)") from e

    # --- lifecycle ---

    def __enter__(self) -> "Recorder":
        self._thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is None:
            self.close()
            return
        # Another error is already propagating: still close, but don't replace that error.
        try:
            self.close()
        except WriterError as e:
            logger.error(f"Recorder close failed during shutdown: {e}")

    def close(self) -> None:
        """Drain the queue, publish open files, stop the thread. Blocks (shutdown only)."""
        self._queue.put(_STOP, timeout=CLOSE_TIMEOUT_S)
        self._thread.join(timeout=CLOSE_TIMEOUT_S)
        if self._thread.is_alive():
            raise WriterError(f"writer thread did not finish within {CLOSE_TIMEOUT_S} s")
        if self._error is not None:
            raise WriterError(f"writer thread failed: {self._error!r}") from self._error

    # --- writer thread ---

    def _run(self) -> None:
        next_flush_ns = time.monotonic_ns() + RAW_FLUSH_EVERY_NS
        try:
            while True:
                try:
                    item = self._queue.get(timeout=1.0)
                except queue.Empty:
                    item = None  # nothing to write: still check whether a flush is due
                if item is _STOP:
                    break
                if item is not None:
                    self._write(item)
                if time.monotonic_ns() >= next_flush_ns:
                    self._raw.flush()
                    next_flush_ns = time.monotonic_ns() + RAW_FLUSH_EVERY_NS
        except Exception as e:  # noqa: BLE001 - stored and re-raised on the loop side
            self._error = e
            logger.critical(f"Writer thread failed: {e!r}")
        finally:
            for archive in (self._raw, self._tables):
                try:
                    archive.close()
                except Exception as e:  # noqa: BLE001 - keep closing the other archive
                    self._error = self._error or e
                    logger.critical(f"Closing {type(archive).__name__} failed: {e!r}")

    def _write(self, item: tuple[Any, ...]) -> None:
        method, *args = item
        if method == "raw":
            self._raw.write(args[0])
        else:
            getattr(self._tables, method)(*args)  # same method names as the Sink interface


class NullRecorder:
    """Records nothing. For tests and dry runs."""

    venue = "null"
    run_id = "null"

    def raw(self, record: Record) -> None:
        pass

    def depth_snapshot(self, snapshot: BookSnapshot, instrument: Instrument, book: str) -> None:
        pass

    def depth_update(self, event: DepthUpdate, instrument: Instrument, book: str) -> None:
        pass

    def depth_delta(self, delta: BookDelta, instrument: Instrument, book: str) -> None:
        pass

    def trade(self, trade: Trade, instrument: Instrument) -> None:
        pass

    def top_of_book(self, tob: TopOfBook, instrument: Instrument) -> None:
        pass

    def funding(self, funding: Funding) -> None:
        pass

    def status(self, status: Status) -> None:
        pass

    def check(self, check: CheckResult) -> None:
        pass

    def queue_size(self) -> int:
        return 0
