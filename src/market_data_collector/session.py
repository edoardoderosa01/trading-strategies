"""
One Binance diff-depth book from one snapshot: order book, crossed-book check, checkpoints,
REST-consistency checks, and what gets recorded.

Driven by binance_core.BinanceCore, live and in replay, so the parquet written live and the
parquet rebuilt from the raw archive come from the same decisions.
"""

from market_data_collector.core import Sink
from market_data_collector.events import BookSnapshot, CheckResult, DepthUpdate
from market_data_collector.instruments import Instrument
from market_data_collector.orderbook import CrossedBookError, OrderBook
from market_data_collector.storage import hour_of

CHECK_LEVELS = 20  # levels per side compared by the REST-consistency check
MAX_PENDING_CHECKS = 3  # checks waiting for the stream to catch up with their snapshot


def snapshot_is_aligned(snapshot: BookSnapshot, first_update_id: int) -> bool:
    """
    True if the snapshot is not older than the first buffered event (lastUpdateId >= U).
    Otherwise events between the snapshot and the stream are missing: fetch a newer snapshot.
    """
    assert snapshot.last_update_id is not None
    return snapshot.last_update_id >= first_update_id


class BookSession:
    """
    One book from one snapshot. Records the snapshot and every applied event, in order;
    events older than the snapshot are not recorded (they are already inside it).

    Checkpoints: when an event falls in a later UTC hour (receive time) than the previous
    one, the whole book is first recorded as snapshot rows, so every hourly parquet file
    can rebuild the book without reading earlier files.
    """

    def __init__(self, instrument: Instrument, sink: Sink, book_name: str) -> None:
        self.instrument = instrument
        self.book = OrderBook()
        self.book_name = book_name
        self._sink = sink
        self._hour: int | None = None
        self._loaded_id: int | None = None  # lastUpdateId of the loaded snapshot
        self._pending_checks: list[BookSnapshot] = []
        self.applied = 0  # events applied since the snapshot

    def load_snapshot(self, snapshot: BookSnapshot) -> None:
        self.book.load_snapshot(snapshot)
        self._loaded_id = snapshot.last_update_id
        self._sink.depth_snapshot(snapshot, self.instrument, self.book_name)
        self._hour = hour_of(snapshot.recv_ts_ns)

    def apply(self, event: DepthUpdate) -> bool:
        """
        Apply one event. Return False if it was older than the snapshot.
        Raise OrderBookGapError on a gap, CrossedBookError if the book is crossed after it;
        in both cases the event is not recorded.
        """
        hour = hour_of(event.recv_ts_ns)
        if self._hour is not None and hour > self._hour:
            checkpoint = self.book.checkpoint(
                self.instrument.symbol, event.recv_ts_ns, event.recv_mono_ns
            )
            self._sink.depth_snapshot(checkpoint, self.instrument, self.book_name)
            self._hour = hour
        if not self.book.apply_update(event):
            return False
        if self.book.is_crossed():
            raise CrossedBookError(
                f"{self.instrument.symbol}: best bid {self.book.best_bid()} >= best ask "
                f"{self.book.best_ask()} after update u={event.final_update_id}"
            )
        self._sink.depth_update(event, self.instrument, self.book_name)
        self.applied += 1
        self._run_checks()
        return True

    def add_check(self, snapshot: BookSnapshot) -> None:
        """
        Queue a REST-consistency check. It runs as soon as the book has applied every event
        up to the snapshot's lastUpdateId (immediately if it already has). A check older
        than the loaded snapshot is dropped: levels changed in between are not tracked.
        """
        assert snapshot.last_update_id is not None
        if self._loaded_id is None or snapshot.last_update_id < self._loaded_id:
            return
        if len(self._pending_checks) < MAX_PENDING_CHECKS:
            self._pending_checks.append(snapshot)
        self._run_checks()

    def _run_checks(self) -> None:
        book_id = self.book.last_update_id
        while self._pending_checks and book_id is not None:
            snapshot = self._pending_checks[0]
            assert snapshot.last_update_id is not None
            if book_id < snapshot.last_update_id:
                return  # the stream has not reached the snapshot yet
            self._pending_checks.pop(0)
            result = self.book.compare(snapshot, CHECK_LEVELS)
            self._sink.check(
                CheckResult(
                    symbol=self.instrument.symbol,
                    book=self.book_name,
                    recv_ts_ns=snapshot.recv_ts_ns,
                    snapshot_update_id=snapshot.last_update_id,
                    book_update_id=book_id,
                    levels_compared=result.compared,
                    levels_excluded=result.excluded,
                    mismatches=result.mismatches,
                    detail="; ".join(result.examples) or None,
                )
            )
