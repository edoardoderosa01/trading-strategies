"""
The synchronous core of one attempt: order book, crossed-book check, and what gets recorded.

The live consumer (main.py) and replay (replay.py) both drive a BookSession, so the parquet
written live and the parquet rebuilt from the raw archive come from the same decisions.
Everything asynchronous (sockets, REST, timeouts) stays outside this module.
"""

from typing import Protocol

from market_data_collector.events import BookSnapshot, DepthUpdate
from market_data_collector.instruments import Instrument
from market_data_collector.orderbook import CrossedBookError, OrderBook


class BookSink(Protocol):
    """Where a session sends what it applied: the live Recorder, or replay's parquet writer."""

    def snapshot(self, snapshot: BookSnapshot, instrument: Instrument) -> None: ...

    def update(self, event: DepthUpdate, instrument: Instrument) -> None: ...


def snapshot_is_aligned(snapshot: BookSnapshot, first_update_id: int) -> bool:
    """
    True if the snapshot is not older than the first buffered event (lastUpdateId >= U).
    Otherwise events between the snapshot and the stream are missing: fetch a newer snapshot.
    """
    return snapshot.last_update_id >= first_update_id


class BookSession:
    """
    One book from one snapshot. Records the snapshot and every applied event, in order;
    events older than the snapshot are not recorded (they are already inside it).
    """

    def __init__(self, instrument: Instrument, sink: BookSink) -> None:
        self.instrument = instrument
        self.book = OrderBook()
        self._sink = sink
        self.applied = 0  # events applied since the snapshot

    def load_snapshot(self, snapshot: BookSnapshot) -> None:
        self.book.load_snapshot(snapshot)
        self._sink.snapshot(snapshot, self.instrument)

    def apply(self, event: DepthUpdate) -> bool:
        """
        Apply one event. Return False if it was older than the snapshot.
        Raise OrderBookGapError on a gap, CrossedBookError if the book is crossed after it;
        in both cases the event is not recorded.
        """
        if not self.book.apply_update(event):
            return False
        if self.book.is_crossed():
            raise CrossedBookError(
                f"best bid {self.book.best_bid()} >= best ask {self.book.best_ask()} "
                f"after update u={event.final_update_id}"
            )
        self._sink.update(event, self.instrument)
        self.applied += 1
        return True
