"""
The contract between the live runner (main.py), replay (replay.py) and each venue's core.

A venue core is a synchronous state machine. It receives *records*, the same dicts the raw
archive stores, in the order the process saw them, and it decides everything from them
alone:
- what to write (through a Sink: depth, trades, bbo, funding, status, checks);
- which REST calls it needs next (returned as Requests; the live runner executes them and
  feeds the responses back as records).

Live: archive a record, then core.on_record(record). Replay: read the archived records and
call core.on_record on each. Same records, same order, same code: the replayed tables equal
the live ones by construction. Anything asynchronous (sockets, REST, timers, backoff) stays
outside the core, and anything the core needs to know about it (a connection opened or
died, a REST response arrived) reaches it as a record.

Record kinds (all carry recv_ts_ns, recv_mono_ns, data):
- "start": process started (data: venue, symbols, run_id). A fresh core.
- "connect": new connections opened (data: URLs). Every book must resync.
- "disconnect": connections closed (data: reason). Every book is down.
- "ws": one WebSocket message, verbatim; also carries "conn" (connection name).
- "instrument" / "snapshot" / "check": REST responses; also carry "symbol" and "epoch".

Epochs: each time a symbol's book goes down, it gets a new epoch, and every REST request
carries the epoch it was made in. A response that arrives after its book died (a stale
snapshot from the previous attempt) has an old epoch and is ignored. Without this, a slow
response from a dead attempt could be loaded into the new one.
"""

import json
from dataclasses import dataclass
from typing import Any, Protocol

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

Record = dict[str, Any]


@dataclass(frozen=True, slots=True)
class Request:
    """
    A REST call a core needs. failures > 0: the book failed that many times in a row, so the
    runner waits an exponential backoff first. retry: a quick re-fetch (short fixed delay).
    """

    kind: str  # "instrument" | "snapshot" | "check"
    symbol: str
    epoch: int
    failures: int = 0
    retry: bool = False


class Sink(Protocol):
    """Where a core sends what it decided to record: storage.Tables or the live Recorder."""

    def depth_snapshot(self, snapshot: BookSnapshot, instrument: Instrument, book: str) -> None: ...

    def depth_update(self, event: DepthUpdate, instrument: Instrument, book: str) -> None: ...

    def depth_delta(self, delta: BookDelta, instrument: Instrument, book: str) -> None: ...

    def trade(self, trade: Trade, instrument: Instrument) -> None: ...

    def top_of_book(self, tob: TopOfBook, instrument: Instrument) -> None: ...

    def funding(self, funding: Funding) -> None: ...

    def status(self, status: Status) -> None: ...

    def check(self, check: CheckResult) -> None: ...


class VenueCore(Protocol):
    """Synchronous decision logic of one venue (see module docstring)."""

    counts: dict[tuple[str, str], int]  # (symbol, stream kind) -> messages handled
    # stream kind -> recv - exch samples (ms) since the runner last cleared them. Diagnostics
    # only: never read by the core itself, so it cannot change what gets recorded.
    latency_ms: dict[str, list[int]]

    def on_record(self, record: Record) -> list[Request]:
        """
        Handle one record; return the REST calls now needed. Symbol-level problems (gap,
        malformed message, off-grid price) are handled inside: that book goes down and
        resyncs. An exception escaping means the connection itself is unusable
        (e.g. an unroutable message), except CrossedBookError, which is a bug (fatal).
        """
        ...

    def check_requests(self) -> list[Request]:
        """REST-consistency checks to run now (one per live book that supports them)."""
        ...

    def live_books(self) -> list[tuple[str, str]]:
        """(symbol, book) pairs currently live."""
        ...

    def summary(self) -> list[str]:
        """One status line per book, for the periodic log."""
        ...


def make_record(
    kind: str, recv_ts_ns: int, recv_mono_ns: int | None, data: str, **extra: Any
) -> Record:
    """Build a record. Key order is fixed, so archived lines are byte-stable."""
    return {
        "kind": kind,
        "recv_ts_ns": recv_ts_ns,
        "recv_mono_ns": recv_mono_ns,
        **extra,
        "data": data,
    }


def compact_json(payload: Any) -> str:
    """REST payloads are archived re-serialised compactly (lossless: strings and ints)."""
    return json.dumps(payload, separators=(",", ":"))
