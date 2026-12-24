"""
Binance USDⓈ-M venue core: per-symbol diff-depth sync plus bbo, trades and funding.

Synchronous and deterministic (see core.py): the live runner and replay both drive it with
the same records. One instance per process; one book ("full") per symbol.

Per-symbol depth state machine:

    down --instrument--> buffering --aligned snapshot--> live
      ^                      |  snapshot older than the stream: re-fetch (bounded)
      +---- gap, malformed message, off-grid price, too many re-fetches ----+

A problem on one symbol resyncs only that symbol; the connection and the other symbols keep
running. Connection problems ("disconnect" records) take every symbol down.

bbo, trades and funding need no sync. They are recorded whenever the symbol has an
instrument (prices must be converted to ticks), even while its depth book resyncs.
"""

import logging
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field

from market_data_collector.binance import (
    MessageParseError,
    decode_json,
    parse_agg_trade,
    parse_book_ticker,
    parse_depth_update,
    parse_instrument,
    parse_mark_price,
    parse_snapshot,
    unwrap,
)
from market_data_collector.core import Record, Request, Sink
from market_data_collector.events import DepthUpdate, Status
from market_data_collector.instruments import Instrument, InstrumentError
from market_data_collector.orderbook import OrderBookGapError
from market_data_collector.session import BookSession

logger = logging.getLogger(__name__)

VENUE = "binance_usdm"
BOOK = "full"
SNAPSHOT_MAX_TRIES = 3  # snapshots per attempt before the symbol goes down
BUFFER_MAX = 10_000  # buffered depth events while waiting for a snapshot (~16 min at 10/s)

# Problems that end one symbol's book; it resyncs on its own.
SYMBOL_ERRORS = (MessageParseError, InstrumentError, OrderBookGapError)


@dataclass
class _Symbol:
    name: str
    epoch: int = 0
    phase: str = "down"  # "down" | "buffering" | "live"
    failures: int = 0  # consecutive attempts that did not reach live
    instrument: Instrument | None = None  # last known; kept while resyncing
    buffer: deque[DepthUpdate] = field(default_factory=lambda: deque(maxlen=BUFFER_MAX))
    snapshot_requested: bool = False
    snapshot_tries: int = 0
    session: BookSession | None = None


class BinanceCore:
    """See module docstring. counts: (symbol, kind) -> messages handled."""

    def __init__(self, symbols: list[str], sink: Sink) -> None:
        self._sink = sink
        self._symbols = {name: _Symbol(name) for name in symbols}
        self._epoch = 0
        self.counts: dict[tuple[str, str], int] = Counter()
        self.latency_ms: dict[str, list[int]] = defaultdict(list)

    # --- records ---

    def on_record(self, record: Record) -> list[Request]:
        kind = record["kind"]
        recv_ts_ns = record["recv_ts_ns"]
        if kind == "ws":
            return self._on_ws(record)
        if kind == "start":
            for each in self._symbols.values():
                self._status(each, recv_ts_ns, "down", "start")
            return []
        if kind == "disconnect":
            reason = f"disconnect: {record['data']}"
            for each in self._symbols.values():
                if each.phase != "down":
                    self._down(each, recv_ts_ns, reason, count_failure=False)
            return []
        if kind == "connect":
            requests = []
            for each in self._symbols.values():
                if each.phase != "down":
                    self._down(each, recv_ts_ns, "connect", count_failure=False)
                self._new_epoch(each)
                requests.append(Request("instrument", each.name, each.epoch))
            return requests

        sym = self._symbols.get(record.get("symbol", ""))
        if sym is None or record.get("epoch") != sym.epoch:
            return []  # a response from an attempt that has already ended
        try:
            if kind == "instrument":
                return self._on_instrument(sym, record)
            if kind == "snapshot":
                return self._on_snapshot(sym, record)
            if kind == "check":
                return self._on_check(sym, record)
        except SYMBOL_ERRORS as e:
            return [self._down(sym, recv_ts_ns, f"{type(e).__name__}: {e}")]
        raise ValueError(f"unknown record kind {kind!r}")

    def _on_instrument(self, sym: _Symbol, record: Record) -> list[Request]:
        sym.instrument = parse_instrument(decode_json(record["data"]), sym.name)
        sym.phase = "buffering"
        sym.buffer.clear()
        sym.snapshot_requested = False
        sym.snapshot_tries = 0
        grid = f"tick {sym.instrument.tick_size}, step {sym.instrument.step_size}"
        self._status(sym, record["recv_ts_ns"], "buffering", grid)
        return []

    def _on_snapshot(self, sym: _Symbol, record: Record) -> list[Request]:
        if sym.phase != "buffering" or sym.instrument is None:
            return []
        snapshot = parse_snapshot(decode_json(record["data"]), sym.instrument, record["recv_ts_ns"])
        assert snapshot.last_update_id is not None
        if sym.buffer and snapshot.last_update_id < sym.buffer[0].first_update_id:
            sym.snapshot_tries += 1
            if sym.snapshot_tries >= SNAPSHOT_MAX_TRIES:
                reason = f"snapshot older than the stream after {sym.snapshot_tries} tries"
                return [self._down(sym, record["recv_ts_ns"], reason)]
            return [Request("snapshot", sym.name, sym.epoch, retry=True)]
        session = BookSession(sym.instrument, self._sink, BOOK)
        session.load_snapshot(snapshot)
        sym.session = session
        sym.phase = "live"
        sym.failures = 0
        self._status(sym, record["recv_ts_ns"], "live", f"snapshot {snapshot.last_update_id}")
        while sym.buffer:
            session.apply(sym.buffer.popleft())  # old events are dropped inside
        return []

    def _on_check(self, sym: _Symbol, record: Record) -> list[Request]:
        if sym.phase != "live" or sym.session is None or sym.instrument is None:
            return []
        snapshot = parse_snapshot(decode_json(record["data"]), sym.instrument, record["recv_ts_ns"])
        sym.session.add_check(snapshot)
        return []

    def _on_ws(self, record: Record) -> list[Request]:
        # Errors here (not JSON, unknown event, foreign symbol) mean the connection is not
        # what we subscribed to: they escape, and the runner reconnects.
        kind, symbol, data = unwrap(decode_json(record["data"]))
        sym = self._symbols.get(symbol)
        if sym is None:
            raise MessageParseError(f"message for unsubscribed symbol {symbol!r}")
        self.counts[(symbol, kind)] += 1
        recv_ts_ns, recv_mono_ns = record["recv_ts_ns"], record["recv_mono_ns"]
        if isinstance(data.get("E"), int):
            self.latency_ms[kind].append(recv_ts_ns // 1_000_000 - data["E"])
        instrument = sym.instrument
        try:
            if kind == "funding":
                self._sink.funding(parse_mark_price(data, symbol, recv_ts_ns, recv_mono_ns))
            elif instrument is None:
                pass  # no grid yet (before the first instrument): raw archive only
            elif kind == "depth":
                return self._on_depth(sym, data, instrument, recv_ts_ns, recv_mono_ns)
            elif kind == "bbo":
                tob = parse_book_ticker(data, instrument, recv_ts_ns, recv_mono_ns)
                self._sink.top_of_book(tob, instrument)
            elif kind == "trades":
                trade = parse_agg_trade(data, instrument, recv_ts_ns, recv_mono_ns)
                self._sink.trade(trade, instrument)
        except SYMBOL_ERRORS as e:
            # An off-grid price may mean the grid changed: resync to fetch a fresh instrument.
            if sym.phase != "down":
                return [self._down(sym, recv_ts_ns, f"{kind}: {type(e).__name__}: {e}")]
        return []

    def _on_depth(
        self,
        sym: _Symbol,
        data: dict[str, object],
        instrument: Instrument,
        recv_ts_ns: int,
        recv_mono_ns: int,
    ) -> list[Request]:
        if sym.phase == "down":
            return []
        event = parse_depth_update(data, instrument, recv_ts_ns, recv_mono_ns)
        if sym.phase == "buffering":
            sym.buffer.append(event)
            if not sym.snapshot_requested:
                sym.snapshot_requested = True  # the first buffered event triggers the fetch
                return [Request("snapshot", sym.name, sym.epoch)]
            return []
        assert sym.session is not None
        sym.session.apply(event)
        return []

    # --- transitions ---

    def _new_epoch(self, sym: _Symbol) -> None:
        self._epoch += 1
        sym.epoch = self._epoch

    def _down(
        self, sym: _Symbol, recv_ts_ns: int, reason: str, count_failure: bool = True
    ) -> Request:
        """Take one book down and return the request that starts its resync."""
        logger.warning(f"{sym.name} {BOOK} down: {reason}")
        self._new_epoch(sym)
        if count_failure:
            sym.failures += 1
        sym.phase = "down"
        sym.session = None
        sym.buffer.clear()
        sym.snapshot_requested = False
        self._status(sym, recv_ts_ns, "down", reason)
        return Request("instrument", sym.name, sym.epoch, failures=sym.failures)

    def _status(self, sym: _Symbol, recv_ts_ns: int, state: str, reason: str) -> None:
        self._sink.status(Status(sym.name, BOOK, recv_ts_ns, state, reason))

    # --- runner queries ---

    def check_requests(self) -> list[Request]:
        return [
            Request("check", sym.name, sym.epoch)
            for sym in self._symbols.values()
            if sym.phase == "live"
        ]

    def live_books(self) -> list[tuple[str, str]]:
        return [(s.name, BOOK) for s in self._symbols.values() if s.phase == "live"]

    def summary(self) -> list[str]:
        lines = []
        for sym in self._symbols.values():
            if sym.session is None or sym.instrument is None:
                lines.append(f"{sym.name} {BOOK}: {sym.phase}")
                continue
            book, instrument = sym.session.book, sym.instrument
            bid, ask = book.best_bid(), book.best_ask()
            top = (
                f"bid {instrument.from_ticks(bid[0])}, ask {instrument.from_ticks(ask[0])}"
                if bid and ask
                else "one side empty"
            )
            lines.append(
                f"{sym.name} {BOOK}: {sym.phase}, {sym.session.applied} events, {top}, "
                f"levels {len(book.bids)}/{len(book.asks)}"
            )
        return lines
