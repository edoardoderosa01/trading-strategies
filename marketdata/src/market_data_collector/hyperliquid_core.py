"""
Hyperliquid venue core: three snapshot books per coin (top20, top5, bbo), trades, funding.

Synchronous and deterministic (see core.py): the live runner and replay both drive it with
the same records.

Hyperliquid has no sequence numbers and no diffs: each l2Book message is the whole visible
book. So there is nothing to align and no gap to detect by id:
- the first snapshot of a book after (re)connecting is recorded as snapshot rows and the
  book is live;
- every later snapshot is diffed against the previous one (orderbook.diff_snapshots) and
  recorded as delta rows; the first snapshot of each UTC hour is recorded whole instead
  (the hourly checkpoint), so each hourly file can be read on its own;
- staleness is detected from time: if the exchange time between two snapshots exceeds
  STALE_AFTER_MS, a "stale" status row is written (an anomaly, the book stays live).
A crossed snapshot is a problem in the data we received, not in our logic (we do not
rebuild the book): it is recorded with a "crossed_feed" status row instead of stopping.
"""

import logging
from collections import Counter, defaultdict
from dataclasses import dataclass, field

from market_data_collector.core import Record, Request, Sink
from market_data_collector.events import BookDelta, BookSnapshot, Status
from market_data_collector.hyperliquid import (
    BOOK_OF_CONNECTION,
    parse_asset_ctx,
    parse_bbo,
    parse_instrument,
    parse_l2book,
    parse_trades,
    unwrap,
)
from market_data_collector.instruments import Instrument, InstrumentError
from market_data_collector.orderbook import diff_snapshots
from market_data_collector.parsing import MessageParseError, decode_json
from market_data_collector.storage import hour_of

logger = logging.getLogger(__name__)

VENUE = "hyperliquid"
BOOKS = tuple(BOOK_OF_CONNECTION.values())  # ("top20", "top5")
# ~3x the measured median push interval (top20 ~18.4 s, top5 ~0.53 s; 2026-12-24). The top20
# feed was at ~5.4 s on 2026-10-26: measure again when "stale" rows become frequent.
STALE_AFTER_MS = {"top20": 55_000, "top5": 2_000}

SYMBOL_ERRORS = (MessageParseError, InstrumentError)


@dataclass
class _Book:
    last: BookSnapshot | None = None  # previous snapshot; None = next one starts the book
    hour: int | None = None


@dataclass
class _Coin:
    name: str
    epoch: int = 0
    failures: int = 0
    instrument: Instrument | None = None
    books: dict[str, _Book] = field(default_factory=lambda: {b: _Book() for b in BOOKS})
    skip_trades: bool = True  # the first trades message after subscribing is a backfill


class HyperliquidCore:
    """See module docstring. counts: (coin, kind) -> messages handled."""

    def __init__(self, coins: list[str], sink: Sink) -> None:
        self._sink = sink
        self._coins = {name: _Coin(name) for name in coins}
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
            for coin in self._coins.values():
                for book in BOOKS:
                    self._status(coin, book, recv_ts_ns, "down", "start")
            return []
        if kind == "disconnect":
            for coin in self._coins.values():
                self._books_down(coin, recv_ts_ns, f"disconnect: {record['data']}")
            return []
        if kind == "connect":
            requests = []
            for coin in self._coins.values():
                self._books_down(coin, recv_ts_ns, "connect")
                self._epoch += 1
                coin.epoch = self._epoch
                coin.skip_trades = True
                requests.append(Request("instrument", coin.name, coin.epoch))
            return requests
        if kind == "instrument":
            target = self._coins.get(record.get("symbol", ""))
            if target is None or record.get("epoch") != target.epoch:
                return []
            try:
                target.instrument = parse_instrument(decode_json(record["data"]), target.name)
            except SYMBOL_ERRORS as e:
                return [self._down(target, recv_ts_ns, f"{type(e).__name__}: {e}")]
            return []
        raise ValueError(f"unknown record kind {kind!r}")

    def _on_ws(self, record: Record) -> list[Request]:
        # Routing errors escape: the connection is not what we subscribed to.
        kind, name, data = unwrap(decode_json(record["data"]), record["conn"])
        if kind == "control":
            return []
        coin = self._coins.get(name or "")
        if coin is None:
            raise MessageParseError(f"message for unsubscribed coin {name!r}")
        self.counts[(coin.name, kind)] += 1
        recv_ts_ns, recv_mono_ns = record["recv_ts_ns"], record["recv_mono_ns"]
        last = data[-1] if isinstance(data, list) and data else data  # trades: a list
        exch_ms = last.get("time") if isinstance(last, dict) else None
        if isinstance(exch_ms, int):
            self.latency_ms[kind].append(recv_ts_ns // 1_000_000 - exch_ms)
        if kind == "trades" and coin.skip_trades:
            coin.skip_trades = False  # backfill of past trades: raw archive only
            return []
        instrument = coin.instrument
        try:
            if kind == "funding":
                self._sink.funding(parse_asset_ctx(data, coin.name, recv_ts_ns, recv_mono_ns))
            elif instrument is None:
                pass  # no grid yet: raw archive only
            elif kind == "trades":
                for trade in parse_trades(data, instrument, recv_ts_ns, recv_mono_ns):
                    self._sink.trade(trade, instrument)
            elif kind == "bbo":
                tob = parse_bbo(data, instrument, recv_ts_ns, recv_mono_ns)
                self._sink.top_of_book(tob, instrument)
            else:
                snapshot = parse_l2book(data, instrument, recv_ts_ns, recv_mono_ns)
                self._on_book(coin, kind, snapshot, instrument)
        except SYMBOL_ERRORS as e:
            if coin.instrument is not None:
                return [self._down(coin, recv_ts_ns, f"{kind}: {type(e).__name__}: {e}")]
        return []

    def _on_book(
        self, coin: _Coin, name: str, snapshot: BookSnapshot, instrument: Instrument
    ) -> None:
        book = coin.books[name]
        hour = hour_of(snapshot.recv_ts_ns)
        if snapshot.bids and snapshot.asks and snapshot.bids[0][0] >= snapshot.asks[0][0]:
            self._status(coin, name, snapshot.recv_ts_ns, "crossed_feed", "bid >= ask received")
        last = book.last
        if last is None:
            self._sink.depth_snapshot(snapshot, instrument, name)
            self._status(coin, name, snapshot.recv_ts_ns, "live", "first snapshot")
            coin.failures = 0
        else:
            assert last.exch_event_ts_ms is not None and snapshot.exch_event_ts_ms is not None
            gap_ms = snapshot.exch_event_ts_ms - last.exch_event_ts_ms
            if gap_ms > STALE_AFTER_MS[name]:
                self._status(coin, name, snapshot.recv_ts_ns, "stale", f"{gap_ms} ms gap")
            if book.hour is not None and hour > book.hour:
                self._sink.depth_snapshot(snapshot, instrument, name)  # hourly checkpoint
            else:
                bids, asks, bid_orders, ask_orders = diff_snapshots(last, snapshot)
                if bids or asks:
                    delta = BookDelta(
                        coin.name,
                        snapshot.exch_event_ts_ms,
                        snapshot.recv_ts_ns,
                        snapshot.recv_mono_ns or 0,
                        bids,
                        asks,
                        bid_orders,
                        ask_orders,
                    )
                    self._sink.depth_delta(delta, instrument, name)
        book.last = snapshot
        book.hour = hour if book.hour is None else max(book.hour, hour)

    # --- transitions ---

    def _books_down(self, coin: _Coin, recv_ts_ns: int, reason: str) -> None:
        for name, book in coin.books.items():
            if book.last is not None:
                self._status(coin, name, recv_ts_ns, "down", reason)
            book.last = None

    def _down(self, coin: _Coin, recv_ts_ns: int, reason: str) -> Request:
        """Take a coin's books down and request a fresh instrument (with backoff)."""
        logger.warning(f"{coin.name} down: {reason}")
        self._books_down(coin, recv_ts_ns, reason)
        coin.instrument = None
        coin.failures += 1
        self._epoch += 1
        coin.epoch = self._epoch
        return Request("instrument", coin.name, coin.epoch, failures=coin.failures)

    def _status(self, coin: _Coin, book: str, recv_ts_ns: int, state: str, reason: str) -> None:
        self._sink.status(Status(coin.name, book, recv_ts_ns, state, reason))

    # --- runner queries ---

    def check_requests(self) -> list[Request]:
        return []  # no REST snapshot with an update id to compare against

    def live_books(self) -> list[tuple[str, str]]:
        return [
            (coin.name, name)
            for coin in self._coins.values()
            for name, book in coin.books.items()
            if book.last is not None
        ]

    def summary(self) -> list[str]:
        lines = []
        for coin in self._coins.values():
            for name, book in coin.books.items():
                snap, instrument = book.last, coin.instrument
                if snap is None or instrument is None or not snap.bids or not snap.asks:
                    lines.append(f"{coin.name} {name}: down")
                    continue
                lines.append(
                    f"{coin.name} {name}: live, bid {instrument.from_ticks(snap.bids[0][0])}, "
                    f"ask {instrument.from_ticks(snap.asks[0][0])}, "
                    f"levels {len(snap.bids)}/{len(snap.asks)}"
                )
        return lines
