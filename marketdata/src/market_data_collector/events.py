"""
Venue-neutral event types: the internal language every module after the parser speaks.

Venue modules (binance.py, hyperliquid.py) translate raw messages into these types; the
venue cores, the order book and the writers consume them. Field names and units match the
parquet schemas (storage.py).

Time semantics:
- recv_ts_ns: local wall clock (UTC) when the message reached me. The only timestamp that
  backtests and research decisions may use; anything earlier is look-ahead.
- recv_mono_ns: local monotonic clock, for durations (immune to NTP steps); not a date.
- exch_*_ts_ms: exchange-reported times, for latency and diagnostics only.

Prices on the instrument's grid are integer ticks and quantities integer steps. Values that
are not on a grid (mark/index prices, funding rates) are exact Decimals, never floats.
"""

from dataclasses import dataclass
from decimal import Decimal

Level = tuple[int, int]  # (price_ticks, qty_steps); qty_steps == 0 deletes the level
OrderCounts = tuple[int, ...] | None  # orders per level, aligned with the levels (Hyperliquid)


@dataclass(frozen=True, slots=True)
class DepthUpdate:
    """
    One Binance diff-depth message: absolute quantities for the levels that changed between
    update ids first_update_id and final_update_id.
    """

    symbol: str
    first_update_id: int  # Binance U
    final_update_id: int  # Binance u
    prev_final_update_id: int  # Binance pu: final_update_id of the previous message
    exch_event_ts_ms: int  # Binance E: when the exchange emitted the message
    exch_txn_ts_ms: int  # Binance T: matching-engine transaction time
    recv_ts_ns: int
    recv_mono_ns: int
    bids: tuple[Level, ...]
    asks: tuple[Level, ...]


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    """
    Full visible book state. Three sources:
    - a Binance REST snapshot (last_update_id = lastUpdateId, recv_mono_ns None);
    - a Hyperliquid l2Book message (no update id; exch_event_ts_ms = its time);
    - an hourly checkpoint of the local book (the book itself, restated).
    """

    symbol: str
    last_update_id: int | None
    recv_ts_ns: int
    bids: tuple[Level, ...]
    asks: tuple[Level, ...]
    exch_event_ts_ms: int | None = None
    exch_txn_ts_ms: int | None = None
    recv_mono_ns: int | None = None
    bid_orders: OrderCounts = None
    ask_orders: OrderCounts = None


@dataclass(frozen=True, slots=True)
class BookDelta:
    """
    Levels that changed between two consecutive snapshots of a snapshot-only feed
    (Hyperliquid l2Book). qty 0 = the level left the visible book (deleted, or pushed below
    the visible depth: the feed cannot tell which).
    """

    symbol: str
    exch_event_ts_ms: int
    recv_ts_ns: int
    recv_mono_ns: int
    bids: tuple[Level, ...]
    asks: tuple[Level, ...]
    bid_orders: OrderCounts = None
    ask_orders: OrderCounts = None


@dataclass(frozen=True, slots=True)
class Trade:
    """
    One public trade (Binance: an aggregate trade, i.e. all fills of one taker order at one
    price; Hyperliquid: one fill). aggressor: +1 the taker bought, -1 the taker sold.
    """

    symbol: str
    trade_id: int  # Binance aggregate trade id a (consecutive); Hyperliquid tid (not ordered)
    exch_trade_ts_ms: int
    recv_ts_ns: int
    recv_mono_ns: int
    price_ticks: int
    qty_steps: int
    aggressor: int
    exch_event_ts_ms: int | None = None
    first_trade_id: int | None = None  # Binance f
    last_trade_id: int | None = None  # Binance l
    qty_ex_rpi_steps: int | None = None  # Binance nq: qty_steps without fills of RPI orders


@dataclass(frozen=True, slots=True)
class TopOfBook:
    """Best bid and ask (Binance bookTicker, Hyperliquid bbo). A side may be empty (None)."""

    symbol: str
    recv_ts_ns: int
    recv_mono_ns: int
    bid: Level | None
    ask: Level | None
    update_id: int | None = None  # Binance u (same sequence as diff depth)
    exch_event_ts_ms: int | None = None
    exch_txn_ts_ms: int | None = None
    bid_orders: int | None = None
    ask_orders: int | None = None


@dataclass(frozen=True, slots=True)
class Funding:
    """
    Mark price and funding state (Binance markPrice, Hyperliquid activeAssetCtx).
    Rates are venue-native: each venue has its own funding interval and formula.
    """

    symbol: str
    recv_ts_ns: int
    recv_mono_ns: int
    mark_px: Decimal | None = None
    index_px: Decimal | None = None  # Binance index price; Hyperliquid oracle price
    mid_px: Decimal | None = None
    funding_rate: Decimal | None = None
    premium: Decimal | None = None
    open_interest: Decimal | None = None
    next_funding_ts_ms: int | None = None
    exch_event_ts_ms: int | None = None


@dataclass(frozen=True, slots=True)
class Status:
    """
    A state change of one book: "down" (not usable), "buffering" (waiting for a snapshot),
    "live" (correct and recorded), or a non-fatal anomaly ("stale", "crossed_feed").
    The status table is what uptime, gap counts and resync latency are computed from.
    """

    symbol: str
    book: str
    recv_ts_ns: int
    state: str
    reason: str


@dataclass(frozen=True, slots=True)
class CheckResult:
    """
    REST-consistency check of the local book against an independent REST snapshot (top
    levels). Levels updated at or after the snapshot's update id are excluded: their state at
    the snapshot instant is ambiguous. mismatches must be 0.
    """

    symbol: str
    book: str
    recv_ts_ns: int  # when the check snapshot was received
    snapshot_update_id: int
    book_update_id: int  # local book's last update id when compared
    levels_compared: int
    levels_excluded: int
    mismatches: int
    detail: str | None = None  # first mismatches, for diagnosis
