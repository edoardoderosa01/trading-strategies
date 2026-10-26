"""
Venue-neutral event types: the internal language every module after the parser speaks.

Venue modules (binance.py, later hyperliquid.py) translate raw messages into these types;
the order book and (from slice 5) the writers consume them. Field names and units match
the parquet schema in the spec (section 6).

Time semantics:
- recv_ts_ns: local wall clock (UTC) when the message reached us. The only timestamp that
  backtests and research decisions may use; anything earlier is look-ahead.
- recv_mono_ns: local monotonic clock, for durations (immune to NTP steps); not a date.
- exch_*_ts_ms: exchange-reported times, for latency and diagnostics only.
"""

from dataclasses import dataclass

Level = tuple[int, int]  # (price_ticks, qty_steps); qty_steps == 0 deletes the level


@dataclass(frozen=True, slots=True)
class DepthUpdate:
    """
    One diff-depth message: absolute quantities for the levels that changed between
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
    """Full book state from REST at update id last_update_id."""

    symbol: str
    last_update_id: int
    recv_ts_ns: int  # when the REST response reached us
    bids: tuple[Level, ...]
    asks: tuple[Level, ...]
    exch_event_ts_ms: int | None = None  # Binance E (message output time), if present
    exch_txn_ts_ms: int | None = None  # Binance T (transaction time), if present
