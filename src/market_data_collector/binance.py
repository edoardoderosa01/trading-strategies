"""
Translate Binance USDⓈ-M futures messages into the internal event types.
This is the only module that knows Binance's field names (e, s, U, u, pu, b, a, ...).
"""

from typing import Any

from market_data_collector.events import BookSnapshot, DepthUpdate, Level
from market_data_collector.instruments import Instrument


class MessageParseError(Exception):
    """Binance sent a message with an unexpected shape or content"""


def _levels(raw_levels: list[list[str]], instrument: Instrument) -> tuple[Level, ...]:
    """
    Convert [[price_str, qty_str], ...] into ((price_ticks, qty_steps), ...).
    """
    return tuple(
        (instrument.to_ticks(price), instrument.to_steps(qty)) for price, qty in raw_levels
    )


def parse_depth_update(
    raw: dict[str, Any], instrument: Instrument, recv_ts_ns: int, recv_mono_ns: int
) -> DepthUpdate:
    """
    Parse one diff-depth stream message.
    Raise MessageParseError on an unexpected shape, InstrumentError on off-grid values.
    """
    try:
        if raw["e"] != "depthUpdate":
            raise MessageParseError(f"expected a depthUpdate event, got e={raw['e']!r}")
        if raw["s"] != instrument.symbol:
            raise MessageParseError(f"expected symbol {instrument.symbol}, got s={raw['s']!r}")
        return DepthUpdate(
            symbol=raw["s"],
            first_update_id=raw["U"],
            final_update_id=raw["u"],
            prev_final_update_id=raw["pu"],
            exch_event_ts_ms=raw["E"],
            exch_txn_ts_ms=raw["T"],
            recv_ts_ns=recv_ts_ns,
            recv_mono_ns=recv_mono_ns,
            bids=_levels(raw["b"], instrument),
            asks=_levels(raw["a"], instrument),
        )
    except (KeyError, TypeError, ValueError) as e:
        raise MessageParseError(f"malformed depthUpdate: {e!r}") from e


def parse_snapshot(raw: dict[str, Any], instrument: Instrument, recv_ts_ns: int) -> BookSnapshot:
    """
    Parse a REST /fapi/v1/depth response. It has no symbol field: the symbol is the one requested.
    """
    try:
        return BookSnapshot(
            symbol=instrument.symbol,
            last_update_id=raw["lastUpdateId"],
            recv_ts_ns=recv_ts_ns,
            bids=_levels(raw["bids"], instrument),
            asks=_levels(raw["asks"], instrument),
        )
    except (KeyError, TypeError, ValueError) as e:
        raise MessageParseError(f"malformed snapshot: {e!r}") from e
