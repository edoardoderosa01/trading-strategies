"""
Translate Binance USDⓈ-M futures messages into the internal types.

This is the module that knows Binance's formats: exchangeInfo filters, the REST depth
snapshot, and diff-depth field names (e, s, U, u, pu, b, a, ...).
"""

import json
from decimal import Decimal
from typing import Any

from market_data_collector.events import BookSnapshot, DepthUpdate, Level
from market_data_collector.instruments import Instrument, InstrumentError


class MessageParseError(Exception):
    """Binance sent a message with an unexpected shape or content"""


def decode_json(text: str) -> dict[str, Any]:
    """
    Decode one message's JSON text. Raise MessageParseError if it is not a JSON object.
    """
    try:
        payload = json.loads(text)
    except ValueError as e:  # json.JSONDecodeError is a ValueError
        raise MessageParseError(f"invalid JSON: {e}") from e
    if not isinstance(payload, dict):
        raise MessageParseError(f"expected a JSON object, got {type(payload).__name__}")
    return payload


def instrument_payload(exchange_info: dict[str, Any], symbol: str) -> dict[str, Any]:
    """
    Reduce a full /fapi/v1/exchangeInfo response (all symbols, ~1 MB) to {"symbols": [entry]}
    for one symbol. This small payload is what the raw archive stores and what
    parse_instrument reads, live and in replay. O(symbols).
    """
    info = next((s for s in exchange_info["symbols"] if s["symbol"] == symbol), None)
    if info is None:
        raise InstrumentError(f"symbol {symbol} not found in exchangeInfo")
    return {"symbols": [info]}


def parse_instrument(exchange_info: dict[str, Any], symbol: str) -> Instrument:
    """
    Build an Instrument from an exchangeInfo response (full, or reduced by instrument_payload).
    Uses PRICE_FILTER.tickSize and LOT_SIZE.stepSize.
    """
    info = instrument_payload(exchange_info, symbol)["symbols"][0]
    filters = {f["filterType"]: f for f in info["filters"]}
    try:
        tick_size = Decimal(filters["PRICE_FILTER"]["tickSize"])
        step_size = Decimal(filters["LOT_SIZE"]["stepSize"])
    except KeyError as e:
        raise InstrumentError(f"{symbol}: missing filter field {e}") from e
    return Instrument(symbol, tick_size, step_size)


def _levels(raw_levels: list[list[str]], instrument: Instrument) -> tuple[Level, ...]:
    """
    Convert [[price_str, qty_str], ...] into ((price_ticks, qty_steps), ...). O(k) levels.
    """
    return tuple(
        (instrument.to_ticks(price), instrument.to_steps(qty)) for price, qty in raw_levels
    )


def parse_depth_update(
    raw: dict[str, Any], instrument: Instrument, recv_ts_ns: int, recv_mono_ns: int
) -> DepthUpdate:
    """
    Parse one diff-depth stream message. The receive timestamps are passed in, stamped by
    the reader at arrival, so queueing delay does not leak into them.
    Raise MessageParseError on an unexpected shape, InstrumentError on off-grid values.
    """
    try:
        if raw["e"] != "depthUpdate":
            raise MessageParseError(f"expected a depthUpdate event, got e={raw['e']!r}")
        # A foreign symbol would silently corrupt the book: fail loudly instead.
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
    # KeyError: missing field; TypeError: wrong type (e.g. a=None); ValueError: bad level size.
    # InstrumentError is deliberately not caught: it means "grid changed", handled upstream.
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
            exch_event_ts_ms=raw.get("E"),
            exch_txn_ts_ms=raw.get("T"),
        )
    except (KeyError, TypeError, ValueError) as e:
        raise MessageParseError(f"malformed snapshot: {e!r}") from e
