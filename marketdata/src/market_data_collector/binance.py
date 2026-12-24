"""
Translate Binance USDⓈ-M futures messages into the internal types.

This is the module that knows Binance's formats: stream names and routes, exchangeInfo
filters, the REST depth snapshot, and the event payloads (depthUpdate, bookTicker,
aggTrade, markPriceUpdate). Formats verified against live payloads on 2026-10-26.
"""

from decimal import Decimal
from typing import Any

from market_data_collector.events import (
    BookSnapshot,
    DepthUpdate,
    Funding,
    Level,
    TopOfBook,
    Trade,
)
from market_data_collector.instruments import Instrument, InstrumentError
from market_data_collector.parsing import MessageParseError, decode_json, exact_decimal

__all__ = ["MessageParseError", "decode_json"]  # re-exported for callers of this module

WS_BASE = "wss://fstream.binance.com"

# Stream kind -> (route, stream name suffix). Since the 2026 URL split, high-frequency data
# is served on /public and regular market data on /market; a stream on the wrong route
# receives nothing (checked live 2026-10-26).
STREAMS = {
    "depth": ("public", "depth@100ms"),
    "bbo": ("public", "bookTicker"),
    "trades": ("market", "aggTrade"),
    "funding": ("market", "markPrice@1s"),
}

# Event type e -> stream kind.
EVENT_KINDS = {
    "depthUpdate": "depth",
    "bookTicker": "bbo",
    "aggTrade": "trades",
    "markPriceUpdate": "funding",
}


def connection_urls(symbols: list[str], kinds: list[str]) -> dict[str, str]:
    """
    One combined-stream URL per route, e.g.
    {"public": "wss://fstream.binance.com/public/stream?streams=btcusdt@depth@100ms/..."}.
    """
    routes: dict[str, list[str]] = {}
    for kind in kinds:
        route, suffix = STREAMS[kind]
        routes.setdefault(route, []).extend(f"{s.lower()}@{suffix}" for s in symbols)
    return {
        route: f"{WS_BASE}/{route}/stream?streams={'/'.join(names)}"
        for route, names in routes.items()
    }


def unwrap(payload: dict[str, Any]) -> tuple[str, str, dict[str, Any]]:
    """
    Combined-stream message {"stream": ..., "data": {...}} -> (kind, symbol, data).
    Raise MessageParseError if it is not a known event.
    """
    try:
        data = payload["data"]
        kind = EVENT_KINDS[data["e"]]
        symbol = data["s"]
    except (KeyError, TypeError) as e:
        raise MessageParseError(f"not a known combined-stream event: {e!r}") from e
    if not isinstance(symbol, str):
        raise MessageParseError(f"symbol {symbol!r} is not a string")
    return kind, symbol, data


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


def _check_symbol(raw: dict[str, Any], instrument: Instrument) -> None:
    # A foreign symbol would silently corrupt a book or a table: fail loudly instead.
    if raw["s"] != instrument.symbol:
        raise MessageParseError(f"expected symbol {instrument.symbol}, got s={raw['s']!r}")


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
        _check_symbol(raw, instrument)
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


def parse_book_ticker(
    raw: dict[str, Any], instrument: Instrument, recv_ts_ns: int, recv_mono_ns: int
) -> TopOfBook:
    """
    Parse a bookTicker event: best bid/ask after update id u (the diff-depth id sequence).
    """
    try:
        _check_symbol(raw, instrument)
        return TopOfBook(
            symbol=raw["s"],
            recv_ts_ns=recv_ts_ns,
            recv_mono_ns=recv_mono_ns,
            bid=(instrument.to_ticks(raw["b"]), instrument.to_steps(raw["B"])),
            ask=(instrument.to_ticks(raw["a"]), instrument.to_steps(raw["A"])),
            update_id=raw["u"],
            exch_event_ts_ms=raw["E"],
            exch_txn_ts_ms=raw["T"],
        )
    except (KeyError, TypeError, ValueError) as e:
        raise MessageParseError(f"malformed bookTicker: {e!r}") from e


def parse_agg_trade(
    raw: dict[str, Any], instrument: Instrument, recv_ts_ns: int, recv_mono_ns: int
) -> Trade:
    """
    Parse an aggTrade event. m = "buyer is the maker", so m=true means the taker sold
    (checked live 2026-10-26: m=true trades print at the bid). Aggregate ids a are
    consecutive per symbol, so a jump means missed trades. nq is the quantity without the
    fills of RPI (hidden retail) orders, which the book feeds never show (docs 2026-12-24).
    """
    try:
        _check_symbol(raw, instrument)
        return Trade(
            symbol=raw["s"],
            trade_id=raw["a"],
            exch_trade_ts_ms=raw["T"],
            recv_ts_ns=recv_ts_ns,
            recv_mono_ns=recv_mono_ns,
            price_ticks=instrument.to_ticks(raw["p"]),
            qty_steps=instrument.to_steps(raw["q"]),
            aggressor=-1 if raw["m"] else 1,
            exch_event_ts_ms=raw["E"],
            first_trade_id=raw["f"],
            last_trade_id=raw["l"],
            qty_ex_rpi_steps=instrument.to_steps(raw["nq"]) if "nq" in raw else None,
        )
    except (KeyError, TypeError, ValueError) as e:
        raise MessageParseError(f"malformed aggTrade: {e!r}") from e


def parse_mark_price(
    raw: dict[str, Any], symbol: str, recv_ts_ns: int, recv_mono_ns: int
) -> Funding:
    """
    Parse a markPriceUpdate event: mark p, index i, funding rate r (current interval),
    next funding time T. Mark and index prices are not on the tick grid: kept as exact
    Decimals.
    """
    try:
        if raw["s"] != symbol:
            raise MessageParseError(f"expected symbol {symbol}, got s={raw['s']!r}")
        return Funding(
            symbol=symbol,
            recv_ts_ns=recv_ts_ns,
            recv_mono_ns=recv_mono_ns,
            mark_px=exact_decimal(raw["p"], "mark price"),
            index_px=exact_decimal(raw["i"], "index price"),
            funding_rate=exact_decimal(raw["r"], "funding rate"),
            next_funding_ts_ms=raw["T"],
            exch_event_ts_ms=raw["E"],
        )
    except (KeyError, TypeError) as e:
        raise MessageParseError(f"malformed markPriceUpdate: {e!r}") from e
