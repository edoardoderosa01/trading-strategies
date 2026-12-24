"""
Translate Hyperliquid perp messages into the internal types.

This is the module that knows Hyperliquid's formats: subscriptions, the info "meta"
response, and the l2Book, bbo, trades and activeAssetCtx channels. Formats verified against
the docs and live payloads on 2026-10-26 (spec section 4.2).
"""

import json
from decimal import Decimal
from typing import Any

from market_data_collector.events import BookSnapshot, Funding, Level, TopOfBook, Trade
from market_data_collector.instruments import Instrument, InstrumentError
from market_data_collector.parsing import MessageParseError, exact_decimal

PERP_MAX_DECIMALS = 6  # perp prices: at most 6 - szDecimals decimals (docs: tick and lot size)

# Connection name -> what it carries. Fast and slow l2Book messages look identical (same
# channel, no flag), so each l2Book variant gets its own connection and the connection name
# tells them apart.
MAIN, FAST = "main", "fast"
BOOK_OF_CONNECTION = {MAIN: "top20", FAST: "top5"}

KEEPALIVE = '{"method":"ping"}'


def _subscribe(subscription: dict[str, Any]) -> str:
    return json.dumps({"method": "subscribe", "subscription": subscription}, separators=(",", ":"))


def subscriptions(coins: list[str], kinds: list[str]) -> dict[str, tuple[str, ...]]:
    """Subscription messages per connection name for the requested stream kinds."""
    main: list[str] = []
    fast: list[str] = []
    for coin in coins:
        if "depth" in kinds:
            main.append(_subscribe({"type": "l2Book", "coin": coin}))
            fast.append(_subscribe({"type": "l2Book", "coin": coin, "fast": True}))
        if "bbo" in kinds:
            main.append(_subscribe({"type": "bbo", "coin": coin}))
        if "trades" in kinds:
            main.append(_subscribe({"type": "trades", "coin": coin}))
        if "funding" in kinds:
            main.append(_subscribe({"type": "activeAssetCtx", "coin": coin}))
    connections = {MAIN: tuple(main), FAST: tuple(fast)}
    return {name: subs for name, subs in connections.items() if subs}


def instrument_payload(meta: dict[str, Any], coin: str) -> dict[str, Any]:
    """Reduce an info "meta" response to {"universe": [entry]} for one coin."""
    entry = next((u for u in meta.get("universe", []) if u.get("name") == coin), None)
    if entry is None:
        raise InstrumentError(f"coin {coin} not found in meta")
    return {"universe": [entry]}


def parse_instrument(meta: dict[str, Any], coin: str) -> Instrument:
    """
    Price grid 10^-(6 - szDecimals) and size grid 10^-szDecimals. Every valid perp price is
    on that price grid (the 5-significant-figure rule only makes the real grid coarser).
    """
    entry = instrument_payload(meta, coin)["universe"][0]
    try:
        sz_decimals = int(entry["szDecimals"])
    except (KeyError, TypeError, ValueError) as e:
        raise InstrumentError(f"{coin}: bad szDecimals in meta: {e!r}") from e
    if not 0 <= sz_decimals <= PERP_MAX_DECIMALS:
        raise InstrumentError(f"{coin}: szDecimals {sz_decimals} out of range")
    tick = Decimal(1).scaleb(-(PERP_MAX_DECIMALS - sz_decimals))
    step = Decimal(1).scaleb(-sz_decimals)
    return Instrument(coin, tick, step)


def unwrap(payload: dict[str, Any], conn: str) -> tuple[str, str | None, Any]:
    """
    Message -> (kind, coin, data). kind: "top20"/"top5" (l2Book on that connection), "bbo",
    "trades", "funding", or "control" (subscription acks, pongs; coin None).
    Raise MessageParseError on anything else.
    """
    channel = payload.get("channel")
    data: Any = payload.get("data")
    if channel in ("subscriptionResponse", "pong"):
        return "control", None, data
    try:
        if channel == "l2Book":
            return BOOK_OF_CONNECTION[conn], data["coin"], data
        if channel == "bbo":
            return "bbo", data["coin"], data
        if channel == "activeAssetCtx":
            return "funding", data["coin"], data
        if channel == "trades":
            coins = {trade["coin"] for trade in data}
            if len(coins) != 1:
                raise MessageParseError(f"trades message with coins {coins}")
            return "trades", coins.pop(), data
    except (KeyError, TypeError) as e:
        raise MessageParseError(f"malformed {channel} message: {e!r}") from e
    raise MessageParseError(f"unknown channel {channel!r}")


def _level(raw: dict[str, Any], instrument: Instrument) -> tuple[Level, int]:
    return (instrument.to_ticks(raw["px"]), instrument.to_steps(raw["sz"])), int(raw["n"])


def parse_l2book(
    data: dict[str, Any], instrument: Instrument, recv_ts_ns: int, recv_mono_ns: int
) -> BookSnapshot:
    """One l2Book message: the visible book, levels best first, with order counts."""
    try:
        if data["coin"] != instrument.symbol:
            raise MessageParseError(f"expected {instrument.symbol}, got {data['coin']!r}")
        raw_bids, raw_asks = data["levels"]
        bids = [_level(level, instrument) for level in raw_bids]
        asks = [_level(level, instrument) for level in raw_asks]
        return BookSnapshot(
            symbol=instrument.symbol,
            last_update_id=None,
            recv_ts_ns=recv_ts_ns,
            bids=tuple(level for level, _ in bids),
            asks=tuple(level for level, _ in asks),
            exch_event_ts_ms=int(data["time"]),
            recv_mono_ns=recv_mono_ns,
            bid_orders=tuple(n for _, n in bids),
            ask_orders=tuple(n for _, n in asks),
        )
    except (KeyError, TypeError, ValueError) as e:
        raise MessageParseError(f"malformed l2Book: {e!r}") from e


def parse_bbo(
    data: dict[str, Any], instrument: Instrument, recv_ts_ns: int, recv_mono_ns: int
) -> TopOfBook:
    """One bbo message: [bid, ask], either may be null when that side is empty."""
    try:
        raw_bid, raw_ask = data["bbo"]
        bid = _level(raw_bid, instrument) if raw_bid else None
        ask = _level(raw_ask, instrument) if raw_ask else None
        return TopOfBook(
            symbol=instrument.symbol,
            recv_ts_ns=recv_ts_ns,
            recv_mono_ns=recv_mono_ns,
            bid=bid[0] if bid else None,
            ask=ask[0] if ask else None,
            exch_event_ts_ms=int(data["time"]),
            bid_orders=bid[1] if bid else None,
            ask_orders=ask[1] if ask else None,
        )
    except (KeyError, TypeError, ValueError) as e:
        raise MessageParseError(f"malformed bbo: {e!r}") from e


AGGRESSOR = {"B": 1, "A": -1}  # side is the taker's side (verified: B prints at the ask)


def parse_trades(
    data: list[dict[str, Any]], instrument: Instrument, recv_ts_ns: int, recv_mono_ns: int
) -> list[Trade]:
    """One trades message: one Trade per fill."""
    try:
        return [
            Trade(
                symbol=instrument.symbol,
                trade_id=int(raw["tid"]),
                exch_trade_ts_ms=int(raw["time"]),
                recv_ts_ns=recv_ts_ns,
                recv_mono_ns=recv_mono_ns,
                price_ticks=instrument.to_ticks(raw["px"]),
                qty_steps=instrument.to_steps(raw["sz"]),
                aggressor=AGGRESSOR[raw["side"]],
            )
            for raw in data
        ]
    except (KeyError, TypeError, ValueError) as e:
        raise MessageParseError(f"malformed trades: {e!r}") from e


def parse_asset_ctx(data: dict[str, Any], coin: str, recv_ts_ns: int, recv_mono_ns: int) -> Funding:
    """One activeAssetCtx message (perp). It carries no timestamp."""
    try:
        ctx = data["ctx"]
        return Funding(
            symbol=coin,
            recv_ts_ns=recv_ts_ns,
            recv_mono_ns=recv_mono_ns,
            mark_px=exact_decimal(ctx["markPx"], "markPx"),
            index_px=exact_decimal(ctx["oraclePx"], "oraclePx"),
            mid_px=exact_decimal(ctx.get("midPx"), "midPx"),
            funding_rate=exact_decimal(ctx["funding"], "funding"),
            premium=exact_decimal(ctx.get("premium"), "premium"),
            open_interest=exact_decimal(ctx["openInterest"], "openInterest"),
        )
    except (KeyError, TypeError) as e:
        raise MessageParseError(f"malformed activeAssetCtx: {e!r}") from e
