"""
Venue adapters: everything the live runner needs to know about a venue, behind one
interface (VenueAdapter). The runner, the recorder, replay and the storage layer are
venue-neutral; adding a venue means adding an adapter, a border module (raw formats) and a
core (decision logic).

An adapter provides:
- connections(symbols, kinds): which WebSocket URLs to open and what to send on them;
- fetch(request): the blocking REST call behind a core's Request;
- new_core(symbols, sink): the venue's synchronous state machine (core.VenueCore).
"""

from dataclasses import dataclass
from typing import Any, Protocol

from market_data_collector import binance, hyperliquid
from market_data_collector.binance_core import BinanceCore
from market_data_collector.config import CHECK_LIMIT, HYPERLIQUID_WS_URL, SNAPSHOT_LIMIT
from market_data_collector.core import Request, Sink, VenueCore
from market_data_collector.hyperliquid_core import HyperliquidCore
from market_data_collector.rest_client import (
    get_exchange_info,
    get_snapshot,
    post_hyperliquid_info,
)


@dataclass(frozen=True, slots=True)
class Connection:
    name: str
    url: str
    subscribe: tuple[str, ...] = ()  # messages sent right after connecting
    keepalive: str | None = None  # message sent periodically to keep the connection open


class VenueAdapter(Protocol):
    name: str
    default_symbols: tuple[str, ...]
    stream_kinds: tuple[str, ...]  # every kind this venue can collect

    def connections(self, symbols: list[str], kinds: list[str]) -> list[Connection]: ...

    def fetch(self, request: Request) -> Any: ...

    def new_core(self, symbols: list[str], sink: Sink) -> VenueCore: ...


class BinanceAdapter:
    """Binance USDⓈ-M futures: combined streams on /public and /market, REST depth snapshots."""

    name: str = "binance_usdm"
    default_symbols: tuple[str, ...] = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "HYPEUSDT")
    stream_kinds: tuple[str, ...] = tuple(binance.STREAMS)

    def connections(self, symbols: list[str], kinds: list[str]) -> list[Connection]:
        urls = binance.connection_urls(symbols, kinds)
        return [Connection(route, url) for route, url in urls.items()]

    def fetch(self, request: Request) -> Any:
        if request.kind == "instrument":
            return binance.instrument_payload(get_exchange_info(), request.symbol)
        if request.kind == "snapshot":
            return get_snapshot(request.symbol, SNAPSHOT_LIMIT)
        if request.kind == "check":
            return get_snapshot(request.symbol, CHECK_LIMIT)
        raise ValueError(f"unknown request kind {request.kind!r}")

    def new_core(self, symbols: list[str], sink: Sink) -> VenueCore:
        return BinanceCore(symbols, sink)


class HyperliquidAdapter:
    """
    Hyperliquid perps: two connections (l2Book slow + everything else on "main", l2Book fast
    on "fast"), application-level ping, instrument from info "meta". No REST snapshots: every
    book message is already a snapshot.
    """

    name: str = "hyperliquid"
    default_symbols: tuple[str, ...] = ("BTC", "ETH", "SOL", "HYPE")
    stream_kinds: tuple[str, ...] = ("depth", "bbo", "trades", "funding")

    def connections(self, symbols: list[str], kinds: list[str]) -> list[Connection]:
        return [
            Connection(name, HYPERLIQUID_WS_URL, subs, keepalive=hyperliquid.KEEPALIVE)
            for name, subs in hyperliquid.subscriptions(symbols, kinds).items()
        ]

    def fetch(self, request: Request) -> Any:
        if request.kind == "instrument":
            meta = post_hyperliquid_info({"type": "meta"})
            return hyperliquid.instrument_payload(meta, request.symbol)
        raise ValueError(f"unknown request kind {request.kind!r}")

    def new_core(self, symbols: list[str], sink: Sink) -> VenueCore:
        return HyperliquidCore(symbols, sink)


ADAPTERS: dict[str, VenueAdapter] = {
    "binance_usdm": BinanceAdapter(),
    "hyperliquid": HyperliquidAdapter(),
}
