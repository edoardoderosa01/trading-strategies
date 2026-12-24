"""
Blocking REST calls (requests). Callers in async code must wrap them in asyncio.to_thread so
the event loop keeps running; REST_TIMEOUT bounds them, because a thread cannot be
cancelled. Returns raw JSON: parsing lives in the venue modules.
"""

from typing import Any

import requests

from market_data_collector.config import (
    BINANCE_DEPTH_URL,
    BINANCE_INFO_URL,
    HYPERLIQUID_INFO_URL,
)

REST_TIMEOUT = 10  # seconds: max wait to connect, and max wait between bytes


class RestError(Exception):
    """A REST call failed (network, HTTP status, or not JSON)"""


class SnapshotError(RestError):
    """Error fetching a Binance depth snapshot"""


class ExchangeInfoError(RestError):
    """Error fetching Binance exchange info"""


def _json(response: requests.Response) -> Any:
    response.raise_for_status()
    return response.json()


def get_snapshot(symbol: str, limit: int) -> dict[str, Any]:
    """
    Fetch a Binance order book snapshot (GET /fapi/v1/depth). Weight 20 at limit=1000;
    smaller limits are cheaper (the REST-consistency check uses 20).
    """
    params: dict[str, str | int] = {"symbol": symbol, "limit": limit}
    try:
        payload: dict[str, Any] = _json(
            requests.get(BINANCE_DEPTH_URL, params=params, timeout=REST_TIMEOUT)
        )
        return payload
    except (requests.RequestException, ValueError) as e:
        raise SnapshotError(f"Snapshot fetch failed for {symbol}: {e!r}") from e


def get_exchange_info() -> dict[str, Any]:
    """
    Fetch Binance exchange info for all symbols (the endpoint ignores symbol filters).
    """
    try:
        payload: dict[str, Any] = _json(requests.get(BINANCE_INFO_URL, timeout=REST_TIMEOUT))
        return payload
    except (requests.RequestException, ValueError) as e:
        raise ExchangeInfoError(f"Exchange info fetch failed: {e!r}") from e


def post_hyperliquid_info(body: dict[str, Any]) -> Any:
    """POST a request to the Hyperliquid info endpoint, e.g. {"type": "meta"}."""
    try:
        return _json(requests.post(HYPERLIQUID_INFO_URL, json=body, timeout=REST_TIMEOUT))
    except (requests.RequestException, ValueError) as e:
        raise RestError(f"Hyperliquid info {body} failed: {e!r}") from e
