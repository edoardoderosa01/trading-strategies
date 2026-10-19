"""
Blocking REST calls to Binance USDⓈ-M (requests). Callers in async code must wrap them in
asyncio.to_thread so the event loop keeps running; REST_TIMEOUT bounds them, because a
thread cannot be cancelled. Returns raw JSON: parsing lives in binance.py.
"""

import requests

from market_data_collector.config import INFO_URL, REST_URL

REST_TIMEOUT = 10  # seconds: max wait to connect, and max wait between bytes


class SnapshotError(Exception):
    """Error fetching snapshot from REST API"""


class ExchangeInfoError(Exception):
    """Error fetching exchange info from REST API"""


def get_snapshot(symbol: str, limit: int) -> dict:
    """
    Fetch the order book snapshot (GET /fapi/v1/depth; weight 20 at limit=1000).
    """
    params = {"symbol": symbol, "limit": limit}
    url = REST_URL
    try:
        response = requests.get(url, params=params, timeout=REST_TIMEOUT)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        raise SnapshotError(f"Snapshot fetch failed for {symbol}: {e!r}") from e


def get_exchange_info() -> dict:
    """
    Fetch the exchange info for all symbols (as endpoint ignores symbol filters).
    """
    try:
        response = requests.get(INFO_URL, timeout=REST_TIMEOUT)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        raise ExchangeInfoError(f"Exchange info fetch failed: {e!r}") from e
