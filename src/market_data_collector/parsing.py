"""
Venue-neutral parsing helpers used by the venue border modules (binance.py, hyperliquid.py).
"""

import json
from decimal import Decimal, InvalidOperation
from typing import Any

from market_data_collector.storage import decimal_fits


class MessageParseError(Exception):
    """A venue sent a message with an unexpected shape or content"""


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


def exact_decimal(value: Any, what: str) -> Decimal | None:
    """
    Parse an exchange decimal string exactly (never via float). "" and None mean "absent".
    Raise MessageParseError if it is not a finite number storable without rounding.
    """
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise MessageParseError(f"{what} {value!r} is not a decimal string")
    try:
        number = Decimal(value)
    except InvalidOperation as e:
        raise MessageParseError(f"{what} {value!r} is not a number") from e
    if not decimal_fits(number):
        raise MessageParseError(f"{what} {value!r} is not storable exactly")
    return number
