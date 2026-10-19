from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any


class InstrumentError(Exception):
    """Instrument metadata missing, or price/quantity not a multiple of tick/step size"""


def _to_units(value: str, unit: Decimal, what: str) -> int:
    """
    Convert a price or quantity to integer units based on the tick or step size.
    Raise InstrumentError if the value is not a multiple of the unit.
    """
    try:
        number = Decimal(value)
    except InvalidOperation as e:
        raise InstrumentError(f"{what} {value!r} is not a number") from e
    if not number.is_finite() or number < 0:
        raise InstrumentError(f"{what} {value!r} is not a positive finite number")
    units, remainder = divmod(number, unit)
    if remainder != 0:
        raise InstrumentError(f"{what} {value!r} is not a multiple of {unit}")
    return int(units)


@dataclass(frozen=True, slots=True)
class Instrument:
    symbol: str
    tick_size: Decimal
    step_size: Decimal

    def __post_init__(self) -> None:
        if self.tick_size <= 0 or self.step_size <= 0:
            raise InstrumentError(
                f"Instrument {self.symbol} has non-positive tick size {self.tick_size} "
                f"or step size {self.step_size}"
            )

    def to_ticks(self, price: str) -> int:
        return _to_units(price, self.tick_size, "Price")

    def to_steps(self, quantity: str) -> int:
        return _to_units(quantity, self.step_size, "Quantity")


def parse_instrument(exchange_info: dict[str, Any], symbol: str) -> Instrument:
    """
    Build an Instrument from a Binance USDⓈ-M /fapi/v1/exchangeInfo response.
    """
    info = next((s for s in exchange_info["symbols"] if s["symbol"] == symbol), None)
    if info is None:
        raise InstrumentError(f"symbol {symbol} not found in exchangeInfo")
    filters = {f["filterType"]: f for f in info["filters"]}
    try:
        tick_size = Decimal(filters["PRICE_FILTER"]["tickSize"])
        step_size = Decimal(filters["LOT_SIZE"]["stepSize"])
    except KeyError as e:
        raise InstrumentError(f"{symbol}: missing filter field {e}") from e
    return Instrument(symbol, tick_size, step_size)
