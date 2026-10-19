"""
Instrument price/quantity grid and exact conversion between exchange strings and integers.

Every valid price is k * tick_size and every valid quantity k * step_size for a whole k.
The collector stores k (an int), never a float: integer keys compare and hash exactly,
and they map directly onto int64 parquet columns. Venue-neutral: each venue module
(e.g. binance.py) builds an Instrument from its own metadata format.
"""

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation


class InstrumentError(Exception):
    """Instrument metadata missing, or price/quantity not a multiple of tick/step size"""


def _to_units(value: str, unit: Decimal, what: str) -> int:
    """
    Convert a decimal string to an exact whole number of units (ticks or steps).
    Raise InstrumentError instead of rounding: an off-grid value means the grid we hold
    is wrong (e.g. the exchange changed the tick size), and rounding would hide it.
    """
    try:
        number = Decimal(value)  # from str, never from float: Decimal(0.1) is not 0.1
    except InvalidOperation as e:
        raise InstrumentError(f"{what} {value!r} is not a number") from e
    # is_finite() must come first: comparing or dividing NaN raises InvalidOperation.
    if not number.is_finite() or number < 0:
        raise InstrumentError(f"{what} {value!r} is not a finite non-negative number")
    units, remainder = divmod(number, unit)
    if remainder != 0:
        raise InstrumentError(f"{what} {value!r} is not a multiple of {unit}")
    return int(units)


@dataclass(frozen=True, slots=True)
class Instrument:
    """
    Price and quantity grid of one symbol. Immutable: a grid change means a new Instrument
    (fetched on the next bootstrap), never an in-place edit.
    """

    symbol: str
    tick_size: Decimal  # price increment, e.g. 0.10 USDT
    step_size: Decimal  # quantity increment (lot), e.g. 0.001 BTC

    def __post_init__(self) -> None:
        if self.tick_size <= 0 or self.step_size <= 0:
            raise InstrumentError(
                f"Instrument {self.symbol} has non-positive tick size {self.tick_size} "
                f"or step size {self.step_size}"
            )

    def to_ticks(self, price: str) -> int:
        """Exchange price string -> integer ticks. O(1)."""
        return _to_units(price, self.tick_size, "Price")

    def to_steps(self, quantity: str) -> int:
        """Exchange quantity string -> integer steps. O(1)."""
        return _to_units(quantity, self.step_size, "Quantity")

    def from_ticks(self, ticks: int) -> Decimal:
        """Integer ticks -> exact Decimal price, for display and reports only."""
        return ticks * self.tick_size

    def from_steps(self, steps: int) -> Decimal:
        """Integer steps -> exact Decimal quantity, for display and reports only."""
        return steps * self.step_size
