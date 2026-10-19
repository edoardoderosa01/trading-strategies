from market_data_collector.events import BookSnapshot, DepthUpdate, Level


class OrderBookError(Exception):
    """Base class for order book errors"""


class OrderBookGapError(OrderBookError):
    """Raised when a gap is detected in the order book updates"""


class CrossedBookError(OrderBookError):
    """Raised when the order book becomes crossed"""


class OrderBook:
    def __init__(self) -> None:
        self.bids: dict[int, int] = {}  # price_ticks -> qty_steps
        self.asks: dict[int, int] = {}
        self.last_update_id: int | None = None
        self.synced = False

    def load_snapshot(self, snapshot: BookSnapshot) -> None:
        """
        Load and substitute the order book snapshot from the REST API.
        """
        # Zero-quantity levels mean "no level", so they are never stored.
        self.bids = {price: qty for price, qty in snapshot.bids if qty > 0}
        self.asks = {price: qty for price, qty in snapshot.asks if qty > 0}
        self.last_update_id = snapshot.last_update_id
        self.synced = False

    @staticmethod
    def _update_side(side: dict[int, int], levels: tuple[Level, ...]) -> None:
        """
        Apply absolute level quantities to one side; quantity 0 deletes the level.
        """
        for price, qty in levels:
            if qty == 0:
                side.pop(price, None)
            else:
                side[price] = qty

    def apply_update(self, event: DepthUpdate) -> bool:
        """
        Apply one USDⓈ-M futures diff-depth event (Binance local order book rules).
        Return False if the event is older than the snapshot (ignored).
        Raise OrderBookGapError if the event does not continue the book.
        """
        if not self.synced:
            if event.final_update_id < self.last_update_id:
                return False
            if not (event.first_update_id <= self.last_update_id <= event.final_update_id):
                raise OrderBookGapError(
                    f"first event U={event.first_update_id} u={event.final_update_id} "
                    f"does not cover snapshot {self.last_update_id}"
                )
        elif event.prev_final_update_id != self.last_update_id:
            raise OrderBookGapError(
                f"expected pu={self.last_update_id}, got pu={event.prev_final_update_id}"
            )
        self._update_side(self.bids, event.bids)
        self._update_side(self.asks, event.asks)
        self.last_update_id = event.final_update_id
        self.synced = True
        return True
