"""
Local L2 order book for one symbol, kept in sync with Binance USDⓈ-M diff-depth events.

Prices are integer ticks and quantities integer steps. Each side is a SortedDict: a hash
map (price -> qty) plus a sorted list of prices, so the best price is read without scanning.

Complexity, L = levels on one side (~1000 after a snapshot, can grow with diffs):
- quantity change on an existing level: O(1); new or deleted level: O(log L) amortised
- best_bid / best_ask / is_crossed: O(1)
- top_n(n): O(log L + n)
- load_snapshot: O(L log L); memory: O(L), plus O(P) for the per-price "last touched"
  ids (P = distinct prices updated since the snapshot), used by the REST-consistency check.
  P only grows while the book stays in sync; the daily planned restart bounds it.
"""

from dataclasses import dataclass, field

from sortedcontainers import SortedDict

from market_data_collector.events import BookSnapshot, DepthUpdate, Level


class OrderBookError(Exception):
    """Base class for order book errors"""


class OrderBookGapError(OrderBookError):
    """Raised when a gap is detected in the order book updates: the book must be rebuilt"""


class CrossedBookError(OrderBookError):
    """Raised when best bid >= best ask: a bug in our code, never a market state"""


class OrderBook:
    """
    Sync rules (Binance USDⓈ-M "local order book"):
    - after a snapshot, drop events with u < lastUpdateId;
    - the first applied event must satisfy U <= lastUpdateId <= u;
    - every later event must satisfy pu == previous u, otherwise there is a gap.
    Quantities are absolute (not increments); quantity 0 deletes the level.
    """

    def __init__(self) -> None:
        self.bids: SortedDict = SortedDict()  # price_ticks -> qty_steps, best = highest
        self.asks: SortedDict = SortedDict()  # price_ticks -> qty_steps, best = lowest
        self.last_update_id: int | None = None
        self.synced = False  # True once an event has been aligned with the snapshot
        # price_ticks -> final_update_id of the last event that set or deleted the level
        self.bid_touched: dict[int, int] = {}
        self.ask_touched: dict[int, int] = {}

    def load_snapshot(self, snapshot: BookSnapshot) -> None:
        """
        Replace the whole book with a REST snapshot. The next event must align again.
        """
        # Zero-quantity levels mean "no level", so they are never stored.
        self.bids = SortedDict((price, qty) for price, qty in snapshot.bids if qty > 0)
        self.asks = SortedDict((price, qty) for price, qty in snapshot.asks if qty > 0)
        self.last_update_id = snapshot.last_update_id
        self.synced = False
        self.bid_touched = {}
        self.ask_touched = {}

    @staticmethod
    def _update_side(
        side: SortedDict, touched: dict[int, int], levels: tuple[Level, ...], update_id: int
    ) -> None:
        """
        Apply absolute level quantities to one side; quantity 0 deletes the level.
        Deleting a level we do not hold is normal (it may have been outside our depth).
        """
        for price, qty in levels:
            if qty == 0:
                side.pop(price, None)
            else:
                side[price] = qty
            touched[price] = update_id

    def apply_update(self, event: DepthUpdate) -> bool:
        """
        Apply one diff-depth event.
        Return False if the event is older than the snapshot (ignored).
        Raise OrderBookGapError if the event does not continue the book; the book is
        then unchanged, and the caller must resync from a new snapshot.
        """
        if self.last_update_id is None:
            raise OrderBookError("apply_update before load_snapshot")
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
        self._update_side(self.bids, self.bid_touched, event.bids, event.final_update_id)
        self._update_side(self.asks, self.ask_touched, event.asks, event.final_update_id)
        self.last_update_id = event.final_update_id
        self.synced = True
        return True

    def best_bid(self) -> Level | None:
        """Highest bid as (price_ticks, qty_steps), or None if the side is empty. O(1)."""
        return self.bids.peekitem(-1) if self.bids else None

    def best_ask(self) -> Level | None:
        """Lowest ask as (price_ticks, qty_steps), or None if the side is empty. O(1)."""
        return self.asks.peekitem(0) if self.asks else None

    def top_n(self, n: int) -> tuple[list[Level], list[Level]]:
        """
        Best n levels per side, best first: (bids by descending price, asks by ascending price).
        O(log L + n).
        """
        if n <= 0:
            return [], []
        bids = list(reversed(self.bids.items()[-n:]))
        asks = list(self.asks.items()[:n])
        return bids, asks

    def is_crossed(self) -> bool:
        """
        True if best bid >= best ask (i.e., book is wrong).
        Locked (equal) counts as crossed for the same reason. O(1).
        """
        if not self.bids or not self.asks:
            return False
        best_bid: int = self.bids.peekitem(-1)[0]
        best_ask: int = self.asks.peekitem(0)[0]
        return best_bid >= best_ask

    def checkpoint(self, symbol: str, recv_ts_ns: int, recv_mono_ns: int | None) -> BookSnapshot:
        """The whole book restated as a snapshot at its current update id. O(L)."""
        return BookSnapshot(
            symbol=symbol,
            last_update_id=self.last_update_id,
            recv_ts_ns=recv_ts_ns,
            bids=tuple(reversed(self.bids.items())),
            asks=tuple(self.asks.items()),
            recv_mono_ns=recv_mono_ns,
        )

    def compare(self, snapshot: BookSnapshot, n: int) -> "Comparison":
        """
        Compare the book with an independent REST snapshot on the snapshot's top n levels
        per side. Every price between the snapshot's best and n-th level is checked, on
        both sides, so a level the book has but the snapshot lacks is also a mismatch.
        A price whose last update has final_update_id >= the snapshot's lastUpdateId is
        excluded: that event may be only partly inside the snapshot.
        Requires self.last_update_id >= snapshot.last_update_id (the book has caught up).
        O(m log m) for m levels in range (sorting), plus O(log L) to find them.
        """
        assert snapshot.last_update_id is not None
        cutoff = snapshot.last_update_id
        result = Comparison()
        sides = (
            (self.bids, self.bid_touched, sorted(snapshot.bids, reverse=True)[:n]),
            (self.asks, self.ask_touched, sorted(snapshot.asks)[:n]),
        )
        for book_side, touched, snap_levels in sides:
            if not snap_levels:
                continue
            snap = dict(snap_levels)
            low, high = min(snap), max(snap)
            prices = set(snap) | set(book_side.irange(low, high))
            for price in sorted(prices):
                if touched.get(price, -1) >= cutoff:
                    result.excluded += 1
                    continue
                result.compared += 1
                book_qty, snap_qty = book_side.get(price, 0), snap.get(price, 0)
                if book_qty != snap_qty:
                    result.mismatches += 1
                    if len(result.examples) < 3:
                        result.examples.append(f"{price}: book {book_qty} vs rest {snap_qty}")
        return result


@dataclass
class Comparison:
    """Outcome of OrderBook.compare."""

    compared: int = 0
    excluded: int = 0
    mismatches: int = 0
    examples: list[str] = field(default_factory=list)


def _side_diff(
    old: tuple[Level, ...],
    old_orders: tuple[int, ...] | None,
    new: tuple[Level, ...],
    new_orders: tuple[int, ...] | None,
    descending: bool,
) -> tuple[tuple[Level, ...], tuple[int, ...]]:
    before = {p: (q, n) for (p, q), n in zip(old, old_orders or [0] * len(old), strict=True)}
    after = {p: (q, n) for (p, q), n in zip(new, new_orders or [0] * len(new), strict=True)}
    changed = [(p, qn) for p, qn in after.items() if before.get(p) != qn]
    changed += [(p, (0, 0)) for p in before.keys() - after.keys()]
    changed.sort(reverse=descending)
    return tuple((p, q) for p, (q, _) in changed), tuple(n for _, (_, n) in changed)


def diff_snapshots(
    old: BookSnapshot, new: BookSnapshot
) -> tuple[tuple[Level, ...], tuple[Level, ...], tuple[int, ...], tuple[int, ...]]:
    """
    Levels that changed between two consecutive snapshots of a snapshot-only feed:
    (bids, asks, bid_orders, ask_orders), each side best first. A level present before and
    absent now is reported with quantity 0 and 0 orders. Applying the result to `old`
    gives `new`. O(L log L) for L visible levels (sorting the changes; L <= 20 today).
    """
    bids, bid_orders = _side_diff(old.bids, old.bid_orders, new.bids, new.bid_orders, True)
    asks, ask_orders = _side_diff(old.asks, old.ask_orders, new.asks, new.ask_orders, False)
    return bids, asks, bid_orders, ask_orders
