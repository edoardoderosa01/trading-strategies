"""
Property-based tests (hypothesis): invariants checked on thousands of random inputs instead
of a few hand-picked ones. Each test states the invariant in its name.
"""

from decimal import Decimal

from hypothesis import given, settings
from hypothesis import strategies as st

from market_data_collector.events import BookSnapshot, DepthUpdate
from market_data_collector.instruments import Instrument
from market_data_collector.orderbook import OrderBook, diff_snapshots

PRICES = st.integers(min_value=1, max_value=60)
QTY = st.integers(min_value=0, max_value=5)  # 0 = delete
LEVELS = st.lists(st.tuples(PRICES, QTY), max_size=8)


def side_dict(levels):
    """Reference model of one side: last write wins, quantity 0 removes the level."""
    side = {}
    for price, qty in levels:
        if qty == 0:
            side.pop(price, None)
        else:
            side[price] = qty
    return side


@st.composite
def book_history(draw):
    """
    A snapshot at update id 100 (bids below 30, asks above 30, so it starts uncrossed) and a
    valid event chain: the first event covers id 100, then each pu is the previous u, and U
    may skip numbers (as on Binance futures).
    """
    bids = draw(st.dictionaries(st.integers(1, 29), st.integers(1, 5), max_size=10))
    asks = draw(st.dictionaries(st.integers(31, 60), st.integers(1, 5), max_size=10))
    snapshot = BookSnapshot("X", 100, 0, tuple(bids.items()), tuple(asks.items()))
    events = []
    first, final, prev = 100 - draw(st.integers(0, 3)), 100 + draw(st.integers(0, 3)), 0
    for _ in range(draw(st.integers(0, 15))):
        bid_levels, ask_levels = tuple(draw(LEVELS)), tuple(draw(LEVELS))
        events.append(DepthUpdate("X", first, final, prev, 0, 0, 0, 0, bid_levels, ask_levels))
        prev = final
        first = final + draw(st.integers(1, 3))
        final = first + draw(st.integers(0, 3))
    return snapshot, events


def apply_history(snapshot, events):
    book = OrderBook()
    book.load_snapshot(snapshot)
    for event in events:
        assert book.apply_update(event)
    return book


@settings(max_examples=300)
@given(book_history())
def test_book_always_equals_the_reference_model(history):
    snapshot, events = history
    book = apply_history(snapshot, events)
    bids = side_dict(list(snapshot.bids) + [lvl for e in events for lvl in e.bids])
    asks = side_dict(list(snapshot.asks) + [lvl for e in events for lvl in e.asks])
    assert dict(book.bids) == bids
    assert dict(book.asks) == asks
    top_bids, top_asks = book.top_n(3)
    assert top_bids == sorted(bids.items(), reverse=True)[:3]
    assert top_asks == sorted(asks.items())[:3]


@settings(max_examples=300)
@given(book_history())
def test_rest_check_never_reports_a_false_mismatch(history):
    """A REST snapshot of the true state at the book's last id must match on every level."""
    book = apply_history(*history)
    rest = BookSnapshot(
        "X", book.last_update_id, 0, tuple(book.bids.items()), tuple(book.asks.items())
    )
    result = book.compare(rest, n=20)
    assert result.mismatches == 0


@st.composite
def visible_book(draw):
    prices = draw(st.lists(PRICES, unique=True, max_size=10))
    levels = tuple((p, draw(st.integers(1, 9))) for p in sorted(prices, reverse=True))
    orders = tuple(draw(st.integers(1, 4)) for _ in levels)
    return levels, orders


def apply_diff(levels, orders, changes, change_orders):
    side = {p: (q, n) for (p, q), n in zip(levels, orders, strict=True)}
    for (price, qty), n in zip(changes, change_orders, strict=True):
        if qty == 0:
            side.pop(price, None)
        else:
            side[price] = (qty, n)
    return side


@settings(max_examples=300)
@given(visible_book(), visible_book(), visible_book(), visible_book())
def test_snapshot_diff_applied_to_old_gives_new(old_bids, old_asks, new_bids, new_asks):
    old = BookSnapshot(
        "X", None, 0, old_bids[0], old_asks[0], None, None, None, old_bids[1], old_asks[1]
    )
    new = BookSnapshot(
        "X", None, 0, new_bids[0], new_asks[0], None, None, None, new_bids[1], new_asks[1]
    )
    bids, asks, bid_orders, ask_orders = diff_snapshots(old, new)
    assert apply_diff(*old_bids, bids, bid_orders) == apply_diff(*new_bids, (), ())
    assert apply_diff(*old_asks, asks, ask_orders) == apply_diff(*new_asks, (), ())


@given(
    st.integers(min_value=0, max_value=10**12),
    st.sampled_from(["0.1", "0.10", "0.01", "0.00001", "1", "5", "0.5"]),
)
def test_ticks_round_trip_exactly(ticks, tick_size):
    instrument = Instrument("X", Decimal(tick_size), Decimal("0.001"))
    assert instrument.to_ticks(str(instrument.from_ticks(ticks))) == ticks
