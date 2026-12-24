import pytest

from market_data_collector.events import BookSnapshot, DepthUpdate
from market_data_collector.orderbook import OrderBook, OrderBookGapError

# Prices and quantities are already integers (ticks, steps): parsing is tested in test_binance.py.


def make_book(bids=(), asks=(), last_update_id=100):
    book = OrderBook()
    book.load_snapshot(
        BookSnapshot(
            symbol="BTCUSDT",
            last_update_id=last_update_id,
            recv_ts_ns=0,
            bids=tuple(bids),
            asks=tuple(asks),
        )
    )
    return book


def event(first_id, final_id, prev_final_id=0, bids=(), asks=()):
    return DepthUpdate(
        symbol="BTCUSDT",
        first_update_id=first_id,
        final_update_id=final_id,
        prev_final_update_id=prev_final_id,
        exch_event_ts_ms=0,
        exch_txn_ts_ms=0,
        recv_ts_ns=0,
        recv_mono_ns=0,
        bids=tuple(bids),
        asks=tuple(asks),
    )


# --- alignment with the snapshot (first event) ---


def test_event_older_than_snapshot_is_ignored():
    book = make_book(bids=[(100, 1)], last_update_id=100)
    applied = book.apply_update(event(90, 99, bids=[(100, 9)]))
    assert applied is False
    assert book.bids == {100: 1}
    assert book.last_update_id == 100
    assert book.synced is False


def test_first_event_covering_snapshot_is_applied():
    book = make_book(last_update_id=100)
    applied = book.apply_update(event(95, 105, bids=[(100, 1)]))
    assert applied is True
    assert book.synced is True
    assert book.last_update_id == 105
    assert book.bids == {100: 1}


def test_first_event_ending_exactly_at_snapshot_is_applied():
    book = make_book(last_update_id=100)
    assert book.apply_update(event(95, 100)) is True


def test_snapshot_older_than_stream_raises():
    book = make_book(last_update_id=100)
    with pytest.raises(OrderBookGapError):
        book.apply_update(event(105, 110))


# --- continuity after alignment (pu) ---


def test_next_event_is_chained_by_pu_not_by_U():
    book = make_book(last_update_id=100)
    book.apply_update(event(95, 105))
    book.apply_update(event(107, 110, prev_final_id=105))
    assert book.last_update_id == 110


def test_pu_mismatch_is_gap_and_leaves_book_unchanged():
    book = make_book(bids=[(100, 1)], last_update_id=100)
    book.apply_update(event(95, 105))
    with pytest.raises(OrderBookGapError):
        book.apply_update(event(107, 110, prev_final_id=104, bids=[(100, 5)]))
    assert book.last_update_id == 105
    assert book.bids == {100: 1}


def test_new_snapshot_requires_new_alignment():
    book = make_book(last_update_id=100)
    book.apply_update(event(95, 105))
    book.load_snapshot(
        BookSnapshot(symbol="BTCUSDT", last_update_id=200, recv_ts_ns=0, bids=(), asks=())
    )
    assert book.synced is False
    with pytest.raises(OrderBookGapError):
        book.apply_update(event(205, 210, prev_final_id=200))


# --- level updates ---


def test_quantity_is_absolute_not_increment():
    book = make_book(bids=[(100, 1)], last_update_id=100)
    book.apply_update(event(100, 101, bids=[(100, 3)]))
    assert book.bids[100] == 3


def test_zero_quantity_deletes_level():
    book = make_book(asks=[(110, 2)], last_update_id=100)
    book.apply_update(event(100, 101, asks=[(110, 0)]))
    assert book.asks == {}


def test_deleting_missing_level_is_harmless():
    book = make_book(last_update_id=100)
    book.apply_update(event(100, 101, asks=[(990, 0)]))
    assert book.asks == {}


def test_snapshot_zero_quantity_levels_are_not_stored():
    book = make_book(bids=[(100, 1), (99, 0)], last_update_id=100)
    assert book.bids == {100: 1}


def test_load_snapshot_replaces_previous_state():
    book = make_book(bids=[(100, 1)], last_update_id=100)
    book.load_snapshot(
        BookSnapshot(symbol="BTCUSDT", last_update_id=200, recv_ts_ns=0, bids=((200, 2),), asks=())
    )
    assert book.bids == {200: 2}
    assert book.last_update_id == 200


# --- top of book ---


def test_best_prices_are_highest_bid_and_lowest_ask():
    book = make_book(bids=[(98, 1), (100, 2), (99, 3)], asks=[(103, 4), (101, 5), (102, 6)])
    assert book.best_bid() == (100, 2)
    assert book.best_ask() == (101, 5)


def test_best_prices_empty_side_is_none():
    book = make_book(bids=[(100, 1)])
    assert book.best_ask() is None


def test_best_bid_follows_deletion_of_top_level():
    book = make_book(bids=[(100, 1), (99, 1)], last_update_id=100)
    book.apply_update(event(100, 101, bids=[(100, 0)]))
    assert book.best_bid() == (99, 1)


def test_top_n_is_ordered_best_first():
    book = make_book(bids=[(98, 1), (100, 2), (99, 3)], asks=[(103, 4), (101, 5), (102, 6)])
    assert book.top_n(2) == ([(100, 2), (99, 3)], [(101, 5), (102, 6)])


def test_top_n_larger_than_book_and_zero():
    book = make_book(bids=[(100, 1)], asks=[(101, 1)])
    assert book.top_n(5) == ([(100, 1)], [(101, 1)])
    assert book.top_n(0) == ([], [])


@pytest.mark.parametrize(
    ("bid", "ask", "crossed"),
    [(100, 101, False), (101, 101, True), (102, 101, True)],  # normal, locked, crossed
)
def test_is_crossed(bid, ask, crossed):
    assert make_book(bids=[(bid, 1)], asks=[(ask, 1)]).is_crossed() is crossed


def test_one_sided_book_is_not_crossed():
    assert make_book(bids=[(100, 1)]).is_crossed() is False


# --- checkpoint and REST-consistency comparison ---


def rest(last_update_id, bids=(), asks=()):
    return BookSnapshot("BTCUSDT", last_update_id, 0, tuple(bids), tuple(asks))


def test_checkpoint_restates_whole_book_best_first():
    book = make_book(bids=[(99, 1), (100, 2)], asks=[(101, 3)])
    book.apply_update(event(90, 105, bids=[(98, 5)]))
    snap = book.checkpoint("BTCUSDT", 7, 8)
    assert snap.last_update_id == 105
    assert snap.bids == ((100, 2), (99, 1), (98, 5))
    assert snap.asks == ((101, 3),)
    assert (snap.recv_ts_ns, snap.recv_mono_ns) == (7, 8)


def test_compare_identical_book_has_no_mismatch():
    book = make_book(bids=[(99, 1), (100, 2)], asks=[(101, 3)])
    result = book.compare(rest(100, bids=[(100, 2), (99, 1)], asks=[(101, 3)]), n=20)
    assert (result.compared, result.excluded, result.mismatches) == (3, 0, 0)


def test_compare_finds_wrong_quantity_and_extra_level():
    book = make_book(bids=[(98, 1), (99, 1), (100, 2)], asks=[(101, 3)])
    # REST says 100 has qty 5 and 99 does not exist: two mismatches inside the range.
    result = book.compare(rest(100, bids=[(100, 5), (98, 1)], asks=[(101, 3)]), n=20)
    assert result.mismatches == 2
    assert result.examples[0].startswith("99:")


def test_compare_excludes_levels_updated_at_or_after_the_snapshot():
    book = make_book(bids=[(100, 2)], asks=[(101, 3)], last_update_id=100)
    book.apply_update(event(95, 110, bids=[(100, 7)]))  # straddles REST id 105
    result = book.compare(rest(105, bids=[(100, 4)], asks=[(101, 3)]), n=20)
    assert (result.compared, result.excluded, result.mismatches) == (1, 1, 0)


def test_compare_only_looks_at_top_n_range():
    book = make_book(bids=[(90, 9), (100, 2)], asks=[(101, 3)])
    result = book.compare(rest(100, bids=[(100, 2)], asks=[(101, 3)]), n=1)
    assert result.mismatches == 0  # 90 is outside the snapshot's top-1 range
