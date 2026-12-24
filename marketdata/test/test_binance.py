from decimal import Decimal

import pytest

from market_data_collector.binance import (
    MessageParseError,
    connection_urls,
    decode_json,
    instrument_payload,
    parse_agg_trade,
    parse_book_ticker,
    parse_depth_update,
    parse_instrument,
    parse_mark_price,
    parse_snapshot,
    unwrap,
)
from market_data_collector.events import BookSnapshot, DepthUpdate
from market_data_collector.instruments import Instrument, InstrumentError

BTC = Instrument("BTCUSDT", Decimal("0.10"), Decimal("0.001"))


def symbol_info(symbol="BTCUSDT", filters=None):
    if filters is None:
        filters = [
            {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
            {"filterType": "LOT_SIZE", "stepSize": "0.001"},
        ]
    return {"symbol": symbol, "filters": filters}


def raw_update(**overrides):
    """A valid Binance USDⓈ-M depthUpdate message; overrides replace single fields."""
    raw = {
        "e": "depthUpdate",
        "E": 1760886835123,
        "T": 1760886835120,
        "s": "BTCUSDT",
        "U": 200,
        "u": 210,
        "pu": 199,
        "b": [["81280.10", "8.822"], ["81279.00", "0"]],
        "a": [["81280.20", "1.500"]],
    }
    raw.update(overrides)
    return raw


def parse(raw):
    return parse_depth_update(raw, BTC, recv_ts_ns=111, recv_mono_ns=222)


# --- depth updates ---


def test_valid_update_is_translated_exactly():
    assert parse(raw_update()) == DepthUpdate(
        symbol="BTCUSDT",
        first_update_id=200,
        final_update_id=210,
        prev_final_update_id=199,
        exch_event_ts_ms=1760886835123,
        exch_txn_ts_ms=1760886835120,
        recv_ts_ns=111,
        recv_mono_ns=222,
        bids=((812801, 8822), (812790, 0)),
        asks=((812802, 1500),),
    )


def test_same_price_written_differently_gives_same_ticks():
    a = parse(raw_update(b=[["81280.1", "1"]]))
    b = parse(raw_update(b=[["81280.10", "1"]]))
    assert a.bids == b.bids


def test_zero_quantity_is_kept_as_delete_marker():
    assert parse(raw_update(b=[["81280.10", "0"]])).bids == ((812801, 0),)


@pytest.mark.parametrize(
    "overrides",
    [
        {"e": "aggTrade"},  # wrong event type
        {"s": "ETHUSDT"},  # wrong symbol
        {"b": [["81280.10"]]},  # level without quantity
        {"a": None},  # side missing its list
    ],
)
def test_unexpected_message_raises_parse_error(overrides):
    with pytest.raises(MessageParseError):
        parse(raw_update(**overrides))


def test_missing_field_raises_parse_error():
    raw = raw_update()
    del raw["pu"]
    with pytest.raises(MessageParseError, match="pu"):
        parse(raw)


def test_off_grid_price_keeps_instrument_error():
    with pytest.raises(InstrumentError):
        parse(raw_update(b=[["81280.05", "1"]]))


# --- REST snapshots ---


def test_snapshot_is_translated_exactly():
    raw = {"lastUpdateId": 150, "E": 1, "T": 1, "bids": [["81280.00", "2.000"]], "asks": []}
    assert parse_snapshot(raw, BTC, recv_ts_ns=333) == BookSnapshot(
        symbol="BTCUSDT",
        last_update_id=150,
        recv_ts_ns=333,
        bids=((812800, 2000),),
        asks=(),
        exch_event_ts_ms=1,
        exch_txn_ts_ms=1,
    )


def test_snapshot_missing_field_raises_parse_error():
    with pytest.raises(MessageParseError):
        parse_snapshot({"bids": [], "asks": []}, BTC, recv_ts_ns=0)


# --- exchangeInfo ---


def test_parse_picks_symbol_and_filters():
    info = {"symbols": [symbol_info("ETHUSDT"), symbol_info("BTCUSDT")]}
    assert parse_instrument(info, "BTCUSDT") == BTC


def test_parse_ignores_filter_order():
    filters = [
        {"filterType": "LOT_SIZE", "stepSize": "0.001"},
        {"filterType": "MAX_NUM_ORDERS", "limit": 200},
        {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
    ]
    info = {"symbols": [symbol_info(filters=filters)]}
    assert parse_instrument(info, "BTCUSDT") == BTC


def test_parse_missing_symbol_raises():
    with pytest.raises(InstrumentError, match="not found"):
        parse_instrument({"symbols": [symbol_info("ETHUSDT")]}, "BTCUSDT")


def test_parse_missing_lot_size_raises():
    filters = [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}]
    with pytest.raises(InstrumentError):
        parse_instrument({"symbols": [symbol_info(filters=filters)]}, "BTCUSDT")


def test_instrument_payload_keeps_only_the_symbol():
    info = {"symbols": [symbol_info("ETHUSDT"), symbol_info("BTCUSDT")]}
    payload = instrument_payload(info, "BTCUSDT")
    assert payload == {"symbols": [symbol_info("BTCUSDT")]}
    assert parse_instrument(payload, "BTCUSDT") == BTC


# --- JSON decoding ---


def test_decode_json_returns_object():
    assert decode_json('{"e": "depthUpdate"}') == {"e": "depthUpdate"}


@pytest.mark.parametrize("text", ["not json", '{"e": ', "[1, 2]", ""])
def test_decode_json_rejects_invalid_or_non_object(text):
    with pytest.raises(MessageParseError):
        decode_json(text)


# --- streams (payloads captured live 2026-10-26) ---

BOOK_TICKER = {
    "e": "bookTicker",
    "u": 11928858843090,
    "s": "BTCUSDT",
    "ps": "BTCUSDT",
    "b": "80695.10",
    "B": "14.224",
    "a": "80695.20",
    "A": "4.014",
    "T": 1793028263855,
    "E": 1793028263855,
    "st": 1,
}
AGG_TRADE = {
    "e": "aggTrade",
    "E": 1793027970483,
    "a": 3497107515,
    "s": "BTCUSDT",
    "p": "80575.60",
    "q": "0.052",
    "nq": "0.052",
    "f": 8206300846,
    "l": 8206300852,
    "T": 1793027970456,
    "m": False,
    "st": 1,
}
MARK_PRICE = {
    "e": "markPriceUpdate",
    "E": 1793028015007,
    "s": "BTCUSDT",
    "p": "80610.29757971",
    "ap": "80610.29757971",
    "P": "80415.37067210",
    "i": "80633.75891304",
    "r": "0.00010000",
    "T": 1793030400000,
    "st": 1,
}


def test_connection_urls_split_public_and_market_routes():
    urls = connection_urls(["BTCUSDT", "ETHUSDT"], ["depth", "bbo", "trades", "funding"])
    assert urls == {
        "public": "wss://fstream.binance.com/public/stream?streams="
        "btcusdt@depth@100ms/ethusdt@depth@100ms/btcusdt@bookTicker/ethusdt@bookTicker",
        "market": "wss://fstream.binance.com/market/stream?streams="
        "btcusdt@aggTrade/ethusdt@aggTrade/btcusdt@markPrice@1s/ethusdt@markPrice@1s",
    }


def test_connection_urls_only_open_needed_routes():
    assert list(connection_urls(["BTCUSDT"], ["trades"])) == ["market"]


def test_unwrap_routes_by_event_type_and_symbol():
    kind, symbol, data = unwrap({"stream": "btcusdt@aggTrade", "data": AGG_TRADE})
    assert (kind, symbol, data) == ("trades", "BTCUSDT", AGG_TRADE)


@pytest.mark.parametrize(
    "payload", [{"result": None, "id": 1}, {"data": {"e": "kline", "s": "BTCUSDT"}}]
)
def test_unwrap_rejects_unknown_messages(payload):
    with pytest.raises(MessageParseError):
        unwrap(payload)


def test_book_ticker_in_ticks_and_steps():
    tob = parse_book_ticker(BOOK_TICKER, BTC, 1, 2)
    assert tob.bid == (806951, 14224)
    assert tob.ask == (806952, 4014)
    assert tob.update_id == 11928858843090
    assert (tob.exch_event_ts_ms, tob.exch_txn_ts_ms) == (1793028263855, 1793028263855)


def test_agg_trade_buyer_taker_is_plus_one():
    trade = parse_agg_trade(AGG_TRADE, BTC, 1, 2)
    assert trade.aggressor == 1  # m=False: the buyer was the taker
    assert (trade.price_ticks, trade.qty_steps) == (805756, 52)
    assert (trade.trade_id, trade.first_trade_id, trade.last_trade_id) == (
        3497107515,
        8206300846,
        8206300852,
    )


def test_agg_trade_keeps_the_quantity_without_rpi_fills():
    assert parse_agg_trade({**AGG_TRADE, "nq": "0.050"}, BTC, 1, 2).qty_ex_rpi_steps == 50
    without = {k: value for k, value in AGG_TRADE.items() if k != "nq"}
    assert parse_agg_trade(without, BTC, 1, 2).qty_ex_rpi_steps is None  # unknown, not zero


def test_agg_trade_seller_taker_is_minus_one():
    assert parse_agg_trade({**AGG_TRADE, "m": True}, BTC, 1, 2).aggressor == -1


def test_trade_for_other_symbol_is_rejected():
    with pytest.raises(MessageParseError):
        parse_agg_trade({**AGG_TRADE, "s": "ETHUSDT"}, BTC, 1, 2)


def test_mark_price_keeps_exact_decimals():
    funding = parse_mark_price(MARK_PRICE, "BTCUSDT", 1, 2)
    assert funding.mark_px == Decimal("80610.29757971")
    assert funding.index_px == Decimal("80633.75891304")
    assert funding.funding_rate == Decimal("0.00010000")
    assert funding.next_funding_ts_ms == 1793030400000


@pytest.mark.parametrize("bad", ["abc", "1e-30", "NaN", 1.5])
def test_mark_price_rejects_values_not_storable_exactly(bad):
    with pytest.raises(MessageParseError):
        parse_mark_price({**MARK_PRICE, "p": bad}, "BTCUSDT", 1, 2)


def test_empty_funding_rate_is_absent():
    assert parse_mark_price({**MARK_PRICE, "r": ""}, "BTCUSDT", 1, 2).funding_rate is None
