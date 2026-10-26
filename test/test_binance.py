from decimal import Decimal

import pytest

from market_data_collector.binance import (
    MessageParseError,
    decode_json,
    instrument_payload,
    parse_depth_update,
    parse_instrument,
    parse_snapshot,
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
