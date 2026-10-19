from dataclasses import FrozenInstanceError
from decimal import Decimal

import pytest

from market_data_collector.instruments import Instrument, InstrumentError, parse_instrument

BTC = Instrument("BTCUSDT", Decimal("0.10"), Decimal("0.001"))


def symbol_info(symbol="BTCUSDT", filters=None):
    if filters is None:
        filters = [
            {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
            {"filterType": "LOT_SIZE", "stepSize": "0.001"},
        ]
    return {"symbol": symbol, "filters": filters}


# --- conversion ---


@pytest.mark.parametrize(
    ("price", "ticks"),
    [("81280.10", 812801), ("81280.1", 812801), ("81280.00", 812800), ("0", 0)],
)
def test_price_to_ticks_is_exact(price, ticks):
    assert BTC.to_ticks(price) == ticks


@pytest.mark.parametrize(("qty", "steps"), [("8.822", 8822), ("0.000", 0), ("43.786", 43786)])
def test_quantity_to_steps_is_exact(qty, steps):
    assert BTC.to_steps(qty) == steps


def test_off_grid_price_raises():
    with pytest.raises(InstrumentError, match="not a multiple"):
        BTC.to_ticks("81280.05")


@pytest.mark.parametrize("bad", ["NaN", "Infinity", "-1", "abc"])
def test_invalid_price_raises(bad):
    with pytest.raises(InstrumentError):
        BTC.to_ticks(bad)


def test_zero_tick_size_rejected():
    with pytest.raises(InstrumentError):
        Instrument("BTCUSDT", Decimal(0), Decimal("0.001"))


def test_instrument_is_immutable():
    with pytest.raises(FrozenInstanceError):
        BTC.tick_size = Decimal(1)


# --- parsing exchangeInfo ---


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
