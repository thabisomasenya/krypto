import json
import random

from producer.config import Settings
from producer.models import PriceTick
from producer.sources import binance, coingecko
from producer.sources.synthetic import RandomWalk


def settings(**env):
    import os

    old = dict(os.environ)
    os.environ.update(env)
    try:
        return Settings.from_env()
    finally:
        os.environ.clear()
        os.environ.update(old)


def test_binance_mini_ticker_parsing():
    msg = {
        "stream": "btcusdt@miniTicker",
        "data": {
            "e": "24hrMiniTicker",
            "E": 1734278400123,
            "s": "BTCUSDT",
            "c": "104250.12000000",
            "o": "101000.0",
            "h": "105000.0",
            "l": "100500.0",
            "v": "1.0",
            "q": "1.0",
        },
    }
    tick = binance.parse_message(msg, "USDT")
    assert tick.source == "binance"
    assert tick.symbol == "BTC" and tick.quote == "USDT"
    assert tick.price == 104250.12
    assert tick.event_time == 1734278400123


def test_binance_agg_trade_uses_trade_time():
    msg = {"data": {"e": "aggTrade", "E": 2, "T": 1, "s": "ETHUSDT", "p": "3900.5", "q": "0.1"}}
    tick = binance.parse_message(msg, "USDT")
    assert (tick.symbol, tick.price, tick.event_time) == ("ETH", 3900.5, 1)


def test_binance_ignores_other_events_and_quotes():
    assert binance.parse_message({"data": {"e": "kline", "s": "BTCUSDT"}}, "USDT") is None
    assert binance.parse_message({"data": {"e": "aggTrade", "s": "BTCEUR", "p": "1", "T": 1}}, "USDT") is None


def test_binance_stream_url():
    s = settings(ASSETS="btc,eth", BINANCE_QUOTE="usdt", BINANCE_STREAM="miniTicker")
    assert binance.stream_url(s) == "wss://stream.binance.com:9443/stream?streams=btcusdt@miniTicker/ethusdt@miniTicker"


def test_coingecko_parsing_maps_ids_to_symbols():
    data = {
        "bitcoin": {"usd": 104250.5, "last_updated_at": 1734278400},
        "ethereum": {"usd": 3900.1, "last_updated_at": 1734278401},
        "unknown-coin": {"usd": 1.0, "last_updated_at": 1},
        "solana": {"last_updated_at": 1},
    }
    ticks = coingecko.parse_response(data, {"bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL"}, "usd")
    assert [(t.symbol, t.price, t.event_time, t.quote) for t in ticks] == [
        ("BTC", 104250.5, 1734278400000, "USD"),
        ("ETH", 3900.1, 1734278401000, "USD"),
    ]


def test_tick_serialisation_matches_spark_schema():
    tick = PriceTick("binance", "BTC", "USDT", 1.5, 10, produced_at=11)
    assert json.loads(tick.to_json()) == {
        "source": "binance",
        "symbol": "BTC",
        "quote": "USDT",
        "price": 1.5,
        "event_time": 10,
        "produced_at": 11,
    }
    assert tick.key == b"binance:BTC"


def test_random_walk_stays_positive_and_spikes():
    walk = RandomWalk(100.0, rng=random.Random(1))
    prices = [walk.step(spike_probability=0.05) for _ in range(2000)]
    assert min(prices) > 0
    moves = [abs(b / a - 1) for a, b in zip(prices, prices[1:])]
    assert max(moves) > 0.03


def test_unknown_source_rejected():
    import pytest

    with pytest.raises(ValueError):
        settings(SOURCES="binance,kraken")
