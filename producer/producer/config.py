"""Producer settings, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass

# CoinGecko identifies coins by id, not ticker. Extend this map to add assets.
COINGECKO_IDS = {
    "BTC": "bitcoin",
    "ETH": "ethereum",
    "SOL": "solana",
    "BNB": "binancecoin",
    "XRP": "ripple",
    "ADA": "cardano",
    "DOGE": "dogecoin",
    "AVAX": "avalanche-2",
    "LINK": "chainlink",
    "DOT": "polkadot",
}


def _list(name: str, default: str) -> list[str]:
    return [v.strip() for v in os.getenv(name, default).split(",") if v.strip()]


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    kafka_topic: str
    kafka_partitions: int
    sources: list[str]
    assets: list[str]
    binance_ws_url: str
    binance_quote: str
    binance_stream: str
    coingecko_url: str
    coingecko_api_key: str | None
    coingecko_vs: str
    coingecko_poll_seconds: float
    synthetic_tick_seconds: float
    synthetic_spike_probability: float
    stats_interval_seconds: float

    @classmethod
    def from_env(cls) -> Settings:
        s = cls(
            kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
            kafka_topic=os.getenv("KAFKA_TOPIC", "crypto-prices"),
            kafka_partitions=int(os.getenv("KAFKA_TOPIC_PARTITIONS", "3")),
            sources=[v.lower() for v in _list("SOURCES", "binance,coingecko")],
            assets=[v.upper() for v in _list("ASSETS", "BTC,ETH,SOL,BNB,XRP,ADA,DOGE")],
            binance_ws_url=os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443/stream"),
            binance_quote=os.getenv("BINANCE_QUOTE", "USDT").upper(),
            binance_stream=os.getenv("BINANCE_STREAM", "miniTicker"),
            coingecko_url=os.getenv("COINGECKO_URL", "https://api.coingecko.com/api/v3"),
            coingecko_api_key=os.getenv("COINGECKO_API_KEY") or None,
            coingecko_vs=os.getenv("COINGECKO_VS_CURRENCY", "usd").lower(),
            coingecko_poll_seconds=float(os.getenv("COINGECKO_POLL_SECONDS", "30")),
            synthetic_tick_seconds=float(os.getenv("SYNTHETIC_TICK_SECONDS", "1")),
            synthetic_spike_probability=float(os.getenv("SYNTHETIC_SPIKE_PROBABILITY", "0.003")),
            stats_interval_seconds=float(os.getenv("STATS_INTERVAL_SECONDS", "60")),
        )
        unknown = set(s.sources) - {"binance", "coingecko", "synthetic"}
        if unknown:
            raise ValueError(f"Unknown SOURCES: {sorted(unknown)}")
        if s.binance_stream not in {"miniTicker", "aggTrade"}:
            raise ValueError("BINANCE_STREAM must be miniTicker or aggTrade")
        return s
