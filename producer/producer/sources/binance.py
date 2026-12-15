"""Binance WebSocket market streams (push, ~1s latency).

Uses the combined-stream endpoint so one connection carries every symbol:
``wss://stream.binance.com:9443/stream?streams=btcusdt@miniTicker/...``

* ``miniTicker``: one update per second per symbol, only when it changed.
* ``aggTrade``: every aggregated trade (much higher volume).

Binance closes connections after 24h and may drop them at any time, so the
caller reconnects with backoff. Note that binance.com is geo-restricted in
some regions (HTTP 451); point ``BINANCE_WS_URL`` at
``wss://stream.binance.us:9443/stream`` there.
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator

import websockets

from ..config import Settings
from ..models import PriceTick

log = logging.getLogger(__name__)
SOURCE = "binance"


def stream_url(settings: Settings) -> str:
    streams = "/".join(
        f"{asset.lower()}{settings.binance_quote.lower()}@{settings.binance_stream}" for asset in settings.assets
    )
    return f"{settings.binance_ws_url}?streams={streams}"


def parse_message(msg: dict, quote: str) -> PriceTick | None:
    """Turn a combined-stream message into a tick, or ``None`` if not a price event."""
    data = msg.get("data", msg)
    event = data.get("e")
    pair = data.get("s", "")
    if not pair.endswith(quote):
        return None
    if event == "24hrMiniTicker":
        price, ts = data.get("c"), data.get("E")
    elif event == "aggTrade":
        price, ts = data.get("p"), data.get("T")
    else:
        return None
    if price is None or ts is None:
        return None
    return PriceTick(
        source=SOURCE,
        symbol=pair[: -len(quote)],
        quote=quote,
        price=float(price),
        event_time=int(ts),
    )


async def stream(settings: Settings) -> AsyncIterator[PriceTick]:
    url = stream_url(settings)
    log.info("Connecting to Binance: %s", url)
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**20) as ws:
        log.info("Binance stream connected (%d symbols)", len(settings.assets))
        async for raw in ws:
            tick = parse_message(json.loads(raw), settings.binance_quote)
            if tick is not None:
                yield tick
