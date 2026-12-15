"""CoinGecko REST polling (pull, aggregated market price).

CoinGecko has no free streaming API, so ``/simple/price`` is polled. Its
aggregated price only refreshes every so often, so ticks are emitted only
when ``last_updated_at`` moves forward. The public API is rate limited
(roughly 5 to 30 calls/minute depending on load); a free demo key raises that
and is sent as ``x-cg-demo-api-key`` when ``COINGECKO_API_KEY`` is set.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator

import httpx

from ..config import COINGECKO_IDS, Settings
from ..models import PriceTick

log = logging.getLogger(__name__)
SOURCE = "coingecko"


def parse_response(data: dict, id_to_symbol: dict[str, str], vs: str) -> list[PriceTick]:
    ticks = []
    for coin_id, fields in data.items():
        symbol = id_to_symbol.get(coin_id)
        price = fields.get(vs)
        updated = fields.get("last_updated_at")
        if symbol is None or price is None or updated is None:
            continue
        ticks.append(
            PriceTick(
                source=SOURCE,
                symbol=symbol,
                quote=vs.upper(),
                price=float(price),
                event_time=int(updated) * 1000,
            )
        )
    return ticks


async def stream(settings: Settings) -> AsyncIterator[PriceTick]:
    id_to_symbol = {COINGECKO_IDS[a]: a for a in settings.assets if a in COINGECKO_IDS}
    missing = [a for a in settings.assets if a not in COINGECKO_IDS]
    if missing:
        log.warning("No CoinGecko id mapped for %s; skipping them", missing)
    params = {
        "ids": ",".join(id_to_symbol),
        "vs_currencies": settings.coingecko_vs,
        "include_last_updated_at": "true",
        "precision": "full",
    }
    headers = {"accept": "application/json"}
    if settings.coingecko_api_key:
        headers["x-cg-demo-api-key"] = settings.coingecko_api_key

    last_seen: dict[str, int] = {}
    async with httpx.AsyncClient(base_url=settings.coingecko_url, headers=headers, timeout=15) as client:
        while True:
            resp = await client.get("/simple/price", params=params)
            if resp.status_code == 429:
                wait = float(resp.headers.get("retry-after", 60))
                log.warning("CoinGecko rate limited; sleeping %.0fs", wait)
                await asyncio.sleep(wait)
                continue
            resp.raise_for_status()
            for tick in parse_response(resp.json(), id_to_symbol, settings.coingecko_vs):
                if tick.event_time > last_seen.get(tick.symbol, 0):
                    last_seen[tick.symbol] = tick.event_time
                    yield tick
            await asyncio.sleep(settings.coingecko_poll_seconds)
