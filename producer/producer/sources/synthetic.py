"""Synthetic prices for offline demos and tests.

Each asset follows geometric Brownian motion, with occasional injected jumps
of 3 to 8 percent so the detector has something to find. Useful where the
exchange APIs are blocked, or to demo the dashboard without waiting for a
real market move.
"""

from __future__ import annotations

import asyncio
import math
import random
from collections.abc import AsyncIterator

from ..config import Settings
from ..models import PriceTick, now_ms

SOURCE = "synthetic"
START_PRICES = {
    "BTC": 100_000.0,
    "ETH": 3_500.0,
    "SOL": 200.0,
    "BNB": 700.0,
    "XRP": 2.2,
    "ADA": 0.9,
    "DOGE": 0.3,
    "AVAX": 40.0,
    "LINK": 22.0,
    "DOT": 7.0,
}


class RandomWalk:
    def __init__(self, price: float, vol_per_tick: float = 0.0008, rng: random.Random | None = None):
        self.price = price
        self.vol = vol_per_tick
        self.rng = rng or random.Random()

    def step(self, spike_probability: float) -> float:
        shock = self.rng.gauss(0, self.vol)
        if self.rng.random() < spike_probability:
            shock += self.rng.choice((-1, 1)) * self.rng.uniform(0.03, 0.08)
        self.price *= math.exp(shock)
        return self.price


async def stream(settings: Settings) -> AsyncIterator[PriceTick]:
    walks = {a: RandomWalk(START_PRICES.get(a, 10.0)) for a in settings.assets}
    while True:
        ts = now_ms()
        for asset, walk in walks.items():
            yield PriceTick(
                source=SOURCE,
                symbol=asset,
                quote="USD",
                price=round(walk.step(settings.synthetic_spike_probability), 8),
                event_time=ts,
            )
        await asyncio.sleep(settings.synthetic_tick_seconds)
