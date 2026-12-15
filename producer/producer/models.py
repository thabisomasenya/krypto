"""The message contract shared with the Spark consumer."""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field


def now_ms() -> int:
    return int(time.time() * 1000)


@dataclass(frozen=True)
class PriceTick:
    """One price observation for one asset from one source.

    ``symbol`` is the normalised base asset (``BTC``), so the same coin from
    Binance (``BTCUSDT``) and CoinGecko (``bitcoin``) lines up downstream.
    ``event_time`` is when the exchange observed the price, in epoch millis.
    """

    source: str
    symbol: str
    quote: str
    price: float
    event_time: int
    produced_at: int = field(default_factory=now_ms)

    @property
    def key(self) -> bytes:
        # Keying by series keeps each (source, symbol) ordered within a partition.
        return f"{self.source}:{self.symbol}".encode()

    def to_json(self) -> bytes:
        return json.dumps(asdict(self), separators=(",", ":")).encode()
