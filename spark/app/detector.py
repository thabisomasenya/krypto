"""Streaming price anomaly detection, as plain Python.

This module has no Spark or pandas dependency, so the detection rules can be
unit tested in isolation and reused anywhere. The Spark job calls
:func:`score_ticks` once per ``(source, symbol)`` group per micro-batch, and
persists the returned :class:`DetectorState` in Spark's state store between
batches.

Two independent rules are applied to every tick:

``zscore_spike``
    The tick's log return (vs. the previous tick) is compared with the rolling
    mean and standard deviation of the previous ``window_size`` log returns.
    The tick is flagged when ``|z| >= z_threshold``. The current return is
    excluded from its own baseline, so a single spike cannot mask itself.

``pct_move``
    The price is compared with a reference price: the oldest price seen within
    the last ``pct_window_seconds``, or the price at the series' last alert if
    that is more recent. The tick is flagged when the absolute move is at
    least ``pct_threshold`` (e.g. 0.02 = 2%). Re-anchoring at the last alert
    means one jump raises one alert rather than one per tick until it leaves
    the window; ``pct_move`` is also suppressed for ``cooldown_seconds``
    after any alert on the series.
"""

from __future__ import annotations

import math
import os
from collections.abc import Iterable
from dataclasses import dataclass, field


@dataclass(frozen=True)
class DetectorConfig:
    window_size: int = 60
    min_periods: int = 20
    z_threshold: float = 4.0
    pct_window_seconds: int = 300
    pct_threshold: float = 0.02
    cooldown_seconds: int = 60
    max_history: int = 2000

    @classmethod
    def from_env(cls) -> DetectorConfig:
        """Build a config from ``DETECTOR_*`` environment variables."""
        d = cls()
        return cls(
            window_size=int(os.getenv("DETECTOR_WINDOW_SIZE", d.window_size)),
            min_periods=int(os.getenv("DETECTOR_MIN_PERIODS", d.min_periods)),
            z_threshold=float(os.getenv("DETECTOR_Z_THRESHOLD", d.z_threshold)),
            pct_window_seconds=int(os.getenv("DETECTOR_PCT_WINDOW_SECONDS", d.pct_window_seconds)),
            pct_threshold=float(os.getenv("DETECTOR_PCT_THRESHOLD", d.pct_threshold)),
            cooldown_seconds=int(os.getenv("DETECTOR_COOLDOWN_SECONDS", d.cooldown_seconds)),
            max_history=int(os.getenv("DETECTOR_MAX_HISTORY", d.max_history)),
        )

    def __post_init__(self) -> None:
        if self.window_size < 2:
            raise ValueError("window_size must be >= 2")
        if not 2 <= self.min_periods <= self.window_size:
            raise ValueError("min_periods must be between 2 and window_size")
        if self.z_threshold <= 0 or self.pct_threshold <= 0:
            raise ValueError("thresholds must be positive")


@dataclass
class DetectorState:
    """Per-series history kept between micro-batches."""

    ts: list[int] = field(default_factory=list)  # event times, epoch millis, ascending
    prices: list[float] = field(default_factory=list)
    last_alert_ts: int = -1  # event time of the last anomaly; -1 means "never"


@dataclass(frozen=True)
class ScoredTick:
    event_time_ms: int
    price: float
    log_return: float | None
    zscore: float | None
    pct_change: float | None
    is_anomaly: bool
    anomaly_type: str | None
    direction: str | None
    severity: float | None


def _mean_std(values: list[float]) -> tuple[float, float]:
    n = len(values)
    mean = sum(values) / n
    var = sum((v - mean) ** 2 for v in values) / (n - 1)  # sample std
    return mean, math.sqrt(var)


def score_tick(state: DetectorState, ts: int, price: float, cfg: DetectorConfig) -> ScoredTick | None:
    """Score one tick and append it to ``state``.

    Returns ``None`` (and leaves state untouched) for ticks that are out of
    order, duplicated, or have a non-positive price.
    """
    if price is None or not math.isfinite(price) or price <= 0:
        return None
    if state.ts and ts <= state.ts[-1]:
        return None

    log_return = zscore = pct_change = None
    reasons: list[str] = []

    if state.prices:
        log_return = math.log(price / state.prices[-1])

        # Rolling z-score of this return vs. the previous `window_size` returns.
        hist = state.prices[-(cfg.window_size + 1) :]
        returns = [math.log(b / a) for a, b in zip(hist, hist[1:])]
        if len(returns) >= cfg.min_periods:
            mean, std = _mean_std(returns)
            if std > 0:
                zscore = (log_return - mean) / std
                if abs(zscore) >= cfg.z_threshold:
                    reasons.append("zscore_spike")

        # Percent move vs. the reference price (see module docstring).
        anchor = max(ts - cfg.pct_window_seconds * 1000, state.last_alert_ts)
        ref_price = next((p for t, p in zip(state.ts, state.prices) if t >= anchor), None)
        if ref_price is not None:
            pct_change = price / ref_price - 1.0
            cooled_down = state.last_alert_ts < 0 or ts - state.last_alert_ts >= cfg.cooldown_seconds * 1000
            if abs(pct_change) >= cfg.pct_threshold and cooled_down:
                reasons.append("pct_move")

    is_anomaly = bool(reasons)
    if is_anomaly:
        state.last_alert_ts = ts
    direction = severity = None
    if is_anomaly:
        signal = zscore if "zscore_spike" in reasons else pct_change
        direction = "up" if (signal or 0) > 0 else "down"
        # Severity is "how many thresholds over": comparable across both rules.
        candidates = []
        if zscore is not None:
            candidates.append(abs(zscore) / cfg.z_threshold)
        if pct_change is not None:
            candidates.append(abs(pct_change) / cfg.pct_threshold)
        severity = max(candidates) if candidates else None

    _append(state, ts, price, cfg)
    return ScoredTick(
        event_time_ms=ts,
        price=price,
        log_return=log_return,
        zscore=zscore,
        pct_change=pct_change,
        is_anomaly=is_anomaly,
        anomaly_type="+".join(reasons) if reasons else None,
        direction=direction,
        severity=severity,
    )


def _append(state: DetectorState, ts: int, price: float, cfg: DetectorConfig) -> None:
    state.ts.append(ts)
    state.prices.append(price)
    # Keep enough points for both rules: window_size + 1 prices for the
    # z-score, and everything inside the percent-change window.
    cutoff = ts - cfg.pct_window_seconds * 1000
    drop = 0
    max_drop = len(state.ts) - (cfg.window_size + 1)
    while drop < max_drop and state.ts[drop] < cutoff:
        drop += 1
    if drop:
        del state.ts[:drop]
        del state.prices[:drop]
    overflow = len(state.ts) - cfg.max_history
    if overflow > 0:
        del state.ts[:overflow]
        del state.prices[:overflow]


def score_ticks(state: DetectorState, ticks: Iterable[tuple[int, float]], cfg: DetectorConfig) -> list[ScoredTick]:
    """Score a batch of ``(event_time_ms, price)`` ticks in event-time order."""
    out = []
    for ts, price in sorted(ticks, key=lambda t: t[0]):
        scored = score_tick(state, int(ts), float(price), cfg)
        if scored is not None:
            out.append(scored)
    return out
