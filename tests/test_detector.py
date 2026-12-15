import math
import random

import pytest

from detector import DetectorConfig, DetectorState, score_tick, score_ticks

SEC = 1000


def calm_series(n, start=100.0, vol=0.0003, seed=7, t0=0, step=SEC):
    rng = random.Random(seed)
    price, out = start, []
    for i in range(n):
        price *= math.exp(rng.gauss(0, vol))
        out.append((t0 + i * step, price))
    return out


def test_no_anomalies_on_calm_random_walk():
    cfg = DetectorConfig()
    # ~0.03% per-second volatility, roughly BTC on a normal day
    scored = score_ticks(DetectorState(), calm_series(500), cfg)
    assert len(scored) == 500
    assert not any(s.is_anomaly for s in scored)


def test_zscore_spike_is_flagged_with_direction():
    cfg = DetectorConfig(pct_threshold=0.5)  # isolate the z-score rule
    state = DetectorState()
    ticks = calm_series(100)
    score_ticks(state, ticks, cfg)
    last_t, last_p = ticks[-1]
    spike = score_tick(state, last_t + SEC, last_p * 0.99, cfg)
    assert spike.is_anomaly
    assert spike.anomaly_type == "zscore_spike"
    assert spike.direction == "down"
    assert spike.zscore < -cfg.z_threshold
    assert spike.severity >= 1


def test_zscore_needs_min_periods():
    cfg = DetectorConfig(min_periods=20, pct_threshold=0.5)
    state = DetectorState()
    ticks = calm_series(10)
    score_ticks(state, ticks, cfg)
    s = score_tick(state, ticks[-1][0] + SEC, ticks[-1][1] * 1.2, cfg)
    assert s.zscore is None
    assert not s.is_anomaly


def test_pct_move_flags_slow_drift_and_respects_cooldown():
    # A steady climb has a tiny z-score but a large move over the window.
    cfg = DetectorConfig(pct_threshold=0.02, pct_window_seconds=300, cooldown_seconds=60)
    state = DetectorState()
    ticks = [(i * SEC, 100.0 * (1.0005**i) * (1 + (0.0001 if i % 2 else -0.0001))) for i in range(200)]
    scored = score_ticks(state, ticks, cfg)
    pct_alerts = [s for s in scored if s.anomaly_type and "pct_move" in s.anomaly_type]
    assert pct_alerts, "expected the drift to breach 2%"
    assert all(s.direction == "up" for s in pct_alerts)
    gaps = [b.event_time_ms - a.event_time_ms for a, b in zip(pct_alerts, pct_alerts[1:])]
    assert all(g >= 60 * SEC for g in gaps)


def test_one_jump_raises_one_alert():
    # After a 5% step down the price stays flat: the reference re-anchors at the
    # alert, so the move is not reported again every cooldown period.
    cfg = DetectorConfig()
    ticks = calm_series(120, vol=0)
    jump_t, base = ticks[-1][0] + SEC, ticks[-1][1]
    ticks += [(jump_t + i * SEC, base * 0.95) for i in range(240)]
    scored = score_ticks(DetectorState(), ticks, cfg)
    alerts = [s for s in scored if s.is_anomaly]
    assert [a.event_time_ms for a in alerts] == [jump_t]
    assert alerts[0].direction == "down"


def test_out_of_order_duplicate_and_bad_prices_are_dropped():
    cfg = DetectorConfig()
    state = DetectorState()
    assert score_tick(state, 10 * SEC, 100.0, cfg) is not None
    assert score_tick(state, 10 * SEC, 101.0, cfg) is None  # duplicate time
    assert score_tick(state, 5 * SEC, 101.0, cfg) is None  # late
    assert score_tick(state, 11 * SEC, 0.0, cfg) is None
    assert score_tick(state, 12 * SEC, float("nan"), cfg) is None
    assert state.ts == [10 * SEC]


def test_score_ticks_sorts_by_event_time():
    cfg = DetectorConfig()
    scored = score_ticks(DetectorState(), [(3, 1.0), (1, 1.0), (2, 1.0)], cfg)
    assert [s.event_time_ms for s in scored] == [1, 2, 3]


def test_state_is_bounded():
    cfg = DetectorConfig(window_size=30, min_periods=10, pct_window_seconds=60)
    state = DetectorState()
    score_ticks(state, calm_series(5000), cfg)
    # 60s of 1s ticks, plus the newest point
    assert len(state.ts) <= max(cfg.window_size + 1, 61)
    assert len(state.ts) == len(state.prices)


def test_state_round_trip_matches_single_pass():
    """Splitting a stream across micro-batches must not change the results."""
    cfg = DetectorConfig()
    ticks = calm_series(300)
    ticks[200] = (ticks[200][0], ticks[200][1] * 1.05)
    one_pass = score_ticks(DetectorState(), ticks, cfg)

    state, batched = DetectorState(), []
    for i in range(0, len(ticks), 37):
        # Simulate Spark serialising state between batches.
        state = DetectorState(list(state.ts), list(state.prices), state.last_alert_ts)
        batched += score_ticks(state, ticks[i : i + 37], cfg)
    assert batched == one_pass
    assert any(s.is_anomaly for s in one_pass)


def test_config_validation(monkeypatch):
    with pytest.raises(ValueError):
        DetectorConfig(window_size=10, min_periods=20)
    monkeypatch.setenv("DETECTOR_Z_THRESHOLD", "3.5")
    assert DetectorConfig.from_env().z_threshold == 3.5
