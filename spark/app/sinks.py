"""Idempotent PostgreSQL sinks for Spark ``foreachBatch``.

Structured Streaming replays a micro-batch after a failure, so every write
here is an upsert keyed on natural keys. Combined with Kafka offsets tracked
in the checkpoint, that gives effectively-once results in PostgreSQL.

Timestamps travel as epoch milliseconds and are converted in SQL with
``to_timestamp``, which avoids any timezone ambiguity between the JVM, the
Python workers and the database.
"""

from __future__ import annotations

import os
from collections.abc import Iterable

import psycopg2
from psycopg2.extras import execute_values


def pg_dsn() -> str:
    return (
        f"host={os.getenv('POSTGRES_HOST', 'postgres')} "
        f"port={os.getenv('POSTGRES_PORT', '5432')} "
        f"dbname={os.getenv('POSTGRES_DB', 'crypto')} "
        f"user={os.getenv('POSTGRES_USER', 'crypto')} "
        f"password={os.getenv('POSTGRES_PASSWORD', 'crypto')}"
    )


TICKS_SQL = """
INSERT INTO price_ticks
    (source, symbol, quote, event_time, price, log_return, zscore, pct_change,
     is_anomaly, anomaly_type, ingest_time)
VALUES %s
ON CONFLICT (source, symbol, event_time) DO NOTHING
"""
TICKS_TEMPLATE = "(%s, %s, %s, to_timestamp(%s / 1000.0), %s, %s, %s, %s, %s, %s, to_timestamp(%s / 1000.0))"

ANOMALIES_SQL = """
INSERT INTO anomalies
    (source, symbol, quote, event_time, price, zscore, pct_change,
     anomaly_type, direction, severity)
VALUES %s
ON CONFLICT (source, symbol, event_time) DO NOTHING
"""
ANOMALIES_TEMPLATE = "(%s, %s, %s, to_timestamp(%s / 1000.0), %s, %s, %s, %s, %s, %s)"

OHLC_SQL = """
INSERT INTO price_ohlc_1m
    (source, symbol, bucket, open, high, low, close, ticks)
VALUES %s
ON CONFLICT (source, symbol, bucket) DO UPDATE SET
    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
    close = EXCLUDED.close, ticks = EXCLUDED.ticks, updated_at = now()
"""
OHLC_TEMPLATE = "(%s, %s, to_timestamp(%s / 1000.0), %s, %s, %s, %s, %s)"


def _nan_to_none(v):
    # Pandas UDF output can carry NaN for "no value"; store it as SQL NULL.
    return None if isinstance(v, float) and v != v else v


def write_scored_partition(rows: Iterable, dsn: str) -> None:
    """Write scored ticks, and the anomalous subset, in one transaction."""
    ticks, anomalies = [], []
    for r in rows:
        ticks.append(
            tuple(
                _nan_to_none(v)
                for v in (
                    r.source,
                    r.symbol,
                    r.quote,
                    r.event_time_ms,
                    r.price,
                    r.log_return,
                    r.zscore,
                    r.pct_change,
                    r.is_anomaly,
                    r.anomaly_type,
                    r.ingest_time_ms,
                )
            )
        )
        if r.is_anomaly:
            anomalies.append(
                tuple(
                    _nan_to_none(v)
                    for v in (
                        r.source,
                        r.symbol,
                        r.quote,
                        r.event_time_ms,
                        r.price,
                        r.zscore,
                        r.pct_change,
                        r.anomaly_type,
                        r.direction,
                        r.severity,
                    )
                )
            )
    if not ticks:
        return
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        execute_values(cur, TICKS_SQL, ticks, template=TICKS_TEMPLATE, page_size=1000)
        if anomalies:
            execute_values(cur, ANOMALIES_SQL, anomalies, template=ANOMALIES_TEMPLATE)
    conn.close()


def write_ohlc_partition(rows: Iterable, dsn: str) -> None:
    values = [(r.source, r.symbol, r.bucket_ms, r.open, r.high, r.low, r.close, r.ticks) for r in rows]
    if not values:
        return
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        execute_values(cur, OHLC_SQL, values, template=OHLC_TEMPLATE)
    conn.close()
