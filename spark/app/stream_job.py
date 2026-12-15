"""Spark Structured Streaming job: Kafka -> anomaly detection -> PostgreSQL.

Two streaming queries share one Kafka source:

1. ``anomaly-detector``: groups ticks by ``(source, symbol)`` and runs the
   stateful detector in :mod:`detector` with ``applyInPandasWithState``. Every
   scored tick goes to ``price_ticks``; flagged ticks also go to ``anomalies``.
2. ``ohlc-1m``: event-time tumbling windows with a watermark, producing
   one-minute candles in ``price_ohlc_1m`` (update mode + upsert, so candles
   are live while the minute is still open).
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterator

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

from detector import DetectorConfig, DetectorState, score_tick
from sinks import pg_dsn, write_ohlc_partition, write_scored_partition

log = logging.getLogger("stream_job")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto-prices")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/opt/spark-checkpoints")
TRIGGER_SECONDS = int(os.getenv("TRIGGER_SECONDS", "5"))
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")
STATE_TTL_MS = int(os.getenv("STATE_TTL_MINUTES", "60")) * 60 * 1000

# Message contract with the producer (see producer/producer/models.py).
TICK_SCHEMA = T.StructType(
    [
        T.StructField("source", T.StringType()),
        T.StructField("symbol", T.StringType()),
        T.StructField("quote", T.StringType()),
        T.StructField("price", T.DoubleType()),
        T.StructField("event_time", T.LongType()),  # epoch millis at the exchange
        T.StructField("produced_at", T.LongType()),  # epoch millis at the producer
    ]
)

# History is stored as a compact JSON string rather than array columns: array
# fields in the applyInPandasWithState state schema fail to deserialise in the
# Python worker on Spark 4.2.1 (KeyError: 'elementType').
STATE_SCHEMA = "history string, last_alert_ts bigint"

SCORED_SCHEMA = (
    "source string, symbol string, quote string, event_time_ms bigint, price double, "
    "log_return double, zscore double, pct_change double, is_anomaly boolean, "
    "anomaly_type string, direction string, severity double, ingest_time_ms bigint"
)
SCORED_COLUMNS = [c.strip().split(" ")[0] for c in SCORED_SCHEMA.split(",")]


def read_ticks(spark: SparkSession) -> DataFrame:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "false")
        .load()
    )
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), TICK_SCHEMA).alias("t"),
            F.unix_millis(F.col("timestamp")).alias("ingest_time_ms"),
        )
        .select("t.*", "ingest_time_ms")
        # Malformed messages parse to nulls: drop them rather than fail the job.
        .where(
            F.col("source").isNotNull()
            & F.col("symbol").isNotNull()
            & F.col("event_time").isNotNull()
            & (F.col("price") > 0)
        )
    )


def make_detector_fn(cfg: DetectorConfig):
    def detect(key: tuple, pdfs: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
        if state.hasTimedOut:
            # No ticks for STATE_TTL: forget the series (e.g. a delisted coin).
            state.remove()
            return

        if state.exists:
            history, last_alert = state.get
            ts, prices = json.loads(history)
            st = DetectorState(ts, prices, int(last_alert))
        else:
            st = DetectorState()

        source, symbol = key
        rows = []
        for pdf in pdfs:
            pdf = pdf.sort_values("event_time")
            for tick in pdf.itertuples(index=False):
                scored = score_tick(st, int(tick.event_time), float(tick.price), cfg)
                if scored is None:
                    continue
                rows.append(
                    (
                        source,
                        symbol,
                        tick.quote,
                        scored.event_time_ms,
                        scored.price,
                        scored.log_return,
                        scored.zscore,
                        scored.pct_change,
                        scored.is_anomaly,
                        scored.anomaly_type,
                        scored.direction,
                        scored.severity,
                        int(tick.ingest_time_ms),
                    )
                )

        state.update((json.dumps([st.ts, st.prices], separators=(",", ":")), st.last_alert_ts))
        state.setTimeoutDuration(STATE_TTL_MS)
        if rows:
            yield pd.DataFrame(rows, columns=SCORED_COLUMNS)

    return detect


def start_anomaly_query(ticks: DataFrame, cfg: DetectorConfig):
    scored = ticks.groupBy("source", "symbol").applyInPandasWithState(
        make_detector_fn(cfg),
        outputStructType=SCORED_SCHEMA,
        stateStructType=STATE_SCHEMA,
        outputMode="append",
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
    )
    dsn = pg_dsn()

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.foreachPartition(lambda rows: write_scored_partition(rows, dsn))

    return (
        scored.writeStream.queryName("anomaly-detector")
        .outputMode("append")
        .foreachBatch(write_batch)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/anomaly-detector")
        .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
        .start()
    )


def start_ohlc_query(ticks: DataFrame):
    candles = (
        ticks.withColumn("event_ts", F.timestamp_millis("event_time"))
        .withWatermark("event_ts", "2 minutes")
        .groupBy(F.window("event_ts", "1 minute"), "source", "symbol")
        .agg(
            F.min_by("price", "event_ts").alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", "event_ts").alias("close"),
            F.count("*").alias("ticks"),
        )
        .select(
            "source",
            "symbol",
            F.unix_millis(F.col("window.start")).alias("bucket_ms"),
            "open",
            "high",
            "low",
            "close",
            "ticks",
        )
    )
    dsn = pg_dsn()

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.foreachPartition(lambda rows: write_ohlc_partition(rows, dsn))

    return (
        candles.writeStream.queryName("ohlc-1m")
        .outputMode("update")
        .foreachBatch(write_batch)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/ohlc-1m")
        .trigger(processingTime=f"{max(TRIGGER_SECONDS, 10)} seconds")
        .start()
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = DetectorConfig.from_env()
    spark = (
        SparkSession.builder.appName("crypto-anomaly-detection")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    log.info("Reading %s from %s; detector config: %s", KAFKA_TOPIC, KAFKA_BOOTSTRAP, cfg)

    ticks = read_ticks(spark)
    queries = [start_anomaly_query(ticks, cfg), start_ohlc_query(ticks)]
    for q in queries:
        log.info("Started query %s (id=%s)", q.name, q.id)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
