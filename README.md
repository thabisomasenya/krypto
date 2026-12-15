# Real-time Crypto Price Anomaly Detection

A streaming data pipeline that ingests live cryptocurrency prices from public exchange APIs, detects abnormal price moves with Spark Structured Streaming, stores the results in PostgreSQL and shows them on a Grafana dashboard. One `docker compose up` starts all of it.

**Stack:** Python · Apache Kafka 4 (KRaft) · Apache Spark 4 Structured Streaming · PostgreSQL 17 · Grafana 13 · Docker Compose

![Grafana dashboard](docs/img/dashboard.png)

## Architecture

```mermaid
flowchart LR
    B["Binance WebSocket<br/>miniTicker, ~1s push"] --> P
    C["CoinGecko REST<br/>/simple/price, 30s poll"] --> P
    S["Synthetic GBM<br/>offline demo"] -.-> P
    P["Python producer<br/>asyncio + confluent-kafka"] -->|"topic: crypto-prices<br/>key = source:symbol"| K[("Kafka")]
    K --> SP["Spark Structured Streaming"]
    SP -->|"applyInPandasWithState<br/>rolling z-score + % move"| T[("price_ticks<br/>anomalies")]
    SP -->|"1-min event-time windows<br/>+ watermark"| O[("price_ohlc_1m")]
    T --> G["Grafana"]
    O --> G
```

1. **Producer** (`producer/`) runs each source as an asyncio task, normalises every observation to one message contract (`source, symbol, quote, price, event_time, produced_at`) and publishes it to Kafka. Messages are keyed by `source:symbol`, so each series stays ordered within one partition. The producer is idempotent (`enable.idempotence`), and each source reconnects with capped exponential backoff.
2. **Spark job** (`spark/app/stream_job.py`) reads the topic and runs two streaming queries:
   - **`anomaly-detector`** groups ticks by `(source, symbol)` and runs a stateful detector with `applyInPandasWithState`. Each series' rolling history lives in Spark's fault-tolerant state store between micro-batches. Every scored tick goes to `price_ticks`, and flagged ticks also go to `anomalies`.
   - **`ohlc-1m`** builds one-minute candles with event-time tumbling windows and a 2-minute watermark. It runs in update mode, so candles are live while the minute is still open.
3. **PostgreSQL** stores the results. Every write is an upsert keyed on natural keys, so a replayed micro-batch after a crash never creates duplicates (effectively-once delivery end to end).
4. **Grafana** is provisioned automatically with the datasource and dashboard. It connects with a read-only database role.

## Quick start

You need Docker with Compose v2 and about 4 GB of free RAM.

```bash
cp .env.example .env    # optional: edit sources, assets, thresholds
make up                 # or: docker compose up -d --build
```

| What | Where |
|---|---|
| Grafana dashboard | http://localhost:3000 (admin / admin) |
| Spark UI, Structured Streaming tab | http://localhost:4040 |
| PostgreSQL | `localhost:5432`, db/user/password `crypto` |
| Kafka from your host | `localhost:9094` |

The first Spark micro-batch takes about a minute after start-up. Anomalies need some history first: the z-score rule waits for 20 returns per series, and the percent-move rule compares against a 5-minute window.

**No internet, or want to see anomalies right away?** Run the synthetic source. It produces random-walk prices with injected jumps:

```bash
make demo               # SOURCES=synthetic with a higher spike rate
```

You can also mix sources, for example `SOURCES=binance,coingecko,synthetic`.

Other useful commands: `make logs`, `make psql`, `make topic` (tail raw Kafka messages), `make down`, `make clean` (also deletes data, offsets and checkpoints).

## How anomalies are detected

The detection rules are in [`spark/app/detector.py`](spark/app/detector.py). It is plain Python with no Spark dependency, so it is unit tested on its own. Two independent rules run on every tick, per `(source, symbol)` series:

| Rule | Signal | Flags when | Catches |
|---|---|---|---|
| `zscore_spike` | Log return vs. the previous tick, standardised against the rolling mean and sample standard deviation of the previous 60 returns | `abs(z) >= 4` | Sudden jumps that are unusual *for that coin's current volatility* |
| `pct_move` | Price vs. the oldest price in the last 5 minutes (or since the last alert, if more recent) | `abs(move) >= 2%` | Fast trends made of many small steps, which a z-score misses |

Details that matter in practice:

- **No self-masking.** The current return is excluded from its own baseline, so a single spike cannot inflate the standard deviation it is measured against.
- **One jump, one alert.** After any alert the percent-move reference re-anchors at the alert price, so a price that drops 5% and stays there is reported once, not on every tick until the drop leaves the 5-minute window. `pct_move` also waits 60 seconds after an alert (cooldown).
- **Event-time ordering.** Ticks are sorted by exchange time within each micro-batch. Late or duplicate ticks (`event_time` at or before the last one seen) are dropped.
- **Bounded state.** History is trimmed to what the two rules need (61 prices or the 5-minute window, whichever is larger, capped at 2000). Series that stop reporting for an hour are evicted with a processing-time timeout.
- **Severity** is the multiple of the breached threshold (for example z = 8 gives severity 2.0), so both rules rank on one scale.
- **Batch invariance.** A test checks that splitting a stream across micro-batches gives exactly the same results as one pass.

All thresholds can be set through `DETECTOR_*` environment variables (see `.env.example`).

## Data model

Defined in [`db/init/01_schema.sql`](db/init/01_schema.sql):

| Table | Grain | Key |
|---|---|---|
| `price_ticks` | Every scored tick, with `log_return`, `zscore`, `pct_change`, `is_anomaly`, Kafka `ingest_time` and `processed_at` | `(source, symbol, event_time)` |
| `anomalies` | Flagged ticks, with `anomaly_type`, `direction` and `severity` | `(source, symbol, event_time)` |
| `price_ohlc_1m` | One-minute candles per series | `(source, symbol, bucket)` |

Example query, the strongest anomalies in the last day:

```sql
SELECT symbol, source, event_time, anomaly_type, direction,
       round(zscore::numeric, 1) AS z, round((pct_change * 100)::numeric, 2) AS move_pct
FROM anomalies
WHERE event_time > now() - interval '1 day'
ORDER BY severity DESC
LIMIT 20;
```

## Dashboard

The dashboard is provisioned from [`grafana/dashboards/crypto-anomalies.json`](grafana/dashboards/crypto-anomalies.json) and filters by source and symbol:

- **Health stats:** anomalies in range, ticks per minute, p95 pipeline lag (Kafka ingest to PostgreSQL write) and live series.
- **Price per symbol:** one panel repeated for each selected symbol, with anomalies overlaid as red points.
- **Peak abs(z-score)** per interval, with the detection threshold drawn as a dashed line.
- **Anomalies per symbol** in 5-minute buckets.
- **Latest anomalies** table, colour-coded by severity.
- **1-minute candlesticks** with tick volume.

## Configuration

| Variable | Default | Notes |
|---|---|---|
| `SOURCES` | `binance,coingecko` | Any of `binance`, `coingecko`, `synthetic` |
| `ASSETS` | `BTC,ETH,SOL,BNB,XRP,ADA,DOGE` | CoinGecko ids are mapped in `producer/producer/config.py` |
| `BINANCE_WS_URL` | `wss://stream.binance.com:9443/stream` | Use `wss://stream.binance.us:9443/stream` with `BINANCE_QUOTE=USD` where binance.com is restricted |
| `BINANCE_STREAM` | `miniTicker` | `aggTrade` streams every trade (much higher volume) |
| `COINGECKO_API_KEY` | empty | Optional free demo key; raises the rate limit |
| `COINGECKO_POLL_SECONDS` | `30` | The public API allows roughly 5 to 30 calls a minute |
| `DETECTOR_WINDOW_SIZE` | `60` | Returns in the rolling z-score window |
| `DETECTOR_Z_THRESHOLD` | `4.0` | |
| `DETECTOR_PCT_WINDOW_SECONDS` | `300` | Look-back for the percent-move rule |
| `DETECTOR_PCT_THRESHOLD` | `0.02` | 2% |
| `DETECTOR_COOLDOWN_SECONDS` | `60` | Quiet period for `pct_move` after any alert |

## Project layout

```
producer/                 Kafka producer (Python 3.13)
  producer/sources/       binance.py (WebSocket), coingecko.py (REST), synthetic.py
  producer/kafka_sink.py  confluent-kafka wrapper, topic creation, delivery callbacks
  producer/main.py        asyncio entry point with reconnect/backoff
spark/                    Spark 4.2 image with the Kafka connector baked in
  app/stream_job.py       Structured Streaming queries
  app/detector.py         anomaly rules (pure Python, unit tested)
  app/sinks.py            idempotent PostgreSQL upserts
db/init/                  schema, indexes, read-only Grafana role
grafana/                  provisioned datasource and dashboard
tests/                    pytest suite for the detector and source parsers
```

## Development

```bash
python -m venv .venv && source .venv/bin/activate
make install
make test     # 18 unit tests, no Docker needed
make lint
```

GitHub Actions runs lint and tests on every push, and checks that the Docker images build.

## Design decisions

- **Kafka between ingestion and processing** decouples the API sources from Spark. Spark can restart, or be replaced, without losing ticks, and Kafka keeps 7 days of raw data for replay.
- **`applyInPandasWithState` rather than window functions.** A rolling z-score over the last N ticks per series is inherently stateful and order-dependent, which SQL window functions over a stream cannot express. Arbitrary stateful processing keeps that state in Spark's checkpointed state store, so it survives restarts.
- **Idempotent upserts rather than the JDBC sink.** Spark's built-in JDBC writer can only append, which duplicates rows when a micro-batch is retried. Upserts on natural keys make retries harmless.
- **Timestamps travel as epoch milliseconds** and are converted in SQL, which avoids timezone drift between the JVM, the Python workers and PostgreSQL.
- **Two kinds of source.** Binance pushes exchange-level ticks over WebSocket. CoinGecko gives a slower, cross-exchange aggregate. Comparing them is a natural next step (see below).

## Troubleshooting

- **Binance connection fails with HTTP 451.** binance.com blocks some regions. Switch to Binance.US (see the configuration table) or run CoinGecko or synthetic only.
- **CoinGecko 429s in the producer logs.** The producer waits out rate limits on its own. Add a free demo key or raise `COINGECKO_POLL_SECONDS`.
- **Spark fails with `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE`** after you change the state schema. Old checkpoints hold the old schema: run `docker compose down && docker volume rm crypto-anomaly_spark-checkpoints`.
- **Grafana panels are empty.** Give it a minute after start-up and check `make logs`. Spark logs each query as it starts.

## Ideas for extension

- Cross-source divergence alerts (Binance vs. CoinGecko for the same coin).
- Volume-aware detection using `aggTrade` quantities.
- Push alerts through Grafana alerting to Slack or email.
- Run Spark on a standalone cluster or Kubernetes instead of `local[*]`.
- Add a Schema Registry with Avro or Protobuf for the message contract.
