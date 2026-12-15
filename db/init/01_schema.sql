-- Schema for the crypto anomaly pipeline. Runs once, on an empty data volume.
-- Natural-key unique constraints make every Spark write an idempotent upsert,
-- so replayed micro-batches never create duplicates.

CREATE TABLE IF NOT EXISTS price_ticks (
    id            BIGSERIAL PRIMARY KEY,
    source        TEXT             NOT NULL,          -- binance | coingecko | synthetic
    symbol        TEXT             NOT NULL,          -- base asset, e.g. BTC
    quote         TEXT             NOT NULL,          -- USDT, USD, ...
    event_time    TIMESTAMPTZ      NOT NULL,          -- when the exchange saw the price
    price         DOUBLE PRECISION NOT NULL,
    log_return    DOUBLE PRECISION,                   -- ln(price / previous price)
    zscore        DOUBLE PRECISION,                   -- of log_return vs rolling window
    pct_change    DOUBLE PRECISION,                   -- vs oldest price in look-back window
    is_anomaly    BOOLEAN          NOT NULL DEFAULT FALSE,
    anomaly_type  TEXT,
    ingest_time   TIMESTAMPTZ,                        -- Kafka record timestamp
    processed_at  TIMESTAMPTZ      NOT NULL DEFAULT now(),
    CONSTRAINT price_ticks_series_time UNIQUE (source, symbol, event_time)
);
CREATE INDEX IF NOT EXISTS price_ticks_symbol_time ON price_ticks (symbol, event_time DESC);
CREATE INDEX IF NOT EXISTS price_ticks_processed_at ON price_ticks (processed_at DESC);

CREATE TABLE IF NOT EXISTS anomalies (
    id            BIGSERIAL PRIMARY KEY,
    source        TEXT             NOT NULL,
    symbol        TEXT             NOT NULL,
    quote         TEXT             NOT NULL,
    event_time    TIMESTAMPTZ      NOT NULL,
    price         DOUBLE PRECISION NOT NULL,
    zscore        DOUBLE PRECISION,
    pct_change    DOUBLE PRECISION,
    anomaly_type  TEXT             NOT NULL,          -- zscore_spike | pct_move | both, joined by '+'
    direction     TEXT             NOT NULL CHECK (direction IN ('up', 'down')),
    severity      DOUBLE PRECISION,                   -- multiple of the breached threshold
    detected_at   TIMESTAMPTZ      NOT NULL DEFAULT now(),
    CONSTRAINT anomalies_series_time UNIQUE (source, symbol, event_time)
);
CREATE INDEX IF NOT EXISTS anomalies_time ON anomalies (event_time DESC);
CREATE INDEX IF NOT EXISTS anomalies_symbol_time ON anomalies (symbol, event_time DESC);

CREATE TABLE IF NOT EXISTS price_ohlc_1m (
    source      TEXT             NOT NULL,
    symbol      TEXT             NOT NULL,
    bucket      TIMESTAMPTZ      NOT NULL,            -- start of the 1-minute window
    open        DOUBLE PRECISION NOT NULL,
    high        DOUBLE PRECISION NOT NULL,
    low         DOUBLE PRECISION NOT NULL,
    close       DOUBLE PRECISION NOT NULL,
    ticks       BIGINT           NOT NULL,
    updated_at  TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (source, symbol, bucket)
);

-- Read-only role for Grafana.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_reader') THEN
        CREATE ROLE grafana_reader LOGIN PASSWORD 'grafana_reader';
    END IF;
END $$;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_reader;
