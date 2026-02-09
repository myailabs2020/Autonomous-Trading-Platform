-- 1. Create Table
CREATE TABLE IF NOT EXISTS market_ticks (
    time TIMESTAMPTZ NOT NULL,
    ticker TEXT NOT NULL,
    price INT NOT NULL,
    volume INT NOT NULL,
    side TEXT NOT NULL
);

-- 2. Convert to Hypertable (Partition by time)
-- Migrate data older than 1 week to colder storage/partitions if needed
SELECT create_hypertable('market_ticks', 'time', if_not_exists => TRUE);

-- 3. OPTIMIZATION: Enable Compression
-- Compress data after it is 1 hour old.
-- Segment by ticker (so querying one ticker is fast)
ALTER TABLE market_ticks SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'ticker'
);

SELECT add_compression_policy('market_ticks', INTERVAL '1 hour');

-- 4. Indexing
CREATE INDEX IF NOT EXISTS idx_ticker_time ON market_ticks (ticker, time DESC);