-- =============================================================================
-- Crypto Arbitrage System — Database Schema
-- Uses TimescaleDB for time-series orderbook data
-- =============================================================================

-- Enable TimescaleDB
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ---------------------------------------------------------------------------
-- Exchange metadata table
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS exchanges (
    id              SERIAL PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    slug            TEXT NOT NULL UNIQUE,          -- ccxt id or internal slug
    type            TEXT NOT NULL DEFAULT 'CEX',   -- CEX | DEX
    launch_year     INT,
    daily_volume_usd    NUMERIC(18,2),
    monthly_volume_usd  NUMERIC(18,2),
    proof_of_reserves   BOOLEAN DEFAULT FALSE,
    por_url             TEXT,
    api_type        TEXT DEFAULT 'REST',           -- REST | WS | BOTH
    ccxt_supported  BOOLEAN DEFAULT FALSE,
    maker_fee_bps   NUMERIC(6,2),
    taker_fee_bps   NUMERIC(6,2),
    withdrawal_fees JSONB DEFAULT '{}',
    fiat_pairs      TEXT[] DEFAULT '{}',
    kyc_level       TEXT DEFAULT 'unknown',        -- none | email | id | full
    eu_accessible   BOOLEAN DEFAULT TRUE,
    reputation_score    SMALLINT CHECK (reputation_score BETWEEN 1 AND 5),
    insurance_fund      BOOLEAN DEFAULT FALSE,
    regulatory_licenses TEXT[] DEFAULT '{}',
    matching_engine_location TEXT,
    api_rate_limits     JSONB DEFAULT '{}',
    supported_pairs_count INT DEFAULT 0,
    ws_orderbook_endpoint TEXT,
    rest_orderbook_endpoint TEXT,
    status          TEXT DEFAULT 'candidate',      -- candidate | scouted | approved | active | disabled
    notes           TEXT,
    supported_markets   TEXT[] DEFAULT '{SPOT}',   -- SPOT | PERP | MARGIN
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    updated_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Orderbook snapshots — hypertable, partitioned by time
-- Stores only the effective top-of-book at $50+ depth
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS orderbook_snapshots (
    ts_local        TIMESTAMPTZ     NOT NULL,      -- server UTC timestamp
    ts_exchange     TIMESTAMPTZ,                   -- exchange-reported timestamp
    exchange_id     INT             NOT NULL REFERENCES exchanges(id),
    pair            TEXT            NOT NULL,       -- e.g. BTC/USDT

    -- Effective best bid/ask at MIN_DEPTH_USD threshold
    bid_price       NUMERIC(20,8)   NOT NULL,
    bid_qty         NUMERIC(20,8)   NOT NULL,
    bid_depth_usd   NUMERIC(18,2)   NOT NULL,      -- total USD depth accumulated
    bid_levels      SMALLINT        NOT NULL,       -- how many levels deep we went

    ask_price       NUMERIC(20,8)   NOT NULL,
    ask_qty         NUMERIC(20,8)   NOT NULL,
    ask_depth_usd   NUMERIC(18,2)   NOT NULL,
    ask_levels      SMALLINT        NOT NULL,

    latency_ms      INT,                           -- ts_local - ts_exchange
    internal_latency_us  INT,                      -- processing time in microseconds

    -- Alert flag: TRUE if internal latency exceeded threshold
    latency_alert   BOOLEAN         DEFAULT FALSE,

    -- Quote asset and market type
    quote_asset     TEXT,                          -- USDT | USDC | etc
    market_type     TEXT            DEFAULT 'SPOT' -- SPOT | PERP
);

-- Convert to TimescaleDB hypertable (partition by day)
SELECT create_hypertable(
    'orderbook_snapshots', 
    'ts_local',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

-- Indices for analysis queries
CREATE INDEX IF NOT EXISTS idx_ob_exchange_pair_ts 
    ON orderbook_snapshots (exchange_id, pair, ts_local DESC);

CREATE INDEX IF NOT EXISTS idx_ob_pair_ts 
    ON orderbook_snapshots (pair, ts_local DESC);

-- ---------------------------------------------------------------------------
-- Daily arbitrage report
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS arb_reports (
    id              SERIAL PRIMARY KEY,
    report_date     DATE NOT NULL,
    exchange_a_id   INT NOT NULL REFERENCES exchanges(id),
    exchange_b_id   INT NOT NULL REFERENCES exchanges(id),
    pair            TEXT NOT NULL,

    -- A→B direction: buy on B, sell on A
    spread_ab_mean_bps   NUMERIC(10,4),
    spread_ab_max_bps    NUMERIC(10,4),
    spread_ab_count      INT,                      -- how many times spread was positive

    -- B→A direction: buy on A, sell on B
    spread_ba_mean_bps   NUMERIC(10,4),
    spread_ba_max_bps    NUMERIC(10,4),
    spread_ba_count      INT,

    -- Net after fees
    net_spread_ab_bps    NUMERIC(10,4),
    net_spread_ba_bps    NUMERIC(10,4),

    -- Depth info
    avg_depth_a_usd      NUMERIC(18,2),
    avg_depth_b_usd      NUMERIC(18,2),

    -- Is this a viable bi-directional pair?
    bidirectional        BOOLEAN DEFAULT FALSE,

    -- Quote asset mismatch flag
    quote_mismatch       BOOLEAN DEFAULT FALSE,

    -- Market type for analysis
    market_type          TEXT,                      -- SPOT | PERP

    created_at           TIMESTAMPTZ DEFAULT NOW(),

    UNIQUE(report_date, exchange_a_id, exchange_b_id, pair)
);

-- ---------------------------------------------------------------------------
-- Parser health tracking
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS parser_health (
    id              SERIAL PRIMARY KEY,
    exchange_id     INT NOT NULL REFERENCES exchanges(id),
    pair            TEXT NOT NULL,
    ts              TIMESTAMPTZ DEFAULT NOW(),
    status          TEXT NOT NULL,                  -- ok | slow | error | dead
    avg_latency_us  INT,
    msg_per_sec     NUMERIC(10,2),
    error_message   TEXT,
    uptime_pct      NUMERIC(5,2)
);

-- ---------------------------------------------------------------------------
-- Data retention policy: drop raw snapshots older than 30 days
-- Keep arb_reports forever
-- ---------------------------------------------------------------------------
SELECT add_retention_policy(
    'orderbook_snapshots', 
    INTERVAL '30 days',
    if_not_exists => TRUE
);

-- ---------------------------------------------------------------------------
-- Continuous aggregate: hourly summary per exchange/pair
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS orderbook_hourly
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 hour', ts_local) AS bucket,
    exchange_id,
    pair,
    AVG(bid_price)::NUMERIC(20,8)   AS avg_bid,
    AVG(ask_price)::NUMERIC(20,8)   AS avg_ask,
    AVG(bid_depth_usd)::NUMERIC(18,2) AS avg_bid_depth,
    AVG(ask_depth_usd)::NUMERIC(18,2) AS avg_ask_depth,
    AVG(latency_ms)::INT            AS avg_latency,
    AVG(internal_latency_us)::INT   AS avg_internal_latency,
    COUNT(*)                        AS snapshot_count,
    COUNT(*) FILTER (WHERE latency_alert) AS alert_count
FROM orderbook_snapshots
GROUP BY bucket, exchange_id, pair
WITH NO DATA;

SELECT add_continuous_aggregate_policy('orderbook_hourly',
    start_offset    => INTERVAL '3 hours',
    end_offset      => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour',
    if_not_exists   => TRUE
);
