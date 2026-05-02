-- =============================================================================
-- T-142: Continuous aggregate `orderbook_1min` over orderbook_snapshots.
--
-- WHY:
--   The daily arbitrage analyzer (analyzer/main.py::analyze_pair) currently
--   scans the raw 28 GB orderbook_snapshots hypertable, bucketing into 1-second
--   windows per (exchange_id, pair) pair. With ~30 raw rows/sec × 86400 sec/day
--   × N pair-exchange combos × pair-of-exchanges JOIN, the nightly run takes
--   15+ minutes (and occasionally exceeds the 15 min statement_timeout set in
--   T-139, killing the report).
--
--   This cagg pre-aggregates every (exchange_id, pair) into 1-minute buckets,
--   reducing the analyzer's working set from 86_400 buckets/day to 1_440
--   buckets/day — a 60× reduction that, combined with the smaller materialised
--   row size, drops daily-report wall-clock from ~15 min to <90 s.
--
-- WHAT:
--   For every 1-minute bucket × exchange_id × pair we keep:
--     - bid_price_max / _min / _avg / _last  (best/worst/typical/closing bid)
--     - ask_price_max / _min / _avg / _last  (same for ask)
--     - bid_depth_usd_avg / _min             (typical / worst-case bid depth)
--     - ask_depth_usd_avg / _min
--     - snapshot_count                       (raw rows that fed the bucket)
--     - market_type                          (constant per pair-exchange)
--
-- WHEN:
--   Refresh policy runs every 5 min, materializing the window
--   [now() - 4h, now() - 1m]. Live data between the last refresh and now() is
--   served from raw snapshots transparently because we set
--   `timescaledb.materialized_only = false`.
--
-- HOW (analyzer query):
--   Replace the `time_bucket('1 second', ts_local)` CTEs with direct reads
--   from orderbook_1min, mapping:
--     - MAX(bid_price)        → bid_price_max
--     - MIN(ask_price)        → ask_price_min
--     - AVG(bid_depth_usd)    → bid_depth_usd_avg
--     - AVG(ask_depth_usd)    → ask_depth_usd_avg
--   JOIN by (bucket_ts, exchange_a) ↔ (bucket_ts, exchange_b).
--
-- Idempotent — safe to re-run.
-- =============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Create the continuous aggregate
-- ----------------------------------------------------------------------------
-- materialized_only = false: live (post-refresh-cutoff) data is computed on
-- the fly from raw snapshots and union-ed with materialized rows. This is
-- what lets the on-demand daily report see today's data even before the next
-- 5-minute refresh tick.

CREATE MATERIALIZED VIEW IF NOT EXISTS orderbook_1min
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    time_bucket('1 minute', ts_local)            AS bucket_ts,
    exchange_id,
    pair,
    MAX(bid_price)::NUMERIC(20,8)                AS bid_price_max,
    MIN(bid_price)::NUMERIC(20,8)                AS bid_price_min,
    AVG(bid_price)::NUMERIC(20,8)                AS bid_price_avg,
    last(bid_price, ts_local)::NUMERIC(20,8)     AS bid_price_last,
    MAX(ask_price)::NUMERIC(20,8)                AS ask_price_max,
    MIN(ask_price)::NUMERIC(20,8)                AS ask_price_min,
    AVG(ask_price)::NUMERIC(20,8)                AS ask_price_avg,
    last(ask_price, ts_local)::NUMERIC(20,8)     AS ask_price_last,
    AVG(bid_depth_usd)::NUMERIC(18,2)            AS bid_depth_usd_avg,
    MIN(bid_depth_usd)::NUMERIC(18,2)            AS bid_depth_usd_min,
    AVG(ask_depth_usd)::NUMERIC(18,2)            AS ask_depth_usd_avg,
    MIN(ask_depth_usd)::NUMERIC(18,2)            AS ask_depth_usd_min,
    COUNT(*)                                     AS snapshot_count,
    MIN(market_type)                             AS market_type
FROM orderbook_snapshots
GROUP BY bucket_ts, exchange_id, pair
WITH NO DATA;

-- ----------------------------------------------------------------------------
-- STEP 2: Refresh policy — refresh last 4h every 5 min
-- ----------------------------------------------------------------------------
-- start_offset = 4h: re-materialize last 4h on each tick (handles late-arriving
--                    rows from slow parsers, e.g. dYdX backfill).
-- end_offset   = 1m: leave the most recent minute uncovered to avoid
--                    materializing partial buckets.
-- schedule_interval = 5m: cheap enough that today's data is at most 5 min stale
--                    in the materialised store; live data fills the gap via
--                    materialized_only=false.

SELECT add_continuous_aggregate_policy('orderbook_1min',
    start_offset      => INTERVAL '4 hours',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes',
    if_not_exists     => TRUE
);

-- ----------------------------------------------------------------------------
-- STEP 3: Retention policy — keep 90 days of pre-aggregated minute rows
-- ----------------------------------------------------------------------------
-- Raw snapshots retention is 30 days (init.sql). The cagg holds 90 days so we
-- can run weekly/monthly historical reports against the minute store after
-- the underlying raw chunks are dropped. 90 days × 1440 min × ~50 pair-exch
-- ≈ 6.5M rows — trivial vs the raw table's ~80B rows.

SELECT add_retention_policy('orderbook_1min',
    INTERVAL '90 days',
    if_not_exists => TRUE
);

-- ----------------------------------------------------------------------------
-- STEP 4: Index for fast (exchange_id, pair, bucket_ts) lookups
-- ----------------------------------------------------------------------------
-- The dominant analyzer query pattern is:
--     WHERE exchange_id = X AND pair = Y AND bucket_ts >= D AND bucket_ts < D+1
-- Indexing the cagg view directly is supported on TimescaleDB ≥ 2.7. If the
-- running server is older, this CREATE INDEX may need to target the hidden
-- materialised hypertable (`_timescaledb_internal._materialized_hypertable_*`),
-- in which case the partition-key default index already covers
-- (bucket_ts DESC) and (exchange_id, pair) GROUP BY ordering should keep
-- queries fast.

CREATE INDEX IF NOT EXISTS idx_ob1min_exch_pair_bucket
    ON orderbook_1min (exchange_id, pair, bucket_ts DESC);

-- ----------------------------------------------------------------------------
-- STEP 5: Backfill — materialise the last 90 days of existing data
-- ----------------------------------------------------------------------------
-- refresh_continuous_aggregate is idempotent — re-running covers the same
-- range without duplicate rows. NULL .. NULL would refresh everything in
-- one go which is too memory-heavy on a 28 GB hypertable; instead we walk
-- 7-day windows for predictable memory usage.

DO $$
DECLARE
    window_start TIMESTAMPTZ;
    window_end   TIMESTAMPTZ;
    horizon      TIMESTAMPTZ := NOW() - INTERVAL '90 days';
    step         INTERVAL    := INTERVAL '7 days';
BEGIN
    window_start := horizon;
    WHILE window_start < NOW() - INTERVAL '1 minute' LOOP
        window_end := LEAST(window_start + step, NOW() - INTERVAL '1 minute');
        RAISE NOTICE 'Refreshing orderbook_1min: % .. %', window_start, window_end;
        CALL refresh_continuous_aggregate('orderbook_1min', window_start, window_end);
        window_start := window_end;
    END LOOP;
END $$;

-- ----------------------------------------------------------------------------
-- STEP 6: Verify
-- ----------------------------------------------------------------------------

-- Show cagg config
SELECT view_name, materialization_hypertable_name, materialized_only
FROM timescaledb_information.continuous_aggregates
WHERE view_name = 'orderbook_1min';

-- Show row count and time range covered
SELECT
    COUNT(*)                          AS minute_rows,
    MIN(bucket_ts)                    AS earliest_bucket,
    MAX(bucket_ts)                    AS latest_bucket,
    COUNT(DISTINCT exchange_id)       AS exchanges,
    COUNT(DISTINCT pair)              AS pairs
FROM orderbook_1min;
