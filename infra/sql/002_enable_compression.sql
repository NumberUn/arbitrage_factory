-- Migration: Enable TimescaleDB compression on orderbook_snapshots
-- Reduces storage ~10-15x for numeric time-series data
-- Created: 2026-04-14
--
-- Expected savings:
--   Uncompressed: ~67 GB/day (15+ exchanges, ~3000 rows/sec)
--   Compressed:   ~5-7 GB/day
--   30 days with compression: ~160-210 GB (vs 2TB uncompressed)

-- ============================================================================
-- STEP 1: Enable compression on the hypertable
-- ============================================================================
-- segmentby = exchange_id, pair → groups data for arb queries (WHERE exchange_id=X AND pair=Y)
-- orderby = ts_local DESC → efficient time-range scans on recent data

ALTER TABLE orderbook_snapshots SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'exchange_id, pair',
    timescaledb.compress_orderby = 'ts_local DESC'
);

-- ============================================================================
-- STEP 2: Add automatic compression policy — compress chunks older than 1 day
-- ============================================================================
-- Recent data stays uncompressed for fast writes (current day)
-- Yesterday's+ data gets compressed automatically by background worker
-- Note: add_compression_policy is idempotent — returns notice if already exists

SELECT add_compression_policy(
    'orderbook_snapshots',
    compress_after => INTERVAL '1 day',
    if_not_exists => true
);

-- ============================================================================
-- STEP 3: Compress ALL existing uncompressed chunks immediately
-- ============================================================================
-- One-time operation to reclaim space from historical data right now

DO $$
DECLARE
    chunk REGCLASS;
    compressed_count INT := 0;
BEGIN
    FOR chunk IN
        SELECT c.chunk_name::regclass
        FROM timescaledb_information.chunks c
        WHERE c.hypertable_name = 'orderbook_snapshots'
          AND NOT c.is_compressed
    LOOP
        PERFORM compress_chunk(chunk);
        compressed_count := compressed_count + 1;
    END LOOP;
    RAISE NOTICE 'Compressed % chunks', compressed_count;
END $$;

-- ============================================================================
-- STEP 4: Verify
-- ============================================================================

-- Show compression settings
SELECT hypertable_name, compression_enabled
FROM timescaledb_information.hypertables
WHERE hypertable_name = 'orderbook_snapshots';

-- Show chunk compression status
SELECT
    chunk_name,
    range_start,
    range_end,
    is_compressed,
    pg_size_pretty(before_compression_total_bytes) AS before_size,
    pg_size_pretty(after_compression_total_bytes) AS after_size,
    CASE
        WHEN after_compression_total_bytes > 0
        THEN round(before_compression_total_bytes::numeric / after_compression_total_bytes, 1)
        ELSE NULL
    END AS compression_ratio
FROM timescaledb_information.chunks
WHERE hypertable_name = 'orderbook_snapshots'
ORDER BY range_end DESC
LIMIT 10;

-- Show total table size
SELECT
    pg_size_pretty(hypertable_size('orderbook_snapshots')) AS total_size,
    pg_size_pretty(pg_total_relation_size('orderbook_snapshots')) AS relation_size;
