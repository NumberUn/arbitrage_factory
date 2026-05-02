# orderbook_1min — Continuous Aggregate

Migration: `012_orderbook_1min_cagg.sql` (T-142).

## What it is

A TimescaleDB continuous aggregate over `orderbook_snapshots` that pre-buckets
raw top-of-book rows into 1-minute windows per `(exchange_id, pair)`. Refreshed
every 5 minutes; live (post-cutoff) data is computed on-the-fly from raw rows
because the cagg is created with `materialized_only = false`.

## Why it exists

The daily arbitrage analyzer (`analyzer/main.py::analyze_pair`) used to bucket
the raw 28 GB hypertable into 1-second windows on every run. With ~50 pair-
exchange combos cross-joined, the nightly job took 15+ minutes and frequently
hit the 15-minute statement_timeout (T-139).

Pre-aggregating into 1-minute buckets reduces per-pair-exchange row counts
from ~86 400/day to ~1 440/day, dropping daily-report wall-clock from ~15 min
to under 90 seconds.

## Schema

```
bucket_ts           TIMESTAMPTZ   -- 1-min aligned bucket start
exchange_id         INT
pair                TEXT
bid_price_max       NUMERIC(20,8) -- best bid in bucket
bid_price_min       NUMERIC(20,8)
bid_price_avg       NUMERIC(20,8)
bid_price_last      NUMERIC(20,8) -- closing bid
ask_price_max       NUMERIC(20,8)
ask_price_min       NUMERIC(20,8) -- best ask in bucket
ask_price_avg       NUMERIC(20,8)
ask_price_last      NUMERIC(20,8) -- closing ask
bid_depth_usd_avg   NUMERIC(18,2)
bid_depth_usd_min   NUMERIC(18,2) -- worst-case bid depth in the bucket
ask_depth_usd_avg   NUMERIC(18,2)
ask_depth_usd_min   NUMERIC(18,2)
snapshot_count      BIGINT        -- raw rows that fed this bucket
market_type         TEXT          -- SPOT | PERP (constant per pair-exchange)
```

## Querying it

Best-case spread between two exchanges over the last day:

```sql
WITH a AS (
    SELECT bucket_ts, bid_price_max AS bid, ask_price_min AS ask
    FROM orderbook_1min
    WHERE exchange_id = $1 AND pair = $2
      AND bucket_ts >= NOW() - INTERVAL '1 day'
), b AS (
    SELECT bucket_ts, bid_price_max AS bid, ask_price_min AS ask
    FROM orderbook_1min
    WHERE exchange_id = $3 AND pair = $4
      AND bucket_ts >= NOW() - INTERVAL '1 day'
)
SELECT
    AVG((a.bid - b.ask) / b.ask * 10000) AS avg_spread_ab_bps,
    MAX((a.bid - b.ask) / b.ask * 10000) AS max_spread_ab_bps,
    COUNT(*) FILTER (WHERE a.bid > b.ask) AS minutes_positive
FROM a JOIN b ON a.bucket_ts = b.bucket_ts;
```

## Backfill

The migration backfills the last 90 days in 7-day chunks at install time. To
re-materialize a specific window (idempotent):

```sql
CALL refresh_continuous_aggregate(
    'orderbook_1min',
    '2026-04-15 00:00:00+00',
    '2026-04-22 00:00:00+00'
);
```

## Refresh schedule

```
start_offset      = 4h     -- re-materialize last 4h on each tick
end_offset        = 1m     -- skip the most recent partial minute
schedule_interval = 5m     -- run every 5 min
```

Live data between `now() - end_offset` and `now()` is served from raw rows
transparently (materialized_only = false).

## Retention

90 days. Older minute rows are dropped automatically by the retention policy.
Raw `orderbook_snapshots` retention is 30 days, so the cagg outlives the raw
data by 60 days — useful for weekly/monthly historical analyses.

```sql
-- Inspect:
SELECT * FROM timescaledb_information.jobs
WHERE proc_name = 'policy_retention'
  AND hypertable_name LIKE '%orderbook_1min%';
```

## Known limitations

- **1-minute resolution loses sub-minute spikes.** A 30-second arbitrage window
  that opens and closes within the same minute appears in the cagg as the bucket
  max/min — usable for backtesting but you cannot reconstruct the exact timing.
  For sub-minute analysis, query `orderbook_snapshots` directly (within the
  30-day raw retention window).
- **`bid_depth_usd_min` is per-minute, not absolute worst within the day.** It
  is the minimum within a single 1-minute bucket; daily worst-case depth must
  be derived as `MIN(bid_depth_usd_min)` across the day's buckets, not an
  absolute floor across raw snapshots.
- **Index on `(exchange_id, pair, bucket_ts DESC)`** is created on the cagg
  view. On TimescaleDB versions < 2.7 this may need to target the underlying
  materialised hypertable (`_timescaledb_internal._materialized_hypertable_*`).
  See migration STEP 4 for fallback notes.
- **Confidence-threshold semantic shift.** The analyzer's
  `spread_ab_count >= 10` test used to mean "≥10s of profitable spread" and
  now means "≥10 min of profitable spread" — same number, stronger signal
  (kept at 10; tune later as needed).

## Verification

`analyzer/test_compare_raw_vs_agg.py` runs the OLD raw-snapshot query and the
NEW cagg query side by side and asserts headline metrics agree within 5%:

```bash
docker exec arb-analyzer python test_compare_raw_vs_agg.py \
    --date 2026-05-01 --exch-a binance --exch-b bitmex --pair BTC/USDT
```
