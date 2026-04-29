-- Migration 007: Add per-exchange original-pair columns to arb_reports.
--
-- T-075 normalized arb_reports.pair to canonical form (e.g. DOGE/$ instead of
-- DOGE/USDT). Downstream consumers (analyzer/daily_export.py:build_hourly_arb_series)
-- re-query orderbook_snapshots filtering WHERE pair = ar.pair, which fails
-- because orderbook_snapshots stores the per-exchange original symbol
-- (DOGE/USDT on Toobit, DOGE/USD on dYdX). Result: 0 rows joined → empty
-- daily report (T-082).
--
-- Fix: persist the per-exchange original symbol alongside the normalized
-- pair. analyzer/main.py:analyze_pair already knows pair_a/pair_b in scope.
-- daily_export.py uses COALESCE(pair_a, pair) so historical NULL rows
-- (pre-fix) still degrade gracefully instead of returning 0 rows.

ALTER TABLE arb_reports ADD COLUMN IF NOT EXISTS pair_a TEXT;
ALTER TABLE arb_reports ADD COLUMN IF NOT EXISTS pair_b TEXT;
