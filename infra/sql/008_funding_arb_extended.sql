-- =============================================================================
-- T-091: Funding-Executor extensions for Scenario B (3-leg) + leverage +
--        partial close + extended margin tiers.
--
-- Idempotent — safe to re-run. Adds columns to funding_arb_positions and
-- creates two new audit tables.
-- =============================================================================

-- Leverage column (1..6, validated in Go CLI).
ALTER TABLE funding_arb_positions ADD COLUMN IF NOT EXISTS leverage INTEGER NOT NULL DEFAULT 1;

-- Track partial closes (incremented each time partialClosePosition runs).
ALTER TABLE funding_arb_positions ADD COLUMN IF NOT EXISTS partial_close_count INTEGER NOT NULL DEFAULT 0;

-- Combo type — explicit column duplicates combo_name but allows future schema
-- queries that distinguish "topology shape" from the human-readable combo.
ALTER TABLE funding_arb_positions ADD COLUMN IF NOT EXISTS combo_type TEXT NOT NULL DEFAULT 'dydx-bitmex-eth';

-- For 3-leg combos, the existing leg_long_/leg_short_ columns describe legs 1 & 2.
-- Add explicit columns for leg 3 (the BTC hedge in Scenario B).
ALTER TABLE funding_arb_positions ADD COLUMN IF NOT EXISTS leg_hedge_size NUMERIC;
ALTER TABLE funding_arb_positions ADD COLUMN IF NOT EXISTS leg_hedge_entry_price NUMERIC;
ALTER TABLE funding_arb_positions ADD COLUMN IF NOT EXISTS leg_hedge_exit_price NUMERIC;
ALTER TABLE funding_arb_positions ADD COLUMN IF NOT EXISTS leg_hedge_exchange TEXT;
ALTER TABLE funding_arb_positions ADD COLUMN IF NOT EXISTS leg_hedge_symbol TEXT;

-- Partial-close events (audit trail).
CREATE TABLE IF NOT EXISTS funding_arb_partial_closes (
  id BIGSERIAL PRIMARY KEY,
  position_id BIGINT NOT NULL REFERENCES funding_arb_positions(id),
  ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  trigger_reason TEXT NOT NULL,
  margin_pct_before JSONB NOT NULL,  -- {"long":0.65,"short":0.71,"hedge":0.30}
  size_closed_pct NUMERIC NOT NULL,  -- typically 0.50
  fees_usd NUMERIC NOT NULL,
  margin_pct_after JSONB
);
CREATE INDEX IF NOT EXISTS idx_funding_arb_partial_position ON funding_arb_partial_closes(position_id, ts);

-- Margin events (alerts above health_snapshots — only emitted on tier change).
CREATE TABLE IF NOT EXISTS funding_arb_margin_events (
  id BIGSERIAL PRIMARY KEY,
  position_id BIGINT NOT NULL REFERENCES funding_arb_positions(id),
  ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  severity TEXT NOT NULL CHECK (severity IN ('YELLOW','ORANGE','RED','HARD_STOP')),
  affected_leg TEXT NOT NULL,        -- 'long', 'short', 'hedge'
  margin_pct NUMERIC NOT NULL,
  recommended_action TEXT,
  resolved_at TIMESTAMPTZ            -- NULL if still active; set when margin drops below threshold
);
CREATE INDEX IF NOT EXISTS idx_funding_arb_margin_position ON funding_arb_margin_events(position_id, ts);
