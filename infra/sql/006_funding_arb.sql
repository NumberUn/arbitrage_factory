-- =============================================================================
-- Funding Arbitrage Executor (T-079 + T-080)
--
-- Tables backing the cmd/funding-executor binary. The executor opens, monitors
-- and closes a single funding-rate-arbitrage position (long perp on one venue,
-- short perp on another) and persists its full lifecycle here.
--
-- Three tables:
--   funding_arb_positions          one row per opened position (full lifecycle)
--   funding_arb_funding_payments   one row per observed funding crystallization
--   funding_arb_health_snapshots   one row per monitor tick (every 30s)
-- =============================================================================

-- Position lifecycle
CREATE TABLE IF NOT EXISTS funding_arb_positions (
  id BIGSERIAL PRIMARY KEY,
  combo_name TEXT NOT NULL,                  -- e.g., 'dydx-bitmex-eth'
  exch_long TEXT NOT NULL,
  exch_short TEXT NOT NULL,
  symbol TEXT NOT NULL,                      -- canonical, e.g., 'ETH'
  status TEXT NOT NULL CHECK (status IN ('opening','holding','closing','closed','failed')),
  opened_at TIMESTAMPTZ,
  closed_at TIMESTAMPTZ,
  notional_usd NUMERIC NOT NULL,
  leg_long_size NUMERIC,
  leg_short_size NUMERIC,
  leg_long_entry_price NUMERIC,
  leg_short_entry_price NUMERIC,
  leg_long_exit_price NUMERIC,
  leg_short_exit_price NUMERIC,
  expected_apr_pct NUMERIC,
  realized_pnl_usd NUMERIC DEFAULT 0,
  total_entry_fees_usd NUMERIC DEFAULT 0,
  total_exit_fees_usd NUMERIC DEFAULT 0,
  total_funding_received_usd NUMERIC DEFAULT 0,
  close_reason TEXT,
  notes TEXT
);
CREATE INDEX IF NOT EXISTS idx_funding_arb_positions_status ON funding_arb_positions(status);
CREATE INDEX IF NOT EXISTS idx_funding_arb_positions_combo ON funding_arb_positions(combo_name, status);

-- Funding payment log (one row per crystallization observed on either leg)
CREATE TABLE IF NOT EXISTS funding_arb_funding_payments (
  id BIGSERIAL PRIMARY KEY,
  position_id BIGINT NOT NULL REFERENCES funding_arb_positions(id),
  exchange TEXT NOT NULL,
  ts TIMESTAMPTZ NOT NULL,
  rate NUMERIC NOT NULL,
  position_size NUMERIC NOT NULL,
  amount_usd NUMERIC NOT NULL,               -- positive = we received, negative = we paid
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_funding_arb_payments_position ON funding_arb_funding_payments(position_id, ts);

-- Margin/health snapshots (taken on each monitor tick)
CREATE TABLE IF NOT EXISTS funding_arb_health_snapshots (
  id BIGSERIAL PRIMARY KEY,
  position_id BIGINT NOT NULL REFERENCES funding_arb_positions(id),
  ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  exch_long_margin_pct NUMERIC,              -- current_margin / maintenance_margin (0..1+)
  exch_short_margin_pct NUMERIC,
  exch_long_funding_current NUMERIC,
  exch_short_funding_current NUMERIC,
  spread_apr_current NUMERIC,                -- annualized current spread
  net_pnl_usd NUMERIC,
  alert_flags TEXT                           -- JSON: ["margin_long_high", "funding_flip", ...]
);
CREATE INDEX IF NOT EXISTS idx_funding_arb_health_position ON funding_arb_health_snapshots(position_id, ts);
