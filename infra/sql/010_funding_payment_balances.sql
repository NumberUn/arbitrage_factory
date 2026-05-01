-- =============================================================================
-- T-101: Add balance snapshot columns to funding_arb_funding_payments so we
-- can reconstruct realized net profit for any time window from the deltas of
-- (dydx_balance_usd + bitmex_balance_usd) plus the sum of amount_usd between
-- two crystallizations.
--
-- All columns are NULL-safe — older rows stay NULL, newer monitor builds
-- populate them at insert time using the balances already fetched for the
-- enriched Telegram message (no extra REST calls).
--
-- Idempotent — safe to re-run.
-- =============================================================================

ALTER TABLE funding_arb_funding_payments
    ADD COLUMN IF NOT EXISTS dydx_balance_usd     numeric(18,6),
    ADD COLUMN IF NOT EXISTS bitmex_balance_usd   numeric(18,6),
    ADD COLUMN IF NOT EXISTS bitmex_xbt_balance   numeric(20,8),
    ADD COLUMN IF NOT EXISTS mark_price_xbtusd    numeric(14,2);

COMMENT ON COLUMN funding_arb_funding_payments.dydx_balance_usd
    IS 'Free USDC equity on dYdX subaccount at the moment crystallization was observed.';
COMMENT ON COLUMN funding_arb_funding_payments.bitmex_balance_usd
    IS 'XBt sub-wallet equity converted to USD via XBTUSD mark price at observation.';
COMMENT ON COLUMN funding_arb_funding_payments.bitmex_xbt_balance
    IS 'Raw XBt sub-wallet balance (BTC) at observation. NULL if balance fetch failed.';
COMMENT ON COLUMN funding_arb_funding_payments.mark_price_xbtusd
    IS 'BitMEX XBTUSD mark price used for the conversion. NULL if not available.';
