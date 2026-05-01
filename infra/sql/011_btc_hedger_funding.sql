-- =============================================================================
-- T-101: Persist XBTUSD funding crystallizations observed by btc-hedger.
--
-- The btc-hedger service runs a continuous XBTUSD short against BitMEX BTC
-- collateral; each 8h funding crystallization flows through this table so
-- realized net profit over any window can be computed from balance deltas
-- + sum(amount_usd).
--
-- cumulative_usd is the in-memory running total since service start, written
-- here as a redundant check; it resets across restarts but the column is
-- kept for parity with the Telegram message body.
--
-- UNIQUE (symbol, ts) makes inserts idempotent — re-running observe on the
-- same crystallization is a no-op.
--
-- Idempotent — safe to re-run.
-- =============================================================================

CREATE TABLE IF NOT EXISTS btc_hedger_funding_payments (
    id                       bigserial PRIMARY KEY,
    ts                       timestamptz NOT NULL,
    symbol                   text NOT NULL,                  -- 'XBTUSD' for now
    rate                     double precision NOT NULL,      -- decimal, e.g. 0.0001
    interval_hours           integer NOT NULL,
    position_size_contracts  double precision NOT NULL,      -- signed contracts at observation
    amount_usd               numeric(18,6) NOT NULL,         -- signed USD income
    bitmex_xbt_balance       numeric(20,8),                  -- nullable on fetch error
    bitmex_balance_usd       numeric(18,6),
    mark_price_xbtusd        numeric(14,2),
    cumulative_usd           numeric(18,6) NOT NULL,         -- running total since service start
    created_at               timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_btc_hedger_funding_ts_symbol
    ON btc_hedger_funding_payments (symbol, ts);

CREATE INDEX IF NOT EXISTS ix_btc_hedger_funding_ts
    ON btc_hedger_funding_payments (ts DESC);

COMMENT ON TABLE btc_hedger_funding_payments IS
    'XBTUSD funding crystallizations observed by btc-hedger. cumulative_usd resets on service restart.';
