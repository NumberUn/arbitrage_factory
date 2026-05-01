-- =============================================================================
-- T-100: Crash-safe funding-executor.
--
-- Three crash-recovery gaps closed:
--   1. UNIQUE constraint on funding_arb_funding_payments to prevent
--      double-counting after monitor restart (Postgres truncates RFC3339Nano
--      to microseconds — naive in-memory cache comparisons can record
--      duplicates).
--   2. Persisted tier-state machine so RED-tier countdowns survive restarts.
--   3. (Reconciliation logic lives in cmd/funding-executor/reconcile.go and
--      uses the existing schema; no new tables required for that.)
--
-- Idempotent — safe to re-run.
-- =============================================================================

-- 1. UNIQUE on funding_arb_funding_payments. Wrapped in DO block so a re-run
--    (constraint already present) or a clash with pre-existing duplicates
--    degrades gracefully — operator de-dups manually first if needed.
DO $$
BEGIN
    BEGIN
        ALTER TABLE funding_arb_funding_payments
            ADD CONSTRAINT funding_arb_funding_payments_uniq
            UNIQUE (position_id, exchange, ts);
    EXCEPTION
        WHEN duplicate_object THEN
            -- Constraint already exists; nothing to do.
            NULL;
        WHEN unique_violation THEN
            RAISE NOTICE 'SKIP: funding_arb_funding_payments has existing duplicates — de-dup manually before re-running this migration.';
        WHEN others THEN
            RAISE NOTICE 'SKIP: could not add UNIQUE on funding_arb_funding_payments: %', SQLERRM;
    END;
END $$;

-- 2. Persist tier state machine to survive monitor restarts. One row per
--    position currently in non-GREEN tier; deleted when tier returns to GREEN.
CREATE TABLE IF NOT EXISTS funding_arb_tier_state (
    position_id BIGINT PRIMARY KEY REFERENCES funding_arb_positions(id),
    tier TEXT NOT NULL CHECK (tier IN ('YELLOW','ORANGE','RED','HARD_STOP')),
    entered_at TIMESTAMPTZ NOT NULL,
    countdown_deadline TIMESTAMPTZ,    -- NULL unless tier=RED
    last_alert_sent TIMESTAMPTZ,
    active_event_id BIGINT REFERENCES funding_arb_margin_events(id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_funding_arb_tier_state_pos ON funding_arb_tier_state(position_id);
