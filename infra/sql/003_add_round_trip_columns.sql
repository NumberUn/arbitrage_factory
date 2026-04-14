-- Migration 003: Add round-trip analysis columns to arb_reports
--
-- Round-trip = forward leg (net > 0) + reverse leg (may be net < 0), total > 0.
-- This expands the set of detected opportunities beyond strict bidirectional.

ALTER TABLE arb_reports
    ADD COLUMN IF NOT EXISTS round_trip_ab_net_bps    NUMERIC(10,4),  -- avg(AB+BA) - 2*fees when AB > fees
    ADD COLUMN IF NOT EXISTS round_trip_ba_net_bps    NUMERIC(10,4),  -- avg(AB+BA) - 2*fees when BA > fees
    ADD COLUMN IF NOT EXISTS round_trip_ab_count       INT,            -- seconds where AB leads profitably
    ADD COLUMN IF NOT EXISTS round_trip_ba_count       INT,            -- seconds where BA leads profitably
    ADD COLUMN IF NOT EXISTS avg_reverse_leg_ab        NUMERIC(10,4),  -- avg(BA) when AB > fees (weak leg)
    ADD COLUMN IF NOT EXISTS avg_reverse_leg_ba        NUMERIC(10,4),  -- avg(AB) when BA > fees
    ADD COLUMN IF NOT EXISTS max_reverse_leg_ab        NUMERIC(10,4),  -- best BA when AB leads
    ADD COLUMN IF NOT EXISTS max_reverse_leg_ba        NUMERIC(10,4),  -- best AB when BA leads
    ADD COLUMN IF NOT EXISTS round_trip_viable          BOOLEAN DEFAULT FALSE;
