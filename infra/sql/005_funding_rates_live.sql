-- =============================================================================
-- Funding Rates Live (T-078)
-- One row per exchange/symbol per poll (60s cadence). Used by funding_scout
-- to detect tradeable spreads on watchlist combos.
--
-- Differs from funding_rates_historical: rows are dense (1/minute, not 1/8h
-- crystallization), and we capture predictive fields (predicted_rate, next
-- funding ts, mark price) so the alerter can reason about the upcoming period
-- rather than the last realized one.
-- =============================================================================

CREATE TABLE IF NOT EXISTS funding_rates_live (
    exchange         TEXT        NOT NULL,
    symbol           TEXT        NOT NULL,        -- canonical (e.g., 'BTC', 'ETH', 'POL')
    polled_at        TIMESTAMPTZ NOT NULL,
    current_rate     NUMERIC     NOT NULL,        -- raw funding rate (e.g., 0.0001 = 1 bps)
    interval_hours   INTEGER     NOT NULL,        -- 1 or 8 typically
    next_funding_ts  TIMESTAMPTZ,                 -- next crystallization time (NULL if exchange doesn't expose)
    mark_price       NUMERIC,                     -- current mark/index price for the perp
    predicted_rate   NUMERIC,                     -- predicted next-period rate (NULL if unavailable)
    PRIMARY KEY (exchange, symbol, polled_at)
);

SELECT create_hypertable('funding_rates_live', 'polled_at', if_not_exists => TRUE);

-- Retention: keep 7 days of raw polls (tight cadence = lots of rows)
SELECT add_retention_policy('funding_rates_live', INTERVAL '7 days', if_not_exists => TRUE);
