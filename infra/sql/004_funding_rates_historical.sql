-- =============================================================================
-- Funding Rates Historical
-- Stores per-period funding rates fetched from CEX/DEX perp exchanges.
-- Used by analyzer/funding_research to evaluate cross-exchange funding arb edge.
-- =============================================================================

CREATE TABLE IF NOT EXISTS funding_rates_historical (
    exchange        TEXT        NOT NULL,
    symbol          TEXT        NOT NULL,
    funding_ts      TIMESTAMPTZ NOT NULL,
    rate            NUMERIC     NOT NULL,
    interval_hours  INTEGER     NOT NULL,
    PRIMARY KEY (exchange, symbol, funding_ts)
);

SELECT create_hypertable('funding_rates_historical', 'funding_ts', if_not_exists => TRUE);
