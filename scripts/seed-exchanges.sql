-- =============================================================================
-- Seed exchange records for local development
-- Must match slugs used in configs/exchanges.yaml
-- =============================================================================

INSERT INTO exchanges (name, slug, type, taker_fee_bps, maker_fee_bps, status, eu_accessible, reputation_score, supported_markets)
VALUES
    ('Binance', 'binance', 'CEX', 10, 10, 'active', true, 5, '{SPOT,PERP}'),
    ('MEXC', 'mexc', 'CEX', 20, 0, 'active', true, 3, '{SPOT}')
ON CONFLICT (slug) DO UPDATE SET
    status = EXCLUDED.status,
    taker_fee_bps = EXCLUDED.taker_fee_bps,
    maker_fee_bps = EXCLUDED.maker_fee_bps;
