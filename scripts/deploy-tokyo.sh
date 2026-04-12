#!/bin/bash
# =============================================================================
# deploy-tokyo.sh — One-command full deployment on Tokyo EC2
# Run this ON THE SERVER: bash ~/arbitrage_factory/scripts/deploy-tokyo.sh
# =============================================================================

set -euo pipefail
cd ~/arbitrage_factory

echo "=== PHASE 1: Pull latest code ==="
git pull origin main
git log --oneline -3

echo ""
echo "=== PHASE 2: Check .env ==="
MISSING=0
for VAR in POSTGRES_PASSWORD TELEGRAM_BOT_TOKEN TELEGRAM_CHAT_ID OPTIMISM_RPC_URL; do
    if ! grep -q "^${VAR}=" .env 2>/dev/null; then
        echo "MISSING: $VAR"
        MISSING=1
    fi
done
if ! grep -q "^SERVER_LOCATION=" .env 2>/dev/null; then
    echo "Adding SERVER_LOCATION=Tokyo"
    echo "SERVER_LOCATION=Tokyo" >> .env
fi
if [ "$MISSING" -eq 1 ]; then
    echo "ERROR: Missing env vars. Edit .env and re-run."
    exit 1
fi
echo "All env vars present."

echo ""
echo "=== PHASE 3: Build Go services ==="
docker compose build --no-cache parser dex-client 2>&1 | tail -20
if [ $? -ne 0 ]; then
    echo "BUILD FAILED. Check errors above."
    exit 1
fi

echo ""
echo "=== PHASE 4: Start infra ==="
docker compose up -d postgres redis
echo "Waiting 15s for DB to initialize..."
sleep 15

echo ""
echo "=== PHASE 5: Seed exchanges table ==="
docker compose exec -T postgres psql -U arb -d arbdata -c "
INSERT INTO exchanges (slug, name, type, supported_markets) VALUES
  ('binance',        'Binance',        'CEX', '{SPOT,PERP}'),
  ('mexc',           'MEXC',           'CEX', '{SPOT}'),
  ('synthetix_susd', 'Synthetix sUSD', 'DEX', '{DEX}')
ON CONFLICT (slug) DO NOTHING;
SELECT id, slug, type FROM exchanges ORDER BY id;
"

echo ""
echo "=== PHASE 6: Start all services ==="
docker compose up -d
sleep 10
docker compose ps

echo ""
echo "=== PHASE 7: Wait 90s for data collection ==="
sleep 90

echo ""
echo "=== PHASE 8: Check data ==="
docker compose exec -T postgres psql -U arb -d arbdata -c "
SELECT e.slug, os.pair, os.market_type,
       COUNT(*) as rows,
       MAX(os.ts_local)::text as latest,
       ROUND(AVG(os.bid_price)::numeric, 6) as avg_bid,
       ROUND(AVG(os.ask_price)::numeric, 6) as avg_ask
FROM orderbook_snapshots os
JOIN exchanges e ON e.id = os.exchange_id
GROUP BY e.slug, os.pair, os.market_type
ORDER BY e.slug, os.pair;
"

echo ""
echo "=== PHASE 9: Check Telegram health ==="
docker compose logs arb-parser 2>&1 | grep -i "telegram" | tail -5
docker compose logs arb-dex-client 2>&1 | grep -i "telegram" | tail -5

echo ""
echo "=== PHASE 10: Service health ==="
docker compose logs arb-parser --tail=10 2>&1 | grep -iE "connect|error|subscri" | tail -5
docker compose logs arb-dex-client --tail=10 2>&1 | grep -iE "connect|error|block" | tail -5

echo ""
echo "=== DEPLOYMENT COMPLETE ==="
echo "Check Telegram for health check messages (first one arrives 30s after startup)."
