# Remote Deploy via SSH — runs from local Mac

You are Claude Code running on a Mac.
You have SSH access to two EC2 servers via keys in .keys/ directory.

SSH keys:
- Tokyo:     .keys/tokyo_key.pem     → ubuntu@35.75.232.42
- Frankfurt: .keys/frankfurt_key.pem → ubuntu@63.181.47.156

All docker commands run ON THE SERVERS via SSH, not locally.
Local machine has no docker.

---

## PHASE 1 — Push latest code

```bash
cd /Users/botnet/Documents/HFTLab/code/arbitrage_factory
git push origin main
```

---

## PHASE 2 — Deploy Tokyo

SSH and run the deploy script:

```bash
ssh -o StrictHostKeyChecking=no -i .keys/tokyo_key.pem ubuntu@35.75.232.42 "
  cd ~/arbitrage_factory &&
  git pull origin main &&
  echo 'SERVER_LOCATION=Tokyo' >> .env 2>/dev/null || true &&
  bash scripts/deploy-tokyo.sh 2>&1
"
```

Capture full output. Evaluate:
- Did build succeed? Look for ERROR lines.
- Are all services Up? Look for 'Exit' or 'Restarting'.
- Is data in DB? Look for rows in the SELECT output.
- Is Telegram reporter started? Look for 'telegram health reporter started'.

If build fails: read the exact error, fix the .go file locally, git push, re-run SSH command.
If service crash-loops: read logs remotely:
```bash
ssh -i .keys/tokyo_key.pem ubuntu@35.75.232.42 "cd ~/arbitrage_factory && docker compose logs <service> --tail=50"
```

Fix, push, re-run until all services are Up and data is flowing.

---

## PHASE 3 — Deploy Frankfurt (after Tokyo is healthy)

Frankfurt runs the same stack minus telegram-bot.

```bash
ssh -o StrictHostKeyChecking=no -i .keys/frankfurt_key.pem ubuntu@63.181.47.156 "
  cd ~/arbitrage_factory &&
  git pull origin main &&
  grep -q SERVER_LOCATION .env || echo 'SERVER_LOCATION=Frankfurt' >> .env &&
  docker compose build --no-cache parser dex-client 2>&1 | tail -20 &&
  docker compose up -d postgres redis &&
  sleep 15 &&
  docker compose exec -T postgres psql -U arb -d arbdata -c \"
    INSERT INTO exchanges (slug, name, type, supported_markets) VALUES
      ('binance','Binance','CEX','{SPOT,PERP}'),
      ('mexc','MEXC','CEX','{SPOT}'),
      ('synthetix_susd','Synthetix sUSD','DEX','{DEX}')
    ON CONFLICT (slug) DO NOTHING;
    SELECT id, slug FROM exchanges ORDER BY id;
  \" &&
  docker compose up -d --scale telegram-bot=0 2>/dev/null || docker compose up -d &&
  sleep 15 &&
  docker compose ps
"
```

---

## PHASE 4 — Verify data flow (after 90s)

Check both servers:

```bash
for SERVER in "tokyo_key.pem|35.75.232.42" "frankfurt_key.pem|63.181.47.156"; do
  KEY=$(echo $SERVER | cut -d'|' -f1)
  IP=$(echo $SERVER | cut -d'|' -f2)
  echo "=== $IP ==="
  ssh -i .keys/$KEY ubuntu@$IP "
    cd ~/arbitrage_factory &&
    docker compose exec -T postgres psql -U arb -d arbdata -c '
      SELECT e.slug, os.pair, os.market_type,
             COUNT(*) as rows,
             ROUND(AVG(os.bid_price)::numeric,4) as avg_bid
      FROM orderbook_snapshots os
      JOIN exchanges e ON e.id = os.exchange_id
      GROUP BY e.slug, os.pair, os.market_type
      ORDER BY e.slug, os.pair;
    '
  "
done
```

---

## FINAL REPORT

Output this table:

| Server    | Exchange | Pair | Type | Rows | Avg Bid | Status |
|-----------|----------|------|------|------|---------|--------|
| Tokyo     | binance  | BTC/USDT | SPOT | N | X | ✅/❌ |
...

Telegram health check: ✅/❌
Any remaining blockers: ...

Success criteria:
- [ ] Binance: 6 pairs collecting on both servers
- [ ] MEXC: 4 pairs collecting on both servers
- [ ] Synthetix sUSD: price ~0.79-0.85 visible
- [ ] Telegram health message received (first one 30s after startup)
