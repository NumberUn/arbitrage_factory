---
name: scout-pipeline
description: >
  Autonomous exchange scouting and deployment pipeline for the arbitrage_factory system.
  ALWAYS use this skill when the user says: "process next exchange", "continue pipeline",
  "scout exchanges", "check pipeline status", "what's next in the list", "deploy next client",
  "continue scouting", or anything about processing EXCHANGE_TARGETS.md top-to-bottom.
  This skill drives the full loop: read list → find next pending → scout → build parser
  → validate → deploy → update status → repeat. Use it even if the user just says
  "continue" or "next" in the context of exchange deployment.
---

# Scout Pipeline — Autonomous Exchange Onboarding

## What This Skill Does

Works through `EXCHANGE_TARGETS.md` top-to-bottom, one exchange at a time.
For each exchange: scouts it, builds a Go parser, validates it live for 3-5 min,
deploys to AWS, updates the file, and reports to Telegram. Then moves to the next.

Before starting, always read:
1. `EXCHANGE_TARGETS.md` — find current position and next pending exchange
2. `.claude/skills/arbitrage/SKILL.md` — system context, Go parser patterns, DB schema

---

## Step 0 — Find Current Position

Read `EXCHANGE_TARGETS.md`. Look at the **Current Position Tracker** block at the bottom.

- If `Currently processing` is set → resume that exchange at the right stage
- If `Last completed` is set → next exchange is the one after it in the table
- If both are empty → start at #1 (Synthetix / sUSD)

Find the next exchange with status `🔲 pending`. Update its status to `🔍 scouting`
in `EXCHANGE_TARGETS.md` before doing anything else. Update **Current Position Tracker**.

Send Telegram:
```
🔍 Scout Pipeline started
Processing: #<N> <Exchange> (<Stablecoin if any>)
Category: <A/B/C/D>
```

---

## Step 1 — Scout (Stages 1-3)

### Stage 1: Reliability Check

For CEX (Category B, C):
- Search web: `"<exchange name>" founded year` → confirm >= 1 year old
- Search web: `"<exchange name>" hack OR scam OR exit fraud` → scan top 5 results
- If any incident > $1000 confirmed → REJECT immediately (go to Step 5, rejected)
- CoinGecko trust_score >= 6 → Stage 1 auto-passed, skip web search for scam

For DEX with on-chain code (Category A, D):
- Check if contract is open-source and verifiable on Etherscan/respective explorer
- If open-source → Stage 1 auto-passed

### Stage 2: API Capability Check

Determine market types offered (SPOT / PERP / FUTURES):
- Search: `"<exchange>" API documentation websocket orderbook`
- Find WS endpoint for orderbook depth stream
- Find REST endpoint for orderbook snapshot
- Find order management endpoints (place/cancel order)
- Determine native symbol format (e.g. `BTC-USDT`, `BTCUSDT`, `BTC_USDT`)
- Are spot and futures on SEPARATE WS endpoints? Note both.
- What is the default quote asset? USDT, USDC, or both?

If WS orderbook endpoint NOT found → REJECT (no WS = no real-time parser possible).
If only REST available → note as "REST-only", flag for manual decision via Telegram.

### Stage 3: EU Accessibility

- Check exchange registration page or Terms of Service
- Search: `"<exchange name>" Europe OR Czech Republic OR EU restricted`
- If blocked in EU/CZ → REJECT unless it's a DEX (DEX = no registration needed)

### Scout Decision

If all 3 stages passed → proceed to Step 2.

If any stage failed → go to Step 5 (Rejected).

If ambiguous (e.g. REST-only, or partial EU restriction) → send Telegram escalation:
```
🤖 Agent: scout-pipeline
Task: Scout #<N> <Exchange>
Issue: <describe blocker>
Options:
  A) Skip and move to next exchange
  B) Mark as ⚠️ issues and continue pipeline
  C) Proceed anyway (override)
Reply: /agent-reply A|B|C
```
Then STOP and wait. Do not proceed until user replies.

---

## Step 2 — Build Go Parser (Stage 4)

Only proceed here if exchange is a CEX or has a WS-based API (Categories B, C).
For DEX/on-chain (Categories A, D) → go to Step 2b.

### For WS-based exchanges (CEX):

Read `parsers/go-parser/exchange_binance.go` as the reference implementation.

Create `parsers/go-parser/exchange_<slug>.go`:

```go
// Required: implement ExchangeParser interface
// BuildSubscribeMsg — construct WS subscription message in exchange's format
// ParseMessage — parse WS depth message → RawOrderbook
// GetWSURL — return WS endpoint URL
// GetPairSymbol — convert "BTC/USDT" → exchange native format (e.g. "BTCUSDT")
// GetMarketType — return "SPOT" or "PERP"
```

Key things to handle (see arbitrage/SKILL.md Edge Cases):
- If exchange doesn't include timestamp in WS → set `ts_exchange = nil`, that's OK
- If exchange uses auth for full depth → escalate to Telegram before proceeding
- Map native symbols to canonical `BASE/QUOTE:MARKET` format
- If exchange has separate spot/futures WS → create separate parser structs

Register in `parsers/go-parser/main.go` parser factory.

Add entry to `configs/exchanges.yaml`:
```yaml
- slug: <slug>
  name: <Name>
  type: CEX
  ws_url: "<ws_endpoint>"
  rest_url: "<rest_endpoint>"
  parser: <slug>
  rate_limit_ms: <rate_limit>
  markets:
    spot:
      pairs: [BTC/USDT, ETH/USDT]
      ws_endpoint: "<ws_spot_url>"
  symbol_map:
    <NATIVE_SYMBOL>: BTC/USDT
```

Add exchange row to DB:
```sql
INSERT INTO exchanges (name, slug, type, launch_year, eu_accessible,
  reputation_score, taker_fee_bps, ws_orderbook_endpoint,
  rest_orderbook_endpoint, supported_markets, status)
VALUES ('<Name>', '<slug>', 'CEX', <year>, true,
  <score_1_to_5>, <fee_bps>, '<ws_url>',
  '<rest_url>', '{SPOT}', 'approved');
```

### Step 2b — For DEX / On-chain exchanges (Categories A, D):

**DEX client is now implemented.** Read `.claude/skills/dex-client/SKILL.md` first.

DEX protocols use `parsers/dex-client/` (separate Go service), NOT `parsers/go-parser/`.

Create `parsers/dex-client/protocol_<slug>.go`:
1. Implement `ProtocolParser` interface (GetPoolAddresses, ParseSwapEvent, etc.)
2. Identify AMM pool addresses and event topics (Swap, Sync)
3. Determine token decimals (CRITICAL — USDC=6, most others=18)
4. Register in `parsers/dex-client/main.go` protocol factory
5. Add config entry in `configs/dex-exchanges.yaml`
6. Add exchange row in DB with `type='DEX'`, `supported_markets='{DEX}'`
7. Docker service: `dex-client` (separate from `parser`)

Reference implementation: `protocol_synthetix.go` (Synthetix sUSD on Optimism)

---

## Step 3 — Validation Track (Stage 5)

Run the validation script for exactly 3-5 minutes. The script connects to
both WS stream AND polls REST snapshot every 30 seconds, then compares.

If no validation script exists yet → write it inline as a temporary Go or
Python script, run it, capture output, discard script after.

Capture these metrics:
- Total WS update count
- Updates per second (avg)
- Ping avg / min / max (ts_local - ts_exchange) — if ts_exchange available
- WS vs HTTP bid delta (%)
- WS vs HTTP ask delta (%)
- Reconnection events count

### Pass/Fail Criteria

| Metric | Pass | Warn | Fail |
|--------|------|------|------|
| WS vs HTTP delta | < 0.01% | 0.01-0.1% | > 0.1% |
| Reconnections in 5min | 0 | 1-2 | 3+ |
| Updates/sec | >= 1 | 0.1-1 | < 0.1 |
| Latency alerts (>50ms) | < 1% | 1-5% | > 5% |

If any metric is **Fail** → do NOT deploy. Send Telegram escalation:
```
🤖 Agent: scout-pipeline
Task: Validation #<N> <Exchange>
Issue: Validation FAILED
Metrics: <paste 6-line summary>
Options:
  A) Skip exchange, mark rejected
  B) Retry validation (maybe transient)
  C) Deploy anyway (user override)
Reply: /agent-reply A|B|C
```

If all pass or only Warn → format 6-line report:
```
<slug> | <pair> | <market_type>
Duration: Xmin Xsec | Updates: N (X.X/sec)
Ping avg/min/max: X/X/Xms  [or N/A if no ts_exchange]
WS vs HTTP delta: bid=X.XXX% ask=X.XXX% [OK|WARN]
Reconnects: N [OK|WARN]
Latency alerts (>50ms): N (X.X%) [OK|WARN]
```

Send to Telegram with `/deploy <slug>` prompt:
```
✅ Validation passed: <Exchange>
<6-line summary>

Deploy to AWS? Reply: /deploy <slug>
```

**STOP here and wait for user to reply `/deploy <slug>`.**
Do not deploy without explicit approval.

---

## Step 4 — Deploy (Stage 6)

Only proceed after receiving `/deploy <slug>` from user.

### Deploy to Tokyo

```bash
ssh -i ~/.ssh/arb-scout.pem ubuntu@<TOKYO_IP>
cd /opt/arb-system
git pull origin main
docker compose build parser
docker compose up -d parser
docker compose logs -f parser --tail=20
```

Wait 60 seconds, check Redis health key: `health:<exchange_id>`
Verify status is `ok` or `slow` (not `error` or `dead`).

### Deploy to Frankfurt

```bash
ssh -i ~/.ssh/arb-scout.pem ubuntu@<FRANKFURT_IP>
cd /opt/arb-system
git pull origin main
docker compose -f docker-compose.yml -f docker-compose.frankfurt.yml build parser
docker compose -f docker-compose.yml -f docker-compose.frankfurt.yml up -d parser
```

### Update DB

```sql
UPDATE exchanges SET status = 'active' WHERE slug = '<slug>';
```

---

## Step 5 — Update Status & Report

### On success (deployed):

Update `EXCHANGE_TARGETS.md`:
- Change exchange status from `⏳ validating` → `✅ deployed`
- Update **Current Position Tracker**:
  ```
  Last completed: #<N> <Exchange> (deployed YYYY-MM-DD)
  Currently processing: — (none)
  Next up: #<N+1> <Exchange>
  ```

Send Telegram:
```
✅ Deployed: <Exchange> (<slug>)
Pairs: <list>
Markets: SPOT/PERP
Tokyo: ✅ | Frankfurt: ✅
Next in queue: #<N+1> <Name>
Reply /pipeline-next to continue
```

### On rejection (any stage):

Update `EXCHANGE_TARGETS.md`:
- Change status to `❌ rejected`
- Add rejection reason to Notes column
- Update **Current Position Tracker** to point to next exchange

Send Telegram:
```
❌ Rejected: <Exchange>
Reason: <stage that failed + why>
Moving to next: #<N+1> <Name>
```

---

## Step 6 — Move to Next

After completing an exchange (deployed or rejected), update the Current Position
Tracker and immediately begin Step 0 for the next pending exchange UNLESS:

- User sent `/pipeline-pause` → stop and wait
- It's the end of a batch (every 5 exchanges) → send batch summary and wait
  for user to confirm continuation
- All exchanges in EXCHANGE_TARGETS.md have a non-pending status → pipeline complete

### Batch summary (every 5 exchanges):
```
📊 Pipeline batch complete (#<N-4> to #<N>)
Deployed: X | Rejected: X | Issues: X
Deployed exchanges: <list slugs>
Continue to next batch? /pipeline-next
```

---

## Token Efficiency Rules

- Never dump full API documentation into context — extract only WS endpoint,
  symbol format, and rate limits (< 20 lines total per exchange)
- Validation output: always compress to the 6-line format — never raw logs
- DB inserts: batch when possible
- If web search returns noisy results, use at most 3 sources per stage check
- Commit parser files to git BEFORE SSH deploy (so Frankfurt can also pull)

---

## Error Recovery

If the agent session is interrupted mid-pipeline:
1. Read `EXCHANGE_TARGETS.md` Current Position Tracker
2. The `🔍 scouting` or `⏳ validating` status shows where to resume
3. Read through what was already done (git log, DB state) before continuing
4. Never re-deploy an exchange already marked `✅ deployed`

---

## Quick Reference — Pipeline Commands (Telegram)

| Command | Effect |
|---|---|
| `/deploy <slug>` | Approve deploy after validation |
| `/agent-reply A/B/C` | Answer escalation question |
| `/pipeline-next` | Continue to next exchange after batch pause |
| `/pipeline-pause` | Pause pipeline after current exchange |
| `/pipeline-status` | Show current position and queue |
| `/reject <slug>` | Manually reject current exchange |
