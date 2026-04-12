---
name: arbitrage
description: >
  Full context for the arbitrage_factory crypto spatial arbitrage system.
  ALWAYS read this skill before working on: adding exchanges, modifying parsers,
  touching DB schema, writing Go parser code, modifying the analyzer, changing
  docker-compose, editing Terraform, working with the Telegram bot, or any task
  related to orderbook data collection, arb analysis, or scout pipelines.
  Also use when the user asks about latency, spreads, VWAP, TOB, deployment,
  pair naming, market types (spot/perp/swap), or quote asset disambiguation
  (USDT vs USDC). Even if the task seems simple, read this first — there are
  non-obvious conventions that affect correctness.
---

# Arbitrage Factory — System Context

## Purpose

Spatial (cross-exchange) arbitrage scout system. Collects real-time orderbook
snapshots from multiple crypto exchanges, stores them with nanosecond timestamps,
and runs daily analysis to find bidirectional arbitrage opportunities — pairs
where spread is profitable in BOTH directions after fees, eliminating the need
for cross-exchange fund transfers.

## Infrastructure

```
AWS EC2 ap-northeast-1 (Tokyo)    — primary   [t3.small, ~$18/mo]
AWS EC2 eu-central-1 (Frankfurt)  — replica   [t3.small, ~$18/mo]
```

Both servers run identical parser + DB stacks via docker-compose.
Tokyo is primary and runs the Telegram bot.
Frankfurt does NOT run the Telegram bot — it exists for latency comparison
and redundancy only.

Deployment: SSH + `docker compose up -d`. No CI/CD yet.

```
/opt/arb-system/             ← on both servers
├── docker-compose.yml
├── configs/exchanges.yaml
└── .env                     ← POSTGRES_PASSWORD, TELEGRAM_BOT_TOKEN (Tokyo only),
                                TELEGRAM_CHAT_ID (Tokyo only)
```

## Stack

| Component    | Tech            | Purpose                           |
|--------------|-----------------|-----------------------------------|
| Go Parser    | Go 1.21+        | WebSocket orderbook collector     |
| Analyzer     | Python 3.11     | Daily arb analysis, cron 00:05 UTC|
| Telegram Bot | Python + PTB    | Commands + agent fallback (Tokyo) |
| TimescaleDB  | PostgreSQL ext  | Time-series orderbook storage     |
| Redis        | Redis 7         | Health metrics, parser state      |
| Infra        | Terraform       | AWS EC2, EBS, Elastic IP, SG      |

---

## Pair Naming, Market Types & Quote Assets

> **IMPLEMENTATION NOTE:** This section defines the TARGET architecture.
> The current codebase uses flat `BTC/USDT` format without `:MARKET` suffix,
> and DB schema lacks `quote_asset`, `market_type`, `quote_mismatch` columns.
> All NEW code must follow this spec. Migration of existing code is tracked
> in SYSTEM_PLAN.md as TODO items 4-5.

This section is critical for correctness. Getting pair naming wrong means
the analyzer will compare spot against perps, or mix up USDT and USDC
liquidity, producing garbage arb signals.

### Canonical pair format

Internal system format: `BASE/QUOTE:MARKET`

```
BTC/USDT:SPOT       ← Binance spot
BTC/USDT:PERP       ← Binance USD-M perpetual future
BTC/USDC:SPOT       ← Coinbase spot
ETH/USDT:SPOT       ← any exchange
SOL/USD:PERP        ← inverse perp (rare, but exists)
```

If market type is omitted, assume SPOT. Legacy data may lack the `:MARKET`
suffix — treat as SPOT.

### Exchange API symbol mapping

Every exchange uses different internal symbol formats. The Go parser must
translate between the exchange's native format and our canonical format.

```
Exchange    | Native API symbol     | Our canonical format
------------|------------------------|---------------------
Binance     | BTCUSDT               | BTC/USDT:SPOT
Binance     | BTCUSDT (futures API) | BTC/USDT:PERP
Bybit       | BTCUSDT (spot)        | BTC/USDT:SPOT
Bybit       | BTCUSDT (linear)      | BTC/USDT:PERP
OKX         | BTC-USDT              | BTC/USDT:SPOT
OKX         | BTC-USDT-SWAP         | BTC/USDT:PERP
Gate.io     | BTC_USDT              | BTC/USDT:SPOT
Gate.io     | BTC_USDT (futures)    | BTC/USDT:PERP
KuCoin      | BTC-USDT              | BTC/USDT:SPOT
MEXC        | BTCUSDT               | BTC/USDT:SPOT
dYdX        | BTC-USD               | BTC/USD:PERP
Hyperliquid | BTC                   | BTC/USDC:PERP
```

Each parser's `GetPairSymbol()` and `ParseMessage()` must handle this
translation. The mapping is stored per-exchange in `configs/exchanges.yaml`
in the `symbol_map` field.

### Quote asset rules

- USDT and USDC are treated as equivalent for SPREAD DETECTION only
  (finding opportunities). In the DB, they are stored as distinct quote assets.
- When the analyzer compares BTC/USDT:SPOT on Binance against BTC/USDC:SPOT
  on Coinbase, it flags the pair but marks `quote_mismatch: true` in the
  arb_report. This means: to execute this trade, you need BOTH USDT and USDC
  balances, or a stablecoin conversion step.
- USD (fiat-denominated pairs) is NOT equivalent. Skip those unless we add
  fiat rails.

### DB schema impact

The `orderbook_snapshots` table uses these fields:
- `pair`: canonical format `BTC/USDT:SPOT` (TEXT, includes market type)
- `quote_asset`: extracted from pair, `USDT` or `USDC` (TEXT)
- `market_type`: `SPOT` | `PERP` | `FUTURES` (TEXT)

The `exchanges.yaml` config per exchange:
```yaml
exchanges:
  - slug: binance
    name: Binance
    type: CEX
    ws_url: "wss://stream.binance.com:9443/ws"
    rest_url: "https://api.binance.com"
    parser: binance
    rate_limit_ms: 100
    markets:           # NEW: explicit market type per pair group
      spot:
        pairs: [BTC/USDT, ETH/USDT, SOL/USDT, XRP/USDT]
        ws_endpoint: "wss://stream.binance.com:9443/ws"
      perp:
        pairs: [BTC/USDT, ETH/USDT]
        ws_endpoint: "wss://fstream.binance.com/ws"
    symbol_map:        # exchange native → canonical
      BTCUSDT: BTC/USDT
      ETHUSDT: ETH/USDT
```

### What to ask when adding a new exchange

Before writing a parser, the agent MUST determine:
1. Does the exchange offer spot, perp, or both?
2. What is the native symbol format? (e.g. BTC-USDT, BTCUSDT, BTC_USDT)
3. Are spot and futures on separate WS endpoints or the same?
4. What is the default quote asset? (USDT, USDC, or both?)
5. Does the perp use USDT-margined or coin-margined contracts?

---

## Go Parser Architecture

**CRITICAL: NO CCXT.** All parsers are custom Go. CCXT has abstraction
overhead that kills latency. In HFT, every nanosecond matters.

Each exchange implements this interface (see `parsers/go-parser/`):

> **IMPLEMENTATION NOTE:** The interface below is the TARGET spec. Currently,
> parser methods exist directly on structs (e.g. `BinanceParser`) without a
> formal interface definition. `GetMarketType()` does not exist yet.
> When writing new parsers, define and implement this interface.

```go
type ExchangeParser interface {
    BuildSubscribeMsg(pairs []string) ([]byte, error)
    ParseMessage(data []byte, pair string) (*RawOrderbook, error)
    GetWSURL() string
    GetPairSymbol(pair string) string
    GetMarketType() string   // "SPOT" | "PERP"
}
```

Reference implementation: `parsers/go-parser/exchange_binance.go`

**Core data flow:**
```
WS message → ParseMessage() → RawOrderbook → CalcEffectiveTOB() → DB batch insert
```

**EffectiveTOB logic** (NOT raw best bid/ask):
- Accumulate orderbook levels until `bid_depth_usd >= min_depth_usd` ($50)
- Result: VWAP price at that depth, number of levels consumed
- This represents the real executable price for a $50+ trade

**Config:** `configs/exchanges.yaml`
```yaml
min_depth_usd: 50
max_internal_latency_us: 50000   # 50ms alert threshold
batch_size: 100                  # flush to DB every 100 snapshots
flush_interval_ms: 1000          # or every 1 second
```

**Adding a new exchange parser:**
1. Create `parsers/go-parser/exchange_<slug>.go` following Binance pattern
2. Implement `ExchangeParser` interface including `GetMarketType()`
3. Register in `parsers/go-parser/main.go` parser factory
4. Add entry to `configs/exchanges.yaml` with `markets` and `symbol_map`
5. Add exchange row to DB (status: `candidate` → `approved` → `active`)
6. Run validation track (see below)
7. Deploy via `docker compose up -d --build`

**Parser validation before deploy (3-5 min track):**
- Connect to WS stream, collect snapshots
- Simultaneously: HTTP REST orderbook snapshot every 30s
- Compare WS vs HTTP: bid/ask delta should be < 0.01%
- Measure: update count, avg/min/max ping, reconnection events
- Compress to 6-line summary (see Token Efficiency below)
- Send summary to Telegram, save to DB as pre-deploy health check

---

## Database Schema

File: `infra/sql/init.sql`

**Key tables:**

`exchanges` — exchange metadata
- `status`: `candidate` | `scouted` | `approved` | `active` | `disabled`
- `eu_accessible`: BOOLEAN — must be TRUE
- `reputation_score`: 1-5 SMALLINT
- `taker_fee_bps`: used in spread calculations
- `supported_markets`: TEXT[] — e.g. `{SPOT, PERP}`

`orderbook_snapshots` — TimescaleDB hypertable, partitioned by day
- `ts_local`: server UTC (nanosecond precision) — partition key
- `ts_exchange`: exchange-reported time (can be NULL, see Edge Cases)
- `pair`: canonical format `BTC/USDT:SPOT`
- `quote_asset`: `USDT` | `USDC` (extracted from pair)
- `market_type`: `SPOT` | `PERP` | `FUTURES`
- `bid_price`, `ask_price`: VWAP at $50 depth
- `latency_ms`: network (ts_local - ts_exchange)
- `internal_latency_us`: Go processing time
- `latency_alert`: TRUE if internal > 50ms
- Retention: 30 days raw, arb_reports kept forever

`arb_reports` — daily analysis output
- One row per (date, exchange_a, exchange_b, pair)
- `bidirectional`: TRUE only if BOTH A→B and B→A net spreads > 0
  AND >= 10 occurrences each direction
- `net_spread_*_bps`: spread after subtracting both taker fees
- `quote_mismatch`: TRUE if quote assets differ (USDT vs USDC)
- `market_type`: compared pairs must have same market type

**Spread calculation:**
```
spread_ab_bps = (a.bid_price - b.ask_price) / b.ask_price * 10000
net_ab = spread_ab_mean_bps - fee_a_bps - fee_b_bps
```
Matching uses `time_bucket('1 second', ts_local)` join. Only pairs with
matching `market_type` are compared (never SPOT vs PERP).

---

## Analyzer (Daily, 00:05 UTC)

File: `analyzer/main.py`

Logic:
1. Get all `active` exchanges
2. Find common pairs (tracked on >= 2 exchanges in last 24h)
3. Group by `market_type` — only compare SPOT↔SPOT, PERP↔PERP
4. For each exchange pair × pair: call `analyze_pair()`
5. Save to `arb_reports` with `quote_mismatch` flag
6. Send Telegram report with bidirectional opportunities

Bidirectional criteria: `net_ab > 0` AND `net_ba > 0` (after fees),
>= 10 occurrences each direction.

---

## Telegram Bot (Tokyo only)

File: `telegram-bot/bot.py`

| Command            | What it does                                |
|--------------------|---------------------------------------------|
| `/ping`            | Heartbeat                                   |
| `/status`          | Parser health (from Redis health:{id} keys) |
| `/report`          | Last daily arb report                       |
| `/exchanges`       | All exchanges with status, score, EU flag   |
| `/latency`         | Last 6h internal latency per exchange       |
| `/approve <slug>`  | Approve exchange for active parsing         |
| `/deploy <slug>`   | Approve parser deploy (after validation)    |
| `/reject <slug>`   | Reject exchange from pipeline               |
| `/agent-reply A`   | Answer agent escalation question            |

**Agent fallback pattern:**
When an agent cannot make a decision, it sends to the bot chat:
```
Agent: <agent_name>
Task: <task_description>
Issue: <what the agent can't decide>
Options:
  A) <option>
  B) <option>
  C) <option>
Reply: /agent-reply A|B|C
```

---

## Exchange Scout Pipeline

**Primary source: CoinGecko** (~186 exchanges, pre-filtered by Trust Score).
CoinGecko's lower count IS the value — they exclude exchanges with volume
manipulation and poor transparency.

**Secondary source: CoinMarketCap** (~400+ exchanges).
Used to find exchanges NOT on CoinGecko — these require extra web search
for reputation verification.

### Pipeline

```
CoinGecko API (/exchanges)
  → filter: trust_score >= 6, year_established <= (current_year - 1)
  → ~50-70 candidates (Stage 1 pre-passed by CoinGecko trust)
  → Stage 2: API check (WS docs scraping)
  → Stage 3: EU check (country field + ToS)

CMC API extras (exchanges NOT in CoinGecko)
  → web search: "<exchange> hack OR scam OR exit"
  → only if clean: Stage 2 + Stage 3

Both paths → Telegram batch summary (groups of 20)
  → User: /approve slug1 slug2 ... | /reject slug1
```

**Stage 1 — Reliability**
- CoinGecko trust_score >= 6 (auto-pass), OR
- Web search confirms no scam/hack incidents > $1000
- Founded >= 1 year ago (year_established check)
- DEX with open-source code: auto-pass reliability, still needs Stage 2-3

**Stage 2 — API Capability**
- WebSocket orderbook endpoint available
- REST orderbook endpoint available
- Order management API (open/close orders)
- Rate limit >= 10 req/s
- Source: exchange API documentation (requires web scraping)

**Stage 3 — EU Accessibility**
- Registration from Czech Republic / EU possible
- No EU-specific restrictions
- Source: exchange ToS, CMC country metadata, CoinGecko country field

**After all stages passed:**
Agent writes Go parser → validates 3-5 min → Telegram summary →
user `/approve` → status: `active` → included in parsing.

---

## Edge Cases & Known Gotchas

Agents must be aware of these — they cause silent data corruption or
parser crashes if not handled.

**Null exchange timestamps:** Some exchanges (including Binance depth stream)
do not include a timestamp in WS messages. The parser sets `ts_exchange = nil`
and `latency_ms = nil`. Do NOT fail on this — use `ts_local` only for these.

**Empty orderbooks:** Some small exchanges return empty bids or asks during
low-liquidity periods. This is NOT an error. Set `bid_price = 0` and skip
the snapshot (don't write to DB). Log as INFO not ERROR.

**WS disconnections during validation:** If WS disconnects during the 3-5 min
validation track, log the reconnection. Up to 2 reconnections in 5 min is OK.
3+ reconnections: flag as unstable, send escalation to Telegram.

**Auth-required depth streams:** Some exchanges (e.g. KuCoin) only give top
5 levels on public WS. If min_depth_usd ($50) can't be reached with 5 levels
for major pairs, escalate to user — options are: REST polling fallback,
implement auth, or skip exchange.

**Rate limit differences spot vs futures:** Some exchanges have separate rate
limits for spot and futures APIs. Parser must respect both independently.

**Symbol name collisions:** Some exchanges reuse the same symbol string for
spot and futures (e.g. Bybit `BTCUSDT` on both). The parser MUST use the
correct WS endpoint per market type, and tag snapshots accordingly.

**Stablecoin depegs:** If USDT/USDC deviates > 0.5% from 1:1 peg, all
cross-quote arb signals become unreliable. The analyzer should check the
USDT/USDC rate and add a warning to the report when this happens.

---

## Token Efficiency Rules

Agents burn tokens fast. These rules keep costs under control.

**Validation reports** — compress to exactly this format, no more:
```
<slug> | <pair> | <market_type>
Duration: Xmin Xsec | Updates: N (X/sec)
Ping avg/min/max: X/X/Xms
WS vs HTTP delta: bid=X% ask=X% [OK|WARN]
Reconnects: N [OK|WARN|FAIL]
Latency alerts (>50ms): N (X%) [OK|WARN]
```

**Telegram batching** — scout agent batches 20 exchanges per message.
Don't send one-by-one.

**Log compression** — never dump raw WS messages or full orderbooks into
logs, reports, or chat. Always aggregate to stats.

**DB query results** — when analyzing data, LIMIT queries. Never `SELECT *`
without WHERE clause on a hypertable.

---

## Telegram Health Check Reports (MANDATORY for all parser services)

Every parser service (go-parser, dex-client) must send a Telegram health check
message every 5 minutes. This applies to EVERY server instance (Tokyo, Frankfurt).

**Message format (monospace):**
```
🟢 Tokyo
OB data gathering HealthCheck:
Exchange   | Mrkts | Updates | Av.Ping
-----------+-------+---------+--------
Binance    |     6 |   14523 | 12ms
MEXC       |     4 |    8401 | 45ms
```

Or for dex-client:
```
🟢 Tokyo
OB data gathering HealthCheck:
Exchange       | Mrkts | Updates | Av.Ping
---------------|-------|---------+--------
Synthetix sUSD |     1 |      47 | 340ms
```

**Rules:**
- `SERVER_LOCATION` env var determines the header (e.g. "Tokyo", "Frankfurt")
- "Updates" = total messages/events received since service start (TotalMessages for CEX, EventCount for DEX)
- "Mrkts" = number of pairs actively receiving data (with updates in last 60s)
- "Av.Ping" = average latency_ms (ts_local - ts_exchange) over last 5 min.
  For DEX: use RPC call roundtrip time. If ts_exchange is zero, show "N/A"
- Use 🟢 if all exchanges have data flowing, 🟡 if any exchange has 0 updates
  in last 60s, 🔴 if ALL exchanges are dead
- Send via Telegram Bot API directly (HTTP POST to api.telegram.org), NOT
  through the telegram-bot service. Each parser is self-contained.
- Requires env vars: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, SERVER_LOCATION
- If TELEGRAM_BOT_TOKEN is empty, skip sending (don't crash)
- parse_mode: Markdown, wrap in ```monospace``` block

**Implementation:** Add `telegram_health.go` to each parser service. Single
goroutine with 5-minute ticker. Reads metrics from HealthMonitor (go-parser)
or PoolMonitor (dex-client). Sends via `net/http` POST to:
`https://api.telegram.org/bot<TOKEN>/sendMessage`

**Docker-compose additions:** All parser services need these env vars:
```yaml
TELEGRAM_BOT_TOKEN: ${TELEGRAM_BOT_TOKEN:-}
TELEGRAM_CHAT_ID: ${TELEGRAM_CHAT_ID:-}
SERVER_LOCATION: ${SERVER_LOCATION:-unknown}
```

---

## Agent Role Separation (MANDATORY)

**Opus** (Cowork orchestrator) = architect, reviewer, prompt writer.
**Sonnet** (subagents) = code writer, implementer.

Rules:
- Opus NEVER writes code directly. All code tasks are delegated to Sonnet agents
  via the Agent tool with `model: sonnet`.
- Opus reviews Sonnet's output, catches bugs, writes fix prompts if needed.
- Opus designs architecture, writes skills, creates prompts, manages pipeline.
- If Opus finds issues in Sonnet's code during review, it writes a NEW prompt
  for Sonnet to fix — does NOT edit files directly.
- Exception: trivial config edits (1-3 lines, YAML, .env, markdown status updates)
  can be done by Opus directly.

This separation ensures: best use of each model's strengths, token efficiency
(Sonnet is faster/cheaper for code), and quality (Opus catches what Sonnet misses).

---

## Agent Task Patterns

These patterns define how to structure requests for Claude Code agents.

**Discovery task:**
> "Scout the next 50 exchanges on CoinGecko, filter through pipeline"

Agent: runs CoinGecko API → filter → batches 20/msg → Telegram → waits for
`/approve` or `/reject`.

**Build task:**
> "Build a parser for ByBit and deploy it"

Agent: reads WS docs → determines spot/perp/both → asks about symbol format →
writes Go code → validates 5min → Telegram summary → waits for `/deploy bybit`
→ deploys to Tokyo + Frankfurt.

**Analysis task:**
> "Why did BTC/USDT spreads drop on Gate.io vs Binance yesterday?"

Cowork: queries DB with time filter → checks latency alerts → checks
quote_mismatch flag → generates summary in chat.

**Infrastructure task:**
> "Add Frankfurt server to Terraform and deploy identical stack"

Agent: edits main.tf → terraform plan → Telegram for approval → apply →
bootstrap → deploy. Frankfurt gets NO Telegram bot in docker-compose.

---

## Key Conventions

- Canonical pair format: `BTC/USDT:SPOT` (BASE/QUOTE:MARKET)
- Exchange slugs: lowercase, no spaces (`bybit`, `gate_io`, `mexc`)
- All timestamps: UTC
- Fees: basis points (1 bps = 0.01%)
- USD depth threshold: $50 (configurable in exchanges.yaml)
- Spread alert threshold: > 10 bps net after fees
- Internal latency alert: > 50ms (configurable)
- USDT ≈ USDC for detection, stored separately in DB
- Never compare SPOT against PERP spreads

---

## Deployment

### Tokyo (primary)
```bash
ssh -i ~/.ssh/arb-scout.pem ubuntu@<TOKYO_IP>
cd /opt/arb-system
git pull origin main
docker compose build <service>
docker compose up -d <service>
docker compose logs -f <service> --tail=50
```
Verify: `/status` and `/ping` in Telegram.

### Frankfurt (replica, no Telegram bot)
```bash
ssh -i ~/.ssh/arb-scout.pem ubuntu@<FRANKFURT_IP>
cd /opt/arb-system
git pull origin main
docker compose -f docker-compose.yml -f docker-compose.frankfurt.yml build <service>
docker compose -f docker-compose.yml -f docker-compose.frankfurt.yml up -d <service>
```
Frankfurt uses an override compose file that excludes the telegram-bot service.

### Deploy order (both servers)
Do NOT restart all services at once if DB is running.
1. Stop parsers
2. Rebuild changed services
3. Restart DB (only if schema changed)
4. Restart parsers last
5. Verify health via Redis / Telegram
