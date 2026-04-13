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
BitMEX      | XBTUSD                | BTC/USD:PERP
BitMEX      | ETHUSD                | ETH/USD:PERP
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

```go
type ExchangeParser interface {
    BuildSubscribeMsg(pairs []string) ([]byte, error)
    ParseMessage(data []byte, pair string) (*RawOrderbook, error)
    GetWSURL() string
    GetPairSymbol(pair string) string
    GetMarketType() string   // "SPOT" | "PERP"
    BuildStreamURL(baseURL string, pairs []string) string
    BuildSymbolMap(pairs []string) map[string]string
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

### Hedging rule (CRITICAL for execution safety)

Spatial arbitrage requires **hedging**: when you buy on exchange A, you must
simultaneously sell on exchange B to lock in the spread. This imposes constraints
on which market type combinations are valid for comparison:

| Leg A | Leg B | Valid? | Reason |
|-------|-------|--------|--------|
| SPOT  | PERP  | ✅ Yes | Hedge spot with short perp (basis trade) |
| PERP  | PERP  | ✅ Yes | Hedge long perp A with short perp B |
| SPOT  | SPOT  | ❌ No  | Cannot short spot — no hedge available |

**Rule: at least one leg must be a futures/perp market** to enable hedging.
Two spot legs have no hedging mechanism — the trader holds directional risk.

This rule does NOT affect data collection (we still collect all SPOT orderbooks).
It applies at the **analyzer** stage when generating arb_reports: SPOT↔SPOT
pairs should be flagged as `hedgeable: false` and excluded from the main
opportunity report. They can be shown in a separate "unhedged opportunities"
section for information only.

**Future consideration:** Once fund transfer logic is implemented (deposits,
withdrawals between exchanges), pure SPOT↔SPOT becomes viable IF both exchanges
have existing inventory. But for now, flag and exclude.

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

**Latency measurement strategy per exchange:**

| Exchange | Stream | Timestamp in msg? | Strategy |
|----------|--------|-------------------|----------|
| Binance Spot | `@depth20@100ms` | ❌ No (only `lastUpdateId`, `bids`, `asks`) | Interval estimation: track inter-arrival vs 100ms push interval. Min observed interval − 100ms = lower-bound latency. |
| Binance Futures | `@depth20@100ms` | ✅ Yes (`T` = transaction time ms, `E` = event time ms) | Real: `ts_local − T` |
| MEXC Spot | `aggre.depth@100ms` | ✅ Yes (`sendtime` ms) | Real: `ts_local − sendtime` |
| MEXC Futures | `push.depth` | ✅ Yes (`ts` ms) | Real: `ts_local − ts` |
| dYdX v4 | `v4_orderbook` | ❌ No | DEX on Cosmos — no timestamps, only `message_id`. No estimation: `latency_us=0`. Rely on `ts_local` for cross-exchange comparison. |
| BitMEX | `orderBookL2_25` | ✅ Yes (`timestamp` ISO 8601) | Real: `ts_local − timestamp` |

**Interval estimation detail** (implemented in `latency.go`):
- Known push interval P (e.g. 100ms for Binance Spot)
- Measure rolling window of 20 inter-arrival intervals
- `latency_estimate = median(intervals) − P`  (robust to jitter; min-based was broken — returned 0 when jitter made some intervals < P)
- `jitter = stddev(intervals)` — high jitter = unstable connection
- In logs: `~est=Xms` prefix indicates estimated (not real) latency
- In DB: `latency_estimated=true` flag

**Microsecond precision** (all latency tracking uses µs internally):
- `latency_us BIGINT` — primary latency field, microsecond precision
- `latency_ms INT` — backward-compat field, `= latency_us / 1000`
- Both are written to DB on every snapshot
- For Binance Spot from Tokyo: ~200-800µs (shows as 0ms in latency_ms, but
  visible in latency_us)
- `IntervalLatencyTracker` stores intervals in µs, returns estimates in µs
- Exchanges without any timestamp (dYdX): `latency_us=0`, rely on `ts_local`
- Needs ~10 messages (~1 second) before first estimate is available

---

## Verified Exchange API Reference

> These formats are verified against official documentation by Cowork (which has
> web search access). Do NOT modify these without re-checking the docs.

### Binance Spot WebSocket

- Endpoint: `wss://stream.binance.com:9443/ws` (single) or `/stream?streams=...` (combined)
- Combined stream URL: `wss://stream.binance.com:9443/stream?streams=btcusdt@depth20@100ms/ethusdt@depth20@100ms`
- Partial book depth: `<symbol>@depth<levels>@<speed>` where levels=5|10|20, speed=100ms|1000ms
- Combined stream response: `{"stream":"btcusdt@depth20@100ms","data":{"lastUpdateId":...,"bids":[...],"asks":[...]}}`
- REST tickers: `GET https://api.binance.com/api/v3/ticker/24hr` → `[{"symbol":"BTCUSDT","quoteVolume":"123456.78",...}]`
- Symbol format: lowercase no-slash (`btcusdt`) in streams, uppercase no-slash (`BTCUSDT`) in REST
- **Timestamp: NONE in spot @depth20 stream** — payload is only `{"lastUpdateId":N,"bids":[...],"asks":[...]}`. Use interval estimation.
- Source: https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams

### Binance USD-M Futures WebSocket

- Endpoint: `wss://fstream.binance.com/ws` (single) or `/stream?streams=...` (combined)
- Partial book depth: `<symbol>@depth<levels>` (250ms default) or `@depth<levels>@100ms|@250ms|@500ms`
- **@100ms IS valid for futures** (previously incorrectly used @500ms)
- **Timestamp: PRESENT** — futures depth messages include `T` (transaction time ms) and `E` (event time ms). Use `T` for latency: `ts_local − T`.
- REST tickers: `GET https://fapi.binance.com/fapi/v1/ticker/24hr`
- Source: https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Partial-Book-Depth-Streams

### MEXC Spot WebSocket

- Endpoint: `wss://wbs-api.mexc.com/ws` (UPDATED: wbs.mexc.com deprecated Aug 2025)
- **Subscribe format (V3):** `{"method":"SUBSCRIPTION","params":["spot@public.aggre.depth.v3.api.pb@100ms@BTCUSDT"]}`
  - ⚠️ NOT `{"op":"sub","ch":"..."}` — that's the OLD format
  - aggre.depth uses `.api.pb` suffix (NOT `.api` — that's limit.depth)
- **⚠️ Data encoding: PROTOBUF (binary), NOT JSON** — the `.pb` suffix means Protocol Buffers
  - MEXC officially publishes proto schemas at https://github.com/mexcdevelop/websocket-proto
  - Our parser uses manual varint decoding (no protoc/codegen needed)
  - Wire format: PushDataV3ApiWrapper → channel(1), body(**313** for aggre.depth, oneof with high field numbers), symbol(3), sendTime(6)
  - Body = PublicAggreDepthsV3Api → repeated asks(1), repeated bids(2), eventtype(3), fromVersion(4), toVersion(5)
  - Each ask/bid = PriceQuantity → price(1:string), quantity(2:string)
  - Parser falls back to JSON for non-depth messages (subscription acks, pong responses)
  - Multiple channels in one message: `"params":["ch1","ch2",...]`
  - Channel order: speed@SYMBOL (NOT SYMBOL@levels)
- **Uses `aggre.depth` (incremental deltas) with 100ms push frequency**
  - Note: aggre.depth sends incremental updates, not full snapshots
  - For complete orderbook: need REST snapshot init + incremental apply (future TODO)
  - Current parser treats each update as standalone — adequate for TOB monitoring
- Speed options: 100ms or 10ms (we use 100ms)
- **Keepalive:** Must send `{"method":"PING"}` every 15 seconds. Server responds `{"msg":"PONG"}`.
  Without this, MEXC closes connection after 30 seconds (code 1005).
  Standard WebSocket ping frames are NOT sufficient — must use application-level JSON ping.
- Response format:
  ```json
  {"channel":"spot@public.aggre.depth.v3.api.pb@100ms@BTCUSDT",
   "publicincreasedepths":{"asksList":[{"price":"93180.18","quantity":"0.219"},...],
                           "bidsList":[...],"eventtype":"...","fromVersion":"...","toVersion":"..."},
   "symbol":"BTCUSDT","sendtime":1736411838730}
  ```
- Note: response key is `"publicincreasedepths"` for aggre.depth (NOT `"data"` or `"publiclimitdepths"`)
- Note: parser also checks `"data"` as fallback key for compatibility
- Note: timestamp key is `sendtime` (lowercase t), NOT `sendTime`
- REST tickers: `GET https://api.mexc.com/api/v3/ticker/24hr` → same format as Binance
- Rate limits: 30 subscriptions per connection
- Source: https://www.mexc.com/api-docs/spot-v3/websocket-market-streams

### MEXC Futures WebSocket

- Endpoint: `wss://contract.mexc.com/edge`
- Symbol format: `BTC_USDT` (underscore separator, uppercase)
- **Subscribe format:** Per-symbol subscription, NOT batch:
  `{"method":"sub.depth","param":{"symbol":"BTC_USDT"}}`
  - Each pair requires a separate subscription message
- Response format:
  ```json
  {"channel":"push.depth",
   "data":{"asks":[[6859.5, 3251, 1]], "bids":[[6859.0, 1000, 5]], "version":96801927},
   "symbol":"BTC_USDT","ts":1587442022003}
  ```
- Order level format: `[price, order_count, quantity]` — we use index 0 (price) and index 2 (qty)
- **Keepalive:** Send `{"method":"ping"}` every 15 seconds. Server responds `{"pong":"..."}`
- Depth update frequency: ~200ms incremental updates
- **Trading API status:** Futures trading via API was disabled July 2022, reopened March 31, 2026
  - REST endpoint for tickers: `GET https://contract.mexc.com/api/v1/contract/ticker`
  - Fees: maker 0.00%, taker 0.01% (among lowest in industry)
- MarketType: PERP (perpetual futures)

### dYdX v4 Perpetuals WebSocket

- Endpoint: `wss://indexer.dydx.trade/v4/ws`
- Symbol format: `BTC-USD` (dash separator, USD quote = USDC-settled)
- **Subscribe format:** Per-pair JSON messages:
  `{"type":"subscribe","channel":"v4_orderbook","id":"BTC-USD","batched":true}`
  - Each pair requires a separate subscription message (newline-delimited in BuildSubscribeMsg)
- Response types:
  1. `"subscribed"` — initial snapshot: `{"type":"subscribed","channel":"v4_orderbook","id":"BTC-USD","contents":{"bids":[{"price":"...","size":"..."}],"asks":[...]}}`
  2. `"channel_data"` — incremental: `{"type":"channel_data","channel":"v4_orderbook","id":"BTC-USD","contents":{"bids":[["price","qty"]],"asks":[...]}}`
  3. `"channel_batch_data"` — batched: `contents` is array, use last entry
- **Two different level formats:** subscribed uses `{"price":"...","size":"..."}` objects, channel_data uses `["price","qty"]` arrays
- **Keepalive:** Send `{"type":"ping"}` every 15 seconds. Server also sends WebSocket-level pings.
- REST tickers: `GET https://indexer.dydx.trade/v4/perpetualMarkets` → `{"markets":{"BTC-USD":{"ticker":"BTC-USD","volume24H":"123.45",...}}}`
- **Timestamp: NONE in WS messages** — no timestamp field in any response type
- Subscription limit: ~32 per connection
- MarketType: PERP only (no spot)
- QuoteAsset: USD (USDC-settled, but labeled USD)
- **exclude_top_n: 0** — we WANT top pairs (BTC, ETH) for dYdX since user has proven arbitrage experience there
- **STATEFUL parser** — dYdX sends DELTAS (not full snapshots). Parser maintains local book per symbol.
  - `"subscribed"` = full snapshot → clear and rebuild book
  - `"channel_data"` / `"channel_batch_data"` = incremental deltas → upsert by price, size="0" = delete
  - batch: apply ALL deltas sequentially, not just last
- `DYDXParser` struct holds `sync.Mutex`-protected `books map[string]*dydxBook` (price→size maps)
- Use `NewDYDXParser()` constructor (NOT `&DYDXParser{}` — maps need init)
- Parser: `exchange_dydx.go`, pair routing via `"id"` field in messages
- Source: https://dydx.trade/indexer/api

### BitMEX Perpetuals WebSocket

- Endpoint: `wss://ws.bitmex.com/realtime`
- Symbol format: `XBTUSD`, `ETHUSD` — **uses XBT instead of BTC**
  - `BTC/USD` → `XBTUSD`, `ETH/USD` → `ETHUSD`, `SOL/USD` → `SOLUSD`
  - USDT perps: `BTC/USDT` → `XBTUDT` (if applicable)
- **Subscribe format:** Single message with all symbols:
  `{"op":"subscribe","args":["orderBookL2_25:XBTUSD","orderBookL2_25:ETHUSD"]}`
- **STATEFUL parser** — BitMEX sends incremental updates, parser maintains local order book per symbol
- Response actions:
  - `"partial"` — full snapshot, rebuild entire book
  - `"insert"` — new level(s) added
  - `"update"` — level size changed (matched by `id` field)
  - `"delete"` — level(s) removed (matched by `id` field)
- Data format: `{"table":"orderBookL2_25","action":"...","data":[{"symbol":"XBTUSD","id":8799000200,"side":"Buy","price":45100.5,"size":500}]}`
- **Timestamp: PRESENT** — ISO 8601 in `"timestamp"` field, use for latency calculation
- **Keepalive:** Send plain text `"ping"` message. Server responds with `"pong"`.
- REST instruments: `GET https://www.bitmex.com/api/v1/instrument?columns=symbol,volume24h,turnover24h,state,typ&count=500`
  - Filter: `state == "Open"`, `typ in ["FFWCSX", "FFCCSX"]` (perpetual swaps)
  - FFWCSX = XBT-settled (inverse), FFCCSX = USDT-settled (linear)
- Update throttle: ~50ms per symbol
- MarketType: PERP only (no spot)
- QuoteAsset: USD (inverse perps) or USDT (linear perps)
- **exclude_top_n: 0** — we WANT top pairs for BitMEX (user has proven arbitrage experience there)
- Parser: `exchange_bitmex.go`, pair routing via `data[0].symbol` field
- `BitMEXParser` struct holds `sync.Mutex`-protected `books map[string]*bitmexBook` for stateful order book management
- Source: https://www.bitmex.com/app/wsAPI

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

## Unified Pair Selection (MANDATORY for exchanges with subscription limits)

Some exchanges limit the number of WebSocket subscriptions per connection.
Top-tier pairs (BTC, ETH, SOL, etc.) are heavily arbitraged by HFT bots and
rarely yield profit. The unified system solves this by **coordinating pair
selection across ALL exchanges simultaneously**, finding common profitable
pairs available on every exchange, and intelligently distributing them.

### Unified Pair Selection

At startup, `UnifiedPairSelector` coordinates pair selection across ALL exchanges:

1. **Phase 1 — Fetch**: Parallel REST calls to all exchanges for all market types
2. **Phase 2 — Intersect**: Find common pairs available on ALL exchanges (per market type)
   - Pair must pass `min_volume_usd` filter on EVERY exchange
   - **Quote normalization**: USD≡USDT≡USDC for intersection. `BTC/USDT` matches `BTC/USD`.
     Each exchange keeps its native format for subscriptions.
3. **Phase 3 — Select CORE**:
   - Sort common pairs by average volume across exchanges
   - Exclude top N using **minimum** `exclude_top_n` across all participants.
     If ANY exchange has `exclude_top_n: 0`, top pairs are INCLUDED in CORE.
     This ensures dYdX/BitMEX (which want BTC/ETH) get them via unified selection.
   - Shuffle remaining, pick `min(max_pairs)` across exchanges → CORE set
4. **Phase 4 — EXTRA pairs** (for exchanges with higher limits):
   - Priority 1: Cross-market candidates (same exchange, other market type) — enables spot↔perp arb on one exchange
   - Priority 2: Random volume-filtered pairs
5. **Phase 5 — Apply**: Set resolved pairs in config, mode="resolved"

Fallback: if unified selection fails, each exchange falls back to independent `PairSelector.SelectPairs()`.

### Config fields (per market in `exchanges.yaml`)

```yaml
markets:
  spot:
    ws_endpoint: "wss://..."
    pair_selection:
      mode: "dynamic"         # "dynamic" (unified selection at startup) | "static" (hardcoded pairs) | "resolved" (set by unified selector)
      max_pairs: 20           # max subscriptions for this market type
      exclude_top_n: 10       # skip top N pairs by 24h volume
      quote_filter: "USDT"    # only pairs quoted in this asset
      min_volume_usd: 50000   # skip dust pairs below this 24h volume
      # pairs: field is IGNORED when mode=dynamic or resolved
    pairs:                    # fallback: used when mode=static or unified selection fails
      - BTC/USDT
      - ETH/USDT
```

### Config modes

- `mode: dynamic` → unified selection at startup (or independent fallback if unified fails)
- `mode: static` → hardcoded pairs, no REST calls
- `mode: resolved` → internal state: pairs set by unified selector (never in YAML)

### Implementation files

**New file:** `parsers/go-parser/unified_pair_selector.go`

```go
// UnifiedPairSelector coordinates pair selection across ALL exchanges.
// Fetches market data from all exchanges in parallel, finds common pairs,
// and intelligently distributes them across exchanges.
type UnifiedPairSelector struct {
    exchanges []*ExchangeConfig
    logger    *log.Logger
}

// SelectPairs performs unified selection across all exchanges:
// Phase 1: Fetch all pairs from all exchanges
// Phase 2: Intersect to find common pairs (available on ALL exchanges)
// Phase 3: Select CORE pairs (common, sorted by avg volume, excluding top N)
// Phase 4: Fill EXTRA pairs per exchange (cross-market or random)
// Phase 5: Apply resolved pairs to config
func (usp *UnifiedPairSelector) SelectPairs() (ResolvedPairs, error)

// ResolvedPairs maps exchange → market type → selected pairs
type ResolvedPairs struct {
    CORE  map[string][]string // common pairs selected once
    EXTRA map[string]map[string][]string // exchange → market type → extra pairs
}
```

**Existing file (fallback):** `parsers/go-parser/pair_selector.go`

```go
// PairSelector performs independent pair selection for a single exchange.
// Used as fallback when unified selection fails.
type PairSelector struct {
    restURL     string
    parser      string   // "binance" | "mexc" — determines REST endpoint format
    quoteFilter string
    excludeTopN int
    maxPairs    int
    minVolume   float64
}

// SelectPairs fetches full pair list from exchange, sorts by 24h volume desc,
// excludes top N, filters by quote asset and min volume, then randomly picks
// maxPairs from the remaining pool.
func (ps *PairSelector) SelectPairs() ([]string, error)
```

**REST endpoints per exchange for pair/volume data:**

| Exchange | Endpoint | Volume field |
|----------|----------|-------------|
| Binance  | GET /api/v3/ticker/24hr | `quoteVolume` |
| MEXC     | GET /api/v3/ticker/24hr | `quoteVolume` |
| Bybit    | GET /v5/market/tickers?category=spot | `turnover24h` |
| OKX      | GET /api/v5/market/tickers?instType=SPOT | `volCcy24h` |
| Gate.io  | GET /api/v4/spot/tickers | `quote_volume` |
| KuCoin   | GET /api/v1/market/allTickers | `volValue` |
| HTX      | GET /market/tickers | `vol` (quote volume) |

**Flow at startup:**
1. If `pair_selection.mode == "dynamic"`:
   a. Run unified selection: fetch from all exchanges in parallel
   b. Intersect to find common pairs
   c. Select CORE set (sorted by avg volume, excluding top N, shuffled)
   d. Add EXTRA pairs per exchange (cross-market or random)
   e. Apply resolved pairs to all exchange configs
   f. Log selected pairs at INFO level
   g. Mark all configs as `mode="resolved"`
2. If unified selection fails → each exchange falls back independently:
   a. Call own REST API to get tickers with 24h volume
   b. Filter by `quote_filter` (e.g. only USDT pairs)
   c. Filter out pairs with volume < `min_volume_usd`
   d. Sort by volume descending
   e. Remove top `exclude_top_n` pairs
   f. From remaining pool, randomly select `max_pairs` pairs
   g. Log selected pairs at WARN level
3. Pair selection happens ONCE at startup (not re-shuffled during runtime)
4. Each restart = new selection (maximizes coverage over time)

**Symbol map generation:**
When pairs are selected, the `symbol_map` must be generated automatically.
Each parser already knows the exchange's symbol format (e.g. Binance:
`BTCUSDT` → `BTC/USDT`). Add a `BuildSymbolMap(pairs []string)
map[string]string` method to the ExchangeParser interface.

**Logging:**
```
INFO unified_pair_selector: Phase 1 fetching from 7 exchanges...
INFO unified_pair_selector: Phase 2 intersect: 250 common pairs (spot), 180 (perp)
INFO unified_pair_selector: Phase 3 CORE selected: 20 pairs for all exchanges
INFO unified_pair_selector: Phase 4 EXTRA selected: binance +5, mexc +3
INFO pair_selector selected 20 pairs for mexc/spot (excluded top 10, pool of 847) [fallback mode]
DEBUG pair_selector selected: [DOGE/USDT, AVAX/USDT, LINK/USDT, ...]
```

**Config in MarketConfig struct (types.go):**
```go
type PairSelectionConfig struct {
    Mode        string  `yaml:"mode"`         // "static" | "dynamic" | "resolved"
    MaxPairs    int     `yaml:"max_pairs"`
    ExcludeTopN int     `yaml:"exclude_top_n"`
    QuoteFilter string  `yaml:"quote_filter"`
    MinVolumeUSD float64 `yaml:"min_volume_usd"`
}

type MarketConfig struct {
    Pairs         []string             `yaml:"pairs"`
    WSEndpoint    string               `yaml:"ws_endpoint"`
    PairSelection *PairSelectionConfig `yaml:"pair_selection"` // nil = static mode
}
```

---

## Agent Role Separation (MANDATORY)

**Cowork/Opus** = architect, code author, API researcher, reviewer.
**Claude Code (local Mac)** = deployer, server operator, error reporter.

### Why this split

Cowork has web search access to read exchange API documentation, understands
the full system architecture, and can write code with verified API formats.
Claude Code has SSH access to production servers but NO access to exchange
docs — when it writes code, it guesses API formats and often gets them wrong.

### Rules

**Language rule:** ALL prompts for subagents (Sonnet agents, Claude Code) MUST be
written in English, regardless of the language the user communicates in. This avoids
meaning loss during language conversion. User-facing responses follow the user's language.

**Cowork/Opus responsibilities:**
- Research exchange API docs (WebSocket formats, REST endpoints, rate limits)
- Architect solutions, design interfaces, write specs
- Review errors returned by Claude Code and design fixes
- Update SKILL.md, create deployment prompts
- **DELEGATE all code writing to Sonnet subagents via Agent tool**
  - Opus writes the prompt with full spec (API format, struct names, function signatures)
  - Sonnet writes the actual code in the repo
  - Opus reviews the result
- **PARALLELIZE when possible**: if tasks are independent (e.g. spot parser +
  futures parser + config update), launch multiple Sonnet agents simultaneously
- **API documentation**: when exchange docs are unreachable via WebFetch (blocked
  domains), use WebSearch to find cached/mirrored content, GitHub issues, or
  third-party SDK source code that documents the actual API format. Always verify
  formats against multiple sources before writing specs.

**Claude Code responsibilities (deploy-only):**
- SSH to Tokyo/Frankfurt servers
- Run git pull, docker compose build, docker compose up
- Read logs, collect error output
- Return structured error reports back to user
- NEVER write or modify Go code, parser logic, or API integration code
- CAN make trivial fixes: typos, missing env vars, docker-compose tweaks

**Claude Code prompt format for deploy tasks:**
```
You are a DEPLOY AGENT. You do NOT write Go code or modify parser logic.
Your job: SSH to servers, deploy, collect errors, report back.

If build fails: return the FULL error output.
If runtime fails: return last 50 lines of docker logs.
Do NOT attempt to fix Go compilation errors — return them as-is.

[specific deploy instructions follow]
```

### Error feedback loop

1. Cowork writes code + creates deploy prompt
2. User runs Claude Code with deploy prompt
3. Claude Code deploys, hits error → returns error report
4. User pastes error to Cowork
5. Cowork fixes code → creates new deploy prompt
6. Repeat until green

This loop eliminates the problem of Claude Code guessing API formats.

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

## DEX Client (dex-client)

Separate binary from go-parser. Subscribes to on-chain AMM events via Ethereum
RPC, not WebSocket to an exchange.

**Architecture:** `SubscribeFilterLogs(WSS)` → Swap/Sync events → `CalcPrice` → DB

**Running locally:**
```bash
export OPTIMISM_RPC_WSS=wss://opt-mainnet.g.alchemy.com/v2/<key>
export OPTIMISM_RPC_URL=https://opt-mainnet.g.alchemy.com/v2/<key>
./scripts/local-run-dex.sh debug    # DRY_RUN, no DB/Redis needed
./scripts/local-run-dex.sh full     # writes to local DB (docker-compose.local)
```

**RPC Provider setup (env vars — never commit keys):**

| Provider | WSS endpoint | HTTPS endpoint |
|----------|-------------|----------------|
| Alchemy  | `wss://opt-mainnet.g.alchemy.com/v2/<key>` | `https://opt-mainnet.g.alchemy.com/v2/<key>` |
| Infura   | `wss://optimism-mainnet.infura.io/ws/v3/<key>` | `https://optimism-mainnet.infura.io/v3/<key>` |

**Why two URLs?** `OPTIMISM_RPC_WSS` is used for `SubscribeFilterLogs` (persistent
websocket, low message volume). `OPTIMISM_RPC_URL` is used for `HeaderByNumber`
calls (HTTPS, one call per block ≈ 0.5 req/s). Separating them avoids consuming
WSS rate limits with polling.

**Self-hosted node: NOT recommended** for t3.small. Optimism requires ~3TB SSD
+ 16GB RAM. Alchemy/Infura free tier (300M CU/mo) handles our ~1.3M req/mo easily.

**Config path:** Docker → `DEX_CONFIG_PATH` env → `../../configs/dex-exchanges.yaml`
(same fallback pattern as go-parser)

**DRY_RUN mode:** Set `DRY_RUN=true`. Skips DB/Redis, logs each DEX snapshot
to stdout. Requires only `OPTIMISM_RPC_WSS` or `OPTIMISM_RPC_URL`.

**On servers, add to .env:**
```
OPTIMISM_RPC_WSS=wss://opt-mainnet.g.alchemy.com/v2/<key>
OPTIMISM_RPC_URL=https://opt-mainnet.g.alchemy.com/v2/<key>
```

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

## Local Development (MANDATORY for new parsers)

Every new exchange parser MUST be validated locally before deploying to servers.
Local runs connect to real exchange WebSockets but store data in a local
TimescaleDB instance. This catches API format issues, compilation errors,
and subscription problems without burning server resources.

### Setup (one-time)

```bash
# Prerequisites: Docker Desktop + Go 1.21+ installed on Mac
cd ~/Documents/HFTLab/code/arbitrage_factory

# Start local DB + Redis (with exchange seed data)
docker compose -f docker-compose.local.yml up -d
```

### Run parser locally

```bash
./scripts/local-run.sh          # info log level
./scripts/local-run.sh debug    # debug log level (see all messages)
```

This runs the Go parser natively (no Docker), connected to local DB + Redis.
Config is loaded from `configs/exchanges.yaml` via relative path fallback.
Press Ctrl+C to stop.

### Verify data is flowing

```bash
# In a separate terminal:
docker compose -f docker-compose.local.yml exec postgres \
  psql -U arb -d arbdata -c "
    SELECT exchange_id, pair, COUNT(*) as cnt,
           AVG(latency_ms)::int as avg_lat
    FROM orderbook_snapshots
    WHERE ts_local > NOW() - INTERVAL '2 minutes'
    GROUP BY exchange_id, pair
    ORDER BY exchange_id, pair;"
```

### Lifecycle

1. **Cowork** writes new parser code + updates `exchanges.yaml`
2. **User** runs `./scripts/local-run.sh debug` on Mac
3. If errors → user pastes to Cowork → Cowork fixes → repeat
4. Once data flows locally → deploy to servers via Claude Code
5. On servers, only the proven Docker image is deployed

### Utility commands

```bash
./scripts/local-run.sh stop     # stop local DB + Redis
./scripts/local-run.sh reset    # nuke DB volume and start fresh
```

### Environment overrides

```bash
CONFIG_PATH=./my-test-config.yaml ./scripts/local-run.sh
TELEGRAM_BOT_TOKEN=xxx TELEGRAM_CHAT_ID=yyy ./scripts/local-run.sh  # test Telegram too
```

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
