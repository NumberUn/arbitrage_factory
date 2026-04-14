# Arbitrage Factory — Autonomous System Plan

## Vision

Fully autonomous crypto spatial arbitrage infrastructure controlled exclusively
via chat (Cowork) and Telegram. No manual code editing, no terminal commands
from user. Agents handle discovery, implementation, deployment, and monitoring.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        YOU (User)                               │
│         Chat with Claude (Cowork) ←→ Telegram Alerts           │
└───────────────────┬─────────────────────────┬───────────────────┘
                    │                         │
         High-level tasks              Agent fallbacks
         & approvals                   & daily reports
                    │                         │
┌───────────────────▼─────────────────────────▼───────────────────┐
│                  COWORK (This Chat)                             │
│  - Task orchestration & planning                               │
│  - Skill context management (arbitrage/SKILL.md)               │
│  - Daily report analysis & visualization                       │
│  - Architectural decisions                                     │
│  - Spawning Claude Code agents for execution tasks             │
└───────────────────┬─────────────────────────────────────────────┘
                    │  spawns
        ┌───────────▼───────────┐
        │   CLAUDE CODE AGENTS  │
        │  (run on your machine  │
        │   or AWS via SSH)      │
        │                        │
        │  • Scout Agent         │
        │  • Parser Builder Agent│
        │  • Deploy Agent        │
        │  • Validator Agent     │
        └───────────┬────────────┘
                    │ SSH / AWS CLI / Docker
┌───────────────────▼─────────────────────────────────────────────┐
│              AWS INFRASTRUCTURE                                 │
│                                                                 │
│   Tokyo (ap-northeast-1)        Frankfurt (eu-central-1)       │
│   ┌─────────────────────┐       ┌─────────────────────┐        │
│   │  Go Parser(s)       │       │  Go Parser(s)        │        │
│   │  Analyzer (cron)    │       │  Analyzer (cron)     │        │
│   │  Telegram Bot       │       │  [no bot, mirrors]   │        │
│   │  TimescaleDB        │       │  TimescaleDB         │        │
│   │  Redis              │       │  Redis               │        │
│   └─────────────────────┘       └─────────────────────┘        │
└─────────────────────────────────────────────────────────────────┘
```

---

## Phase 1 — Exchange Scout Pipeline

### Goal
Automatically discover, filter, and evaluate exchanges from CoinMarketCap.
User only sees the final summary and gives approve/reject.

### Tools
- **Claude Code Scout Agent**: runs web research, CMC API queries, EU checks
- **Cowork**: orchestrates, stores results, generates reports
- **Telegram**: agent fallback questions, final approval prompts

### Pipeline Steps

```
CoinGecko API (/exchanges)
  → filter: trust_score >= 6, year_established <= (current_year - 1)
  → ~50-70 candidates (reliability pre-filtered by CoinGecko Trust Score)

CMC API (exchanges NOT on CoinGecko)
  → web search: "<exchange> hack OR scam OR exit"
  → only if clean → merge into candidate pool

Both paths:
        │
        ▼
┌───────────────────────────────┐
│  Stage 2: API Capability      │
│  • WS orderbook endpoint      │
│  • REST orderbook endpoint    │
│  • Order management API       │
│  • Spot / perp / both?        │
│  • Symbol naming format?      │
│  Source: exchange API docs    │
└──────────────┬────────────────┘
               │ ~20-40 pass
               ▼
┌───────────────────────────────┐
│  Stage 3: EU Accessibility    │
│  • CZ/EU registration OK      │
│  • No EU restrictions         │
│  Source: ToS, CoinGecko       │
│    country, CMC metadata      │
└──────────────┬────────────────┘
               │ ~15-30 pass
               ▼
        Telegram batch summary (20/msg) →
        User: /approve slug1 slug2 ... →
        status: 'scouted'
```

### Output per exchange (saved to DB `exchanges` table)
- All metadata fields populated including `supported_markets` (SPOT/PERP)
- `symbol_map` populated in exchanges.yaml
- `status: 'scouted'`
- Agent sends Telegram: exchange name, trust score, EU flag, WS endpoint,
  market types available, quote assets (USDT/USDC/both)

### Token efficiency
Scout agent batches 20 exchanges per Telegram message.
User reviews the list, replies `/approve bybit kraken gate_io` or
`/reject <slug>`.

---

## Phase 2 — Parser Builder Pipeline

### Goal
For each approved exchange, automatically write a Go WebSocket parser,
validate it, and deploy to AWS.

### Tools
- **Claude Code Parser Builder Agent**: writes Go code
- **Claude Code Validator Agent**: runs 3-5 min live track, compresses to stats
- **Claude Code Deploy Agent**: SSH + docker compose

### Steps per exchange

```
exchange approved (status: 'approved')
        │
        ▼
┌────────────────────────────────────┐
│  1. API Research                   │
│  • Read exchange WS docs           │
│  • Identify depth stream format    │
│  • Note timestamp field (or lack)  │
│  • Note subscription message fmt   │
└──────────────┬─────────────────────┘
               ▼
┌────────────────────────────────────┐
│  2. Write Parser                   │
│  • Create exchange_<slug>.go       │
│  • Follow Binance pattern          │
│  • Implement ExchangeParser iface  │
│  • Register in main.go factory     │
│  • Add to exchanges.yaml           │
└──────────────┬─────────────────────┘
               ▼
┌────────────────────────────────────┐
│  3. Validation Track (3-5 min)     │
│  • Connect to WS stream            │
│  • Collect snapshots               │
│  • Simultaneously: HTTP REST snap  │
│  • Compare WS vs HTTP (< 0.01%Δ)  │
│  • Measure: msg count, avg/min/max │
│    ping, reconnection events       │
│  • Compress to summary report      │
└──────────────┬─────────────────────┘
               │
        ┌──────▼──────────────────────┐
        │  Validation Summary to TG   │
        │  ✅ bybit WS validation:    │
        │  Updates: 847 in 5min       │
        │  Ping avg/min/max: 12/8/31ms│
        │  WS vs HTTP delta: 0.003%   │
        │  Reconnects: 0              │
        │  → /deploy bybit            │
        └──────┬──────────────────────┘
               │ user approves
               ▼
┌────────────────────────────────────┐
│  4. Deploy                         │
│  • Git commit parser file          │
│  • SSH to Tokyo server             │
│  • git pull + docker compose build │
│  • docker compose up -d parser     │
│  • Verify /status in Telegram      │
│  • Repeat for Frankfurt            │
└──────────────┬─────────────────────┘
               │
        status: 'active' in DB
```

### Validation Report Format (token-efficient)
```
Exchange: ByBit | BTC/USDT
Duration: 5min 02sec
WS Updates: 1,247 (4.1/sec)
Ping avg: 14ms | min: 8ms | max: 47ms
HTTP snapshot check: Δbid=0.002% Δask=0.001% ✅
Reconnections: 0 ✅
Latency alerts (>50ms): 2 (0.16%) ✅
```

---

## Phase 3 — Data Collection & Daily Analysis

### Goal
Continuous collection on both servers, nightly analysis, Telegram report.

### Current state (already implemented)
- ✅ TimescaleDB hypertable with 30-day retention
- ✅ EffectiveTOB ($50 depth VWAP) calculation
- ✅ Daily analyzer at 00:05 UTC
- ✅ Bidirectional spread detection after fees
- ✅ Telegram report with top opportunities

### Planned additions

**Spread visualization script** (standalone Python, no agent needed):
- Reads `arb_reports` and `orderbook_hourly` from DB
- Generates spread-over-time charts per exchange pair
- Outputs PNG to `/opt/arb-system/reports/YYYY-MM-DD/`
- Cron: runs after analyzer at 00:15 UTC
- Telegram: sends chart images with the daily report

**Frankfurt latency comparison:**
- Analyzer runs on both servers
- Tokyo report includes Frankfurt latency delta per exchange
- Helps identify which server gives better spreads for each exchange

---

## Phase 4 — Agent Orchestration Protocol

### CRITICAL PROCESS RULES

1. **Role separation**:
   - **Opus / Cowork** = architect, spec writer, orchestrator. Plans the work, writes specs, delegates to subagents. Does NOT write code directly.
   - **Sonnet subagents** = code writers. Receive specific file-level instructions, make changes, verify compilation.
   - **Claude Code** = executor on servers. SSH, docker, git. Runs only what Cowork instructs via a written prompt.

2. **All agent prompts must be in English.**

3. **Code change → Claude Code prompt rule (ALWAYS)**:
   After ANY code change in this session, Cowork ALWAYS finishes the task by producing a Claude Code deployment prompt. This prompt must include, in this order (unless the user explicitly instructs otherwise):
   - Step 1: `git pull` to sync latest
   - Step 2: Verify the expected changes are present (e.g. `grep -n "keyword" file.go`)
   - Step 3: `git add` + `git commit` with a descriptive message + `git push`
   - Step 4: Deploy on BOTH servers: `docker compose build --no-cache parser && docker compose up -d parser`
   - Step 5: Verify the container started and is logging correctly (`docker compose logs --tail=50 parser`)

   The prompt is saved as a `.md` file in the repo root (e.g. `DEPLOY_XYZ_PROMPT.md`) and shared with the user via a `computer://` link.

---

### How to give tasks (from Cowork chat)

**Pattern 1 — Discovery task:**
> "Scout the next 50 exchanges on CMC, filter through pipeline, give me the list"

Agent will: run pipeline, batch results, send Telegram summary, wait for your
`/approve` or `/reject` commands.

**Pattern 2 — Build task:**
> "Build a parser for ByBit and deploy it"

Agent will: research docs → write Go code → validate 5min → send TG summary →
wait for `/deploy bybit` → deploy to both servers.

**Pattern 3 — Analysis task:**
> "Why did BTC/USDT spreads drop on Gate.io vs Binance yesterday?"

Cowork will: query DB, analyze hourly data, check latency alerts, generate
chart, present findings in chat.

**Pattern 4 — Infrastructure task:**
> "Add Frankfurt server to Terraform and deploy identical stack"

Agent will: edit terraform/main.tf → plan → send TG for approval → apply →
bootstrap server → deploy stack.

### Agent decision escalation

When an agent cannot decide, it sends to Telegram:
```
🤖 Agent: parser-builder
Task: Build KuCoin parser
❓ Issue: KuCoin WS requires auth token for full depth stream.
   Public stream only gives top 5 levels (our min is $50 depth).
   Options:
   A) Use REST polling fallback (higher latency ~500ms)
   B) Skip KuCoin for now
   C) Implement auth flow (need API keys)
Reply: /agent-reply A|B|C
```

---

## Tools & Technologies Summary

| Layer              | Tool                    | Role                              |
|--------------------|-------------------------|-----------------------------------|
| Orchestration      | Cowork (this chat)      | Task planning, context, analysis  |
| Execution agents   | Claude Code             | Code writing, deployment, SSH     |
| Exchange discovery | CMC API + web search    | Scout pipeline                    |
| Parser language    | Go (custom, no CCXT)    | HFT-optimized WS parsers          |
| Time-series DB     | TimescaleDB             | Orderbook storage                 |
| State cache        | Redis                   | Health metrics                    |
| Analysis           | Python                  | Daily spread analysis             |
| Visualization      | Python matplotlib/plotly| Spread charts                     |
| Alerts & control   | Telegram Bot            | Agent fallback, user approvals    |
| Infrastructure     | AWS + Terraform         | Tokyo + Frankfurt servers         |
| Container runtime  | Docker Compose          | Service orchestration             |
| Skill context      | .claude/skills/arbitrage/SKILL.md | Claude memory layer  |

---

## Current Status

| Item                        | Status                    |
|-----------------------------|---------------------------|
| Tokyo server infra (TF)     | 📝 Code written, not applied |
| Frankfurt server            | 🔲 TODO                   |
| Binance Go parser           | 📝 Code written, not deployed |
| TimescaleDB schema          | 📝 SQL written, not applied |
| Daily analyzer              | 📝 Code written, not deployed |
| Telegram bot                | 📝 Code written, not deployed |
| Exchange scout pipeline     | 🔲 TODO                   |
| Parser builder agent        | 🔲 TODO                   |
| Validation track logic      | 🔲 TODO                   |
| Spread visualization script | 🔲 TODO                   |
| Pair naming / market types  | ✅ Defined in SKILL.md     |
| arbitrage/SKILL.md          | ✅ Done (v2 with pair naming, edge cases, token rules) |

---

## Immediate Next Steps

1. ~~**Test CMC vs CoinGecko API**~~ — ✅ Done. CoinGecko = primary
   (trust_score filter), CMC = secondary (extras not on CoinGecko).

2. **Deploy Tokyo via Terraform** — `terraform init && plan && apply`
   for ap-northeast-1. (Claude Code agent task)

3. **Add Frankfurt Terraform** — add `eu-central-1` module mirroring Tokyo,
   excluding Telegram bot. (Claude Code agent task)

4. **Update DB schema** — add `quote_asset`, `market_type` columns to
   orderbook_snapshots; add `supported_markets` to exchanges; add
   `quote_mismatch` to arb_reports. (Claude Code task)

5. **Update exchanges.yaml schema** — add `markets` and `symbol_map` per
   exchange as defined in SKILL.md. (Claude Code task)

6. **Build Scout Agent prompt** — define the Claude Code agent prompt that
   runs the CoinGecko + CMC dual pipeline. (Cowork task)

7. **Write validation track script** — Go or Python, connects WS + REST,
   collects 5min, outputs compressed 6-line stats. (Claude Code task)

8. **Wire Telegram approval commands** — add `/deploy`, `/reject`,
   `/agent-reply` handlers to bot.py. (Claude Code task)
