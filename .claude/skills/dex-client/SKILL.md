---
name: dex-client
description: >
  Architecture and conventions for the DEX on-chain price monitoring client.
  ALWAYS read this skill when working on: DEX parsers, on-chain clients,
  Synthetix sUSD, AMM pool monitoring, go-ethereum integration, RPC event
  subscriptions, or any task related to DeFi protocol price feeds.
  Also use when adding a new DEX protocol to the pipeline, modifying
  dex-client Go code, or debugging on-chain data collection.
  Read BEFORE arbitrage/SKILL.md — this extends the core system for DEX.
---

# DEX Client — On-Chain Price Monitoring Architecture

## Purpose

Separate Go service that monitors DEX/DeFi protocol prices via direct
RPC event subscriptions. Outputs the same `EffectiveTOB` data format as
the CEX WebSocket parser, writes to the same `orderbook_snapshots` table.
The analyzer treats DEX data identically to CEX data — enabling
cross-venue arbitrage detection (DEX price vs CEX price for the same asset).

## Key Difference from CEX Parser

| Aspect | CEX Parser | DEX Client |
|--------|-----------|------------|
| Data source | Exchange WebSocket | Ethereum/L2 RPC events |
| Orderbook | Full depth (20 levels) | Simulated from AMM pool state |
| Price model | Limit order book | AMM curve (x*y=k or concentrated) |
| Latency | 100ms updates | Block time (~2s Optimism, ~12s Ethereum) |
| Pair format | `BTC/USDT:SPOT` | `sUSD/USDC:DEX` |
| Market type | SPOT / PERP | DEX (new value) |
| Docker service | `parser` (shared binary) | `dex-client` (separate binary) |

## Architecture

```
dex-client (Go binary)
  ├── main.go            — service entrypoint, config, graceful shutdown
  ├── types.go           — DEX-specific types (PoolConfig, SwapEvent, etc.)
  ├── rpc.go             — Ethereum RPC connection (go-ethereum ethclient)
  ├── pool_monitor.go    — Generic AMM pool event subscription
  ├── price_calc.go      — AMM price calculation from reserves/swaps
  ├── protocol_synthetix.go  — Synthetix sUSD specific logic
  ├── protocol_<name>.go — Future protocols (Aave GHO, Hyperliquid, etc.)
  ├── writer.go          — Reuses same BatchWriter pattern as CEX parser
  └── Dockerfile
```

### Data Flow

```
RPC Event (Swap/Sync) → Parse Event → Calculate Price → Build RawOrderbook
  → CalcEffectiveTOB → BatchWriter → orderbook_snapshots table
```

For DEX, the "orderbook" is synthetic:
- **Bid price** = price at which you can SELL the stablecoin (swap sUSD → USDC)
- **Ask price** = price at which you can BUY the stablecoin (swap USDC → sUSD)
- **Depth** = available liquidity at that price level (from pool reserves)
- AMM slippage at $50 depth replaces the multi-level VWAP

## Supported Protocols (Current)

### #1 Synthetix sUSD (Optimism)

**Status**: Primary target. sUSD currently ~$0.81 (severe depeg since March 2025).

**Chain**: Optimism (Chain ID: 10)

**Key Contracts**:

| Contract | Address | Use |
|----------|---------|-----|
| sUSD Token | `0x8c6f28f2f1a3c87f0f938b96d27520d9751ec8d9` | ERC-20 token |
| Velodrome USDC/sUSD v2 | `0xbc26519f936a90e78fe2c9aa2a03cc208f041234` | Primary price venue (~$4.76M TVL) |
| Velodrome USDC/sUSD SlipStream | `0x3c01ec09d15d5450fc702dc4353b17cd2978d8a5` | Secondary (~$1.4M TVL) |
| Curve 3CRV/sUSD | `0x061b87122ed14b9526a813209c8a59a633257bab` | Tertiary ($553K TVL) |

**Events to Subscribe**:

1. **Velodrome Swap** (primary price source):
```solidity
event Swap(
    address indexed sender,
    address indexed to,
    uint256 amount0In,
    uint256 amount1In,
    uint256 amount0Out,
    uint256 amount1Out
)
```
Topic: `0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822`

2. **Velodrome Sync** (pool reserves update):
```solidity
event Sync(uint112 reserve0, uint112 reserve1)
```
Topic: `0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1`

3. **Curve TokenExchange** (secondary price):
```solidity
event TokenExchange(
    address indexed buyer,
    int128 sold_id,
    uint256 tokens_sold,
    int128 bought_id,
    uint256 tokens_bought
)
```

**Price Calculation from Swap Events**:
```
If amount0In > 0 and amount1Out > 0:
    # Selling USDC, buying sUSD → sUSD price = amount0In / amount1Out
If amount1In > 0 and amount0Out > 0:
    # Selling sUSD, buying USDC → sUSD price = amount0Out / amount1In
```
(Assumes token0=USDC, token1=sUSD — verify from pool contract)

**Price Calculation from Sync Events**:
```
reserve_ratio = reserve0_usdc / reserve1_susd
# For constant-product AMM: price = reserve0 / reserve1
# Adjusted for decimals (both USDC and sUSD are 18 decimals on Optimism,
# BUT USDC on some chains is 6 decimals — VERIFY)
```

**Arb Mechanism**:
- sUSD trades at $0.81 on Velodrome (DEX)
- sUSD should be $1.00 (peg target)
- Buy sUSD at $0.81 on DEX → wait for peg restoration → sell at $0.99+
- OR: buy sUSD on DEX → use in Synthetix protocol (where it's valued at $1)
- This is NOT instant redeem like USDN — it's a bet on peg restoration

**Depeg Behavior (Historical)**:
- Normal range: $0.96 - $1.02
- Typical depegs: 5-11 days duration, -6% to -11%
- Current crisis (March 2025+): -19%, 20+ days, structural issues (SIP-420)
- Triggers: debt pool imbalance, collateral devaluation, governance events

## Canonical Pair Format for DEX

```
sUSD/USDC:DEX      ← Synthetix sUSD on Optimism (Velodrome pool)
GHO/USDC:DEX       ← Aave GHO (future)
crvUSD/USDC:DEX    ← Curve crvUSD (future)
```

Market type `DEX` is new — add to valid values alongside SPOT/PERP.
The analyzer must support comparing `DEX` against `SPOT`:
- sUSD/USDC:DEX on Velodrome vs sUSD/USDT:SPOT on Binance/MEXC (if listed)

## Config Structure

In `configs/dex-exchanges.yaml` (separate from CEX config):

```yaml
rpc_provider: "alchemy"         # alchemy | infura | custom
rpc_url: "${OPTIMISM_RPC_URL}"  # from .env
chain_id: 10                    # Optimism

# Polling fallback interval (if WS subscription drops)
poll_interval_ms: 2000          # every 2 seconds (Optimism block time)

protocols:
  - slug: synthetix_susd
    name: "Synthetix sUSD"
    chain: optimism
    chain_id: 10
    stablecoin:
      symbol: sUSD
      address: "0x8c6f28f2f1a3c87f0f938b96d27520d9751ec8d9"
      decimals: 18
      peg_target: 1.00
      peg_currency: USD
    pools:
      - name: "Velodrome USDC/sUSD v2"
        address: "0xbc26519f936a90e78fe2c9aa2a03cc208f041234"
        type: "velodrome_v2"      # determines event parsing logic
        token0: USDC
        token1: sUSD
        token0_decimals: 6        # USDC has 6 decimals on Optimism
        token1_decimals: 18       # sUSD has 18 decimals
        priority: 1               # primary price source
      - name: "Curve 3CRV/sUSD"
        address: "0x061b87122ed14b9526a813209c8a59a633257bab"
        type: "curve_stable"
        token0: "3CRV"
        token1: sUSD
        priority: 2               # secondary, for cross-validation
    pairs:
      - sUSD/USDC
    market_type: DEX
    canonical_pair: "sUSD/USDC:DEX"
```

## DB Integration

The DEX client writes to the SAME `orderbook_snapshots` table:

```sql
INSERT INTO orderbook_snapshots (
    ts_local, ts_exchange, exchange_id, pair,
    bid_price, bid_qty, bid_depth_usd, bid_levels,
    ask_price, ask_qty, ask_depth_usd, ask_levels,
    latency_ms, internal_latency_us, latency_alert,
    quote_asset, market_type
) VALUES (
    NOW(),                           -- ts_local
    $block_timestamp,                -- ts_exchange = block time
    $exchange_id,                    -- from exchanges table
    'sUSD/USDC:DEX',                -- canonical pair
    $sell_price,                     -- bid = sell sUSD for USDC
    $pool_depth_susd,                -- available sUSD in pool
    $depth_usd,                      -- USD value of available depth
    1,                               -- single "level" for AMM
    $buy_price,                      -- ask = buy sUSD with USDC
    $pool_depth_usdc,                -- available USDC in pool
    $depth_usd,
    1,
    $block_latency_ms,               -- NOW() - block_timestamp
    $processing_us,
    FALSE,
    'USDC',                          -- quote asset
    'DEX'                            -- market type
);
```

The `exchanges` table needs a row per DEX protocol:
```sql
INSERT INTO exchanges (name, slug, type, launch_year, eu_accessible,
  reputation_score, taker_fee_bps, ws_orderbook_endpoint,
  rest_orderbook_endpoint, supported_markets, status)
VALUES ('Synthetix (Optimism)', 'synthetix_susd', 'DEX', 2020, true,
  4, 30, 'wss://opt-mainnet.g.alchemy.com/v2/...', -- WS RPC
  'https://opt-mainnet.g.alchemy.com/v2/...', '{DEX}', 'active');
```

## Docker Service

In `docker-compose.yml`:
```yaml
dex-client:
  build:
    context: ./parsers/dex-client
    dockerfile: Dockerfile
  container_name: arb-dex-client
  restart: unless-stopped
  depends_on:
    postgres:
      condition: service_healthy
    redis:
      condition: service_healthy
  environment:
    DATABASE_URL: "postgres://${POSTGRES_USER:-arb}:${POSTGRES_PASSWORD}@postgres:5432/${POSTGRES_DB:-arbdata}?sslmode=disable"
    REDIS_URL: "redis://redis:6379/0"
    OPTIMISM_RPC_URL: "${OPTIMISM_RPC_URL}"
    LOG_LEVEL: ${LOG_LEVEL:-info}
  volumes:
    - ./configs/dex-exchanges.yaml:/app/configs/dex-exchanges.yaml:ro
  deploy:
    resources:
      limits:
        memory: 128M
        cpus: "0.2"
```

## Adding a New DEX Protocol

1. Create `parsers/dex-client/protocol_<name>.go`
2. Implement `ProtocolParser` interface:
   ```go
   type ProtocolParser interface {
       GetPoolAddresses() []common.Address
       GetEventTopics() []common.Hash
       ParseSwapEvent(log types.Log) (*SwapData, error)
       ParseSyncEvent(log types.Log) (*SyncData, error)
       CalcPrice(event interface{}) (bidPrice, askPrice float64, err error)
       GetCanonicalPair() string
       GetMarketType() string
       GetQuoteAsset() string
   }
   ```
3. Add config entry in `dex-exchanges.yaml`
4. Register in `main.go` protocol factory
5. Insert exchange row in DB
6. Validate: watch events for 5 minutes, compare price against CoinGecko

## RPC Provider Setup

**Required**: Alchemy or Infura API key for Optimism.

```bash
# .env on server
OPTIMISM_RPC_URL=wss://opt-mainnet.g.alchemy.com/v2/<API_KEY>
# or HTTP fallback:
# OPTIMISM_RPC_URL=https://opt-mainnet.g.alchemy.com/v2/<API_KEY>
```

**Free tier limits (Alchemy)**:
- 3M compute units/month (free)
- ~100K eth_getLogs calls
- WS subscriptions included

For Synthetix monitoring on a 2-second polling interval, monthly usage:
- ~1.3M calls/month = within free tier

## Edge Cases

**Block reorgs**: Optimism reorgs are rare but possible. Use `SubscribeNewHead`
and only process events from finalized blocks (or accept 1-block lag).

**Pool with no swaps**: If a pool has no swaps for >10 minutes, fall back to
reserve-based pricing via `Sync` events. Log as INFO.

**Multiple pools**: When multiple pools exist for the same asset, use the
highest-priority (most liquid) pool as the primary price. Flag discrepancies
>0.5% between pools as `pool_divergence` in health metrics.

**Decimal mismatch**: USDC = 6 decimals, sUSD = 18 decimals. Always normalize
to float64 after dividing by 10^decimals. This is the #1 cause of bugs.

**Zero-address swaps**: Swaps from/to address(0) are mints/burns, not trades.
Skip these for price calculation.

**Gas price spikes**: During high-gas periods, small arb opportunities become
unprofitable. The analyzer should factor in estimated gas cost when evaluating
DEX-involved arb spreads.

## Token Efficiency

- Never log raw event data. Log only: block number, tx hash, price, volume
- Compress pool state to single line: `synthetix_susd | sUSD/USDC:DEX | bid=$0.812 ask=$0.815 | depth=$2.3M | block=12345678`
- Batch health reports same as CEX parser (30-second intervals)

## Relationship to Scout Pipeline

The scout-pipeline skill handles DEX differently:
- Stage 1 (Reliability): DEX with open-source contracts = auto-pass
- Stage 2 (API): Check for RPC endpoints + pool existence (not WS API docs)
- Stage 3 (EU): DEX = no registration needed, auto-pass
- Parser build: Create `protocol_<name>.go` instead of `exchange_<name>.go`
- Validation: 5 min event collection + compare against CoinGecko API price
- Deploy: `docker compose up -d dex-client` (separate service from parser)
