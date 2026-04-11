# Exchange Targets — Arb Scout Pipeline

## Status Legend

```
🔲 pending    — not yet processed
🔍 scouting   — agent currently working on it
✅ deployed   — parser live on server
⏳ validating — parser written, validation track running
⚠️  issues    — passed scout but has blocker (see Notes)
❌ rejected   — failed one or more pipeline stages
```

## Pipeline Stages (per exchange)

```
Stage 1: Reliability     → trust_score >= 6 OR no scam/hack > $1000, founded >= 1yr
Stage 2: API Capability  → WS orderbook + REST orderbook + order management
Stage 3: EU Access       → CZ/EU registration OK, no restrictions
Stage 4: Parser written  → exchange_<slug>.go created, registered in main.go
Stage 5: Validation      → 3-5 min track, WS vs HTTP delta < 0.01%
Stage 6: Deployed        → docker compose up -d on Tokyo + Frankfurt
```

---

## Category A — Native Stablecoin / USDN-Pattern
> These are the highest priority targets. Native stablecoin with redemption
> mechanism = predictable, recurring arb spread (the WAVES/USDN blueprint).
> When the stablecoin depegs below $1, buy on market, redeem via protocol at $1.

| # | Exchange/Protocol | Stablecoin | Peg | Arb Mechanism | Status | Notes |
|---|---|---|---|---|---|---|
| 1 | **Synthetix** | sUSD | USD | sUSD regularly trades $0.96-0.99. Redemption via protocol at $1 through debt burning. Highest-fidelity USDN analog. On Optimism + Base. | ⚠️ issues | DEX — requires on-chain client, not WS parser. Phase 2 work. |
| 2 | **Hyperliquid** | USDH | USD | Launched Sep 2025. USDH/USDC spot pair. Traded $1.001 on day 1 — peg not yet stable. Platform is perp DEX rank ~8 globally. | 🔲 pending | DEX, USDC collateral |
| 3 | **Aave** | GHO | USD | GHO historically $0.96-0.99. Stability Module redeems at $1. On-chain, verifiable. Active on Ethereum mainnet + Arbitrum. | 🔲 pending | DEX, needs on-chain client |
| 4 | **Kujira** | USK | USD | Liquidation-backed stablecoin on Cosmos. Same USDN pattern: USK depegs, liquidation bots arbitrage back. Small volume but clean mechanism. | 🔲 pending | Cosmos chain, non-EVM |
| 5 | **Neutrino / Waves** | XTN | USD | The original USDN, now rebranded XTN. Much smaller volume post-2022 collapse. Still has redemption mechanism. Known territory. | 🔲 pending | Very low liquidity now |
| 6 | **Frax Finance** | FRAX | USD | Semi-algorithmic, 0.997-1.002 range. Arbitrage via Curve pool + minting. High liquidity. | 🔲 pending | Widely distributed |
| 7 | **Liquity** | LUSD | USD | Hard floor at $1 via ETH redemption. Spike arb when LUSD > $1.00. One-directional but reliable. | 🔲 pending | ETH mainnet |
| 8 | **Curve Finance** | crvUSD | USD | crvUSD oscillates 0.995-1.005. High-frequency arb vs USDC on Curve. | 🔲 pending | On-chain |
| 9 | **Osmosis / Kujira** | USK/USDC | USD | USK on Osmosis DEX with regular small depegs. Cosmos ecosystem. | 🔲 pending | Cosmos |
| 10 | **Celo** | cUSD | USD | Native Celo stablecoin. Redemption via Mento protocol at $1 using CELO collateral. Active CEX listings on smaller exchanges. | 🔲 pending | Has CEX pairs |

---

## Category B — Regional Fiat-Pegged (Forex Isolation Pattern)
> Exchange-exclusive fiat pairs. Local fiat premium/discount vs global USDT price.
> Arb = buy cheap on local exchange in fiat, sell on Binance in USDT (or vice versa).
> Requires local fiat account or local banking access. Note: verify EU accessibility.

| # | Exchange | Stablecoin/Pair | Fiat | Arb Mechanism | Status | Notes |
|---|---|---|---|---|---|---|
| 11 | **Upbit** | KRW pairs | KRW | "Kimchi premium" — BTCKRW vs BTCUSDT. Historically 1-5% basis. Largest Korean exchange by volume. | 🔲 pending | Requires KRW bank account |
| 12 | **Bithumb** | KRW pairs | KRW | Same kimchi premium pattern. Second largest in Korea. | 🔲 pending | Requires KRW account |
| 13 | **Coinone** | KRW pairs | KRW | Third Korean exchange. Less volume = wider spreads. | 🔲 pending | Requires KRW account |
| 14 | **Tokocrypto** | BIDR | IDR | BIDR pegged to Indonesian Rupiah 1:1. Also on Binance. Forex arb when USD/IDR moves. | 🔲 pending | Indonesia, check EU reg |
| 15 | **Indodax** | IDRX | IDR | Largest Indonesian exchange. Own IDRX stablecoin. Low global liquidity = good basis. | 🔲 pending | Indonesia |
| 16 | **WazirX** | INR pairs | INR | Indian exchange, INR pairs vs USDT. Regulatory uncertainty post-2023. | 🔲 pending | Regulatory risk |
| 17 | **CoinDCX** | INR pairs | INR | Second largest India. INR premium/discount varies by RBI policy. | 🔲 pending | |
| 18 | **Bitso** | MXN pairs | MXN | Mexico + Argentina. MXN pairs often trade 1-3% off global price. | 🔲 pending | LATAM |
| 19 | **Mercado Bitcoin** | BRL pairs | BRL | Brazil's largest. BRL-USDT basis persistent. | 🔲 pending | Brazil |
| 20 | **Luno** | ZAR/MYR | ZAR/MYR | South Africa + Malaysia. ZAR pairs often 2-4% off global. | 🔲 pending | Africa/SE Asia |

---

## Category C — Mid-Tier CEX (rank 51-150, classic spatial arb)
> No native stablecoin, but pricing lags Binance/Bybit on small-cap pairs.
> Arb = buy cheap on lagging exchange, sell on liquid exchange.
> Focus on pairs with trust_score >= 5 and EU accessibility confirmed.

| # | Exchange | CoinGecko Trust | EU Access | Why Interesting | Status | Notes |
|---|---|---|---|---|---|---|
| 21 | **CoinEx** | 7/10 | ✅ Yes | Large altcoin listing. Prices lag Binance 0.5-2% on small caps. Founded 2017. | 🔲 pending | |
| 22 | **MEXC** | 8/10 | ✅ Yes | Massive new token listings. Huge spread on listing day (sometimes 5-20%). | ⏳ validating | Parser written, pending deploy |
| 23 | **Gate.io** | 9/10 | ✅ Yes | Early listings. GT token pairs. Large orderbook depth on altcoins. | 🔲 pending | Near top 10 |
| 24 | **Phemex** | 7/10 | ✅ Yes | Spot-perp basis trading. Funding rate arb. | 🔲 pending | |
| 25 | **BingX** | 7/10 | ✅ Yes | Copy-trading exchange. Price lags due to architecture. | 🔲 pending | |
| 26 | **Bitget** | 8/10 | ✅ Yes | Copy trading + futures. Spot-perp basis. Large user base. | 🔲 pending | |
| 27 | **Poloniex** | 6/10 | ✅ Yes | Older exchange, lower volume now = wider spreads on legacy pairs. | 🔲 pending | |
| 28 | **AscendEX** | 7/10 | ✅ Yes | Former BitMax. Early DeFi token listings. | 🔲 pending | |
| 29 | **BitMart** | 6/10 | ✅ Yes | Altcoin heavy. Low liquidity on many pairs = persistent spreads. | 🔲 pending | |
| 30 | **XT.COM** | 6/10 | ⚠️ Check | Lists tokens before Binance. Asian focus. | 🔲 pending | Verify EU |
| 31 | **LBank** | 6/10 | ⚠️ Check | Similar to XT.COM, early small-cap listings. | 🔲 pending | Verify EU |
| 32 | **Bitrue** | 6/10 | ✅ Yes | XRP ecosystem specialist. Dislocation on XRP-pairs. | 🔲 pending | |
| 33 | **Deepcoin** | 5/10 | ⚠️ Check | Newer exchange, wider spreads. | 🔲 pending | Low trust |
| 34 | **Tapbit** | 5/10 | ⚠️ Check | Emerging, many under-priced new tokens. | 🔲 pending | |
| 35 | **Toobit** | 5/10 | ⚠️ Check | Small volume = wide spreads. | 🔲 pending | |
| 36 | **Hotcoin** | 5/10 | ⚠️ Check | Asian market, niche listings. | 🔲 pending | |
| 37 | **DigiFinex** | 6/10 | ✅ Yes | Mid-size, EU registered. Good altcoin coverage. | 🔲 pending | |
| 38 | **LATOKEN** | 5/10 | ✅ Yes | IEO exchange. Huge spread on new token launches. | 🔲 pending | |
| 39 | **ProBit Global** | 6/10 | ✅ Yes | IEO listings. Low liquidity = good arb on listing day. | 🔲 pending | |
| 40 | **BigONE** | 6/10 | ⚠️ Check | Mid-size Asian exchange. | 🔲 pending | |
| 41 | **Coinstore** | 5/10 | ⚠️ Check | Emerging. Early listings. | 🔲 pending | |
| 42 | **P2B** | 5/10 | ✅ Yes | European exchange. Mid-size. | 🔲 pending | |
| 43 | **Nominex** | 5/10 | ✅ Yes | European focus. | 🔲 pending | |
| 44 | **Tidex** | 5/10 | ✅ Yes | European, Waves ecosystem history. | 🔲 pending | |
| 45 | **Giottus** | 5/10 | ❌ India | India-only. INR arb potential. | 🔲 pending | No EU |

---

## Category D — DEX with Native Stablecoin (on-chain, non-WS)
> These require on-chain clients (not WebSocket orderbook parsers).
> Lower priority for first deploy — different parser architecture needed.
> Include for completeness and future phases.

| # | Protocol | Stablecoin | Chain | Status | Notes |
|---|---|---|---|---|---|
| 46 | **dYdX v4** | USDC perps | Cosmos | 🔲 pending | Funding rate vs CEX |
| 47 | **Drift Protocol** | USDC perps | Solana | 🔲 pending | Funding rate arb |
| 48 | **Mango Markets** | USDC | Solana | 🔲 pending | Liquidation arb |
| 49 | **Injective** | IUSD | Injective | 🔲 pending | Native USD stablecoin |
| 50 | **Acala** | aUSD | Polkadot | 🔲 pending | Post-2022 rehab, low vol |

---

## Processing Order

Agent processes top-to-bottom within each category.
Category A first (highest arb potential), then C (fastest to deploy, WS-based),
then B (requires fiat access), then D (different architecture).

Before moving to next exchange, agent MUST:
1. Update status field in this file
2. Write result to `exchanges` table in DB
3. Send Telegram summary of completed exchange

## Current Position Tracker

```
Last completed: #1 Synthetix (⚠️ issues — DEX, Phase 2)
Currently processing: #22 MEXC (parser written, pending deploy)
Next up: #21 CoinEx
```
