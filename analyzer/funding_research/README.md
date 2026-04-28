# Funding-rate Edge Research (T-073)

Standalone research scripts to evaluate cross-exchange funding-rate arbitrage as
a candidate strategy. Pulls 90 days of historical funding from 8 perp venues,
computes pairwise spread stats after a fee model, and renders an HTML report.

This is **research only** — no live data collection, no integration with the
trader. Files live entirely under `analyzer/funding_research/` plus one new SQL
file at `infra/sql/004_funding_rates_historical.sql`.

## Files

| Path                                                | Purpose                              |
|-----------------------------------------------------|--------------------------------------|
| `infra/sql/004_funding_rates_historical.sql`        | TimescaleDB hypertable DDL           |
| `analyzer/funding_research/fetch.py`                | Pull funding history from 8 exchanges |
| `analyzer/funding_research/analyze.py`              | Compute stats, render HTML report     |
| `analyzer/funding_research/requirements.txt`        | Pinned Python deps                   |
| `analyzer/funding_research/output/`                 | HTML report output                   |

## Exchanges & symbols

Each exchange has its own perp ticker (mapping in `fetch.py: EXCHANGE_SYMBOLS`):

| Internal | Binance  | BitMEX | dYdX v4 | OKX             | Bybit    | Hyperliquid | Toobit          | BingX     |
|----------|----------|--------|---------|-----------------|----------|-------------|-----------------|-----------|
| BTC      | BTCUSDT  | XBTUSD | BTC-USD | BTC-USDT-SWAP   | BTCUSDT  | BTC         | BTC-SWAP-USDT   | BTC-USDT  |
| ETH      | ETHUSDT  | ETHUSD | ETH-USD | ETH-USDT-SWAP   | ETHUSDT  | ETH         | ETH-SWAP-USDT   | ETH-USDT  |
| SOL      | SOLUSDT  | SOLUSDT| SOL-USD | SOL-USDT-SWAP   | SOLUSDT  | SOL         | SOL-SWAP-USDT   | SOL-USDT  |

All endpoints verified by curl on 2026-04-28; see docstrings in `fetch.py` for
exact URLs and response shapes.

## Funding intervals

| Exchange     | Interval |
|--------------|----------|
| Binance USDM | 8h       |
| BitMEX       | 8h       |
| dYdX v4      | 1h       |
| OKX          | 8h       |
| Bybit        | 8h       |
| Hyperliquid  | 1h       |
| Toobit       | 8h       |
| BingX        | 8h       |

## How to run

### 1. Apply schema

```bash
psql "$DATABASE_URL" -f infra/sql/004_funding_rates_historical.sql
```

### 2. Install deps

```bash
pip install -r analyzer/funding_research/requirements.txt
```

### 3. Configure DB credentials

Either:

```bash
export DATABASE_URL="postgres://user:pw@host:5432/arb"
```

or:

```bash
export POSTGRES_HOST=...
export POSTGRES_PORT=5432
export POSTGRES_USER=...
export POSTGRES_PASSWORD=...
export POSTGRES_DB=arb
```

### 4. Fetch history (90 days, 8 exchanges, 3 symbols)

```bash
python3 analyzer/funding_research/fetch.py
```

Idempotent — re-running inserts only new rows (`ON CONFLICT DO NOTHING`).
Conservative pacing: ~250ms between requests, exponential backoff on 429/5xx.

Smoke-test with smaller scope first:

```bash
python3 analyzer/funding_research/fetch.py --days 1 --exchange binance --symbol BTC --dry-run
```

### 5. Analyze + render report

```bash
python3 analyzer/funding_research/analyze.py
```

Output: `analyzer/funding_research/output/funding_edge_analysis_<YYYY-MM-DD>.html`
— self-contained, inline images, viewable in any browser.

## Sign convention (verified)

A long position with `funding_rate > 0` PAYS funding; a short position with
`funding_rate > 0` RECEIVES funding.

Net per-period collected by `[long A, short B]` = `(-funding_A) + funding_B`.

Worked example from spec:

- Binance funding = +0.01% per 8h, Bybit funding = -0.01% per 8h.
- `[long Binance, short Bybit]` = `-0.01% + (-0.01%)` = -0.02% per 8h → BAD.
- `[long Bybit, short Binance]` = `-(-0.01%) + 0.01%` = +0.02% per 8h → GOOD.

## Fee-drag model

Conservative round-trip-amortized model:

- 4 taker fees × 5 bps = **20 bps** absolute round-trip
- Hold assumption: **30 days**
- Amortized fee drag = `20 bps / 30 × 365` = **243 bps APR** = **2.43%**

`net_apr_after_fees = mean_spread_apr - 0.0243`.

A combo qualifies as "edge present" if `net_apr_after_fees >= 15%` AND
`sample_days >= 30`.

## Caveats (also in the rendered HTML)

- 90 days is short; funding regimes shift with sentiment.
- 5 bps × 4 = 20 bps is a guess; real fees vary by venue and tier.
- Capital lockup (~2× notional) and stablecoin yield foregone aren't modeled.
- Liquidation risk: delta-neutral on paper, not in fast moves.
- Counterparty risk: smaller venues (Toobit, BingX, Hyperliquid) carry it.
- Net APR is backward-looking; live execution adds slippage and basis risk.
