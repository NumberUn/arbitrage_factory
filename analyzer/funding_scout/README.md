# Funding-rate Live Scout (T-078)

Polls current funding rates from 8 perp exchanges every 60 seconds, stores
them in TimescaleDB, and fires Telegram alerts when a tradeable spread shows
up on a watchlisted long/short combo.

This is the live counterpart to `analyzer/funding_research/` (which pulls
historical funding for offline edge analysis). The watchlist seeds from the
top combos found in T-073 + T-076 historical analysis.

## Files

| Path                                          | Purpose                                             |
|-----------------------------------------------|-----------------------------------------------------|
| `infra/sql/005_funding_rates_live.sql`        | TimescaleDB hypertable + 7-day retention policy    |
| `analyzer/funding_scout/main.py`              | 60s poll loop across 8 exchanges                   |
| `analyzer/funding_scout/alerter.py`           | Watchlist + Telegram alerter                       |
| `analyzer/funding_scout/Dockerfile`           | Python 3.11-slim image                             |
| `analyzer/funding_scout/requirements.txt`     | `requests`, `psycopg2-binary`                       |

The symbol universe (canonical → per-exchange tickers) lives in
`analyzer/funding_research/universe.py` and is imported, not duplicated.

## Endpoints (live, current funding)

All verified by curl on 2026-04-28; see docstrings in `main.py` for exact
URL + parsed fields.

| Exchange     | Endpoint                                                                    | Notes                                |
|--------------|-----------------------------------------------------------------------------|--------------------------------------|
| Binance USDM | `GET /fapi/v1/premiumIndex` (no symbol → all)                               | bulk; one HTTP call                  |
| BitMEX       | `GET /api/v1/instrument?symbol=<sym>`                                       | per-symbol; `fundingRate` field      |
| dYdX v4      | `GET /v4/perpetualMarkets`                                                  | bulk; `nextFundingRate` per market   |
| OKX          | `GET /api/v5/public/funding-rate?instId=<inst>`                             | per-symbol                           |
| Bybit        | `GET /v5/market/tickers?category=linear` (no symbol → all)                  | bulk; one HTTP call                  |
| Hyperliquid  | `POST /info {"type":"metaAndAssetCtxs"}`                                    | bulk; index by `meta.universe[].name`|
| Toobit       | `GET /api/v1/futures/fundingRate` (no symbol → all)                         | bulk; one HTTP call                  |
| BingX        | `GET /openApi/swap/v2/quote/premiumIndex?symbol=<sym>`                      | per-symbol                           |

Polling cadence: 60s, with per-exchange stagger (Hyperliquid second 0,
Binance second 5, BitMEX second 10, dYdX second 20, OKX second 30, Bybit
second 35, Toobit second 45, BingX second 50). Within an exchange's
per-symbol calls, 250 ms sleep between requests.

## Running locally

```bash
# 1. Apply the schema (once)
psql "$DATABASE_URL" -f infra/sql/005_funding_rates_live.sql

# 2. Install deps
pip install -r analyzer/funding_scout/requirements.txt

# 3. Configure DB + Telegram
export DATABASE_URL="postgres://user:pw@localhost:5432/arbdata"
export TELEGRAM_BOT_TOKEN=...
export TELEGRAM_CHAT_ID=...

# 4. Smoke test (single cycle, no DB writes, no alerts)
cd analyzer/funding_scout
python3 main.py --once --dry-run

# 5. Real run (loop, 60s cadence)
python3 main.py
```

## Watchlist

Hardcoded in `alerter.py`. Initial combos (top historical edge from T-076):

| Long          | Short   | Symbol | Label                       |
|---------------|---------|--------|-----------------------------|
| dydx          | bitmex  | ETH    | dydx-bitmex-eth             |
| hyperliquid   | bitmex  | POL    | hyperliquid-bitmex-pol      |
| hyperliquid   | bingx   | OP     | hyperliquid-bingx-op        |
| hyperliquid   | bingx   | POL    | hyperliquid-bingx-pol       |
| hyperliquid   | bingx   | SEI    | hyperliquid-bingx-sei       |

To customize: edit the `WATCHLIST` list in `alerter.py`.

## Alert rule

After each poll cycle, for every watchlist entry:

```
spread_apr = annualized(-funding_long, h_long) + annualized(funding_short, h_short)
```

Fire a Telegram alert iff:

- `spread_apr >= FUNDING_SCOUT_ALERT_THRESHOLD_APR` (default `0.30` = 30%)
- AND last alert for this label was > 4h ago (in-process cooldown)
- AND both legs were polled within the last 5 minutes

## Env vars

| Var                                  | Default | Purpose                                |
|--------------------------------------|---------|----------------------------------------|
| `DATABASE_URL`                       | —       | Postgres connection string             |
| `TELEGRAM_BOT_TOKEN`                 | —       | Telegram bot token                     |
| `TELEGRAM_CHAT_ID`                   | —       | Telegram chat for alerts               |
| `FUNDING_SCOUT_ALERT_THRESHOLD_APR`  | `0.30`  | Min annualized spread that triggers an alert |

## Caveats

- dYdX `nextFundingRate` is the upcoming-period rate (not the last realized);
  this is what's actionable but it can flip sign at the hourly boundary.
- Hyperliquid `funding` is also the upcoming-period rate.
- Cooldown is per-process; container restart can produce one duplicate alert
  per combo. Acceptable trade-off vs. running a Redis dependency.
- The service must NOT crash on a single bad exchange — failures are logged
  and the cycle continues with the remaining exchanges.
