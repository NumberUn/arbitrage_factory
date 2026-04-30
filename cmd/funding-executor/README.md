# funding-executor

Single-position funding-rate arbitrage executor (T-079 + T-080 + **T-091**).
Opens a hedged perp position, monitors it every 30 seconds, and runs a tiered
margin state machine that warns / partial-closes / hard-stops as risk
escalates.

Two combos supported:

| Combo | Topology | Notes |
| --- | --- | --- |
| `dydx-bitmex-eth`   | 2-leg (long ETH-USD on dYdX, short ETHUSD on BitMEX) | Scenario C (smoke test). |
| `dydx-bitmex-eth-b` | 3-leg = above + short XBTUSDT on BitMEX (linear) hedging the BTC margin used by the ETHUSD short leg | Scenario B (production). |

The binary is its own Go module (`github.com/arb-system/funding-executor`) and
shares no code with `trader/`; this preserves trader's isolation while letting
both run independently.

## Quick start

Deploy alongside the rest of the stack:

```bash
docker compose up -d --build funding-executor
docker compose logs -f funding-executor
```

The default container command is `monitor` — the 30s daemon loop. Manual
open/close/status are issued via `docker exec`.

### Required environment variables

| Var | Notes |
| --- | --- |
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | All five are required. |
| `BITMEX_API_KEY`, `BITMEX_API_SECRET` | Required for any order placement. The same account must hold both XBt (BTC) collateral for the ETHUSD short leg and USDt collateral for the XBTUSDT hedge in Scenario B. If you maintain separate sub-accounts, set the keys for the account that has both currencies enabled. |
| `DYDX_ADDRESS` | dYdX v4 address (read-only operations). |
| `DYDX_SUBACCOUNT` | Optional, defaults to `0`. dYdX leverage is determined by collateral in this subaccount. |
| `DYDX_RELAY_URL` | Local order-relay sidecar that signs Cosmos txs. Required for orders. |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_FUNDING_CHAT_ID` | Optional. Falls back to `TELEGRAM_TRADE_CHAT_ID`, then `TELEGRAM_CHAT_ID`. |
| `FUNDING_ARB_MARGIN_*_PCT`, `FUNDING_ARB_RED_COUNTDOWN_MIN` | Optional tier-threshold overrides. See "Margin-tier framework" below for defaults. |

## CLI usage

All four subcommands point at the same binary. The `monitor` subcommand is the
container's default.

### `open <combo> --notional-usd=<N> [--leverage=N]`

```bash
# 2-leg (smoke test, 1× leverage):
docker exec arb-funding-executor \
    /app/funding-executor open dydx-bitmex-eth --notional-usd=500

# 3-leg Scenario B at 5× leverage ($50 capital × 5× = $250 notional per leg):
docker exec arb-funding-executor \
    /app/funding-executor open dydx-bitmex-eth-b --notional-usd=50 --leverage=5
```

`--leverage` is an integer in `[1, 6]` (default 1). The on-exchange notional
per leg = `--notional-usd × leverage`. Order base size = notional / mark price.
Values outside `[1, 6]` are rejected with `leverage out of range [1,6]`.

Pre-flight checks: live funding rates and positions on each leg, sign-aware
spread APR, leg-size minimums. Refuses to open if `spread_apr <= 0`. After
sizing succeeds, `SetLeverage` is invoked on every leg's venue:
- BitMEX: `POST /api/v1/position/leverage` per symbol.
- dYdX v4: no-op (leverage is a property of the cross-margin subaccount).

### `close <position_id> [--reason=<text>]`

```bash
docker exec arb-funding-executor \
    /app/funding-executor close 42 --reason=manual
```

Places opposing ReduceOnly market orders on both venues concurrently. On
asymmetric fill, engages the safety net (see below).

### `status`

```bash
docker exec arb-funding-executor /app/funding-executor status
```

Prints non-terminal positions: id, combo, legs, status, notional, total funding
collected so far.

### `monitor`

```bash
docker exec arb-funding-executor /app/funding-executor monitor
```

Runs the daemon loop. Production deployment runs this as the container's
default `CMD`.

## Margin-tier framework (T-091)

Each monitor tick (30s) computes `margin_pct = margin_used / maintenance_margin`
per leg, takes the worst across legs, and maps it to a tier:

| Tier | Range | Behaviour | Telegram |
| --- | --- | --- | --- |
| GREEN     | `< Yellow_pct`   | Silent. | None. |
| YELLOW    | `[Yellow, Orange)` | Info notification (5-min cooldown). | 🟡 |
| ORANGE    | `[Orange, Red)` | Urgent notification — recommend transfer NOW (2-min cooldown). | 🟠 |
| RED       | `[Red, HardStop)` | Critical alert + 30-min countdown. If margin doesn't drop below `RedRecover` by deadline → **partial close** (see below). | 🔴 |
| HARD STOP | `≥ HardStop` | Immediate **full close**, no countdown. | ⚫ |

**Default thresholds** (override per-env):

| Env var | Default |
| --- | --- |
| `FUNDING_ARB_MARGIN_YELLOW_PCT`     | `0.30` |
| `FUNDING_ARB_MARGIN_ORANGE_PCT`     | `0.45` |
| `FUNDING_ARB_MARGIN_RED_PCT`        | `0.60` |
| `FUNDING_ARB_MARGIN_HARDSTOP_PCT`   | `0.75` |
| `FUNDING_ARB_MARGIN_RED_RECOVER_PCT`| `0.50` |
| `FUNDING_ARB_RED_COUNTDOWN_MIN`     | `30`   |

### Partial close

When RED-countdown expires while still RED, the system reduces all legs by
50% of CURRENT size simultaneously (preserves delta-neutral). After 2 partial
closes (`partial_close_count == 2`) the next RED expiration triggers a FULL
close instead. Each partial close inserts a row in
`funding_arb_partial_closes`; each tier transition inserts a row in
`funding_arb_margin_events` (with `resolved_at` set when the position drops
below the tier).

If any leg's reduce-only order fails, partial close retries once. If retry
also fails, falls back to a full close on all legs to avoid leaving an
asymmetric residual.

## Legacy Tier-1 close reasons

In addition to the margin tier framework, these older triggers still close on
first match:

| Reason | Trigger |
| --- | --- |
| `funding_flip_short` | The last 3 consecutive recorded funding rates on the short exchange are all `<= 0`. |
| `anomalous_funding_<exchange>` | Current funding rate (absolute value) exceeds 10x the 30-day historical mean for that (exchange, symbol). |
| `max_hold_reached` | `NOW() - opened_at > 60 days`. |

If `funding_rates_historical` is empty for a venue, the anomalous check is
skipped (with a warning log) — never false-triggers.

## Manual override / kill procedure

1. **Pause the monitor:** `docker compose stop funding-executor`. Open
   positions remain open on both venues; nothing closes automatically.
2. **Force-close one position:**
   ```bash
   docker compose start funding-executor
   docker exec arb-funding-executor /app/funding-executor close <id> --reason=manual_kill
   ```
3. **Hard kill (ignore safety net):** if Postgres or both exchanges are down,
   close manually on each venue's web UI. Then update the row by hand:
   `UPDATE funding_arb_positions SET status='closed', close_reason='manual_kill', closed_at=NOW() WHERE id=<id>;`

## Telegram message examples (T-091)

```
🟡 Margin YELLOW — Position #N dydx-bitmex-eth-b (5× lev)
─────────────────
Long  dydx ETH-USD   : margin 32.4%
Short bitmex ETHUSD  : margin 18.2%
Short bitmex XBTUSDT : margin 12.5%
─────────────────
Stress on long leg. Consider transferring collateral if you expect further price move. No urgency yet.
```

```
🔴 Margin RED — Position #N dydx-bitmex-eth-b (5× lev)
─────────────────
Long  dydx ETH-USD   : margin 64.2%
Short bitmex ETHUSD  : margin 22.1%
Short bitmex XBTUSDT : margin 13.0%
─────────────────
COUNTDOWN: partial close at HH:MM UTC unless margin drops < 50%.
Partial close = 50% size reduction on ALL legs simultaneously.
Subsequent RED triggers will partial-close again (max 2 times) then full close.
```

```
✂ Partial close executed — Position #N (1/2)
─────────────────
Reduced size by 50% on all legs:
  Long  dydx ETH-USD   : closed 0.0625
  Short bitmex ETHUSD  : closed 0.0625
  Short bitmex XBTUSDT : closed 0.00165
Fees + slippage on this partial close: $0.40
Position remains OPEN with reduced size; funding stream continues at reduced size.
```

## Safety net behaviour

When two-leg execution produces an asymmetric fill (one leg succeeded, the
other did not), the executor places a ReduceOnly opposing market order on the
filled leg's venue to flatten the naked exposure, retrying once on failure.

| Outcome | Position status | `close_reason` |
| --- | --- | --- |
| Filled leg flattened OK on first or second attempt | `failed` (open path) | `naked_open_flattened` |
| Both flatten attempts failed | `failed` | `naked_open_unable_to_flatten` |
| One close-leg failed, safety net flattened it | `failed` (close path) | `naked_close_flattened` |
| Both flatten attempts failed during close | `failed` | `naked_close_unable_to_flatten` |

A `CRITICAL` Telegram alert is sent in every safety-net case. Position
`notes` field captures the full action trail for post-mortem.

## Database tables

See `infra/sql/006_funding_arb.sql` and `infra/sql/008_funding_arb_extended.sql`.

| Table | One row per | Stores |
| --- | --- | --- |
| `funding_arb_positions` | Position lifecycle | combo, status, leg sizes/prices, entry/exit fees, total funding collected, close reason, notes, `leverage`, `partial_close_count`, `combo_type`, `leg_hedge_*`. |
| `funding_arb_funding_payments` | Observed crystallization on either leg | exchange, ts, rate, position size, signed amount in USD. |
| `funding_arb_health_snapshots` | Monitor tick (every 30s per holding position) | margin %, current funding rates, current spread APR, net P&L, alert flags JSON. |
| `funding_arb_partial_closes` | Each partial close | position_id, ts, trigger_reason, margin_pct_before/after (JSONB), size_closed_pct, fees_usd. |
| `funding_arb_margin_events` | Margin tier transition (YELLOW/ORANGE/RED/HARD_STOP) | position_id, ts, severity, affected_leg, margin_pct, recommended_action, resolved_at. |

## BitMEX contract-type handling (T-091)

On startup, instrument metadata is fetched and cached per symbol via
`GET /api/v1/instrument?symbol=…`. Three contract types are handled:

- **Inverse** (e.g. `XBTUSD`): `1 contract = $1 USD` → `orderQty = round(size_base × price)`.
- **Quanto ETHUSD**: same `$1 USD` contract semantics; explicitly whitelisted because it is the BTC-collateralised short ETH perp used by Scenario B. Other quanto symbols (e.g. `SOLUSD`) are **rejected** with `quanto contract X not supported in funding-executor`.
- **Linear** (e.g. `XBTUSDT`): `orderQty = round(size_base × underlyingToPositionMultiplier / lotSize) × lotSize`. For XBTUSDT: `underlyingToPositionMultiplier = 1e6`, `lotSize = 100`. Minimum one lot.

`GetPosition` always reads `homeNotional` (signed, in base units) per the
T-088c fix — works uniformly across inverse, quanto and linear.
