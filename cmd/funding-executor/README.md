# funding-executor

Single-position funding-rate arbitrage executor (T-079 + T-080). Opens one
hedged perp position (long on one venue, short on another), monitors it every
30 seconds for margin / funding-flip / anomalous-funding / max-hold breaches,
and closes it cleanly. MVP supports the `dydx-bitmex-eth` combo only: long
ETH-USD on dYdX v4, short ETHUSD on BitMEX.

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
| `BITMEX_API_KEY`, `BITMEX_API_SECRET` | Required for any order placement. |
| `DYDX_ADDRESS` | dYdX v4 address (read-only operations). |
| `DYDX_SUBACCOUNT` | Optional, defaults to `0`. |
| `DYDX_RELAY_URL` | Local order-relay sidecar that signs Cosmos txs. Required for orders. |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_FUNDING_CHAT_ID` | Optional. Falls back to `TELEGRAM_TRADE_CHAT_ID`, then `TELEGRAM_CHAT_ID`. |

## CLI usage

All four subcommands point at the same binary. The `monitor` subcommand is the
container's default.

### `open <combo> --notional-usd=<N>`

```bash
docker exec arb-funding-executor \
    /app/funding-executor open dydx-bitmex-eth --notional-usd=500
```

Pre-flight checks: live funding rates and positions on both venues, sign-aware
spread APR, leg-size minimums. Refuses to open if `spread_apr <= 0`.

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

## Tier-1 close reasons

The monitor closes a position immediately on the first match of any of:

| Reason | Trigger |
| --- | --- |
| `margin_breach_long` | `margin_used / maintenance_margin > 0.80` on the long leg. |
| `margin_breach_short` | Same threshold on the short leg. |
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

See `infra/sql/006_funding_arb.sql`.

| Table | One row per | Stores |
| --- | --- | --- |
| `funding_arb_positions` | Position lifecycle | combo, status, leg sizes/prices, entry/exit fees, total funding collected, close reason, notes. |
| `funding_arb_funding_payments` | Observed crystallization on either leg | exchange, ts, rate, position size, signed amount in USD. |
| `funding_arb_health_snapshots` | Monitor tick (every 30s per holding position) | margin %, current funding rates, current spread APR, net P&L, alert flags JSON. |
