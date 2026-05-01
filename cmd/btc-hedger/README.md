# btc-hedger

Standing XBTUSD-short auto-hedger for BitMEX BTC collateral.

## What it does

BitMEX accounts hold XBt (BTC) collateral that drifts with BTC/USD price. The
funding-executor's Scenario E combo opens an XBTUSD short hedge sized only to
the position's notional — any wallet BTC beyond that (deposits, accumulated
funding paid in XBt) sits unhedged and exposes the account to direct BTC P&L.

This service runs an independent control loop that continuously maintains:

```
total_XBTUSD_short_notional ≈ BitMEX_wallet_BTC_USD_value
```

regardless of what funding-executor is doing. Both services place orders into
the same BitMEX account; BitMEX serializes order acceptance, so coordination at
the application layer is unnecessary.

## Operating model

Every `BTC_HEDGER_POLL_INTERVAL_SECONDS` (default 60s):

1. Read XBt sub-wallet equity (`marginBalance` from `/api/v1/user/margin?currency=XBt`).
2. Convert satoshi → BTC → USD via XBTUSD mark price.
3. Read XBTUSD position (`currentQty` from `/api/v1/position`); 1 contract = $1.
4. Compute `delta_usd = wallet_USD - |current_short_USD|`.
5. If `|delta| < BTC_HEDGER_THRESHOLD_USD` → skip.
6. If still in cooldown (`< BTC_HEDGER_COOLDOWN_SECONDS` since last order) → skip.
7. `delta > 0` → market SELL `delta` contracts (open more short).
   `delta < 0` → market BUY `|delta|` contracts with `ReduceOnly` (shrink short).
8. Round to the **nearest** XBTUSD lot ($100). If `|residual over-hedge| <
   |residual under-hedge|`, step into the lot; otherwise skip the tick.
   No per-tick USD cap — hedging closes risk, clipping leaves it open.
9. Telegram-notify per action (success, critical-skip).

## Environment variables

| Var                                        | Default | Notes                                         |
| ------------------------------------------ | ------- | --------------------------------------------- |
| `BITMEX_API_KEY`                           |         | Required for trading.                         |
| `BITMEX_API_SECRET`                        |         | Required for trading.                         |
| `BTC_HEDGER_THRESHOLD_USD`                 | `10`    | Skip ticks with `|delta| < threshold`.        |
| `BTC_HEDGER_COOLDOWN_SECONDS`              | `30`    | Min wall-clock between hedge orders.          |
| `BTC_HEDGER_POLL_INTERVAL_SECONDS`         | `60`    | Daemon loop interval.                         |
| `BTC_HEDGER_FUNDING_POLL_INTERVAL_SECONDS` | `60`    | XBTUSD funding-payment poll interval.         |
| `TELEGRAM_BOT_TOKEN`                       |         | If empty, telegram is disabled.               |
| `TELEGRAM_FUNDING_CHAT_ID`                 |         | Falls back to `TELEGRAM_TRADE_CHAT_ID` then `TELEGRAM_CHAT_ID`. |

The service emits a Telegram funding-event message on every XBTUSD funding
crystallization (BitMEX every 8h). On a fresh deploy the tracker seeds from
the latest payment without notifying, so historical funding does not flood
the chat.

## Safety guards (built in)

- **Long position:** if XBTUSD position is LONG, hedger refuses to act, sends
  CRITICAL telegram, and waits for operator. The hedger only ever opens shorts;
  a long means another actor (manual, bug) is in the account.
- **Tiny wallet:** if wallet equity USD < $20, skip. Not worth fee.
- **Runaway delta:** if `target/|current_short|` > 5× or < 1/5×, refuse to act in
  one tick. CRITICAL telegram, operator reviews. Catches bug scenarios.
- **API errors:** any single API call that errors → log warn, skip tick, retry
  next tick. Never crash.
- **Single-tick cap:** `MAX_SINGLE_TRADE_USD` ensures a runaway computation
  cannot dump a giant order in one shot.

## CLI

```
btc-hedger run                 # daemon
btc-hedger status              # one-shot diagnostic, no action
btc-hedger hedge --dry-run     # one-shot decision preview, no execution
```

## Verifying it's working

```
docker exec arb-btc-hedger /app/btc-hedger status
```

Expected output (example):

```
BitMEX wallet equity : $125.30 (0.001640 XBT @ $76400 mark)
XBTUSD position      : -125 contracts (notional=$-125.00 signed)
Current short USD    : $125.00
Target short USD     : $125.30
Delta (target-cur)   : $+0.30
Threshold            : $10.00   Cooldown: 30s   Cap: $200
```

`Delta` should be small (within threshold). If the daemon is healthy, the
service will converge to within `$10` after at most a few ticks.

## Manual override

To stop auto-hedging temporarily:

```
docker compose stop btc-hedger
```

Then close any XBTUSD position manually via the BitMEX UI or REST API. Restart
the service when ready — it will resync to wallet equity on next tick.
