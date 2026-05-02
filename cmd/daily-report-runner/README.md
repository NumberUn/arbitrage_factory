# daily-report-runner

One-shot binary that produces the **daily** scout arbitrage report (T-088b).
Lives as its own Go module so it can be built and run independently of the
parser. Reads `orderbook_snapshots`, performs the full 1-second-bucket
aggregation across every cross-exchange pair combo, renders the same HTML
the parser used to render, and ships it to Telegram. Then it exits.

## Why a separate binary?

The daily aggregation is heavy: 24 h × 86 400 second-buckets × ~700 pair
combos. When it ran inside the parser, those queries fought the writer for
CPU / memory / WAL bandwidth and ~36 % of pair queries timed out (T-069).

The new model — "quarantine mode" — stops the parser + funding-scout for
the duration of the daily query, lets this binary run alone, then restarts
everything. Trader and funding-executor (live capital) stay up.

The orchestration script lives at `scripts/run_daily_quarantine.sh`.
The host crontab calls that script.

## SQL identity

The per-pair SQL in `daily.go` (`analyzeSpreadPair`) is a **byte-for-byte
copy** of the parser's daily-mode SQL in `parsers/go-parser/arb_analyzer.go`.
The semantics MUST stay identical — only the timeouts are bumped:

| Scope | Parser daily | Runner |
|---|---|---|
| Per-pair query | 120 s | **600 s** |
| Outer wall-clock | 90 m | **6 h** |

These are insurance budgets; on a quiet DB the real per-pair runtime should
be 5–30 s.

## Required environment variables

| Var | Notes |
| --- | --- |
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | All five required. |
| `TELEGRAM_BOT_TOKEN` | Optional — if missing the report is computed but not sent. |
| `TELEGRAM_REPORT_CHAT_ID` | Falls back to `TELEGRAM_TRADE_CHAT_ID`, then `TELEGRAM_CHAT_ID`. Daily reports go here, **not** to the funding chat. |
| `SERVER_LOCATION` | Optional. Cosmetic — appears in the report header. |

## Local build / test

```bash
cd cmd/daily-report-runner
go build ./...
go test ./... -count=1
```

## Docker build / run

The service is defined in the repo's `docker-compose.yml` under the
`daily-quarantine` profile, so `docker compose up` does **not** start it.
Manual one-shot invocation:

```bash
docker compose --profile daily-quarantine build daily-report-runner
docker compose run --rm daily-report-runner
```

## Host crontab installation

After deploy and a successful manual smoke test, the host operator (T-088a)
installs the entry below via `crontab -e`. Until that happens the daily
report will **not** run automatically.

```
0 0 * * * /home/ubuntu/arbitrage_factory/scripts/run_daily_quarantine.sh >> /var/log/daily-quarantine.log 2>&1
```

The quarantine script:
1. Sends a Telegram "STARTED" message.
2. `docker compose stop parser funding-scout` (writers/heavy readers).
3. Runs `docker compose run --rm daily-report-runner`.
4. Always `docker compose start parser funding-scout`, even on failure.
5. Sends Telegram "FINISHED" or "FAILED".

`arb-trader` (live capital) and `arb-funding-executor` (live positions) are
**never** touched by the orchestrator. `arb-analyzer` (lightweight reader)
is also left running.
