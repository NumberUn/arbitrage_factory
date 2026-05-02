# CTO Memory

## Persistent facts
- Repo: `/Users/botnet/Documents/HFTLab/code/arbitrage_factory`
- Services: parser, dex-client, analyzer, funding-scout, funding-executor,
  trader, btc-hedger, daily-report-runner, telegram-bot.
- DB: TimescaleDB (Postgres 16). Hypertable `orderbook_snapshots`,
  cagg `orderbook_1min`. Other tables in `agents/_shared.md`.
- Operator task numbering: global, sequential. Always check highest
  before authoring.
- One deploy in flight at a time (CLAUDE.md §6.2).

## Architecture state
- Trader supports: deribit, bitmex, dydx, mexc, bingx, toobit,
  hyperliquid (perps).
- Parser supports: binance, mexc (spot); + perps via above.
- DEX: synthetix on Optimism via `dex-client`.
- No backtester. Strategy validation = paper-trade live feed +
  historical `orderbook_1min`.

## Known issues / debt
<!-- Each item: description, evidence (which report flagged it),
priority (high|med|low), proposed fix sketch. -->

## Subagent prompt patterns that worked
<!-- When a Sonnet prompt produced clean code, note the structure.
Reuse later. -->

## Subagent prompt patterns that failed
<!-- When Sonnet hallucinated or produced bad code, note why.
Avoid that pattern. -->

## Operator task templates
<!-- Reusable Stage A0 / Stage A1 git block, Stage B build/restart for
each service. Cite by filename of the canonical example task. -->

## Notes
