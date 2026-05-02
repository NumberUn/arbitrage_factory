# Researcher Memory

## Persistent facts
- Costs to budget for in any post-cost APR calc:
  - Taker fees: per venue, see `fills` table observed values.
  - Funding payments: see `funding_rates_live`.
  - Slippage: estimate from `orderbook_snapshots` depth at the
    intended notional ($1k / $10k / $50k tiers).
  - Gas (DEX only): observe from `dex-client` logs.
- Quality gate: never propose strategy on a venue with `quality_metrics`
  showing >1% inversion in last 24h or stale snapshots.

## Watch list
<!-- Active watch list. Format:
- pair/strategy: <name>
- venues: [...]
- thesis (1-line): <what>
- last seen attractive: YYYY-MM-DD
- decay status: active|decaying|gone
-->

## Recently rejected proposals (to avoid re-proposing)
<!-- Format: YYYY-MM-DD | <slug> | <verdict-source: risk|cfo|ceo> |
<reason> | <what would change my mind> -->

## Retired strategies (to avoid re-proposing without justification)
<!-- Mirror of strategies/retired/ — keep slugs + retire reason for
quick reference. -->

## External signals to watch
<!-- News, listing schedules, protocol upgrades that might create or
destroy opportunities. Format: source, signal, expected effect. -->

## Notes
