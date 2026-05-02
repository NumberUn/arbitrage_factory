# CFO Memory

## Persistent facts
- Reconciliation tolerance: $200 unexplained drift = yellow,
  $1k = red. Reconfigure based on capital scale (e.g. with $1M
  total capital, raise to $5k yellow / $25k red).
- P&L convention: net of fees, net of funding. Always.
- Balance source: `daily-report-runner` outputs primarily; if stale,
  request operator script via `inbox/ceo/` for CTO.

## Per-venue baselines
<!-- Format:
- venue: <name>
- maker/taker fees observed: X bps / Y bps
- funding cycle: 8h / 4h / continuous
- known oddities: <e.g. "Toobit reports orderId as number, not string">
-->

## Strategy P&L history
<!-- Format:
- strategy: <slug>
- since: YYYY-MM-DD (start)
- declared APR: X%
- realized APR (7d): Y%
- realized APR (30d): Z%
- last computed: YYYY-MM-DD
-->

## Reconciliation gaps history
<!-- Every time a gap >threshold appeared. Format:
YYYY-MM-DD | $X gap | resolved: <how|unresolved> -->

## Outstanding capital requests
<!-- Strategies waiting on CFO approval; expected approval next run. -->

## Notes
