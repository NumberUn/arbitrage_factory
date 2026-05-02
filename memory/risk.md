# Risk Memory

## Persistent facts
- Yellow vs red severity ladder defined in `agents/risk.md` §F.
- Risk has unilateral halt authority — no CEO approval needed to stop.
- Risk does NOT compute P&L (CFO does); reads CFO's numbers.

## Active strategy limits (mirrored from strategies/active/)
<!-- Quick reference. Refresh whenever a new strategy is activated.
Format:
- slug: <name>
- capital cap: $X
- leverage cap: Nx
- drawdown trigger: -X%
- max correlation with other actives: 0.X
-->

## Halt history
<!-- Every halt issued. Format:
YYYY-MM-DD HH:MM | <strategy-slug> | <reason> | <READY_NNN file> |
<resolved: yes|no> -->

## Naked positions seen
<!-- Positions in `positions` table not matching any active strategy.
These should always be 0. If non-zero ever, log here with the
investigation outcome. -->

## Data quality concerns by venue
<!-- Format: venue, issue, first noticed, current status, trigger to
re-enable trading on it. -->

## Correlation matrix snapshots
<!-- Once-per-hour computed correlations. Keep last few snapshots so
trends are visible. -->

## Notes
