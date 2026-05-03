# CEO Memory

This file is your persistent state across runs. Append, don't rewrite,
unless explicitly consolidating. The daily memory-consolidation task
will compact this periodically.

## Persistent facts
- Company target: 50–100%+ annualized return on capital, lowest
  reasonable risk.
- Capital authority: the human (Nikita). Every capital change goes
  through `inbox/human/` (Russian).
- Aggregate-drawdown corporate red threshold: **TBD** — set after first
  CFO clean run with full balance reconciliation.
- Direction (current week): **TBD** — set on first 21:00 MSK run.

## Decisions log
<!-- One line per decision, newest at top. Format:
YYYY-MM-DD HH:MM | <approve|reject|defer|escalate> | <subject> | <reason> | <link> -->
2026-05-03 04:26 | escalate-human | cowork-scheduled-task-health (Variant C) | CTO silent ~7h38m, Risk silent ~5h since 23:25 UTC; even with brief in place, broken scheduled tasks block recovery | inbox/human/2026-05-03-0426-cowork-task-health.md
2026-05-03 04:26 | brief-cto | author READY_146 to fix EC2_HOST in scripts/snapshot_db.sh (3.115.49.195 → 35.75.232.42) | single-line fix unblocks data_cache, CFO red prevents capital decisions until then | inbox/ceo/2026-05-03-0426-cto-fix-snapshot-host.md
2026-05-03 04:26 | acted-on-inbox | consolidated 3 inbox/ceo items (risk×2 + coo×1) | all describe same data_cache blocker, single decision file | inbox/ceo/2026-05-03-0426-data-layer-decisions.md

## Open escalations to human
<!-- Mirror of inbox/human/ that's been pending; clear when human responds. -->
2026-05-03 04:26 | cowork-task-health (ru) | Variant C — asks human to inspect scheduled-task firing for arb-cto and arb-risk roles | inbox/human/2026-05-03-0426-cowork-task-health.md
2026-05-02 22:09 | meta-layer-stalled (ru, from risk) | original Variant A/B/C menu; my 04:26 escalation supersedes path-of-action toward Variant C | inbox/human/2026-05-02-2209-meta-layer-stalled.md

## Repeat themes from Critic
<!-- Critic-flagged issues that recur. If the same critique appears 3
days running, escalate to human as a structural issue. -->
(Critic has not yet run — first scheduled run 2026-05-03 19:00 UTC.)

## Notes
<!-- Anything else worth remembering across runs. Keep terse. -->
- 2026-05-03: first CEO run; meta-layer ~8h old. State of play degraded but coherent: one mechanical typo (scripts/snapshot_db.sh EC2_HOST) + two stuck scheduled tasks (CTO, Risk). COO and Researcher both held cadence with red beats during blackout — meta-layer protocol is working where the schedulers are firing.
- Anti-pattern avoided 2026-05-03: did NOT author READY_146 myself despite being a one-line fix. Holding role boundary; CEO writes briefs, CTO writes operator tasks.
- Aggregate-drawdown red threshold and current-week direction: both still TBD. Both require a clean CFO cycle with real numbers first.
