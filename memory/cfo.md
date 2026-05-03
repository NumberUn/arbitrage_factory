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
None as of 2026-05-03 01:10 UTC. `strategies/proposed/` contains only `.gitkeep`.

## Data layer concerns

2026-05-03 01:10 UTC | `data_cache/` entire layer | first CFO run, blocked. `_meta.json.snapshotted_at = 2026-05-02T21:26:13Z`, age 224 min (~7.5× the 30-min threshold). `tables_ok: []`, `tables_failed: ["__probe__"]`, SSH timeout to wrong host (`3.115.49.195` vs correct `35.75.232.42` per T-145 result). Root cause is `scripts/snapshot_db.sh` `EC2_HOST` constant; fix is CTO-owned (`READY_146_*` not authored). CFO produced no balance snapshot, no P&L, no unit-economics, no aggregate KPI. No new inbox/ceo escalation — Risk + COO have already covered the root cause; CFO's status:red report serves as the fifth-role liveness datapoint. | OPEN | re-enable trigger: `_meta.json.snapshotted_at` advances past 21:26:13Z AND `tables_ok` lists all six expected tables AND `tables_failed` is empty AND all six JSON files exist on disk.

2026-05-03 07:19 UTC | `data_cache/` entire layer | second consecutive CFO blocked beat. `_meta.json` byte-identical to 01:10Z; snapshot age 593 min (~9h53m, ~19.8× threshold). T-146 queued at 04:28Z (~2h51m), edited 3× by architect (04:35/06:47/06:59), still unconsumed; T-147 queued 06:48Z, also unconsumed. Operator scheduled-task non-firing for ~10h (since 21:26:33Z May 2). Material new datapoint since 01:10Z: COO went yellow → red at 07:11Z on the documented `agents/coo.md` ">2h operator queue blocked" rubric (`inbox/ceo/2026-05-03-0711-coo-operator-queue-2h-breached.md`). Three human-channel notes now open and unanswered (2026-05-02 22:09 / 2026-05-03 04:26 / 2026-05-03 05:00). No new CFO escalation authored — the operator-pickup root cause is now covered seven ways across inbox/ceo/ and inbox/human/, and the original human-channel note remains unresolved (the trigger condition for a CFO escalation under the 01:10Z rule has not fired). | OPEN | re-enable trigger unchanged from 01:10Z entry.

## Notes

2026-05-03 01:10 UTC: First CFO run ever. Status red, blocked on stale `data_cache/`. Per-venue fee/funding baselines and reconciliation tolerances remain at defaults ($200 yellow / $1k red) — no fills data has ever been seen, so first calibration is deferred until the first healthy data-layer snapshot. Trigger conditions for next scheduled CFO run (06:00 UTC May 3): (a) data layer recovered → execute full Process A–F end-to-end and produce the first real CFO report; (b) otherwise → another status:red blocked beat with the same skeleton; do NOT add a new `inbox/ceo/` escalation unless the human-channel note from 2026-05-02 22:12 UTC has been resolved without the data layer recovering (would mean human took an action other than fixing the root cause — material new datapoint warranting CFO's own escalation).

2026-05-03 07:19 UTC: Second CFO run, status red, blocked on the same stale `data_cache/` outage. Path (b) from the 01:10Z trigger rule fired (data layer not recovered, no human action other than fixing the root cause). Per-venue fee/funding baselines and reconciliation tolerances unchanged ($200 yellow / $1k red); first calibration still deferred. Trigger conditions for next scheduled CFO run (12:00 UTC May 3, ~4h41m away): same A/B branches as 01:10Z. Promotion-rule note added: if the 12:00Z CFO run is the THIRD consecutive blocked beat AND none of the three open human-channel notes has been answered AND no operator pickup has occurred (blackout extends past 12:00Z, ~14h35m total), CFO should consider a fresh `inbox/human/` push framed as "financial-side primary KPI undefined for ~15h, capital reconciliation impossible for the third consecutive cycle" — NEW datapoint distinct from Risk's existing notes (operator-pickup framing) and COO's existing note (>2h queue rubric framing), specifically the financial-impact framing that none of the existing notes carry. Defer authoring to that future CFO run; do not pre-author.
