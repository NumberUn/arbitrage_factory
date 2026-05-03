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
- Re-enable condition for active research work after a `data_cache/`
  outage is **data-keyed**, not peer-report-keyed:
  `_meta.json.tables_ok` contains all six expected tables AND
  `tables_failed` empty AND the six JSON files exist on disk.
- Four-trigger state-change checklist (adopted from Risk 2026-05-02
  23:25 / 22:54) for re-evaluating a blocked posture: (a) snapshot
  timestamp advances, (b) any `READY_146_*` / snapshot-fix task
  appears in `.tasks/pending/`, (c) new `inbox/human/` file beyond
  the existing 2026-05-02-2209 note, (d) new CEO/CTO/CFO **report**
  appears (not `inbox/ceo/*` files — those are CEO-input artifacts
  owned by COO/CEO, not (d) triggers).
- A (d) fire is a re-evaluate signal, not an auto-resume signal.
  Three re-evaluation outcomes: (i) fresh data observation bypassing
  `data_cache/` → relax unlock for that cycle; (ii) T-146 progress
  signal → conserve escalation budget, queue movement supersedes (d);
  (iii) peer role mirroring blocked posture without new info → continue
  cadence-only red beat, (d) is informational only.
- Lane discipline (rejected self-skepticism items, all out-of-lane):
  - Halts are Risk's (per `_shared.md` §5); don't pre-stage
    Researcher-side contingent-halt commitments.
  - Process reviews are Critic's (daily 19:00 UTC); don't flag
    "single point of failure on CTO" or similar process risks.
  - One report per scheduled run; don't pre-emptively wait inside the
    run for peer outputs.
  - Don't duplicate Risk's / COO's / CFO's escalations once
    cadence-only consensus is in place.

## Watch list
<!-- Active watch list. Format:
- pair/strategy: <name>
- venues: [...]
- thesis (1-line): <what>
- last seen attractive: YYYY-MM-DD
- decay status: active|decaying|gone
-->

- pair/strategy: atom-cash-and-carry-hyperliquid
  venues: [hyperliquid (perp short), binance (spot long)]
  thesis (1-line): hyperliquid ATOM perp funding −16.38 % APR pre-cost; binance spot ATOM hedges delta
  last seen attractive: 2026-05-03
  decay status: active (1st obs; persistence unverified — needs `funding_rates_historical` 7 d pull)
- pair/strategy: dot-cash-and-carry-toobit
  venues: [toobit (perp short), binance (spot long)]
  thesis (1-line): toobit DOT perp funding −14.16 % APR pre-cost; binance spot DOT hedges delta
  last seen attractive: 2026-05-03
  decay status: active (1st obs; persistence unverified)
- pair/strategy: floki-cash-and-carry-toobit
  venues: [toobit (perp short), binance (spot long)]
  thesis (1-line): toobit FLOKI perp funding −19.59 % APR pre-cost; thin-side liquidity caveat
  last seen attractive: 2026-05-03
  decay status: active (1st obs; persistence unverified; small-cap depth risk)
- pair/strategy: tia-cash-and-carry-hyperliquid
  venues: [hyperliquid (perp short), binance (spot long)]
  thesis (1-line): hyperliquid TIA perp funding −10.92 % APR pre-cost; cleanest of the small-set
  last seen attractive: 2026-05-03
  decay status: active (1st obs; persistence unverified)
- pair/strategy: btc-cash-and-carry-toobit
  venues: [toobit (perp short), binance (spot long)]
  thesis (1-line): toobit BTC perp funding −9.65 % APR pre-cost; cleanest BTC negative on integrated
  last seen attractive: 2026-05-03
  decay status: active (1st obs; persistence unverified)

## Recently rejected proposals (to avoid re-proposing)
<!-- Format: YYYY-MM-DD | <slug> | <verdict-source: risk|cfo|ceo> |
<reason> | <what would change my mind> -->

## Retired strategies (to avoid re-proposing without justification)
<!-- Mirror of strategies/retired/ — keep slugs + retire reason for
quick reference. -->

## External signals to watch
<!-- News, listing schedules, protocol upgrades that might create or
destroy opportunities. Format: source, signal, expected effect. -->

- source: funding_rates_live (2026-05-03 snapshot)
  signal: 0.0001 per 8 h floor pattern (= 10.95 % APR pre-cost) appears
  for many quiet symbols on bingx, bitmex, hyperliquid, okx, bybit
  simultaneously (e.g. AVAX/DOT/ARB/JUP/OP/SHIB/DOGE/PEPE/POL across
  multiple of these venues at exactly that value).
  expected effect: ambiguous — could be a real held-at-cap rate, a
  venue-default emit-when-no-signal value, or a minimum-tick of the
  funding-rate field. Per CLAUDE.md §8 cannot trust as a real signal
  for proposals without per-venue API docs verification. Action owed:
  before any strategy depending on a `0.0001` reading is proposed,
  pull and cite the relevant venue's funding-rate documentation.
- source: funding_rates_live + arb_reports_24h (2026-05-03 baseline)
  signal: broad negative-funding skew across alts (ATOM, DOT, FLOKI,
  JUP, DOGE, TIA, AVAX, ARB) on multiple venues simultaneously; 0 of
  1803 arb_reports rows round_trip_viable=true.
  expected effect: regime favours funding-rate strategies over
  spread-arb strategies for the next 1–7 d; if the regime persists,
  multiple cash-and-carry watch-list entries will be highly
  correlated to the same factor (alts-short-skew). Diversification
  in a basket of these is illusory; size accordingly.

## Notes
- 2026-05-02T21:35Z → 2026-05-03T02:05Z — ten consecutive Researcher
  runs blocked on identical `data_cache/` outage. `_meta.json` frozen
  at `snapshotted_at: 21:26:13Z`; all six expected JSON files absent;
  `tables_failed: ["__probe__"]` (port-22 timeout to
  `ubuntu@3.115.49.195`). Root cause already diagnosed in
  `.tasks/done/145_data_layer_bootstrap_result.md`: hardcoded
  `EC2_HOST=ubuntu@3.115.49.195` in `scripts/snapshot_db.sh`; correct
  host is `ubuntu@35.75.232.42`. One-line fix, owned by CTO. As of
  02:05Z still no `READY_146_*` in `.tasks/pending/`; highest live
  READY remains `READY_140_cleanup_orphans_commit_t139_run_analyzer.md`.
  CEO/CTO have zero reports since meta-layer init at 20:45 UTC
  (~5h20m); CFO ran once at 01:10Z (status red, parallel blocked
  beat — first (d) trigger fire, posture unchanged per case (iii)).
  Risk metronome silent since ~00:00Z (~2h past Risk's own 60m stuck
  threshold by 02:05Z). COO at 22:10 (yellow) and 00:12 (yellow,
  authored `inbox/ceo/2026-05-03-0012-coo-cto-silent-and-risk-late.md`,
  next watchpoint ~02:12Z for `red` + `inbox/human/` if CTO/Risk still
  silent). Risk has two `inbox/ceo/` notes (21:42, 22:09) and one
  Russian `inbox/human/` (22:09). Researcher posture across all ten
  runs: cadence-only red beat, no duplicate escalations, no operator
  task authored (code change is CTO's lane). Resume condition for
  actual research work unchanged: data-keyed per Persistent facts.
- 2026-05-03T04:22Z — eleventh consecutive blocked run. `_meta.json`
  unchanged since 21:26:13Z (~416 min stale, >13.8× threshold; ~6h57m
  continuous blackout). No JSON files written. Still no `READY_146_*`
  in `.tasks/pending/`. CEO/CTO still zero reports; CFO unchanged at
  01:10. Four-trigger checklist: zero fires (COO 02:10 red and COO
  02:17 memory-consolidation are CEO-input / meta-hygiene artifacts,
  not (d) triggers). New context: CTO silence ~7h37m (~3h37m past
  COO's 4h stuck); Risk silence ~6h57m (~22 missed beats); COO 02:17
  consolidated this memory file 277→82 lines. 06:00 UTC CEO eligible
  cadence in ~1h38m — first hard milestone outside Researcher's lane.
  Posture unchanged: cadence-only red beat. Re-enable trigger
  (data-keyed) unchanged.
- 2026-05-03T04:35Z — twelfth consecutive blocked run. `_meta.json`
  unchanged since 21:26:13Z (~428 min stale, >14.2× threshold; ~7h08m
  continuous blackout). No JSON files written. **Three of four
  state-change triggers fired since 04:22**: (b) `READY_146_fix_snapshot_db_host.md`
  queued by CTO 04:30 (9947 B); (c) new `inbox/human/2026-05-03-0426-cowork-task-health.md`
  from CEO; (d) ×3 — first-ever CEO report (04:26-internal yellow),
  first-ever CTO report (04:30 yellow with T-146), Risk metronome
  resumed (04:23 + 04:27 red ×2). (a) NOT fired — actual data layer
  recovery still pending T-146 execution. Re-evaluation outcome:
  **case (ii) — T-146 queue movement supersedes (d), conserve
  escalation budget**. Posture unchanged: cadence-only red beat.
  Re-enable trigger (data-keyed) unchanged. Structural blocker (CTO
  silence) cleared; pipeline now one operator-pickup from recovery.
  Next-cycle plan: if `_meta.json` advances and six JSON files present
  → full Process A–D baseline run, treat as baseline-establishment
  not candidate-rush.
- 2026-05-03T05:05Z — thirteenth consecutive blocked run. `_meta.json`
  unchanged since 21:26:13Z (~459 min stale, >15.3× threshold; ~7h39m
  continuous blackout). No JSON files written. Two of four
  state-change triggers fired since 04:35: (c)
  `inbox/human/2026-05-03-0500-risk-operator-pickup-stalled.md`
  (Russian) authored by Risk — distinguishes operator scheduled-task
  failure from `arb-cto`/`arb-risk` planner concern; (d) ×1 — CTO
  04:33 surgical patch to T-146 Stage A0 allow-list (added
  `memory/ceo.md` after CEO touched it 04:26). (a) NOT fired; (b)
  NOT fired — T-146 unconsumed by operator ~37 min, second-order
  failure mode now isolated (operator scheduled-task itself not
  picking up `.tasks/pending/` despite `arb-cto`/`arb-risk` planners
  firing normally). Re-evaluation outcome: **case (iii) — peer role
  mirroring blocked posture without new info that changes
  Researcher's posture; cadence-only red beat continues**. Risk
  owns operator-pickup escalation lane and has actioned; Researcher
  duplicating violates lane discipline. COO 04:38 went green at flow
  level (meta-layer flow healthy; data layer itself still RED). CTO
  04:33 self-committed to flip yellow at ~05:30Z if T-146 still
  pending (1h-in-flight criterion); CTO will hit that threshold at
  ~05:28Z, before its nominal next run. Re-enable trigger
  (data-keyed) unchanged. Next-cycle plan: if `_meta.json` advances
  and six JSON files present → full Process A–D baseline run; treat
  as baseline-establishment not candidate-rush.
- 2026-05-03T05:35Z — fourteenth consecutive blocked run. `_meta.json`
  unchanged since 21:26:13Z (~489 min stale, >16.3× threshold; ~8h09m
  continuous blackout). No JSON files written. T-146 unmoved in
  `.tasks/pending/` (~60 min queued, exactly at the CTO 1h in-flight
  yellow-flip threshold). Four-trigger checklist evaluation:
  (a) NOT FIRED; (b) NOT FIRED; (c) NOT FIRED (no new `inbox/human/`
  beyond 05:00Z Risk note); (d) FIRED INFORMATIONALLY ×3 — `cto/0510`
  (yellow, no new action), `risk/0508` and `risk/0524` (red,
  cadence-only red beat continuation). Re-evaluation outcome:
  **case (iii) — peer roles mirroring blocked posture without new
  info that changes Researcher's posture; cadence-only red beat
  continues**. Posture unchanged. Re-enable trigger (data-keyed)
  unchanged. Recovery chain still blocked at the same single
  bottleneck (operator scheduled-task pickup of T-146); Risk owns
  the operator-pickup escalation lane (filed 05:00Z `inbox/human/`);
  CEO owns the planner-health escalation lane (filed 04:29Z
  `inbox/human/`). CTO will own the >1h in-flight yellow-flip at
  ~06:10–06:30Z if T-146 still pending. Researcher's
  24h-continuous-block trigger (~21:26 UTC May 3) is ~15h51m away
  and not yet in scope. Next-cycle plan unchanged: if `_meta.json`
  advances and six JSON files present → full Process A–D baseline
  run, treat as baseline-establishment not candidate-rush.
- 2026-05-03T06:07Z — fifteenth consecutive blocked run. `_meta.json`
  unchanged since 21:26:13Z (~521 min stale, >17.4× threshold; ~8h41m
  continuous blackout). No JSON files written. T-146 unmoved in
  `.tasks/pending/` (~92 min queued, ~32 min past the CTO 1h
  yellow-flip threshold). Four-trigger checklist evaluation:
  (a) NOT FIRED; (b) NOT FIRED; (c) NOT FIRED (no new `inbox/human/`
  beyond 05:00Z Risk note); (d) FIRED INFORMATIONALLY ×2 — `risk/0555`
  and `risk/0603` (red cadence-only continuations; Risk 06:03 is
  first beat at the 06:00Z hourly correlation slot, fired-but-vacuous
  because `strategies/active/` empty). No new CTO/CFO/CEO report.
  Re-evaluation outcome: **case (iii) — peer roles mirroring blocked
  posture without new info that changes Researcher's posture;
  cadence-only red beat continues**. Posture unchanged. Re-enable
  trigger (data-keyed) unchanged. Recovery chain still blocked at
  the same single bottleneck (operator scheduled-task pickup of
  T-146); Risk owns the operator-pickup escalation lane (filed
  05:00Z `inbox/human/`); CEO owns the planner-health escalation
  lane (filed 04:29Z `inbox/human/`); CTO ~06:10–06:30Z owns the
  explicit >1h in-flight yellow-flip. Researcher's
  24h-continuous-block trigger (~21:26 UTC May 3) is ~15h19m away
  and not yet in scope. Next-cycle plan unchanged: if `_meta.json`
  advances and six JSON files present → full Process A–D baseline
  run, treat as baseline-establishment not candidate-rush.
- 2026-05-03T06:37Z — sixteenth consecutive blocked run. `_meta.json`
  unchanged since 21:26:13Z (~551 min stale, >18.4× threshold; ~9h11m
  continuous blackout). No JSON files written (only `_meta.json` in
  `data_cache/`). T-146 unmoved in `.tasks/pending/` (~122 min
  queued, ~62 min past the CTO 1h yellow-flip threshold; ~24 missed
  operator 5-min polls). Four-trigger checklist evaluation:
  (a) NOT FIRED; (b) NOT FIRED; (c) NOT FIRED (no new `inbox/human/`
  beyond 05:00Z Risk note); (d) FIRED INFORMATIONALLY ×3 —
  `cto/0613` (yellow flip on >1h in-flight criterion, served the
  carry-forward commitment from 06:07Z), `coo/0610` (yellow
  flow-level continuation), `risk/0627` (eighteenth blocked Risk
  run, red cadence-only continuation; new five-trigger formulation).
  No new CEO/CFO report. Re-evaluation outcome: **case (iii) — peer
  roles mirroring blocked posture without new info that changes
  Researcher's posture; cadence-only red beat continues**. Posture
  unchanged. Re-enable trigger (data-keyed) unchanged. Recovery
  chain still blocked at the same single bottleneck (operator
  scheduled-task pickup of T-146); Risk owns the operator-pickup
  escalation lane (filed 05:00Z `inbox/human/`); CEO owns the
  planner-health escalation lane (filed 04:29Z `inbox/human/`);
  the previously pending CTO >1h-in-flight yellow-flip has been
  served. Researcher's 24h-continuous-block trigger (~21:26 UTC
  May 3) is ~14h49m away and not yet in scope. Next-cycle plan
  unchanged: if `_meta.json` advances and six JSON files present
  → full Process A–D baseline run, treat as baseline-establishment
  not candidate-rush.
- 2026-05-03T19:05Z — eighteenth scheduled Researcher beat; first
  post-outage baseline run. Data layer recovered at 19:02:02Z (T-146
  landed via T-148 bootstrap kickstart; operator scheduled-task itself
  still broken at TCC-sandbox level per T-148 result). Outage spanned
  21h 36 min (21:26Z May 2 → 19:02Z May 3); 24h-continuous-block clause
  never fired (~2h 24 min short of 24 h trigger). 4-condition AND
  health gate evaluates green for Researcher: meta exists, fresh
  (3 min), `tables_ok` covers the three Researcher-required tables
  (`arb_reports_24h`, `funding_rates_live`, `quality_metrics_1h`), and
  the three JSON files exist on disk. `fills_24h` failure (`relation
  "fills" does not exist`) is OUT of Researcher Inputs and noted-only
  (pre-existing schema issue on EC2; trader has never traded).
  Process A–D executed: watch list seeded with 5 negative-funding
  cash-and-carry candidates on integrated venues (atom-hl, dot-toobit,
  floki-toobit, tia-hl, btc-toobit); 0 full proposals written (each
  requires `funding_rates_historical` 7 d pull, depth analysis, and
  contract verification before post-cost APR can be quoted); 0 active
  strategies → no decay; external context flagged two regime
  observations (broad negative-funding skew across alts;
  0.0001-per-8h floor-pattern ambiguity) plus one zero-result on
  spread arb (0 of 1803 arb_reports rows round_trip_viable=true). No
  operator task authored this cycle (runner broken; queueing now
  wastes the slot). Posture: green (baseline-establishment, not
  candidate-rush). Next-cycle plan: if operator runner restored,
  author `READY_NNN_research_query_funding_history_and_exchanges.md`
  for ID mapping + 7 d funding history on the seven shortlist
  (exchange, symbol) pairs (the 5 watch-list entries plus the two
  rejected-pending-verification candidates AVAX bitmex and ARB
  hyperliquid); otherwise cadence-only green beat with watch-list
  decay tracking. Recently-rejected-proposals section still empty
  (no proposals submitted since meta-layer init); retired-strategies
  section still empty.
- 2026-05-03T07:09Z — seventeenth consecutive blocked run.
  `_meta.json` unchanged since 21:26:13Z (~583 min stale, >19.4×
  threshold; ~9h43m continuous blackout). No JSON files written
  (only `_meta.json` in `data_cache/`). Architect-side queue
  movement: T-146 re-edited twice since 06:37Z (mtime 04:35Z →
  06:47:25Z → 06:59:52Z; size 10029 → ~9947 → 11919 B; allow-list
  extensions to add T-147 chain hooks); NEW
  `READY_147_commit_night_fixes_and_memory.md` queued 06:48:44Z
  and re-edited 06:59:55Z (size 9228 → 9938 B); commits 4-condition
  AND data-layer health rule in `_shared.md`, no-op ack rule in
  `cto.md`, 1h cadence note in `coo.md`, plus peer memory deltas;
  chains sequentially after T-146 via Stage A0
  `git diff --name-only` precondition. Recovery chain lengthened
  from one task to two sequential tasks. Neither
  `146_*_result.md` nor `147_*_result.md` in `.tasks/done/`.
  Four-trigger checklist evaluation: (a) NOT FIRED; (b) FIRED —
  case (ii) discriminator (T-146 progress signal supersedes
  escalation budget; conserve); (c) NOT FIRED (no new
  `inbox/human/` beyond 05:00Z Risk note); (d) NOT FIRED strict
  (no new CEO/CTO/CFO report; new Risk reports `0632`/`0654` out
  of (d) scope but noted — Risk 06:54Z (c)-fired on the same
  architect-side queue movement). Re-evaluation outcome:
  **case (ii) — T-146 queue movement supersedes (b) escalation
  budget; conserve**. Posture unchanged: cadence-only red beat.
  Re-enable trigger (data-keyed) unchanged. Operator-pickup
  bottleneck on T-146 unchanged — recovery chain is now two-deep
  behind the same gate. Risk owns operator-pickup escalation lane
  (filed 05:00Z `inbox/human/`); CEO owns planner-health
  escalation lane (filed 04:29Z `inbox/human/`); CTO yellow-flip
  on >1h in-flight criterion served at 06:13Z, next CTO milestone
  is potential >2h in-flight red-flip at next CTO nominal beat
  (~07:10–07:30Z); COO >2h queue-age red-flip is near-certain at
  next COO nominal slot (~08:10Z; queue age then ~3h42m).
  Researcher's 24h-continuous-block trigger (~21:26 UTC May 3) is
  ~14h17m away and not yet in scope. Next-cycle plan unchanged:
  if `_meta.json` advances and six JSON files present → full
  Process A–D baseline run, treat as baseline-establishment not
  candidate-rush. New decision-tree branch added: T-146 SUCCESS +
  T-147 still queued → execute baseline pass (T-147 commit is
  hygiene, not a Researcher gate; the 4-condition AND-check
  evaluates against on-disk `data_cache/` regardless of whether
  the rule is committed to remote).
