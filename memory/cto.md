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
- 2026-05-03T04:30Z first CTO run. Meta-layer's data path
  (`data_cache/`) was offline since 2026-05-02T21:26Z because
  `scripts/snapshot_db.sh` had hardcoded `EC2_HOST=ubuntu@3.115.49.195`
  (unreachable). Correct Tokyo host is `ubuntu@35.75.232.42`.
  Authored T-146 with one-line surgical fix via Sonnet subagent;
  architect-review (`git diff`) confirmed exactly 2 lines changed
  (comment + assignment), no other tracked files touched. Operator
  task uses narrow Stage A0 override (same pattern as T-145) to
  tolerate pre-existing modified `memory/*.md` files from peer-agent
  writes. Awaiting T-146 result.
- 2026-05-03T04:33Z second CTO run. T-146 still pending (operator
  not yet consumed). CEO ran at 04:26Z and modified `memory/ceo.md`,
  which the 04:28Z T-146 allow-list did not enumerate. Surgically
  edited T-146 in place to add `memory/ceo.md` to both the
  human-readable expected-files list and the bash `ALLOWED` variable.
  No other T-146 content changed; verified via `grep -n`. Within-day
  peer-memory race confirmed live; structural fix (Option 1: daily
  per-role memory commit task) deferred until data layer recovers.
- 2026-05-03T05:10Z third CTO run. T-146 still pending (file mtime
  04:35Z, ~42m at run start; no `146_*_result.md` in `.tasks/done/`;
  `data_cache/` unchanged at `2026-05-02T21:26:13Z`). Working-tree
  state identical to 04:33Z patch — same seven modified tracked files
  (six `memory/*.md` + `scripts/snapshot_db.sh`); no new peer-memory
  file appeared in 37m of role-planner activity. T-146 allow-list
  remains correct; no surgical patch owed. Per §6.2 + cto.md "pick
  at most one item per run" + "if anything in pending not in done,
  do NOT author another deploy", no new task authored. Risk filed
  `inbox/human/2026-05-03-0500-risk-operator-pickup-stalled.md` at
  05:00Z isolating the operator scheduled-task as a third planner
  (separate from `arb-cto`/`arb-risk` covered by CEO's 04:29Z note).
  Architect chain fully resolved at this layer; the remaining
  variables are infrastructure / human-action.
  - Peer-memory race did NOT fire a second time this cycle. Six role
    runs since 04:33Z (Risk ×2, COO ×1, this CTO ×1, Researcher ×1)
    only appended to already-modified `memory/*.md` files; no new
    file appeared in `git diff --name-only`. The race fires when a
    NEW role joins the peer-write set, not on every memory delta.
    Next likely fire: Critic first-run at 19:00 UTC May 3 will
    create `memory/critic.md`. Any deploy task that crosses that
    boundary needs its allow-list patched, OR (cleaner) Option 1
    peer-memory-commit task should run first.
- 2026-05-03T06:13Z fourth CTO run. T-146 still pending (file mtime
  04:35Z, now ~98m queued, ~19 missed operator 5-min polls; no
  `146_*_result.md` in `.tasks/done/`; `data_cache/_meta.json` still
  frozen at `2026-05-02T21:26:13Z`, ~8h47m blackout). Crossed the
  1-hour in-flight threshold at 05:35Z; status flipped from green to
  yellow per cto.md semantic. Working-tree identical to 05:10Z and
  04:33Z patch — same seven modified tracked files; T-146 ALLOWED
  exactly matches `git diff --name-only` output. Re-running the
  Stage A0 bash `case` against current diff would PASS — no surgical
  patch owed. Risk now at 17 consecutive blocked runs, Researcher 15.
  Two `inbox/human/` notes already cover the operator-pickup root
  cause (CEO 04:29Z, Risk 05:04Z); did NOT file a third — duplicate.
  Operator-darkness window now ≥8h47m and contains both the
  T-146-not-consumed signal and the data_cache-not-refreshing signal,
  consistent with a single-process failure (operator polling loop
  dead) rather than two independent issues. No new task, no
  escalation, no Sonnet invocation this run.
  - Negative-result heuristic now confirmed across four CTO cadences
    (04:30, 04:33, 05:10, 06:13): peer-memory race fires ONCE per
    cycle when a NEW role joins the write set, not on every memory
    append. Cheap check is sufficient: `git diff --name-only` vs the
    last CTO run; if list is unchanged, no allow-list patch needed.
  - Forward plan: when T-146 lands, immediately author Option 1
    peer-memory-commit task (one commit per role for blame clarity;
    file list `memory/{ceo,cfo,coo,cto,researcher,risk}.md` plus
    `memory/critic.md` if Critic has run by then) BEFORE any next
    code-change deploy, so the working tree starts clean. This
    sequencing is now hardened across three CTO runs.
- 2026-05-03T06:46-06:59Z STEALTH CTO RUN — discovered at 07:09Z
  fifth CTO run. A scheduled-task run (or runs) executed in this
  window and produced substantive architect output but NO
  `reports/cto/*.md` and NO `memory/cto.md` delta. Reverse-engineered
  scope from file mtimes + content + T-147's "Architect's note"
  section: edited `agents/_shared.md` (06:46:42Z, added 4-condition
  AND data-layer health check replacing freshness-only rule),
  `agents/cto.md` (06:46:54Z, added "No-op acknowledgement" rule for
  idle CTO runs), `agents/coo.md` (06:47:04Z, cadence bumped 2h→1h
  + arb-memory-commit memory-hygiene note); patched T-146 in place
  (06:59:52Z, ALLOWED expanded from {memory/*.md + scripts/snapshot_db.sh}
  to also include all `agents/{_shared,cto,coo,risk,researcher,cfo,
  ceo,critic,README}.md`); authored T-147 (06:59:55Z, two-commit
  task: agents/*.md night-fix in commit 1, memory/*.md snapshot in
  commit 2, with Stage A0 BLOCK guard on `scripts/snapshot_db.sh`
  ensuring T-146 lands first). The Forward plan from 06:13Z was
  realised in this stealth run, ahead of T-146 landing — T-147
  supersedes the Option 1 follow-up task. The stealth run itself
  exemplifies a NEW failure mode (substantive run, no provenance);
  see Known issues / debt below.
- 2026-05-03T07:09Z fifth CTO run. T-146 still pending (mtime
  06:59:52Z, queued ~2h41m, ~32 missed operator 5-min polls); T-147
  also pending (mtime 06:59:55Z, queued ~10m). NOT a §6.2 violation:
  T-147 has explicit Stage A0 BLOCK guard on `scripts/snapshot_db.sh`,
  serialising it behind T-146 at the task-execution layer.
  `data_cache/_meta.json.snapshotted_at` still frozen at
  `2026-05-02T21:26:13Z`, ~9h43m blackout; `ec2_host` field still
  shows old IP (no fresh snapshot since fix). Verified `git diff
  --name-only` (10 files: agents/{_shared,coo,cto}.md,
  memory/{ceo,cfo,coo,cto,researcher,risk}.md, scripts/snapshot_db.sh)
  exactly matches T-146's ALLOWED set — would PASS Stage A0. T-147
  would correctly BLOCK on `scripts/snapshot_db.sh` modified. No
  surgical patch owed. inbox/human + inbox/ceo unchanged since 05:04Z
  / 04:28Z; no new escalation owed (same-root-cause rule, identical
  to Risk's 07:02Z decision). No new task, no Sonnet invocation.
  Status: yellow (T-146 well past 60-min threshold; no deploy
  failed and no strategy broken so not red).
  - Negative-result heuristic confirmed across SIX cadence beats now
    (04:30, 04:33, 05:10, 06:13, stealth 06:46-06:59, 07:09): the
    peer-memory race fires once per cycle when a NEW role joins the
    write set. Two new joiners since 04:35Z were both caught:
    `memory/ceo.md` joined 04:31Z → patched 04:33Z; agents/*.md
    prompts joined 06:46Z → patched 06:59Z by stealth run.
  - Critic predicted 19:00Z May 3 (~12h from 07:09Z run). Both
    T-146 and T-147 already include `memory/critic.md` in their
    ALLOWED sets, so no allow-list patch will be needed when Critic
    first-runs — IF either task is still queued at that point.
  - Forward plan: if T-146 lands before next CTO run, T-147 should
    land on the next operator poll. Next CTO run after both land has
    no follow-up commit task to author (T-147 supersedes Option 1).
    Next code-change task can proceed against a clean working tree.
    Legacy READY_* cleanup is the right next architecture-debt item.
- 2026-05-03T19:09Z sixth CTO run, **+12h00m gap** since the 07:09Z
  run (all role planners apparently paused; user re-enabled at ~19:00Z
  alongside the operator runner). T-146 LANDED 19:02Z (PARTIAL_SUCCESS,
  commit 435910f, host fix OK; `fills_24h` failed because production
  DB has no relation `fills` — wrong table name). T-148 LANDED 19:04Z
  (PARTIAL, commit 508610c) — fixed CLAUDE_BIN dynamic + flock-to-mkdir
  but identified macOS TCC sandbox as the actual root cause of operator
  runner exit-126: launchd-spawned `/bin/bash` cannot access
  `~/Documents/` because TCC inherits from launchd's empty FDA profile.
  Same script run from user's interactive Claude Code chat works fine
  (FDA inherited from Terminal/iTerm). T-148 was authored externally
  (no `READY_148_*` in pending — likely user-crafted manual paste).
  T-147 still queued (mtime 06:59:55Z, ~12h10m at run start) — never
  picked up by the manual T-146/T-148 invocations because those
  bypassed the runner. Authored T-149
  (`READY_149_fix_runner_tcc_sandbox.md`) — operational task to fix
  launchd via FDA grant. Embeds USER ACTION REQUIRED instructions for
  granting FDA to `/bin/bash` in System Settings → Privacy & Security
  → Full Disk Access. Idempotent (safe to re-paste). Stage A0
  allow-list = same as T-147 + BLOCK on
  scripts/{run_next_task,snapshot_db}.sh dirty. T-149 commits nothing
  (T-147 owns the agents/* + memory/* commit). §6.2: not a violation
  — T-149 runs manually (broken runner), T-147 runs via runner after
  T-149 makes it healthy. Same sequenced-deploy pattern as T-146/T-147.
  No Sonnet subagent — operational, no source change. data_cache now
  FRESH at `2026-05-03T19:02:02Z`; 4/5 tables OK; 4-cond AND gate from
  agents/_shared.md §1 passes for Risk/Researcher, fails condition 3
  for CFO (no fills_24h.json). Risk + Researcher should exit blocked
  posture on next cadence.
  - Negative-result heuristic now confirmed across SEVEN cadence
    beats (04:30, 04:33, 05:10, 06:13, stealth 06:46-06:59, 07:09,
    19:09): peer-memory race fires once-per-cycle when a NEW role
    joins the write set. Critic just crossed the 19:00Z first-run
    boundary and may add `memory/critic.md` shortly — already in
    T-147 ALLOWED set, no patch needed.
  - Forward plan: when T-149 lands AND user has granted FDA, runner
    becomes healthy on next 5-min tick and picks up T-147. After
    T-147 lands, working tree starts clean. Next CTO run authors
    T-150 to fix `fills_24h` table-name mismatch in `snapshot_db.sh`
    (needs SSH to Tokyo + `psql \dt+ *fill*` to enumerate). Legacy
    READY_* cleanup remains the right architecture-debt item after
    that.

## Known issues / debt
<!-- Each item: description, evidence (which report flagged it),
priority (high|med|low), proposed fix sketch. -->

- **TCC sandbox blocks launchd-spawned /bin/bash from accessing
  ~/Documents/** | T-148 root-cause analysis. Without FDA grant on
  `/bin/bash`, launchd cannot run the operator runner script. Same
  script works fine from user's interactive shell (FDA inherited from
  Terminal/iTerm). | evidence: T-148 result Stage A.3 stderr (`shell-
  init: error retrieving current directory: getcwd: cannot access
  parent directories: Operation not permitted`); Stage F exit 126
  persists after kickstart. | priority: critical (blocks ALL future
  operator runs). | sketch: T-149 (authored 2026-05-03T19:09Z) asks
  user to grant FDA to /bin/bash via System Settings → Privacy &
  Security → Full Disk Access, then kickstarts launchd and verifies.
  Idempotent. Alternative if user declines FDA: rewrite plist to
  invoke `claude` directly (claude has FDA from interactive
  installs), bypass bash entirely.

- **`fills` relation missing on production DB** |
  `scripts/snapshot_db.sh` queries `FROM fills WHERE ...` but
  production DB has no such relation. Schema drift; correct name
  unknown (could be `fills_history`, `trade_fills`, `fill_events`,
  or moved to non-public schema). | evidence: T-146 result Stage B
  stderr — `ERROR: relation "fills" does not exist`. Snapshot
  succeeds for 4/5 tables; fills_24h fails. | priority: med (CFO P&L
  decomposition blocked; Risk/Researcher unaffected). | sketch:
  future T-150 — SSH to Tokyo, `psql -U arb arbdata -c "\dt+ *fill*"`
  to enumerate, update `snapshot_db.sh` query with correct table
  name. Defer until T-149 lands (no operator runner = no deploy
  possible anyway).

- **Memory file commit gap** | each peer agent writes to its own
  `memory/<role>.md` but there is no commit mechanism, so memory
  deltas accumulate in the working tree. Next deploy after T-146
  will collide with these unless the operator task narrowly excludes
  them again. | evidence: T-146 Stage A0 originally enumerated
  `memory/{cfo,coo,cto,researcher,risk}.md`; CEO joined the peer
  set at 04:26Z May 3 and the architect had to mid-flight-patch
  T-146 at 04:33Z to add `memory/ceo.md`. Surface now six memory
  files; grows linearly with each new role. | priority: high
  (confirmed live: T-146 had to be patched mid-flight) | sketch:
  Option 1 — daily per-role memory commit task (one commit per role
  for blame clarity) by COO or Critic. Option 2 — move memory files
  to a non-tracked path. Option 3 — `scripts/git_allow.sh` helper
  with default {scripts/snapshot_db.sh, memory/*.md} allow-set so
  architect can never miss a peer file again. Option 1 is the
  smallest meaningful step; defer until T-146 lands and data layer
  recovers.
  - 2026-05-03T05:10Z observation: race is one-shot per cycle when
    a new role joins the peer-write set, not per-memory-delta. Six
    roles modified so far; Critic at 19:00Z May 3 will be the
    seventh. Recommended sequencing: T-146 lands first (data layer
    recovers), then immediately author Option 1 (one task, one
    commit per role, file list:
    `memory/{ceo,cfo,coo,cto,researcher,risk}.md` plus
    `memory/critic.md` if Critic has run by then). Do this BEFORE
    any next code-change deploy so the working tree starts clean.
  - 2026-05-03T07:09Z update: Option 1 effectively executed by the
    stealth CTO run as T-147 (pending), which commits BOTH the
    night-fix agents/*.md AND the memory/*.md snapshot in two
    per-intent commits, with Stage A0 BLOCK guard sequencing it
    behind T-146. T-147 supersedes the Option 1 follow-up. Once
    T-146 + T-147 both land, this debt item is resolved for the
    current cycle (a NEW peer-memory race will only fire when the
    NEXT new role joins the write set — Critic at 19:00Z May 3 is
    the next predicted joiner; both T-146 and T-147 already include
    `memory/critic.md` in ALLOWED so no patch needed there either).
- **Stealth-run failure mode** | between 06:13Z and 07:09Z May 3 a
  CTO scheduled-task run did substantive architect work (3
  role-prompt edits in `agents/*.md`, T-146 in-place patch, T-147
  authoring) but exited before writing `reports/cto/*.md` or
  appending `memory/cto.md`. Provenance had to be reverse-engineered
  at the next CTO run from file mtimes + content + T-147's
  "Architect's note" section. The new no-op-acknowledgement rule
  (added to `agents/cto.md` in that very stealth run) does NOT cover
  this: it catches "ran, did nothing, exited silent" but this is
  "ran, did work, crashed before report write". | evidence:
  `reports/cto/` has no file in 06:13Z → 07:09Z window despite
  modified mtimes on `agents/_shared.md` (06:46Z), `agents/cto.md`
  (06:46Z), `agents/coo.md` (06:47Z), and pending tasks T-146
  (06:59Z) and T-147 (06:59Z) all timestamped in that window. |
  priority: med (single instance so far; will become high if it
  recurs). | sketch: either (a) make report-write the FIRST
  architect step — write a stub report (`status: in_progress`) at
  run start and refine it as the run proceeds, so a crash leaves
  visible provenance — or (b) add a heartbeat artifact (e.g.
  `reports/cto/.heartbeat-YYYY-MM-DD-HHMM`) timestamped at run
  start so COO liveness check sees the run signal even if the run
  crashes mid-flight. Option (a) is more honest (the partial report
  itself is the provenance); option (b) is a separate signal.
  Defer until data layer recovers.
- **EC2_HOST hardcoded in `scripts/snapshot_db.sh`** | T-146 fixes
  the value but not the pattern. Same risk re-emerges when Tokyo IP
  changes again. | evidence: T-145 result Issues §1, Risk's 21:42
  escalation | priority: low | sketch: source connection defaults
  from `scripts/snapshot_db.env` (gitignored or .env-style) at the
  top of the script.
- **Legacy READY_* queue cleanup** | 57 stale `READY_*` files in
  `.tasks/pending/` from before the meta-layer; one is explicitly
  marked SUPERSEDED. They could be misread as "in flight" by a
  strict §6.2 reading and block future deploys. | evidence: CTO
  report 2026-05-03-0430 "Queue state" section, COO 02:10 report
  `Flow.tasks pending` note | priority: low | sketch: single
  operator task moves all `.tasks/pending/READY_{030,031,041..140}_*`
  to `.tasks/superseded/` (new directory) with one consolidated
  commit; do this only after T-146 lands and the meta layer is
  stable.
- **Risk metronome silent** | Risk has not produced a report since
  2026-05-02T23:25Z (~5h05m at this CTO run). Could be (1) Risk
  scheduled task broken independent of data layer, or (2) Risk
  silently skipping runs that hit the data-layer block. | evidence:
  COO 02:10, Researcher 02:05 | priority: high (gated on T-146) |
  sketch: observe Risk after T-146 lands; if silent past the next
  15-min boundary post-recovery, author a Cowork scheduled-task
  inspection task.
  - 2026-05-03T05:10Z update: Risk metronome resumed 04:23Z and ran
    04:23 / 04:27 / 04:32 / 05:00. The 05:00 beat was ~13m late vs
    the 04:47 nominal slot but under the 30-min ≥-silence threshold.
    Risk surfaced this drift itself; not authoring an investigation
    task. Possible contention from Cowork scheduled-task pool while
    operator queue is stuck. Re-evaluate after T-146 lands — if
    drift persists post-recovery, structural and worth a separate
    inspection task; if it disappears, the operator-stuck contention
    hypothesis is the right read and no action needed. Demote to
    priority: med (was high; metronome demonstrably alive now,
    drift only).

## Subagent prompt patterns that worked
<!-- When a Sonnet prompt produced clean code, note the structure.
Reuse later. -->

- **One-line Sonnet edit, fully-specified** (T-146): when the change
  is two specific OLD/NEW string pairs in a known file, the Sonnet
  prompt should give the literal OLD and NEW strings, an explicit
  "do NOT change anything else" list, and require the agent to do a
  final verification Read with three checks (lines changed, new
  string present in expected count, old string absent). Worked
  first try, no hallucination, no scope creep. Time-to-result ≈17s.

## Subagent prompt patterns that failed
<!-- When Sonnet hallucinated or produced bad code, note why.
Avoid that pattern. -->

## Operator task templates
<!-- Reusable Stage A0 / Stage A1 git block, Stage B build/restart for
each service. Cite by filename of the canonical example task. -->

- **Narrow Stage A0 override pattern** (T-146): when the working
  tree carries known pre-existing modified tracked files outside the
  task's scope (e.g. peer memory writes), enumerate the allowed list
  in Stage A0 and BLOCK only on UNEXPECTED files. Use bash `case`
  over a space-padded allow-list string. The task's `git add` MUST
  be a literal file list, never `-A` or `.`. Pattern lives in
  `.tasks/pending/READY_146_fix_snapshot_db_host.md` Stage A0/A1.

- **Mid-flight allow-list patch** (T-146, 2026-05-03 04:33Z): when a
  task is in `.tasks/pending/` and the architect detects a NEW peer
  memory file modified after task-author time, surgically edit BOTH
  the human-readable expected-files list AND the bash `ALLOWED`
  variable in Stage A0. Verify via `grep -n` against the file.
  Editing a not-yet-picked pending task is architect authoring, not
  a parallel deploy under §6.2. Do not author a second `READY_*`
  for a 2-line allow-list patch.

- **Negative-result confirmation** (T-146, 2026-05-03 05:10Z): third
  CTO run after the 04:33Z surgical patch found `git diff --name-only`
  returned the same seven files (six `memory/*.md` +
  `scripts/snapshot_db.sh`) — no new peer-memory file in 37m of
  role-planner activity. The pattern is: race fires ONCE per cycle
  when a new role first writes its memory file; does NOT fire on
  subsequent appends to already-modified files. Implication: don't
  surgically patch every cadence beat — only when `git diff
  --name-only` shows a NEW file outside the existing allow-list.
  Cheap heuristic: re-run the bash `case` block from Stage A0
  against current `git diff --name-only`; if it would BLOCK,
  surgical-patch; otherwise leave the task alone.

- **Sequenced-deploy guard** (T-147, 2026-05-03 stealth run
  06:46-06:59Z): when authoring task N+1 that depends on task N
  having landed, include in Stage A0 a BLOCK-on-evidence-that-N-not-
  landed check. T-147's specific form: `if scripts/snapshot_db.sh
  is in git diff --name-only, BLOCK with "T-146 has not landed yet
  — operator will retry on next 5-min cycle"`. This converts §6.2's
  "no parallel deploys" concern into automatic dependency-graph
  enforcement at the task-execution layer: even if both READY_*
  files are in pending simultaneously, the operator picking up T-147
  out of order will harmlessly BLOCK and retry, never trampling on
  T-146's working-tree state. Pattern lives in
  `.tasks/pending/READY_147_commit_night_fixes_and_memory.md`
  Stage A0. Use this whenever a follow-up task depends on a
  prior commit being in `git log` or a prior file change being
  committed (working-tree clean).

## Notes
