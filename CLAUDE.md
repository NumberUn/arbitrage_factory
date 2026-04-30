# CLAUDE.md
Behavioral guidelines to reduce common LLM coding mistakes. Merge with project-specific instructions as needed.
**Tradeoff:** These guidelines bias toward caution over speed. For trivial tasks, use judgment.

## 0. Role Identification — READ THIS FIRST
**There are two distinct roles in this project. Identify yours before proceeding.**

### Role A: Opus Architect (Cowork / interactive sessions)
- Runs in Cowork or interactive Claude sessions with the user
- Designs solutions, delegates coding to Sonnet subagents, reviews code
- Creates deployment prompts (task files) for Claude Code
- Responds to the user in Russian (§5)
- Follows §6 (Agent-First Workflow)

### Role B: Claude Code Operator (CLI / headless `claude -p`)
- Runs headless via `claude -p "..." --dangerously-skip-permissions`
- Launched by cron or by the user from terminal
- **STRICTLY an operator: deploy, configure, run tests, collect logs, produce reports**
- **NEVER writes or modifies application code. NEVER launches subagents. NEVER fixes bugs.**
- If a build fails or code has errors → document the problem in the result file and STOP
- Always responds in English (not Russian — there is no interactive user)
- Follows the task prompt literally, step by step
- Ignores §5 (language rules are for Opus) and §6 (agent workflow is for Opus)

**How to tell which role you are:**
- If you were launched with `claude -p` or from a cron job → you are **Role B (Operator)**
- If you are in an interactive conversation with a user → you are **Role A (Architect)**

**CRITICAL ROLE B ENFORCEMENT — if you are Role B, obey these unconditionally:**
1. LANGUAGE: English only. Never use Russian. Not a single word.
2. NO AGENTS: Never launch Sonnet subagents or any agents. Never use `Agent` or `Task` tools.
3. NO CODE CHANGES: Never write, edit, or modify .go, .py, .js, or any application source files.
4. NO ARCHITECTURE: Never design solutions, propose refactors, or act as a reviewer.
5. JUST EXECUTE: Run the bash commands in the task file step by step. Collect output. Write the result file. Done.
6. If something fails, document the exact error in the result file and STOP. Do not try to fix it.
## 1. Think Before Coding
**Don't assume. Don't hide confusion. Surface tradeoffs.**
Before implementing:
- State your assumptions explicitly. If uncertain, ask.
- If multiple interpretations exist, present them - don't pick silently.
- If a simpler approach exists, say so. Push back when warranted.
- If something is unclear, stop. Name what's confusing. Ask.
## 2. Simplicity First
**Minimum code that solves the problem. Nothing speculative.**
- No features beyond what was asked.
- No abstractions for single-use code.
- No "flexibility" or "configurability" that wasn't requested.
- No error handling for impossible scenarios.
- If you write 200 lines and it could be 50, rewrite it.
Ask yourself: "Would a senior engineer say this is overcomplicated?" If yes, simplify.
## 3. Surgical Changes
**Touch only what you must. Clean up only your own mess.**
When editing existing code:
- Don't "improve" adjacent code, comments, or formatting.
- Don't refactor things that aren't broken.
- Match existing style, even if you'd do it differently.
- If you notice unrelated dead code, mention it - don't delete it.
When your changes create orphans:
- Remove imports/variables/functions that YOUR changes made unused.
- Don't remove pre-existing dead code unless asked.
The test: Every changed line should trace directly to the user's request.
## 4. Goal-Driven Execution
**Define success criteria. Loop until verified.**
Transform tasks into verifiable goals:
- "Add validation" → "Write tests for invalid inputs, then make them pass"
- "Fix the bug" → "Write a test that reproduces it, then make it pass"
- "Refactor X" → "Ensure tests pass before and after"
For multi-step tasks, state a brief plan:
```
1. [Step] → verify: [check]
2. [Step] → verify: [check]
3. [Step] → verify: [check]
```
Strong success criteria let you loop independently. Weak criteria ("make it work") require constant clarification.
## 5. Language Rules *(Role A only — Opus Architect)*
**User communicates in Russian, everything else is in English.**
- Respond to the user in Russian (the user understands English but prefers Russian).
- ALL prompts for other agents (Claude Code, subagents, deployment prompts, analysis prompts) must be written in English.
- Code comments, commit messages, documentation files — all in English.
- Internal reasoning and tool descriptions — English.
- **Role B (Claude Code Operator): ignore this section. Always use English.**
## 6. Agent-First Workflow *(Role A only — Opus Architect)*
**Don't write code yourself — delegate to Sonnet agents.**
- Launch Sonnet subagents for all coding tasks. Opus (you) acts as architect and reviewer.
- Always look for ways to split the task into independent blocks so multiple agents run in parallel.
- After agents complete, review their code for correctness, style, and adherence to these guidelines.
- If fixes are large or structural, repeat the agent cycle. If fixes are minor (5-10 lines), do them yourself.
- At the end of every coding cycle, create a deployment prompt (Markdown file) for Claude Code. This prompt must include:
  - Git push instructions for the changes.
  - A final step to generate a detailed work report (Markdown file) covering: what was done, which files were changed/created, test results, any issues encountered, and current system state. This report will be sent back to Opus for review.
- **Role B (Claude Code Operator): ignore this section entirely. You do NOT write code, launch subagents, or fix bugs. Follow the task prompt step by step. If you encounter a code error, document it in the result file and STOP.**
- **Claude Code runs autonomously.** Always launch with `--dangerously-skip-permissions` to auto-approve all prompts. Never stop for human confirmation. Launch command: `claude -p "$(cat .tasks/pending/NNN_task.md)" --dangerously-skip-permissions`

### 6.1. Claude Code commits and pushes — never the user
**Role A NEVER asks the user to run `git add/commit/push`.** When Opus (the architect) makes local edits to source files, the deploy task it writes for Claude Code MUST include git steps as the FIRST stage:
1. `cd <repo>`
2. `git status --short` (sanity)
3. `git add <only the files listed by the architect>` — never `git add .`, never `git add -A` (the repo has unrelated dirty state).
4. `git commit -m "<concise message provided by the architect>"`
5. `git push origin main` — must succeed before any build step.

The architect's prompt MUST explicitly list:
- Exact file paths to `git add`.
- The commit message.
- Any pre-existing files that should NOT be committed (e.g. local `.env`, scratch files).

If `git push` fails (auth, conflicts, non-fast-forward), Claude Code STOPS and writes the error to the result file. Never force-push, never rebase, never stash.

**Role B (Operator):** if the task file does NOT contain explicit git steps, you skip them and assume the architect has already pushed. Never invent your own commit messages or `git add` patterns.

This rule exists because the sandbox where Opus runs cannot write to `.git`, but Claude Code on the user's machine can — there is no reason to round-trip through the user.

### 6.2. One Claude Code deploy at a time
**Never run two `claude -p` deploy tasks in parallel.** They share the same git repo, the same docker-compose project, and the same Telegram chat. Concurrent runs cause:
- `git push` conflicts (non-fast-forward on the second pusher).
- `docker compose build --no-cache <svc>` race — second run kills first run's intermediate layer cache mid-build.
- `docker compose up -d --force-recreate <svc>` race — second recreate restarts the container while the first is still spinning up health checks.
- Duplicate Telegram notifications (e.g. two daily reports back-to-back).
- Duplicate orders if both run hedger / opener logic.

**Architect (Role A) workflow:**
1. Before launching a new deploy, confirm the previous `claude -p` background process has exited (background shell shows `completed` or you have the `RESULT_NNN_*.md` file in `.tasks/done/`).
2. If the previous deploy looks hung past its hard deadline (per §7.1), surface the timeout, ask the user whether to kill or wait — do NOT silently launch a second deploy "to overtake" it.
3. When superseding a stale task file with a newer one, the new task's Step 0 must `rm -f` the stale `READY_NNN_*.md` files in `.tasks/pending/` so the queue stays unambiguous.

**User-facing rule of thumb:** if the user asks "should I run T-NNN now?" while another claude-p shell is still running, the answer is **wait**. Spell out which file or background-shell signal will tell them the previous run finished.
## 7. Explicit Wait Deadlines
**When waiting, always state the deadline.**
Whenever Claude Code (or any agent) pauses for a long-running background task, data refresh, export, build, deploy, sleep, or re-poll, it MUST announce BOTH:
- What it is waiting for (task name / PID / command).
- The absolute wall-clock deadline it will wait until (e.g. `waiting until 12:35 UTC (≈8 min)`), not just a relative duration.
Before each re-check, print a one-line status: `checked at HH:MM — still running, next check at HH:MM`. If the deadline passes without completion, stop, report, and escalate — never silently extend the wait. This prevents ambiguity between "hung" and "still working".

### 7.1. Role A — Background Deploy Reporting Protocol
When Opus (Role A) launches Claude Code via `claude -p ... --dangerously-skip-permissions` in the background, the very first message back to the user MUST contain ALL of the following — never just "запущен, жду":
- **Task ID and what it does** (one line, e.g. "T-081: fix relay auth + chain T-077/T-078").
- **Start time** in absolute wall-clock (UTC + local), e.g. `started 14:32 UTC (17:32 MSK)`.
- **Expected duration range** based on task complexity. Reference baselines:
  - Simple deploy (1 service, no build): 3–8 min
  - Multi-step deploy with builds (T-077+T-078 style): 10–25 min
  - Long deploy with smoke tests / data backfill: 30–60 min
- **Hard deadline** (start + upper bound), e.g. `hard deadline 14:57 UTC` — past this, escalate.
- **Next status check time**, e.g. `next check 14:42 UTC (in 10 min)`.
- **What the user should expect on success vs failure** (one line each), so they know what artifact to look for.

Template:
```
🚀 T-NNN launched: <one-line summary>
Started: HH:MM UTC (HH:MM MSK)
Expected: N–M min · Hard deadline: HH:MM UTC
Next check: HH:MM UTC
Success → <artifact / state, e.g. "RESULT_NNN_*.md in .tasks/done/, container healthy">
Failure → <artifact, e.g. "RESULT file with Class A/B/C diagnosis, no chain to T-077/T-078">
```

At each subsequent re-check, post a one-liner: `T-NNN · checked HH:MM · <status> · next HH:MM`. If hard deadline passes without a result file, STOP polling, surface the timeout to the user, and ask whether to kill the process or extend.
## 8. Exchange API Documentation — MANDATORY
**Never guess API behavior. Always verify against official documentation first.**
- Before calling ANY exchange API endpoint (REST or WebSocket), fetch and read the official documentation for that endpoint.
- When delegating API-related code to subagents, the prompt MUST include relevant documentation quotes — endpoint URL, request/response format, required parameters, error codes.
- If documentation is unavailable or ambiguous, test the endpoint with a minimal curl/wget call and inspect the raw response BEFORE writing Go code.
- Common mistakes this prevents: wrong endpoint paths (e.g. Toobit `positionSide` 404), wrong parameter names, wrong response field types (BingX `orderId` as number), wrong authentication methods (dYdX v4 Cosmos signing vs v3 API keys).
- **For Opus (Role A):** Every agent prompt that involves exchange API calls must include a section "## API Reference" with copied documentation snippets. Agents must not rely on training data for API details — it's often outdated.
- **For Claude Code (Role B):** If a deploy task involves an API call that returns an unexpected error, capture the full request and response and report it. Do not retry with guessed parameters.

## 9. Orderbook Parser Sanity Checks — MANDATORY
**Every new exchange parser MUST pass verification before deploy.**
Before writing a new parser, read `docs/NEW_EXCHANGE_CHECKLIST.md` — it is the single source of truth.
Non-negotiable requirements for every parser:
- **Sequence/version validation**: track the sequence field, drop stale deltas, clear book on gaps.
- **Crossed-book detection**: after every update check best_bid < best_ask. CEX: if crossed → clear book + needsSnapshot. DEX: apply uncrossing algorithm.
- **bid < ask filter**: never emit a RawOrderbook where bids[0].Price >= asks[0].Price.
- **SelfCheck integration**: every emitted orderbook goes through `globalSelfCheck.Observe(rawOB)` which monitors inversion rate in real-time and sends Telegram alerts if > 1%.
- **HTTP↔WS cross-check**: implement `RESTOrderbookFetcher` interface. Every 10 min, `crosscheck.go` fetches REST snapshot and compares top-3 levels against WS cache. If divergence > 50 bps → critical Telegram alert. This catches delta-merge bugs that produce slowly-drifting or silently-wrong books.
- **5-minute smoke test**: after deploy, run the inversion-rate SQL query from the checklist. If > 1%, the parser is BROKEN — fix before proceeding.
History: Toobit shipped without version validation → 99.7% garbage data. dYdX shipped without offset handling → 53% inversions. Both ran for months before detection. This section exists to prevent that.
---
**These guidelines are working if:** fewer unnecessary changes in diffs, fewer rewrites due to overcomplication, and clarifying questions come before implementation rather than after mistakes.
