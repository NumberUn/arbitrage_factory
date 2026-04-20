# CLAUDE.md
Behavioral guidelines to reduce common LLM coding mistakes. Merge with project-specific instructions as needed.
**Tradeoff:** These guidelines bias toward caution over speed. For trivial tasks, use judgment.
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
## 5. Language Rules
**User communicates in Russian, everything else is in English.**
- Respond to the user in Russian (the user understands English but prefers Russian).
- ALL prompts for other agents (Claude Code, subagents, deployment prompts, analysis prompts) must be written in English.
- Code comments, commit messages, documentation files — all in English.
- Internal reasoning and tool descriptions — English.
## 6. Agent-First Workflow
**Don't write code yourself — delegate to Sonnet agents.**
- Launch Sonnet subagents for all coding tasks. Opus (you) acts as architect and reviewer.
- Always look for ways to split the task into independent blocks so multiple agents run in parallel.
- After agents complete, review their code for correctness, style, and adherence to these guidelines.
- If fixes are large or structural, repeat the agent cycle. If fixes are minor (5-10 lines), do them yourself.
- At the end of every coding cycle, create a deployment prompt (Markdown file) for Claude Code on the servers. This prompt must include:
  - Git push instructions for the changes.
  - A final step to generate a detailed work report (Markdown file) covering: what was done, which files were changed/created, test results, any issues encountered, and current system state. This report will be sent back to Opus for review.
- **Claude Code on servers is strictly an operator.** It does NOT write or modify application code. It does NOT fix bugs or solve problems. Its role is limited to: deploy, configure, run tests, collect logs, diagnose issues, and produce reports. All problem-solving and development happens in Opus + Sonnet agents locally. When Claude Code encounters a problem, it documents it in the report and moves on — it never attempts to fix code or work around code-level issues.
- **Claude Code runs autonomously.** Always launch with `--dangerously-skip-permissions` to auto-approve all prompts. Never stop for human confirmation. Launch command: `claude -p "$(cat .tasks/pending/NNN_task.md)" --dangerously-skip-permissions`
## 7. Explicit Wait Deadlines
**When waiting, always state the deadline.**
Whenever Claude Code (or any agent) pauses for a long-running background task, data refresh, export, build, deploy, sleep, or re-poll, it MUST announce BOTH:
- What it is waiting for (task name / PID / command).
- The absolute wall-clock deadline it will wait until (e.g. `waiting until 12:35 UTC (≈8 min)`), not just a relative duration.
Before each re-check, print a one-line status: `checked at HH:MM — still running, next check at HH:MM`. If the deadline passes without completion, stop, report, and escalate — never silently extend the wait. This prevents ambiguity between "hung" and "still working".
## 8. Orderbook Parser Sanity Checks — MANDATORY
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
