# Multi-Agent Meta-Layer

Autonomous "company" of AI agents running on top of the existing
arbitrage trading system in this repo. Agents observe and direct;
they do not execute trades. The trading services
(`parser`, `trader`, `funding-executor`, etc.) do the trading.

## Roles

| Role | Model | Cadence | Mandate |
|---|---|---|---|
| **CEO** | Opus | 3×/day (09/15/21 MSK) | Strategy, capital decisions, human-facing daily report |
| **COO** | Opus | every 2h | Pipeline liveness, flow, conflict resolution, process improvement |
| **CTO** | Opus | every 1h | Architecture, agent prompts, operator-task authorship |
| **Researcher** | Sonnet | every 30 min | Find arbitrage opportunities, write strategy proposals |
| **Risk Manager** | Opus | every 15 min | Limits, halts (unilateral), gate proposals |
| **CFO** | Sonnet | 4×/day (06/12/18/00 UTC) | Capital reconciliation, P&L, unit economics |
| **Critic** | Opus | daily 22:00 MSK | Adversarial review of all reports |
| **Operator** | Sonnet (Claude Code) | on-demand | Executes `.tasks/pending/READY_NNN_*.md` |

The **human (Nikita)** is the capital authority. Every change that
touches real capital — opening / sizing / closing strategies, key
operations, withdrawals — requires explicit human approval via
`inbox/human/` (Russian).

## File flow

```
agents/<role>.md     — role prompt (English, version-controlled)
memory/<role>.md     — persistent per-role notes (each role writes only its own)
reports/<role>/*.md  — per-run outputs (append-only)
strategies/proposed/ — researcher drops here; risk/cfo/ceo/human verdicts accumulate
strategies/active/   — approved + deployed; risk monitors
strategies/retired/  — killed strategies + post-mortem
inbox/ceo/           — escalations to ceo (from coo, risk, cfo, critic)
inbox/human/         — escalations to human (Russian) — only ceo writes here
.tasks/pending/      — operator queue (existing convention, READY_NNN_*.md)
.tasks/done/         — operator results (existing, NNN_*_result.md)
```

Approval flow for a new strategy:

```
Researcher → strategies/proposed/<slug>.md
      ↓
Risk verdict + CFO verdict appended to same file
      ↓
COO escalates to inbox/ceo/
      ↓
CEO decides → if approve, escalates to inbox/human/ (Russian)
      ↓
HUMAN approves → CEO writes brief for CTO
      ↓
CTO authors operator task → READY_NNN_*.md
      ↓
Operator (Claude Code) deploys → RESULT_NNN_*.md
      ↓
Strategy spec moves to strategies/active/, Risk monitors live
```

Halt flow (Risk has unilateral authority):

```
Risk detects violation → authors halt task → READY_NNN_*.md
      ↓                      ↓
inbox/ceo/ note         Telegram ping (trade chat)
                             ↓
                  if material: inbox/human/ (Russian)
```

## Inviolable rules (from `CLAUDE.md`)

- **Code changes go through CTO + operator only.** No role edits
  application code directly. Operator is the only writer to git.
- **One operator deploy in flight at a time** (CLAUDE.md §6.2).
- **Every operator task starts with `git status --short`** (Stage A0,
  CLAUDE.md §6.1.1) and stops on uncommitted state outside scope.
- **Internal artifacts in English; user-facing artifacts in Russian.**
  Translation rule: `inbox/human/` and `reports/ceo/<date>.md` are
  Russian; everything else is English.
- **Roles do not edit each other's memory or reports** — only their
  own.
- **Every number traceable** — every finding cites the report or query
  that produced it.

## Cost discipline

- Opus runs: 4 roles × cadence ≈ ~135 Opus runs/day (Risk dominates).
  This is heavy. Anthropic Max ×20 plan should absorb it. If tokens
  start to slow, the slowdown is acceptable (per design decision).
- Sonnet runs: ~50 Sonnet runs/day (Researcher + CFO + memory
  consolidation + Operator on-demand).
- Memory consolidation runs daily 03:00 MSK using `consolidate-memory`
  skill; targets the role with the largest memory file.

## Bootstrap

1. Files in this directory + `memory/` + `reports/` skeleton + the
   `strategies/` and `inbox/` folders committed via operator task
   `READY_NNN_init_meta_layer.md`.
2. Cowork scheduled tasks registered (one per role) — see
   `agents/SCHEDULE.md` (auto-generated when scheduling step runs).
3. **Dry-run period**: first 1–2 weeks, all roles produce reports but
   the Operator does not receive trading-related tasks (only
   read-only queries and infrastructure tasks). Goal: validate role
   outputs are coherent before letting the system author capital
   decisions.
4. After dry-run review, lift the read-only restriction on Operator.

## What you (the human) do

- Read `reports/ceo/<today>.md` daily (Russian).
- Respond to `inbox/human/` items with explicit yes/no.
- Provide credentials when asked: keys, MFA, web logins, sudo.
- Restart scheduled tasks if any role hangs (visible from COO reports).
- Approve role-prompt changes (the Process Improvement Proposals from
  COO arrive in `inbox/human/`).

You do **not** run shell commands ad-hoc. Everything is either a
scheduled task running in Cowork or an operator task in
`.tasks/pending/`. The architect (CEO/CTO) authors the task and you
paste it into your open Claude Code chat.
