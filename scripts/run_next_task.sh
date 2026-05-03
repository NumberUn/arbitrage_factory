#!/bin/bash
# run_next_task.sh — auto-runner for Claude Code on this Mac.
#
# Picks the lexicographically earliest task in .tasks/pending/ whose filename
# starts with READY_, runs `claude -p` on it with --dangerously-skip-permissions,
# and exits. Concurrent runs are prevented via a flock-style lockfile.
#
# Designed to be invoked every 5 minutes by launchd
# (~/Library/LaunchAgents/com.arb.claude-code-runner.plist).
#
# Lifecycle:
#   1. .tasks/pending/025_balancer_module.md         — DRAFT, ignored by runner
#   2. mv to .tasks/pending/READY_025_balancer_module.md  — ARMED, picked up next tick
#   3. claude -p runs; on completion, Claude Code is expected to:
#        - move the task file to .tasks/done/ (or leave it; cleanup is manual)
#        - write .tasks/done/NNN_*_result.md
#   4. wrapper logs full stdout/stderr to ~/Library/Logs/arb-claude-code/

set -u
set -o pipefail

REPO="/Users/botnet/Documents/HFTLab/code/arbitrage_factory"
PENDING="$REPO/.tasks/pending"
LOCKFILE="$REPO/.tasks/.lock"
LOGDIR="$HOME/Library/Logs/arb-claude-code"
CLAUDE_BIN="${CLAUDE_BIN:-$(command -v claude 2>/dev/null || echo /usr/local/bin/claude)}"
TS="$(date -u +%Y%m%dT%H%M%SZ)"

mkdir -p "$LOGDIR"
RUN_LOG="$LOGDIR/runner.log"
exec >>"$RUN_LOG" 2>&1

log() { echo "[$(date -u +%H:%M:%SZ)] $*"; }

log "=== tick $TS ==="

# --- Acquire lock ---
LOCKDIR="$REPO/.tasks/.lockdir"
if ! mkdir "$LOCKDIR" 2>/dev/null; then
  # Another runner OR an interactive claude session is holding the lock.
  log "lock held (lockdir exists); skipping tick"
  exit 0
fi
trap 'rmdir "$LOCKDIR" 2>/dev/null || true' EXIT

# --- Find next READY_ task ---
shopt -s nullglob
candidates=("$PENDING"/READY_*.md)
shopt -u nullglob

if [[ ${#candidates[@]} -eq 0 ]]; then
  log "no READY_ task; nothing to do"
  exit 0
fi

# Sort to get the lexicographically earliest (READY_025_* before READY_026_*)
IFS=$'\n' sorted=($(printf '%s\n' "${candidates[@]}" | sort))
unset IFS
TASK_PATH="${sorted[0]}"
TASK_NAME="$(basename "$TASK_PATH")"
TASK_LOG="$LOGDIR/${TS}_${TASK_NAME%.md}.log"

log "selected: $TASK_NAME"
log "task log: $TASK_LOG"

# --- Run claude ---
cd "$REPO"
{
  echo "=== run_next_task.sh ==="
  echo "tick:       $TS"
  echo "task:       $TASK_PATH"
  echo "claude bin: $CLAUDE_BIN"
  echo "cwd:        $(pwd)"
  echo "---"
} >"$TASK_LOG"

if ! "$CLAUDE_BIN" -p "$(cat "$TASK_PATH")" --dangerously-skip-permissions >>"$TASK_LOG" 2>&1; then
  log "claude exited non-zero for $TASK_NAME (see $TASK_LOG)"
  exit 1
fi

log "claude completed $TASK_NAME"
exit 0
