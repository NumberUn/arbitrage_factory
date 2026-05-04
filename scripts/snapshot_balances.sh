#!/bin/bash
# =============================================================================
# snapshot_balances.sh — balance snapshot for the multi-agent meta-layer.
#
# SSHes to the EC2 host, runs `docker exec arb-trader /app/trader
# -mode=balance-snapshot --config /app/configs/config.yaml`, and writes the
# resulting NDJSON to data_cache/balances.json. One row per venue.
#
# Designed to be CALLED by scripts/snapshot_db.sh as a 6th "table",
# but also runnable standalone for ad-hoc CFO refreshes.
#
# Connection envs are inherited from the parent (snapshot_db.sh), or set
# the same defaults if invoked directly:
#   EC2_HOST    default: ubuntu@35.75.232.42
#   SSH_KEY     default: $HOME/.ssh/tokyo_key.pem
#   REMOTE_REPO default: /home/ubuntu/arbitrage_factory  (unused by this
#                        script; kept for symmetry — the trader exec runs
#                        inside the docker network regardless of repo path)
#
# Output:
#   $DATA_DIR/balances.json   (NDJSON, one row per venue; absent on probe failure)
#   $DATA_DIR/_balances.err   (stderr from trader, deleted on success)
#
# Exit codes:
#   0  -> balances.json written with >= 1 row.
#   1  -> trader returned non-zero (all venues failed) OR docker exec failed.
#   2  -> SSH probe failed.
# =============================================================================

set -uo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DATA_DIR="${DATA_DIR:-$REPO_DIR/data_cache}"
mkdir -p "$DATA_DIR"

EC2_HOST="${EC2_HOST:-ubuntu@35.75.232.42}"
SSH_KEY="${SSH_KEY:-$HOME/.ssh/tokyo_key.pem}"

SSH_OPTS=(
  -i "$SSH_KEY"
  -o StrictHostKeyChecking=no
  -o UserKnownHostsFile=/dev/null
  -o IdentityAgent=none
  -o ConnectTimeout=15
  -o ServerAliveInterval=10
  -o BatchMode=yes
)

OUT="$DATA_DIR/balances.json"
ERR="$DATA_DIR/_balances.err"
TMP="$OUT.tmp"

echo "Balance snapshot starting: $(date -u +%FT%TZ)"
echo "EC2_HOST=$EC2_HOST"

# Run the trader balance-snapshot mode inside the running arb-trader container.
# stdout = NDJSON rows (captured to $TMP), stderr = zap logs (captured to $ERR
# for diagnostics, only kept on failure).
if ssh "${SSH_OPTS[@]}" "$EC2_HOST" \
     "docker exec arb-trader /app/trader -mode=balance-snapshot --config /app/configs/config.yaml" \
     > "$TMP" 2> "$ERR"
then
  # Strip blank lines.
  sed -i.bak '/^$/d' "$TMP" 2>/dev/null && rm -f "$TMP.bak" || true
  rows=$(wc -l < "$TMP" | tr -d ' ')
  if [ "$rows" -lt 1 ]; then
    echo "FAIL: balance snapshot returned 0 rows" >&2
    rm -f "$TMP"
    exit 1
  fi
  mv "$TMP" "$OUT"
  rm -f "$ERR"
  echo "OK: balances -> $OUT ($rows rows)"
  exit 0
else
  rc=$?
  echo "FAIL: balance snapshot exit=$rc" >&2
  head -5 "$ERR" >&2 || true
  rm -f "$TMP"
  # Distinguish SSH failure (exit 255) from trader failure.
  if [ "$rc" -eq 255 ]; then
    exit 2
  fi
  exit 1
fi
