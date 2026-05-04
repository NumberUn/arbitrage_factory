#!/bin/bash
# =============================================================================
# snapshot_db.sh — DB snapshot for the multi-agent meta-layer.
#
# Dumps a fixed set of TimescaleDB tables to data_cache/*.json on the local
# machine. Runs from the operator's Mac (via the .tasks/pending/ queue);
# Postgres is bound to 127.0.0.1 inside the EC2 docker network, so all DB
# access goes through SSH + `docker compose exec postgres psql`.
#
# Output:
#   data_cache/positions.json           — funding_arb_positions WHERE status='open'
#   data_cache/fills_24h.json           — fills last 24h
#   data_cache/funding_rates_live.json  — latest row per (exchange, symbol)
#   data_cache/arb_reports_24h.json     — arb_reports last 24h
#   data_cache/quality_metrics_1h.json  — per-venue inversion + freshness, last 1h
#   data_cache/_meta.json               — snapshot meta + per-table status
#
# Each table file is NDJSON (one JSON object per line). Empty result = empty file.
#
# Connection (overridable via env):
#   EC2_HOST   default: ubuntu@35.75.232.42            (Tokyo)
#   SSH_KEY    default: $HOME/.ssh/tokyo_key.pem
#   REMOTE_REPO default: /home/ubuntu/arbitrage_factory (matches run_daily_quarantine.sh)
#   DB_USER    default: arb
#   DB_NAME    default: arbdata
# =============================================================================

set -uo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_DIR"

DATA_DIR="$REPO_DIR/data_cache"
mkdir -p "$DATA_DIR"

EC2_HOST="${EC2_HOST:-ubuntu@35.75.232.42}"
SSH_KEY="${SSH_KEY:-$HOME/.ssh/tokyo_key.pem}"
REMOTE_REPO="${REMOTE_REPO:-/home/ubuntu/arbitrage_factory}"
DB_USER="${DB_USER:-arb}"
DB_NAME="${DB_NAME:-arbdata}"

SSH_OPTS=(
  -i "$SSH_KEY"
  -o StrictHostKeyChecking=no
  -o UserKnownHostsFile=/dev/null
  -o IdentityAgent=none
  -o ConnectTimeout=15
  -o ServerAliveInterval=10
  -o BatchMode=yes
)

OK_TABLES=()
FAIL_TABLES=()
ERRORS=()

# -----------------------------------------------------------------------------
# Run a SQL SELECT remotely and write NDJSON to $DATA_DIR/<name>.json
# -----------------------------------------------------------------------------
snapshot_table() {
  local name="$1"
  local sql="$2"
  local out="$DATA_DIR/$name.json"
  local tmp="$out.tmp"
  local errfile="$out.err"

  # Wrap the SELECT in row_to_json + COPY TO STDOUT to get NDJSON.
  # `psql -t -A` removes header/borders. `\set ON_ERROR_STOP on` makes psql
  # return non-zero on SQL errors.
  local remote_sql="\\set ON_ERROR_STOP on
COPY (SELECT row_to_json(t) FROM ( $sql ) t) TO STDOUT;"

  if ssh "${SSH_OPTS[@]}" "$EC2_HOST" \
       "cd $REMOTE_REPO && docker compose exec -T postgres psql -U $DB_USER -d $DB_NAME -t -A -v ON_ERROR_STOP=1" \
       <<<"$remote_sql" \
       > "$tmp" 2> "$errfile"
  then
    # Strip blank trailing lines (psql sometimes adds one).
    sed -i.bak '/^$/d' "$tmp" 2>/dev/null && rm -f "$tmp.bak" || true
    mv "$tmp" "$out"
    rm -f "$errfile"
    OK_TABLES+=("$name")
    local rows
    rows=$(wc -l < "$out" | tr -d ' ')
    echo "OK  : $name → $out ($rows rows)"
  else
    local err_summary
    err_summary=$(head -3 "$errfile" 2>/dev/null | tr '\n' ' ' | head -c 300)
    rm -f "$tmp"
    FAIL_TABLES+=("$name")
    ERRORS+=("$name: $err_summary")
    echo "FAIL: $name — $err_summary" >&2
  fi
}

# -----------------------------------------------------------------------------
# Connectivity probe — fail fast with a clear message if SSH or psql is broken
# -----------------------------------------------------------------------------
echo "Snapshot starting: $(date -u +%FT%TZ)"
echo "EC2_HOST=$EC2_HOST  SSH_KEY=$SSH_KEY  DB=$DB_USER@$DB_NAME"

if ! ssh "${SSH_OPTS[@]}" "$EC2_HOST" \
     "cd $REMOTE_REPO && docker compose exec -T postgres psql -U $DB_USER -d $DB_NAME -t -A -c 'SELECT 1'" \
     >/dev/null 2>"$DATA_DIR/_probe.err"
then
  echo "FATAL: connectivity probe failed."
  cat "$DATA_DIR/_probe.err" >&2 || true
  cat > "$DATA_DIR/_meta.json" <<EOF
{
  "snapshotted_at": "$(date -u +%FT%TZ)",
  "tables_ok": [],
  "tables_failed": ["__probe__"],
  "errors": ["probe failed: $(head -2 "$DATA_DIR/_probe.err" 2>/dev/null | tr '\n' ' ' | head -c 300)"],
  "ec2_host": "$EC2_HOST"
}
EOF
  rm -f "$DATA_DIR/_probe.err"
  exit 2
fi
rm -f "$DATA_DIR/_probe.err"

# -----------------------------------------------------------------------------
# 1. Open positions
# -----------------------------------------------------------------------------
snapshot_table "positions" \
"SELECT * FROM funding_arb_positions WHERE status IN ('opening', 'holding', 'closing') ORDER BY opened_at DESC"

# -----------------------------------------------------------------------------
# 2. Fills last 24h — `fills` table doesn't exist in production schema.
#    Substitute with funding_arb_positions filtered on activity in last 24h.
#    Each row carries entry/exit prices + sizes per leg — fill-level data.
# -----------------------------------------------------------------------------
snapshot_table "fills_24h" \
"SELECT id, combo_name, exch_long, exch_short, symbol, status, opened_at, closed_at, notional_usd, leg_long_size, leg_short_size, leg_long_entry_price, leg_short_entry_price, leg_long_exit_price, leg_short_exit_price, realized_pnl_usd, total_entry_fees_usd, total_exit_fees_usd, total_funding_received_usd, close_reason FROM funding_arb_positions WHERE opened_at > now() - interval '24 hours' OR closed_at > now() - interval '24 hours' ORDER BY GREATEST(COALESCE(opened_at, '1970-01-01'::timestamptz), COALESCE(closed_at, '1970-01-01'::timestamptz)) DESC LIMIT 5000"

# -----------------------------------------------------------------------------
# 3. Funding rates — latest row per (exchange, symbol)
# -----------------------------------------------------------------------------
snapshot_table "funding_rates_live" \
"SELECT DISTINCT ON (exchange, symbol) exchange, symbol, polled_at, current_rate, interval_hours, next_funding_ts, mark_price, predicted_rate FROM funding_rates_live ORDER BY exchange, symbol, polled_at DESC"

# -----------------------------------------------------------------------------
# 4. Arb reports last 24h
# -----------------------------------------------------------------------------
snapshot_table "arb_reports_24h" \
"SELECT * FROM arb_reports WHERE created_at > now() - interval '24 hours' ORDER BY created_at DESC LIMIT 2000"

# -----------------------------------------------------------------------------
# 5. Quality metrics computed from orderbook_snapshots last 1h.
#    Joins exchanges to expose the venue name (the table stores exchange_id FK).
# -----------------------------------------------------------------------------
snapshot_table "quality_metrics_1h" \
"SELECT
   e.slug                                                              AS exchange,
   COUNT(*)                                                            AS snapshot_count,
   SUM(CASE WHEN ob.bid_price >= ob.ask_price THEN 1 ELSE 0 END)::float
     / NULLIF(COUNT(*), 0)                                             AS inversion_rate,
   MAX(ob.ts_local)                                                    AS last_snapshot_at,
   EXTRACT(EPOCH FROM (now() - MAX(ob.ts_local)))                      AS staleness_seconds
 FROM orderbook_snapshots ob
 JOIN exchanges e ON e.id = ob.exchange_id
 WHERE ob.ts_local > now() - interval '1 hour'
 GROUP BY e.slug
 ORDER BY e.slug"

# -----------------------------------------------------------------------------
# 6. Per-venue balances — invoked via scripts/snapshot_balances.sh, which
#    SSHes to EC2 and runs `docker exec arb-trader /app/trader
#    -mode=balance-snapshot`. Output lands at data_cache/balances.json.
#    Failure here does NOT abort the rest of the snapshot — balances are
#    one of N tables and a per-venue degradation is recorded in _meta.json.
# -----------------------------------------------------------------------------
if "$REPO_DIR/scripts/snapshot_balances.sh"; then
  OK_TABLES+=("balances")
  echo "OK  : balances → $DATA_DIR/balances.json"
else
  rc=$?
  FAIL_TABLES+=("balances")
  if [ "$rc" -eq 2 ]; then
    ERRORS+=("balances: ssh probe failed")
  else
    err_summary=$(head -2 "$DATA_DIR/_balances.err" 2>/dev/null | tr '\n' ' ' | head -c 300)
    ERRORS+=("balances: $err_summary")
  fi
  echo "FAIL: balances — exit=$rc" >&2
fi

# -----------------------------------------------------------------------------
# Write meta.json
# -----------------------------------------------------------------------------
SNAPSHOT_TS="$(date -u +%FT%TZ)"

# Build JSON arrays safely (handle empty arrays).
fmt_array() {
  local -a arr=("$@")
  if [ ${#arr[@]} -eq 0 ]; then
    echo "[]"
  else
    local out="["
    local first=1
    for x in "${arr[@]}"; do
      if [ $first -eq 1 ]; then first=0; else out="$out,"; fi
      # JSON-escape: replace " and \ minimally (table names/errors don't need full escaping for ASCII).
      local esc
      esc=$(printf '%s' "$x" | sed 's/\\/\\\\/g; s/"/\\"/g')
      out="$out\"$esc\""
    done
    out="$out]"
    echo "$out"
  fi
}

OK_JSON=$(fmt_array "${OK_TABLES[@]}")
FAIL_JSON=$(fmt_array "${FAIL_TABLES[@]}")
ERR_JSON=$(fmt_array "${ERRORS[@]}")

cat > "$DATA_DIR/_meta.json" <<EOF
{
  "snapshotted_at": "$SNAPSHOT_TS",
  "tables_ok": $OK_JSON,
  "tables_failed": $FAIL_JSON,
  "errors": $ERR_JSON,
  "ec2_host": "$EC2_HOST"
}
EOF

echo ""
echo "Snapshot done: ${#OK_TABLES[@]} ok, ${#FAIL_TABLES[@]} failed"
echo "Meta: $DATA_DIR/_meta.json"

# Exit non-zero if anything failed, but still leave _meta.json so the operator
# task result file can record the partial state.
if [ ${#FAIL_TABLES[@]} -gt 0 ]; then
  exit 1
fi
exit 0
