#!/usr/bin/env bash
# =============================================================================
# Local parser runner — runs go-parser natively (no Docker build)
#
# Prerequisites: Go 1.21+ installed
#
# Usage:
#   ./scripts/local-run.sh              # dry-run (no DB/Redis), info logs
#   ./scripts/local-run.sh debug        # dry-run with debug logs
#   ./scripts/local-run.sh full         # full mode with local DB + Redis
#   ./scripts/local-run.sh full debug   # full + debug logs
#
# DRY_RUN mode (default): no DB or Redis needed — snapshots printed to stdout.
# Perfect for testing new parsers and validating WebSocket format/data.
#
# FULL mode: requires Docker Desktop running.
#   docker compose -f docker-compose.local.yml up -d  (run first if needed)
# =============================================================================

set -euo pipefail
cd "$(dirname "$0")/.."

MODE="${1:-}"
LOG_LEVEL="${2:-info}"

# Single arg that is "debug" → dry-run debug
if [[ "$MODE" == "debug" ]]; then
    LOG_LEVEL="debug"
    MODE=""
fi

# --- Build and run ---
cd parsers/go-parser

echo "→ go mod tidy..."
go mod tidy 2>&1

if [[ "$MODE" == "full" ]]; then
    # Full mode: requires local DB + Redis via docker-compose.local.yml
    echo "→ Full mode (requires local DB + Redis)"
    echo "  Ensure Docker is running and DB is up:"
    echo "  docker compose -f docker-compose.local.yml up -d"
    echo ""

    export DATABASE_URL="postgres://arb:localdev@127.0.0.1:5432/arbdata?sslmode=disable"
    export REDIS_URL="redis://127.0.0.1:6379/0"
    export DRY_RUN="false"
else
    # Dry-run mode: no DB or Redis needed
    echo "→ Dry-run mode (no DB/Redis — snapshots printed to stdout)"
    echo "  Use 'full' arg to write to local DB instead."
    echo ""

    export DATABASE_URL=""
    export REDIS_URL=""
    export DRY_RUN="true"
fi

export MIN_DEPTH_USD="${MIN_DEPTH_USD:-50}"
export MAX_INTERNAL_LATENCY_MS="${MAX_INTERNAL_LATENCY_MS:-50}"
export LOG_LEVEL="$LOG_LEVEL"
export SERVER_LOCATION="local"
export TELEGRAM_BOT_TOKEN="${TELEGRAM_BOT_TOKEN:-}"
export TELEGRAM_CHAT_ID="${TELEGRAM_CHAT_ID:-}"

echo "→ Starting parser (LOG_LEVEL=$LOG_LEVEL, DRY_RUN=$DRY_RUN)"
echo "  Press Ctrl+C to stop"
echo "---"
go run .
