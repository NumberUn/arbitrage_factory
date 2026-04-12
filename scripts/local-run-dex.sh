#!/usr/bin/env bash
# =============================================================================
# Local dex-client runner — runs natively (no Docker build)
#
# Prerequisites: Go 1.21+ installed, OPTIMISM_RPC_WSS or OPTIMISM_RPC_URL set
#
# Usage:
#   ./scripts/local-run-dex.sh              # dry-run (no DB/Redis), info logs
#   ./scripts/local-run-dex.sh debug        # dry-run with debug logs
#   ./scripts/local-run-dex.sh full         # full mode with local DB + Redis
#
# Required env vars:
#   OPTIMISM_RPC_WSS=wss://opt-mainnet.g.alchemy.com/v2/<YOUR_KEY>
#   OPTIMISM_RPC_URL=https://opt-mainnet.g.alchemy.com/v2/<YOUR_KEY>
#   (or just OPTIMISM_RPC_URL=wss://... for single-URL mode)
#
# Dry-run mode prints swap/sync events to stdout without writing to DB.
# Full mode requires: docker compose -f docker-compose.local.yml up -d
# =============================================================================

set -euo pipefail
cd "$(dirname "$0")/.."

MODE="${1:-}"
LOG_LEVEL="${2:-info}"

if [[ "$MODE" == "debug" ]]; then
    LOG_LEVEL="debug"
    MODE=""
fi

# Check RPC URL is set
if [[ -z "${OPTIMISM_RPC_WSS:-}" && -z "${OPTIMISM_RPC_URL:-}" ]]; then
    echo "ERROR: Set OPTIMISM_RPC_WSS or OPTIMISM_RPC_URL before running"
    echo ""
    echo "  Alchemy:  export OPTIMISM_RPC_WSS=wss://opt-mainnet.g.alchemy.com/v2/<key>"
    echo "            export OPTIMISM_RPC_URL=https://opt-mainnet.g.alchemy.com/v2/<key>"
    echo "  Infura:   export OPTIMISM_RPC_WSS=wss://optimism-mainnet.infura.io/ws/v3/<key>"
    echo "            export OPTIMISM_RPC_URL=https://optimism-mainnet.infura.io/v3/<key>"
    exit 1
fi

cd parsers/dex-client

echo "→ go mod tidy..."
go mod tidy 2>&1

if [[ "$MODE" == "full" ]]; then
    echo "→ Full mode (requires local DB + Redis)"
    echo "  Ensure: docker compose -f docker-compose.local.yml up -d"
    echo ""
    export DATABASE_URL="postgres://arb:localdev@127.0.0.1:5432/arbdata?sslmode=disable"
    export REDIS_URL="redis://127.0.0.1:6379/0"
    export DRY_RUN="false"
else
    echo "→ Dry-run mode (no DB/Redis — events printed to stdout)"
    export DRY_RUN="true"
fi

export LOG_LEVEL="$LOG_LEVEL"
export SERVER_LOCATION="local"
export TELEGRAM_BOT_TOKEN="${TELEGRAM_BOT_TOKEN:-}"
export TELEGRAM_CHAT_ID="${TELEGRAM_CHAT_ID:-}"
export DEX_CONFIG_PATH="../../configs/dex-exchanges.yaml"

echo "→ Starting dex-client (LOG_LEVEL=$LOG_LEVEL, DRY_RUN=$DRY_RUN)"
echo "  RPC WSS: ${OPTIMISM_RPC_WSS:-<using OPTIMISM_RPC_URL>}"
echo "  Press Ctrl+C to stop"
echo "---"
go run .
