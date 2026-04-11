#!/bin/bash
# =============================================================================
# deploy.sh — Deploy arb-system to AWS EC2
# Usage: ./scripts/deploy.sh [server_ip] [ssh_key_path]
# =============================================================================

set -euo pipefail

SERVER_IP="${1:?Usage: ./deploy.sh <server_ip> <ssh_key_path>}"
SSH_KEY="${2:-~/.ssh/arb-scout.pem}"
SSH_USER="ubuntu"
REMOTE_DIR="/opt/arb-system"

echo "=== Deploying to ${SERVER_IP} ==="

# Check SSH connectivity
echo "→ Testing SSH connection..."
ssh -i "$SSH_KEY" -o ConnectTimeout=5 "${SSH_USER}@${SERVER_IP}" "echo 'SSH OK'"

# Sync project files (excluding .git, local caches, .env)
echo "→ Syncing project files..."
rsync -avz --delete \
    --exclude '.git' \
    --exclude '.env' \
    --exclude 'node_modules' \
    --exclude '__pycache__' \
    --exclude '*.pyc' \
    --exclude 'infra/terraform/.terraform' \
    --exclude 'infra/terraform/*.tfstate*' \
    -e "ssh -i ${SSH_KEY}" \
    ./ "${SSH_USER}@${SERVER_IP}:${REMOTE_DIR}/"

# Check if .env exists on server
echo "→ Checking .env..."
ssh -i "$SSH_KEY" "${SSH_USER}@${SERVER_IP}" "
    if [ ! -f ${REMOTE_DIR}/.env ]; then
        echo 'WARNING: .env not found on server!'
        echo 'Copy .env.example to .env and fill in values:'
        echo '  scp -i ${SSH_KEY} .env ${SSH_USER}@${SERVER_IP}:${REMOTE_DIR}/.env'
        exit 1
    fi
"

# Build and deploy
echo "→ Building containers..."
ssh -i "$SSH_KEY" "${SSH_USER}@${SERVER_IP}" "
    cd ${REMOTE_DIR}
    
    # Build all images
    docker compose build --parallel
    
    # Stop existing containers (graceful)
    docker compose down --timeout 30 || true
    
    # Start everything
    docker compose up -d
    
    # Wait for health checks
    echo 'Waiting for services to become healthy...'
    sleep 10
    
    # Check status
    docker compose ps
    
    echo ''
    echo '=== Deployment complete ==='
    echo 'Check logs: docker compose logs -f'
    echo 'Check status: docker compose ps'
"

echo ""
echo "=== Done! ==="
echo "SSH: ssh -i ${SSH_KEY} ${SSH_USER}@${SERVER_IP}"
echo "Logs: ssh -i ${SSH_KEY} ${SSH_USER}@${SERVER_IP} 'cd ${REMOTE_DIR} && docker compose logs -f'"
