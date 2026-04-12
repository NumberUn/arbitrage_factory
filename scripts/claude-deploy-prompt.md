# Full Autonomous Deploy — Tokyo Server

You are running on a Tokyo EC2 server (ubuntu@ip-*). Docker is available.
Working directory: ~/arbitrage_factory

## Step 1 — Pull & verify
```bash
cd ~/arbitrage_factory && git pull origin main && git log --oneline -3
```

## Step 2 — Run deploy script
```bash
bash ~/arbitrage_factory/scripts/deploy-tokyo.sh 2>&1
```

## Step 3 — Evaluate output
Read the full output. For each service, determine:
- Did the build succeed?
- Is the service running?
- Is data flowing into the DB?
- Is Telegram health check sending?

## Step 4 — Fix any failures
If a build failed: read the error, fix the .go file, rebuild that service.
If a service is crash-looping: read its logs, fix the issue, restart.
If an external blocker (API key, firewall): report it clearly.

After each fix: `docker compose up -d <service>` and re-verify.

## Step 5 — Report
Output a clear status table showing each service and whether data is flowing.
