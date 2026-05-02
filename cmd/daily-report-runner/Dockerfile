# =============================================================================
# daily-report-runner — one-shot daily arbitrage report binary.
#
# Multi-stage build. Stage 1 compiles a static linux/amd64 binary; stage 2 is
# a minimal alpine runtime with ca-certificates + tzdata for HTTPS calls and
# correct timestamp handling.
#
# Build context: repo root (see docker-compose.yml). The Dockerfile copies the
# whole cmd/daily-report-runner module so go.mod + sources are available.
#
# Invoked from scripts/run_daily_quarantine.sh via `docker compose run --rm
# daily-report-runner`. Exits when the report has been sent (or failed).
# =============================================================================

FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /build
COPY cmd/daily-report-runner/go.mod ./
COPY cmd/daily-report-runner/go.sum* ./
RUN go mod download
COPY cmd/daily-report-runner/*.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -o /daily-report-runner .

FROM alpine:3.19
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /daily-report-runner /app/daily-report-runner
WORKDIR /app
CMD ["/app/daily-report-runner"]
