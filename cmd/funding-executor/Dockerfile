# =============================================================================
# funding-executor — single-position funding-rate arbitrage executor.
#
# Multi-stage build. Stage 1 compiles a static linux/amd64 binary; stage 2 is
# a minimal alpine runtime with ca-certificates + tzdata for HTTPS calls and
# correct timestamp handling against exchange APIs.
#
# Build context: repo root (see docker-compose.yml). The Dockerfile copies the
# whole cmd/funding-executor module so go.mod + sources are available.
# =============================================================================

FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /build
COPY cmd/funding-executor/go.mod ./
COPY cmd/funding-executor/go.sum* ./
RUN go mod download
COPY cmd/funding-executor/*.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -o /funding-executor .

FROM alpine:3.19
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /funding-executor /app/funding-executor
WORKDIR /app
CMD ["/app/funding-executor", "monitor"]
