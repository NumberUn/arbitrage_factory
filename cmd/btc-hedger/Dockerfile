# =============================================================================
# btc-hedger — standing XBTUSD-short auto-hedger for BitMEX BTC collateral.
#
# Multi-stage build. Stage 1 compiles a static linux/amd64 binary; stage 2 is
# a minimal alpine runtime with ca-certificates + tzdata for HTTPS calls and
# correct timestamp handling against BitMEX REST.
#
# Build context: repo root (see docker-compose.yml). The Dockerfile copies the
# whole cmd/btc-hedger module so go.mod + sources are available.
# =============================================================================

FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /build
COPY cmd/btc-hedger/go.mod ./
COPY cmd/btc-hedger/go.sum* ./
RUN go mod download
COPY cmd/btc-hedger/*.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -o /btc-hedger .

FROM alpine:3.19
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /btc-hedger /app/btc-hedger
WORKDIR /app
CMD ["/app/btc-hedger", "run"]
