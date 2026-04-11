# =============================================================================
# Go Parser — Multi-stage build
# Final image: ~15MB (scratch + static binary)
# =============================================================================

# --- Build stage ---
FROM golang:1.22-alpine AS builder

RUN apk add --no-cache git ca-certificates

WORKDIR /build

# Cache dependencies — go mod tidy generates go.sum if missing
COPY go.mod ./
RUN go mod tidy && go mod download

# Build static binary
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -o /parser .

# --- Runtime stage ---
FROM scratch

# TLS certificates for WebSocket connections
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

# Binary
COPY --from=builder /parser /parser

# Config mount point
VOLUME ["/app/configs"]

ENTRYPOINT ["/parser"]
