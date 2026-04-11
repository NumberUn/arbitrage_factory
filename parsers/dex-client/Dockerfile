# Build stage
FROM golang:1.22-alpine AS builder

RUN apk add --no-cache git ca-certificates

WORKDIR /build

# Copy go.mod first — separate layer for dep caching
COPY go.mod ./

# go mod tidy generates go.sum + downloads all deps
# This layer is cached as long as go.mod doesn't change
RUN go mod tidy && go mod download

# Copy source and build
COPY *.go ./

RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -ldflags="-w -s" -o dex-client .

# Final stage
FROM scratch

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /build/dex-client /dex-client

ENTRYPOINT ["/dex-client"]
