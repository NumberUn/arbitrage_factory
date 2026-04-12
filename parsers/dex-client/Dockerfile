FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /build
COPY go.mod ./
RUN go get github.com/ethereum/go-ethereum@v1.14.12 \
    github.com/jackc/pgx/v5@v5.6.0 \
    github.com/redis/go-redis/v9@v9.6.1 \
    go.uber.org/zap@v1.27.0 \
    gopkg.in/yaml.v3@v3.0.1 && \
    go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux \
    go build -a -installsuffix cgo -ldflags="-w -s" -o dex-client .
FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /build/dex-client /dex-client
ENTRYPOINT ["/dex-client"]
