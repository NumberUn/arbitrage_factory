FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /build
COPY go.mod ./
RUN go get github.com/gorilla/websocket@v1.5.3 \
    github.com/jackc/pgx/v5@v5.6.0 \
    github.com/redis/go-redis/v9@v9.5.1 \
    go.uber.org/zap@v1.27.0 \
    gopkg.in/yaml.v3@v3.0.1 && \
    go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -o /parser .
FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /parser /parser
VOLUME ["/app/configs"]
ENTRYPOINT ["/parser"]
