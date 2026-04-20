FROM golang:1.23-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /build
COPY go.mod ./
COPY go.sum* ./
RUN go mod tidy && go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -o /trader .

FROM alpine:3.19
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /trader /trader
RUN mkdir -p /app/configs /data
VOLUME ["/app/configs", "/data"]
WORKDIR /data
ENTRYPOINT ["/trader"]
