FROM golang:1.23-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /build
COPY go.mod ./
COPY *.go ./
ENV GONOSUMDB=* GONOSUMCHECK=*
RUN go mod tidy && go mod download
RUN CGO_ENABLED=0 GOOS=linux \
    go build -a -installsuffix cgo -ldflags="-w -s" -o dex-client .
FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /build/dex-client /dex-client
ENTRYPOINT ["/dex-client"]
