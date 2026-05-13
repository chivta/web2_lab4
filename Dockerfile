FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY proto/ ./proto/
RUN go build -o webapp .

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/webapp .
COPY cert.pem key.pem ./
EXPOSE 8443
CMD ["./webapp"]
