FROM golang:1.23-alpine AS builder

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY . .
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o /ingestion-api .

FROM alpine:3.20

RUN apk --no-cache add ca-certificates
WORKDIR /root/
COPY --from=builder /ingestion-api .

EXPOSE 8080

CMD ["./ingestion-api"]
