# Build stage
FROM golang:1.23.3-alpine AS build
RUN apk add --no-cache git
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
COPY config ./config

RUN ls -R /app   # debug
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /mock-service ./cmd/mock-service

# Final stage
FROM alpine:latest
WORKDIR /app
COPY --from=build /mock-service .
EXPOSE 8094
CMD ["./mock-service"]
