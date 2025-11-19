FROM golang:1.23.3-alpine AS build
RUN apk add --no-cache git
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

WORKDIR /app/cmd/readmodel
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /readmodel .

FROM alpine:3.18
COPY --from=build /readmodel /readmodel
EXPOSE 8091
ENTRYPOINT ["/readmodel"]
