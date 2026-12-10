FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /ember ./cmd/ember

FROM alpine:3.20
COPY --from=build /ember /usr/local/bin/ember
WORKDIR /data
EXPOSE 6380
ENTRYPOINT ["ember", "-addr", ":6380", "-aof", "/data/appendonly.aof"]
