# syntax=docker/dockerfile:1
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/raftkv-server ./cmd/raftkv-cli ./cmd/raftkv-bench

FROM alpine:3.20
RUN adduser -D -u 10001 raftkv && mkdir /data && chown raftkv /data
COPY --from=build /out/ /usr/local/bin/
USER raftkv
VOLUME /data
EXPOSE 7000 9100
ENTRYPOINT ["raftkv-server"]
