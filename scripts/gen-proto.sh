#!/usr/bin/env bash
# Regenerates the Go code for proto/raftkv.proto.
# Needs protoc, protoc-gen-go and protoc-gen-go-grpc on PATH:
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
set -euo pipefail
cd "$(dirname "$0")/.."
protoc --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  proto/raftkv.proto
mv proto/raftkv.pb.go proto/raftkv_grpc.pb.go proto/raftkvpb/
