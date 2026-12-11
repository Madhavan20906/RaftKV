BIN := bin
GO  ?= go

.PHONY: build test test-short sim race bench chaos proto docker clean

build:
	$(GO) build -o $(BIN)/ ./cmd/...

test:
	$(GO) test ./...

test-short:
	$(GO) test -short ./...

race:
	$(GO) test -race ./...

# Thousands of randomized simulator runs: make sim SEEDS=5000
SEEDS ?= 2000
sim:
	RAFTKV_SEEDS=$(SEEDS) $(GO) test ./sim -run TestRandomized -v -timeout 60m

bench: build
	./scripts/bench.sh

chaos: build
	./$(BIN)/raftkv-chaos --server-bin ./$(BIN)/raftkv-server

proto:
	./scripts/gen-proto.sh

docker:
	docker compose -f deploy/docker-compose.yml up --build

clean:
	rm -rf $(BIN)
