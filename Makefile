GO       ?= go
BIN_DIR  ?= bin
BINARY   ?= $(BIN_DIR)/raftlet
PKG      := ./...

# Seeds for the randomized simulation suite. Raise it for a longer soak:
#   make soak SEEDS=200
SEEDS ?= 12

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## Build the raftlet binary into bin/
	$(GO) build -o $(BINARY) ./cmd/raftlet

.PHONY: test
test: ## Run the full test suite with the race detector
	$(GO) test $(PKG) -race -count=1

.PHONY: test-short
test-short: ## Run the fast subset of the tests
	$(GO) test $(PKG) -short -count=1

.PHONY: soak
soak: ## Run the simulation suite across many seeds (SEEDS=200 make soak)
	RAFTLET_SEEDS=$(SEEDS) $(GO) test ./internal/simulation/ -race -count=1 -run TestChaos -v

.PHONY: cover
cover: ## Produce a coverage profile and print the per-package summary
	$(GO) test $(PKG) -coverprofile=coverage.out -covermode=atomic
	$(GO) tool cover -func=coverage.out | tail -n 1

.PHONY: lint
lint: ## Run gofmt and go vet
	@unformatted=$$(gofmt -l $$($(GO) list -f '{{.Dir}}' $(PKG))); \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt needed for:"; echo "$$unformatted"; exit 1; \
	fi
	$(GO) vet $(PKG)

.PHONY: fmt
fmt: ## Format the source
	gofmt -w $$($(GO) list -f '{{.Dir}}' $(PKG))

.PHONY: proto
proto: ## Regenerate the protobuf code (requires protoc and the Go plugins)
	protoc --proto_path=proto \
		--go_out=. --go_opt=module=github.com/jereenv/raftlet \
		--go-grpc_out=. --go-grpc_opt=module=github.com/jereenv/raftlet \
		proto/raftpb/raft.proto proto/kvpb/kv.proto

.PHONY: run
run: ## Run a 3-node cluster in Docker Compose
	docker compose up --build

.PHONY: down
down: ## Stop the Docker Compose cluster and remove its volumes
	docker compose down -v

.PHONY: demo
demo: ## Run the failover walkthrough against a running Compose cluster
	./scripts/demo.sh

.PHONY: clean
clean: ## Remove build artefacts
	rm -rf $(BIN_DIR) coverage.out
