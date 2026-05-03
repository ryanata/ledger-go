# ledger-go — Makefile
#
# All targets are reproducible. `make ci` runs the full pipeline that
# `.github/workflows/ci.yml` runs.

SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

PG_DSN ?= postgres://ledger:ledger@localhost:5433/ledger?sslmode=disable
GO     ?= go
GOFLAGS?= -trimpath

BIN := bin

.PHONY: help
help: ## list targets
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_.-]+:.*?## / {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: up
up: ## start postgres+prom+grafana
	docker compose up -d postgres
	@echo "waiting for postgres..."
	@until docker exec ledger-go-postgres pg_isready -U ledger -d ledger >/dev/null 2>&1; do sleep 0.5; done
	@echo "postgres ready on :5433"

.PHONY: up-full
up-full: ## start postgres + observability stack
	docker compose up -d
	@until docker exec ledger-go-postgres pg_isready -U ledger -d ledger >/dev/null 2>&1; do sleep 0.5; done

.PHONY: down
down: ## stop everything
	docker compose down

.PHONY: nuke
nuke: ## stop and delete pg data volume (DESTRUCTIVE)
	docker compose down -v

.PHONY: build
build: ## build all binaries
	mkdir -p $(BIN)
	$(GO) build $(GOFLAGS) -o $(BIN)/api          ./cmd/api
	$(GO) build $(GOFLAGS) -o $(BIN)/migrate      ./cmd/migrate
	$(GO) build $(GOFLAGS) -o $(BIN)/seed         ./cmd/seed
	$(GO) build $(GOFLAGS) -o $(BIN)/loadgen      ./cmd/loadgen
	$(GO) build $(GOFLAGS) -o $(BIN)/reconcile    ./cmd/reconcile
	$(GO) build $(GOFLAGS) -o $(BIN)/outboxrelay  ./cmd/outboxrelay

.PHONY: migrate
migrate: build ## apply schema migrations
	$(BIN)/migrate -dsn "$(PG_DSN)"

.PHONY: seed
seed: build ## seed accounts (default 10000)
	$(BIN)/seed -dsn "$(PG_DSN)" -accounts 10000

.PHONY: api
api: build ## run the HTTP API on :8080
	$(BIN)/api -dsn "$(PG_DSN)" -addr :8080

.PHONY: relay
relay: build ## run the WAL-based outbox relay
	$(BIN)/outboxrelay -dsn "$(PG_DSN)"

.PHONY: reconcile
reconcile: build ## run the reconciliation invariants checker
	$(BIN)/reconcile -dsn "$(PG_DSN)"

.PHONY: test
test: ## run unit + integration tests (postgres must be up)
	$(GO) test ./... -count=1 -race -p 1

.PHONY: prop
prop: ## run property-based tests (postgres must be up)
	$(GO) test ./test/property/... -v -count=1 -timeout 10m -p 1

.PHONY: prop-deep
prop-deep: ## run 50k-sequence property test (slow, ~10-20min)
	LEDGER_PROP_RUNS=50000 $(GO) test ./test/property/... -v -count=1 -timeout 60m -p 1

.PHONY: load-uniform load-zipfian load-storm load-overload
load-uniform: build ## sustained load, uniform random accounts (no overload)
	$(BIN)/loadgen -dsn "$(PG_DSN)" -api http://localhost:8080 -scenario uniform -rate 300 -duration 60s
load-zipfian: build ## sustained Zipfian s=1.2 (hot-key contention, no overload)
	$(BIN)/loadgen -dsn "$(PG_DSN)" -api http://localhost:8080 -scenario zipfian -rate 150 -duration 60s -zipf-s 1.2
load-storm: build ## 1 hot account, 50 rps (worst-case row-lock serialization)
	$(BIN)/loadgen -dsn "$(PG_DSN)" -api http://localhost:8080 -scenario storm -rate 50 -duration 60s -storm-hot-accounts 1
load-overload: build ## deliberate overload to find saturation point honestly
	$(BIN)/loadgen -dsn "$(PG_DSN)" -api http://localhost:8080 -scenario uniform -rate 2000 -duration 30s -client-timeout 30s

.PHONY: tla
tla: ## run TLC on the idempotency spec (requires java; brew install openjdk@17)
	@command -v java >/dev/null || { echo "java not found. brew install openjdk@17 and ensure /opt/homebrew/opt/openjdk@17/bin is on PATH" >&2; exit 1; }
	./scripts/run_tlc.sh specs/Idempotency.tla specs/Idempotency.cfg

.PHONY: lint
lint: ## go vet
	$(GO) vet ./...

.PHONY: tidy
tidy: ## go mod tidy
	$(GO) mod tidy

.PHONY: ci
ci: tidy lint build migrate test prop ## what CI runs

.PHONY: clean
clean: ## remove build artifacts
	rm -rf $(BIN) coverage.out coverage.html
