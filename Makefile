SHELL := bash

PG_DSN ?= postgres://ledger:ledger@localhost:5433/ledger?sslmode=disable

.PHONY: up down migrate

up:
	docker compose up -d
	@printf 'waiting for postgres on :5433...\n'
	@for i in $$(seq 1 30); do \
	  if docker exec ledger-go-postgres pg_isready -U ledger -d ledger >/dev/null 2>&1; then \
	    echo "postgres is ready"; exit 0; \
	  fi; \
	  sleep 1; \
	done; \
	echo "postgres did not become ready" >&2; exit 1

down:
	docker compose down -v

migrate:
	go run ./cmd/migrate -dsn "$(PG_DSN)"
