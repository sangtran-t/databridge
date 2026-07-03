.PHONY: up down build migrate setup lint test import-paysim swagger

up:
	docker compose up -d

down:
	docker compose down -v

build: swagger
	go build -o bin/api      ./cmd/api/...
	go build -o bin/worker   ./cmd/worker/...
	go build -o bin/importer ./cmd/importer/...

SWAG := $(shell go env GOPATH)/bin/swag

swagger:
	$(SWAG) init -g main.go -d cmd/api,internal/handler,internal/docs -o internal/docs/swagger --parseInternal --parseDependency --ot go,json,yaml

migrate:
	DB_DSN=postgres://databridge:databridge_secret@localhost:5432/databridge?sslmode=disable \
		go run cmd/api/main.go --migrate-only

setup:
	bash scripts/setup.sh

lint:
	golangci-lint run ./...

test:
	go test -race -cover ./...

import-paysim:
	go run cmd/importer/main.go \
		--file data/PS_20174392719_1491204439457_log.csv \
		--batch-size 500

import-paysim-small:
	go run cmd/importer/main.go \
		--file data/PS_20174392719_1491204439457_log.csv \
		--limit 10000 \
		--batch-size 500

# Run API server locally (requires Postgres and ES running)
run-api:
	go run cmd/api/main.go

# Run worker locally (requires Kafka, Postgres, and ES running)
run-worker:
	go run cmd/worker/main.go

# Check build without running
check:
	go build ./...
	go vet ./...

# Clean build artifacts
clean:
	rm -rf bin/
