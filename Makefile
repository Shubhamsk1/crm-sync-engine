.PHONY: up down migrate test lint build

up:
	docker compose up -d --wait

down:
	docker compose down -v

migrate:
	CRM_SYNC_ENV=$${CRM_SYNC_ENV:-local} go run ./cmd/migrate

test:
	go test -race -count=1 ./...

lint:
	golangci-lint run ./...

build:
	go build -o /dev/null ./...
