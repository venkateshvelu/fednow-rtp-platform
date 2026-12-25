.PHONY: up down logs build test sit fmt tidy

# Load optional .env
-include .env
export

up:
	docker compose up -d --build
	@echo "Infrastructure & services starting:"
	@echo "  RabbitMQ UI:   http://localhost:15672 (guest/guest)"
	@echo "  Temporal UI:   http://localhost:8088"
	@echo "  Channel API:   http://localhost:8080/health"
	@echo "  Enrichment:    http://localhost:8081/health"
	@echo "  Screening:     http://localhost:8082/health"
	@echo "  Ledger API:    http://localhost:8083/health"
	@echo "  Network GW:    http://localhost:8084/health"

down:
	docker compose down -v

logs:
	docker compose logs -f

build:
	go build ./...

test:
	go test -v ./pkg/... ./internal/...

sit:
	go test -v -race ./tests/sit/...

test-all:
	go test -v ./...

fmt:
	gofmt -s -w .

tidy:
	go mod tidy
