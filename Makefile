.PHONY: up down logs build test sit test-all fmt tidy db-check

# Load optional .env
-include .env
export

up:
	docker compose up -d --build
	@echo "Infrastructure & services starting:"
	@echo "  Dashboard UI:  http://localhost:8080/dashboard"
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

db-check:
	docker compose exec -T postgres psql -U payments -d fednow_rtp -c "\dt" -c "SELECT table_name, (xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', table_schema, table_name), false, true, '')))[1]::text::int AS row_count FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name;"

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
