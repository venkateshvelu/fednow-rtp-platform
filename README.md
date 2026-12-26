# Bank FedNow & TCH RTP Platform (Go + Temporal + REST + RabbitMQ)

Complete local runnable implementation aligned with the Bank FedNow & TCH RTP BRD (`BR-001`–`BR-028`) and User Stories (`US-001`–`US-036`). Designed for **MacBook Pro (Apple Silicon & Intel)**.

## Architecture & Services

| Service | Default Port | Responsibility |
|---|---|---|
| `channel-api` | `:8080` | Unified REST API for `pain.001`, inbound `pacs.008` (JSON/XML), RfP (`pain.013`/`pain.014`/`camt.055`), Returns (`pacs.004`), Recalls/RFI (`camt.056`/`camt.029`/`camt.026`/`camt.028`), `pacs.028`, Liquidity/Recon (`camt.052`/`camt.053`/`camt.054`/`pacs.009`), Network Health (`admi.004`), Pre-validation, Alias Lookup, Disputes, Audit & **embedded Observability Dashboard** (`/dashboard`) |
| `enrichment-api` | `:8081` | Participant directory cache & sync, smart rail selection (FedNow vs. RTP), $10M cap + Consumer/SMB/Corporate tier limits, alias/proxy resolution |
| `screening-api` | `:8082` | Real-time OFAC/SDN sanctions screening, AML/BSA flagging, fraud scoring (deterministic hooks) |
| `ledger-api` | `:8083` | Core posting / shadow memo-ledger with atomic memo-hold, hard-post, release/reversal, inbound credit, return debit, GL entries, strict idempotency |
| `network-gateway` | `:8084` | Simulated FedNow & TCH RTP gateway: `pacs.008` → `pacs.002`, simulated timeouts & RJCT codes, `pacs.028` journal, RfP, returns, recalls, RFI, `admi.004` echo/ping, circuit breaker |
| `worker` | — | Temporal Go SDK worker executing durable Saga, Inbound, Return, Liquidity/Recon, and HealthCheck workflows + RabbitMQ consumers |

## Quick Start (MacBook Pro)

### 1. Prerequisites
- Go 1.23+ (`brew install go`)
- Docker Desktop for Mac (Apple Silicon or Intel)

### 2. Start Local Infrastructure
```bash
cp .env.example .env
make up
```
- **Observability Dashboard**: http://localhost:8080/dashboard (`/` redirects here)
- **RabbitMQ Management UI**: http://localhost:15672 (`guest` / `guest`)
- **Temporal Web UI**: http://localhost:8088
- **Postgres**: `localhost:5432` (`payments` / `payments`, DB: `fednow_rtp`)

### 3. Run Unit & SIT Tests (Zero Docker Required)
```bash
make build
make test
make sit
```

### 4. Run Services Locally (separate terminals)
Each service automatically loads `.env`, retries Postgres connection up to 5 times with backoff, and prints a clear startup banner showing **exact storage mode** (`POSTGRES CONNECTED: <host>/<db>` vs `IN-MEMORY FALLBACK: <reason>`), RabbitMQ status, Temporal status, log level, and log file path (passwords are never logged).
```bash
go run ./cmd/enrichment-api
go run ./cmd/screening-api
go run ./cmd/ledger-api
go run ./cmd/network-gateway
go run ./cmd/channel-api
go run ./cmd/worker
```

## Observability Dashboard, Logs & Postgres Verification

- **Dashboard UI**: Open **http://localhost:8080/dashboard** to see:
  - Live **Postgres / RabbitMQ / Temporal** status bar + storage mode (`POSTGRES` vs `IN-MEMORY`) and live DB table row counts.
  - **Payment Flow Visualizer**: click any payment (`end_to_end_id` / `uetr`) to inspect every touch point step by step with status color coding, latency (ms), timestamps, and expandable payload/error details.
  - **Live Touch-Point Debug Log Feed**: filterable by `end_to_end_id`, `uetr`, `service`, `level`, and `touchpoint`, with a 2-second auto-refresh toggle.
- **Read-Only Observability API**:
  - `GET /api/v1/observability/health`
  - `GET /api/v1/observability/events?end_to_end_id=...&uetr=...&service=...&level=...&touchpoint=...&limit=100`
  - `GET /api/v1/observability/payments?limit=50`
  - `GET /api/v1/observability/payments/{end_to_end_id}/flow`
- **Structured Debug Logs**:
  - Controlled via `LOG_LEVEL=debug` (default `debug`) and `LOG_DIR=./logs`.
  - JSON logs are teed to **both** stdout (your VS Code terminal) **and** `./logs/<service>.log`.
  - Correlation fields (`trace_id`, `uetr`, `msg_id`, `instr_id`, `end_to_end_id`, `idempotency_key`) are propagated across HTTP headers and recorded in the `payment_touchpoints` table.
- **Postgres Persistence & `REQUIRE_POSTGRES`**:
  - `USE_IN_MEMORY_STORE` now defaults to `false` (attempts Postgres automatically).
  - Set `REQUIRE_POSTGRES=true` (recommended in `.env` for local Docker dev) to **fail fast on startup** instead of falling back to in-memory storage if Postgres is unreachable.
  - Inspect live Postgres table row counts anytime with:
    ```bash
    make db-check
    ```

## Seeded Test Data

| Account ID | Tier | Status | Balance | Purpose |
|---|---|---|---|---|
| `ACC-1001` | CONSUMER | ACTIVE | $100,000 | Standard outbound debtor ($25K/tx, $50K/day) |
| `ACC-1002` | CONSUMER | ACTIVE | $5,000 | Standard inbound creditor |
| `ACC-SMB1` | SMB | ACTIVE | $1,000,000 | SMB tier ($250K/tx, $500K/day) |
| `ACC-CORP1` | CORPORATE | ACTIVE | $50,000,000 | Corporate tier ($10M/tx cap) |
| `ACC-LOW` | CONSUMER | ACTIVE | $10 | Insufficient funds (`AM04`) |
| `ACC-CLOSED` | CONSUMER | CLOSED | $0 | Closed account (`AC04`) |
| `ACC-FROZEN` | CONSUMER | FROZEN | $2,500 | Frozen account (`AC06`) |
| `ACC-NOCREDIT` | CONSUMER | POST_NO_CREDITS | $500 | Credit-restricted account (`AC06`) |

**Deterministic Screening & Gateway Hooks**
- Name/remittance containing `SANCTION`, `OFAC`, or `SDN` → `BLOCK_HIT` (`RR04`)
- Name/remittance containing `FRAUD` → `BLOCK_HIT` (`FRAD`)
- Name/remittance containing `REVIEW` or `HOLD` → `REVIEW_HOLD`
- Remittance containing `SIM_RJCT` → simulated network `pacs.002 RJCT` (releases memo-hold)
- Remittance containing `SIM_TIMEOUT` → simulated HTTP 504 timeout triggering `pacs.028` recovery

## Sample `curl` Requests

### Outbound Send (`pain.001` → `pacs.008` + Smart Routing + Idempotency)
```bash
curl -sS -X POST http://localhost:8080/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: idem-demo-001" \
  -d '{
    "msg_id": "MSG-DEMO-001",
    "end_to_end_id": "E2E-DEMO-001",
    "amount": 500.00,
    "currency": "USD",
    "debtor": {"name": "Alice Johnson", "account_number": "ACC-1001", "routing_number": "021000021"},
    "creditor": {"name": "Bob Supplier", "account_number": "999888777", "routing_number": "026009593"},
    "remittance_info": "Invoice 2026-01"
  }' | jq .
```

### Check Observability Flow & Table Counts
```bash
curl -sS http://localhost:8080/api/v1/observability/health | jq .
curl -sS http://localhost:8080/api/v1/observability/payments/E2E-DEMO-001/flow | jq .
```

### Inbound `pacs.008` Receive (JSON)
```bash
curl -sS -X POST http://localhost:8080/api/v1/inbound/pacs008 \
  -H "Content-Type: application/json" \
  -d '{
    "msg_id": "MSG-IN-001",
    "instr_id": "INSTR-IN-001",
    "end_to_end_id": "E2E-IN-001",
    "rail": "FEDNOW",
    "amount": 750.00,
    "currency": "USD",
    "debtor": {"name": "External Sender", "account_number": "EXT-1", "routing_number": "071000013"},
    "creditor": {"name": "Bob Smith", "account_number": "ACC-1002", "routing_number": "021000021"}
  }' | jq .
```

### Request for Payment (`pain.013`) & Partial Pay (`pain.014`)
```bash
curl -sS -X POST http://localhost:8080/api/v1/rfp \
  -H "Content-Type: application/json" \
  -d '{
    "msg_id": "RFP-M1",
    "rail": "FEDNOW",
    "amount": 400.00,
    "allow_partial": true,
    "creditor": {"name": "Acme Supply LLC", "account_number": "ACC-SMB1", "routing_number": "071000013"},
    "debtor": {"name": "Alice Johnson", "account_number": "ACC-1001", "routing_number": "021000021"},
    "remittance_info": "INV-9001"
  }' | jq .
```

### Network Health (`admi.004` Echo) & Pre-Validation
```bash
curl -sS http://localhost:8080/api/v1/health/network | jq .
curl -sS "http://localhost:8080/api/v1/prevalidate?rtn=026009593&account=12345" | jq .
```
