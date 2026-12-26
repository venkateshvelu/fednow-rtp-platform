package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
)

// PostgresStore provides full PostgreSQL persistence for payments, idempotency_keys,
// ledger_accounts, ledger_entries, gl_entries, audit_events, and payment_touchpoints.
// It logs SQL errors loudly with context instead of swallowing failures silently.
type PostgresStore struct {
	*MemoryStore
	db     *sql.DB
	detail string
}

// NewPostgresStore connects to PostgreSQL, verifies connectivity, ensures the
// payment_touchpoints table exists, and seeds reference accounts if missing.
func NewPostgresStore(dsn string) (*PostgresStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	ps := &PostgresStore{
		MemoryStore: NewMemoryStore(),
		db:          db,
		detail:      observability.RedactDSN(dsn),
	}
	ps.ensureSchema(ctx)
	slog.Info("postgres_connected", "target", ps.detail)
	return ps, nil
}

// ensureSchema creates payment_touchpoints / reason_detail if upgrading an existing local volume.
func (p *PostgresStore) ensureSchema(ctx context.Context) {
	stmts := []string{
		`ALTER TABLE IF EXISTS payments ADD COLUMN IF NOT EXISTS reason_detail TEXT`,
		`CREATE TABLE IF NOT EXISTS payment_touchpoints (
			event_id TEXT PRIMARY KEY,
			trace_id TEXT, uetr TEXT, msg_id TEXT, instr_id TEXT, end_to_end_id TEXT,
			idempotency_key TEXT, service TEXT NOT NULL, touchpoint TEXT NOT NULL,
			rail TEXT, direction TEXT, status TEXT NOT NULL, level TEXT NOT NULL DEFAULT 'DEBUG',
			latency_ms BIGINT NOT NULL DEFAULT 0, summary TEXT, payload JSONB, error_msg TEXT,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`INSERT INTO ledger_accounts (account_id, routing_number, customer_name, tier, account_type, currency, status, available_balance, ledger_balance) VALUES
		  ('ACC-1001','021000021','Alice Johnson','CONSUMER','DDA','USD','ACTIVE',100000.00,100000.00),
		  ('ACC-1002','021000021','Bob Smith','CONSUMER','DDA','USD','ACTIVE',5000.00,5000.00),
		  ('ACC-SMB1','021000021','Acme Supply LLC','SMB','DDA','USD','ACTIVE',1000000.00,1000000.00),
		  ('ACC-CORP1','021000021','Global Treasury Corp','CORPORATE','DDA','USD','ACTIVE',50000000.00,50000000.00),
		  ('ACC-LOW','021000021','Low Balance User','CONSUMER','DDA','USD','ACTIVE',10.00,10.00),
		  ('ACC-CLOSED','021000021','Closed Account Holder','CONSUMER','DDA','USD','CLOSED',0.00,0.00),
		  ('ACC-FROZEN','021000021','Frozen Account Holder','CONSUMER','DDA','USD','FROZEN',2500.00,2500.00),
		  ('ACC-NOCREDIT','021000021','Restricted Credit User','CONSUMER','DDA','USD','POST_NO_CREDITS',500.00,500.00)
		ON CONFLICT (account_id) DO NOTHING`,
	}
	for _, stmt := range stmts {
		if _, err := p.db.ExecContext(ctx, stmt); err != nil {
			slog.Warn("postgres_ensure_schema_warn", "error", err)
		}
	}
}

func (p *PostgresStore) StorageMode() string   { return "POSTGRES" }
func (p *PostgresStore) StorageDetail() string { return p.detail }
func (p *PostgresStore) Close() error          { return p.db.Close() }

func (p *PostgresStore) GetTableCounts(ctx context.Context) map[string]int64 {
	tables := []string{"payments", "idempotency_keys", "ledger_accounts", "ledger_entries", "gl_entries", "audit_events", "payment_touchpoints", "rfp_requests", "investigations"}
	out := make(map[string]int64, len(tables))
	for _, tbl := range tables {
		var cnt int64
		if err := p.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tbl).Scan(&cnt); err != nil {
			slog.Error("postgres_count_error", "table", tbl, "error", err)
			out[tbl] = -1
			continue
		}
		out[tbl] = cnt
	}
	return out
}

func (p *PostgresStore) SaveIdempotency(ctx context.Context, rec IdempotencyRecord) error {
	_ = p.MemoryStore.SaveIdempotency(ctx, rec)
	body := string(rec.Body)
	if body == "" {
		body = "{}"
	}
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO idempotency_keys (idempotency_key, msg_id, end_to_end_id, uetr, operation, status_code, response_body)
		 VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb)
		 ON CONFLICT (idempotency_key) DO NOTHING`,
		rec.Key, rec.MsgID, rec.EndToEndID, rec.UETR, rec.Operation, rec.StatusCode, body,
	)
	if err != nil {
		slog.Error("postgres_save_idempotency_error", "idempotency_key", rec.Key, "uetr", rec.UETR, "error", err)
	}
	return err
}

func (p *PostgresStore) GetIdempotency(ctx context.Context, key string) (*IdempotencyRecord, bool) {
	var rec IdempotencyRecord
	var body []byte
	err := p.db.QueryRowContext(ctx,
		`SELECT idempotency_key, COALESCE(msg_id,''), COALESCE(end_to_end_id,''), COALESCE(uetr,''), operation, status_code, response_body, created_at
		 FROM idempotency_keys WHERE idempotency_key = $1`, key,
	).Scan(&rec.Key, &rec.MsgID, &rec.EndToEndID, &rec.UETR, &rec.Operation, &rec.StatusCode, &body, &rec.CreatedAt)
	if err == nil {
		rec.Body = body
		return &rec, true
	}
	if err != sql.ErrNoRows {
		slog.Error("postgres_get_idempotency_error", "idempotency_key", key, "error", err)
	}
	return p.MemoryStore.GetIdempotency(ctx, key)
}

func (p *PostgresStore) SavePayment(ctx context.Context, pay iso20022.CanonicalPayment) error {
	_ = p.MemoryStore.SavePayment(ctx, pay)
	rail := string(pay.Rail)
	if rail == "" {
		rail = "FEDNOW"
	}
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO payments (
			uetr, msg_id, instr_id, end_to_end_id, direction, rail, status, reason_code, reason_detail,
			amount, currency, debtor_name, debtor_account, debtor_rtn,
			creditor_name, creditor_account, creditor_rtn, remittance_info, related_rfp_id, original_uetr, raw_xml, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,NOW())
		ON CONFLICT (uetr) DO UPDATE SET
			rail = EXCLUDED.rail,
			status = EXCLUDED.status,
			reason_code = EXCLUDED.reason_code,
			reason_detail = EXCLUDED.reason_detail,
			raw_xml = COALESCE(NULLIF(EXCLUDED.raw_xml,''), payments.raw_xml),
			updated_at = NOW()`,
		pay.UETR, pay.MsgID, pay.InstrID, pay.EndToEndID, string(pay.Direction), rail, string(pay.Status),
		pay.ReasonCode, pay.ReasonDetail, pay.Amount, pay.Currency,
		pay.Debtor.Name, pay.Debtor.AccountNumber, pay.Debtor.RoutingNumber,
		pay.Creditor.Name, pay.Creditor.AccountNumber, pay.Creditor.RoutingNumber,
		pay.RemittanceInfo, pay.RelatedRfPID, pay.OriginalUETR, pay.RawXML,
	)
	if err != nil {
		slog.Error("postgres_save_payment_error", "uetr", pay.UETR, "end_to_end_id", pay.EndToEndID, "status", pay.Status, "error", err)
	}
	return err
}

func (p *PostgresStore) ListPayments(ctx context.Context) []iso20022.CanonicalPayment {
	rows, err := p.db.QueryContext(ctx,
		`SELECT uetr, msg_id, instr_id, end_to_end_id, direction, rail, status, COALESCE(reason_code,''), COALESCE(reason_detail,''),
		        amount, currency, debtor_name, debtor_account, debtor_rtn, creditor_name, creditor_account, creditor_rtn,
		        COALESCE(remittance_info,''), created_at, updated_at
		 FROM payments ORDER BY created_at DESC LIMIT 100`,
	)
	if err != nil {
		slog.Error("postgres_list_payments_error", "error", err)
		return p.MemoryStore.ListPayments(ctx)
	}
	defer rows.Close()
	var out []iso20022.CanonicalPayment
	for rows.Next() {
		var cp iso20022.CanonicalPayment
		var dir, rail, status string
		if err := rows.Scan(
			&cp.UETR, &cp.MsgID, &cp.InstrID, &cp.EndToEndID, &dir, &rail, &status, &cp.ReasonCode, &cp.ReasonDetail,
			&cp.Amount, &cp.Currency, &cp.Debtor.Name, &cp.Debtor.AccountNumber, &cp.Debtor.RoutingNumber,
			&cp.Creditor.Name, &cp.Creditor.AccountNumber, &cp.Creditor.RoutingNumber,
			&cp.RemittanceInfo, &cp.CreatedAt, &cp.UpdatedAt,
		); err != nil {
			slog.Error("postgres_scan_payment_error", "error", err)
			continue
		}
		cp.Direction = iso20022.Direction(dir)
		cp.Rail = iso20022.Rail(rail)
		cp.Status = iso20022.PaymentStatus(status)
		out = append(out, cp)
	}
	if len(out) == 0 {
		return p.MemoryStore.ListPayments(ctx)
	}
	return out
}

func (p *PostgresStore) UpdateAccount(ctx context.Context, acct Account) error {
	_ = p.MemoryStore.UpdateAccount(ctx, acct)
	_, err := p.db.ExecContext(ctx,
		`UPDATE ledger_accounts SET available_balance=$2, ledger_balance=$3, held_balance=$4, daily_sent=$5, updated_at=NOW()
		 WHERE account_id=$1`,
		acct.AccountID, acct.AvailableBalance, acct.LedgerBalance, acct.HeldBalance, acct.DailySent,
	)
	if err != nil {
		slog.Error("postgres_update_account_error", "account_id", acct.AccountID, "error", err)
	}
	return err
}

func (p *PostgresStore) SaveLedgerEntry(ctx context.Context, e LedgerEntry) error {
	_ = p.MemoryStore.SaveLedgerEntry(ctx, e)
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO ledger_entries (entry_id, idempotency_key, uetr, account_id, entry_type, amount, currency, status, gl_code)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		 ON CONFLICT (idempotency_key) DO NOTHING`,
		e.EntryID, e.IdempotencyKey, e.UETR, e.AccountID, e.EntryType, e.Amount, e.Currency, e.Status, e.GLCode,
	)
	if err != nil {
		slog.Error("postgres_save_ledger_entry_error", "entry_id", e.EntryID, "uetr", e.UETR, "error", err)
	}
	return err
}

func (p *PostgresStore) SaveGLEntry(ctx context.Context, g GLEntry) error {
	_ = p.MemoryStore.SaveGLEntry(ctx, g)
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO gl_entries (gl_entry_id, uetr, rail, gl_account, dc_indicator, amount, accounting_date)
		 VALUES ($1,$2,$3,$4,$5,$6,$7::date)
		 ON CONFLICT (gl_entry_id) DO NOTHING`,
		g.GLEntryID, g.UETR, g.Rail, g.GLAccount, g.DCIndicator, g.Amount, g.AccountingDate,
	)
	if err != nil {
		slog.Error("postgres_save_gl_entry_error", "gl_entry_id", g.GLEntryID, "uetr", g.UETR, "error", err)
	}
	return err
}

func (p *PostgresStore) AppendAudit(ctx context.Context, e AuditEvent) error {
	_ = p.MemoryStore.AppendAudit(ctx, e)
	payloadBytes, _ := json.Marshal(e.Payload)
	if len(payloadBytes) == 0 {
		payloadBytes = []byte("{}")
	}
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO audit_events (event_id, uetr, rail, message_type, direction, actor, payload, raw_xml)
		 VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8)
		 ON CONFLICT (event_id) DO NOTHING`,
		e.EventID, e.UETR, e.Rail, e.MessageType, e.Direction, e.Actor, string(payloadBytes), e.RawXML,
	)
	if err != nil {
		slog.Error("postgres_append_audit_error", "event_id", e.EventID, "uetr", e.UETR, "error", err)
	}
	return err
}

func (p *PostgresStore) SaveTouchpoint(ctx context.Context, e observability.TouchpointEvent) error {
	if e.EventID == "" {
		e.EventID = uuid.NewString()
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	if e.Level == "" {
		e.Level = "DEBUG"
	}
	_ = p.MemoryStore.SaveTouchpoint(ctx, e)
	payloadBytes, _ := json.Marshal(e.Payload)
	if len(payloadBytes) == 0 || string(payloadBytes) == "null" {
		payloadBytes = []byte("{}")
	}
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO payment_touchpoints (
			event_id, trace_id, uetr, msg_id, instr_id, end_to_end_id, idempotency_key,
			service, touchpoint, rail, direction, status, level, latency_ms, summary, payload, error_msg, created_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::jsonb,$17,$18)
		ON CONFLICT (event_id) DO NOTHING`,
		e.EventID, e.TraceID, e.UETR, e.MsgID, e.InstrID, e.EndToEndID, e.IdempotencyKey,
		e.Service, e.Touchpoint, e.Rail, e.Direction, e.Status, e.Level, e.LatencyMS,
		e.Summary, string(payloadBytes), e.Error, e.CreatedAt,
	)
	if err != nil {
		slog.Error("postgres_save_touchpoint_error", "event_id", e.EventID, "touchpoint", e.Touchpoint, "uetr", e.UETR, "error", err)
	}
	return err
}

func (p *PostgresStore) ListTouchpoints(ctx context.Context, f observability.EventFilter) []observability.TouchpointEvent {
	limit := f.Limit
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	query := `SELECT event_id, COALESCE(trace_id,''), COALESCE(uetr,''), COALESCE(msg_id,''), COALESCE(instr_id,''),
	                 COALESCE(end_to_end_id,''), COALESCE(idempotency_key,''), service, touchpoint,
	                 COALESCE(rail,''), COALESCE(direction,''), status, level, latency_ms,
	                 COALESCE(summary,''), COALESCE(payload,'{}'::jsonb), COALESCE(error_msg,''), created_at
	          FROM payment_touchpoints
	          WHERE ($1 = '' OR UPPER(end_to_end_id) = UPPER($1) OR UPPER(uetr) LIKE '%' || UPPER($1) || '%')
	            AND ($2 = '' OR UPPER(uetr) = UPPER($2))
	            AND ($3 = '' OR UPPER(service) = UPPER($3))
	            AND ($4 = '' OR UPPER(level) = UPPER($4))
	            AND ($5 = '' OR UPPER(touchpoint) LIKE '%' || UPPER($5) || '%')
	          ORDER BY created_at DESC LIMIT $6`
	rows, err := p.db.QueryContext(ctx, query, f.EndToEndID, f.UETR, f.Service, f.Level, f.Touchpoint, limit)
	if err != nil {
		slog.Error("postgres_list_touchpoints_error", "error", err)
		return p.MemoryStore.ListTouchpoints(ctx, f)
	}
	defer rows.Close()
	var out []observability.TouchpointEvent
	for rows.Next() {
		var e observability.TouchpointEvent
		var payloadBytes []byte
		if err := rows.Scan(
			&e.EventID, &e.TraceID, &e.UETR, &e.MsgID, &e.InstrID, &e.EndToEndID, &e.IdempotencyKey,
			&e.Service, &e.Touchpoint, &e.Rail, &e.Direction, &e.Status, &e.Level, &e.LatencyMS,
			&e.Summary, &payloadBytes, &e.Error, &e.CreatedAt,
		); err != nil {
			continue
		}
		if len(payloadBytes) > 0 {
			var obj any
			if json.Unmarshal(payloadBytes, &obj) == nil {
				e.Payload = obj
			}
		}
		out = append(out, e)
	}
	if len(out) == 0 {
		return p.MemoryStore.ListTouchpoints(ctx, f)
	}
	return out
}
