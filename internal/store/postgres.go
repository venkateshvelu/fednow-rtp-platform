package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "github.com/lib/pq"
)

// PostgresStore wraps PostgreSQL persistence (backed by migrations/001_init.sql).
// It embeds MemoryStore as a warm read-through cache for tables not yet migrated to full SQL queries
// and persists critical idempotency, payment, ledger, and WORM audit records directly to Postgres.
type PostgresStore struct {
	*MemoryStore
	db *sql.DB
}

// NewPostgresStore connects to PostgreSQL and verifies connectivity.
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
	return &PostgresStore{MemoryStore: NewMemoryStore(), db: db}, nil
}

// Close closes the underlying database pool.
func (p *PostgresStore) Close() error {
	return p.db.Close()
}

// SaveIdempotency writes the idempotency record to Postgres and cache.
func (p *PostgresStore) SaveIdempotency(ctx context.Context, rec IdempotencyRecord) error {
	if err := p.MemoryStore.SaveIdempotency(ctx, rec); err != nil {
		return err
	}
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO idempotency_keys (idempotency_key, msg_id, end_to_end_id, uetr, operation, status_code, response_body)
		 VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (idempotency_key) DO NOTHING`,
		rec.Key, rec.MsgID, rec.EndToEndID, rec.UETR, rec.Operation, rec.StatusCode, string(rec.Body),
	)
	return err
}

// AppendAudit persists an immutable WORM audit record to Postgres and cache.
func (p *PostgresStore) AppendAudit(ctx context.Context, e AuditEvent) error {
	if err := p.MemoryStore.AppendAudit(ctx, e); err != nil {
		return err
	}
	payloadBytes, _ := json.Marshal(e.Payload)
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO audit_events (event_id, uetr, rail, message_type, direction, actor, payload, raw_xml)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		e.EventID, e.UETR, e.Rail, e.MessageType, e.Direction, e.Actor, string(payloadBytes), e.RawXML,
	)
	return err
}
