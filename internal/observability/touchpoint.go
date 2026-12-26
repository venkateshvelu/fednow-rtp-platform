package observability

import (
	"time"
)

// TouchpointEvent records every hop a payment traverses across services, broker, Temporal, and DB.
type TouchpointEvent struct {
	EventID        string    `json:"event_id"`
	TraceID        string    `json:"trace_id,omitempty"`
	UETR           string    `json:"uetr,omitempty"`
	MsgID          string    `json:"msg_id,omitempty"`
	InstrID        string    `json:"instr_id,omitempty"`
	EndToEndID     string    `json:"end_to_end_id,omitempty"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
	Service        string    `json:"service"`
	Touchpoint     string    `json:"touchpoint"`
	Rail           string    `json:"rail,omitempty"`
	Direction      string    `json:"direction,omitempty"`
	Status         string    `json:"status"` // OK, PASS, HIT, MISS, REJECTED, HOLD, TIMEOUT, RETRY, ERROR, COMPENSATED
	Level          string    `json:"level"`  // DEBUG, INFO, WARN, ERROR
	LatencyMS      int64     `json:"latency_ms"`
	Summary        string    `json:"summary,omitempty"`
	Payload        any       `json:"payload,omitempty"`
	Error          string    `json:"error,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
}

// EventFilter filters touchpoint events for the observability API and dashboard.
type EventFilter struct {
	EndToEndID string
	UETR       string
	Service    string
	Level      string
	Touchpoint string
	Limit      int
}
