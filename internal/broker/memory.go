package broker

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// MemoryBroker implements MessageBroker with consumer deduplication, retry backoff,
// and Dead-Letter Queue (DLQ) routing for fast CI/VM SIT tests without Docker.
type MemoryBroker struct {
	mu         sync.Mutex
	handlers   map[string]Handler
	seenIDs    map[string]bool
	published  []Message
	dlq        []Message
	retryDelay time.Duration
}

// NewMemoryBroker returns a new in-memory broker.
func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{
		handlers:   make(map[string]Handler),
		seenIDs:    make(map[string]bool),
		retryDelay: 5 * time.Millisecond,
	}
}

func (b *MemoryBroker) Subscribe(_ context.Context, queue string, handler Handler) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handlers[queue] = handler
	slog.Debug("broker_subscribe", "broker", "memory", "queue", queue)
	return nil
}

func (b *MemoryBroker) Publish(ctx context.Context, exchange string, routingKey string, msg Message) error {
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now().UTC()
	}
	if msg.MaxRetries == 0 {
		msg.MaxRetries = 3
	}

	b.mu.Lock()
	// Consumer idempotency deduplication by Message.ID
	if msg.ID != "" && b.seenIDs[msg.ID] {
		b.mu.Unlock()
		slog.Debug("broker_dedup_hit", "broker", "memory", "exchange", exchange, "routing_key", routingKey, "msg_id", msg.ID, "uetr", msg.UETR)
		return nil
	}
	if msg.ID != "" {
		b.seenIDs[msg.ID] = true
	}
	b.published = append(b.published, msg)
	handler := b.handlers[routingKey]
	b.mu.Unlock()

	slog.Debug("broker_publish", "broker", "memory", "exchange", exchange, "routing_key", routingKey, "msg_id", msg.ID, "uetr", msg.UETR)

	if handler == nil {
		return nil
	}

	// Execute with retry/backoff, routing poison messages to DLQ on exhaustion
	var lastErr error
	for attempt := 1; attempt <= msg.MaxRetries; attempt++ {
		msg.Attempt = attempt
		slog.Debug("broker_consume", "broker", "memory", "queue", routingKey, "msg_id", msg.ID, "uetr", msg.UETR, "attempt", attempt)
		if err := handler(ctx, msg); err != nil {
			lastErr = err
			slog.Warn("broker_consume_retry", "broker", "memory", "queue", routingKey, "msg_id", msg.ID, "uetr", msg.UETR, "attempt", attempt, "error", err)
			time.Sleep(b.retryDelay * time.Duration(attempt))
			continue
		}
		return nil
	}

	msg.Error = lastErr.Error()
	b.mu.Lock()
	b.dlq = append(b.dlq, msg)
	b.mu.Unlock()
	slog.Error("broker_dlq_routed", "broker", "memory", "queue", routingKey, "msg_id", msg.ID, "uetr", msg.UETR, "error", lastErr)
	return lastErr
}

func (b *MemoryBroker) DLQMessages() []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Message, len(b.dlq))
	copy(out, b.dlq)
	return out
}

func (b *MemoryBroker) PublishedMessages() []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Message, len(b.published))
	copy(out, b.published)
	return out
}

func (b *MemoryBroker) Close() error {
	return nil
}
