package broker

import (
	"context"
	"time"
)

// Exchange & Queue topology matching RabbitMQ DLX/TTL retry design.
const (
	ExchangePayments      = "payments.events"
	ExchangeRetry         = "payments.retry"
	ExchangeDLX           = "payments.dlx"

	QueueOutboundIntake   = "payments.outbound.intake"
	QueueInboundIntake    = "payments.inbound.intake"
	QueueNotifications    = "payments.notifications"
	QueueRetry            = "payments.retry.ttl"
	QueueDLQ              = "payments.dlq"
)

// Message represents a broker envelope with idempotency and retry metadata.
type Message struct {
	ID         string            `json:"id"`
	RoutingKey string            `json:"routing_key"`
	UETR       string            `json:"uetr,omitempty"`
	Payload    []byte            `json:"payload"`
	Headers    map[string]string `json:"headers,omitempty"`
	Attempt    int               `json:"attempt"`
	MaxRetries int               `json:"max_retries"`
	Error      string            `json:"error,omitempty"`
	Timestamp  time.Time         `json:"timestamp"`
}

// Handler processes a consumed message. Returning an error triggers retry-with-backoff and then DLQ.
type Handler func(ctx context.Context, msg Message) error

// MessageBroker abstracts RabbitMQ AMQP and an in-memory test broker.
type MessageBroker interface {
	Publish(ctx context.Context, exchange, routingKey string, msg Message) error
	Subscribe(ctx context.Context, queue string, handler Handler) error
	DLQMessages() []Message
	Close() error
}
