package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// RabbitMQBroker implements MessageBroker over AMQP 0.9.1 with durable exchanges,
// TTL-based retry queues, and a Dead-Letter Queue (DLQ).
type RabbitMQBroker struct {
	conn    *amqp.Connection
	ch      *amqp.Channel
	mu      sync.Mutex
	seenIDs map[string]bool
	dlq     []Message
}

// NewRabbitMQBroker connects to RabbitMQ and declares the topology.
func NewRabbitMQBroker(url string) (*RabbitMQBroker, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("rabbitmq dial: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq channel: %w", err)
	}
	r := &RabbitMQBroker{
		conn:    conn,
		ch:      ch,
		seenIDs: make(map[string]bool),
	}
	if err := r.declareTopology(); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

func (r *RabbitMQBroker) declareTopology() error {
	for _, ex := range []string{ExchangePayments, ExchangeRetry, ExchangeDLX} {
		if err := r.ch.ExchangeDeclare(ex, "topic", true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare exchange %s: %w", ex, err)
		}
	}
	// Primary durable queues with DLX pointing to retry/DLQ
	queues := []string{QueueOutboundIntake, QueueInboundIntake, QueueNotifications}
	for _, q := range queues {
		if _, err := r.ch.QueueDeclare(q, true, false, false, false, amqp.Table{
			"x-dead-letter-exchange":    ExchangeDLX,
			"x-dead-letter-routing-key": QueueDLQ,
		}); err != nil {
			return fmt.Errorf("declare queue %s: %w", q, err)
		}
		if err := r.ch.QueueBind(q, q, ExchangePayments, false, nil); err != nil {
			return err
		}
	}
	// Retry queue with 5s TTL returning back to main exchange
	if _, err := r.ch.QueueDeclare(QueueRetry, true, false, false, false, amqp.Table{
		"x-message-ttl":          int32(5000),
		"x-dead-letter-exchange": ExchangePayments,
	}); err != nil {
		return err
	}
	if err := r.ch.QueueBind(QueueRetry, "#", ExchangeRetry, false, nil); err != nil {
		return err
	}
	// Dead-letter queue
	if _, err := r.ch.QueueDeclare(QueueDLQ, true, false, false, false, nil); err != nil {
		return err
	}
	return r.ch.QueueBind(QueueDLQ, QueueDLQ, ExchangeDLX, false, nil)
}

func (r *RabbitMQBroker) Publish(ctx context.Context, exchange, routingKey string, msg Message) error {
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now().UTC()
	}
	body, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return r.ch.PublishWithContext(ctx, exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    msg.ID,
		Timestamp:    msg.Timestamp,
		Body:         body,
	})
}

func (r *RabbitMQBroker) Subscribe(ctx context.Context, queue string, handler Handler) error {
	msgs, err := r.ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-msgs:
				if !ok {
					return
				}
				var msg Message
				if err := json.Unmarshal(d.Body, &msg); err != nil {
					_ = d.Nack(false, false) // send poison message directly to DLQ
					continue
				}
				// Consumer dedup
				r.mu.Lock()
				if msg.ID != "" && r.seenIDs[msg.ID] {
					r.mu.Unlock()
					_ = d.Ack(false)
					continue
				}
				if msg.ID != "" {
					r.seenIDs[msg.ID] = true
				}
				r.mu.Unlock()

				if err := handler(ctx, msg); err != nil {
					if msg.MaxRetries == 0 {
						msg.MaxRetries = 3
					}
					if msg.Attempt+1 < msg.MaxRetries {
						msg.Attempt++
						_ = r.Publish(ctx, ExchangeRetry, d.RoutingKey, msg)
						_ = d.Ack(false)
					} else {
						msg.Error = err.Error()
						r.mu.Lock()
						r.dlq = append(r.dlq, msg)
						r.mu.Unlock()
						_ = d.Nack(false, false) // DLQ
					}
					continue
				}
				_ = d.Ack(false)
			}
		}
	}()
	return nil
}

func (r *RabbitMQBroker) DLQMessages() []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Message, len(r.dlq))
	copy(out, r.dlq)
	return out
}

func (r *RabbitMQBroker) Close() error {
	if r.ch != nil {
		_ = r.ch.Close()
	}
	if r.conn != nil {
		return r.conn.Close()
	}
	return nil
}
