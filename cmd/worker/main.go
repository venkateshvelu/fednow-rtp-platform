package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/broker"
	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/store"
	ptemporal "github.com/bank/fednow-rtp-platform/internal/temporal"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	cfg := config.Load()

	var st store.Store = store.NewMemoryStore()
	if !cfg.UseInMemoryStore {
		pg, err := store.NewPostgresStore(cfg.PostgresDSN)
		if err != nil {
			slog.Warn("postgres unavailable, using in-memory store", "error", err)
		} else {
			st = pg
			defer pg.Close()
		}
	}

	var br broker.MessageBroker = broker.NewMemoryBroker()
	if !cfg.UseInMemoryBroker {
		rmq, err := broker.NewRabbitMQBroker(cfg.RabbitMQURL)
		if err != nil {
			slog.Warn("rabbitmq unavailable, using in-memory broker", "error", err)
		} else {
			br = rmq
			defer rmq.Close()
		}
	}

	// Start RabbitMQ consumer for notification events
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = br.Subscribe(ctx, broker.QueueNotifications, func(_ context.Context, msg broker.Message) error {
		slog.Info("notification_consumed", "id", msg.ID, "uetr", msg.UETR)
		return nil
	})

	// Connect to Temporal server
	tc, err := client.Dial(client.Options{
		HostPort:  cfg.TemporalAddress,
		Namespace: cfg.TemporalNamespace,
	})
	if err != nil {
		slog.Error("unable to connect to Temporal", "address", cfg.TemporalAddress, "error", err)
		os.Exit(1)
	}
	defer tc.Close()

	cl := clients.NewPlatformClients(cfg.EnrichmentAPIURL, cfg.ScreeningAPIURL, cfg.LedgerAPIURL, cfg.NetworkGatewayURL)
	acts := &ptemporal.Activities{Clients: cl, Store: st, Broker: br}

	w := worker.New(tc, ptemporal.TaskQueue, worker.Options{})
	w.RegisterWorkflow(ptemporal.OutboundPaymentWorkflow)
	w.RegisterWorkflow(ptemporal.InboundPaymentWorkflow)
	w.RegisterWorkflow(ptemporal.ReturnPaymentWorkflow)
	w.RegisterWorkflow(ptemporal.LiquidityReconWorkflow)
	w.RegisterWorkflow(ptemporal.HealthCheckWorkflow)
	w.RegisterActivity(acts)

	slog.Info("temporal worker started", "task_queue", ptemporal.TaskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		slog.Error("worker stopped with error", "error", err)
		os.Exit(1)
	}
}
