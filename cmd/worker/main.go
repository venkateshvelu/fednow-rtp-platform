package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/broker"
	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/store"
	ptemporal "github.com/bank/fednow-rtp-platform/internal/temporal"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	cfg := config.Load()
	_, logPath, closeLog := observability.InitLogger("worker", cfg.LogLevel, cfg.LogDir)
	defer closeLog()

	st, closeStore, err := store.OpenWithRetry(cfg, "worker")
	if err != nil {
		slog.Error("fatal_startup_error", "service", "worker", "error", err)
		fmt.Fprintf(os.Stderr, "\nFATAL: %v\n\n", err)
		os.Exit(1)
	}
	defer closeStore()

	var br broker.MessageBroker = broker.NewMemoryBroker()
	rabbitStatus := "IN-MEMORY (USE_IN_MEMORY_BROKER=true)"
	if !cfg.UseInMemoryBroker {
		rmq, err := broker.NewRabbitMQBroker(cfg.RabbitMQURL)
		if err != nil {
			rabbitStatus = fmt.Sprintf("IN-MEMORY FALLBACK (%v)", err)
			slog.Warn("rabbitmq_fallback_to_memory", "error", err)
		} else {
			br = rmq
			rabbitStatus = "CONNECTED"
			defer rmq.Close()
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = br.Subscribe(ctx, broker.QueueNotifications, func(_ context.Context, msg broker.Message) error {
		slog.Info("notification_consumed", "id", msg.ID, "uetr", msg.UETR)
		return nil
	})

	tc, err := client.Dial(client.Options{
		HostPort:  cfg.TemporalAddress,
		Namespace: cfg.TemporalNamespace,
	})
	if err != nil {
		slog.Error("unable to connect to Temporal", "address", cfg.TemporalAddress, "error", err)
		os.Exit(1)
	}
	defer tc.Close()
	temporalStatus := fmt.Sprintf("CONNECTED (%s / %s)", cfg.TemporalAddress, cfg.TemporalNamespace)

	observability.PrintBanner(observability.BannerInfo{
		Service:        "worker",
		LogLevel:       cfg.LogLevel,
		LogFile:        logPath,
		StorageMode:    st.StorageMode(),
		StorageDetail:  st.StorageDetail(),
		RabbitMQStatus: rabbitStatus,
		TemporalStatus: temporalStatus,
	})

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
