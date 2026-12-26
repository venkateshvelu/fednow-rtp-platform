package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/broker"
	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/services/channel"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
)

func main() {
	cfg := config.Load()
	_, logPath, closeLog := observability.InitLogger("channel-api", cfg.LogLevel, cfg.LogDir)
	defer closeLog()

	st, closeStore, err := store.OpenWithRetry(cfg, "channel-api")
	if err != nil {
		slog.Error("fatal_startup_error", "service", "channel-api", "error", err)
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

	temporalStatus := fmt.Sprintf("CONFIGURED (%s / %s)", cfg.TemporalAddress, cfg.TemporalNamespace)

	cl := clients.NewPlatformClients(cfg.EnrichmentAPIURL, cfg.ScreeningAPIURL, cfg.LedgerAPIURL, cfg.NetworkGatewayURL)
	svc := channel.NewService(st, br, cl)
	svc.SetRuntimeStatus(rabbitStatus, temporalStatus)

	observability.PrintBanner(observability.BannerInfo{
		Service:        "channel-api",
		Addr:           cfg.ChannelAPIAddr,
		DashboardURL:   "http://localhost" + cfg.ChannelAPIAddr + "/dashboard",
		LogLevel:       cfg.LogLevel,
		LogFile:        logPath,
		StorageMode:    st.StorageMode(),
		StorageDetail:  st.StorageDetail(),
		RabbitMQStatus: rabbitStatus,
		TemporalStatus: temporalStatus,
	})

	if err := http.ListenAndServe(cfg.ChannelAPIAddr, svc.Handler()); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
