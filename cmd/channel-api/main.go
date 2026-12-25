package main

import (
	"log/slog"
	"net/http"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/broker"
	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/services/channel"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
)

func main() {
	cfg := config.Load()
	var st store.Store = store.NewMemoryStore()
	if !cfg.UseInMemoryStore {
		pg, err := store.NewPostgresStore(cfg.PostgresDSN)
		if err != nil {
			slog.Warn("postgres unavailable, falling back to in-memory store", "error", err)
		} else {
			st = pg
			defer pg.Close()
		}
	}

	var br broker.MessageBroker = broker.NewMemoryBroker()
	if !cfg.UseInMemoryBroker {
		rmq, err := broker.NewRabbitMQBroker(cfg.RabbitMQURL)
		if err != nil {
			slog.Warn("rabbitmq unavailable, falling back to in-memory broker", "error", err)
		} else {
			br = rmq
			defer rmq.Close()
		}
	}

	cl := clients.NewPlatformClients(cfg.EnrichmentAPIURL, cfg.ScreeningAPIURL, cfg.LedgerAPIURL, cfg.NetworkGatewayURL)
	svc := channel.NewService(st, br, cl)
	slog.Info("channel-api listening", "addr", cfg.ChannelAPIAddr)
	if err := http.ListenAndServe(cfg.ChannelAPIAddr, svc.Handler()); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
