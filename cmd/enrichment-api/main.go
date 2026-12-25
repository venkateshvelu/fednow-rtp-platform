package main

import (
	"log/slog"
	"net/http"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/services/enrichment"
	"github.com/bank/fednow-rtp-platform/internal/store"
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
	svc := enrichment.NewService(cfg, st)
	slog.Info("enrichment-api listening", "addr", cfg.EnrichmentAPIAddr)
	if err := http.ListenAndServe(cfg.EnrichmentAPIAddr, svc.Handler()); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
