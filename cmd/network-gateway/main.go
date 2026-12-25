package main

import (
	"log/slog"
	"net/http"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/services/gateway"
)

func main() {
	cfg := config.Load()
	svc := gateway.NewService()
	slog.Info("network-gateway listening", "addr", cfg.NetworkGatewayAddr)
	if err := http.ListenAndServe(cfg.NetworkGatewayAddr, svc.Handler()); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
