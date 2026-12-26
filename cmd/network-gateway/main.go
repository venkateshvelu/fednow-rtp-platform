package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/services/gateway"
	"github.com/bank/fednow-rtp-platform/internal/store"
)

func main() {
	cfg := config.Load()
	_, logPath, closeLog := observability.InitLogger("network-gateway", cfg.LogLevel, cfg.LogDir)
	defer closeLog()

	st, closeStore, err := store.OpenWithRetry(cfg, "network-gateway")
	if err != nil {
		slog.Error("fatal_startup_error", "service", "network-gateway", "error", err)
		fmt.Fprintf(os.Stderr, "\nFATAL: %v\n\n", err)
		os.Exit(1)
	}
	defer closeStore()

	svc := gateway.NewServiceWithStore(st)
	observability.PrintBanner(observability.BannerInfo{
		Service:       "network-gateway",
		Addr:          cfg.NetworkGatewayAddr,
		LogLevel:      cfg.LogLevel,
		LogFile:       logPath,
		StorageMode:   st.StorageMode(),
		StorageDetail: st.StorageDetail(),
	})

	if err := http.ListenAndServe(cfg.NetworkGatewayAddr, svc.Handler()); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
