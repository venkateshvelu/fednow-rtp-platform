package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/services/screening"
	"github.com/bank/fednow-rtp-platform/internal/store"
)

func main() {
	cfg := config.Load()
	_, logPath, closeLog := observability.InitLogger("screening-api", cfg.LogLevel, cfg.LogDir)
	defer closeLog()

	st, closeStore, err := store.OpenWithRetry(cfg, "screening-api")
	if err != nil {
		slog.Error("fatal_startup_error", "service", "screening-api", "error", err)
		fmt.Fprintf(os.Stderr, "\nFATAL: %v\n\n", err)
		os.Exit(1)
	}
	defer closeStore()

	svc := screening.NewService(st)
	observability.PrintBanner(observability.BannerInfo{
		Service:       "screening-api",
		Addr:          cfg.ScreeningAPIAddr,
		LogLevel:      cfg.LogLevel,
		LogFile:       logPath,
		StorageMode:   st.StorageMode(),
		StorageDetail: st.StorageDetail(),
	})

	if err := http.ListenAndServe(cfg.ScreeningAPIAddr, svc.Handler()); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
