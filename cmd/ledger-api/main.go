package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/services/ledger"
	"github.com/bank/fednow-rtp-platform/internal/store"
)

func main() {
	cfg := config.Load()
	_, logPath, closeLog := observability.InitLogger("ledger-api", cfg.LogLevel, cfg.LogDir)
	defer closeLog()

	st, closeStore, err := store.OpenWithRetry(cfg, "ledger-api")
	if err != nil {
		slog.Error("fatal_startup_error", "service", "ledger-api", "error", err)
		fmt.Fprintf(os.Stderr, "\nFATAL: %v\n\n", err)
		os.Exit(1)
	}
	defer closeStore()

	svc := ledger.NewService(st)
	observability.PrintBanner(observability.BannerInfo{
		Service:       "ledger-api",
		Addr:          cfg.LedgerAPIAddr,
		LogLevel:      cfg.LogLevel,
		LogFile:       logPath,
		StorageMode:   st.StorageMode(),
		StorageDetail: st.StorageDetail(),
	})

	if err := http.ListenAndServe(cfg.LedgerAPIAddr, svc.Handler()); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
