package store

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/observability"
)

// OpenWithRetry connects to Postgres with retry/backoff when enabled.
// Returns (store, closerFunc, error). When REQUIRE_POSTGRES=true and Postgres is unreachable,
// it returns an error so the caller exits fatally rather than silently falling back.
func OpenWithRetry(cfg config.Config, serviceName string) (Store, func(), error) {
	if cfg.UseInMemoryStore {
		ms := NewMemoryStore()
		ms.SetDetail("USE_IN_MEMORY_STORE=true")
		return ms, func() {}, nil
	}

	target := observability.RedactDSN(cfg.PostgresDSN)
	var lastErr error
	const maxAttempts = 5
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		pg, err := NewPostgresStore(cfg.PostgresDSN)
		if err == nil {
			return pg, func() { _ = pg.Close() }, nil
		}
		lastErr = err
		slog.Warn("postgres_connect_retry",
			"service", serviceName,
			"target", target,
			"attempt", attempt,
			"max_attempts", maxAttempts,
			"error", err,
		)
		if attempt < maxAttempts {
			time.Sleep(time.Duration(attempt) * 200 * time.Millisecond)
		}
	}

	if cfg.RequirePostgres {
		return nil, func() {}, fmt.Errorf("REQUIRE_POSTGRES=true and Postgres (%s) is unreachable: %w", target, lastErr)
	}

	reason := fmt.Sprintf("Postgres unreachable (%s): %v", target, lastErr)
	slog.Error("postgres_fallback_to_memory", "service", serviceName, "reason", reason)
	ms := NewMemoryStore()
	ms.SetDetail(reason)
	return ms, func() {}, nil
}
