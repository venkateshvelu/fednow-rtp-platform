package middleware

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
)

type ctxKey string

const (
	ContextKeyTraceID        ctxKey = "trace_id"
	ContextKeyIdempotencyKey ctxKey = "idempotency_key"
)

// TraceAndLog propagates X-Trace-ID / X-UETR and emits structured JSON logs (BR-027 / US-035).
func TraceAndLog(serviceName string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := r.Header.Get("X-Trace-ID")
		if traceID == "" {
			traceID = r.Header.Get("X-UETR")
		}
		if traceID == "" {
			traceID = uuid.NewString()
		}
		idemKey := r.Header.Get("Idempotency-Key")

		ctx := context.WithValue(r.Context(), ContextKeyTraceID, traceID)
		ctx = context.WithValue(ctx, ContextKeyIdempotencyKey, idemKey)

		w.Header().Set("X-Trace-ID", traceID)
		start := time.Now()
		rw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r.WithContext(ctx))

		slog.Info("http_request",
			"service", serviceName,
			"method", r.Method,
			"path", r.URL.Path,
			"status", rw.status,
			"latency_ms", time.Since(start).Milliseconds(),
			"trace_id", traceID,
		)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// WriteJSON writes a JSON response with status code.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteError writes a structured JSON error payload.
func WriteError(w http.ResponseWriter, status int, code, msg string) {
	WriteJSON(w, status, map[string]string{
		"error_code": code,
		"message":    msg,
	})
}

// TraceIDFromContext extracts trace ID or returns empty string.
func TraceIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ContextKeyTraceID).(string); ok {
		return v
	}
	return ""
}

// IdempotencyKeyFromContext extracts Idempotency-Key header value.
func IdempotencyKeyFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ContextKeyIdempotencyKey).(string); ok {
		return v
	}
	return ""
}
