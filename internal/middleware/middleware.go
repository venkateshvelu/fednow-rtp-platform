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
	ContextKeyUETR           ctxKey = "uetr"
	ContextKeyMsgID          ctxKey = "msg_id"
	ContextKeyInstrID        ctxKey = "instr_id"
	ContextKeyEndToEndID     ctxKey = "end_to_end_id"
	ContextKeyIdempotencyKey ctxKey = "idempotency_key"
)

// TraceAndLog propagates correlation headers and emits structured JSON logs (BR-027 / US-035).
func TraceAndLog(serviceName string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := r.Header.Get("X-Trace-ID")
		uetr := r.Header.Get("X-UETR")
		msgID := r.Header.Get("X-Msg-Id")
		instrID := r.Header.Get("X-Instr-Id")
		e2eID := r.Header.Get("X-End-To-End-Id")
		idemKey := r.Header.Get("Idempotency-Key")

		if traceID == "" {
			traceID = uetr
		}
		if traceID == "" {
			traceID = uuid.NewString()
		}

		ctx := context.WithValue(r.Context(), ContextKeyTraceID, traceID)
		ctx = context.WithValue(ctx, ContextKeyUETR, uetr)
		ctx = context.WithValue(ctx, ContextKeyMsgID, msgID)
		ctx = context.WithValue(ctx, ContextKeyInstrID, instrID)
		ctx = context.WithValue(ctx, ContextKeyEndToEndID, e2eID)
		ctx = context.WithValue(ctx, ContextKeyIdempotencyKey, idemKey)

		w.Header().Set("X-Trace-ID", traceID)
		start := time.Now()
		rw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r.WithContext(ctx))

		slog.Debug("http_request",
			"service", serviceName,
			"method", r.Method,
			"path", r.URL.Path,
			"status", rw.status,
			"latency_ms", time.Since(start).Milliseconds(),
			"trace_id", traceID,
			"uetr", uetr,
			"msg_id", msgID,
			"instr_id", instrID,
			"end_to_end_id", e2eID,
			"idempotency_key", idemKey,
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

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func WriteError(w http.ResponseWriter, status int, code, msg string) {
	WriteJSON(w, status, map[string]string{
		"error_code": code,
		"message":    msg,
	})
}

func getCtx(ctx context.Context, k ctxKey) string {
	if v, ok := ctx.Value(k).(string); ok {
		return v
	}
	return ""
}

func TraceIDFromContext(ctx context.Context) string        { return getCtx(ctx, ContextKeyTraceID) }
func UETRFromContext(ctx context.Context) string           { return getCtx(ctx, ContextKeyUETR) }
func MsgIDFromContext(ctx context.Context) string          { return getCtx(ctx, ContextKeyMsgID) }
func InstrIDFromContext(ctx context.Context) string        { return getCtx(ctx, ContextKeyInstrID) }
func EndToEndIDFromContext(ctx context.Context) string     { return getCtx(ctx, ContextKeyEndToEndID) }
func IdempotencyKeyFromContext(ctx context.Context) string { return getCtx(ctx, ContextKeyIdempotencyKey) }
