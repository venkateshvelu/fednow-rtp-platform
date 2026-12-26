package channel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/broker"
	"github.com/bank/fednow-rtp-platform/internal/middleware"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/services/enrichment"
	"github.com/bank/fednow-rtp-platform/internal/services/ledger"
	"github.com/bank/fednow-rtp-platform/internal/services/screening"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
)

// Service implements the Channel API coordinating all FedNow & TCH RTP flows.
type Service struct {
	store   store.Store
	broker  broker.MessageBroker
	clients *clients.PlatformClients

	statusMu       sync.RWMutex
	rabbitStatus   string
	temporalStatus string
}

func NewService(st store.Store, br broker.MessageBroker, cl *clients.PlatformClients) *Service {
	return &Service{
		store:          st,
		broker:         br,
		clients:        cl,
		rabbitStatus:   "UNKNOWN",
		temporalStatus: "UNKNOWN",
	}
}

// SetRuntimeStatus sets the live RabbitMQ and Temporal status strings exposed on /api/v1/observability/health.
func (s *Service) SetRuntimeStatus(rabbitStatus, temporalStatus string) {
	s.statusMu.Lock()
	defer s.statusMu.Unlock()
	if rabbitStatus != "" {
		s.rabbitStatus = rabbitStatus
	}
	if temporalStatus != "" {
		s.temporalStatus = temporalStatus
	}
}

func (s *Service) recordTP(ctx context.Context, touchpoint, uetr, msgID, instrID, e2eID, idemKey, rail, direction, status, level string, latencyMS int64, summary string, payload any, errStr string) {
	if s.store == nil {
		return
	}
	traceID := middleware.TraceIDFromContext(ctx)
	if traceID == "" {
		traceID = uetr
	}
	if idemKey == "" {
		idemKey = middleware.IdempotencyKeyFromContext(ctx)
	}
	_ = s.store.SaveTouchpoint(ctx, observability.TouchpointEvent{
		EventID:        uuid.NewString(),
		TraceID:        traceID,
		UETR:           uetr,
		MsgID:          msgID,
		InstrID:        instrID,
		EndToEndID:     e2eID,
		IdempotencyKey: idemKey,
		Service:        "channel-api",
		Touchpoint:     touchpoint,
		Rail:           rail,
		Direction:      direction,
		Status:         status,
		Level:          level,
		LatencyMS:      latencyMS,
		Summary:        summary,
		Payload:        payload,
		Error:          errStr,
		CreatedAt:      time.Now().UTC(),
	})
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		http.Redirect(w, r, "/dashboard", http.StatusFound)
	})
	mux.HandleFunc("GET /dashboard", observability.ServeDashboard)

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		middleware.WriteJSON(w, http.StatusOK, map[string]string{
			"status":       "ok",
			"service":      "channel-api",
			"storage_mode": s.store.StorageMode(),
		})
	})

	// Observability API (read-only)
	mux.HandleFunc("GET /api/v1/observability/health", s.handleObsHealth)
	mux.HandleFunc("GET /api/v1/observability/events", s.handleObsEvents)
	mux.HandleFunc("GET /api/v1/observability/payments", s.handleObsPayments)
	mux.HandleFunc("GET /api/v1/observability/payments/{end_to_end_id}/flow", s.handleObsPaymentFlow)

	// Outbound & Inbound Payments (pain.001 / pacs.008 / pacs.002)
	mux.HandleFunc("POST /api/v1/payments", s.handleOutboundPain001)
	mux.HandleFunc("POST /api/v1/inbound/pacs008", s.handleInboundPacs008)
	mux.HandleFunc("GET /api/v1/payments/{uetr}", s.handleGetPayment)
	mux.HandleFunc("POST /api/v1/callbacks/pacs002", s.handlePacs002Callback)

	// Request for Payment (pain.013 / pain.014 / camt.055)
	mux.HandleFunc("POST /api/v1/rfp", s.handleCreateRfP)
	mux.HandleFunc("POST /api/v1/rfp/{rfpId}/respond", s.handleRespondRfP)
	mux.HandleFunc("POST /api/v1/rfp/{rfpId}/cancel", s.handleCancelRfP)
	mux.HandleFunc("POST /api/v1/rfp/expire", s.handleExpireRfPs)

	// Returns (pacs.004)
	mux.HandleFunc("POST /api/v1/returns", s.handleOutboundReturn)
	mux.HandleFunc("POST /api/v1/inbound/pacs004", s.handleInboundReturn)

	// Recalls & RFI (camt.056 / camt.029 / camt.026 / camt.028)
	mux.HandleFunc("POST /api/v1/recalls", s.handleCreateRecall)
	mux.HandleFunc("POST /api/v1/recalls/{caseId}/resolve", s.handleResolveRecall)
	mux.HandleFunc("POST /api/v1/rfi", s.handleCreateRFI)
	mux.HandleFunc("POST /api/v1/rfi/{caseId}/respond", s.handleRespondRFI)

	// Status Inquiry (pacs.028)
	mux.HandleFunc("POST /api/v1/status-inquiry", s.handleStatusInquiry)

	// Liquidity & Reconciliation (camt.052 / camt.054 / pacs.009 / camt.053)
	mux.HandleFunc("POST /api/v1/liquidity/camt052", s.handleCamt052)
	mux.HandleFunc("POST /api/v1/liquidity/camt054", s.handleCamt054)
	mux.HandleFunc("POST /api/v1/liquidity/pacs009", s.handlePacs009)
	mux.HandleFunc("POST /api/v1/reconciliation/camt053", s.handleCamt053)

	// Health, Certs, Disputes & Audit
	mux.HandleFunc("GET /api/v1/health/network", s.handleNetworkHealth)
	mux.HandleFunc("POST /api/v1/disputes", s.handleCreateDispute)
	mux.HandleFunc("GET /api/v1/audit/{uetr}", s.handleGetAudit)
	mux.HandleFunc("GET /api/v1/prevalidate", s.handlePreValidateProxy)
	mux.HandleFunc("GET /api/v1/alias", s.handleAliasProxy)

	return middleware.TraceAndLog("channel-api", mux)
}

// --- Observability API ---

func (s *Service) handleObsHealth(w http.ResponseWriter, r *http.Request) {
	s.statusMu.RLock()
	rabbit := s.rabbitStatus
	temporal := s.temporalStatus
	s.statusMu.RUnlock()

	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"service":         "channel-api",
		"storage_mode":    s.store.StorageMode(),
		"storage_detail":  s.store.StorageDetail(),
		"rabbitmq_status": rabbit,
		"temporal_status": temporal,
		"table_counts":    s.store.GetTableCounts(r.Context()),
		"timestamp":       time.Now().UTC(),
	})
}

func (s *Service) handleObsEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 100
	if raw := q.Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 1000 {
			limit = n
		}
	}
	filter := observability.EventFilter{
		EndToEndID: q.Get("end_to_end_id"),
		UETR:       q.Get("uetr"),
		Service:    q.Get("service"),
		Level:      q.Get("level"),
		Touchpoint: q.Get("touchpoint"),
		Limit:      limit,
	}
	events := s.store.ListTouchpoints(r.Context(), filter)
	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"count":  len(events),
		"events": events,
	})
}

func (s *Service) handleObsPayments(w http.ResponseWriter, r *http.Request) {
	payments := s.store.ListPayments(r.Context())
	sort.Slice(payments, func(i, j int) bool {
		return payments[i].UpdatedAt.After(payments[j].UpdatedAt)
	})
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	if len(payments) > limit {
		payments = payments[:limit]
	}
	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"count":    len(payments),
		"payments": payments,
	})
}

func (s *Service) handleObsPaymentFlow(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("end_to_end_id")
	var matched *iso20022.CanonicalPayment
	for _, p := range s.store.ListPayments(ctx) {
		if p.EndToEndID == id || p.UETR == id {
			cp := p
			matched = &cp
			break
		}
	}
	if matched == nil {
		middleware.WriteError(w, http.StatusNotFound, "NFND", "payment not found for "+id)
		return
	}
	byE2E := s.store.ListTouchpoints(ctx, observability.EventFilter{EndToEndID: matched.EndToEndID, Limit: 500})
	byUETR := s.store.ListTouchpoints(ctx, observability.EventFilter{UETR: matched.UETR, Limit: 500})
	seen := make(map[string]bool)
	var events []observability.TouchpointEvent
	for _, e := range append(byE2E, byUETR...) {
		if !seen[e.EventID] {
			seen[e.EventID] = true
			events = append(events, e)
		}
	}
	sort.Slice(events, func(i, j int) bool {
		return events[i].CreatedAt.Before(events[j].CreatedAt)
	})
	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"payment": matched,
		"steps":   events,
	})
}

// --- Outbound Payments ---

func (s *Service) handleOutboundPain001(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	idemKey := middleware.IdempotencyKeyFromContext(ctx)

	// 1. Check API-level Idempotency-Key cache
	if idemKey != "" {
		if rec, found := s.store.GetIdempotency(ctx, idemKey); found {
			s.recordTP(ctx, "IDEMPOTENCY_CHECK", rec.UETR, rec.MsgID, "", rec.EndToEndID, idemKey, "", "OUTBOUND", "HIT", "INFO", time.Since(start).Milliseconds(), "Idempotency-Key cache hit; replaying original response", map[string]any{"status_code": rec.StatusCode}, "")
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Idempotency-Replay", "true")
			w.WriteHeader(rec.StatusCode)
			_, _ = w.Write(rec.Body)
			return
		}
		s.recordTP(ctx, "IDEMPOTENCY_CHECK", "", "", "", "", idemKey, "", "OUTBOUND", "MISS", "DEBUG", time.Since(start).Milliseconds(), "Idempotency-Key cache miss", nil, "")
	}

	var req iso20022.Pain001Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.recordTP(ctx, "INTAKE_PAIN001", "", "", "", "", idemKey, "", "OUTBOUND", "REJECTED", "WARN", time.Since(start).Milliseconds(), "malformed pain.001 JSON payload", nil, err.Error())
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "malformed pain.001 JSON payload")
		return
	}
	if req.UETR == "" {
		req.UETR = uuid.NewString()
	}
	if req.Currency == "" {
		req.Currency = "USD"
	}
	if req.InstrID == "" {
		req.InstrID = "INSTR-" + uuid.NewString()[:8]
	}

	// Enrich context with payment correlation IDs for downstream propagation
	ctx = context.WithValue(ctx, middleware.ContextKeyTraceID, req.UETR)
	ctx = context.WithValue(ctx, middleware.ContextKeyUETR, req.UETR)
	ctx = context.WithValue(ctx, middleware.ContextKeyMsgID, req.MsgID)
	ctx = context.WithValue(ctx, middleware.ContextKeyInstrID, req.InstrID)
	ctx = context.WithValue(ctx, middleware.ContextKeyEndToEndID, req.EndToEndID)

	s.recordTP(ctx, "INTAKE_PAIN001", req.UETR, req.MsgID, req.InstrID, req.EndToEndID, idemKey, string(req.PreferredRail), "OUTBOUND", "OK", "DEBUG", time.Since(start).Milliseconds(), "pain.001 received", map[string]any{"amount": req.Amount, "currency": req.Currency, "debtor": req.Debtor.AccountNumber, "creditor": req.Creditor.AccountNumber}, "")

	// 2. Check ISO 20022 MsgId / EndToEndId / UETR deduplication (BR-004)
	if dup, found := s.store.FindDuplicatePayment(ctx, req.MsgID, req.EndToEndID, req.UETR); found {
		s.recordTP(ctx, "IDEMPOTENCY_CHECK", dup.UETR, dup.MsgID, dup.InstrID, dup.EndToEndID, idemKey, string(dup.Rail), "OUTBOUND", "HIT", "INFO", time.Since(start).Milliseconds(), "Duplicate payment detected by MsgId/EndToEndId/UETR", map[string]any{"status": dup.Status}, "")
		resp := map[string]any{"duplicate": true, "payment": dup}
		b, _ := json.Marshal(resp)
		if idemKey != "" {
			_ = s.store.SaveIdempotency(ctx, store.IdempotencyRecord{
				Key: idemKey, MsgID: dup.MsgID, EndToEndID: dup.EndToEndID, UETR: dup.UETR,
				Operation: "OUTBOUND_PAIN001", StatusCode: http.StatusOK, Body: b,
			})
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Idempotency-Replay", "true")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b)
		return
	}

	p := iso20022.CanonicalPayment{
		UETR: req.UETR, MsgID: req.MsgID, InstrID: req.InstrID, EndToEndID: req.EndToEndID,
		Direction: iso20022.DirectionOutbound, PreferredRail: req.PreferredRail,
		Status: iso20022.StatusReceived, Amount: req.Amount, Currency: req.Currency,
		Debtor: req.Debtor, Creditor: req.Creditor, RemittanceInfo: req.RemittanceInfo,
		RelatedRfPID: req.RelatedRfPID, Channel: req.Channel,
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}

	// Validate canonical schema rules (BR-003)
	if err := iso20022.ValidateCanonicalPayment(p); err != nil {
		s.recordTP(ctx, "SCHEMA_VALIDATION", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.PreferredRail), "OUTBOUND", "REJECTED", "WARN", time.Since(start).Milliseconds(), "canonical schema validation failed", nil, err.Error())
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, err.Error())
		return
	}
	s.recordTP(ctx, "SCHEMA_VALIDATION", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.PreferredRail), "OUTBOUND", "PASS", "DEBUG", 0, "canonical schema validated", nil, "")

	simHeaders := map[string]string{
		"X-Trace-ID":         p.UETR,
		"X-UETR":             p.UETR,
		"X-Msg-Id":           p.MsgID,
		"X-Instr-Id":         p.InstrID,
		"X-End-To-End-Id":    p.EndToEndID,
		"Idempotency-Key":    idemKey,
		"X-Simulate-Network": r.Header.Get("X-Simulate-Network"),
		"X-Simulate-Error":   r.Header.Get("X-Simulate-Error"),
	}

	p = s.executeOutboundSaga(ctx, p, simHeaders)
	b, _ := json.Marshal(p)
	statusCode := http.StatusOK
	if p.Status == iso20022.StatusRejected || p.Status == iso20022.StatusScreeningHold {
		statusCode = http.StatusUnprocessableEntity
	} else if p.Status == iso20022.StatusPendingInvestigation || p.Status == iso20022.StatusEscalatedOps {
		statusCode = http.StatusAccepted
	}
	if idemKey != "" {
		_ = s.store.SaveIdempotency(ctx, store.IdempotencyRecord{
			Key: idemKey, MsgID: p.MsgID, EndToEndID: p.EndToEndID, UETR: p.UETR,
			Operation: "OUTBOUND_PAIN001", StatusCode: statusCode, Body: b,
		})
	}
	s.recordTP(ctx, "FINAL_RESPONSE", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", string(p.Status), "INFO", time.Since(start).Milliseconds(), "Returning HTTP response to channel caller", map[string]any{"http_status": statusCode, "reason_code": p.ReasonCode}, p.ReasonDetail)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_, _ = w.Write(b)
}

func (s *Service) executeOutboundSaga(ctx context.Context, p iso20022.CanonicalPayment, headers map[string]string) iso20022.CanonicalPayment {
	idemKey := middleware.IdempotencyKeyFromContext(ctx)

	// Step 1: Enrichment & smart rail routing
	stepStart := time.Now()
	enrichRes, err := s.clients.Enrich(ctx, enrichment.EnrichRequest{
		UETR: p.UETR, Amount: p.Amount, Currency: p.Currency,
		DebtorAccount: p.Debtor.AccountNumber, CreditorRTN: p.Creditor.RoutingNumber,
		PreferredRail: p.PreferredRail, IsRfP: p.RelatedRfPID != "",
		FedNowHealthy: true, RTPHealthy: true,
	}, headers)
	if err != nil {
		p.Status = iso20022.StatusFailed
		p.ReasonDetail = err.Error()
		_ = s.store.SavePayment(ctx, p)
		s.recordTP(ctx, "ORCH_ENRICH", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, "", "OUTBOUND", "ERROR", "ERROR", time.Since(stepStart).Milliseconds(), "enrichment call failed", nil, err.Error())
		return p
	}
	if !enrichRes.Approved {
		p.Status = iso20022.StatusRejected
		p.ReasonCode = enrichRes.ReasonCode
		p.ReasonDetail = enrichRes.ReasonDetail
		_ = s.store.SavePayment(ctx, p)
		s.recordTP(ctx, "ORCH_ENRICH", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, "", "OUTBOUND", "REJECTED", "WARN", time.Since(stepStart).Milliseconds(), enrichRes.ReasonDetail, enrichRes, "")
		return p
	}
	p.Rail = enrichRes.SelectedRail
	s.recordTP(ctx, "ORCH_ENRICH", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "OK", "DEBUG", time.Since(stepStart).Milliseconds(), "rail selected: "+string(p.Rail), map[string]any{"rail": p.Rail, "institution": enrichRes.InstitutionName, "tier": enrichRes.Tier}, "")

	// Step 2: OFAC/AML/Fraud screening
	stepStart = time.Now()
	screenRes, err := s.clients.Screen(ctx, screening.ScreenRequest{
		UETR: p.UETR, Direction: string(iso20022.DirectionOutbound), Rail: string(p.Rail),
		Amount: p.Amount, DebtorName: p.Debtor.Name, CreditorName: p.Creditor.Name, Remittance: p.RemittanceInfo,
	}, headers)
	if err != nil {
		p.Status = iso20022.StatusFailed
		p.ReasonDetail = err.Error()
		_ = s.store.SavePayment(ctx, p)
		s.recordTP(ctx, "ORCH_SCREEN", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "ERROR", "ERROR", time.Since(stepStart).Milliseconds(), "screening call failed", nil, err.Error())
		return p
	}
	if screenRes.Decision == "BLOCK_HIT" {
		p.Status = iso20022.StatusRejected
		p.ReasonCode = screenRes.ReasonCode
		p.ReasonDetail = screenRes.Detail
		_ = s.store.SavePayment(ctx, p)
		s.recordTP(ctx, "ORCH_SCREEN", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "REJECTED", "WARN", time.Since(stepStart).Milliseconds(), screenRes.Detail, screenRes, "")
		return p
	}
	if screenRes.Decision == "REVIEW_HOLD" {
		p.Status = iso20022.StatusScreeningHold
		p.ReasonCode = screenRes.ReasonCode
		p.ReasonDetail = screenRes.Detail
		_ = s.store.SavePayment(ctx, p)
		s.recordTP(ctx, "ORCH_SCREEN", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "HOLD", "WARN", time.Since(stepStart).Milliseconds(), screenRes.Detail, screenRes, "")
		return p
	}
	s.recordTP(ctx, "ORCH_SCREEN", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "PASS", "DEBUG", time.Since(stepStart).Milliseconds(), "screening passed", map[string]any{"fraud_score": screenRes.FraudScore}, "")

	// Step 3: Atomic memo-hold
	stepStart = time.Now()
	holdRes, err := s.clients.MemoHold(ctx, ledger.PostingRequest{
		IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
		AccountID: p.Debtor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
	})
	if err != nil || !holdRes.Success {
		p.Status = iso20022.StatusRejected
		if err != nil {
			p.ReasonDetail = err.Error()
		} else {
			p.ReasonCode = holdRes.ReasonCode
			p.ReasonDetail = holdRes.ReasonDetail
		}
		_ = s.store.SavePayment(ctx, p)
		s.recordTP(ctx, "ORCH_MEMO_HOLD", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "REJECTED", "WARN", time.Since(stepStart).Milliseconds(), p.ReasonDetail, holdRes, "")
		return p
	}
	p.Status = iso20022.StatusMemoHeld
	p.RawXML, _ = iso20022.MarshalPacs008XML(p)
	_ = s.store.SavePayment(ctx, p)
	s.recordTP(ctx, "DB_PERSIST", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "OK", "DEBUG", time.Since(stepStart).Milliseconds(), "payment persisted as MEMO_HELD ("+s.store.StorageMode()+")", map[string]any{"status": p.Status, "storage": s.store.StorageMode()}, "")

	// Step 4: Send pacs.008 (NO blind retry on timeout!)
	stepStart = time.Now()
	pacs002, sendErr := s.clients.SendPacs008(ctx, p, headers)
	if sendErr != nil {
		if errors.Is(sendErr, clients.ErrGatewayTimeout) {
			p.Status = iso20022.StatusPendingInvestigation
			_ = s.store.SavePayment(ctx, p)
			s.recordTP(ctx, "ORCH_SEND_PACS008", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "TIMEOUT", "WARN", time.Since(stepStart).Milliseconds(), "gateway timeout; initiating pacs.028 inquiry (no blind retry)", nil, sendErr.Error())
			resolved := false
			for attempt := 0; attempt < 3; attempt++ {
				inq, iErr := s.clients.SendPacs028(ctx, iso20022.Pacs028Request{
					MsgID: "INQ-" + uuid.NewString()[:8], OriginalMsgID: p.MsgID,
					OriginalUETR: p.UETR, OriginalType: "pacs.008", Rail: p.Rail, CreatedAt: time.Now().UTC(),
				})
				if iErr == nil {
					pacs002 = inq
					resolved = true
					s.recordTP(ctx, "ORCH_PACS028_RESOLVED", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", string(inq.TxStatus), "INFO", 0, "pacs.028 resolved timeout status", inq, "")
					break
				}
			}
			if !resolved {
				p.Status = iso20022.StatusEscalatedOps
				_ = s.store.SavePayment(ctx, p)
				s.recordTP(ctx, "ORCH_ESCALATED_OPS", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "ERROR", "ERROR", 0, "pacs.028 unresolved after 3 attempts; escalated to ops", nil, "")
				return p
			}
		} else {
			_, _ = s.clients.ReleaseHold(ctx, ledger.PostingRequest{
				IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
				AccountID: p.Debtor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
			})
			p.Status = iso20022.StatusFailed
			p.ReasonDetail = sendErr.Error()
			_ = s.store.SavePayment(ctx, p)
			s.recordTP(ctx, "SAGA_COMPENSATION", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "COMPENSATED", "WARN", time.Since(stepStart).Milliseconds(), "memo-hold released after gateway error", nil, sendErr.Error())
			return p
		}
	}

	// Step 5: Handle pacs.002 outcome
	stepStart = time.Now()
	if pacs002.TxStatus == iso20022.TxStatusRJCT {
		_, _ = s.clients.ReleaseHold(ctx, ledger.PostingRequest{
			IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
			AccountID: p.Debtor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
		})
		p.Status = iso20022.StatusRejected
		p.ReasonCode = pacs002.ReasonCode
		p.ReasonDetail = pacs002.AdditionalInfo
		s.recordTP(ctx, "SAGA_COMPENSATION", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "COMPENSATED", "WARN", time.Since(stepStart).Milliseconds(), "memo-hold released after pacs.002 RJCT", pacs002, "")
	} else {
		_, _ = s.clients.HardPost(ctx, ledger.PostingRequest{
			IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
			AccountID: p.Debtor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
		})
		p.Status = iso20022.StatusSettled
		if pacs002.TxStatus == iso20022.TxStatusACWP {
			p.Status = iso20022.StatusAcceptedWP
		}
		s.recordTP(ctx, "ORCH_SETTLED", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", string(p.Status), "INFO", time.Since(stepStart).Milliseconds(), "hard-post complete; payment "+string(p.Status), pacs002, "")
	}
	_ = s.store.SavePayment(ctx, p)
	_ = s.store.AppendAudit(ctx, store.AuditEvent{
		EventID: uuid.NewString(), UETR: p.UETR, Rail: string(p.Rail),
		MessageType: "pacs.008", Direction: "OUTBOUND", Actor: "channel-api",
		Payload: pacs002, RawXML: p.RawXML,
	})
	if s.broker != nil {
		b, _ := json.Marshal(p)
		_ = s.broker.Publish(ctx, broker.ExchangePayments, broker.QueueNotifications, broker.Message{
			ID: "NOTIF:" + p.UETR, RoutingKey: broker.QueueNotifications, UETR: p.UETR, Payload: b,
		})
		s.recordTP(ctx, "BROKER_PUBLISH", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, idemKey, string(p.Rail), "OUTBOUND", "OK", "DEBUG", 0, "notification published to "+broker.QueueNotifications, map[string]any{"exchange": broker.ExchangePayments}, "")
	}
	return p
}

func (s *Service) handleInboundPacs008(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	body, _ := io.ReadAll(r.Body)
	var p iso20022.CanonicalPayment
	ct := r.Header.Get("Content-Type")
	if strings.Contains(ct, "xml") || (len(body) > 0 && strings.HasPrefix(strings.TrimSpace(string(body)), "<")) {
		parsed, err := iso20022.ParsePacs008XML(string(body))
		if err != nil {
			s.recordTP(ctx, "INBOUND_PACS008", "", "", "", "", "", "", "INBOUND", "REJECTED", "WARN", time.Since(start).Milliseconds(), "XML parse error", nil, err.Error())
			middleware.WriteJSON(w, http.StatusOK, iso20022.Pacs002Response{
				MsgID: "STS-" + uuid.NewString()[:8], TxStatus: iso20022.TxStatusRJCT,
				ReasonCode: iso20022.ReasonInvalidFormat, AdditionalInfo: err.Error(), CreatedAt: time.Now().UTC(),
			})
			return
		}
		p = parsed
	} else {
		if err := json.Unmarshal(body, &p); err != nil {
			middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid JSON/XML payload")
			return
		}
		if p.UETR == "" {
			p.UETR = uuid.NewString()
		}
		if p.Currency == "" {
			p.Currency = "USD"
		}
		if p.Rail == "" {
			p.Rail = iso20022.RailFedNow
		}
		p.Direction = iso20022.DirectionInbound
	}

	ctx = context.WithValue(ctx, middleware.ContextKeyTraceID, p.UETR)
	ctx = context.WithValue(ctx, middleware.ContextKeyUETR, p.UETR)
	ctx = context.WithValue(ctx, middleware.ContextKeyMsgID, p.MsgID)
	ctx = context.WithValue(ctx, middleware.ContextKeyEndToEndID, p.EndToEndID)
	s.recordTP(ctx, "INBOUND_PACS008", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, "", string(p.Rail), "INBOUND", "OK", "DEBUG", time.Since(start).Milliseconds(), "inbound pacs.008 received", map[string]any{"amount": p.Amount, "creditor": p.Creditor.AccountNumber}, "")

	// Duplicate detection on inbound (BR-004 / US-007)
	if dup, found := s.store.FindDuplicatePayment(ctx, p.MsgID, p.EndToEndID, p.UETR); found {
		s.recordTP(ctx, "IDEMPOTENCY_CHECK", dup.UETR, dup.MsgID, dup.InstrID, dup.EndToEndID, "", string(dup.Rail), "INBOUND", "HIT", "INFO", 0, "duplicate inbound pacs.008", nil, "")
		txSt := iso20022.TxStatusACSC
		if dup.Status == iso20022.StatusRejected {
			txSt = iso20022.TxStatusRJCT
		}
		middleware.WriteJSON(w, http.StatusOK, iso20022.Pacs002Response{
			MsgID: "STS-" + uuid.NewString()[:8], OriginalMsgID: dup.MsgID, OriginalInstrID: dup.InstrID,
			OriginalE2EID: dup.EndToEndID, OriginalUETR: dup.UETR, Rail: dup.Rail,
			TxStatus: txSt, ReasonCode: dup.ReasonCode, AdditionalInfo: "duplicate replay; original status returned", CreatedAt: time.Now().UTC(),
		})
		return
	}

	// Real-time OFAC/AML/Fraud screening (US-009, US-010)
	screenRes, err := s.clients.Screen(ctx, screening.ScreenRequest{
		UETR: p.UETR, Direction: string(iso20022.DirectionInbound), Rail: string(p.Rail),
		Amount: p.Amount, DebtorName: p.Debtor.Name, CreditorName: p.Creditor.Name, Remittance: p.RemittanceInfo,
	}, map[string]string{"X-Trace-ID": p.UETR, "X-UETR": p.UETR, "X-End-To-End-Id": p.EndToEndID})
	if err != nil || screenRes.Decision != "PASS" {
		reason := iso20022.ReasonRegulatoryReason
		detail := "screening hold/block"
		if err != nil {
			detail = err.Error()
		} else {
			reason = screenRes.ReasonCode
			detail = screenRes.Detail
		}
		p.Status = iso20022.StatusRejected
		p.ReasonCode = reason
		p.ReasonDetail = detail
		_ = s.store.SavePayment(ctx, p)
		s.recordTP(ctx, "INBOUND_SCREEN", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, "", string(p.Rail), "INBOUND", "REJECTED", "WARN", 0, detail, screenRes, "")
		middleware.WriteJSON(w, http.StatusOK, iso20022.Pacs002Response{
			MsgID: "STS-" + uuid.NewString()[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
			OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
			TxStatus: iso20022.TxStatusRJCT, ReasonCode: reason, AdditionalInfo: detail, CreatedAt: time.Now().UTC(),
		})
		return
	}

	// Real-time account check + credit (US-008, US-011)
	credRes, err := s.clients.Credit(ctx, ledger.PostingRequest{
		IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
		AccountID: p.Creditor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
	})
	if err != nil || !credRes.Success {
		reason := iso20022.ReasonIncorrectAccount
		detail := "credit failed"
		if err != nil {
			detail = err.Error()
		} else {
			reason = credRes.ReasonCode
			detail = credRes.ReasonDetail
		}
		p.Status = iso20022.StatusRejected
		p.ReasonCode = reason
		p.ReasonDetail = detail
		_ = s.store.SavePayment(ctx, p)
		s.recordTP(ctx, "INBOUND_CREDIT", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, "", string(p.Rail), "INBOUND", "REJECTED", "WARN", 0, detail, credRes, "")
		middleware.WriteJSON(w, http.StatusOK, iso20022.Pacs002Response{
			MsgID: "STS-" + uuid.NewString()[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
			OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
			TxStatus: iso20022.TxStatusRJCT, ReasonCode: reason, AdditionalInfo: detail, CreatedAt: time.Now().UTC(),
		})
		return
	}

	p.Status = iso20022.StatusSettled
	_ = s.store.SavePayment(ctx, p)
	acsc := iso20022.Pacs002Response{
		MsgID: "STS-" + uuid.NewString()[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
		OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
		TxStatus: iso20022.TxStatusACSC, AdditionalInfo: "funds credited and immediately available",
		SettledAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
	}
	_ = s.store.AppendAudit(ctx, store.AuditEvent{
		EventID: uuid.NewString(), UETR: p.UETR, Rail: string(p.Rail),
		MessageType: "pacs.008", Direction: "INBOUND", Actor: "channel-api", Payload: acsc, RawXML: p.RawXML,
	})
	s.recordTP(ctx, "INBOUND_SETTLED", p.UETR, p.MsgID, p.InstrID, p.EndToEndID, "", string(p.Rail), "INBOUND", "SETTLED", "INFO", time.Since(start).Milliseconds(), "inbound funds credited and ACSC returned", acsc, "")
	middleware.WriteJSON(w, http.StatusOK, acsc)
}

func (s *Service) handleGetPayment(w http.ResponseWriter, r *http.Request) {
	p, ok := s.store.GetPayment(r.Context(), r.PathValue("uetr"))
	if !ok {
		middleware.WriteError(w, http.StatusNotFound, "NFND", "payment not found")
		return
	}
	middleware.WriteJSON(w, http.StatusOK, p)
}

func (s *Service) handlePacs002Callback(w http.ResponseWriter, r *http.Request) {
	var resp iso20022.Pacs002Response
	if err := json.NewDecoder(r.Body).Decode(&resp); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pacs.002")
		return
	}
	s.recordTP(r.Context(), "CALLBACK_PACS002", resp.OriginalUETR, resp.OriginalMsgID, resp.OriginalInstrID, resp.OriginalE2EID, "", string(resp.Rail), "INBOUND", string(resp.TxStatus), "INFO", 0, "pacs.002 callback acknowledged", resp, "")
	middleware.WriteJSON(w, http.StatusOK, map[string]string{"status": "acknowledged", "uetr": resp.OriginalUETR})
}

// --- Request for Payment (RfP: pain.013 / pain.014 / camt.055) ---

func (s *Service) handleCreateRfP(w http.ResponseWriter, r *http.Request) {
	var rfp iso20022.Pain013RfP
	if err := json.NewDecoder(r.Body).Decode(&rfp); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pain.013 JSON")
		return
	}
	if rfp.RfPID == "" {
		rfp.RfPID = "RFP-" + uuid.NewString()[:8]
	}
	if rfp.Rail == "" {
		rfp.Rail = iso20022.RailFedNow
	}
	if rfp.Currency == "" {
		rfp.Currency = "USD"
	}
	if rfp.ExpiresAt.IsZero() {
		rfp.ExpiresAt = time.Now().UTC().Add(24 * time.Hour)
	}
	if rfp.DueDate.IsZero() {
		rfp.DueDate = rfp.ExpiresAt
	}
	rfp.Status = "PENDING"
	rfp.CreatedAt = time.Now().UTC()
	_ = s.store.SaveRfP(r.Context(), rfp)
	_ = s.clients.SendPain013(r.Context(), rfp)
	s.recordTP(r.Context(), "RFP_CREATE_PAIN013", rfp.RfPID, rfp.MsgID, "", rfp.RfPID, "", string(rfp.Rail), "OUTBOUND", "OK", "INFO", 0, "pain.013 RfP created", rfp, "")
	middleware.WriteJSON(w, http.StatusCreated, rfp)
}

func (s *Service) handleRespondRfP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rfpID := r.PathValue("rfpId")
	rfp, ok := s.store.GetRfP(ctx, rfpID)
	if !ok {
		middleware.WriteError(w, http.StatusNotFound, "NFND", "RfP not found")
		return
	}
	if rfp.Status == "CANCELLED" || rfp.Status == "EXPIRED" {
		middleware.WriteError(w, http.StatusConflict, iso20022.ReasonInvalidTransaction, "RfP is "+rfp.Status)
		return
	}
	var resp iso20022.Pain014Response
	if err := json.NewDecoder(r.Body).Decode(&resp); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pain.014 JSON")
		return
	}
	if resp.Status == "RJCT" {
		rfp.Status = "REJECTED"
		rfp.ReasonCode = resp.ReasonCode
		_ = s.store.SaveRfP(ctx, *rfp)
		s.recordTP(ctx, "RFP_RESPOND_PAIN014", rfp.RfPID, "", "", rfp.RfPID, "", string(rfp.Rail), "INBOUND", "REJECTED", "INFO", 0, "RfP rejected", resp, "")
		middleware.WriteJSON(w, http.StatusOK, rfp)
		return
	}
	payAmt := rfp.Amount
	if resp.Status == "PART" && rfp.AllowPartial && resp.PaidAmount > 0 && resp.PaidAmount < rfp.Amount {
		payAmt = resp.PaidAmount
		rfp.Status = "PARTIAL"
	} else {
		rfp.Status = "ACCEPTED"
	}
	p := iso20022.CanonicalPayment{
		UETR: uuid.NewString(), MsgID: "MSG-RFP-" + uuid.NewString()[:8],
		InstrID: "INSTR-" + uuid.NewString()[:8], EndToEndID: "E2E-" + rfp.RfPID,
		Direction: iso20022.DirectionOutbound, PreferredRail: rfp.Rail,
		Amount: payAmt, Currency: rfp.Currency,
		Debtor: rfp.Debtor, Creditor: rfp.Creditor,
		RemittanceInfo: "RFP:" + rfp.RfPID + " " + rfp.RemittanceInfo,
		RelatedRfPID:   rfp.RfPID, CreatedAt: time.Now().UTC(),
	}
	p = s.executeOutboundSaga(ctx, p, map[string]string{"X-Trace-ID": p.UETR, "X-UETR": p.UETR, "X-End-To-End-Id": p.EndToEndID})
	rfp.PaidAmount = payAmt
	rfp.LinkedUETR = p.UETR
	_ = s.store.SaveRfP(ctx, *rfp)
	middleware.WriteJSON(w, http.StatusOK, map[string]any{"rfp": rfp, "payment": p})
}

func (s *Service) handleCancelRfP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rfp, ok := s.store.GetRfP(ctx, r.PathValue("rfpId"))
	if !ok {
		middleware.WriteError(w, http.StatusNotFound, "NFND", "RfP not found")
		return
	}
	if rfp.Status == "ACCEPTED" {
		middleware.WriteError(w, http.StatusConflict, iso20022.ReasonInvalidTransaction, "cannot cancel already accepted RfP")
		return
	}
	rfp.Status = "CANCELLED"
	_ = s.store.SaveRfP(ctx, *rfp)
	s.recordTP(ctx, "RFP_CANCEL_CAMT055", rfp.RfPID, "", "", rfp.RfPID, "", string(rfp.Rail), "OUTBOUND", "OK", "INFO", 0, "RfP cancelled", nil, "")
	middleware.WriteJSON(w, http.StatusOK, rfp)
}

func (s *Service) handleExpireRfPs(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	now := time.Now().UTC()
	expired := 0
	for _, rfp := range s.store.ListRfPs(ctx) {
		if rfp.Status == "PENDING" && now.After(rfp.ExpiresAt) {
			rfp.Status = "EXPIRED"
			_ = s.store.SaveRfP(ctx, rfp)
			expired++
		}
	}
	middleware.WriteJSON(w, http.StatusOK, map[string]int{"expired_count": expired})
}

// --- Returns (pacs.004) ---

func (s *Service) handleOutboundReturn(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var ret iso20022.Pacs004Return
	if err := json.NewDecoder(r.Body).Decode(&ret); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pacs.004 JSON")
		return
	}
	orig, ok := s.store.GetPayment(ctx, ret.OriginalUETR)
	if !ok {
		middleware.WriteError(w, http.StatusNotFound, "NFND", "original payment not found")
		return
	}
	if orig.Status != iso20022.StatusSettled {
		middleware.WriteError(w, http.StatusUnprocessableEntity, iso20022.ReasonInvalidTransaction, "only settled payments can be returned")
		return
	}
	if ret.ReturnUETR == "" {
		ret.ReturnUETR = uuid.NewString()
	}
	ret.Rail = orig.Rail
	ret.OriginalAmount = orig.Amount
	if ret.ReturnAmount == 0 {
		ret.ReturnAmount = orig.Amount
	}
	if ret.Currency == "" {
		ret.Currency = orig.Currency
	}
	ret.Debtor = orig.Creditor
	ret.Creditor = orig.Debtor

	if err := iso20022.ValidateReturnCode(ret.Rail, ret.ReasonCode, ret.ReturnAmount, ret.OriginalAmount); err != nil {
		middleware.WriteError(w, http.StatusUnprocessableEntity, iso20022.ReasonInvalidFormat, err.Error())
		return
	}

	debRes, err := s.clients.ReturnDebit(ctx, ledger.PostingRequest{
		IdempotencyKey: ret.ReturnUETR, UETR: ret.ReturnUETR, Rail: string(ret.Rail),
		AccountID: ret.Debtor.AccountNumber, Amount: ret.ReturnAmount, Currency: ret.Currency,
	})
	if err != nil || !debRes.Success {
		code := iso20022.ReasonInsufficientFunds
		detail := "return debit failed"
		if err != nil {
			detail = err.Error()
		} else {
			code = debRes.ReasonCode
			detail = debRes.ReasonDetail
		}
		middleware.WriteError(w, http.StatusUnprocessableEntity, code, detail)
		return
	}
	pacs002, _ := s.clients.SendPacs004(ctx, ret)
	ret.Status = pacs002.TxStatus
	ret.CreatedAt = time.Now().UTC()
	_ = s.store.SaveReturn(ctx, ret)
	s.recordTP(ctx, "RETURN_PACS004", ret.ReturnUETR, "", "", orig.EndToEndID, "", string(ret.Rail), "OUTBOUND", string(ret.Status), "INFO", 0, "outbound return submitted", ret, "")
	middleware.WriteJSON(w, http.StatusOK, map[string]any{"return": ret, "pacs002": pacs002})
}

func (s *Service) handleInboundReturn(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var ret iso20022.Pacs004Return
	if err := json.NewDecoder(r.Body).Decode(&ret); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pacs.004 JSON")
		return
	}
	if ret.ReturnUETR == "" {
		ret.ReturnUETR = uuid.NewString()
	}
	if ret.Currency == "" {
		ret.Currency = "USD"
	}
	credRes, err := s.clients.Credit(ctx, ledger.PostingRequest{
		IdempotencyKey: ret.ReturnUETR, UETR: ret.ReturnUETR, Rail: string(ret.Rail),
		AccountID: ret.Creditor.AccountNumber, Amount: ret.ReturnAmount, Currency: ret.Currency,
	})
	if err != nil || !credRes.Success {
		middleware.WriteError(w, http.StatusUnprocessableEntity, iso20022.ReasonIncorrectAccount, "failed to credit inbound return")
		return
	}
	ret.Status = iso20022.TxStatusACSC
	_ = s.store.SaveReturn(ctx, ret)
	if rc, found := s.store.FindOpenRecallByUETR(ctx, ret.OriginalUETR); found {
		rc.Status = "CLOSED_ACCEPTED"
		rc.ReturnUETR = ret.ReturnUETR
		_ = s.store.SaveCase(ctx, *rc)
	}
	s.recordTP(ctx, "INBOUND_RETURN_PACS004", ret.ReturnUETR, "", "", ret.OriginalUETR, "", string(ret.Rail), "INBOUND", "SETTLED", "INFO", 0, "inbound return credited", ret, "")
	middleware.WriteJSON(w, http.StatusOK, iso20022.Pacs002Response{
		MsgID: "STS-" + uuid.NewString()[:8], OriginalUETR: ret.ReturnUETR, Rail: ret.Rail,
		TxStatus: iso20022.TxStatusACSC, AdditionalInfo: "inbound return credited", CreatedAt: time.Now().UTC(),
	})
}

// --- Recalls & RFI (camt.056 / camt.029 / camt.026 / camt.028) ---

func (s *Service) handleCreateRecall(w http.ResponseWriter, r *http.Request) {
	var rec iso20022.Camt056Recall
	if err := json.NewDecoder(r.Body).Decode(&rec); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.056 JSON")
		return
	}
	if rec.CaseID == "" {
		rec.CaseID = "RCL-" + uuid.NewString()[:8]
	}
	c := store.InvestigationCase{
		CaseID: rec.CaseID, CaseType: "RECALL_CAMT056", Direction: "OUTBOUND",
		Rail: string(rec.Rail), OriginalUETR: rec.OriginalUETR, Status: "OPEN",
		ReasonCode: rec.ReasonCode, AdditionalInfo: rec.ReasonDetail,
		SLADueAt: time.Now().UTC().Add(48 * time.Hour), CreatedAt: time.Now().UTC(),
	}
	_ = s.store.SaveCase(r.Context(), c)
	_ = s.clients.SendCamt056(r.Context(), rec)
	s.recordTP(r.Context(), "RECALL_CAMT056", rec.OriginalUETR, "", "", rec.CaseID, "", string(rec.Rail), "OUTBOUND", "OK", "INFO", 0, "recall case opened", c, "")
	middleware.WriteJSON(w, http.StatusCreated, c)
}

func (s *Service) handleResolveRecall(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	c, ok := s.store.GetCase(ctx, r.PathValue("caseId"))
	if !ok {
		middleware.WriteError(w, http.StatusNotFound, "NFND", "recall case not found")
		return
	}
	var res iso20022.Camt029Resolution
	if err := json.NewDecoder(r.Body).Decode(&res); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.029 JSON")
		return
	}
	if res.Accepted {
		c.Status = "CLOSED_ACCEPTED"
		c.ReasonCode = "CUST"
		c.ReturnUETR = uuid.NewString()
	} else {
		c.Status = "CLOSED_REJECTED"
		if res.ReasonCode == "" {
			res.ReasonCode = iso20022.ReasonNoAnswerFromCustomer
		}
		c.ReasonCode = res.ReasonCode
	}
	c.AdditionalInfo = res.Notes
	_ = s.store.SaveCase(ctx, *c)
	s.recordTP(ctx, "RECALL_RESOLVE_CAMT029", c.OriginalUETR, "", "", c.CaseID, "", c.Rail, "INBOUND", c.Status, "INFO", 0, "recall resolved", c, "")
	middleware.WriteJSON(w, http.StatusOK, c)
}

func (s *Service) handleCreateRFI(w http.ResponseWriter, r *http.Request) {
	var rfi iso20022.Camt026RFI
	if err := json.NewDecoder(r.Body).Decode(&rfi); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.026 JSON")
		return
	}
	if rfi.CaseID == "" {
		rfi.CaseID = "RFI-" + uuid.NewString()[:8]
	}
	c := store.InvestigationCase{
		CaseID: rfi.CaseID, CaseType: "RFI_CAMT026", Direction: "OUTBOUND",
		Rail: string(rfi.Rail), OriginalUETR: rfi.OriginalUETR, Status: "OPEN",
		AdditionalInfo: rfi.Question, SLADueAt: time.Now().UTC().Add(48 * time.Hour), CreatedAt: time.Now().UTC(),
	}
	_ = s.store.SaveCase(r.Context(), c)
	_ = s.clients.SendCamt026(r.Context(), rfi)
	s.recordTP(r.Context(), "RFI_CAMT026", rfi.OriginalUETR, "", "", rfi.CaseID, "", string(rfi.Rail), "OUTBOUND", "OK", "INFO", 0, "RFI opened", c, "")
	middleware.WriteJSON(w, http.StatusCreated, c)
}

func (s *Service) handleRespondRFI(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	c, ok := s.store.GetCase(ctx, r.PathValue("caseId"))
	if !ok {
		middleware.WriteError(w, http.StatusNotFound, "NFND", "RFI case not found")
		return
	}
	var info iso20022.Camt028AdditionalInfo
	if err := json.NewDecoder(r.Body).Decode(&info); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.028 JSON")
		return
	}
	c.Status = "RESPONDED"
	c.AdditionalInfo = info.AdditionalInfo
	_ = s.store.SaveCase(ctx, *c)
	s.recordTP(ctx, "RFI_RESPOND_CAMT028", c.OriginalUETR, "", "", c.CaseID, "", c.Rail, "INBOUND", "RESPONDED", "INFO", 0, "RFI responded", c, "")
	middleware.WriteJSON(w, http.StatusOK, c)
}

// --- Status Inquiry (pacs.028) ---

func (s *Service) handleStatusInquiry(w http.ResponseWriter, r *http.Request) {
	var req iso20022.Pacs028Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pacs.028 JSON")
		return
	}
	resp, err := s.clients.SendPacs028(r.Context(), req)
	if err != nil {
		s.recordTP(r.Context(), "STATUS_INQUIRY_PACS028", req.OriginalUETR, req.MsgID, "", "", "", string(req.Rail), "OUTBOUND", "ERROR", "WARN", 0, "pacs.028 failed", nil, err.Error())
		middleware.WriteError(w, http.StatusNotFound, "UNKN", err.Error())
		return
	}
	s.recordTP(r.Context(), "STATUS_INQUIRY_PACS028", req.OriginalUETR, req.MsgID, "", resp.OriginalE2EID, "", string(req.Rail), "OUTBOUND", string(resp.TxStatus), "INFO", 0, "pacs.028 status retrieved", resp, "")
	middleware.WriteJSON(w, http.StatusOK, resp)
}

// --- Liquidity & Reconciliation (camt.052 / 054 / pacs.009 / camt.053) ---

func (s *Service) handleCamt052(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var rep iso20022.Camt052Report
	if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.052 JSON")
		return
	}
	pos, ok := s.store.GetLiquidity(ctx, rep.Rail)
	if !ok {
		pos = &store.LiquidityPosition{Rail: rep.Rail, YellowThreshold: 15_000_000, RedThreshold: 10_000_000}
	}
	pos.Balance = rep.Balance
	_ = s.store.SaveLiquidity(ctx, *pos)

	rep.YellowThreshold = pos.YellowThreshold
	rep.RedThreshold = pos.RedThreshold
	rep.AlertLevel = "OK"
	if rep.Balance <= pos.RedThreshold {
		rep.AlertLevel = "RED"
	} else if rep.Balance <= pos.YellowThreshold {
		rep.AlertLevel = "YELLOW"
	}
	rep.ReportedAt = time.Now().UTC()
	middleware.WriteJSON(w, http.StatusOK, rep)
}

func (s *Service) handleCamt054(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var adv iso20022.Camt054Notification
	if err := json.NewDecoder(r.Body).Decode(&adv); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.054 JSON")
		return
	}
	if pos, ok := s.store.GetLiquidity(ctx, adv.Rail); ok {
		if adv.DCIndicator == "CR" {
			pos.Balance += adv.Amount
		} else {
			pos.Balance -= adv.Amount
		}
		_ = s.store.SaveLiquidity(ctx, *pos)
		adv.Balance = pos.Balance
	}
	adv.OccurredAt = time.Now().UTC()
	middleware.WriteJSON(w, http.StatusOK, adv)
}

func (s *Service) handlePacs009(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var xfer iso20022.Pacs009LiquidityTransfer
	if err := json.NewDecoder(r.Body).Decode(&xfer); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pacs.009 JSON")
		return
	}
	if xfer.UETR == "" {
		xfer.UETR = uuid.NewString()
	}
	if pos, ok := s.store.GetLiquidity(ctx, xfer.Rail); ok {
		pos.Balance += xfer.Amount
		_ = s.store.SaveLiquidity(ctx, *pos)
	}
	xfer.Status = "SETTLED"
	xfer.CreatedAt = time.Now().UTC()
	middleware.WriteJSON(w, http.StatusOK, xfer)
}

func (s *Service) handleCamt053(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var stmt iso20022.Camt053Statement
	if err := json.NewDecoder(r.Body).Decode(&stmt); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.053 JSON")
		return
	}
	var glNet float64
	for _, g := range s.store.ListGLEntries(ctx) {
		if stmt.Rail != "" && g.Rail != string(stmt.Rail) {
			continue
		}
		if g.DCIndicator == "CR" {
			glNet += g.Amount
		} else {
			glNet -= g.Amount
		}
	}
	var hubNet float64
	for _, p := range s.store.ListPayments(ctx) {
		if p.Status != iso20022.StatusSettled {
			continue
		}
		if stmt.Rail != "" && p.Rail != stmt.Rail {
			continue
		}
		if p.Direction == iso20022.DirectionInbound {
			hubNet += p.Amount
		} else {
			hubNet -= p.Amount
		}
	}
	diff := math.Abs(hubNet-glNet) + math.Abs(glNet-stmt.NetMovement)
	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"rail":            stmt.Rail,
		"accounting_date": stmt.AccountingDate,
		"hub_net":         hubNet,
		"gl_net":          glNet,
		"statement_net":   stmt.NetMovement,
		"balanced":        diff < 0.01,
		"break_amount":    diff,
	})
}

func (s *Service) handleNetworkHealth(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	fedEvt, fedErr := s.clients.Echo(ctx, iso20022.RailFedNow)
	rtpEvt, rtpErr := s.clients.Echo(ctx, iso20022.RailRTP)
	var expiring []string
	now := time.Now().UTC()
	for _, c := range s.store.ListCerts(ctx) {
		if int(c.ExpiresAt.Sub(now).Hours()/24) <= 60 {
			expiring = append(expiring, c.CertID)
		}
	}
	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"fednow":         fedEvt,
		"fednow_healthy": fedErr == nil && fedEvt.Healthy,
		"rtp":            rtpEvt,
		"rtp_healthy":    rtpErr == nil && rtpEvt.Healthy,
		"expiring_certs": expiring,
	})
}

func (s *Service) handleCreateDispute(w http.ResponseWriter, r *http.Request) {
	var d store.DisputeCase
	if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid dispute JSON")
		return
	}
	if d.DisputeID == "" {
		d.DisputeID = "DSP-" + uuid.NewString()[:8]
	}
	now := time.Now().UTC()
	d.CreatedAt = now
	d.Status = "OPEN"
	if d.Regime == "REG_E" {
		d.StatutoryDueAt = now.Add(10 * 24 * time.Hour)
	} else {
		d.Regime = "UCC_4A"
		d.StatutoryDueAt = now.Add(30 * 24 * time.Hour)
	}
	_ = s.store.SaveDispute(r.Context(), d)
	middleware.WriteJSON(w, http.StatusCreated, d)
}

func (s *Service) handleGetAudit(w http.ResponseWriter, r *http.Request) {
	middleware.WriteJSON(w, http.StatusOK, s.store.ListAuditByUETR(r.Context(), r.PathValue("uetr")))
}

func (s *Service) handlePreValidateProxy(w http.ResponseWriter, r *http.Request) {
	resp, err := s.clients.HTTP.Get(s.clients.EnrichmentURL + "/api/v1/prevalidate?" + r.URL.RawQuery)
	if err != nil {
		middleware.WriteError(w, http.StatusBadGateway, "TECH", err.Error())
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (s *Service) handleAliasProxy(w http.ResponseWriter, r *http.Request) {
	resp, err := s.clients.HTTP.Get(s.clients.EnrichmentURL + "/api/v1/alias?" + r.URL.RawQuery)
	if err != nil {
		middleware.WriteError(w, http.StatusBadGateway, "TECH", err.Error())
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}
