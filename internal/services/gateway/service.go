package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/middleware"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
)

type Service struct {
	mu          sync.RWMutex
	store       store.Store
	journal     map[string]iso20022.Pacs002Response
	railHealthy map[iso20022.Rail]bool
	failCount   map[iso20022.Rail]int
	admiEvents  []iso20022.Admi004Event
}

func NewService() *Service {
	return NewServiceWithStore(nil)
}

func NewServiceWithStore(st store.Store) *Service {
	return &Service{
		store:   st,
		journal: make(map[string]iso20022.Pacs002Response),
		railHealthy: map[iso20022.Rail]bool{
			iso20022.RailFedNow: true,
			iso20022.RailRTP:    true,
		},
		failCount: make(map[iso20022.Rail]int),
	}
}

func (s *Service) recordTP(ctx context.Context, tp, uetr, e2e, rail, status, level, summary string, start time.Time, payload any) {
	if s.store == nil {
		return
	}
	_ = s.store.SaveTouchpoint(ctx, observability.TouchpointEvent{
		TraceID:    middleware.TraceIDFromContext(ctx),
		UETR:       uetr,
		EndToEndID: e2e,
		Service:    "network-gateway",
		Touchpoint: tp,
		Rail:       rail,
		Direction:  "OUTBOUND",
		Status:     status,
		Level:      level,
		LatencyMS:  time.Since(start).Milliseconds(),
		Summary:    summary,
		Payload:    payload,
	})
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		s.mu.RLock()
		defer s.mu.RUnlock()
		middleware.WriteJSON(w, http.StatusOK, map[string]any{
			"status": "ok", "service": "network-gateway",
			"fednow_healthy": s.railHealthy[iso20022.RailFedNow],
			"rtp_healthy":    s.railHealthy[iso20022.RailRTP],
		})
	})
	mux.HandleFunc("POST /api/v1/gateway/pacs008", s.handleSendPacs008)
	mux.HandleFunc("POST /api/v1/gateway/pacs028", s.handlePacs028)
	mux.HandleFunc("POST /api/v1/gateway/pacs004", s.handlePacs004)
	mux.HandleFunc("POST /api/v1/gateway/pain013", s.handlePain013)
	mux.HandleFunc("POST /api/v1/gateway/camt056", s.handleCamt056)
	mux.HandleFunc("POST /api/v1/gateway/camt026", s.handleCamt026)
	mux.HandleFunc("POST /api/v1/gateway/echo", s.handleEcho)
	mux.HandleFunc("POST /api/v1/gateway/rail-health", s.handleSetRailHealth)
	return middleware.TraceAndLog("network-gateway", mux)
}

func (s *Service) handleSendPacs008(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var p iso20022.CanonicalPayment
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pacs.008 JSON")
		return
	}
	if p.Rail == "" {
		p.Rail = iso20022.RailFedNow
	}

	s.mu.RLock()
	healthy := s.railHealthy[p.Rail]
	s.mu.RUnlock()
	if !healthy {
		s.recordTP(r.Context(), "GW_CIRCUIT_BREAKER_OPEN", p.UETR, p.EndToEndID, string(p.Rail), "ERROR", "ERROR", "rail circuit breaker open", start, nil)
		middleware.WriteError(w, http.StatusServiceUnavailable, iso20022.ReasonCentralBankReject, "rail circuit breaker open: "+string(p.Rail))
		return
	}

	sim := strings.ToUpper(r.Header.Get("X-Simulate-Network"))
	rem := strings.ToUpper(p.RemittanceInfo)

	if sim == "TIMEOUT" || strings.Contains(rem, "SIM_TIMEOUT") {
		resp := iso20022.Pacs002Response{
			MsgID: "STS-" + uuid.NewString()[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
			OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
			TxStatus: iso20022.TxStatusACSC, AdditionalInfo: "settled after initial timeout",
			SettledAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
		}
		if strings.Contains(rem, "SIM_TIMEOUT_RJCT") {
			resp.TxStatus = iso20022.TxStatusRJCT
			resp.ReasonCode = iso20022.ReasonCentralBankReject
			resp.AdditionalInfo = "not found/rejected after timeout"
		}
		s.mu.Lock()
		s.journal[p.UETR] = resp
		s.mu.Unlock()
		s.recordTP(r.Context(), "GW_PACS008_TIMEOUT", p.UETR, p.EndToEndID, string(p.Rail), "TIMEOUT", "WARN", "simulated 504 timeout; awaiting pacs.028", start, resp)
		middleware.WriteError(w, http.StatusGatewayTimeout, "TIMEOUT", "simulated network timeout; trigger pacs.028")
		return
	}

	if sim == "RJCT" || strings.Contains(rem, "SIM_RJCT") {
		reason := iso20022.ReasonIncorrectAccount
		if strings.Contains(rem, "DS04") {
			reason = iso20022.ReasonCentralBankReject
		}
		resp := iso20022.Pacs002Response{
			MsgID: "STS-" + uuid.NewString()[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
			OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
			TxStatus: iso20022.TxStatusRJCT, ReasonCode: reason, AdditionalInfo: "simulated creditor/rail rejection",
			CreatedAt: time.Now().UTC(),
		}
		s.mu.Lock()
		s.journal[p.UETR] = resp
		s.mu.Unlock()
		s.recordTP(r.Context(), "GW_PACS002_RJCT", p.UETR, p.EndToEndID, string(p.Rail), "REJECTED", "WARN", "network rejected: "+reason, start, resp)
		middleware.WriteJSON(w, http.StatusOK, resp)
		return
	}

	status := iso20022.TxStatusACSC
	if p.Rail == iso20022.RailRTP && strings.Contains(rem, "SIM_ACWP") {
		status = iso20022.TxStatusACWP
	}
	resp := iso20022.Pacs002Response{
		MsgID: "STS-" + uuid.NewString()[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
		OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
		TxStatus: status, AdditionalInfo: "accepted and settled in real time",
		SettledAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
	}
	s.mu.Lock()
	s.journal[p.UETR] = resp
	s.mu.Unlock()
	s.recordTP(r.Context(), "GW_PACS002_"+status, p.UETR, p.EndToEndID, string(p.Rail), status, "INFO", "pacs.008 settled on "+string(p.Rail), start, resp)
	middleware.WriteJSON(w, http.StatusOK, resp)
}

func (s *Service) handlePacs028(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var req iso20022.Pacs028Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pacs.028 JSON")
		return
	}
	s.mu.RLock()
	resp, ok := s.journal[req.OriginalUETR]
	s.mu.RUnlock()
	if !ok {
		s.recordTP(r.Context(), "GW_PACS028_INQUIRY", req.OriginalUETR, "", string(req.Rail), "UNKNOWN", "WARN", "UETR not found in journal", start, req)
		middleware.WriteError(w, http.StatusNotFound, "UNKN", "transaction status unknown in network journal")
		return
	}
	s.recordTP(r.Context(), "GW_PACS028_INQUIRY", req.OriginalUETR, resp.OriginalE2EID, string(req.Rail), resp.TxStatus, "INFO", "resolved status from network journal", start, resp)
	middleware.WriteJSON(w, http.StatusOK, resp)
}

func (s *Service) handlePacs004(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var ret iso20022.Pacs004Return
	if err := json.NewDecoder(r.Body).Decode(&ret); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pacs.004 JSON")
		return
	}
	if err := iso20022.ValidateReturnCode(ret.Rail, ret.ReasonCode, ret.ReturnAmount, ret.OriginalAmount); err != nil {
		resp := iso20022.Pacs002Response{
			MsgID: "STS-" + uuid.NewString()[:8], OriginalUETR: ret.ReturnUETR, Rail: ret.Rail,
			TxStatus: iso20022.TxStatusRJCT, ReasonCode: iso20022.ReasonInvalidFormat, AdditionalInfo: err.Error(),
			CreatedAt: time.Now().UTC(),
		}
		s.recordTP(r.Context(), "GW_PACS004_RETURN", ret.ReturnUETR, "", string(ret.Rail), "REJECTED", "WARN", err.Error(), start, resp)
		middleware.WriteJSON(w, http.StatusOK, resp)
		return
	}
	resp := iso20022.Pacs002Response{
		MsgID: "STS-" + uuid.NewString()[:8], OriginalUETR: ret.ReturnUETR, Rail: ret.Rail,
		TxStatus: iso20022.TxStatusACSC, AdditionalInfo: "return settled", SettledAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
	}
	s.recordTP(r.Context(), "GW_PACS004_RETURN", ret.ReturnUETR, "", string(ret.Rail), "ACSC", "INFO", "return settled", start, resp)
	middleware.WriteJSON(w, http.StatusOK, resp)
}

func (s *Service) handlePain013(w http.ResponseWriter, r *http.Request) {
	var rfp iso20022.Pain013RfP
	if err := json.NewDecoder(r.Body).Decode(&rfp); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid pain.013 JSON")
		return
	}
	middleware.WriteJSON(w, http.StatusOK, map[string]any{"rfp_id": rfp.RfPID, "status": "DELIVERED", "rail": rfp.Rail})
}

func (s *Service) handleCamt056(w http.ResponseWriter, r *http.Request) {
	var rec iso20022.Camt056Recall
	if err := json.NewDecoder(r.Body).Decode(&rec); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.056 JSON")
		return
	}
	middleware.WriteJSON(w, http.StatusOK, map[string]any{"case_id": rec.CaseID, "status": "DELIVERED", "rail": rec.Rail})
}

func (s *Service) handleCamt026(w http.ResponseWriter, r *http.Request) {
	var rfi iso20022.Camt026RFI
	if err := json.NewDecoder(r.Body).Decode(&rfi); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid camt.026 JSON")
		return
	}
	middleware.WriteJSON(w, http.StatusOK, map[string]any{"case_id": rfi.CaseID, "status": "DELIVERED", "rail": rfi.Rail})
}

func (s *Service) handleEcho(w http.ResponseWriter, r *http.Request) {
	rail := iso20022.Rail(strings.ToUpper(r.URL.Query().Get("rail")))
	if rail == "" {
		rail = iso20022.RailFedNow
	}
	s.mu.RLock()
	healthy := s.railHealthy[rail]
	s.mu.RUnlock()
	evt := iso20022.Admi004Event{
		MsgID: "ECHO-" + uuid.NewString()[:8], Rail: rail, EventCode: "ECHO",
		Healthy: healthy, LatencyMS: 12, OccurredAt: time.Now().UTC(),
		Description: "automated echo/ping health check",
	}
	s.mu.Lock()
	s.admiEvents = append(s.admiEvents, evt)
	s.mu.Unlock()
	if !healthy {
		middleware.WriteJSON(w, http.StatusServiceUnavailable, evt)
		return
	}
	middleware.WriteJSON(w, http.StatusOK, evt)
}

func (s *Service) handleSetRailHealth(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Rail    iso20022.Rail `json:"rail"`
		Healthy bool          `json:"healthy"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid JSON")
		return
	}
	s.mu.Lock()
	s.railHealthy[req.Rail] = req.Healthy
	s.mu.Unlock()
	middleware.WriteJSON(w, http.StatusOK, req)
}
