package screening

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/middleware"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
)

type ScreenRequest struct {
	UETR         string  `json:"uetr"`
	Direction    string  `json:"direction"`
	Rail         string  `json:"rail"`
	Amount       float64 `json:"amount"`
	DebtorName   string  `json:"debtor_name"`
	CreditorName string  `json:"creditor_name"`
	Remittance   string  `json:"remittance,omitempty"`
}

type ScreenResponse struct {
	Decision    string    `json:"decision"` // PASS, REVIEW_HOLD, BLOCK_HIT
	OFACHit     bool      `json:"ofac_hit"`
	FraudScore  int       `json:"fraud_score"`
	AMLFlag     bool      `json:"aml_flag"`
	ReasonCode  string    `json:"reason_code,omitempty"`
	Detail      string    `json:"detail"`
	EvaluatedAt time.Time `json:"evaluated_at"`
}

type Service struct {
	store store.Store
}

func NewService(st store.Store) *Service {
	return &Service{store: st}
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		middleware.WriteJSON(w, http.StatusOK, map[string]string{
			"status": "ok", "service": "screening-api", "storage_mode": s.store.StorageMode(),
		})
	})
	mux.HandleFunc("POST /api/v1/screen", s.handleScreen)
	return middleware.TraceAndLog("screening-api", mux)
}

func (s *Service) handleScreen(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.Header.Get("X-Simulate-Error") == "500" {
		middleware.WriteError(w, http.StatusInternalServerError, "TECH", "simulated screening 500")
		return
	}
	if r.Header.Get("X-Simulate-Error") == "429" {
		middleware.WriteError(w, http.StatusTooManyRequests, "RATE", "simulated screening 429")
		return
	}

	var req ScreenRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid JSON payload")
		return
	}

	ctx := r.Context()
	resp := s.Evaluate(req)
	_ = s.store.AppendAudit(ctx, store.AuditEvent{
		EventID:     uuid.NewString(),
		UETR:        req.UETR,
		Rail:        req.Rail,
		MessageType: "SCREENING_DECISION",
		Direction:   req.Direction,
		Actor:       "screening-api",
		Payload:     resp,
	})

	level := "DEBUG"
	if resp.Decision == "BLOCK_HIT" {
		level = "ERROR"
	} else if resp.Decision == "REVIEW_HOLD" {
		level = "WARN"
	}
	_ = s.store.SaveTouchpoint(ctx, observability.TouchpointEvent{
		TraceID:        middleware.TraceIDFromContext(ctx),
		UETR:           req.UETR,
		MsgID:          middleware.MsgIDFromContext(ctx),
		InstrID:        middleware.InstrIDFromContext(ctx),
		EndToEndID:     middleware.EndToEndIDFromContext(ctx),
		IdempotencyKey: middleware.IdempotencyKeyFromContext(ctx),
		Service:        "screening-api",
		Touchpoint:     "SCREEN_OFAC_AML_FRAUD",
		Rail:           req.Rail,
		Direction:      req.Direction,
		Status:         resp.Decision,
		Level:          level,
		LatencyMS:      time.Since(start).Milliseconds(),
		Summary:        fmt.Sprintf("decision=%s ofac=%v fraud_score=%d aml=%v %s", resp.Decision, resp.OFACHit, resp.FraudScore, resp.AMLFlag, resp.Detail),
		Payload:        resp,
	})
	middleware.WriteJSON(w, http.StatusOK, resp)
}

func (s *Service) Evaluate(req ScreenRequest) ScreenResponse {
	now := time.Now().UTC()
	combined := strings.ToUpper(req.DebtorName + " " + req.CreditorName + " " + req.Remittance)

	if strings.Contains(combined, "SANCTION") || strings.Contains(combined, "OFAC") || strings.Contains(combined, "SDN") {
		return ScreenResponse{
			Decision: "BLOCK_HIT", OFACHit: true, FraudScore: 100,
			ReasonCode: iso20022.ReasonRegulatoryReason, Detail: "OFAC/SDN watchlist match detected", EvaluatedAt: now,
		}
	}
	if strings.Contains(combined, "FRAUD") {
		return ScreenResponse{
			Decision: "BLOCK_HIT", OFACHit: false, FraudScore: 95,
			ReasonCode: iso20022.ReasonFraud, Detail: "high-confidence fraud rule hit", EvaluatedAt: now,
		}
	}
	if strings.Contains(combined, "REVIEW") || strings.Contains(combined, "HOLD") {
		return ScreenResponse{
			Decision: "REVIEW_HOLD", OFACHit: false, FraudScore: 72, AMLFlag: true,
			ReasonCode: iso20022.ReasonRegulatoryReason, Detail: "flagged for compliance analyst review", EvaluatedAt: now,
		}
	}
	amlFlag := req.Amount >= 5_000_000.00
	score := 12
	if amlFlag {
		score = 45
	}
	return ScreenResponse{
		Decision: "PASS", OFACHit: false, FraudScore: score, AMLFlag: amlFlag,
		Detail: "cleared OFAC/AML/fraud screening", EvaluatedAt: now,
	}
}
