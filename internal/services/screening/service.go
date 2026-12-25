package screening

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/middleware"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
)

// ScreenRequest is evaluated for OFAC/SDN sanctions, AML/BSA rules, and fraud scoring.
type ScreenRequest struct {
	UETR         string  `json:"uetr"`
	Direction    string  `json:"direction"` // OUTBOUND or INBOUND
	Rail         string  `json:"rail"`
	Amount       float64 `json:"amount"`
	DebtorName   string  `json:"debtor_name"`
	CreditorName string  `json:"creditor_name"`
	Remittance   string  `json:"remittance,omitempty"`
}

// ScreenResponse returns deterministic PASS, REVIEW_HOLD, or BLOCK_HIT decisions.
type ScreenResponse struct {
	Decision    string    `json:"decision"` // PASS, REVIEW_HOLD, BLOCK_HIT
	OFACHit     bool      `json:"ofac_hit"`
	FraudScore  int       `json:"fraud_score"` // 0-100
	AMLFlag     bool      `json:"aml_flag"`
	ReasonCode  string    `json:"reason_code,omitempty"`
	Detail      string    `json:"detail"`
	EvaluatedAt time.Time `json:"evaluated_at"`
}

// Service implements real-time Screening API (BR-006, US-009, US-010, US-032).
type Service struct {
	store store.Store
}

func NewService(st store.Store) *Service {
	return &Service{store: st}
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		middleware.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "screening-api"})
	})
	mux.HandleFunc("POST /api/v1/screen", s.handleScreen)
	return middleware.TraceAndLog("screening-api", mux)
}

func (s *Service) handleScreen(w http.ResponseWriter, r *http.Request) {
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

	resp := s.Evaluate(req)
	// Store immutable compliance audit record (BR-006 / US-009)
	_ = s.store.AppendAudit(r.Context(), store.AuditEvent{
		EventID:     uuid.NewString(),
		UETR:        req.UETR,
		Rail:        req.Rail,
		MessageType: "SCREENING_DECISION",
		Direction:   req.Direction,
		Actor:       "screening-api",
		Payload:     resp,
	})
	middleware.WriteJSON(w, http.StatusOK, resp)
}

// Evaluate applies deterministic OFAC, AML, and Fraud test hooks.
// - Name/remittance containing "SANCTION", "OFAC", or "SDN" => BLOCK_HIT (RR04)
// - Name/remittance containing "FRAUD" => BLOCK_HIT (FRAD, score 95)
// - Name/remittance containing "REVIEW" or "HOLD" => REVIEW_HOLD (score 72)
// - Amount >= 5,000,000 => AMLFlag=true, score 45, still PASS (with AML alert logged)
func (s *Service) Evaluate(req ScreenRequest) ScreenResponse {
	now := time.Now().UTC()
	combined := strings.ToUpper(req.DebtorName + " " + req.CreditorName + " " + req.Remittance)

	if strings.Contains(combined, "SANCTION") || strings.Contains(combined, "OFAC") || strings.Contains(combined, "SDN") {
		return ScreenResponse{
			Decision:    "BLOCK_HIT",
			OFACHit:     true,
			FraudScore:  100,
			ReasonCode:  iso20022.ReasonRegulatoryReason,
			Detail:      "OFAC/SDN watchlist match detected",
			EvaluatedAt: now,
		}
	}
	if strings.Contains(combined, "FRAUD") {
		return ScreenResponse{
			Decision:    "BLOCK_HIT",
			OFACHit:     false,
			FraudScore:  95,
			ReasonCode:  iso20022.ReasonFraud,
			Detail:      "high-confidence fraud rule hit",
			EvaluatedAt: now,
		}
	}
	if strings.Contains(combined, "REVIEW") || strings.Contains(combined, "HOLD") {
		return ScreenResponse{
			Decision:    "REVIEW_HOLD",
			OFACHit:     false,
			FraudScore:  72,
			AMLFlag:     true,
			ReasonCode:  iso20022.ReasonRegulatoryReason,
			Detail:      "flagged for compliance analyst review",
			EvaluatedAt: now,
		}
	}
	amlFlag := req.Amount >= 5_000_000.00
	score := 12
	if amlFlag {
		score = 45
	}
	return ScreenResponse{
		Decision:    "PASS",
		OFACHit:     false,
		FraudScore:  score,
		AMLFlag:     amlFlag,
		Detail:      "cleared OFAC/AML/fraud screening",
		EvaluatedAt: now,
	}
}
