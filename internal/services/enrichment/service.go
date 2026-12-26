package enrichment

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/middleware"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
)

// EnrichRequest is sent by orchestrator or Channel API to enrich & route a payment.
type EnrichRequest struct {
	UETR          string        `json:"uetr"`
	Amount        float64       `json:"amount"`
	Currency      string        `json:"currency"`
	DebtorAccount string        `json:"debtor_account"`
	CreditorRTN   string        `json:"creditor_rtn"`
	PreferredRail iso20022.Rail `json:"preferred_rail,omitempty"`
	IsRfP         bool          `json:"is_rfp,omitempty"`
	FedNowHealthy bool          `json:"fednow_healthy"`
	RTPHealthy    bool          `json:"rtp_healthy"`
}

// EnrichResponse returns routing decision, tier limit check, and participant metadata.
type EnrichResponse struct {
	Approved        bool          `json:"approved"`
	SelectedRail    iso20022.Rail `json:"selected_rail,omitempty"`
	ReasonCode      string        `json:"reason_code,omitempty"`
	ReasonDetail    string        `json:"reason_detail,omitempty"`
	Tier            string        `json:"tier,omitempty"`
	TxLimitUSD      float64       `json:"tx_limit_usd,omitempty"`
	DailyLimitUSD   float64       `json:"daily_limit_usd,omitempty"`
	DailySentUSD    float64       `json:"daily_sent_usd,omitempty"`
	InstitutionName string        `json:"institution_name,omitempty"`
	EstimatedCost   float64       `json:"estimated_cost,omitempty"`
}

// Service provides Enrichment REST API endpoints (BR-008, BR-023, BR-024, BR-025).
type Service struct {
	cfg   config.Config
	store store.Store
}

func NewService(cfg config.Config, st store.Store) *Service {
	return &Service{cfg: cfg, store: st}
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		middleware.WriteJSON(w, http.StatusOK, map[string]string{
			"status": "ok", "service": "enrichment-api", "storage_mode": s.store.StorageMode(),
		})
	})
	mux.HandleFunc("POST /api/v1/enrich", s.handleEnrich)
	mux.HandleFunc("GET /api/v1/prevalidate", s.handlePreValidate)
	mux.HandleFunc("GET /api/v1/alias", s.handleAliasLookup)
	mux.HandleFunc("GET /api/v1/directory", s.handleListDirectory)
	mux.HandleFunc("POST /api/v1/directory/sync", s.handleSyncParticipant)
	return middleware.TraceAndLog("enrichment-api", mux)
}

func (s *Service) handleEnrich(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.Header.Get("X-Simulate-Error") == "500" {
		middleware.WriteError(w, http.StatusInternalServerError, "TECH", "simulated enrichment 500")
		return
	}
	if r.Header.Get("X-Simulate-Error") == "429" {
		middleware.WriteError(w, http.StatusTooManyRequests, "RATE", "simulated enrichment 429")
		return
	}

	var req EnrichRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid JSON payload")
		return
	}
	if !req.FedNowHealthy && !req.RTPHealthy && r.Header.Get("X-All-Rails-Down") != "true" {
		req.FedNowHealthy = true
		req.RTPHealthy = true
	}

	res := s.Enrich(r, req)
	status := "OK"
	level := "DEBUG"
	if !res.Approved {
		status = "REJECTED"
		level = "WARN"
	}
	ctx := r.Context()
	_ = s.store.SaveTouchpoint(ctx, observability.TouchpointEvent{
		TraceID:        middleware.TraceIDFromContext(ctx),
		UETR:           req.UETR,
		MsgID:          middleware.MsgIDFromContext(ctx),
		InstrID:        middleware.InstrIDFromContext(ctx),
		EndToEndID:     middleware.EndToEndIDFromContext(ctx),
		IdempotencyKey: middleware.IdempotencyKeyFromContext(ctx),
		Service:        "enrichment-api",
		Touchpoint:     "ENRICH_ROUTING_AND_LIMITS",
		Rail:           string(res.SelectedRail),
		Direction:      "OUTBOUND",
		Status:         status,
		Level:          level,
		LatencyMS:      time.Since(start).Milliseconds(),
		Summary:        fmt.Sprintf("rail=%s tier=%s approved=%v %s", res.SelectedRail, res.Tier, res.Approved, res.ReasonDetail),
		Payload:        res,
	})
	middleware.WriteJSON(w, http.StatusOK, res)
}

func (s *Service) Enrich(r *http.Request, req EnrichRequest) EnrichResponse {
	ctx := r.Context()
	if req.Amount <= 0 {
		return EnrichResponse{Approved: false, ReasonCode: iso20022.ReasonAmountExceeded, ReasonDetail: "amount must be positive"}
	}
	if req.Amount > s.cfg.NetworkCapUSD {
		return EnrichResponse{Approved: false, ReasonCode: iso20022.ReasonAmountExceeded, ReasonDetail: fmt.Sprintf("exceeds $%.2f network cap", s.cfg.NetworkCapUSD)}
	}

	acct, ok := s.store.GetAccount(ctx, req.DebtorAccount)
	if !ok {
		return EnrichResponse{Approved: false, ReasonCode: iso20022.ReasonIncorrectAccount, ReasonDetail: "debtor account not found"}
	}
	if acct.Status != "ACTIVE" {
		code := iso20022.ReasonBlockedAccount
		if acct.Status == "CLOSED" {
			code = iso20022.ReasonClosedAccount
		}
		return EnrichResponse{Approved: false, ReasonCode: code, ReasonDetail: "debtor account status: " + acct.Status}
	}

	txLim, dailyLim := s.tierLimits(acct.Tier)
	if req.Amount > txLim {
		return EnrichResponse{Approved: false, ReasonCode: iso20022.ReasonAmountExceeded, ReasonDetail: fmt.Sprintf("exceeds %s per-tx limit $%.2f", acct.Tier, txLim), Tier: acct.Tier, TxLimitUSD: txLim, DailyLimitUSD: dailyLim}
	}
	if acct.DailySent+req.Amount > dailyLim {
		return EnrichResponse{Approved: false, ReasonCode: iso20022.ReasonAmountExceeded, ReasonDetail: fmt.Sprintf("exceeds %s daily limit $%.2f", acct.Tier, dailyLim), Tier: acct.Tier, TxLimitUSD: txLim, DailyLimitUSD: dailyLim, DailySentUSD: acct.DailySent}
	}

	part, ok := s.store.GetParticipant(ctx, req.CreditorRTN)
	if !ok {
		return EnrichResponse{Approved: false, ReasonCode: iso20022.ReasonIncorrectAgent, ReasonDetail: "creditor RTN not in participant directory"}
	}

	fedOK := part.FedNowEnabled && part.FedNowReceive && req.FedNowHealthy
	rtpOK := part.RTPEnabled && part.RTPReceive && req.RTPHealthy
	if req.IsRfP {
		fedOK = fedOK && part.FedNowRfP
		rtpOK = rtpOK && part.RTPRfP
	}

	var selected iso20022.Rail
	var cost float64
	switch {
	case req.PreferredRail == iso20022.RailFedNow && fedOK:
		selected, cost = iso20022.RailFedNow, part.UnitCostFedNow
	case req.PreferredRail == iso20022.RailRTP && rtpOK:
		selected, cost = iso20022.RailRTP, part.UnitCostRTP
	case fedOK && rtpOK:
		if part.UnitCostRTP > 0 && part.UnitCostRTP < part.UnitCostFedNow {
			selected, cost = iso20022.RailRTP, part.UnitCostRTP
		} else {
			selected, cost = iso20022.RailFedNow, part.UnitCostFedNow
		}
	case fedOK:
		selected, cost = iso20022.RailFedNow, part.UnitCostFedNow
	case rtpOK:
		selected, cost = iso20022.RailRTP, part.UnitCostRTP
	default:
		return EnrichResponse{
			Approved:        false,
			ReasonCode:      iso20022.ReasonIncorrectAgent,
			ReasonDetail:    "creditor RTN ineligible or rails unhealthy; fallback to Same-Day ACH or Fedwire",
			InstitutionName: part.InstitutionName,
		}
	}

	return EnrichResponse{
		Approved:        true,
		SelectedRail:    selected,
		Tier:            acct.Tier,
		TxLimitUSD:      txLim,
		DailyLimitUSD:   dailyLim,
		DailySentUSD:    acct.DailySent,
		InstitutionName: part.InstitutionName,
		EstimatedCost:   cost,
	}
}

func (s *Service) tierLimits(tier string) (float64, float64) {
	switch strings.ToUpper(tier) {
	case "CORPORATE":
		return s.cfg.CorporateTxLimitUSD, s.cfg.CorporateDailyLimitUSD
	case "SMB":
		return s.cfg.SMBTxLimitUSD, s.cfg.SMBDailyLimitUSD
	default:
		return s.cfg.ConsumerTxLimitUSD, s.cfg.ConsumerDailyLimitUSD
	}
}

func (s *Service) handlePreValidate(w http.ResponseWriter, r *http.Request) {
	rtn := r.URL.Query().Get("rtn")
	acct := r.URL.Query().Get("account")
	if len(rtn) != 9 || !digitsOnly(rtn) {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonIncorrectAgent, "RTN must be 9 numeric digits")
		return
	}
	part, ok := s.store.GetParticipant(r.Context(), rtn)
	if !ok {
		middleware.WriteJSON(w, http.StatusOK, map[string]any{
			"eligible": false, "routing_number": rtn, "account": acct, "fallback_rail": "ACH_OR_FEDWIRE",
		})
		return
	}
	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"eligible": part.FedNowEnabled || part.RTPEnabled, "routing_number": rtn, "account": acct,
		"institution_name": part.InstitutionName, "fednow_receive": part.FedNowReceive,
		"rtp_receive": part.RTPReceive, "fednow_rfp": part.FedNowRfP, "rtp_rfp": part.RTPRfP,
	})
}

func (s *Service) handleAliasLookup(w http.ResponseWriter, r *http.Request) {
	alias := r.URL.Query().Get("alias")
	rec, ok := s.store.GetAlias(r.Context(), alias)
	if !ok || !rec.ConsentActive {
		middleware.WriteError(w, http.StatusNotFound, iso20022.ReasonIncorrectAccount, "alias not found or consent inactive")
		return
	}
	middleware.WriteJSON(w, http.StatusOK, rec)
}

func (s *Service) handleListDirectory(w http.ResponseWriter, r *http.Request) {
	middleware.WriteJSON(w, http.StatusOK, s.store.ListParticipants(r.Context()))
}

func (s *Service) handleSyncParticipant(w http.ResponseWriter, r *http.Request) {
	var p store.Participant
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid participant JSON")
		return
	}
	if len(p.RoutingNumber) != 9 {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonIncorrectAgent, "routing_number must be 9 digits")
		return
	}
	_ = s.store.UpsertParticipant(r.Context(), p)
	middleware.WriteJSON(w, http.StatusOK, p)
}

func digitsOnly(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
