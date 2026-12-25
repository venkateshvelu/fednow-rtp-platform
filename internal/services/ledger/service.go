package ledger

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/middleware"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
)

// PostingRequest represents a memo-hold, hard-post, release, credit, or return posting command.
type PostingRequest struct {
	IdempotencyKey string  `json:"idempotency_key"`
	UETR           string  `json:"uetr"`
	Rail           string  `json:"rail"`
	AccountID      string  `json:"account_id"`
	Amount         float64 `json:"amount"`
	Currency       string  `json:"currency"`
	Direction      string  `json:"direction,omitempty"`
}

// PostingResponse returns atomic posting status and updated balances.
type PostingResponse struct {
	Success          bool    `json:"success"`
	Duplicate        bool    `json:"duplicate,omitempty"`
	EntryID          string  `json:"entry_id,omitempty"`
	ReasonCode       string  `json:"reason_code,omitempty"`
	ReasonDetail     string  `json:"reason_detail,omitempty"`
	AvailableBalance float64 `json:"available_balance"`
	LedgerBalance    float64 `json:"ledger_balance"`
	HeldBalance      float64 `json:"held_balance"`
}

// Service implements Core Posting / Shadow Ledger REST API with strict atomic idempotency.
type Service struct {
	mu    sync.Mutex
	store store.Store
}

func NewService(st store.Store) *Service {
	return &Service{store: st}
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		middleware.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "ledger-api"})
	})
	mux.HandleFunc("GET /api/v1/accounts/{accountId}", s.handleGetAccount)
	mux.HandleFunc("POST /api/v1/ledger/memo-hold", s.handleMemoHold)
	mux.HandleFunc("POST /api/v1/ledger/hard-post", s.handleHardPost)
	mux.HandleFunc("POST /api/v1/ledger/release-hold", s.handleReleaseHold)
	mux.HandleFunc("POST /api/v1/ledger/credit", s.handleCredit)
	mux.HandleFunc("POST /api/v1/ledger/return-debit", s.handleReturnDebit)
	mux.HandleFunc("GET /api/v1/ledger/recon", s.handleRecon)
	return middleware.TraceAndLog("ledger-api", mux)
}

func (s *Service) handleGetAccount(w http.ResponseWriter, r *http.Request) {
	acctID := r.PathValue("accountId")
	acct, ok := s.store.GetAccount(r.Context(), acctID)
	if !ok {
		middleware.WriteError(w, http.StatusNotFound, iso20022.ReasonIncorrectAccount, "account not found")
		return
	}
	middleware.WriteJSON(w, http.StatusOK, acct)
}

func (s *Service) decodeReq(w http.ResponseWriter, r *http.Request) (PostingRequest, bool) {
	if r.Header.Get("X-Simulate-Error") == "500" {
		middleware.WriteError(w, http.StatusInternalServerError, "TECH", "simulated ledger 500")
		return PostingRequest{}, false
	}
	var req PostingRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		middleware.WriteError(w, http.StatusBadRequest, iso20022.ReasonInvalidFormat, "invalid JSON payload")
		return PostingRequest{}, false
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = middleware.IdempotencyKeyFromContext(r.Context())
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = req.UETR
	}
	if req.Currency == "" {
		req.Currency = "USD"
	}
	return req, true
}

func (s *Service) handleMemoHold(w http.ResponseWriter, r *http.Request) {
	req, ok := s.decodeReq(w, r)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx := r.Context()

	idemKey := "MEMO_HOLD:" + req.IdempotencyKey
	if existing, found := s.store.GetLedgerEntryByIdempotency(ctx, idemKey); found {
		acct, _ := s.store.GetAccount(ctx, req.AccountID)
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{
			Success: true, Duplicate: true, EntryID: existing.EntryID,
			AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
		})
		return
	}

	acct, exists := s.store.GetAccount(ctx, req.AccountID)
	if !exists {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonIncorrectAccount, ReasonDetail: "account not found"})
		return
	}
	if acct.Status == "CLOSED" {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonClosedAccount, ReasonDetail: "account closed"})
		return
	}
	if acct.Status == "FROZEN" {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonBlockedAccount, ReasonDetail: "account frozen"})
		return
	}
	if acct.AvailableBalance < req.Amount {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{
			Success: false, ReasonCode: iso20022.ReasonInsufficientFunds,
			ReasonDetail:     fmt.Sprintf("available %.2f < requested %.2f", acct.AvailableBalance, req.Amount),
			AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
		})
		return
	}

	acct.AvailableBalance -= req.Amount
	acct.HeldBalance += req.Amount
	_ = s.store.UpdateAccount(ctx, *acct)

	entry := store.LedgerEntry{
		EntryID: uuid.NewString(), IdempotencyKey: idemKey, UETR: req.UETR,
		AccountID: req.AccountID, EntryType: "MEMO_HOLD", Amount: req.Amount,
		Currency: req.Currency, Status: "POSTED", GLCode: "GL-MEMO-HOLD", CreatedAt: time.Now().UTC(),
	}
	_ = s.store.SaveLedgerEntry(ctx, entry)

	middleware.WriteJSON(w, http.StatusOK, PostingResponse{
		Success: true, EntryID: entry.EntryID,
		AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
	})
}

func (s *Service) handleHardPost(w http.ResponseWriter, r *http.Request) {
	req, ok := s.decodeReq(w, r)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx := r.Context()

	idemKey := "HARD_POST:" + req.IdempotencyKey
	if existing, found := s.store.GetLedgerEntryByIdempotency(ctx, idemKey); found {
		acct, _ := s.store.GetAccount(ctx, req.AccountID)
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{
			Success: true, Duplicate: true, EntryID: existing.EntryID,
			AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
		})
		return
	}

	acct, exists := s.store.GetAccount(ctx, req.AccountID)
	if !exists {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonIncorrectAccount, ReasonDetail: "account not found"})
		return
	}
	acct.HeldBalance -= req.Amount
	if acct.HeldBalance < 0 {
		acct.HeldBalance = 0
	}
	acct.LedgerBalance -= req.Amount
	acct.DailySent += req.Amount
	_ = s.store.UpdateAccount(ctx, *acct)

	entry := store.LedgerEntry{
		EntryID: uuid.NewString(), IdempotencyKey: idemKey, UETR: req.UETR,
		AccountID: req.AccountID, EntryType: "HARD_POST_DEBIT", Amount: req.Amount,
		Currency: req.Currency, Status: "POSTED", GLCode: "GL-CASH-OUT", CreatedAt: time.Now().UTC(),
	}
	_ = s.store.SaveLedgerEntry(ctx, entry)
	_ = s.store.SaveGLEntry(ctx, store.GLEntry{
		GLEntryID: uuid.NewString(), UETR: req.UETR, Rail: req.Rail,
		GLAccount: "GL-SETTLEMENT-" + req.Rail, DCIndicator: "DR",
		Amount: req.Amount, AccountingDate: time.Now().UTC().Format("2006-01-02"), CreatedAt: time.Now().UTC(),
	})

	middleware.WriteJSON(w, http.StatusOK, PostingResponse{
		Success: true, EntryID: entry.EntryID,
		AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
	})
}

func (s *Service) handleReleaseHold(w http.ResponseWriter, r *http.Request) {
	req, ok := s.decodeReq(w, r)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx := r.Context()

	idemKey := "RELEASE_HOLD:" + req.IdempotencyKey
	if existing, found := s.store.GetLedgerEntryByIdempotency(ctx, idemKey); found {
		acct, _ := s.store.GetAccount(ctx, req.AccountID)
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{
			Success: true, Duplicate: true, EntryID: existing.EntryID,
			AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
		})
		return
	}

	acct, exists := s.store.GetAccount(ctx, req.AccountID)
	if !exists {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonIncorrectAccount, ReasonDetail: "account not found"})
		return
	}
	if acct.HeldBalance >= req.Amount {
		acct.HeldBalance -= req.Amount
		acct.AvailableBalance += req.Amount
		_ = s.store.UpdateAccount(ctx, *acct)
	}
	entry := store.LedgerEntry{
		EntryID: uuid.NewString(), IdempotencyKey: idemKey, UETR: req.UETR,
		AccountID: req.AccountID, EntryType: "RELEASE_HOLD", Amount: req.Amount,
		Currency: req.Currency, Status: "REVERSED", GLCode: "GL-MEMO-RELEASE", CreatedAt: time.Now().UTC(),
	}
	_ = s.store.SaveLedgerEntry(ctx, entry)

	middleware.WriteJSON(w, http.StatusOK, PostingResponse{
		Success: true, EntryID: entry.EntryID,
		AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
	})
}

func (s *Service) handleCredit(w http.ResponseWriter, r *http.Request) {
	req, ok := s.decodeReq(w, r)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx := r.Context()

	idemKey := "CREDIT:" + req.IdempotencyKey
	if existing, found := s.store.GetLedgerEntryByIdempotency(ctx, idemKey); found {
		acct, _ := s.store.GetAccount(ctx, req.AccountID)
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{
			Success: true, Duplicate: true, EntryID: existing.EntryID,
			AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
		})
		return
	}

	acct, exists := s.store.GetAccount(ctx, req.AccountID)
	if !exists {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonIncorrectAccount, ReasonDetail: "creditor account not found"})
		return
	}
	switch acct.Status {
	case "CLOSED":
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonClosedAccount, ReasonDetail: "account closed"})
		return
	case "FROZEN", "POST_NO_CREDITS":
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonBlockedAccount, ReasonDetail: "account restricted: " + acct.Status})
		return
	}
	if req.Currency != acct.Currency {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonInvalidTransaction, ReasonDetail: "currency mismatch"})
		return
	}

	acct.AvailableBalance += req.Amount
	acct.LedgerBalance += req.Amount
	_ = s.store.UpdateAccount(ctx, *acct)

	entry := store.LedgerEntry{
		EntryID: uuid.NewString(), IdempotencyKey: idemKey, UETR: req.UETR,
		AccountID: req.AccountID, EntryType: "MEMO_CREDIT", Amount: req.Amount,
		Currency: req.Currency, Status: "POSTED", GLCode: "GL-CASH-IN", CreatedAt: time.Now().UTC(),
	}
	_ = s.store.SaveLedgerEntry(ctx, entry)
	_ = s.store.SaveGLEntry(ctx, store.GLEntry{
		GLEntryID: uuid.NewString(), UETR: req.UETR, Rail: req.Rail,
		GLAccount: "GL-SETTLEMENT-" + req.Rail, DCIndicator: "CR",
		Amount: req.Amount, AccountingDate: time.Now().UTC().Format("2006-01-02"), CreatedAt: time.Now().UTC(),
	})

	middleware.WriteJSON(w, http.StatusOK, PostingResponse{
		Success: true, EntryID: entry.EntryID,
		AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
	})
}

func (s *Service) handleReturnDebit(w http.ResponseWriter, r *http.Request) {
	req, ok := s.decodeReq(w, r)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx := r.Context()

	idemKey := "RETURN_DEBIT:" + req.IdempotencyKey
	if existing, found := s.store.GetLedgerEntryByIdempotency(ctx, idemKey); found {
		acct, _ := s.store.GetAccount(ctx, req.AccountID)
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{
			Success: true, Duplicate: true, EntryID: existing.EntryID,
			AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
		})
		return
	}

	acct, exists := s.store.GetAccount(ctx, req.AccountID)
	if !exists {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonIncorrectAccount, ReasonDetail: "account not found"})
		return
	}
	if acct.AvailableBalance < req.Amount {
		middleware.WriteJSON(w, http.StatusOK, PostingResponse{Success: false, ReasonCode: iso20022.ReasonInsufficientFunds, ReasonDetail: "insufficient balance for voluntary return"})
		return
	}
	acct.AvailableBalance -= req.Amount
	acct.LedgerBalance -= req.Amount
	_ = s.store.UpdateAccount(ctx, *acct)

	entry := store.LedgerEntry{
		EntryID: uuid.NewString(), IdempotencyKey: idemKey, UETR: req.UETR,
		AccountID: req.AccountID, EntryType: "RETURN_DEBIT", Amount: req.Amount,
		Currency: req.Currency, Status: "POSTED", GLCode: "GL-RETURN-OUT", CreatedAt: time.Now().UTC(),
	}
	_ = s.store.SaveLedgerEntry(ctx, entry)
	middleware.WriteJSON(w, http.StatusOK, PostingResponse{
		Success: true, EntryID: entry.EntryID,
		AvailableBalance: acct.AvailableBalance, LedgerBalance: acct.LedgerBalance, HeldBalance: acct.HeldBalance,
	})
}

func (s *Service) handleRecon(w http.ResponseWriter, r *http.Request) {
	entries := s.store.ListGLEntries(r.Context())
	var dr, cr float64
	for _, e := range entries {
		if e.DCIndicator == "DR" {
			dr += e.Amount
		} else {
			cr += e.Amount
		}
	}
	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"gl_entry_count": len(entries),
		"total_debit":    dr,
		"total_credit":   cr,
		"net_position":   cr - dr,
		"entries":        entries,
	})
}
