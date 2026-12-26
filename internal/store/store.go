package store

import (
	"context"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
)

// IdempotencyRecord stores cached HTTP/command responses for 7-day dedup (BR-004, US-007).
type IdempotencyRecord struct {
	Key        string
	MsgID      string
	EndToEndID string
	UETR       string
	Operation  string
	StatusCode int
	Body       []byte
	CreatedAt  time.Time
}

// Account represents a DDA/Savings/GL account in Core / Shadow Ledger.
type Account struct {
	AccountID        string  `json:"account_id"`
	RoutingNumber    string  `json:"routing_number"`
	CustomerName     string  `json:"customer_name"`
	Tier             string  `json:"tier"`         // CONSUMER, SMB, CORPORATE
	AccountType      string  `json:"account_type"` // DDA, SAVINGS, GL
	Currency         string  `json:"currency"`
	Status           string  `json:"status"` // ACTIVE, CLOSED, FROZEN, POST_NO_CREDITS
	AvailableBalance float64 `json:"available_balance"`
	LedgerBalance    float64 `json:"ledger_balance"`
	HeldBalance      float64 `json:"held_balance"`
	DailySent        float64 `json:"daily_sent"`
}

// LedgerEntry records every atomic ledger posting.
type LedgerEntry struct {
	EntryID        string    `json:"entry_id"`
	IdempotencyKey string    `json:"idempotency_key"`
	UETR           string    `json:"uetr"`
	AccountID      string    `json:"account_id"`
	EntryType      string    `json:"entry_type"`
	Amount         float64   `json:"amount"`
	Currency       string    `json:"currency"`
	Status         string    `json:"status"`
	GLCode         string    `json:"gl_code"`
	CreatedAt      time.Time `json:"created_at"`
}

// GLEntry records double-entry general ledger postings for camt.053 reconciliation (BR-022).
type GLEntry struct {
	GLEntryID      string    `json:"gl_entry_id"`
	UETR           string    `json:"uetr"`
	Rail           string    `json:"rail"`
	GLAccount      string    `json:"gl_account"`
	DCIndicator    string    `json:"dc_indicator"` // DR or CR
	Amount         float64   `json:"amount"`
	AccountingDate string    `json:"accounting_date"`
	CreatedAt      time.Time `json:"created_at"`
}

// Participant represents a FedNow/RTP routing directory entry (BR-023, US-030).
type Participant struct {
	RoutingNumber   string    `json:"routing_number"`
	InstitutionName string    `json:"institution_name"`
	FedNowEnabled   bool      `json:"fednow_enabled"`
	FedNowSend      bool      `json:"fednow_send"`
	FedNowReceive   bool      `json:"fednow_receive"`
	FedNowRfP       bool      `json:"fednow_rfp"`
	RTPEnabled      bool      `json:"rtp_enabled"`
	RTPSend         bool      `json:"rtp_send"`
	RTPReceive      bool      `json:"rtp_receive"`
	RTPRfP          bool      `json:"rtp_rfp"`
	UnitCostFedNow  float64   `json:"unit_cost_fednow"`
	UnitCostRTP     float64   `json:"unit_cost_rtp"`
	SyncedAt        time.Time `json:"synced_at"`
}

// AliasRecord maps email/phone/UID aliases to routing+account (BR-024, US-031).
type AliasRecord struct {
	Alias         string `json:"alias"`
	AliasType     string `json:"alias_type"` // EMAIL, PHONE, UID
	RoutingNumber string `json:"routing_number"`
	AccountNumber string `json:"account_number"`
	CustomerName  string `json:"customer_name"`
	ConsentActive bool   `json:"consent_active"`
}

// CertRecord tracks mTLS and XMLDSig certificate expiry for rotation alerts (US-004).
type CertRecord struct {
	CertID    string    `json:"cert_id"`
	Rail      string    `json:"rail"`
	Usage     string    `json:"usage"` // MTLS or XMLDSIG
	ExpiresAt time.Time `json:"expires_at"`
	Active    bool      `json:"active"`
}

// InvestigationCase tracks camt.026 RFI, camt.056 recall, and pacs.028 inquiry cases.
type InvestigationCase struct {
	CaseID         string    `json:"case_id"`
	CaseType       string    `json:"case_type"` // RFI_CAMT026, RECALL_CAMT056, INQUIRY_PACS028
	Direction      string    `json:"direction"`
	Rail           string    `json:"rail"`
	OriginalUETR   string    `json:"original_uetr"`
	Status         string    `json:"status"` // OPEN, HOLD_PLACED, RESPONDED, CLOSED_ACCEPTED, CLOSED_REJECTED
	ReasonCode     string    `json:"reason_code,omitempty"`
	AdditionalInfo string    `json:"additional_info,omitempty"`
	ReturnUETR     string    `json:"return_uetr,omitempty"`
	SLADueAt       time.Time `json:"sla_due_at"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// LiquidityPosition tracks FedMaster / RTP Prefunded Joint Account balances (BR-020, BR-021).
type LiquidityPosition struct {
	Rail            iso20022.Rail `json:"rail"`
	AccountName     string        `json:"account_name"`
	Balance         float64       `json:"balance"`
	YellowThreshold float64       `json:"yellow_threshold"`
	RedThreshold    float64       `json:"red_threshold"`
	UpdatedAt       time.Time     `json:"updated_at"`
}

// AuditEvent is an immutable WORM audit record (BR-026, US-034, 7-year retention).
type AuditEvent struct {
	EventID     string    `json:"event_id"`
	UETR        string    `json:"uetr,omitempty"`
	Rail        string    `json:"rail,omitempty"`
	MessageType string    `json:"message_type"`
	Direction   string    `json:"direction"`
	Actor       string    `json:"actor"`
	Payload     any       `json:"payload"`
	RawXML      string    `json:"raw_xml,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// DisputeCase tracks Reg E (consumer) vs UCC 4A (commercial) disputes (US-033).
type DisputeCase struct {
	DisputeID         string    `json:"dispute_id"`
	UETR              string    `json:"uetr"`
	Regime            string    `json:"regime"` // REG_E or UCC_4A
	Status            string    `json:"status"`
	ProvisionalCredit bool      `json:"provisional_credit"`
	StatutoryDueAt    time.Time `json:"statutory_due_at"`
	Notes             string    `json:"notes"`
	CreatedAt         time.Time `json:"created_at"`
}

// Store defines the persistence contract implemented by both MemoryStore and PostgresStore.
type Store interface {
	// Metadata for observability dashboard & startup banner
	StorageMode() string   // "POSTGRES" or "IN-MEMORY"
	StorageDetail() string // host/db or fallback reason
	GetTableCounts(ctx context.Context) map[string]int64

	// Idempotency (BR-004)
	GetIdempotency(ctx context.Context, key string) (*IdempotencyRecord, bool)
	FindDuplicatePayment(ctx context.Context, msgID, e2eID, uetr string) (*iso20022.CanonicalPayment, bool)
	SaveIdempotency(ctx context.Context, rec IdempotencyRecord) error

	// Payments
	SavePayment(ctx context.Context, p iso20022.CanonicalPayment) error
	GetPayment(ctx context.Context, uetr string) (*iso20022.CanonicalPayment, bool)
	ListPayments(ctx context.Context) []iso20022.CanonicalPayment

	// Ledger & GL (BR-005, BR-007, BR-009, BR-022)
	GetAccount(ctx context.Context, accountID string) (*Account, bool)
	UpdateAccount(ctx context.Context, acct Account) error
	GetLedgerEntryByIdempotency(ctx context.Context, key string) (*LedgerEntry, bool)
	SaveLedgerEntry(ctx context.Context, e LedgerEntry) error
	ListLedgerEntries(ctx context.Context, uetr string) []LedgerEntry
	SaveGLEntry(ctx context.Context, g GLEntry) error
	ListGLEntries(ctx context.Context) []GLEntry

	// RfP (BR-011..013)
	SaveRfP(ctx context.Context, r iso20022.Pain013RfP) error
	GetRfP(ctx context.Context, rfpID string) (*iso20022.Pain013RfP, bool)
	ListRfPs(ctx context.Context) []iso20022.Pain013RfP

	// Returns (BR-014..016)
	SaveReturn(ctx context.Context, ret iso20022.Pacs004Return) error
	GetReturn(ctx context.Context, returnUETR string) (*iso20022.Pacs004Return, bool)

	// Investigations (BR-017..019)
	SaveCase(ctx context.Context, c InvestigationCase) error
	GetCase(ctx context.Context, caseID string) (*InvestigationCase, bool)
	FindOpenRecallByUETR(ctx context.Context, uetr string) (*InvestigationCase, bool)

	// Directory & Alias (BR-023, BR-024)
	UpsertParticipant(ctx context.Context, p Participant) error
	GetParticipant(ctx context.Context, rtn string) (*Participant, bool)
	ListParticipants(ctx context.Context) []Participant
	GetAlias(ctx context.Context, alias string) (*AliasRecord, bool)

	// Liquidity (BR-020..021)
	GetLiquidity(ctx context.Context, rail iso20022.Rail) (*LiquidityPosition, bool)
	SaveLiquidity(ctx context.Context, pos LiquidityPosition) error

	// Certs, Disputes & Immutable Audit (BR-002, BR-025, BR-026)
	ListCerts(ctx context.Context) []CertRecord
	SaveCert(ctx context.Context, c CertRecord) error
	SaveDispute(ctx context.Context, d DisputeCase) error
	GetDispute(ctx context.Context, id string) (*DisputeCase, bool)
	AppendAudit(ctx context.Context, e AuditEvent) error
	ListAuditByUETR(ctx context.Context, uetr string) []AuditEvent

	// Observability Touchpoints
	SaveTouchpoint(ctx context.Context, e observability.TouchpointEvent) error
	ListTouchpoints(ctx context.Context, filter observability.EventFilter) []observability.TouchpointEvent
}
