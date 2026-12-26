package store

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
)

// MemoryStore is a thread-safe in-memory Store seeded with realistic accounts,
// participants, aliases, liquidity positions, and certificates for local dev & CI/VM SIT.
type MemoryStore struct {
	mu            sync.RWMutex
	detail        string
	idempotency   map[string]IdempotencyRecord
	payments      map[string]iso20022.CanonicalPayment
	msgIndex      map[string]string
	e2eIndex      map[string]string
	accounts      map[string]Account
	ledgerEntries map[string]LedgerEntry
	glEntries     []GLEntry
	rfps          map[string]iso20022.Pain013RfP
	returns       map[string]iso20022.Pacs004Return
	cases         map[string]InvestigationCase
	participants  map[string]Participant
	aliases       map[string]AliasRecord
	liquidity     map[iso20022.Rail]LiquidityPosition
	certs         map[string]CertRecord
	disputes      map[string]DisputeCase
	audit         []AuditEvent
	touchpoints   []observability.TouchpointEvent
}

// NewMemoryStore creates and seeds an in-memory store.
func NewMemoryStore() *MemoryStore {
	s := &MemoryStore{
		detail:        "in-memory mode",
		idempotency:   make(map[string]IdempotencyRecord),
		payments:      make(map[string]iso20022.CanonicalPayment),
		msgIndex:      make(map[string]string),
		e2eIndex:      make(map[string]string),
		accounts:      make(map[string]Account),
		ledgerEntries: make(map[string]LedgerEntry),
		rfps:          make(map[string]iso20022.Pain013RfP),
		returns:       make(map[string]iso20022.Pacs004Return),
		cases:         make(map[string]InvestigationCase),
		participants:  make(map[string]Participant),
		aliases:       make(map[string]AliasRecord),
		liquidity:     make(map[iso20022.Rail]LiquidityPosition),
		certs:         make(map[string]CertRecord),
		disputes:      make(map[string]DisputeCase),
	}
	s.seed()
	return s
}

func (s *MemoryStore) SetDetail(detail string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.detail = detail
}

func (s *MemoryStore) StorageMode() string { return "IN-MEMORY" }

func (s *MemoryStore) StorageDetail() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.detail
}

func (s *MemoryStore) GetTableCounts(_ context.Context) map[string]int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return map[string]int64{
		"payments":            int64(len(s.payments)),
		"idempotency_keys":    int64(len(s.idempotency)),
		"ledger_accounts":     int64(len(s.accounts)),
		"ledger_entries":      int64(len(s.ledgerEntries)),
		"gl_entries":          int64(len(s.glEntries)),
		"audit_events":        int64(len(s.audit)),
		"payment_touchpoints": int64(len(s.touchpoints)),
		"rfp_requests":        int64(len(s.rfps)),
		"investigations":      int64(len(s.cases)),
	}
}

func (s *MemoryStore) seed() {
	now := time.Now().UTC()
	accts := []Account{
		{AccountID: "ACC-1001", RoutingNumber: "021000021", CustomerName: "Alice Johnson", Tier: "CONSUMER", AccountType: "DDA", Currency: "USD", Status: "ACTIVE", AvailableBalance: 100000.00, LedgerBalance: 100000.00},
		{AccountID: "ACC-1002", RoutingNumber: "021000021", CustomerName: "Bob Smith", Tier: "CONSUMER", AccountType: "DDA", Currency: "USD", Status: "ACTIVE", AvailableBalance: 5000.00, LedgerBalance: 5000.00},
		{AccountID: "ACC-SMB1", RoutingNumber: "021000021", CustomerName: "Acme Supply LLC", Tier: "SMB", AccountType: "DDA", Currency: "USD", Status: "ACTIVE", AvailableBalance: 1000000.00, LedgerBalance: 1000000.00},
		{AccountID: "ACC-CORP1", RoutingNumber: "021000021", CustomerName: "Global Treasury Corp", Tier: "CORPORATE", AccountType: "DDA", Currency: "USD", Status: "ACTIVE", AvailableBalance: 50000000.00, LedgerBalance: 50000000.00},
		{AccountID: "ACC-LOW", RoutingNumber: "021000021", CustomerName: "Low Balance User", Tier: "CONSUMER", AccountType: "DDA", Currency: "USD", Status: "ACTIVE", AvailableBalance: 10.00, LedgerBalance: 10.00},
		{AccountID: "ACC-CLOSED", RoutingNumber: "021000021", CustomerName: "Closed Account Holder", Tier: "CONSUMER", AccountType: "DDA", Currency: "USD", Status: "CLOSED", AvailableBalance: 0.00, LedgerBalance: 0.00},
		{AccountID: "ACC-FROZEN", RoutingNumber: "021000021", CustomerName: "Frozen Account Holder", Tier: "CONSUMER", AccountType: "DDA", Currency: "USD", Status: "FROZEN", AvailableBalance: 2500.00, LedgerBalance: 2500.00},
		{AccountID: "ACC-NOCREDIT", RoutingNumber: "021000021", CustomerName: "Restricted Credit User", Tier: "CONSUMER", AccountType: "DDA", Currency: "USD", Status: "POST_NO_CREDITS", AvailableBalance: 500.00, LedgerBalance: 500.00},
	}
	for _, a := range accts {
		s.accounts[a.AccountID] = a
	}

	parts := []Participant{
		{RoutingNumber: "021000021", InstitutionName: "Our Bank NA", FedNowEnabled: true, FedNowSend: true, FedNowReceive: true, FedNowRfP: true, RTPEnabled: true, RTPSend: true, RTPReceive: true, RTPRfP: true, UnitCostFedNow: 0.045, UnitCostRTP: 0.045, SyncedAt: now},
		{RoutingNumber: "026009593", InstitutionName: "Bank of America NA", FedNowEnabled: true, FedNowSend: true, FedNowReceive: true, FedNowRfP: true, RTPEnabled: true, RTPSend: true, RTPReceive: true, RTPRfP: true, UnitCostFedNow: 0.045, UnitCostRTP: 0.035, SyncedAt: now},
		{RoutingNumber: "071000013", InstitutionName: "FedNow Only Bank", FedNowEnabled: true, FedNowSend: true, FedNowReceive: true, FedNowRfP: true, RTPEnabled: false, UnitCostFedNow: 0.040, UnitCostRTP: 0.00, SyncedAt: now},
		{RoutingNumber: "121000358", InstitutionName: "RTP Only Bank", FedNowEnabled: false, RTPEnabled: true, RTPSend: true, RTPReceive: true, RTPRfP: true, UnitCostFedNow: 0.00, UnitCostRTP: 0.040, SyncedAt: now},
		{RoutingNumber: "999999999", InstitutionName: "Legacy Non-Instant Bank", FedNowEnabled: false, RTPEnabled: false, SyncedAt: now},
	}
	for _, p := range parts {
		s.participants[p.RoutingNumber] = p
	}

	s.aliases["alice@example.com"] = AliasRecord{Alias: "alice@example.com", AliasType: "EMAIL", RoutingNumber: "021000021", AccountNumber: "ACC-1001", CustomerName: "Alice Johnson", ConsentActive: true}
	s.aliases["+15550001002"] = AliasRecord{Alias: "+15550001002", AliasType: "PHONE", RoutingNumber: "021000021", AccountNumber: "ACC-1002", CustomerName: "Bob Smith", ConsentActive: true}

	s.liquidity[iso20022.RailFedNow] = LiquidityPosition{Rail: iso20022.RailFedNow, AccountName: "FedMaster Account", Balance: 50000000.00, YellowThreshold: 15000000.00, RedThreshold: 10000000.00, UpdatedAt: now}
	s.liquidity[iso20022.RailRTP] = LiquidityPosition{Rail: iso20022.RailRTP, AccountName: "TCH RTP Prefunded Joint Account (FRBNY)", Balance: 40000000.00, YellowThreshold: 15000000.00, RedThreshold: 10000000.00, UpdatedAt: now}

	s.certs["cert-fednow-mtls-1"] = CertRecord{CertID: "cert-fednow-mtls-1", Rail: "FEDNOW", Usage: "MTLS", ExpiresAt: now.Add(20 * 24 * time.Hour), Active: true}
	s.certs["cert-rtp-xmldsig-1"] = CertRecord{CertID: "cert-rtp-xmldsig-1", Rail: "RTP", Usage: "XMLDSIG", ExpiresAt: now.Add(180 * 24 * time.Hour), Active: true}
}

func (s *MemoryStore) GetIdempotency(_ context.Context, key string) (*IdempotencyRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.idempotency[key]
	if !ok {
		return nil, false
	}
	cp := r
	return &cp, true
}

func (s *MemoryStore) FindDuplicatePayment(_ context.Context, msgID, e2eID, uetr string) (*iso20022.CanonicalPayment, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if uetr != "" {
		if p, ok := s.payments[uetr]; ok {
			cp := p
			return &cp, true
		}
	}
	if msgID != "" {
		if u, ok := s.msgIndex[msgID]; ok {
			if p, ok2 := s.payments[u]; ok2 {
				cp := p
				return &cp, true
			}
		}
	}
	if e2eID != "" {
		if u, ok := s.e2eIndex[e2eID]; ok {
			if p, ok2 := s.payments[u]; ok2 {
				cp := p
				return &cp, true
			}
		}
	}
	return nil, false
}

func (s *MemoryStore) SaveIdempotency(_ context.Context, rec IdempotencyRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now().UTC()
	}
	s.idempotency[rec.Key] = rec
	return nil
}

func (s *MemoryStore) SavePayment(_ context.Context, p iso20022.CanonicalPayment) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.CreatedAt.IsZero() {
		p.CreatedAt = time.Now().UTC()
	}
	p.UpdatedAt = time.Now().UTC()
	s.payments[p.UETR] = p
	if p.MsgID != "" {
		s.msgIndex[p.MsgID] = p.UETR
	}
	if p.EndToEndID != "" {
		s.e2eIndex[p.EndToEndID] = p.UETR
	}
	return nil
}

func (s *MemoryStore) GetPayment(_ context.Context, uetr string) (*iso20022.CanonicalPayment, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.payments[uetr]
	if !ok {
		return nil, false
	}
	cp := p
	return &cp, true
}

func (s *MemoryStore) ListPayments(_ context.Context) []iso20022.CanonicalPayment {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]iso20022.CanonicalPayment, 0, len(s.payments))
	for _, p := range s.payments {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out
}

func (s *MemoryStore) GetAccount(_ context.Context, accountID string) (*Account, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	a, ok := s.accounts[accountID]
	if !ok {
		return nil, false
	}
	cp := a
	return &cp, true
}

func (s *MemoryStore) UpdateAccount(_ context.Context, acct Account) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts[acct.AccountID] = acct
	return nil
}

func (s *MemoryStore) GetLedgerEntryByIdempotency(_ context.Context, key string) (*LedgerEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.ledgerEntries[key]
	if !ok {
		return nil, false
	}
	cp := e
	return &cp, true
}

func (s *MemoryStore) SaveLedgerEntry(_ context.Context, e LedgerEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ledgerEntries[e.IdempotencyKey] = e
	return nil
}

func (s *MemoryStore) ListLedgerEntries(_ context.Context, uetr string) []LedgerEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []LedgerEntry
	for _, e := range s.ledgerEntries {
		if uetr == "" || e.UETR == uetr {
			out = append(out, e)
		}
	}
	return out
}

func (s *MemoryStore) SaveGLEntry(_ context.Context, g GLEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.glEntries = append(s.glEntries, g)
	return nil
}

func (s *MemoryStore) ListGLEntries(_ context.Context) []GLEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]GLEntry, len(s.glEntries))
	copy(out, s.glEntries)
	return out
}

func (s *MemoryStore) SaveRfP(_ context.Context, r iso20022.Pain013RfP) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r.UpdatedAt = time.Now().UTC()
	s.rfps[r.RfPID] = r
	return nil
}

func (s *MemoryStore) GetRfP(_ context.Context, rfpID string) (*iso20022.Pain013RfP, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.rfps[rfpID]
	if !ok {
		return nil, false
	}
	cp := r
	return &cp, true
}

func (s *MemoryStore) ListRfPs(_ context.Context) []iso20022.Pain013RfP {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]iso20022.Pain013RfP, 0, len(s.rfps))
	for _, r := range s.rfps {
		out = append(out, r)
	}
	return out
}

func (s *MemoryStore) SaveReturn(_ context.Context, ret iso20022.Pacs004Return) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.returns[ret.ReturnUETR] = ret
	return nil
}

func (s *MemoryStore) GetReturn(_ context.Context, returnUETR string) (*iso20022.Pacs004Return, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.returns[returnUETR]
	if !ok {
		return nil, false
	}
	cp := r
	return &cp, true
}

func (s *MemoryStore) SaveCase(_ context.Context, c InvestigationCase) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c.UpdatedAt = time.Now().UTC()
	s.cases[c.CaseID] = c
	return nil
}

func (s *MemoryStore) GetCase(_ context.Context, caseID string) (*InvestigationCase, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.cases[caseID]
	if !ok {
		return nil, false
	}
	cp := c
	return &cp, true
}

func (s *MemoryStore) FindOpenRecallByUETR(_ context.Context, uetr string) (*InvestigationCase, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, c := range s.cases {
		if c.CaseType == "RECALL_CAMT056" && c.OriginalUETR == uetr && (c.Status == "OPEN" || c.Status == "HOLD_PLACED") {
			cp := c
			return &cp, true
		}
	}
	return nil, false
}

func (s *MemoryStore) UpsertParticipant(_ context.Context, p Participant) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p.SyncedAt = time.Now().UTC()
	s.participants[p.RoutingNumber] = p
	return nil
}

func (s *MemoryStore) GetParticipant(_ context.Context, rtn string) (*Participant, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.participants[rtn]
	if !ok {
		return nil, false
	}
	cp := p
	return &cp, true
}

func (s *MemoryStore) ListParticipants(_ context.Context) []Participant {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Participant, 0, len(s.participants))
	for _, p := range s.participants {
		out = append(out, p)
	}
	return out
}

func (s *MemoryStore) GetAlias(_ context.Context, alias string) (*AliasRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	a, ok := s.aliases[alias]
	if !ok {
		return nil, false
	}
	cp := a
	return &cp, true
}

func (s *MemoryStore) GetLiquidity(_ context.Context, rail iso20022.Rail) (*LiquidityPosition, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	l, ok := s.liquidity[rail]
	if !ok {
		return nil, false
	}
	cp := l
	return &cp, true
}

func (s *MemoryStore) SaveLiquidity(_ context.Context, pos LiquidityPosition) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	pos.UpdatedAt = time.Now().UTC()
	s.liquidity[pos.Rail] = pos
	return nil
}

func (s *MemoryStore) ListCerts(_ context.Context) []CertRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]CertRecord, 0, len(s.certs))
	for _, c := range s.certs {
		out = append(out, c)
	}
	return out
}

func (s *MemoryStore) SaveCert(_ context.Context, c CertRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.certs[c.CertID] = c
	return nil
}

func (s *MemoryStore) SaveDispute(_ context.Context, d DisputeCase) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disputes[d.DisputeID] = d
	return nil
}

func (s *MemoryStore) GetDispute(_ context.Context, id string) (*DisputeCase, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.disputes[id]
	if !ok {
		return nil, false
	}
	cp := d
	return &cp, true
}

func (s *MemoryStore) AppendAudit(_ context.Context, e AuditEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	s.audit = append(s.audit, e)
	return nil
}

func (s *MemoryStore) ListAuditByUETR(_ context.Context, uetr string) []AuditEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []AuditEvent
	for _, e := range s.audit {
		if uetr == "" || e.UETR == uetr {
			out = append(out, e)
		}
	}
	return out
}

func (s *MemoryStore) SaveTouchpoint(_ context.Context, e observability.TouchpointEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.EventID == "" {
		e.EventID = uuid.NewString()
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	if e.Level == "" {
		e.Level = "DEBUG"
	}
	s.touchpoints = append(s.touchpoints, e)
	if len(s.touchpoints) > 5000 {
		s.touchpoints = s.touchpoints[len(s.touchpoints)-5000:]
	}
	slog.Debug("touchpoint",
		"event_id", e.EventID,
		"trace_id", e.TraceID,
		"uetr", e.UETR,
		"msg_id", e.MsgID,
		"instr_id", e.InstrID,
		"end_to_end_id", e.EndToEndID,
		"idempotency_key", e.IdempotencyKey,
		"tp_service", e.Service,
		"touchpoint", e.Touchpoint,
		"rail", e.Rail,
		"direction", e.Direction,
		"status", e.Status,
		"latency_ms", e.LatencyMS,
		"summary", e.Summary,
		"error", e.Error,
	)
	return nil
}

func (s *MemoryStore) ListTouchpoints(_ context.Context, f observability.EventFilter) []observability.TouchpointEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	limit := f.Limit
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	var out []observability.TouchpointEvent
	for i := len(s.touchpoints) - 1; i >= 0; i-- {
		e := s.touchpoints[i]
		if f.EndToEndID != "" && !strings.EqualFold(e.EndToEndID, f.EndToEndID) && !strings.Contains(strings.ToUpper(e.UETR), strings.ToUpper(f.EndToEndID)) {
			continue
		}
		if f.UETR != "" && !strings.EqualFold(e.UETR, f.UETR) {
			continue
		}
		if f.Service != "" && !strings.EqualFold(e.Service, f.Service) {
			continue
		}
		if f.Level != "" && !strings.EqualFold(e.Level, f.Level) {
			continue
		}
		if f.Touchpoint != "" && !strings.Contains(strings.ToUpper(e.Touchpoint), strings.ToUpper(f.Touchpoint)) {
			continue
		}
		out = append(out, e)
		if len(out) >= limit {
			break
		}
	}
	return out
}
