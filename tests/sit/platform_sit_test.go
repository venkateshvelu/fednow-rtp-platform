package sit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/broker"
	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/services/channel"
	"github.com/bank/fednow-rtp-platform/internal/services/enrichment"
	"github.com/bank/fednow-rtp-platform/internal/services/gateway"
	"github.com/bank/fednow-rtp-platform/internal/services/ledger"
	"github.com/bank/fednow-rtp-platform/internal/services/screening"
	"github.com/bank/fednow-rtp-platform/internal/store"
	ptemporal "github.com/bank/fednow-rtp-platform/internal/temporal"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
	"go.temporal.io/sdk/testsuite"
)

type testEnv struct {
	store      *store.MemoryStore
	broker     *broker.MemoryBroker
	enrichSrv  *httptest.Server
	screenSrv  *httptest.Server
	ledgerSrv  *httptest.Server
	gwSrv      *httptest.Server
	channelSrv *httptest.Server
	clients    *clients.PlatformClients
	close      func()
}

func setupEnv(t *testing.T) *testEnv {
	t.Helper()
	cfg := config.Load()
	st := store.NewMemoryStore()
	br := broker.NewMemoryBroker()

	enrichSrv := httptest.NewServer(enrichment.NewService(cfg, st).Handler())
	screenSrv := httptest.NewServer(screening.NewService(st).Handler())
	ledgerSrv := httptest.NewServer(ledger.NewService(st).Handler())
	gwSrv := httptest.NewServer(gateway.NewService().Handler())

	cl := clients.NewPlatformClients(enrichSrv.URL, screenSrv.URL, ledgerSrv.URL, gwSrv.URL)
	chSrv := httptest.NewServer(channel.NewService(st, br, cl).Handler())

	return &testEnv{
		store: st, broker: br,
		enrichSrv: enrichSrv, screenSrv: screenSrv, ledgerSrv: ledgerSrv, gwSrv: gwSrv, channelSrv: chSrv,
		clients: cl,
		close: func() {
			chSrv.Close()
			gwSrv.Close()
			ledgerSrv.Close()
			screenSrv.Close()
			enrichSrv.Close()
		},
	}
}

func doJSON(t *testing.T, method, url string, body any, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

// US-001, US-002, US-003, US-004: Connectivity, admi.004 echo/ping, circuit breaker, cert expiry alerts.
func TestSIT_HealthEchoAndCertRotation(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	resp, data := doJSON(t, http.MethodGet, env.channelSrv.URL+"/api/v1/health/network", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, data)
	}
	var res map[string]any
	_ = json.Unmarshal(data, &res)
	if res["fednow_healthy"] != true || res["rtp_healthy"] != true {
		t.Fatalf("expected both rails healthy: %s", data)
	}
	exp, _ := res["expiring_certs"].([]any)
	if len(exp) == 0 {
		t.Fatalf("expected seeded cert expiring in 20 days to trigger alert")
	}

	// Simulate RTP outage / circuit breaker
	doJSON(t, http.MethodPost, env.gwSrv.URL+"/api/v1/gateway/rail-health", map[string]any{"rail": "RTP", "healthy": false}, nil)
	resp2, data2 := doJSON(t, http.MethodGet, env.channelSrv.URL+"/api/v1/health/network", nil, nil)
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with degraded rail status, got %d", resp2.StatusCode)
	}
	var res2 map[string]any
	_ = json.Unmarshal(data2, &res2)
	if res2["rtp_healthy"] != false {
		t.Fatalf("expected rtp_healthy=false after circuit breaker flip: %s", data2)
	}
}

// US-007, US-013, US-014, US-015, US-034: Outbound pain.001 -> pacs.008 Happy Path, Smart Routing, Ledger Hard-Post & Idempotency Replay.
func TestSIT_OutboundHappyPath_SmartRoutingAndIdempotency(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	uetr := uuid.NewString()
	req := iso20022.Pain001Request{
		MsgID: "MSG-OUT-1", EndToEndID: "E2E-OUT-1", UETR: uetr,
		Amount: 500.00, Currency: "USD",
		Debtor:         iso20022.Party{Name: "Alice Johnson", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
		Creditor:       iso20022.Party{Name: "Bob Supplier", AccountNumber: "999888777", RoutingNumber: "026009593"}, // RTP cheaper ($0.035 vs $0.045)
		RemittanceInfo: "Invoice 2026-01",
		Channel:        "API",
	}
	headers := map[string]string{"Idempotency-Key": "IDEM-KEY-001"}
	resp, data := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/payments", req, headers)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, data)
	}
	var p iso20022.CanonicalPayment
	_ = json.Unmarshal(data, &p)
	if p.Status != iso20022.StatusSettled {
		t.Fatalf("expected SETTLED, got %s (%s)", p.Status, p.ReasonDetail)
	}
	if p.Rail != iso20022.RailRTP {
		t.Fatalf("expected smart router to select RTP (lower unit cost), got %s", p.Rail)
	}

	acct, _ := env.store.GetAccount(context.Background(), "ACC-1001")
	if acct.AvailableBalance != 99500.00 || acct.LedgerBalance != 99500.00 || acct.HeldBalance != 0 {
		t.Fatalf("unexpected balance after hard-post: %+v", acct)
	}

	// Idempotency replay with same Idempotency-Key must NOT double-debit
	resp2, data2 := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/payments", req, headers)
	if resp2.Header.Get("X-Idempotency-Replay") != "true" {
		t.Fatalf("expected X-Idempotency-Replay=true, got %s", data2)
	}
	acct2, _ := env.store.GetAccount(context.Background(), "ACC-1001")
	if acct2.AvailableBalance != 99500.00 {
		t.Fatalf("double-debit occurred on idempotency replay: %+v", acct2)
	}

	// Verify immutable audit event recorded (US-034)
	if len(env.store.ListAuditByUETR(context.Background(), uetr)) == 0 {
		t.Fatalf("expected immutable audit events for UETR %s", uetr)
	}
}

// US-015, US-016: Outbound RJCT Saga Compensation & Timeout -> pacs.028 Recovery.
func TestSIT_OutboundExceptions_RJCTCompensationAndTimeoutPacs028(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	// 1. Network RJCT must automatically release memo-hold (Saga Compensation)
	reqRJCT := iso20022.Pain001Request{
		MsgID: "MSG-RJCT-1", EndToEndID: "E2E-RJCT-1", UETR: uuid.NewString(),
		Amount: 200.00, Currency: "USD",
		Debtor:         iso20022.Party{Name: "Alice Johnson", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
		Creditor:       iso20022.Party{Name: "Bob", AccountNumber: "12345", RoutingNumber: "071000013"}, // FedNow only
		RemittanceInfo: "SIM_RJCT DS04",
	}
	resp, data := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/payments", reqRJCT, nil)
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on RJCT, got %d: %s", resp.StatusCode, data)
	}
	acct, _ := env.store.GetAccount(context.Background(), "ACC-1001")
	if acct.AvailableBalance != 100000.00 || acct.HeldBalance != 0 {
		t.Fatalf("expected memo-hold to be released on RJCT, got %+v", acct)
	}

	// 2. Network TIMEOUT must trigger pacs.028 inquiry (NO blind retry) and resolve ACSC
	reqTO := iso20022.Pain001Request{
		MsgID: "MSG-TO-1", EndToEndID: "E2E-TO-1", UETR: uuid.NewString(),
		Amount: 150.00, Currency: "USD",
		Debtor:         iso20022.Party{Name: "Alice Johnson", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
		Creditor:       iso20022.Party{Name: "Bob", AccountNumber: "12345", RoutingNumber: "071000013"},
		RemittanceInfo: "SIM_TIMEOUT recover via pacs028",
	}
	resp2, data2 := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/payments", reqTO, nil)
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 after pacs.028 resolved ACSC, got %d: %s", resp2.StatusCode, data2)
	}
	var p2 iso20022.CanonicalPayment
	_ = json.Unmarshal(data2, &p2)
	if p2.Status != iso20022.StatusSettled {
		t.Fatalf("expected SETTLED after pacs.028 recovery, got %s", p2.Status)
	}
}

// US-009, US-010, US-032: Screening (OFAC hit, REVIEW hold, Fraud block) and Limit Enforcement ($10M cap + Consumer tier).
func TestSIT_ScreeningAndLimitsExceptions(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	cases := []struct {
		name     string
		req      iso20022.Pain001Request
		wantCode string
	}{
		{
			name: "OFAC Sanctions Hit",
			req: iso20022.Pain001Request{
				MsgID: "M-OFAC", EndToEndID: "E-OFAC", UETR: uuid.NewString(), Amount: 100, Currency: "USD",
				Debtor:   iso20022.Party{Name: "Alice", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
				Creditor: iso20022.Party{Name: "SDN SANCTION Entity", AccountNumber: "555", RoutingNumber: "071000013"},
			},
			wantCode: iso20022.ReasonRegulatoryReason,
		},
		{
			name: "Fraud Block",
			req: iso20022.Pain001Request{
				MsgID: "M-FRAD", EndToEndID: "E-FRAD", UETR: uuid.NewString(), Amount: 100, Currency: "USD",
				Debtor:   iso20022.Party{Name: "Alice", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
				Creditor: iso20022.Party{Name: "FRAUD Mule", AccountNumber: "555", RoutingNumber: "071000013"},
			},
			wantCode: iso20022.ReasonFraud,
		},
		{
			name: "Exceeds Consumer Tier Limit ($25K)",
			req: iso20022.Pain001Request{
				MsgID: "M-TIER", EndToEndID: "E-TIER", UETR: uuid.NewString(), Amount: 30000, Currency: "USD",
				Debtor:   iso20022.Party{Name: "Alice", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
				Creditor: iso20022.Party{Name: "Bob", AccountNumber: "555", RoutingNumber: "071000013"},
			},
			wantCode: iso20022.ReasonAmountExceeded,
		},
		{
			name: "Exceeds $10M Network Cap",
			req: iso20022.Pain001Request{
				MsgID: "M-CAP", EndToEndID: "E-CAP", UETR: uuid.NewString(), Amount: 10000001, Currency: "USD",
				Debtor:   iso20022.Party{Name: "Global Treasury Corp", AccountNumber: "ACC-CORP1", RoutingNumber: "021000021"},
				Creditor: iso20022.Party{Name: "Bob", AccountNumber: "555", RoutingNumber: "071000013"},
			},
			wantCode: iso20022.ReasonAmountExceeded,
		},
		{
			name: "Insufficient Funds",
			req: iso20022.Pain001Request{
				MsgID: "M-AM04", EndToEndID: "E-AM04", UETR: uuid.NewString(), Amount: 500, Currency: "USD",
				Debtor:   iso20022.Party{Name: "Low User", AccountNumber: "ACC-LOW", RoutingNumber: "021000021"},
				Creditor: iso20022.Party{Name: "Bob", AccountNumber: "555", RoutingNumber: "071000013"},
			},
			wantCode: iso20022.ReasonInsufficientFunds,
		},
		{
			name: "Closed Account",
			req: iso20022.Pain001Request{
				MsgID: "M-AC04", EndToEndID: "E-AC04", UETR: uuid.NewString(), Amount: 100, Currency: "USD",
				Debtor:   iso20022.Party{Name: "Closed User", AccountNumber: "ACC-CLOSED", RoutingNumber: "021000021"},
				Creditor: iso20022.Party{Name: "Bob", AccountNumber: "555", RoutingNumber: "071000013"},
			},
			wantCode: iso20022.ReasonClosedAccount,
		},
		{
			name: "Non-Participating RTN",
			req: iso20022.Pain001Request{
				MsgID: "M-AGNT", EndToEndID: "E-AGNT", UETR: uuid.NewString(), Amount: 100, Currency: "USD",
				Debtor:   iso20022.Party{Name: "Alice", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
				Creditor: iso20022.Party{Name: "Legacy Bank", AccountNumber: "555", RoutingNumber: "999999999"},
			},
			wantCode: iso20022.ReasonIncorrectAgent,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, data := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/payments", tc.req, nil)
			if resp.StatusCode != http.StatusUnprocessableEntity {
				t.Fatalf("expected 422, got %d: %s", resp.StatusCode, data)
			}
			var p iso20022.CanonicalPayment
			_ = json.Unmarshal(data, &p)
			if p.ReasonCode != tc.wantCode {
				t.Fatalf("expected reason code %s, got %s (%s)", tc.wantCode, p.ReasonCode, p.ReasonDetail)
			}
		})
	}
}

// US-005, US-006, US-007, US-008, US-009, US-011, US-012: Inbound XML pacs.008 receive, credit, dup replay, closed/OFAC rejects.
func TestSIT_InboundPacs008XMLAndExceptions(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	uetr := uuid.NewString()
	xmlPayload, err := iso20022.MarshalPacs008XML(iso20022.CanonicalPayment{
		UETR: uetr, MsgID: "MSG-IN-XML-1", InstrID: "INSTR-IN-1", EndToEndID: "E2E-IN-1",
		Rail: iso20022.RailFedNow, Amount: 750.00, Currency: "USD",
		Debtor:         iso20022.Party{Name: "External Sender", AccountNumber: "EXT-1", RoutingNumber: "071000013"},
		Creditor:       iso20022.Party{Name: "Bob Smith", AccountNumber: "ACC-1002", RoutingNumber: "021000021"},
		RemittanceInfo: "Payroll deposit",
	})
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodPost, env.channelSrv.URL+"/api/v1/inbound/pacs008", strings.NewReader(xmlPayload))
	req.Header.Set("Content-Type", "application/xml")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	var p002 iso20022.Pacs002Response
	_ = json.Unmarshal(body, &p002)
	if p002.TxStatus != iso20022.TxStatusACSC {
		t.Fatalf("expected ACSC, got %s (%s)", p002.TxStatus, p002.AdditionalInfo)
	}

	acct, _ := env.store.GetAccount(context.Background(), "ACC-1002")
	if acct.AvailableBalance != 5750.00 {
		t.Fatalf("expected immediate credit 5750.00, got %.2f", acct.AvailableBalance)
	}

	// Duplicate inbound replay must NOT double-credit!
	req2, _ := http.NewRequest(http.MethodPost, env.channelSrv.URL+"/api/v1/inbound/pacs008", strings.NewReader(xmlPayload))
	req2.Header.Set("Content-Type", "application/xml")
	resp2, _ := http.DefaultClient.Do(req2)
	resp2.Body.Close()
	acct2, _ := env.store.GetAccount(context.Background(), "ACC-1002")
	if acct2.AvailableBalance != 5750.00 {
		t.Fatalf("double-credit occurred on duplicate inbound pacs.008: %.2f", acct2.AvailableBalance)
	}

	// Inbound to CLOSED account -> RJCT AC04
	_, dClosed := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/inbound/pacs008", iso20022.CanonicalPayment{
		UETR: uuid.NewString(), MsgID: "M-IN-CL", InstrID: "I1", EndToEndID: "E-IN-CL",
		Rail: iso20022.RailRTP, Amount: 100, Currency: "USD",
		Debtor:   iso20022.Party{Name: "Sender", AccountNumber: "EXT", RoutingNumber: "121000358"},
		Creditor: iso20022.Party{Name: "Closed", AccountNumber: "ACC-CLOSED", RoutingNumber: "021000021"},
	}, nil)
	var rClosed iso20022.Pacs002Response
	_ = json.Unmarshal(dClosed, &rClosed)
	if rClosed.TxStatus != iso20022.TxStatusRJCT || rClosed.ReasonCode != iso20022.ReasonClosedAccount {
		t.Fatalf("expected RJCT AC04, got %+v", rClosed)
	}

	// Inbound to POST_NO_CREDITS account -> RJCT AC06
	_, dNC := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/inbound/pacs008", iso20022.CanonicalPayment{
		UETR: uuid.NewString(), MsgID: "M-IN-NC", InstrID: "I2", EndToEndID: "E-IN-NC",
		Rail: iso20022.RailFedNow, Amount: 100, Currency: "USD",
		Debtor:   iso20022.Party{Name: "Sender", AccountNumber: "EXT", RoutingNumber: "071000013"},
		Creditor: iso20022.Party{Name: "NoCredit", AccountNumber: "ACC-NOCREDIT", RoutingNumber: "021000021"},
	}, nil)
	var rNC iso20022.Pacs002Response
	_ = json.Unmarshal(dNC, &rNC)
	if rNC.TxStatus != iso20022.TxStatusRJCT || rNC.ReasonCode != iso20022.ReasonBlockedAccount {
		t.Fatalf("expected RJCT AC06, got %+v", rNC)
	}
}

// US-017, US-018, US-019: RfP lifecycle (pain.013 -> pain.014 accept/reject/partial -> camt.055 cancel -> linked pacs.008).
func TestSIT_RfPLifecycle(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	// Create RfP allowing partial payment
	resp, data := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/rfp", iso20022.Pain013RfP{
		MsgID: "RFP-M1", InstrID: "RFP-I1", Rail: iso20022.RailFedNow,
		Amount: 400.00, AllowPartial: true, Currency: "USD",
		Creditor:       iso20022.Party{Name: "Acme Supply LLC", AccountNumber: "ACC-SMB1", RoutingNumber: "071000013"},
		Debtor:         iso20022.Party{Name: "Alice Johnson", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
		RemittanceInfo: "INV-9001",
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", resp.StatusCode, data)
	}
	var rfp iso20022.Pain013RfP
	_ = json.Unmarshal(data, &rfp)

	// Respond with partial payment (pain.014 PART -> triggers linked pacs.008 for $250)
	resp2, data2 := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/rfp/"+rfp.RfPID+"/respond", iso20022.Pain014Response{
		MsgID: "P14-1", RfPID: rfp.RfPID, Status: "PART", PaidAmount: 250.00,
	}, nil)
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on RfP partial pay, got %d: %s", resp2.StatusCode, data2)
	}
	var out map[string]any
	_ = json.Unmarshal(data2, &out)
	rfpOut := out["rfp"].(map[string]any)
	if rfpOut["status"] != "PARTIAL" || rfpOut["linked_uetr"] == "" {
		t.Fatalf("unexpected RfP response: %s", data2)
	}

	// Create second RfP and cancel via camt.055
	_, d2 := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/rfp", iso20022.Pain013RfP{
		MsgID: "RFP-M2", Rail: iso20022.RailRTP, Amount: 100, Currency: "USD",
		Creditor: iso20022.Party{Name: "Biller", AccountNumber: "ACC-SMB1", RoutingNumber: "121000358"},
		Debtor:   iso20022.Party{Name: "Alice", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
	}, nil)
	var rfp2 iso20022.Pain013RfP
	_ = json.Unmarshal(d2, &rfp2)
	rCancel, _ := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/rfp/"+rfp2.RfPID+"/cancel", nil, nil)
	if rCancel.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on camt.055 cancel")
	}
}

// US-020, US-021, US-022, US-023, US-024, US-025: Returns (pacs.004), Recalls (camt.056/029), RFI (camt.026/028).
func TestSIT_ReturnsRecallsAndRFI(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	// Seed an inbound settled payment so we can return it
	origUETR := uuid.NewString()
	_, _ = doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/inbound/pacs008", iso20022.CanonicalPayment{
		UETR: origUETR, MsgID: "M-RET-SRC", InstrID: "I-RET", EndToEndID: "E-RET",
		Rail: iso20022.RailFedNow, Amount: 300, Currency: "USD",
		Debtor:   iso20022.Party{Name: "External", AccountNumber: "EXT-1", RoutingNumber: "071000013"},
		Creditor: iso20022.Party{Name: "Bob Smith", AccountNumber: "ACC-1002", RoutingNumber: "021000021"},
	}, nil)

	// Outbound return (pacs.004)
	rRet, dRet := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/returns", iso20022.Pacs004Return{
		OriginalUETR: origUETR, ReturnAmount: 300, ReasonCode: iso20022.ReasonCustomerRequested,
	}, nil)
	if rRet.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on pacs.004 return, got %d: %s", rRet.StatusCode, dRet)
	}

	// Recall (camt.056 -> camt.029 resolve)
	rRec, dRec := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/recalls", iso20022.Camt056Recall{
		OriginalUETR: origUETR, Rail: iso20022.RailFedNow, ReasonCode: iso20022.ReasonDuplicatePayment,
	}, nil)
	if rRec.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 on recall, got %d", rRec.StatusCode)
	}
	var rc store.InvestigationCase
	_ = json.Unmarshal(dRec, &rc)
	rRes, _ := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/recalls/"+rc.CaseID+"/resolve", iso20022.Camt029Resolution{Accepted: true, Notes: "customer consented"}, nil)
	if rRes.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on camt.029 resolve")
	}

	// RFI (camt.026 -> camt.028)
	_, dRFI := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/rfi", iso20022.Camt026RFI{
		OriginalUETR: origUETR, Rail: iso20022.RailRTP, Question: "Confirm beneficiary middle name",
	}, nil)
	var rfi store.InvestigationCase
	_ = json.Unmarshal(dRFI, &rfi)
	rAns, _ := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/rfi/"+rfi.CaseID+"/respond", iso20022.Camt028AdditionalInfo{AdditionalInfo: "Middle name: Robert"}, nil)
	if rAns.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on camt.028 respond")
	}
}

// US-027, US-028, US-029, US-030, US-031, US-033: Liquidity, 3-way Recon, Pre-Validation, Alias Lookup, Reg E/UCC 4A Disputes.
func TestSIT_LiquidityReconDirectoryAliasAndDisputes(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	// camt.052 RED threshold alert
	_, d52 := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/liquidity/camt052", iso20022.Camt052Report{
		MsgID: "C52-1", Rail: iso20022.RailRTP, Balance: 8_000_000,
	}, nil)
	var r52 iso20022.Camt052Report
	_ = json.Unmarshal(d52, &r52)
	if r52.AlertLevel != "RED" {
		t.Fatalf("expected RED liquidity alert, got %s", r52.AlertLevel)
	}

	// pacs.009 top-up
	_, _ = doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/liquidity/pacs009", iso20022.Pacs009LiquidityTransfer{
		Rail: iso20022.RailRTP, Amount: 10_000_000, Currency: "USD",
	}, nil)

	// camt.053 3-way GL recon (balanced with 0 activity on RTP)
	_, d53 := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/reconciliation/camt053", iso20022.Camt053Statement{
		Rail: iso20022.RailRTP, AccountingDate: "2026-12-25", NetMovement: 0,
	}, nil)
	var r53 map[string]any
	_ = json.Unmarshal(d53, &r53)
	if r53["balanced"] != true {
		t.Fatalf("expected balanced 3-way recon, got %s", d53)
	}

	// Pre-validation & Alias lookup
	rPV, _ := doJSON(t, http.MethodGet, env.channelSrv.URL+"/api/v1/prevalidate?rtn=026009593&account=123", nil, nil)
	if rPV.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on prevalidate")
	}
	rAlias, _ := doJSON(t, http.MethodGet, env.channelSrv.URL+"/api/v1/alias?alias=alice@example.com", nil, nil)
	if rAlias.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on alias lookup")
	}

	// Reg E dispute
	rDisp, dDisp := doJSON(t, http.MethodPost, env.channelSrv.URL+"/api/v1/disputes", store.DisputeCase{UETR: uuid.NewString(), Regime: "REG_E", Notes: "unauthorized transfer"}, nil)
	if rDisp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 on dispute, got %d: %s", rDisp.StatusCode, dDisp)
	}
}

// RabbitMQ/MemoryBroker consumer deduplication, retry backoff, and DLQ routing for poison messages.
func TestSIT_BrokerDedupRetryAndDLQ(t *testing.T) {
	br := broker.NewMemoryBroker()
	var count int32
	_ = br.Subscribe(context.Background(), broker.QueueNotifications, func(_ context.Context, msg broker.Message) error {
		atomic.AddInt32(&count, 1)
		if string(msg.Payload) == "POISON" {
			return errors.New("unparseable message")
		}
		return nil
	})
	// Dedup test: same ID published twice executes handler once
	_ = br.Publish(context.Background(), broker.ExchangePayments, broker.QueueNotifications, broker.Message{ID: "DUP-1", Payload: []byte("OK")})
	_ = br.Publish(context.Background(), broker.ExchangePayments, broker.QueueNotifications, broker.Message{ID: "DUP-1", Payload: []byte("OK")})
	if atomic.LoadInt32(&count) != 1 {
		t.Fatalf("expected dedup to process once, got %d", count)
	}
	// Poison message routed to DLQ after 3 attempts
	_ = br.Publish(context.Background(), broker.ExchangePayments, broker.QueueNotifications, broker.Message{ID: "POISON-1", Payload: []byte("POISON"), MaxRetries: 3})
	if len(br.DLQMessages()) != 1 {
		t.Fatalf("expected 1 poison message in DLQ, got %d", len(br.DLQMessages()))
	}
}

// Temporal SDK deterministic workflow suite (Outbound Saga, Inbound Receive, Recon, HealthCheck).
func TestSIT_TemporalWorkflows(t *testing.T) {
	env := setupEnv(t)
	defer env.close()

	acts := &ptemporal.Activities{Clients: env.clients, Store: env.store, Broker: env.broker}

	// 1. OutboundPaymentWorkflow Happy Path
	var ts testsuite.WorkflowTestSuite
	wEnv := ts.NewTestWorkflowEnvironment()
	wEnv.RegisterActivity(acts)
	wEnv.ExecuteWorkflow(ptemporal.OutboundPaymentWorkflow, iso20022.CanonicalPayment{
		UETR: uuid.NewString(), MsgID: "WF-OUT-1", InstrID: "WF-I1", EndToEndID: "WF-E1",
		Amount: 250.00, Currency: "USD",
		Debtor:   iso20022.Party{Name: "Alice Johnson", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
		Creditor: iso20022.Party{Name: "Bob", AccountNumber: "999", RoutingNumber: "026009593"},
	})
	if !wEnv.IsWorkflowCompleted() || wEnv.GetWorkflowError() != nil {
		t.Fatalf("OutboundPaymentWorkflow failed: %v", wEnv.GetWorkflowError())
	}
	var outRes ptemporal.OutboundResult
	_ = wEnv.GetWorkflowResult(&outRes)
	if outRes.Status != iso20022.StatusSettled {
		t.Fatalf("expected SETTLED from Temporal workflow, got %+v", outRes)
	}

	// 2. OutboundPaymentWorkflow Timeout -> pacs.028 recovery
	wEnv2 := ts.NewTestWorkflowEnvironment()
	wEnv2.RegisterActivity(acts)
	wEnv2.ExecuteWorkflow(ptemporal.OutboundPaymentWorkflow, iso20022.CanonicalPayment{
		UETR: uuid.NewString(), MsgID: "WF-TO-1", InstrID: "WF-I2", EndToEndID: "WF-E2",
		Amount: 100.00, Currency: "USD",
		Debtor:         iso20022.Party{Name: "Alice Johnson", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
		Creditor:       iso20022.Party{Name: "Bob", AccountNumber: "999", RoutingNumber: "071000013"},
		RemittanceInfo: "SIM_TIMEOUT",
	})
	var outRes2 ptemporal.OutboundResult
	_ = wEnv2.GetWorkflowResult(&outRes2)
	if !outRes2.UsedPacs028 || outRes2.Status != iso20022.StatusSettled {
		t.Fatalf("expected pacs.028 recovery to SETTLED, got %+v", outRes2)
	}

	// 3. HealthCheckWorkflow (admi.004 echo + cert expiry)
	wEnv3 := ts.NewTestWorkflowEnvironment()
	wEnv3.RegisterActivity(acts)
	wEnv3.ExecuteWorkflow(ptemporal.HealthCheckWorkflow)
	var hRes ptemporal.HealthCheckResult
	_ = wEnv3.GetWorkflowResult(&hRes)
	if !hRes.FedNowHealthy || !hRes.RTPHealthy || !hRes.AlertTriggered {
		t.Fatalf("expected healthy rails + expiring cert alert, got %+v", hRes)
	}

	// 4. LiquidityReconWorkflow (camt.053 3-way match)
	wEnv4 := ts.NewTestWorkflowEnvironment()
	wEnv4.ExecuteWorkflow(ptemporal.LiquidityReconWorkflow, iso20022.Camt053Statement{Rail: iso20022.RailFedNow, AccountingDate: "2026-12-25", NetMovement: 500.0}, 500.0, 500.0)
	var rRes ptemporal.ReconResult
	_ = wEnv4.GetWorkflowResult(&rRes)
	if !rRes.Balanced || rRes.BreakAmount != 0 {
		t.Fatalf("expected balanced recon, got %+v", rRes)
	}
	_ = time.Second
}
