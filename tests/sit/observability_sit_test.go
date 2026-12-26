package sit

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bank/fednow-rtp-platform/internal/broker"
	"github.com/bank/fednow-rtp-platform/internal/config"
	"github.com/bank/fednow-rtp-platform/internal/observability"
	"github.com/bank/fednow-rtp-platform/internal/services/channel"
	"github.com/bank/fednow-rtp-platform/internal/services/enrichment"
	"github.com/bank/fednow-rtp-platform/internal/services/gateway"
	"github.com/bank/fednow-rtp-platform/internal/services/ledger"
	"github.com/bank/fednow-rtp-platform/internal/services/screening"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
)

func setupObsEnv(t *testing.T) (*testEnv, *channel.Service) {
	t.Helper()
	cfg := config.Load()
	st := store.NewMemoryStore()
	br := broker.NewMemoryBroker()

	enrichSrv := httptest.NewServer(enrichment.NewService(cfg, st).Handler())
	screenSrv := httptest.NewServer(screening.NewService(st).Handler())
	ledgerSrv := httptest.NewServer(ledger.NewService(st).Handler())
	gwSrv := httptest.NewServer(gateway.NewServiceWithStore(st).Handler())

	cl := clients.NewPlatformClients(enrichSrv.URL, screenSrv.URL, ledgerSrv.URL, gwSrv.URL)
	chSvc := channel.NewService(st, br, cl)
	chSvc.SetRuntimeStatus("IN-MEMORY (TEST)", "TESTSUITE")
	chSrv := httptest.NewServer(chSvc.Handler())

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
	}, chSvc
}

func TestObservabilityDashboardAndEndpoints(t *testing.T) {
	env, _ := setupObsEnv(t)
	defer env.close()

	// 1. Root redirects to /dashboard
	noRedirectClient := &http.Client{
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := noRedirectClient.Get(env.channelSrv.URL + "/")
	if err != nil {
		t.Fatalf("GET / failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/dashboard" {
		t.Fatalf("expected 302 -> /dashboard, got %d -> %s", resp.StatusCode, resp.Header.Get("Location"))
	}

	// 2. /dashboard serves embedded HTML
	resp, err = http.Get(env.channelSrv.URL + "/dashboard")
	if err != nil {
		t.Fatalf("GET /dashboard failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /dashboard, got %d", resp.StatusCode)
	}
	if !strings.Contains(string(body), "Observability Dashboard") {
		t.Fatalf("expected dashboard HTML content")
	}

	// 3. Submit an outbound pain.001 payment
	payReq := iso20022.Pain001Request{
		MsgID:      "MSG-OBS-001",
		EndToEndID: "E2E-OBS-001",
		Amount:     250.00,
		Currency:   "USD",
		Debtor:     iso20022.Party{Name: "Alice Johnson", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
		Creditor:   iso20022.Party{Name: "Bob Supplier", AccountNumber: "999888777", RoutingNumber: "026009593"},
		RemittanceInfo: "Observability test",
	}
	raw, _ := json.Marshal(payReq)
	httpReq, _ := http.NewRequest(http.MethodPost, env.channelSrv.URL+"/api/v1/payments", bytes.NewReader(raw))
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Idempotency-Key", "idem-obs-001")
	payResp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("POST /api/v1/payments failed: %v", err)
	}
	_ = payResp.Body.Close()
	if payResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for settled payment, got %d", payResp.StatusCode)
	}

	// 4. GET /api/v1/observability/health
	resp, err = http.Get(env.channelSrv.URL + "/api/v1/observability/health")
	if err != nil {
		t.Fatalf("GET health failed: %v", err)
	}
	var health map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&health)
	_ = resp.Body.Close()
	if health["storage_mode"] != "IN-MEMORY" {
		t.Fatalf("expected IN-MEMORY storage_mode, got %v", health["storage_mode"])
	}
	if health["rabbitmq_status"] != "IN-MEMORY (TEST)" {
		t.Fatalf("unexpected rabbitmq_status: %v", health["rabbitmq_status"])
	}
	counts, ok := health["table_counts"].(map[string]any)
	if !ok || counts["payments"].(float64) < 1 || counts["payment_touchpoints"].(float64) < 5 {
		t.Fatalf("expected table counts for payments & touchpoints, got %+v", health["table_counts"])
	}

	// 5. GET /api/v1/observability/payments
	resp, err = http.Get(env.channelSrv.URL + "/api/v1/observability/payments")
	if err != nil {
		t.Fatalf("GET payments failed: %v", err)
	}
	var payList struct {
		Count    int                         `json:"count"`
		Payments []iso20022.CanonicalPayment `json:"payments"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&payList)
	_ = resp.Body.Close()
	if payList.Count != 1 || payList.Payments[0].EndToEndID != "E2E-OBS-001" {
		t.Fatalf("unexpected payments list: %+v", payList)
	}

	// 6. GET /api/v1/observability/payments/E2E-OBS-001/flow
	resp, err = http.Get(env.channelSrv.URL + "/api/v1/observability/payments/E2E-OBS-001/flow")
	if err != nil {
		t.Fatalf("GET flow failed: %v", err)
	}
	var flow struct {
		Payment iso20022.CanonicalPayment      `json:"payment"`
		Steps   []observability.TouchpointEvent `json:"steps"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&flow)
	_ = resp.Body.Close()
	if len(flow.Steps) < 6 {
		t.Fatalf("expected >= 6 touchpoint steps in flow, got %d", len(flow.Steps))
	}
	servicesSeen := map[string]bool{}
	for _, step := range flow.Steps {
		servicesSeen[step.Service] = true
	}
	for _, want := range []string{"channel-api", "enrichment-api", "screening-api", "ledger-api", "network-gateway"} {
		if !servicesSeen[want] {
			t.Fatalf("expected touchpoint from service %s, got services: %+v", want, servicesSeen)
		}
	}

	// 7. GET /api/v1/observability/events filtered by service
	resp, err = http.Get(env.channelSrv.URL + "/api/v1/observability/events?end_to_end_id=E2E-OBS-001&service=channel-api")
	if err != nil {
		t.Fatalf("GET filtered events failed: %v", err)
	}
	var evResp struct {
		Count  int                             `json:"count"`
		Events []observability.TouchpointEvent `json:"events"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&evResp)
	_ = resp.Body.Close()
	if evResp.Count == 0 {
		t.Fatalf("expected filtered channel-api events, got 0")
	}
	for _, e := range evResp.Events {
		if e.Service != "channel-api" || e.EndToEndID != "E2E-OBS-001" {
			t.Fatalf("filter leaked wrong event: %+v", e)
		}
	}
}

func TestRequirePostgresFailFastAndRedactDSN(t *testing.T) {
	if got := observability.RedactDSN("postgres://payments:supersecret@localhost:5432/fednow_rtp?sslmode=disable"); got != "localhost:5432/fednow_rtp" {
		t.Fatalf("expected redacted DSN localhost:5432/fednow_rtp, got %s", got)
	}

	cfg := config.Config{
		UseInMemoryStore: false,
		RequirePostgres:  true,
		PostgresDSN:      "postgres://payments:secret@127.0.0.1:59999/fednow_rtp?sslmode=disable",
	}
	_, _, err := store.OpenWithRetry(cfg, "unit-test")
	if err == nil {
		t.Fatalf("expected OpenWithRetry to fail when REQUIRE_POSTGRES=true and DB is unreachable")
	}
	if strings.Contains(err.Error(), "secret") {
		t.Fatalf("error leaked DB password: %v", err)
	}
}

func TestInitLoggerWritesJSONFile(t *testing.T) {
	tmp := t.TempDir()
	logger, path, cleanup := observability.InitLogger("test-svc", "debug", tmp)
	defer cleanup()

	logger.Debug("touchpoint_test", "end_to_end_id", "E2E-LOG-1", "status", "OK")
	_ = cleanup

	expected := filepath.Join(tmp, "test-svc.log")
	if path != expected {
		t.Fatalf("expected log path %s, got %s", expected, path)
	}
	data, err := os.ReadFile(expected)
	if err != nil {
		t.Fatalf("failed reading log file: %v", err)
	}
	if !strings.Contains(string(data), "E2E-LOG-1") {
		t.Fatalf("expected JSON log line containing E2E-LOG-1, got: %s", string(data))
	}
}
