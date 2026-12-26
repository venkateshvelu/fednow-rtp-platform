package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/middleware"
	"github.com/bank/fednow-rtp-platform/internal/services/enrichment"
	"github.com/bank/fednow-rtp-platform/internal/services/ledger"
	"github.com/bank/fednow-rtp-platform/internal/services/screening"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
)

// ErrGatewayTimeout indicates HTTP 504 from network gateway (must trigger pacs.028, NEVER blind-retry pacs.008).
var ErrGatewayTimeout = errors.New("network gateway timeout (504)")

// PlatformClients bundles typed REST clients for downstream services with retry/backoff on 5xx/429.
type PlatformClients struct {
	HTTP          *http.Client
	EnrichmentURL string
	ScreeningURL  string
	LedgerURL     string
	GatewayURL    string
	MaxRetries    int
	RetryBackoff  time.Duration
}

// NewPlatformClients creates clients with sensible defaults.
func NewPlatformClients(enrichURL, screenURL, ledgerURL, gwURL string) *PlatformClients {
	return &PlatformClients{
		HTTP:          &http.Client{Timeout: 5 * time.Second},
		EnrichmentURL: enrichURL,
		ScreeningURL:  screenURL,
		LedgerURL:     ledgerURL,
		GatewayURL:    gwURL,
		MaxRetries:    3,
		RetryBackoff:  15 * time.Millisecond,
	}
}

func injectCorrelationHeaders(ctx context.Context, req *http.Request) {
	if v := middleware.TraceIDFromContext(ctx); v != "" && req.Header.Get("X-Trace-ID") == "" {
		req.Header.Set("X-Trace-ID", v)
	}
	if v := middleware.UETRFromContext(ctx); v != "" && req.Header.Get("X-UETR") == "" {
		req.Header.Set("X-UETR", v)
	}
	if v := middleware.MsgIDFromContext(ctx); v != "" && req.Header.Get("X-Msg-Id") == "" {
		req.Header.Set("X-Msg-Id", v)
	}
	if v := middleware.InstrIDFromContext(ctx); v != "" && req.Header.Get("X-Instr-Id") == "" {
		req.Header.Set("X-Instr-Id", v)
	}
	if v := middleware.EndToEndIDFromContext(ctx); v != "" && req.Header.Get("X-End-To-End-Id") == "" {
		req.Header.Set("X-End-To-End-Id", v)
	}
	if v := middleware.IdempotencyKeyFromContext(ctx); v != "" && req.Header.Get("Idempotency-Key") == "" {
		req.Header.Set("Idempotency-Key", v)
	}
}

func (c *PlatformClients) postJSON(ctx context.Context, url string, reqBody any, respBody any, headers map[string]string, retry5xx bool) (int, error) {
	b, err := json.Marshal(reqBody)
	if err != nil {
		return 0, err
	}
	attempts := 1
	if retry5xx {
		attempts = c.MaxRetries
	}
	var lastErr error
	var lastStatus int
	for i := 0; i < attempts; i++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
		if err != nil {
			return 0, err
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range headers {
			if v != "" {
				req.Header.Set(k, v)
			}
		}
		injectCorrelationHeaders(ctx, req)
		resp, err := c.HTTP.Do(req)
		if err != nil {
			lastErr = err
			if i+1 < attempts {
				time.Sleep(c.RetryBackoff * time.Duration(1<<i))
				continue
			}
			return 0, lastErr
		}
		data, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		lastStatus = resp.StatusCode

		if retry5xx && (resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode >= 500 && resp.StatusCode != http.StatusGatewayTimeout)) {
			lastErr = fmt.Errorf("downstream HTTP %d: %s", resp.StatusCode, string(data))
			if i+1 < attempts {
				time.Sleep(c.RetryBackoff * time.Duration(1<<i))
				continue
			}
			return resp.StatusCode, lastErr
		}
		if resp.StatusCode == http.StatusGatewayTimeout {
			return resp.StatusCode, ErrGatewayTimeout
		}
		if resp.StatusCode >= 400 {
			return resp.StatusCode, fmt.Errorf("downstream HTTP %d: %s", resp.StatusCode, string(data))
		}
		if respBody != nil && len(data) > 0 {
			if err := json.Unmarshal(data, respBody); err != nil {
				return resp.StatusCode, err
			}
		}
		return resp.StatusCode, nil
	}
	return lastStatus, lastErr
}

func (c *PlatformClients) Enrich(ctx context.Context, req enrichment.EnrichRequest, headers map[string]string) (enrichment.EnrichResponse, error) {
	var res enrichment.EnrichResponse
	_, err := c.postJSON(ctx, c.EnrichmentURL+"/api/v1/enrich", req, &res, headers, true)
	return res, err
}

func (c *PlatformClients) Screen(ctx context.Context, req screening.ScreenRequest, headers map[string]string) (screening.ScreenResponse, error) {
	var res screening.ScreenResponse
	_, err := c.postJSON(ctx, c.ScreeningURL+"/api/v1/screen", req, &res, headers, true)
	return res, err
}

func (c *PlatformClients) MemoHold(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	var res ledger.PostingResponse
	_, err := c.postJSON(ctx, c.LedgerURL+"/api/v1/ledger/memo-hold", req, &res, map[string]string{"Idempotency-Key": req.IdempotencyKey}, true)
	return res, err
}

func (c *PlatformClients) HardPost(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	var res ledger.PostingResponse
	_, err := c.postJSON(ctx, c.LedgerURL+"/api/v1/ledger/hard-post", req, &res, map[string]string{"Idempotency-Key": req.IdempotencyKey}, true)
	return res, err
}

func (c *PlatformClients) ReleaseHold(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	var res ledger.PostingResponse
	_, err := c.postJSON(ctx, c.LedgerURL+"/api/v1/ledger/release-hold", req, &res, map[string]string{"Idempotency-Key": req.IdempotencyKey}, true)
	return res, err
}

func (c *PlatformClients) Credit(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	var res ledger.PostingResponse
	_, err := c.postJSON(ctx, c.LedgerURL+"/api/v1/ledger/credit", req, &res, map[string]string{"Idempotency-Key": req.IdempotencyKey}, true)
	return res, err
}

func (c *PlatformClients) ReturnDebit(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	var res ledger.PostingResponse
	_, err := c.postJSON(ctx, c.LedgerURL+"/api/v1/ledger/return-debit", req, &res, map[string]string{"Idempotency-Key": req.IdempotencyKey}, true)
	return res, err
}

// SendPacs008 intentionally sets retry5xx=false! BR-010 forbids blind-retrying pacs.008 on timeout.
func (c *PlatformClients) SendPacs008(ctx context.Context, p iso20022.CanonicalPayment, headers map[string]string) (iso20022.Pacs002Response, error) {
	var res iso20022.Pacs002Response
	_, err := c.postJSON(ctx, c.GatewayURL+"/api/v1/gateway/pacs008", p, &res, headers, false)
	return res, err
}

func (c *PlatformClients) SendPacs028(ctx context.Context, req iso20022.Pacs028Request) (iso20022.Pacs002Response, error) {
	var res iso20022.Pacs002Response
	_, err := c.postJSON(ctx, c.GatewayURL+"/api/v1/gateway/pacs028", req, &res, nil, false)
	return res, err
}

func (c *PlatformClients) SendPacs004(ctx context.Context, ret iso20022.Pacs004Return) (iso20022.Pacs002Response, error) {
	var res iso20022.Pacs002Response
	_, err := c.postJSON(ctx, c.GatewayURL+"/api/v1/gateway/pacs004", ret, &res, nil, true)
	return res, err
}

func (c *PlatformClients) SendPain013(ctx context.Context, rfp iso20022.Pain013RfP) error {
	_, err := c.postJSON(ctx, c.GatewayURL+"/api/v1/gateway/pain013", rfp, nil, nil, true)
	return err
}

func (c *PlatformClients) SendCamt056(ctx context.Context, rec iso20022.Camt056Recall) error {
	_, err := c.postJSON(ctx, c.GatewayURL+"/api/v1/gateway/camt056", rec, nil, nil, true)
	return err
}

func (c *PlatformClients) SendCamt026(ctx context.Context, rfi iso20022.Camt026RFI) error {
	_, err := c.postJSON(ctx, c.GatewayURL+"/api/v1/gateway/camt026", rfi, nil, nil, true)
	return err
}

func (c *PlatformClients) Echo(ctx context.Context, rail iso20022.Rail) (iso20022.Admi004Event, error) {
	var evt iso20022.Admi004Event
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.GatewayURL+"/api/v1/gateway/echo?rail="+string(rail), nil)
	if err != nil {
		return evt, err
	}
	injectCorrelationHeaders(ctx, req)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return evt, err
	}
	defer resp.Body.Close()
	_ = json.NewDecoder(resp.Body).Decode(&evt)
	if resp.StatusCode >= 400 {
		return evt, fmt.Errorf("echo failed for %s: HTTP %d", rail, resp.StatusCode)
	}
	return evt, nil
}
