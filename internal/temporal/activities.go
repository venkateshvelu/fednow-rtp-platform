package temporal

import (
	"context"
	"encoding/json"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/broker"
	"github.com/bank/fednow-rtp-platform/internal/services/enrichment"
	"github.com/bank/fednow-rtp-platform/internal/services/ledger"
	"github.com/bank/fednow-rtp-platform/internal/services/screening"
	"github.com/bank/fednow-rtp-platform/internal/store"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"github.com/google/uuid"
)

// Activities wires Temporal activities to REST clients, Store, and MessageBroker.
type Activities struct {
	Clients *clients.PlatformClients
	Store   store.Store
	Broker  broker.MessageBroker
}

func (a *Activities) EnrichActivity(ctx context.Context, req enrichment.EnrichRequest) (enrichment.EnrichResponse, error) {
	return a.Clients.Enrich(ctx, req, nil)
}

func (a *Activities) ScreenActivity(ctx context.Context, req screening.ScreenRequest) (screening.ScreenResponse, error) {
	return a.Clients.Screen(ctx, req, nil)
}

func (a *Activities) MemoHoldActivity(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	return a.Clients.MemoHold(ctx, req)
}

func (a *Activities) HardPostActivity(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	return a.Clients.HardPost(ctx, req)
}

func (a *Activities) ReleaseHoldActivity(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	return a.Clients.ReleaseHold(ctx, req)
}

func (a *Activities) CreditActivity(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	return a.Clients.Credit(ctx, req)
}

func (a *Activities) ReturnDebitActivity(ctx context.Context, req ledger.PostingRequest) (ledger.PostingResponse, error) {
	return a.Clients.ReturnDebit(ctx, req)
}

func (a *Activities) SendPacs008Activity(ctx context.Context, p iso20022.CanonicalPayment) (iso20022.Pacs002Response, error) {
	return a.Clients.SendPacs008(ctx, p, nil)
}

func (a *Activities) SendPacs028Activity(ctx context.Context, req iso20022.Pacs028Request) (iso20022.Pacs002Response, error) {
	return a.Clients.SendPacs028(ctx, req)
}

func (a *Activities) SendPacs004Activity(ctx context.Context, ret iso20022.Pacs004Return) (iso20022.Pacs002Response, error) {
	return a.Clients.SendPacs004(ctx, ret)
}

func (a *Activities) SavePaymentActivity(ctx context.Context, p iso20022.CanonicalPayment) error {
	return a.Store.SavePayment(ctx, p)
}

func (a *Activities) SaveAuditAndPublishActivity(ctx context.Context, uetr, rail, msgType, direction string, payload any) error {
	_ = a.Store.AppendAudit(ctx, store.AuditEvent{
		EventID:     uuid.NewString(),
		UETR:        uetr,
		Rail:        rail,
		MessageType: msgType,
		Direction:   direction,
		Actor:       "temporal-worker",
		Payload:     payload,
		CreatedAt:   time.Now().UTC(),
	})
	if a.Broker != nil {
		b, _ := json.Marshal(payload)
		_ = a.Broker.Publish(ctx, broker.ExchangePayments, broker.QueueNotifications, broker.Message{
			ID:         msgType + ":" + uetr,
			RoutingKey: broker.QueueNotifications,
			UETR:       uetr,
			Payload:    b,
			Timestamp:  time.Now().UTC(),
		})
	}
	return nil
}

func (a *Activities) EchoActivity(ctx context.Context, rail iso20022.Rail) (iso20022.Admi004Event, error) {
	return a.Clients.Echo(ctx, rail)
}

func (a *Activities) CheckCertExpiryActivity(ctx context.Context) ([]string, error) {
	var expiring []string
	now := time.Now().UTC()
	for _, c := range a.Store.ListCerts(ctx) {
		days := int(c.ExpiresAt.Sub(now).Hours() / 24)
		if days <= 60 {
			expiring = append(expiring, c.CertID)
		}
	}
	return expiring, nil
}
