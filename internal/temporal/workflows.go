package temporal

import (
	"errors"
	"math"
	"time"

	"github.com/bank/fednow-rtp-platform/internal/services/enrichment"
	"github.com/bank/fednow-rtp-platform/internal/services/ledger"
	"github.com/bank/fednow-rtp-platform/internal/services/screening"
	"github.com/bank/fednow-rtp-platform/pkg/clients"
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// OutboundPaymentWorkflow implements the durable Outbound Send Saga (US-013, US-014, US-015, US-016).
// - Enriches & routes (FedNow vs RTP)
// - Screens OFAC/AML/Fraud
// - Atomically memo-holds funds
// - Dispatches pacs.008 (NO blind retry on timeout!)
// - On RJCT: Saga compensation releases memo-hold
// - On timeout: polls pacs.028 up to 3 times; escalates to ESCALATED_MANUAL_OPS if exhausted
// - On ACSC/ACCP/ACWP: hard-posts debit + publishes notification
func OutboundPaymentWorkflow(ctx workflow.Context, p iso20022.CanonicalPayment) (OutboundResult, error) {
	actOpts := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    50 * time.Millisecond,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, actOpts)
	var a *Activities

	// 1. Enrichment & Smart Rail Routing
	var enrichRes enrichment.EnrichResponse
	if err := workflow.ExecuteActivity(ctx, a.EnrichActivity, enrichment.EnrichRequest{
		UETR:          p.UETR,
		Amount:        p.Amount,
		Currency:      p.Currency,
		DebtorAccount: p.Debtor.AccountNumber,
		CreditorRTN:   p.Creditor.RoutingNumber,
		PreferredRail: p.PreferredRail,
		IsRfP:         p.RelatedRfPID != "",
		FedNowHealthy: true,
		RTPHealthy:    true,
	}).Get(ctx, &enrichRes); err != nil {
		return OutboundResult{UETR: p.UETR, Status: iso20022.StatusFailed, ReasonDetail: err.Error()}, err
	}
	if !enrichRes.Approved {
		p.Status = iso20022.StatusRejected
		p.ReasonCode = enrichRes.ReasonCode
		p.ReasonDetail = enrichRes.ReasonDetail
		_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
		return OutboundResult{UETR: p.UETR, Status: p.Status, ReasonCode: p.ReasonCode, ReasonDetail: p.ReasonDetail}, nil
	}
	p.Rail = enrichRes.SelectedRail

	// 2. Real-time OFAC/AML/Fraud Screening
	var screenRes screening.ScreenResponse
	if err := workflow.ExecuteActivity(ctx, a.ScreenActivity, screening.ScreenRequest{
		UETR: p.UETR, Direction: string(iso20022.DirectionOutbound), Rail: string(p.Rail),
		Amount: p.Amount, DebtorName: p.Debtor.Name, CreditorName: p.Creditor.Name, Remittance: p.RemittanceInfo,
	}).Get(ctx, &screenRes); err != nil {
		return OutboundResult{UETR: p.UETR, Rail: p.Rail, Status: iso20022.StatusFailed, ReasonDetail: err.Error()}, err
	}
	if screenRes.Decision == "BLOCK_HIT" || screenRes.Decision == "REVIEW_HOLD" {
		if screenRes.Decision == "REVIEW_HOLD" {
			p.Status = iso20022.StatusScreeningHold
		} else {
			p.Status = iso20022.StatusRejected
		}
		p.ReasonCode = screenRes.ReasonCode
		p.ReasonDetail = screenRes.Detail
		_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
		return OutboundResult{UETR: p.UETR, Rail: p.Rail, Status: p.Status, ReasonCode: p.ReasonCode, ReasonDetail: p.ReasonDetail}, nil
	}

	// 3. Atomic Memo-Hold (Saga Step)
	var holdRes ledger.PostingResponse
	if err := workflow.ExecuteActivity(ctx, a.MemoHoldActivity, ledger.PostingRequest{
		IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
		AccountID: p.Debtor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
	}).Get(ctx, &holdRes); err != nil {
		return OutboundResult{UETR: p.UETR, Rail: p.Rail, Status: iso20022.StatusFailed, ReasonDetail: err.Error()}, err
	}
	if !holdRes.Success {
		p.Status = iso20022.StatusRejected
		p.ReasonCode = holdRes.ReasonCode
		p.ReasonDetail = holdRes.ReasonDetail
		_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
		return OutboundResult{UETR: p.UETR, Rail: p.Rail, Status: p.Status, ReasonCode: p.ReasonCode, ReasonDetail: p.ReasonDetail}, nil
	}
	p.Status = iso20022.StatusMemoHeld
	_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)

	// Helper closure for Saga Compensation (Release Memo-Hold)
	compensate := func() {
		_ = workflow.ExecuteActivity(ctx, a.ReleaseHoldActivity, ledger.PostingRequest{
			IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
			AccountID: p.Debtor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
		}).Get(ctx, nil)
	}

	// 4. Send pacs.008 (NO automatic retry — MaximumAttempts: 1 to forbid blind resend!)
	noRetryCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 15 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	var pacs002 iso20022.Pacs002Response
	sendErr := workflow.ExecuteActivity(noRetryCtx, a.SendPacs008Activity, p).Get(ctx, &pacs002)
	usedPacs028 := false

	// 5. On timeout/unknown status -> trigger pacs.028 polling instead of re-sending pacs.008 (BR-010)
	if sendErr != nil {
		if errors.Is(sendErr, clients.ErrGatewayTimeout) || true {
			p.Status = iso20022.StatusPendingInvestigation
			_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
			usedPacs028 = true

			resolved := false
			for attempt := 1; attempt <= 3; attempt++ {
				_ = workflow.Sleep(ctx, 10*time.Millisecond*time.Duration(attempt))
				var inquiryRes iso20022.Pacs002Response
				err := workflow.ExecuteActivity(noRetryCtx, a.SendPacs028Activity, iso20022.Pacs028Request{
					MsgID: "INQ-" + p.UETR[:8], OriginalMsgID: p.MsgID, OriginalUETR: p.UETR,
					OriginalType: "pacs.008", Rail: p.Rail,
				}).Get(ctx, &inquiryRes)
				if err == nil {
					pacs002 = inquiryRes
					resolved = true
					break
				}
			}
			if !resolved {
				p.Status = iso20022.StatusEscalatedOps
				_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
				return OutboundResult{UETR: p.UETR, Rail: p.Rail, Status: p.Status, UsedPacs028: true, ReasonDetail: "pacs.028 exhausted; escalated to ops"}, nil
			}
		}
	}

	// 6. Finalize based on pacs.002 status
	if pacs002.TxStatus == iso20022.TxStatusRJCT {
		compensate()
		p.Status = iso20022.StatusRejected
		p.ReasonCode = pacs002.ReasonCode
		p.ReasonDetail = pacs002.AdditionalInfo
		_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
		_ = workflow.ExecuteActivity(ctx, a.SaveAuditAndPublishActivity, p.UETR, string(p.Rail), "pacs.002", "INBOUND", pacs002).Get(ctx, nil)
		return OutboundResult{UETR: p.UETR, Rail: p.Rail, Status: p.Status, ReasonCode: p.ReasonCode, ReasonDetail: p.ReasonDetail, HeldReversed: true, UsedPacs028: usedPacs028}, nil
	}

	// ACSC / ACCP / ACWP -> hard-post debit
	_ = workflow.ExecuteActivity(ctx, a.HardPostActivity, ledger.PostingRequest{
		IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
		AccountID: p.Debtor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
	}).Get(ctx, nil)
	p.Status = iso20022.StatusSettled
	if pacs002.TxStatus == iso20022.TxStatusACWP {
		p.Status = iso20022.StatusAcceptedWP
	}
	_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
	_ = workflow.ExecuteActivity(ctx, a.SaveAuditAndPublishActivity, p.UETR, string(p.Rail), "pacs.002", "INBOUND", pacs002).Get(ctx, nil)

	return OutboundResult{UETR: p.UETR, Rail: p.Rail, Status: p.Status, UsedPacs028: usedPacs028}, nil
}

// InboundPaymentWorkflow handles inbound pacs.008 (US-007..US-012).
func InboundPaymentWorkflow(ctx workflow.Context, p iso20022.CanonicalPayment) (InboundResult, error) {
	actOpts := workflow.ActivityOptions{StartToCloseTimeout: 5 * time.Second}
	ctx = workflow.WithActivityOptions(ctx, actOpts)
	var a *Activities

	// 1. Screen OFAC/AML/Fraud before crediting (US-009, US-010)
	var screenRes screening.ScreenResponse
	if err := workflow.ExecuteActivity(ctx, a.ScreenActivity, screening.ScreenRequest{
		UETR: p.UETR, Direction: string(iso20022.DirectionInbound), Rail: string(p.Rail),
		Amount: p.Amount, DebtorName: p.Debtor.Name, CreditorName: p.Creditor.Name, Remittance: p.RemittanceInfo,
	}).Get(ctx, &screenRes); err != nil {
		return InboundResult{UETR: p.UETR, Rail: p.Rail, Status: iso20022.StatusFailed}, err
	}
	if screenRes.Decision != "PASS" {
		rjct := iso20022.Pacs002Response{
			MsgID: "STS-" + p.UETR[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
			OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
			TxStatus: iso20022.TxStatusRJCT, ReasonCode: screenRes.ReasonCode, AdditionalInfo: screenRes.Detail,
		}
		p.Status = iso20022.StatusRejected
		p.ReasonCode = screenRes.ReasonCode
		_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
		_ = workflow.ExecuteActivity(ctx, a.SaveAuditAndPublishActivity, p.UETR, string(p.Rail), "pacs.002", "OUTBOUND", rjct).Get(ctx, nil)
		return InboundResult{UETR: p.UETR, Rail: p.Rail, Status: p.Status, Pacs002: rjct}, nil
	}

	// 2. Credit creditor account (checks existence/status/currency inside Ledger API, US-008 & US-011)
	var credRes ledger.PostingResponse
	if err := workflow.ExecuteActivity(ctx, a.CreditActivity, ledger.PostingRequest{
		IdempotencyKey: p.UETR, UETR: p.UETR, Rail: string(p.Rail),
		AccountID: p.Creditor.AccountNumber, Amount: p.Amount, Currency: p.Currency,
	}).Get(ctx, &credRes); err != nil {
		return InboundResult{UETR: p.UETR, Rail: p.Rail, Status: iso20022.StatusFailed}, err
	}
	if !credRes.Success {
		rjct := iso20022.Pacs002Response{
			MsgID: "STS-" + p.UETR[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
			OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
			TxStatus: iso20022.TxStatusRJCT, ReasonCode: credRes.ReasonCode, AdditionalInfo: credRes.ReasonDetail,
		}
		p.Status = iso20022.StatusRejected
		p.ReasonCode = credRes.ReasonCode
		_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
		return InboundResult{UETR: p.UETR, Rail: p.Rail, Status: p.Status, Pacs002: rjct}, nil
	}

	// 3. Return positive pacs.002 ACSC (US-012)
	acsc := iso20022.Pacs002Response{
		MsgID: "STS-" + p.UETR[:8], OriginalMsgID: p.MsgID, OriginalInstrID: p.InstrID,
		OriginalE2EID: p.EndToEndID, OriginalUETR: p.UETR, Rail: p.Rail,
		TxStatus: iso20022.TxStatusACSC, AdditionalInfo: "funds posted and available immediately",
	}
	p.Status = iso20022.StatusSettled
	_ = workflow.ExecuteActivity(ctx, a.SavePaymentActivity, p).Get(ctx, nil)
	_ = workflow.ExecuteActivity(ctx, a.SaveAuditAndPublishActivity, p.UETR, string(p.Rail), "pacs.002", "OUTBOUND", acsc).Get(ctx, nil)
	return InboundResult{UETR: p.UETR, Rail: p.Rail, Status: p.Status, Pacs002: acsc, Duplicate: credRes.Duplicate}, nil
}

// ReturnPaymentWorkflow orchestrates outbound pacs.004 returns (US-020, US-022, US-023).
func ReturnPaymentWorkflow(ctx workflow.Context, ret iso20022.Pacs004Return) (iso20022.Pacs002Response, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	var a *Activities

	if err := iso20022.ValidateReturnCode(ret.Rail, ret.ReasonCode, ret.ReturnAmount, ret.OriginalAmount); err != nil {
		return iso20022.Pacs002Response{
			OriginalUETR: ret.ReturnUETR, Rail: ret.Rail, TxStatus: iso20022.TxStatusRJCT,
			ReasonCode: iso20022.ReasonInvalidFormat, AdditionalInfo: err.Error(),
		}, nil
	}

	// Debit returning customer balance atomically
	var debRes ledger.PostingResponse
	if err := workflow.ExecuteActivity(ctx, a.ReturnDebitActivity, ledger.PostingRequest{
		IdempotencyKey: ret.ReturnUETR, UETR: ret.ReturnUETR, Rail: string(ret.Rail),
		AccountID: ret.Debtor.AccountNumber, Amount: ret.ReturnAmount, Currency: ret.Currency,
	}).Get(ctx, &debRes); err != nil {
		return iso20022.Pacs002Response{}, err
	}
	if !debRes.Success {
		return iso20022.Pacs002Response{
			OriginalUETR: ret.ReturnUETR, Rail: ret.Rail, TxStatus: iso20022.TxStatusRJCT,
			ReasonCode: debRes.ReasonCode, AdditionalInfo: debRes.ReasonDetail,
		}, nil
	}

	var resp iso20022.Pacs002Response
	err := workflow.ExecuteActivity(ctx, a.SendPacs004Activity, ret).Get(ctx, &resp)
	return resp, err
}

// LiquidityReconWorkflow evaluates 3-way reconciliation (Hub vs camt.053 vs Core GL) (US-029).
func LiquidityReconWorkflow(_ workflow.Context, stmt iso20022.Camt053Statement, hubNet, glNet float64) (ReconResult, error) {
	diff := math.Abs(hubNet-glNet) + math.Abs(glNet-stmt.NetMovement)
	return ReconResult{
		Rail:           stmt.Rail,
		AccountingDate: stmt.AccountingDate,
		HubNet:         hubNet,
		GLNet:          glNet,
		StatementNet:   stmt.NetMovement,
		Balanced:       diff < 0.01,
		BreakAmount:    diff,
	}, nil
}

// HealthCheckWorkflow runs admi.004 echo/ping on both rails and checks cert expiry (US-003, US-004).
func HealthCheckWorkflow(ctx workflow.Context) (HealthCheckResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 5 * time.Second})
	var a *Activities
	var fedEvt, rtpEvt iso20022.Admi004Event
	fedErr := workflow.ExecuteActivity(ctx, a.EchoActivity, iso20022.RailFedNow).Get(ctx, &fedEvt)
	rtpErr := workflow.ExecuteActivity(ctx, a.EchoActivity, iso20022.RailRTP).Get(ctx, &rtpEvt)
	var expiring []string
	_ = workflow.ExecuteActivity(ctx, a.CheckCertExpiryActivity).Get(ctx, &expiring)
	fedOK := fedErr == nil && fedEvt.Healthy
	rtpOK := rtpErr == nil && rtpEvt.Healthy
	return HealthCheckResult{
		FedNowHealthy:  fedOK,
		RTPHealthy:     rtpOK,
		ExpiringCerts:  expiring,
		AlertTriggered: !fedOK || !rtpOK || len(expiring) > 0,
	}, nil
}
