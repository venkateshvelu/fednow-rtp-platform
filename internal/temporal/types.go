package temporal

import (
	"github.com/bank/fednow-rtp-platform/pkg/iso20022"
)

const TaskQueue = "FEDNOW_RTP_TASK_QUEUE"

// Deterministic Workflow ID builders for Temporal-layer idempotency (BR-004).
func OutboundWorkflowID(uetr string) string    { return "outbound-pacs008-" + uetr }
func InboundWorkflowID(uetr string) string     { return "inbound-pacs008-" + uetr }
func RfPWorkflowID(rfpID string) string        { return "rfp-pain013-" + rfpID }
func ReturnWorkflowID(returnUETR string) string { return "return-pacs004-" + returnUETR }
func RecallWorkflowID(caseID string) string    { return "recall-camt056-" + caseID }
func InquiryWorkflowID(uetr string) string     { return "inquiry-pacs028-" + uetr }

// OutboundResult is returned by OutboundPaymentWorkflow.
type OutboundResult struct {
	UETR         string                 `json:"uetr"`
	Rail         iso20022.Rail          `json:"rail"`
	Status       iso20022.PaymentStatus `json:"status"`
	ReasonCode   string                 `json:"reason_code,omitempty"`
	ReasonDetail string                 `json:"reason_detail,omitempty"`
	HeldReversed bool                   `json:"held_reversed,omitempty"`
	UsedPacs028  bool                   `json:"used_pacs028,omitempty"`
}

// InboundResult is returned by InboundPaymentWorkflow.
type InboundResult struct {
	UETR     string                 `json:"uetr"`
	Rail     iso20022.Rail          `json:"rail"`
	Status   iso20022.PaymentStatus `json:"status"`
	Pacs002  iso20022.Pacs002Response `json:"pacs002"`
	Duplicate bool                  `json:"duplicate,omitempty"`
}

// ReconResult summarizes 3-way reconciliation (Hub vs camt.053 vs Core GL).
type ReconResult struct {
	Rail           iso20022.Rail `json:"rail"`
	AccountingDate string        `json:"accounting_date"`
	HubNet         float64       `json:"hub_net"`
	GLNet          float64       `json:"gl_net"`
	StatementNet   float64       `json:"statement_net"`
	Balanced       bool          `json:"balanced"`
	BreakAmount    float64       `json:"break_amount"`
}

// HealthCheckResult reports echo/ping and certificate expiry status.
type HealthCheckResult struct {
	FedNowHealthy  bool     `json:"fednow_healthy"`
	RTPHealthy     bool     `json:"rtp_healthy"`
	ExpiringCerts  []string `json:"expiring_certs,omitempty"`
	AlertTriggered bool     `json:"alert_triggered"`
}
