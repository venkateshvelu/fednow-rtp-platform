package iso20022

import (
	"time"
)

// Rail identifies the US instant payment clearing rail.
type Rail string

const (
	RailFedNow Rail = "FEDNOW"
	RailRTP    Rail = "RTP"
)

// Direction identifies payment flow direction.
type Direction string

const (
	DirectionOutbound Direction = "OUTBOUND"
	DirectionInbound  Direction = "INBOUND"
)

// PaymentStatus represents canonical lifecycle status across both rails.
type PaymentStatus string

const (
	StatusReceived             PaymentStatus = "RECEIVED"
	StatusValidated            PaymentStatus = "VALIDATED"
	StatusScreeningHold        PaymentStatus = "SCREENING_HOLD"
	StatusMemoHeld             PaymentStatus = "MEMO_HELD"
	StatusDispatched           PaymentStatus = "DISPATCHED"
	StatusPendingInvestigation PaymentStatus = "PENDING_INVESTIGATION"
	StatusSettled              PaymentStatus = "SETTLED"  // pacs.002 ACSC / ACCP
	StatusAcceptedWP           PaymentStatus = "ACWP"     // RTP Accepted Without Posting
	StatusRejected             PaymentStatus = "REJECTED" // pacs.002 RJCT
	StatusFailed               PaymentStatus = "FAILED"
	StatusEscalatedOps         PaymentStatus = "ESCALATED_MANUAL_OPS"
	StatusReturned             PaymentStatus = "RETURNED"
	StatusExpired              PaymentStatus = "EXPIRED"
	StatusCancelled            PaymentStatus = "CANCELLED"
)

// ISO 20022 Status & Return/Reject Reason Codes (FedNow & TCH RTP).
const (
	TxStatusACSC = "ACSC" // Accepted Settlement Completed
	TxStatusACCP = "ACCP" // Accepted Customer Profile
	TxStatusACWP = "ACWP" // Accepted Without Posting (RTP nuance)
	TxStatusRJCT = "RJCT" // Rejected

	ReasonIncorrectAccount     = "AC01" // Incorrect Account Number
	ReasonClosedAccount        = "AC04" // Closed Account Number
	ReasonBlockedAccount       = "AC06" // Blocked/Frozen Account
	ReasonInvalidTransaction   = "AG01" // Transaction Forbidden / Ineligible Account Type
	ReasonInsufficientFunds    = "AM04" // Insufficient Funds
	ReasonAmountExceeded       = "AM02" // Not Allowed Amount (> $10M or tier limit)
	ReasonWrongAmount          = "AM09" // Wrong Amount (RfP)
	ReasonDuplicatePayment     = "DUPL" // Duplicate Payment
	ReasonRegulatoryReason     = "RR04" // OFAC / Sanctions / Regulatory Block
	ReasonFraud                = "FRAD" // Fraudulent Originated Credit Transfer
	ReasonIncorrectAgent       = "AGNT" // Incorrect Routing Agent / Non-participant
	ReasonNoAnswerFromCustomer = "NOAS" // No Answer from Customer (Recall)
	ReasonAlreadyApplied       = "ARRP" // Payment Already Applied / Refused (Recall)
	ReasonCentralBankReject    = "DS04" // Order Rejected by Central Bank
	ReasonInvalidFormat        = "FF01" // Invalid File/Message Format
	ReasonCustomerRequested    = "CUST" // Requested by Customer
	ReasonPaidInError          = "TECH" // Technical/Operational Error Return
)

// FedNowReturnCodes defines valid return reason codes for FedNow pacs.004 (US-022).
var FedNowReturnCodes = map[string]bool{
	ReasonIncorrectAccount:   true,
	ReasonClosedAccount:      true,
	ReasonBlockedAccount:     true,
	ReasonDuplicatePayment:   true,
	ReasonFraud:              true,
	ReasonRegulatoryReason:   true,
	ReasonCustomerRequested:  true,
	ReasonPaidInError:        true,
	ReasonInvalidTransaction: true,
}

// RTPReturnCodes defines valid return reason codes for TCH RTP pacs.004 (US-023).
var RTPReturnCodes = map[string]bool{
	ReasonIncorrectAccount:  true,
	ReasonClosedAccount:     true,
	ReasonBlockedAccount:    true,
	ReasonDuplicatePayment:  true,
	ReasonFraud:             true,
	ReasonRegulatoryReason:  true,
	ReasonCustomerRequested: true,
	ReasonPaidInError:       true,
	ReasonWrongAmount:       true,
}

// BusinessAppHeader maps head.001.001.01.
type BusinessAppHeader struct {
	FromRTN     string    `json:"from_rtn" xml:"Fr>FIId>FinInstnId>ClrSysMmbId>MmbId"`
	ToRTN       string    `json:"to_rtn" xml:"To>FIId>FinInstnId>ClrSysMmbId>MmbId"`
	BizMsgIdr   string    `json:"biz_msg_idr" xml:"BizMsgIdr"`
	MsgDefIdr   string    `json:"msg_def_idr" xml:"MsgDefIdr"` // e.g., pacs.008.001.08
	BizSvc      string    `json:"biz_svc" xml:"BizSvc"`        // e.g., fednow / rtp
	CreatedDate time.Time `json:"created_date" xml:"CreDt"`
}

// Party represents a debtor or creditor in canonical form.
type Party struct {
	Name          string `json:"name"`
	AccountNumber string `json:"account_number"`
	RoutingNumber string `json:"routing_number"`
	Address       string `json:"address,omitempty"`
	AccountType   string `json:"account_type,omitempty"` // DDA, SAVINGS
}

// CanonicalPayment is the unified internal Canonical Data Model (CDM) (BR-003, US-005, US-006).
type CanonicalPayment struct {
	UETR           string        `json:"uetr"`
	MsgID          string        `json:"msg_id"`
	InstrID        string        `json:"instr_id"`
	EndToEndID     string        `json:"end_to_end_id"`
	TxID           string        `json:"tx_id,omitempty"`
	Direction      Direction     `json:"direction"`
	Rail           Rail          `json:"rail"`
	PreferredRail  Rail          `json:"preferred_rail,omitempty"`
	Status         PaymentStatus `json:"status"`
	ReasonCode     string        `json:"reason_code,omitempty"`
	ReasonDetail   string        `json:"reason_detail,omitempty"`
	Amount         float64       `json:"amount"`
	Currency       string        `json:"currency"`
	Debtor         Party         `json:"debtor"`
	Creditor       Party         `json:"creditor"`
	RemittanceInfo string        `json:"remittance_info,omitempty"`
	RelatedRfPID   string        `json:"related_rfp_id,omitempty"`
	OriginalUETR   string        `json:"original_uetr,omitempty"`
	LocalInstr     string        `json:"local_instr,omitempty"`
	Channel        string        `json:"channel,omitempty"` // MOBILE, ONLINE, API, BRANCH, TREASURY
	RawXML         string        `json:"raw_xml,omitempty"`
	CreatedAt      time.Time     `json:"created_at"`
	UpdatedAt      time.Time     `json:"updated_at"`
}

// Pain001Request represents Channel API credit initiation (pain.001).
type Pain001Request struct {
	MsgID          string  `json:"msg_id"`
	InstrID        string  `json:"instr_id"`
	EndToEndID     string  `json:"end_to_end_id"`
	UETR           string  `json:"uetr,omitempty"`
	PreferredRail  Rail    `json:"preferred_rail,omitempty"` // Optional override
	Amount         float64 `json:"amount"`
	Currency       string  `json:"currency"`
	Debtor         Party   `json:"debtor"`
	Creditor       Party   `json:"creditor"`
	RemittanceInfo string  `json:"remittance_info,omitempty"`
	RelatedRfPID   string  `json:"related_rfp_id,omitempty"`
	Channel        string  `json:"channel,omitempty"`
}

// Pacs002Response represents ISO 20022 pacs.002.001.10 status report.
type Pacs002Response struct {
	MsgID           string    `json:"msg_id"`
	OriginalMsgID   string    `json:"original_msg_id"`
	OriginalInstrID string    `json:"original_instr_id"`
	OriginalE2EID   string    `json:"original_end_to_end_id"`
	OriginalUETR    string    `json:"original_uetr"`
	Rail            Rail      `json:"rail"`
	TxStatus        string    `json:"tx_status"` // ACSC, ACCP, ACWP, RJCT
	ReasonCode      string    `json:"reason_code,omitempty"`
	AdditionalInfo  string    `json:"additional_info,omitempty"`
	SettledAt       time.Time `json:"settled_at,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

// Pacs028Request represents Payment Status Request (pacs.028.001.05).
type Pacs028Request struct {
	MsgID         string    `json:"msg_id"`
	OriginalMsgID string    `json:"original_msg_id"`
	OriginalUETR  string    `json:"original_uetr"`
	OriginalType  string    `json:"original_type"` // pacs.008, pacs.004, pacs.009, pain.013
	Rail          Rail      `json:"rail"`
	CreatedAt     time.Time `json:"created_at"`
}

// Pacs004Return represents Payment Return (pacs.004.001.09).
type Pacs004Return struct {
	ReturnUETR     string    `json:"return_uetr"`
	MsgID          string    `json:"msg_id"`
	OriginalUETR   string    `json:"original_uetr"`
	OriginalE2EID  string    `json:"original_end_to_end_id"`
	Rail           Rail      `json:"rail"`
	Direction      Direction `json:"direction"`
	ReturnAmount   float64   `json:"return_amount"`
	OriginalAmount float64   `json:"original_amount"`
	Currency       string    `json:"currency"`
	ReasonCode     string    `json:"reason_code"`
	ReasonDetail   string    `json:"reason_detail,omitempty"`
	Creditor       Party     `json:"creditor"` // Original debtor being refunded
	Debtor         Party     `json:"debtor"`   // Original creditor returning funds
	Status         string    `json:"status"`
	CreatedAt      time.Time `json:"created_at"`
}

// Pain013RfP represents Request for Payment (pain.013.001.07).
type Pain013RfP struct {
	RfPID          string    `json:"rfp_id"`
	MsgID          string    `json:"msg_id"`
	InstrID        string    `json:"instr_id"`
	Direction      Direction `json:"direction"`
	Rail           Rail      `json:"rail"`
	Amount         float64   `json:"amount"`
	PaidAmount     float64   `json:"paid_amount,omitempty"`
	Currency       string    `json:"currency"`
	AllowPartial   bool      `json:"allow_partial"`
	Creditor       Party     `json:"creditor"` // Biller
	Debtor         Party     `json:"debtor"`   // Payer
	RemittanceInfo string    `json:"remittance_info,omitempty"`
	DueDate        time.Time `json:"due_date"`
	ExpiresAt      time.Time `json:"expires_at"`
	Status         string    `json:"status"` // PENDING, ACCEPTED, REJECTED, PARTIAL, CANCELLED, EXPIRED
	ReasonCode     string    `json:"reason_code,omitempty"`
	LinkedUETR     string    `json:"linked_uetr,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// Pain014Response represents RfP status response (pain.014.001.07).
type Pain014Response struct {
	MsgID      string  `json:"msg_id"`
	RfPID      string  `json:"rfp_id"`
	Rail       Rail    `json:"rail"`
	Status     string  `json:"status"` // ACCP, RJCT, PART
	PaidAmount float64 `json:"paid_amount,omitempty"`
	ReasonCode string  `json:"reason_code,omitempty"`
	LinkedUETR string  `json:"linked_uetr,omitempty"`
}

// Camt055CancelRfP represents Request for Payment Cancellation (camt.055.001.08).
type Camt055CancelRfP struct {
	MsgID      string `json:"msg_id"`
	RfPID      string `json:"rfp_id"`
	Rail       Rail   `json:"rail"`
	ReasonCode string `json:"reason_code"`
}

// Camt056Recall represents Payment Cancellation Request / Recall (camt.056.001.08).
type Camt056Recall struct {
	CaseID       string    `json:"case_id"`
	MsgID        string    `json:"msg_id"`
	OriginalUETR string    `json:"original_uetr"`
	Rail         Rail      `json:"rail"`
	Direction    Direction `json:"direction"`
	ReasonCode   string    `json:"reason_code"` // FRAD, DUPL, TECH, CUST
	ReasonDetail string    `json:"reason_detail,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

// Camt026RFI represents Unable to Apply / Request for Information (camt.026.001.07).
type Camt026RFI struct {
	CaseID       string    `json:"case_id"`
	MsgID        string    `json:"msg_id"`
	OriginalUETR string    `json:"original_uetr"`
	Rail         Rail      `json:"rail"`
	Direction    Direction `json:"direction"`
	Question     string    `json:"question"`
	CreatedAt    time.Time `json:"created_at"`
}

// Camt028AdditionalInfo represents Additional Payment Information (camt.028.001.09).
type Camt028AdditionalInfo struct {
	CaseID         string `json:"case_id"`
	MsgID          string `json:"msg_id"`
	OriginalUETR   string `json:"original_uetr"`
	Rail           Rail   `json:"rail"`
	AdditionalInfo string `json:"additional_info"`
}

// Camt029Resolution represents Resolution of Investigation (camt.029.001.09).
type Camt029Resolution struct {
	CaseID       string `json:"case_id"`
	MsgID        string `json:"msg_id"`
	OriginalUETR string `json:"original_uetr"`
	Rail         Rail   `json:"rail"`
	Accepted     bool   `json:"accepted"`
	ReasonCode   string `json:"reason_code,omitempty"` // NOAS, ARRP, CUST
	ReturnUETR   string `json:"return_uetr,omitempty"`
	Notes        string `json:"notes,omitempty"`
}

// Camt052Report represents Intraday Account Report (camt.052.001.08).
type Camt052Report struct {
	MsgID           string    `json:"msg_id"`
	Rail            Rail      `json:"rail"`
	AccountName     string    `json:"account_name"`
	Balance         float64   `json:"balance"`
	YellowThreshold float64   `json:"yellow_threshold"`
	RedThreshold    float64   `json:"red_threshold"`
	AlertLevel      string    `json:"alert_level"` // OK, YELLOW, RED
	ReportedAt      time.Time `json:"reported_at"`
}

// Camt053Statement represents EOD Statement (camt.053.001.08) for 3-way GL recon.
type Camt053Statement struct {
	MsgID          string    `json:"msg_id"`
	Rail           Rail      `json:"rail"`
	AccountingDate string    `json:"accounting_date"` // YYYY-MM-DD
	OpeningBalance float64   `json:"opening_balance"`
	ClosingBalance float64   `json:"closing_balance"`
	NetMovement    float64   `json:"net_movement"`
	TxCount        int       `json:"tx_count"`
	GeneratedAt    time.Time `json:"generated_at"`
}

// Camt054Notification represents real-time Debit/Credit Notification (camt.054.001.08).
type Camt054Notification struct {
	MsgID       string    `json:"msg_id"`
	Rail        Rail      `json:"rail"`
	UETR        string    `json:"uetr"`
	DCIndicator string    `json:"dc_indicator"` // DR or CR
	Amount      float64   `json:"amount"`
	Balance     float64   `json:"balance"`
	OccurredAt  time.Time `json:"occurred_at"`
}

// Pacs009LiquidityTransfer represents interbank liquidity top-up (pacs.009.001.08).
type Pacs009LiquidityTransfer struct {
	MsgID      string    `json:"msg_id"`
	UETR       string    `json:"uetr"`
	Rail       Rail      `json:"rail"`
	SourceAcct string    `json:"source_account"`
	TargetAcct string    `json:"target_account"`
	Amount     float64   `json:"amount"`
	Currency   string    `json:"currency"`
	Status     string    `json:"status"`
	CreatedAt  time.Time `json:"created_at"`
}

// Admi004Event represents System Event Notification / Echo (admi.004.001.01).
type Admi004Event struct {
	MsgID       string    `json:"msg_id"`
	Rail        Rail      `json:"rail"`
	EventCode   string    `json:"event_code"` // ECHO, SIGN_ON, SIGN_OFF, MAINT_START, MAINT_END
	Description string    `json:"description"`
	Healthy     bool      `json:"healthy"`
	LatencyMS   int64     `json:"latency_ms"`
	OccurredAt  time.Time `json:"occurred_at"`
}
