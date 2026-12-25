package iso20022

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Restricted ASCII / Latin character subset validation for FedNow & RTP (BR-003).
var allowedCharsRe = regexp.MustCompile(`^[A-Za-z0-9/\-?:().,'+_\s]*$`)

// XMLPacs008Envelope represents a simplified ISO 20022 head.001 + pacs.008.001.08 document.
type XMLPacs008Envelope struct {
	XMLName xml.Name `xml:"Message"`
	AppHdr  struct {
		FromRTN   string `xml:"Fr>FIId>FinInstnId>ClrSysMmbId>MmbId"`
		ToRTN     string `xml:"To>FIId>FinInstnId>ClrSysMmbId>MmbId"`
		BizMsgIdr string `xml:"BizMsgIdr"`
		MsgDefIdr string `xml:"MsgDefIdr"`
		BizSvc    string `xml:"BizSvc"`
		CreDt     string `xml:"CreDt"`
	} `xml:"AppHdr"`
	FIToFICstmrCdtTrf struct {
		GrpHdr struct {
			MsgId   string `xml:"MsgId"`
			CreDtTm string `xml:"CreDtTm"`
			NbOfTxs int    `xml:"NbOfTxs"`
		} `xml:"GrpHdr"`
		CdtTrfTxInf struct {
			PmtId struct {
				InstrId    string `xml:"InstrId"`
				EndToEndId string `xml:"EndToEndId"`
				UETR       string `xml:"UETR"`
			} `xml:"PmtId"`
			IntrBkSttlmAmt struct {
				Ccy   string  `xml:"Ccy,attr"`
				Value float64 `xml:",chardata"`
			} `xml:"IntrBkSttlmAmt"`
			Dbtr struct {
				Nm string `xml:"Nm"`
			} `xml:"Dbtr"`
			DbtrAcct string `xml:"DbtrAcct>Id>Othr>Id"`
			DbtrAgt  string `xml:"DbtrAgt>FinInstnId>ClrSysMmbId>MmbId"`
			Cdtr struct {
				Nm string `xml:"Nm"`
			} `xml:"Cdtr"`
			CdtrAcct string `xml:"CdtrAcct>Id>Othr>Id"`
			CdtrAgt  string `xml:"CdtrAgt>FinInstnId>ClrSysMmbId>MmbId"`
			RmtInf   string `xml:"RmtInf>Ustrd"`
		} `xml:"CdtTrfTxInf"`
	} `xml:"FIToFICstmrCdtTrf"`
}

// MarshalPacs008XML serializes a CanonicalPayment into ISO 20022 head.001 + pacs.008.001.08 XML.
func MarshalPacs008XML(p CanonicalPayment) (string, error) {
	if err := ValidateCanonicalPayment(p); err != nil {
		return "", err
	}
	var env XMLPacs008Envelope
	env.AppHdr.FromRTN = p.Debtor.RoutingNumber
	env.AppHdr.ToRTN = p.Creditor.RoutingNumber
	env.AppHdr.BizMsgIdr = p.MsgID
	env.AppHdr.MsgDefIdr = "pacs.008.001.08"
	if p.Rail == RailRTP {
		env.AppHdr.BizSvc = "tch.rtp.01"
	} else {
		env.AppHdr.BizSvc = "frb.fednow.01"
	}
	now := p.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	env.AppHdr.CreDt = now.Format(time.RFC3339)

	env.FIToFICstmrCdtTrf.GrpHdr.MsgId = p.MsgID
	env.FIToFICstmrCdtTrf.GrpHdr.CreDtTm = now.Format(time.RFC3339)
	env.FIToFICstmrCdtTrf.GrpHdr.NbOfTxs = 1

	tx := &env.FIToFICstmrCdtTrf.CdtTrfTxInf
	tx.PmtId.InstrId = p.InstrID
	tx.PmtId.EndToEndId = p.EndToEndID
	tx.PmtId.UETR = p.UETR
	tx.IntrBkSttlmAmt.Ccy = p.Currency
	tx.IntrBkSttlmAmt.Value = p.Amount
	tx.Dbtr.Nm = p.Debtor.Name
	tx.DbtrAcct = p.Debtor.AccountNumber
	tx.DbtrAgt = p.Debtor.RoutingNumber
	tx.Cdtr.Nm = p.Creditor.Name
	tx.CdtrAcct = p.Creditor.AccountNumber
	tx.CdtrAgt = p.Creditor.RoutingNumber
	tx.RmtInf = p.RemittanceInfo

	var buf bytes.Buffer
	buf.WriteString(xml.Header)
	enc := xml.NewEncoder(&buf)
	enc.Indent("", "  ")
	if err := enc.Encode(env); err != nil {
		return "", fmt.Errorf("marshal pacs.008 xml: %w", err)
	}
	return buf.String(), nil
}

// ParsePacs008XML parses and validates an inbound ISO 20022 pacs.008 XML envelope into CDM.
func ParsePacs008XML(rawXML string) (CanonicalPayment, error) {
	if strings.TrimSpace(rawXML) == "" {
		return CanonicalPayment{}, errors.New("FF01: empty XML payload")
	}
	var env XMLPacs008Envelope
	if err := xml.Unmarshal([]byte(rawXML), &env); err != nil {
		return CanonicalPayment{}, fmt.Errorf("FF01: malformed XML: %w", err)
	}
	if env.AppHdr.MsgDefIdr != "" && !strings.HasPrefix(env.AppHdr.MsgDefIdr, "pacs.008") {
		return CanonicalPayment{}, fmt.Errorf("FF01: unexpected MsgDefIdr %s", env.AppHdr.MsgDefIdr)
	}
	rail := RailFedNow
	if strings.Contains(strings.ToLower(env.AppHdr.BizSvc), "rtp") {
		rail = RailRTP
	}
	tx := env.FIToFICstmrCdtTrf.CdtTrfTxInf
	p := CanonicalPayment{
		UETR:           tx.PmtId.UETR,
		MsgID:          env.FIToFICstmrCdtTrf.GrpHdr.MsgId,
		InstrID:        tx.PmtId.InstrId,
		EndToEndID:     tx.PmtId.EndToEndId,
		Direction:      DirectionInbound,
		Rail:           rail,
		Status:         StatusReceived,
		Amount:         tx.IntrBkSttlmAmt.Value,
		Currency:       tx.IntrBkSttlmAmt.Ccy,
		Debtor:         Party{Name: tx.Dbtr.Nm, AccountNumber: tx.DbtrAcct, RoutingNumber: tx.DbtrAgt},
		Creditor:       Party{Name: tx.Cdtr.Nm, AccountNumber: tx.CdtrAcct, RoutingNumber: tx.CdtrAgt},
		RemittanceInfo: tx.RmtInf,
		RawXML:         rawXML,
		CreatedAt:      time.Now().UTC(),
		UpdatedAt:      time.Now().UTC(),
	}
	if err := ValidateCanonicalPayment(p); err != nil {
		return CanonicalPayment{}, err
	}
	return p, nil
}

// ValidateCanonicalPayment checks schema, currency, RTN format, restricted charset, and positive amount.
func ValidateCanonicalPayment(p CanonicalPayment) error {
	if p.MsgID == "" || p.EndToEndID == "" || p.UETR == "" {
		return errors.New("FF01: MsgId, EndToEndId, and UETR are required")
	}
	if p.Currency != "USD" {
		return fmt.Errorf("FF01: unsupported currency %q (must be USD)", p.Currency)
	}
	if p.Amount <= 0 {
		return errors.New("AM02: amount must be greater than zero")
	}
	if len(p.Debtor.RoutingNumber) != 9 || len(p.Creditor.RoutingNumber) != 9 {
		return errors.New("AGNT: routing numbers must be 9-digit ABA RTNs")
	}
	if p.Debtor.AccountNumber == "" || p.Creditor.AccountNumber == "" {
		return errors.New("AC01: debtor and creditor account numbers are required")
	}
	if p.Debtor.Name == "" || p.Creditor.Name == "" {
		return errors.New("FF01: debtor and creditor names are required")
	}
	if !allowedCharsRe.MatchString(p.Debtor.Name) || !allowedCharsRe.MatchString(p.Creditor.Name) || !allowedCharsRe.MatchString(p.RemittanceInfo) {
		return errors.New("FF01: invalid characters outside ISO 20022 restricted ASCII subset")
	}
	return nil
}

// ValidateReturnCode checks FedNow vs RTP return reason codes and return amount <= original amount (US-022, US-023).
func ValidateReturnCode(rail Rail, reasonCode string, returnAmount, originalAmount float64) error {
	if returnAmount <= 0 {
		return errors.New("AM02: return amount must be positive")
	}
	if returnAmount > originalAmount {
		return fmt.Errorf("AM09: return amount %.2f exceeds original amount %.2f", returnAmount, originalAmount)
	}
	switch rail {
	case RailFedNow:
		if !FedNowReturnCodes[reasonCode] {
			return fmt.Errorf("FF01: invalid FedNow return reason code %s", reasonCode)
		}
	case RailRTP:
		if !RTPReturnCodes[reasonCode] {
			return fmt.Errorf("FF01: invalid RTP return reason code %s", reasonCode)
		}
	default:
		return fmt.Errorf("FF01: unsupported rail %s", rail)
	}
	return nil
}

// MarshalPacs002XML builds a compact ISO 20022 pacs.002.001.10 status XML message.
func MarshalPacs002XML(r Pacs002Response) string {
	return fmt.Sprintf(
		`<?xml version="1.0" encoding="UTF-8"?><FIToFIPmtStsRpt><GrpHdr><MsgId>%s</MsgId><CreDtTm>%s</CreDtTm></GrpHdr><TxInfAndSts><OrgnlInstrId>%s</OrgnlInstrId><OrgnlEndToEndId>%s</OrgnlEndToEndId><OrgnlUETR>%s</OrgnlUETR><TxSts>%s</TxSts><StsRsnInf><Rsn><Cd>%s</Cd></Rsn><AddtlInf>%s</AddtlInf></StsRsnInf></TxInfAndSts></FIToFIPmtStsRpt>`,
		xmlEscape(r.MsgID),
		r.CreatedAt.UTC().Format(time.RFC3339),
		xmlEscape(r.OriginalInstrID),
		xmlEscape(r.OriginalE2EID),
		xmlEscape(r.OriginalUETR),
		xmlEscape(r.TxStatus),
		xmlEscape(r.ReasonCode),
		xmlEscape(r.AdditionalInfo),
	)
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}
