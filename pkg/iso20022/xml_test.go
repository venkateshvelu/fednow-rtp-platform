package iso20022

import (
	"strings"
	"testing"
	"time"
)

func TestMarshalAndParsePacs008XML_FedNowAndRTP(t *testing.T) {
	for _, rail := range []Rail{RailFedNow, RailRTP} {
		orig := CanonicalPayment{
			UETR:           "11111111-2222-4333-8444-555555555555",
			MsgID:          "MSG-XML-" + string(rail),
			InstrID:        "INSTR-001",
			EndToEndID:     "E2E-001",
			Direction:      DirectionOutbound,
			Rail:           rail,
			Amount:         1250.50,
			Currency:       "USD",
			Debtor:         Party{Name: "Alice Johnson", AccountNumber: "ACC-1001", RoutingNumber: "021000021"},
			Creditor:       Party{Name: "Bob Smith", AccountNumber: "ACC-1002", RoutingNumber: "026009593"},
			RemittanceInfo: "Invoice 1042",
			CreatedAt:      time.Now().UTC(),
		}
		xmlStr, err := MarshalPacs008XML(orig)
		if err != nil {
			t.Fatalf("%s marshal failed: %v", rail, err)
		}
		if rail == RailRTP && !strings.Contains(xmlStr, "tch.rtp.01") {
			t.Fatalf("expected RTP BizSvc tag in XML")
		}
		parsed, err := ParsePacs008XML(xmlStr)
		if err != nil {
			t.Fatalf("%s parse failed: %v", rail, err)
		}
		if parsed.Rail != rail || parsed.UETR != orig.UETR || parsed.Amount != orig.Amount {
			t.Fatalf("roundtrip mismatch: got %+v", parsed)
		}
	}
}

func TestValidateCanonicalPayment_RejectsInvalidInputs(t *testing.T) {
	base := CanonicalPayment{
		UETR: "11111111-2222-4333-8444-555555555555", MsgID: "M1", EndToEndID: "E1",
		Amount: 100, Currency: "USD",
		Debtor:   Party{Name: "Alice", AccountNumber: "A1", RoutingNumber: "021000021"},
		Creditor: Party{Name: "Bob", AccountNumber: "A2", RoutingNumber: "026009593"},
	}
	cases := []struct {
		name string
		mod  func(*CanonicalPayment)
		want string
	}{
		{"non-USD", func(p *CanonicalPayment) { p.Currency = "EUR" }, "FF01"},
		{"zero amount", func(p *CanonicalPayment) { p.Amount = 0 }, "AM02"},
		{"bad RTN", func(p *CanonicalPayment) { p.Creditor.RoutingNumber = "123" }, "AGNT"},
		{"illegal charset", func(p *CanonicalPayment) { p.RemittanceInfo = "bad <script> @" }, "FF01"},
	}
	for _, tc := range cases {
		p := base
		tc.mod(&p)
		err := ValidateCanonicalPayment(p)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: expected %s error, got %v", tc.name, tc.want, err)
		}
	}
}

func TestValidateReturnCode_FedNowVsRTP(t *testing.T) {
	if err := ValidateReturnCode(RailFedNow, ReasonCustomerRequested, 50, 100); err != nil {
		t.Fatalf("valid FedNow partial return failed: %v", err)
	}
	if err := ValidateReturnCode(RailFedNow, ReasonWrongAmount, 50, 100); err == nil {
		t.Fatalf("expected AM09 to be rejected for FedNow")
	}
	if err := ValidateReturnCode(RailRTP, ReasonWrongAmount, 50, 100); err != nil {
		t.Fatalf("expected AM09 to be allowed for RTP: %v", err)
	}
	if err := ValidateReturnCode(RailRTP, ReasonCustomerRequested, 150, 100); err == nil {
		t.Fatalf("expected return > original to fail")
	}
}
