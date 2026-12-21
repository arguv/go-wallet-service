package rest

// Phase-7 adversarial JSON decoding cases (R-API-4, R-M-2): escaped duplicate
// keys, byte-order marks, deep nesting, case folding through escapes and
// numbers in disguise. Complements TestDecodeTransfer and the fuzz targets.

import (
	"strings"
	"testing"

	"github.com/arguv/go-wallet-service/internal/domain"
)

func TestDecodeAdversarial(t *testing.T) {
	const tail = `"to_wallet_id":"b","currency":"USD"`
	deep := strings.Repeat(`{"a":`, 10_000) + `1` + strings.Repeat(`}`, 10_000)
	cases := []struct {
		name, body string
		code       domain.ErrorCode
		field      string
	}{
		{"escaped duplicate key", `{"amount":"1","\u0061mount":"2","from_wallet_id":"a",` + tail + `}`, domain.CodeMalformedJSON, ""},
		{"escaped allowed key", `{"\u0061mount":"1","from_wallet_id":"a",` + tail + `}`, "", ""},
		{"escaped case-variant key is unknown", `{"\u0041mount":"1","from_wallet_id":"a",` + tail + `}`, domain.CodeValidationFailed, "Amount"},
		{"utf-8 BOM prefix", "\xef\xbb\xbf" + validTransfer, domain.CodeMalformedJSON, ""},
		{"deeply nested unknown member", `{"x":` + deep + `,"amount":"1","from_wallet_id":"a",` + tail + `}`, "", "x"},
		{"deeply nested metadata", `{"metadata":` + deep + `,"amount":"1","from_wallet_id":"a",` + tail + `}`, "", "metadata"},
		{"amount as exponent string", `{"amount":"1e2","from_wallet_id":"a",` + tail + `}`, domain.CodeInvalidAmount, "amount"},
		{"amount with escaped digits", `{"amount":"\u0031\u0030","from_wallet_id":"a",` + tail + `}`, "", ""},
		{"amount fullwidth digit", `{"amount":"\uff11","from_wallet_id":"a",` + tail + `}`, domain.CodeInvalidAmount, "amount"},
		{"lone surrogate in reference", `{"amount":"1","from_wallet_id":"a","reference":"\ud800",` + tail + `}`, "", ""},
		{"NUL in key", `{"amo\u0000unt":"1","from_wallet_id":"a",` + tail + `}`, domain.CodeValidationFailed, "amo\x00unt"},
		{"empty key", `{"":"1","amount":"1","from_wallet_id":"a",` + tail + `}`, domain.CodeValidationFailed, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req, e := DecodeTransfer([]byte(c.body))
			if e == nil && c.code != "" {
				// transport-level decoding passed; domain parsing is the next gate
				_, e = parseMoney(req.Amount, req.Currency)
			}
			switch {
			case c.code == "" && c.field == "":
				if e != nil {
					t.Fatalf("unexpected error %v", e)
				}
			case c.code == "":
				// any refusal is acceptable as long as it is a clean client error
				if e != nil && e.Code != domain.CodeValidationFailed && e.Code != domain.CodeMalformedJSON {
					t.Fatalf("unexpected code %s", e.Code)
				}
			default:
				if e == nil || e.Code != c.code {
					t.Fatalf("got %v, want %s", e, c.code)
				}
				if c.field != "" && (len(e.Fields) == 0 || e.Fields[0].Field != c.field) {
					t.Fatalf("fields = %+v, want %q", e.Fields, c.field)
				}
			}
		})
	}
}
