package rest

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
)

const validTransfer = `{"from_wallet_id":"01J0SEEDA00000000000000840","to_wallet_id":"01J0SEEDB00000000000000840","amount":"10.50","currency":"USD"}`

func TestDecodeTransfer(t *testing.T) {
	cases := []struct {
		name, body string
		code       domain.ErrorCode
		field      string
	}{
		{"valid", validTransfer, "", ""},
		{"metadata nested object", `{"from_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":"USD","reference":"r","metadata":{"k":"v","n":{"x":1}}}`, domain.CodeValidationFailed, "metadata"},
		{"valid metadata", `{"from_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":"USD","metadata":{"k":"v"}}`, "", ""},
		{"empty body", ``, domain.CodeMalformedJSON, ""},
		{"whitespace body", " \n\t", domain.CodeMalformedJSON, ""},
		{"invalid utf-8", "{\"amount\":\"\xff\"}", domain.CodeMalformedJSON, ""},
		{"syntax error", `{"amount":`, domain.CodeMalformedJSON, ""},
		{"missing colon", `{"amount" "1"}`, domain.CodeMalformedJSON, ""},
		{"top-level array", `[1,2]`, domain.CodeMalformedJSON, ""},
		{"top-level string", `"x"`, domain.CodeMalformedJSON, ""},
		{"top-level null", `null`, domain.CodeMalformedJSON, ""},
		{"trailing data", validTransfer + `x`, domain.CodeMalformedJSON, ""},
		{"second object", validTransfer + `{}`, domain.CodeMalformedJSON, ""},
		{"duplicate top-level key", `{"amount":"1","amount":"2","from_wallet_id":"a","to_wallet_id":"b","currency":"USD"}`, domain.CodeMalformedJSON, ""},
		{"duplicate nested key", `{"from_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":"USD","metadata":{"k":"v","k":"w"}}`, domain.CodeMalformedJSON, ""},
		{"duplicate key deep in array", `{"x":[{"a":1,"a":2}]}`, domain.CodeMalformedJSON, ""},
		{"unknown member", `{"from_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":"USD","memo":"x"}`, domain.CodeValidationFailed, "memo"},
		{"case-variant key is unknown", `{"From_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":"USD"}`, domain.CodeValidationFailed, "From_wallet_id"},
		{"number amount", `{"from_wallet_id":"a","to_wallet_id":"b","amount":10.5,"currency":"USD"}`, domain.CodeValidationFailed, "amount"},
		{"null amount", `{"from_wallet_id":"a","to_wallet_id":"b","amount":null,"currency":"USD"}`, domain.CodeValidationFailed, "amount"},
		{"missing amount", `{"from_wallet_id":"a","to_wallet_id":"b","currency":"USD"}`, domain.CodeValidationFailed, "amount"},
		{"bool currency", `{"from_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":true}`, domain.CodeValidationFailed, "currency"},
		{"number reference", `{"from_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":"USD","reference":5}`, domain.CodeValidationFailed, "reference"},
		{"metadata array", `{"from_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":"USD","metadata":["x"]}`, domain.CodeValidationFailed, "metadata"},
		{"metadata number value", `{"from_wallet_id":"a","to_wallet_id":"b","amount":"1","currency":"USD","metadata":{"k":1}}`, domain.CodeValidationFailed, "metadata"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, e := DecodeTransfer([]byte(c.body))
			if c.code == "" {
				if e != nil {
					t.Fatalf("unexpected error %v", e)
				}
				return
			}
			if e == nil || e.Code != c.code {
				t.Fatalf("got %v, want %s", e, c.code)
			}
			if c.field != "" && (len(e.Fields) != 1 || e.Fields[0].Field != c.field) {
				t.Fatalf("fields = %+v, want %s", e.Fields, c.field)
			}
		})
	}
}

func TestDecodeDepositAndCreateWallet(t *testing.T) {
	r, e := DecodeDeposit([]byte(`{"amount":"0.01","currency":"JPY","reference":"top-up","metadata":{"a":"b"}}`))
	if e != nil || r.Amount != "0.01" || r.Currency != "JPY" || r.Reference != "top-up" || r.Metadata["a"] != "b" {
		t.Fatalf("deposit = %+v, %v", r, e)
	}
	if _, e := DecodeDeposit([]byte(`{"amount":"1","currency":"USD","from_wallet_id":"x"}`)); e == nil || e.Fields[0].Field != "from_wallet_id" {
		t.Fatalf("deposit must refuse transfer-only members: %v", e)
	}
	// CreateWallet ignores unknown members but still refuses duplicates and wrong types.
	if r, e := DecodeCreateWallet([]byte(`{"currency":"EUR","label":"x"}`)); e != nil || r.Currency != "EUR" {
		t.Fatalf("create = %+v, %v", r, e)
	}
	if _, e := DecodeCreateWallet([]byte(`{"currency":"EUR","currency":"USD"}`)); e == nil || e.Code != domain.CodeMalformedJSON {
		t.Fatalf("create duplicate = %v", e)
	}
	if _, e := DecodeCreateWallet([]byte(`{"currency":1}`)); e == nil || e.Code != domain.CodeValidationFailed {
		t.Fatalf("create number = %v", e)
	}
}

func TestParseMoney(t *testing.T) {
	cases := []struct {
		amount, cur string
		minor       int64
		code        domain.ErrorCode
		field       string
	}{
		{"10.5", "USD", 1050, "", ""},
		{"1000000.00", "USD", 100_000_000, "", ""},
		{"1000000.01", "USD", 0, domain.CodeAmountLimitExceeded, "amount"},
		{"10.500", "USD", 0, domain.CodeInvalidAmount, "amount"},
		{"10.5", "JPY", 0, domain.CodeInvalidAmount, "amount"},
		{"0", "USD", 0, domain.CodeInvalidAmount, "amount"},
		{"-1", "USD", 0, domain.CodeInvalidAmount, "amount"},
		{"1e3", "USD", 0, domain.CodeInvalidAmount, "amount"},
		{"1", "usd", 0, domain.CodeUnsupportedCurrency, "currency"},
		{"1", "GBP", 0, domain.CodeUnsupportedCurrency, "currency"},
	}
	for _, c := range cases {
		m, e := parseMoney(c.amount, c.cur)
		switch {
		case c.code == "" && (e != nil || m.AmountMinor != c.minor):
			t.Errorf("%s %s = %+v, %v", c.amount, c.cur, m, e)
		case c.code != "" && (e == nil || e.Code != c.code || e.Fields[0].Field != c.field):
			t.Errorf("%s %s = %v, want %s/%s", c.amount, c.cur, e, c.code, c.field)
		}
	}
}

func TestParseIdempotencyKey(t *testing.T) {
	long := strings.Repeat("k", 64)
	cases := []struct {
		name   string
		values []string
		key    string
		code   domain.ErrorCode
	}{
		{"absent", nil, "", domain.CodeIdempotencyKeyMissing},
		{"empty", []string{""}, "", domain.CodeIdempotencyKeyMissing},
		{"bare", []string{"abc-123"}, "abc-123", ""},
		{"quoted", []string{`"abc-123"`}, "abc-123", ""},
		{"64 chars", []string{long}, long, ""},
		{"64 chars quoted", []string{`"` + long + `"`}, long, ""},
		{"65 chars", []string{long + "k"}, "", domain.CodeIdempotencyKeyInvalid},
		{"quoted empty", []string{`""`}, "", domain.CodeIdempotencyKeyInvalid},
		{"space", []string{"a b"}, "", domain.CodeIdempotencyKeyInvalid},
		{"inner quote", []string{`a"b`}, "", domain.CodeIdempotencyKeyInvalid},
		{"one quote", []string{`"abc`}, "", domain.CodeIdempotencyKeyInvalid},
		{"non-ascii", []string{"ключ"}, "", domain.CodeIdempotencyKeyInvalid},
		{"invalid utf-8 is absent", []string{"\xff\xfe"}, "", domain.CodeIdempotencyKeyMissing},
		{"two values", []string{"a", "b"}, "", domain.CodeIdempotencyKeyInvalid},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := http.Header{}
			for _, v := range c.values {
				h.Add("Idempotency-Key", v)
			}
			k, code := ParseIdempotencyKey(h)
			if k != c.key || code != c.code {
				t.Fatalf("got (%q, %q), want (%q, %q)", k, code, c.key, c.code)
			}
		})
	}
}

func TestDevIdentityHeader(t *testing.T) {
	cases := []struct {
		name   string
		values []string
		ok     bool
	}{
		{"alice", []string{"alice"}, true},
		{"missing", nil, false},
		{"empty", []string{""}, false},
		{"system is reserved", []string{"System"}, false},
		{"bad grammar", []string{"-alice"}, false},
		{"too long", []string{strings.Repeat("a", 65)}, false},
		{"duplicate", []string{"alice", "bob"}, false},
		{"invalid utf-8", []string{"al\xffice"}, false},
		{"invalid utf-8 plus valid", []string{"\xff", "alice"}, false},
	}
	for _, c := range cases {
		h := http.Header{}
		for _, v := range c.values {
			h.Add("X-User-Id", v)
		}
		a, ok := devIdentity(h)
		if ok != c.ok || (ok && a.Scope() != "user:"+c.values[0]) {
			t.Errorf("%s: got %v %q", c.name, ok, a.Scope())
		}
	}
}

func TestJSONContentType(t *testing.T) {
	cases := map[string]bool{
		"application/json":                    true,
		"Application/JSON":                    true,
		"application/json; charset=utf-8":     true,
		"application/json; charset=UTF-8":     true,
		"application/json; charset=latin1":    false,
		"application/json; boundary=x":        false,
		"text/plain":                          false,
		"application/problem+json":            false,
		"application/x-www-form-urlencoded":   false,
		"":                                    false,
		"application/json; charset=utf-8; x=": false,
	}
	for v, want := range cases {
		h := http.Header{}
		if v != "" {
			h.Set("Content-Type", v)
		}
		if got := jsonContentType(h); got != want {
			t.Errorf("%q: got %v, want %v", v, got, want)
		}
	}
	h := http.Header{"Content-Type": {"application/json", "application/json"}}
	if jsonContentType(h) {
		t.Error("two Content-Type values must be refused")
	}
}

// Every ErrorCode maps to a defined status; only INTERNAL is 500 (R-API-3).
func TestHTTPStatusCoversEveryCode(t *testing.T) {
	want := []struct {
		c      domain.ErrorCode
		status int
	}{
		{domain.CodeMalformedJSON, 400}, {domain.CodeIdempotencyKeyMissing, 400}, {domain.CodeIdempotencyKeyInvalid, 400},
		{domain.CodeValidationFailed, 422}, {domain.CodeIdempotencyKeyReused, 422}, {domain.CodeInsufficientFunds, 422},
		{domain.CodeIdempotencyKeyInProgress, 409}, {domain.CodeWalletAlreadyExists, 409}, {domain.CodeUnauthenticated, 401},
		{domain.CodeWalletNotFound, 404}, {domain.CodeTransactionNotFound, 404}, {domain.CodeRouteNotFound, 404},
		{domain.CodeRateLimited, 429}, {domain.CodeRateLimiterUnavailable, 503}, {domain.CodeLockTimeout, 503},
		{domain.CodeOutcomeUnknown, 503}, {domain.CodeServiceUnavailable, 503}, {domain.CodePayloadTooLarge, 413},
		{domain.CodeUnsupportedMediaType, 415}, {domain.CodeMethodNotAllowed, 405}, {domain.CodeHostNotAllowed, 421},
		{domain.CodeRequestCancelled, 499},
		{domain.CodeInternal, 500},
	}
	for _, c := range domain.AllErrorCodes() {
		if got := HTTPStatus(c); got == 500 && c != domain.CodeInternal {
			t.Errorf("%s maps to 500", c)
		}
	}
	for _, w := range want {
		if got := HTTPStatus(w.c); got != w.status {
			t.Errorf("%s = %d, want %d", w.c, got, w.status)
		}
	}
	if title(domain.CodeInsufficientFunds) != "Insufficient funds" {
		t.Errorf("title = %q", title(domain.CodeInsufficientFunds))
	}
}

func TestRetryAfterSeconds(t *testing.T) {
	for _, c := range []struct {
		d    time.Duration
		want string
	}{{0, "1"}, {time.Millisecond, "1"}, {time.Second, "1"}, {1001 * time.Millisecond, "2"}, {59 * time.Second, "59"}} {
		if got := retryAfterSeconds(c.d); got != c.want {
			t.Errorf("%v = %s, want %s", c.d, got, c.want)
		}
	}
}

// Problem documents never leak an internal cause.
func TestProblemFromErrorHidesCause(t *testing.T) {
	p, _, ok := problemFromError(errInternalLeak{}, "rid")
	if ok || p.Code != string(domain.CodeInternal) || strings.Contains(p.Detail, "secret") {
		t.Fatalf("problem = %+v", p)
	}
	p, _, _ = problemFromError(app.NewError(domain.CodeInsufficientFunds, "insufficient funds"), "rid")
	if p.Status != 422 || p.RequestID != "rid" || p.Type != "urn:wallet:error:INSUFFICIENT_FUNDS" {
		t.Fatalf("problem = %+v", p)
	}
}

type errInternalLeak struct{}

func (errInternalLeak) Error() string { return "pq: secret table details" }

// ---- fuzz targets (R-T-6; scripts/check.sh runs each for 10 s) ----

func fuzzSeeds(f *testing.F, extra ...string) {
	for _, s := range append([]string{validTransfer, `{}`, `{"a":{"a":1,"b":[1,{"c":2}]}}`, `{"amount":10.5}`,
		`{"amount":"1","amount":"2"}`, `[]`, `{"metadata":{"k":"v"}}`, "{\"amount\":\"\xff\"}", `{"x":1} {}`}, extra...) {
		f.Add([]byte(s))
	}
}

// checkDecodeProperty: never panics; errors are only MALFORMED_JSON/VALIDATION_FAILED;
// accepted bodies are valid JSON and re-encode/decode to the same request.
func checkDecodeProperty[T any](t *testing.T, body []byte, decode func([]byte) (T, *app.Error)) {
	r, e := decode(body)
	if e != nil {
		if e.Code != domain.CodeMalformedJSON && e.Code != domain.CodeValidationFailed {
			t.Fatalf("unexpected code %s for %q", e.Code, body)
		}
		return
	}
	if !json.Valid(body) {
		t.Fatalf("accepted invalid JSON %q", body)
	}
	again, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	r2, e := decode(again)
	if e != nil || !reflect.DeepEqual(normalize(r), normalize(r2)) {
		t.Fatalf("round trip: %+v vs %+v (%v) from %q", r, r2, e, body)
	}
}

func normalize(v any) any {
	switch r := v.(type) {
	case TransferRequest:
		if len(r.Metadata) == 0 {
			r.Metadata = nil
		}
		return r
	case DepositRequest:
		if len(r.Metadata) == 0 {
			r.Metadata = nil
		}
		return r
	}
	return v
}

func FuzzDecodeTransfer(f *testing.F) {
	fuzzSeeds(f)
	f.Fuzz(func(t *testing.T, body []byte) { checkDecodeProperty(t, body, DecodeTransfer) })
}

func FuzzDecodeDeposit(f *testing.F) {
	fuzzSeeds(f, `{"amount":"1.5","currency":"USD","reference":"r"}`)
	f.Fuzz(func(t *testing.T, body []byte) { checkDecodeProperty(t, body, DecodeDeposit) })
}
