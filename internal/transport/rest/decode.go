package rest

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// JSON decoding policy (architecture §10.4):
//  1. the body is non-empty valid UTF-8, else MALFORMED_JSON;
//  2. a token pre-pass checks syntax, that the top level is an object, that
//     no object at any depth repeats a key and that nothing follows the value,
//     else MALFORMED_JSON;
//  3. top-level keys are matched case-sensitively; on financial commands an
//     unknown member is VALIDATION_FAILED (field = key);
//  4. string fields accept only JSON strings (a number such as 10.5 or null is
//     VALIDATION_FAILED with the field name); metadata is an object of strings.
// Domain parsing (currency, amount, ids) happens afterwards in the handlers.

// TransferRequest is the decoded body of POST /transfers.
type TransferRequest struct {
	FromWalletID string            `json:"from_wallet_id"`
	ToWalletID   string            `json:"to_wallet_id"`
	Amount       string            `json:"amount"`
	Currency     string            `json:"currency"`
	Reference    string            `json:"reference,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// DepositRequest is the decoded body of POST /wallets/{id}/deposits.
type DepositRequest struct {
	Amount    string            `json:"amount"`
	Currency  string            `json:"currency"`
	Reference string            `json:"reference,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

// CreateWalletRequest is the decoded body of POST /wallets.
type CreateWalletRequest struct {
	Currency string `json:"currency"`
}

var (
	transferKeys = []string{"from_wallet_id", "to_wallet_id", "amount", "currency", "reference", "metadata"}
	depositKeys  = []string{"amount", "currency", "reference", "metadata"}
)

func malformed(msg string) *app.Error {
	return &app.Error{Code: domain.CodeMalformedJSON, Message: msg}
}

func invalidField(field, msg string) *app.Error {
	return &app.Error{Code: domain.CodeValidationFailed, Message: app.Message(domain.CodeValidationFailed),
		Fields: []app.FieldError{{Field: field, Code: domain.CodeValidationFailed, Message: msg}}}
}

type frame struct {
	object    bool
	expectKey bool
	keys      map[string]struct{}
}

// prepass validates the structure and returns the top-level keys in order.
func prepass(body []byte) ([]string, *app.Error) {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, malformed("request body is empty")
	}
	if !utf8.Valid(body) {
		return nil, malformed("request body is not valid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var (
		stack []frame
		top   []string
		first = true
	)
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, malformed(app.Message(domain.CodeMalformedJSON))
		}
		if first {
			if d, ok := tok.(json.Delim); !ok || d != '{' {
				return nil, malformed("request body must be a JSON object")
			}
			first = false
		}
		var parent *frame
		if n := len(stack); n > 0 {
			parent = &stack[n-1]
		}
		if s, ok := tok.(string); ok && parent != nil && parent.object && parent.expectKey {
			if _, dup := parent.keys[s]; dup {
				return nil, malformed("duplicate object key")
			}
			parent.keys[s] = struct{}{}
			parent.expectKey = false
			if len(stack) == 1 {
				top = append(top, s)
			}
			continue
		}
		if d, ok := tok.(json.Delim); ok && (d == '}' || d == ']') {
			stack = stack[:len(stack)-1]
			if len(stack) == 0 {
				break
			}
			continue
		}
		// a value (scalar or the start of a container)
		if parent != nil && parent.object {
			parent.expectKey = true
		}
		if d, ok := tok.(json.Delim); ok {
			stack = append(stack, frame{object: d == '{', expectKey: d == '{', keys: map[string]struct{}{}})
		}
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, malformed("unexpected data after the JSON object")
	}
	return top, nil
}

// decodeObject runs the pre-pass and returns the top-level members.
func decodeObject(body []byte, allowed []string, rejectUnknown bool) (map[string]json.RawMessage, *app.Error) {
	keys, e := prepass(body)
	if e != nil {
		return nil, e
	}
	if rejectUnknown {
		for _, k := range keys {
			if !contains(allowed, k) {
				return nil, invalidField(k, "unknown member")
			}
		}
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, malformed(app.Message(domain.CodeMalformedJSON))
	}
	return m, nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// strictString decodes a JSON string; numbers, booleans, objects, arrays and
// null are refused.
func strictString(raw json.RawMessage, field string) (string, *app.Error) {
	if len(raw) == 0 || raw[0] != '"' {
		return "", invalidField(field, "must be a JSON string")
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", invalidField(field, "must be a JSON string")
	}
	return s, nil
}

func requiredString(m map[string]json.RawMessage, field string) (string, *app.Error) {
	raw, ok := m[field]
	if !ok {
		return "", invalidField(field, "is required")
	}
	return strictString(raw, field)
}

func optionalString(m map[string]json.RawMessage, field string) (string, *app.Error) {
	raw, ok := m[field]
	if !ok {
		return "", nil
	}
	return strictString(raw, field)
}

func optionalMetadata(m map[string]json.RawMessage) (map[string]string, *app.Error) {
	raw, ok := m["metadata"]
	if !ok {
		return nil, nil
	}
	if len(raw) == 0 || raw[0] != '{' {
		return nil, invalidField("metadata", "must be an object of strings")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, invalidField("metadata", "must be an object of strings")
	}
	out := make(map[string]string, len(obj))
	for k, v := range obj {
		s, e := strictString(v, "metadata")
		if e != nil {
			return nil, invalidField("metadata", "values must be JSON strings")
		}
		out[k] = s
	}
	return out, nil
}

// DecodeTransfer decodes a transfer body under the strict policy.
func DecodeTransfer(body []byte) (TransferRequest, *app.Error) {
	m, e := decodeObject(body, transferKeys, true)
	if e != nil {
		return TransferRequest{}, e
	}
	var r TransferRequest
	if r.FromWalletID, e = requiredString(m, "from_wallet_id"); e != nil {
		return TransferRequest{}, e
	}
	if r.ToWalletID, e = requiredString(m, "to_wallet_id"); e != nil {
		return TransferRequest{}, e
	}
	if r.Amount, e = requiredString(m, "amount"); e != nil {
		return TransferRequest{}, e
	}
	if r.Currency, e = requiredString(m, "currency"); e != nil {
		return TransferRequest{}, e
	}
	if r.Reference, e = optionalString(m, "reference"); e != nil {
		return TransferRequest{}, e
	}
	if r.Metadata, e = optionalMetadata(m); e != nil {
		return TransferRequest{}, e
	}
	return r, nil
}

// DecodeDeposit decodes a deposit body under the strict policy.
func DecodeDeposit(body []byte) (DepositRequest, *app.Error) {
	m, e := decodeObject(body, depositKeys, true)
	if e != nil {
		return DepositRequest{}, e
	}
	var r DepositRequest
	if r.Amount, e = requiredString(m, "amount"); e != nil {
		return DepositRequest{}, e
	}
	if r.Currency, e = requiredString(m, "currency"); e != nil {
		return DepositRequest{}, e
	}
	if r.Reference, e = optionalString(m, "reference"); e != nil {
		return DepositRequest{}, e
	}
	if r.Metadata, e = optionalMetadata(m); e != nil {
		return DepositRequest{}, e
	}
	return r, nil
}

// DecodeCreateWallet decodes POST /wallets; unknown members are ignored
// (forward compatible), duplicates and syntax errors are not.
func DecodeCreateWallet(body []byte) (CreateWalletRequest, *app.Error) {
	m, e := decodeObject(body, nil, false)
	if e != nil {
		return CreateWalletRequest{}, e
	}
	c, e := requiredString(m, "currency")
	if e != nil {
		return CreateWalletRequest{}, e
	}
	return CreateWalletRequest{Currency: c}, nil
}

// parseMoney applies the domain parser: UNSUPPORTED_CURRENCY, INVALID_AMOUNT
// or AMOUNT_LIMIT_EXCEEDED with the field name.
func parseMoney(amount, currency string) (domain.Money, *app.Error) {
	cur, err := domain.ParseCurrency(currency)
	if err != nil {
		return domain.Money{}, codeField(domain.CodeUnsupportedCurrency, "currency")
	}
	m, err := domain.ParseAmount(amount, cur)
	switch {
	case err == nil:
		return m, nil
	case errors.Is(err, domain.ErrAmountLimitExceeded):
		return domain.Money{}, codeField(domain.CodeAmountLimitExceeded, "amount")
	default:
		return domain.Money{}, codeField(domain.CodeInvalidAmount, "amount")
	}
}

func codeField(c domain.ErrorCode, field string) *app.Error {
	msg := app.Message(c)
	return &app.Error{Code: c, Message: msg, Fields: []app.FieldError{{Field: field, Code: c, Message: msg}}}
}
