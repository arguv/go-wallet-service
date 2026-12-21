package rest

import (
	"net/http"
	"unicode/utf8"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// headerValue returns the single value of a header. Values that are not
// valid UTF-8 are treated as absent (architecture §10.2). n is the number of
// valid values present.
func headerValue(h http.Header, name string) (v string, n int) {
	for _, s := range h.Values(name) {
		if !utf8.ValidString(s) {
			continue
		}
		v = s
		n++
	}
	return v, n
}

// ParseIdempotencyKey applies architecture §10.5: exactly one value; one pair
// of surrounding double quotes is stripped (RFC 8941 sf-string, no escapes);
// the result must be 1–64 chars of [\x21\x23-\x7E].
func ParseIdempotencyKey(h http.Header) (string, domain.ErrorCode) {
	v, n := headerValue(h, "Idempotency-Key")
	switch {
	case n == 0 || (n == 1 && v == ""):
		return "", domain.CodeIdempotencyKeyMissing
	case n > 1:
		return "", domain.CodeIdempotencyKeyInvalid
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		v = v[1 : len(v)-1]
	}
	if !app.ValidIdempotencyKey(v) {
		return "", domain.CodeIdempotencyKeyInvalid
	}
	return v, ""
}
