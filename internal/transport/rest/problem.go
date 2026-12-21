package rest

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// Problem is an application/problem+json document (architecture §10.3).
// Detail is always safe text; internal error text never appears.
type Problem struct {
	Type      string            `json:"type"`
	Title     string            `json:"title"`
	Status    int               `json:"status"`
	Code      string            `json:"code"`
	Detail    string            `json:"detail,omitempty"`
	RequestID string            `json:"request_id"`
	Errors    []ProblemField    `json:"errors,omitempty"`
	Checks    map[string]string `json:"checks,omitempty"`
}

// ProblemField is one validation error.
type ProblemField struct {
	Field   string `json:"field"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func newProblem(code domain.ErrorCode, detail, requestID string) Problem {
	if detail == "" {
		detail = app.Message(code)
	}
	return Problem{Type: "urn:wallet:error:" + string(code), Title: title(code), Status: HTTPStatus(code),
		Code: string(code), Detail: detail, RequestID: requestID}
}

// retryAfterSeconds renders Retry-After as integer seconds, at least 1.
func retryAfterSeconds(d time.Duration) string {
	s := int64((d + time.Second - 1) / time.Second)
	if s < 1 {
		s = 1
	}
	return strconv.FormatInt(s, 10)
}

// needsRetryAfter reports the codes that always carry Retry-After (429/503).
func needsRetryAfter(c domain.ErrorCode) bool {
	switch HTTPStatus(c) {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return true
	}
	return false
}

func writeProblem(w http.ResponseWriter, p Problem, retryAfter time.Duration) {
	if needsRetryAfter(domain.ErrorCode(p.Code)) {
		w.Header().Set("Retry-After", retryAfterSeconds(retryAfter))
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	_ = json.NewEncoder(w).Encode(p)
}

// problemFromError converts any error into a problem; non-application errors
// become INTERNAL with the default safe text.
func problemFromError(err error, requestID string) (Problem, time.Duration, bool) {
	var e *app.Error
	if !errors.As(err, &e) {
		return newProblem(domain.CodeInternal, "", requestID), 0, false
	}
	p := newProblem(e.Code, e.Message, requestID)
	for _, f := range e.Fields {
		p.Errors = append(p.Errors, ProblemField{Field: f.Field, Code: string(f.Code), Message: f.Message})
	}
	return p, e.RetryAfter, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
