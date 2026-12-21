// Package contract validates REST traffic against openapi.yaml with
// kin-openapi (architecture §16.5). Test-only: never imported by production
// packages (depguard, deps_test).
package contract

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
	"github.com/getkin/kin-openapi/routers/gorillamux"

	"github.com/arguv/go-wallet-service/internal/testsupport/workroot"
)

// Validator holds the loaded spec and the operations exercised so far.
type Validator struct {
	doc    *openapi3.T
	router routers.Router
	mu     sync.Mutex
	seen   map[string]map[int]bool // operationId → statuses
}

// Load reads and validates <work root>/openapi.yaml. The server list is
// replaced by the relative "/api/v1" so requests to any test host match.
func Load(t testing.TB) *Validator {
	t.Helper()
	spec := filepath.Join(workroot.MustFind(), "openapi.yaml")
	doc, err := openapi3.NewLoader().LoadFromFile(spec)
	if err != nil {
		t.Fatalf("contract: load %s: %v", spec, err)
	}
	if err := doc.Validate(context.Background()); err != nil {
		t.Fatalf("contract: invalid spec: %v", err)
	}
	doc.Servers = openapi3.Servers{{URL: "/api/v1"}}
	r, err := gorillamux.NewRouter(doc)
	if err != nil {
		t.Fatalf("contract: router: %v", err)
	}
	return &Validator{doc: doc, router: r, seen: map[string]map[int]bool{}}
}

// Operations lists every operationId in the spec.
func (v *Validator) Operations() []string {
	var ops []string
	for _, p := range v.doc.Paths.Map() {
		for _, op := range p.Operations() {
			ops = append(ops, op.OperationID)
		}
	}
	sort.Strings(ops)
	return ops
}

// Seen reports the statuses observed for an operation.
func (v *Validator) Seen(op string) map[int]bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := map[int]bool{}
	for s := range v.seen[op] {
		out[s] = true
	}
	return out
}

// Documented lists the response statuses the spec declares for an operation
// (numeric codes only; "default" is ignored), sorted ascending.
func (v *Validator) Documented(op string) []int {
	var out []int
	for _, p := range v.doc.Paths.Map() {
		for _, o := range p.Operations() {
			if o.OperationID != op || o.Responses == nil {
				continue
			}
			for code := range o.Responses.Map() {
				if n, err := strconv.Atoi(code); err == nil {
					out = append(out, n)
				}
			}
		}
	}
	sort.Ints(out)
	return out
}

// Missing lists operations never exercised.
func (v *Validator) Missing() []string {
	var out []string
	for _, op := range v.Operations() {
		if len(v.Seen(op)) == 0 {
			out = append(out, op)
		}
	}
	return out
}

// Wrap validates every response produced by h (and every request h accepted,
// status < 400) against the spec, failing t on any mismatch. Requests that
// match no operation must be answered with a 404/405/421 problem document.
func (v *Validator) Wrap(t testing.TB, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		res := rec.Result()
		for k, vals := range res.Header {
			w.Header()[k] = vals
		}
		w.WriteHeader(res.StatusCode)
		_, _ = w.Write(rec.Body.Bytes())

		// A client that disconnected never receives the response (REQUEST_CANCELLED
		// is written as 499 for logs/audit only, architecture §21), so there is no
		// exchange to validate against the contract.
		if r.Context().Err() != nil {
			return
		}
		if err := v.Check(r.Context(), r, body, res.StatusCode, res.Header, rec.Body.Bytes()); err != nil {
			t.Errorf("contract: %s %s → %d: %v", r.Method, r.URL.RequestURI(), res.StatusCode, err)
		}
	})
}

// Check validates one exchange (exported so tests can prove the validator rejects bad traffic).
func (v *Validator) Check(ctx context.Context, r *http.Request, body []byte, status int, hdr http.Header, resBody []byte) error {
	req := r.Clone(ctx)
	req.Body = io.NopCloser(bytes.NewReader(body))
	route, params, err := v.router.FindRoute(req)
	if err != nil {
		// 421: the loopback Host guard (SEC-1) runs before routing
		if status != http.StatusNotFound && status != http.StatusMethodNotAllowed && status != http.StatusMisdirectedRequest {
			return errors.New("no operation matches and the status is not 404/405/421")
		}
		if !strings.HasPrefix(hdr.Get("Content-Type"), "application/problem+json") || hdr.Get("X-Request-Id") == "" {
			return errors.New("unmatched route not answered with a problem document and X-Request-Id")
		}
		if status == http.StatusMethodNotAllowed && hdr.Get("Allow") == "" {
			return errors.New("405 without Allow")
		}
		return nil
	}
	v.mu.Lock()
	if v.seen[route.Operation.OperationID] == nil {
		v.seen[route.Operation.OperationID] = map[int]bool{}
	}
	v.seen[route.Operation.OperationID][status] = true
	v.mu.Unlock()

	opts := &openapi3filter.Options{IncludeResponseStatus: true, MultiError: true,
		AuthenticationFunc: openapi3filter.NoopAuthenticationFunc}
	in := &openapi3filter.RequestValidationInput{Request: req, PathParams: params, Route: route, Options: opts}
	var errs []error
	if status < 400 {
		if err := openapi3filter.ValidateRequest(ctx, in); err != nil {
			errs = append(errs, err)
		}
	}
	out := &openapi3filter.ResponseValidationInput{RequestValidationInput: in, Status: status, Header: hdr, Options: opts}
	out.SetBodyBytes(resBody)
	if err := openapi3filter.ValidateResponse(ctx, out); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
