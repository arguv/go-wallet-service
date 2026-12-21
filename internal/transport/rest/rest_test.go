package rest_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/testsupport/apptest"
	"github.com/arguv/go-wallet-service/internal/testsupport/contract"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	"github.com/arguv/go-wallet-service/internal/transport/rest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

var (
	specOnce sync.Once
	spec     *contract.Validator
)

// validator is shared by every test in the package so route coverage can be
// asserted over the whole suite (TestContractRouteCoverage runs last by name).
func validator(t *testing.T) *contract.Validator {
	specOnce.Do(func() { spec = contract.Load(t) })
	return spec
}

var fixtures atomic.Int32

func newFixture(t *testing.T, o apptest.Options) *apptest.Fixture {
	t.Helper()
	fixtures.Add(1)
	o.Contract = validator(t)
	return apptest.New(t, o)
}

func user(id string) map[string]string { return map[string]string{"X-User-Id": id} }

func with(h map[string]string, kv ...string) map[string]string {
	out := map[string]string{}
	for k, v := range h {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}

func createWallet(t *testing.T, f *apptest.Fixture, owner, cur string) rest.WalletJSON {
	t.Helper()
	r := f.Do(t, "POST", "/wallets", map[string]string{"currency": cur}, user(owner))
	if r.Status != http.StatusCreated {
		t.Fatalf("create wallet: %d %s", r.Status, r.Body)
	}
	var w rest.WalletJSON
	r.JSON(t, &w)
	return w
}

func fund(t *testing.T, f *apptest.Fixture, owner, walletID string, minor int64, cur domain.Currency) {
	t.Helper()
	a, _ := app.NewUserActor(owner)
	if _, err := f.Setup.Deposit(context.Background(), app.Call{Actor: a, RequestID: "setup", Channel: app.ChannelCLI},
		app.DepositCommand{IdempotencyKey: "fund-" + walletID, WalletID: domain.WalletID(walletID),
			Amount: domain.Money{AmountMinor: minor, Currency: cur}}); err != nil {
		t.Fatal(err)
	}
}

func wantProblem(t *testing.T, r apptest.Response, status int, code domain.ErrorCode) rest.Problem {
	t.Helper()
	if r.Status != status {
		t.Fatalf("status = %d, want %d: %s", r.Status, status, r.Body)
	}
	if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
		t.Fatalf("content type %q", ct)
	}
	p := r.Problem(t)
	if p.Code != string(code) || p.RequestID == "" || p.RequestID != r.Header.Get("X-Request-Id") {
		t.Fatalf("problem = %+v (header request id %q), want %s", p, r.Header.Get("X-Request-Id"), code)
	}
	return p
}

// auditCount counts audit rows for a request id with an outcome and code.
func auditCount(t *testing.T, f *apptest.Fixture, reqID, op, outcome string, code domain.ErrorCode) int64 {
	t.Helper()
	return f.Count(t, `SELECT count(*) FROM audit_logs WHERE request_id = $1 AND operation = $2 AND outcome = $3
		AND coalesce(error_code, '') = $4`, reqID, op, outcome, string(code))
}

// ---- happy paths for every route (contract-validated) ----

func TestWalletsDepositsTransfersAndReads(t *testing.T) {
	f := newFixture(t, apptest.Options{})
	alice := createWallet(t, f, "alice", "USD")
	bob := createWallet(t, f, "bob", "USD")
	if alice.Balance != "0.00" || alice.Status != "active" {
		t.Fatalf("new wallet = %+v", alice)
	}
	createWallet(t, f, "alice", "JPY")

	// duplicate currency ⇒ 409
	wantProblem(t, f.Do(t, "POST", "/wallets", map[string]string{"currency": "USD"}, user("alice")), 409, domain.CodeWalletAlreadyExists)
	// unsupported currency ⇒ 422 (validated by the use case, audited)
	wantProblem(t, f.Do(t, "POST", "/wallets", map[string]string{"currency": "GBP"}, user("alice")), 422, domain.CodeUnsupportedCurrency)

	// deposit (decimal string, fewer fraction digits allowed)
	r := f.Do(t, "POST", "/wallets/"+alice.ID+"/deposits", `{"amount":"100.5","currency":"USD","reference":"top-up","metadata":{"src":"test"}}`,
		with(user("alice"), "Idempotency-Key", `"dep-1"`))
	if r.Status != http.StatusCreated || r.Header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("deposit: %d %s", r.Status, r.Body)
	}
	var dep rest.DepositJSON
	r.JSON(t, &dep)
	if dep.Amount != "100.50" || dep.WalletID != alice.ID || dep.Reference != "top-up" || dep.Metadata["src"] != "test" {
		t.Fatalf("deposit = %+v", dep)
	}
	// replay: same status/body + Idempotent-Replayed (quoted and bare keys are the same key)
	r2 := f.Do(t, "POST", "/wallets/"+alice.ID+"/deposits", `{"amount":"100.50","currency":"USD","reference":"top-up","metadata":{"src":"test"}}`,
		with(user("alice"), "Idempotency-Key", "dep-1"))
	if r2.Status != http.StatusCreated || r2.Header.Get("Idempotent-Replayed") != "true" || string(r2.Body) != string(r.Body) {
		t.Fatalf("replay: %d %v %s", r2.Status, r2.Header, r2.Body)
	}
	// same key, different command ⇒ 422 REUSED
	wantProblem(t, f.Do(t, "POST", "/wallets/"+alice.ID+"/deposits", `{"amount":"1","currency":"USD"}`,
		with(user("alice"), "Idempotency-Key", "dep-1")), 422, domain.CodeIdempotencyKeyReused)

	// transfer
	body := map[string]any{"from_wallet_id": strings.ToLower(alice.ID), "to_wallet_id": bob.ID, "amount": "40.25", "currency": "USD"}
	r = f.Do(t, "POST", "/transfers", body, with(user("alice"), "Idempotency-Key", "tr-1"))
	if r.Status != http.StatusCreated {
		t.Fatalf("transfer: %d %s", r.Status, r.Body)
	}
	var tr rest.TransferJSON
	r.JSON(t, &tr)
	if tr.FromWalletID != alice.ID || tr.ToWalletID != bob.ID || tr.Amount != "40.25" || r.Header.Get("Location") != rest.Prefix+"/transfers/"+tr.ID {
		t.Fatalf("transfer = %+v location %q", tr, r.Header.Get("Location"))
	}
	r = f.Do(t, "POST", "/transfers", body, with(user("alice"), "Idempotency-Key", "tr-1"))
	if r.Status != http.StatusCreated || r.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("transfer replay: %d %v", r.Status, r.Header)
	}
	// stored rejection is replayed with the same problem
	over := map[string]any{"from_wallet_id": alice.ID, "to_wallet_id": bob.ID, "amount": "1000.00", "currency": "USD"}
	wantProblem(t, f.Do(t, "POST", "/transfers", over, with(user("alice"), "Idempotency-Key", "tr-2")), 422, domain.CodeInsufficientFunds)
	rr := f.Do(t, "POST", "/transfers", over, with(user("alice"), "Idempotency-Key", "tr-2"))
	wantProblem(t, rr, 422, domain.CodeInsufficientFunds)
	if rr.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatal("rejection replay must carry Idempotent-Replayed")
	}
	// bob cannot spend from alice's wallet: stored WALLET_NOT_FOUND (404)
	wantProblem(t, f.Do(t, "POST", "/transfers", body, with(user("bob"), "Idempotency-Key", "tr-x")), 404, domain.CodeWalletNotFound)

	// reads
	var w rest.WalletJSON
	r = f.Do(t, "GET", "/wallets/"+strings.ToLower(alice.ID), nil, user("alice"))
	r.JSON(t, &w)
	if r.Status != 200 || w.Balance != "60.25" {
		t.Fatalf("get wallet: %d %+v", r.Status, w)
	}
	wantProblem(t, f.Do(t, "GET", "/wallets/"+alice.ID, nil, user("bob")), 404, domain.CodeWalletNotFound)
	wantProblem(t, f.Do(t, "GET", "/wallets/not-a-ulid", nil, user("alice")), 404, domain.CodeWalletNotFound)
	wantProblem(t, f.Do(t, "GET", "/wallets/"+string(domain.SystemWalletID(domain.USD)), nil, user("alice")), 404, domain.CodeWalletNotFound)

	var list rest.WalletListJSON
	r = f.Do(t, "GET", "/wallets", nil, user("alice"))
	r.JSON(t, &list)
	if r.Status != 200 || len(list.Wallets) != 2 || list.Wallets[0].Currency != "JPY" || list.Wallets[1].Currency != "USD" {
		t.Fatalf("list: %d %+v", r.Status, list)
	}
	var none rest.WalletListJSON
	f.Do(t, "GET", "/wallets", nil, user("carol")).JSON(t, &none)
	if none.Wallets == nil || len(none.Wallets) != 0 {
		t.Fatalf("empty list must be [] not null: %+v", none)
	}

	var got rest.TransferJSON
	r = f.Do(t, "GET", "/transfers/"+tr.ID, nil, user("alice"))
	r.JSON(t, &got)
	if r.Status != 200 || got.ID != tr.ID || got.Amount != "40.25" {
		t.Fatalf("get transfer: %d %+v", r.Status, got)
	}
	var seen rest.TransferJSON
	r = f.Do(t, "GET", "/transfers/"+tr.ID, nil, user("bob")) // the recipient sees it too
	r.JSON(t, &seen)
	if r.Status != 200 || seen.ID != got.ID || seen.FromWalletID != got.FromWalletID || seen.ToWalletID != got.ToWalletID ||
		seen.Amount != got.Amount || seen.CreatedAt != got.CreatedAt {
		t.Fatalf("get transfer as recipient: %d %+v", r.Status, seen)
	}
	wantProblem(t, f.Do(t, "GET", "/transfers/"+tr.ID, nil, user("carol")), 404, domain.CodeTransactionNotFound)  // not a party
	wantProblem(t, f.Do(t, "GET", "/transfers/"+dep.ID, nil, user("alice")), 404, domain.CodeTransactionNotFound) // a deposit
	wantProblem(t, f.Do(t, "GET", "/transfers/zzz", nil, user("alice")), 404, domain.CodeTransactionNotFound)
}

func TestHistoryPaginationAndDashboard(t *testing.T) {
	f := newFixture(t, apptest.Options{})
	a := createWallet(t, f, "alice", "USD")
	b := createWallet(t, f, "bob", "USD")
	fund(t, f, "alice", a.ID, 10_000, domain.USD)
	for i := range 3 {
		r := f.Do(t, "POST", "/transfers", map[string]any{"from_wallet_id": a.ID, "to_wallet_id": b.ID, "amount": "1.00", "currency": "USD"},
			with(user("alice"), "Idempotency-Key", "h-"+strconv.Itoa(i)))
		if r.Status != 201 {
			t.Fatalf("transfer %d: %d %s", i, r.Status, r.Body)
		}
	}
	// 4 entries for alice: deposit + 3 debits; pages of 3 then 1
	var p1, p2 rest.HistoryJSON
	r := f.Do(t, "GET", "/wallets/"+a.ID+"/transactions?limit=3", nil, user("alice"))
	r.JSON(t, &p1)
	if r.Status != 200 || len(p1.Transactions) != 3 || p1.NextCursor == nil {
		t.Fatalf("page 1: %d %s", r.Status, r.Body)
	}
	first := p1.Transactions[0]
	if first.Direction != "debit" || first.Amount != "1.00" || first.BalanceAfter != "97.00" || first.CounterpartyWalletID == nil || *first.CounterpartyWalletID != b.ID {
		t.Fatalf("newest item = %+v", first)
	}
	r = f.Do(t, "GET", "/wallets/"+a.ID+"/transactions?limit=3&cursor="+*p1.NextCursor, nil, user("alice"))
	r.JSON(t, &p2)
	if r.Status != 200 || len(p2.Transactions) != 1 || p2.NextCursor != nil || p2.Transactions[0].Type != "deposit" ||
		p2.Transactions[0].CounterpartyWalletID != nil || p2.Transactions[0].Direction != "credit" {
		t.Fatalf("page 2: %d %s", r.Status, r.Body)
	}
	for _, q := range []string{"limit=0", "limit=101", "limit=abc", "limit=1&limit=2", "cursor=bogus", "cursor=a&cursor=b", "cursor=", "limit=3&cursor="} {
		wantProblem(t, f.Do(t, "GET", "/wallets/"+a.ID+"/transactions?"+q, nil, user("alice")), 422, domain.CodeValidationFailed)
	}
	wantProblem(t, f.Do(t, "GET", "/wallets/"+a.ID+"/transactions", nil, user("bob")), 404, domain.CodeWalletNotFound)

	// dashboard: all wallets, recent movements across them (default 10, 1–20)
	createWallet(t, f, "alice", "EUR")
	var d rest.DashboardJSON
	r = f.Do(t, "GET", "/dashboard", nil, user("alice"))
	r.JSON(t, &d)
	if r.Status != 200 || len(d.Wallets) != 2 || len(d.RecentTransactions) != 4 || d.RecentTransactions[0].Direction != "debit" {
		t.Fatalf("dashboard: %d %s", r.Status, r.Body)
	}
	f.Do(t, "GET", "/dashboard?recent_transactions_limit=2", nil, user("alice")).JSON(t, &d)
	if len(d.RecentTransactions) != 2 {
		t.Fatalf("limit 2: %+v", d)
	}
	for _, q := range []string{"0", "21", "-1", "x"} {
		p := wantProblem(t, f.Do(t, "GET", "/dashboard?recent_transactions_limit="+q, nil, user("alice")), 422, domain.CodeValidationFailed)
		if len(p.Errors) != 1 || p.Errors[0].Field != "recent_transactions_limit" {
			t.Fatalf("dashboard %s: %+v", q, p)
		}
	}
	var empty rest.DashboardJSON
	r = f.Do(t, "GET", "/dashboard", nil, user("nobody"))
	r.JSON(t, &empty)
	if r.Status != 200 || empty.Wallets == nil || empty.RecentTransactions == nil || len(empty.Wallets) != 0 {
		t.Fatalf("empty dashboard: %s", r.Body)
	}
}

// ---- health and readiness (R-API-1, R-SD-1) ----

type failingPing struct{}

func (failingPing) Ping(context.Context) error { return errors.New("down") }

func TestHealth(t *testing.T) {
	f := newFixture(t, apptest.Options{})
	r := f.Do(t, "GET", "/health/live", nil, nil)
	if r.Status != 200 || strings.TrimSpace(string(r.Body)) != `{"status":"ok"}` || r.Header.Get("X-Request-Id") == "" {
		t.Fatalf("live: %d %s", r.Status, r.Body)
	}
	for _, p := range []string{"/health/ready", "/health"} {
		r := f.Do(t, "GET", p, nil, nil)
		if r.Status != 200 || !strings.Contains(string(r.Body), `"database":"ok"`) {
			t.Fatalf("%s: %d %s", p, r.Status, r.Body)
		}
	}
	// draining ⇒ ready and the legacy alias answer 503 with checks; live stays 200
	f.Ready.MarkDraining()
	for _, p := range []string{"/health/ready", "/health"} {
		pr := wantProblem(t, f.Do(t, "GET", p, nil, nil), 503, domain.CodeServiceUnavailable)
		if pr.Checks["shutdown"] != "draining" || pr.Checks["database"] != "ok" {
			t.Fatalf("%s checks = %v", p, pr.Checks)
		}
	}
	if r := f.Do(t, "GET", "/health/live", nil, nil); r.Status != 200 {
		t.Fatalf("live while draining: %d", r.Status)
	}

	// database down ⇒ 503 with database=fail, Retry-After present
	g := newFixture(t, apptest.Options{Health: failingPing{}})
	r = g.Do(t, "GET", "/health/ready", nil, nil)
	pr := wantProblem(t, r, 503, domain.CodeServiceUnavailable)
	if pr.Checks["database"] != "fail" || pr.Checks["shutdown"] != "ok" || r.Header.Get("Retry-After") == "" {
		t.Fatalf("db down: %v %v", pr.Checks, r.Header)
	}
}

// ---- transport-level refusals (R-API-3/4, R-ID-5/6, R-A-1) ----

func TestRefusalsAreProblemsAndAudited(t *testing.T) {
	f := newFixture(t, apptest.Options{})
	a := createWallet(t, f, "alice", "USD")
	dep := "/wallets/" + a.ID + "/deposits"
	okBody := `{"amount":"1","currency":"USD"}`
	key := func(k string) map[string]string { return with(user("alice"), "Idempotency-Key", k) }

	cases := []struct {
		name    string
		method  string
		path    string
		body    any
		headers map[string]string
		status  int
		code    domain.ErrorCode
		op      string // audited operation ("" ⇒ not audited)
	}{
		{"no identity on POST", "POST", dep, okBody, map[string]string{"Idempotency-Key": "k1"}, 401, domain.CodeUnauthenticated, app.OpDeposit},
		{"system identity", "POST", "/transfers", okBody, with(key("k1"), "X-User-Id", "system"), 401, domain.CodeUnauthenticated, app.OpTransfer},
		{"no identity on create", "POST", "/wallets", `{"currency":"USD"}`, nil, 401, domain.CodeUnauthenticated, app.OpWalletCreate},
		{"no identity on GET (not audited)", "GET", "/wallets", nil, nil, 401, domain.CodeUnauthenticated, ""},
		{"text/plain", "POST", dep, okBody, with(key("k1"), "Content-Type", "text/plain"), 415, domain.CodeUnsupportedMediaType, app.OpDeposit},
		{"latin1 charset", "POST", "/transfers", okBody, with(key("k1"), "Content-Type", "application/json; charset=latin1"), 415, domain.CodeUnsupportedMediaType, app.OpTransfer},
		{"missing key", "POST", dep, okBody, user("alice"), 400, domain.CodeIdempotencyKeyMissing, app.OpDeposit},
		{"invalid key", "POST", dep, okBody, key(strings.Repeat("k", 65)), 400, domain.CodeIdempotencyKeyInvalid, app.OpDeposit},
		{"malformed JSON", "POST", dep, `{"amount":`, key("k2"), 400, domain.CodeMalformedJSON, app.OpDeposit},
		{"duplicate keys", "POST", dep, `{"amount":"1","amount":"2","currency":"USD"}`, key("k3"), 400, domain.CodeMalformedJSON, app.OpDeposit},
		{"number amount", "POST", dep, `{"amount":1,"currency":"USD"}`, key("k4"), 422, domain.CodeValidationFailed, app.OpDeposit},
		{"unknown member", "POST", "/transfers", `{"amount":"1","currency":"USD","x":1}`, key("k5"), 422, domain.CodeValidationFailed, app.OpTransfer},
		{"wrong precision", "POST", dep, `{"amount":"1.005","currency":"USD"}`, key("k6"), 422, domain.CodeInvalidAmount, app.OpDeposit},
		{"over the limit", "POST", dep, `{"amount":"1000000.01","currency":"USD"}`, key("k7"), 422, domain.CodeAmountLimitExceeded, app.OpDeposit},
		{"unsupported currency", "POST", dep, `{"amount":"1","currency":"XXX"}`, key("k8"), 422, domain.CodeUnsupportedCurrency, app.OpDeposit},
		{"currency mismatch (stored)", "POST", dep, `{"amount":"1","currency":"EUR"}`, key("k9"), 422, domain.CodeCurrencyMismatch, app.OpDeposit},
		{"same wallet transfer", "POST", "/transfers", `{"from_wallet_id":"` + a.ID + `","to_wallet_id":"` + a.ID + `","amount":"1","currency":"USD"}`, key("k10"), 422, domain.CodeSameWalletTransfer, app.OpTransfer},
		{"deposit to invalid path id", "POST", "/wallets/nope/deposits", okBody, key("k11"), 404, domain.CodeWalletNotFound, app.OpDeposit},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rid := "rid-" + strings.Map(func(r rune) rune {
				if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
					return r
				}
				return '-'
			}, c.name)
			if len(rid) > 64 {
				rid = rid[:64]
			}
			h := with(c.headers, "X-Request-Id", rid)
			r := f.Do(t, c.method, c.path, c.body, h)
			wantProblem(t, r, c.status, c.code)
			if r.Header.Get("X-Request-Id") != rid {
				t.Fatalf("request id not echoed: %q", r.Header.Get("X-Request-Id"))
			}
			if c.op == "" {
				if n := f.Count(t, "SELECT count(*) FROM audit_logs WHERE request_id = $1", rid); n != 0 {
					t.Fatalf("reads must not be audited: %d rows", n)
				}
				return
			}
			outcome := app.AuditRefused
			if c.code == domain.CodeCurrencyMismatch {
				outcome = app.AuditRejected
			}
			if n := auditCount(t, f, rid, c.op, outcome, c.code); n != 1 {
				t.Fatalf("audit rows = %d, want 1 (%s/%s/%s)", n, c.op, outcome, c.code)
			}
		})
	}
	// unauthenticated refusals store no actor scope
	if n := f.Count(t, "SELECT count(*) FROM audit_logs WHERE error_code = 'UNAUTHENTICATED' AND actor_scope IS NOT NULL"); n != 0 {
		t.Fatalf("401 audit rows with actor scope: %d", n)
	}
	// nothing above moved money
	if n := f.Count(t, "SELECT count(*) FROM transactions"); n != 0 {
		t.Fatalf("transactions = %d", n)
	}
}

// R-API-4: 64 KiB cap enforced before the handler, by actual status, with a
// request id and an audit row; both a declared Content-Length and a chunked body.
func TestBodyLimit(t *testing.T) {
	f := newFixture(t, apptest.Options{})
	a := createWallet(t, f, "alice", "USD")
	pad := strings.Repeat("x", rest.MaxBodyBytes)
	big := `{"amount":"1","currency":"USD","reference":"` + pad + `"}`
	r := f.Do(t, "POST", "/wallets/"+a.ID+"/deposits", big, with(user("alice"), "Idempotency-Key", "big-1", "X-Request-Id", "rid-413"))
	wantProblem(t, r, 413, domain.CodePayloadTooLarge)
	if n := auditCount(t, f, "rid-413", app.OpDeposit, app.AuditRefused, domain.CodePayloadTooLarge); n != 1 {
		t.Fatalf("413 audit rows = %d", n)
	}
	// chunked (no Content-Length): refused while reading through MaxBytesReader
	req, _ := http.NewRequestWithContext(context.Background(), "POST", f.HTTP.URL+rest.Prefix+"/transfers", &chunkReader{s: big})
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User-Id", "alice")
	req.Header.Set("Idempotency-Key", "big-2")
	req.Header.Set("X-Request-Id", "rid-413-chunked")
	res, err := f.HTTP.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != 413 || res.Request.ContentLength > 0 {
		t.Fatalf("chunked: %d (content-length %d)", res.StatusCode, res.Request.ContentLength)
	}
	if n := auditCount(t, f, "rid-413-chunked", app.OpTransfer, app.AuditRefused, domain.CodePayloadTooLarge); n != 1 {
		t.Fatalf("chunked 413 audit rows = %d", n)
	}
	// exactly at the cap is still read (and then refused only on content)
	atCap := `{"amount":"1","currency":"USD","reference":"` + strings.Repeat("x", rest.MaxBodyBytes-len(`{"amount":"1","currency":"USD","reference":""}`)) + `"}`
	if len(atCap) != rest.MaxBodyBytes {
		t.Fatalf("len = %d", len(atCap))
	}
	wantProblem(t, f.Do(t, "POST", "/wallets/"+a.ID+"/deposits", atCap, with(user("alice"), "Idempotency-Key", "cap")), 422, domain.CodeValidationFailed)
}

type chunkReader struct {
	s   string
	off int
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if c.off >= len(c.s) {
		return 0, io.EOF
	}
	n := copy(p, c.s[c.off:min(len(c.s), c.off+4096)])
	c.off += n
	return n, nil
}

func TestRoutingRequestIDAndHeaders(t *testing.T) {
	f := newFixture(t, apptest.Options{})
	// unknown route ⇒ 404 ROUTE_NOT_FOUND problem
	wantProblem(t, f.Do(t, "GET", "/nope", nil, user("alice")), 404, domain.CodeRouteNotFound)
	wantProblem(t, f.Do(t, "GET", "/wallets/a/b/c", nil, user("alice")), 404, domain.CodeRouteNotFound)
	// wrong method ⇒ 405 METHOD_NOT_ALLOWED with Allow (not audited)
	r := f.Do(t, "DELETE", "/wallets", nil, with(user("alice"), "X-Request-Id", "rid-405"))
	wantProblem(t, r, 405, domain.CodeMethodNotAllowed)
	if r.Header.Get("Allow") != "GET, POST" {
		t.Fatalf("Allow = %q", r.Header.Get("Allow"))
	}
	r = f.Do(t, "PUT", "/transfers", nil, user("alice"))
	wantProblem(t, r, 405, domain.CodeMethodNotAllowed)
	if r.Header.Get("Allow") != "POST" {
		t.Fatalf("Allow = %q", r.Header.Get("Allow"))
	}
	if n := f.Count(t, "SELECT count(*) FROM audit_logs WHERE request_id = 'rid-405'"); n != 0 {
		t.Fatalf("405 audited: %d", n)
	}
	// request id: accepted when well-formed, otherwise generated (ULID)
	if got := f.Do(t, "GET", "/health/live", nil, map[string]string{"X-Request-Id": "abc.DEF:1-2_3"}).Header.Get("X-Request-Id"); got != "abc.DEF:1-2_3" {
		t.Fatalf("accepted id = %q", got)
	}
	for _, bad := range []string{"has space", strings.Repeat("a", 65), "semi;colon"} {
		got := f.Do(t, "GET", "/health/live", nil, map[string]string{"X-Request-Id": bad}).Header.Get("X-Request-Id")
		if _, ok := domain.ParseID(got); !ok {
			t.Fatalf("%q: generated id %q is not a ULID", bad, got)
		}
	}
	// secure headers on every response
	r = f.Do(t, "GET", "/nope", nil, nil)
	if r.Header.Get("X-Content-Type-Options") != "nosniff" || r.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("secure headers: %v", r.Header)
	}
	// non-UTF-8 path segment ⇒ unknown id (404), never a 500
	wantProblem(t, f.Do(t, "GET", "/wallets/%FF%FE", nil, user("alice")), 404, domain.CodeWalletNotFound)
	// invalid UTF-8 X-User-Id is absent ⇒ 401
	req, _ := http.NewRequestWithContext(context.Background(), "GET", f.HTTP.URL+rest.Prefix+"/wallets", nil)
	req.Header["X-User-Id"] = []string{"al\xffice"}
	res, err := f.HTTP.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != 401 {
		t.Fatalf("invalid utf-8 identity: %d", res.StatusCode)
	}
}

// R-API-4: a panic is recovered into a safe 500 problem and audited as failed.
func TestPanicRecovery(t *testing.T) {
	f := newFixture(t, apptest.Options{Hooks: hookFunc(func(_ context.Context, s app.Step) error {
		if s == app.StepAfterClaim {
			panic("boom: secret internals")
		}
		return nil
	})})
	a := createWallet(t, f, "alice", "USD")
	r := f.Do(t, "POST", "/wallets/"+a.ID+"/deposits", `{"amount":"1","currency":"USD"}`,
		with(user("alice"), "Idempotency-Key", "p-1", "X-Request-Id", "rid-panic"))
	p := wantProblem(t, r, 500, domain.CodeInternal)
	if strings.Contains(string(r.Body), "secret") || p.Detail != app.Message(domain.CodeInternal) {
		t.Fatalf("leaked: %s", r.Body)
	}
	if n := auditCount(t, f, "rid-panic", app.OpDeposit, app.AuditFailed, domain.CodeInternal); n != 1 {
		t.Fatalf("panic audit rows = %d", n)
	}
	// the server keeps serving
	if r := f.Do(t, "GET", "/health/live", nil, nil); r.Status != 200 {
		t.Fatalf("after panic: %d", r.Status)
	}
}

type hookFunc func(ctx context.Context, s app.Step) error

func (h hookFunc) Step(ctx context.Context, s app.Step) error { return h(ctx, s) }

// R-RL-6: 429 with Retry-After after the burst; reads unaffected; Redis down
// ⇒ 503 RATE_LIMITER_UNAVAILABLE (fail closed) with Retry-After; refusals audited.
func TestRateLimitOverREST(t *testing.T) {
	f := newFixture(t, apptest.Options{})
	a := createWallet(t, f, "alice", "USD")
	b := createWallet(t, f, "bob", "USD")
	fund(t, f, "alice", a.ID, 100_000, domain.USD)
	body := func(i int) map[string]any {
		return map[string]any{"from_wallet_id": a.ID, "to_wallet_id": b.ID, "amount": "0.0" + strconv.Itoa(1+i%9), "currency": "USD"}
	}
	for i := range 5 {
		if r := f.Do(t, "POST", "/transfers", body(i), with(user("alice"), "Idempotency-Key", "rl-"+strconv.Itoa(i))); r.Status != 201 {
			t.Fatalf("burst %d: %d %s", i, r.Status, r.Body)
		}
	}
	r := f.Do(t, "POST", "/transfers", body(5), with(user("alice"), "Idempotency-Key", "rl-f", "X-Request-Id", "rid-429"))
	wantProblem(t, r, 429, domain.CodeRateLimited)
	if r.Header.Get("Retry-After") == "" {
		t.Fatal("429 without Retry-After")
	}
	if n := auditCount(t, f, "rid-429", app.OpTransfer, app.AuditRefused, domain.CodeRateLimited); n != 1 {
		t.Fatalf("429 audit rows = %d", n)
	}
	// replay of an earlier key still works (no allowance needed)
	if r := f.Do(t, "POST", "/transfers", body(0), with(user("alice"), "Idempotency-Key", "rl-0")); r.Status != 201 || r.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay under limit: %d", r.Status)
	}
	f.Redis.Stop()
	r = f.Do(t, "POST", "/wallets/"+b.ID+"/deposits", `{"amount":"1","currency":"USD"}`, with(user("bob"), "Idempotency-Key", "down-1"))
	wantProblem(t, r, 503, domain.CodeRateLimiterUnavailable)
	if r.Header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q", r.Header.Get("Retry-After"))
	}
	if r := f.Do(t, "GET", "/wallets/"+a.ID, nil, user("alice")); r.Status != 200 {
		t.Fatalf("reads must not touch the limiter: %d", r.Status)
	}
}

// R-API-5: every operation in openapi.yaml was exercised by this package's
// suite (the contract wrapper validated each response). Named to run last.
func TestZZContractRouteCoverage(t *testing.T) {
	if fixtures.Load() < 7 {
		t.Skip("route coverage needs the whole package suite (run without -run)")
	}
	v := validator(t)
	if missing := v.Missing(); len(missing) != 0 {
		sort.Strings(missing)
		t.Fatalf("operations never exercised: %v", missing)
	}
}

// The contract validator is not a rubber stamp: it rejects a response that
// breaks the schema, an undocumented status and a missing required header.
func TestContractValidatorRejectsViolations(t *testing.T) {
	v := validator(t)
	req, _ := http.NewRequestWithContext(context.Background(), "GET", "http://x"+rest.Prefix+"/health/live", nil)
	okHdr := http.Header{"Content-Type": {"application/json"}, "X-Request-Id": {"r1"}}
	if err := v.Check(context.Background(), req, nil, 200, okHdr, []byte(`{"status":"ok"}`)); err != nil {
		t.Fatalf("valid exchange refused: %v", err)
	}
	if err := v.Check(context.Background(), req, nil, 200, okHdr, []byte(`{"status":"ok","extra":1}`)); err == nil {
		t.Fatal("additional property accepted")
	}
	if err := v.Check(context.Background(), req, nil, 418, okHdr, []byte(`{}`)); err == nil {
		t.Fatal("undocumented status accepted")
	}
	if err := v.Check(context.Background(), req, nil, 200, http.Header{"Content-Type": {"application/json"}}, []byte(`{"status":"ok"}`)); err == nil {
		t.Fatal("missing X-Request-Id accepted")
	}
	wreq, _ := http.NewRequestWithContext(context.Background(), "GET", "http://x"+rest.Prefix+"/wallets/01J0SEEDA00000000000000840", nil)
	wreq.Header.Set("X-User-Id", "alice")
	bad := `{"id":"01J0SEEDA00000000000000840","currency":"USD","balance":"10.5","status":"active","created_at":"2026-01-01T00:00:00Z"}`
	if err := v.Check(context.Background(), wreq, nil, 200, okHdr, []byte(bad)); err == nil {
		t.Fatal("balance with wrong scale accepted")
	}
}

// brokenBody returns some bytes, then fails like a connection that dropped.
type brokenBody struct{ sent bool }

func (b *brokenBody) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true
		return copy(p, `{"from_wallet_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","to_wa`), nil
	}
	return 0, io.ErrUnexpectedEOF
}

// A body read that breaks is REQUEST_CANCELLED (audited as failed), not the
// client's MALFORMED_JSON: the truncated bytes never reach the decoder.
func TestBrokenBodyReadIsCancelled(t *testing.T) {
	var raw http.Handler
	f := newFixture(t, apptest.Options{Wrap: func(h http.Handler) http.Handler { raw = h; return h }})
	req := httptest.NewRequestWithContext(context.Background(), "POST", "http://127.0.0.1"+rest.Prefix+"/transfers", &brokenBody{})
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User-Id", "alice")
	req.Header.Set("Idempotency-Key", "broken-1")
	req.Header.Set("X-Request-Id", "broken-body-req")
	rec := httptest.NewRecorder()
	raw.ServeHTTP(rec, req)
	if rec.Code != rest.StatusClientClosedRequest || !strings.Contains(rec.Body.String(), string(domain.CodeRequestCancelled)) {
		t.Fatalf("broken body: %d %s", rec.Code, rec.Body)
	}
	if n := auditCount(t, f, "broken-body-req", "transfer", "failed", domain.CodeRequestCancelled); n != 1 {
		t.Fatalf("audit rows = %d, want 1 failed/REQUEST_CANCELLED", n)
	}
	if n := f.Count(t, "SELECT count(*) FROM audit_logs WHERE request_id = 'broken-body-req' AND error_code = 'MALFORMED_JSON'"); n != 0 {
		t.Fatal("broken read reported as MALFORMED_JSON")
	}
}
