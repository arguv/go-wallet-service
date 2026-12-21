package integration

// Phase-7 cross-layer tests through the real transports (apptest fixture:
// contract-validated REST over httptest, gRPC over bufconn): concurrency on
// one key over HTTP, client disconnect at each executor step, cross-protocol
// consistency, and a database that is really unreachable (R-API-1/4,
// R-ID-1/2/6, R-DB-7, R-T-2, R-G-1/2, R-A-1, R-RL-7).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
	"github.com/arguv/go-wallet-service/internal/testsupport/apptest"
	"github.com/arguv/go-wallet-service/internal/transport/rest"
)

// httpResult is a goroutine-safe REST exchange (apptest.Fixture.Do calls
// t.Fatal and must stay on the test goroutine).
type httpResult struct {
	status int
	header http.Header
	body   []byte
	err    error
}

func send(ctx context.Context, f *apptest.Fixture, method, path, body string, hdr map[string]string) httpResult {
	var rd io.Reader
	if body != "" {
		rd = bytes.NewReader([]byte(body))
	}
	req, err := http.NewRequestWithContext(ctx, method, f.HTTP.URL+rest.Prefix+path, rd)
	if err != nil {
		return httpResult{err: err}
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		if k == "Host" { // net/http sends req.Host, never Header["Host"]
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	res, err := f.HTTP.Client().Do(req)
	if err != nil {
		return httpResult{err: err}
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	return httpResult{status: res.StatusCode, header: res.Header, body: b, err: err}
}

func setupWallet(t *testing.T, f *apptest.Fixture, owner string, cur domain.Currency, fund int64) domain.WalletID {
	t.Helper()
	a, err := app.NewUserActor(owner)
	if err != nil {
		t.Fatal(err)
	}
	c := app.Call{Actor: a, RequestID: "setup", Channel: app.ChannelCLI}
	w, err := f.Setup.CreateWallet(context.Background(), c, app.CreateWalletCommand{Currency: cur})
	if err != nil {
		t.Fatal(err)
	}
	if fund > 0 {
		if _, err := f.Setup.Deposit(context.Background(), c, app.DepositCommand{IdempotencyKey: "fund-" + string(w.ID), WalletID: w.ID,
			Amount: domain.Money{AmountMinor: fund, Currency: cur}}); err != nil {
			t.Fatal(err)
		}
	}
	return w.ID
}

func walletBalance(t *testing.T, f *apptest.Fixture, id domain.WalletID) int64 {
	t.Helper()
	return f.Count(t, "SELECT balance_minor FROM wallets WHERE id = $1", string(id))
}

// R-ID-1/R-ID-6 over HTTP: 20 concurrent POST /transfers with one key ⇒
// exactly one fresh 201; the rest are 201 replays (Idempotent-Replayed: true,
// identical body) or 409 IDEMPOTENCY_KEY_IN_PROGRESS (at least one, because the
// winner is held inside its transaction); one transaction.
func TestSameKeyConcurrentOverREST(t *testing.T) {
	// The winner is held inside its money transaction until another request
	// has seen it in progress (a 409), so the overlap does not depend on how
	// fast the host starts the other requests (REV-3). The 10 s cap only
	// protects against a hang; it stays below the 20 s idle-in-transaction
	// timeout.
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWinner := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseWinner()
	f := apptest.New(t, apptest.Options{Limiter: ratelimit.Unlimited{}, Hooks: hookFunc(func(ctx context.Context, st app.Step) error {
		if st != app.StepAfterEntries {
			return nil
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
			return errors.New("test: winner never released (no request saw it in progress)")
		}
	})})
	a := setupWallet(t, f, "alice", domain.USD, 10_000)
	b := setupWallet(t, f, "bob", domain.USD, 0)
	body := fmt.Sprintf(`{"from_wallet_id":%q,"to_wallet_id":%q,"amount":"12.34","currency":"USD"}`, a, b)
	const n = 20
	out := make(chan httpResult, n)
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out <- send(context.Background(), f, "POST", "/transfers", body, map[string]string{"X-User-Id": "alice", "Idempotency-Key": "same"})
		}()
	}
	fresh, replays, inProgress := 0, 0, 0
	var firstBody string
	for range n {
		r := <-out
		if r.status == 409 {
			releaseWinner() // the overlap is proven; let the winner commit
		}
		if r.err != nil {
			t.Fatal(r.err)
		}
		switch {
		case r.status == 201 && r.header.Get("Idempotent-Replayed") == "":
			fresh++
		case r.status == 201:
			replays++
		case r.status == 409:
			var p rest.Problem
			if err := json.Unmarshal(r.body, &p); err != nil || p.Code != string(domain.CodeIdempotencyKeyInProgress) {
				t.Fatalf("409 body %s", r.body)
			}
			inProgress++
			continue
		default:
			t.Fatalf("unexpected %d %s", r.status, r.body)
		}
		if firstBody == "" {
			firstBody = string(r.body)
		} else if string(r.body) != firstBody {
			t.Fatalf("201 bodies differ:\n%s\n%s", firstBody, r.body)
		}
	}
	wg.Wait()
	t.Logf("fresh %d, replays %d, in progress %d", fresh, replays, inProgress)
	if fresh != 1 || inProgress == 0 || fresh+replays+inProgress != n {
		t.Fatalf("fresh %d replays %d in-progress %d", fresh, replays, inProgress)
	}
	if walletBalance(t, f, b) != 1_234 || f.Count(t, "SELECT count(*) FROM transactions WHERE type = 'transfer'") != 1 {
		t.Fatal("not exactly one execution")
	}
	// one audit row per request: 1 succeeded + replays + refusals
	if got := f.Count(t, "SELECT count(*) FROM audit_logs WHERE operation = 'transfer' AND idempotency_key = 'same'"); got != n {
		t.Fatalf("audit rows %d, want %d", got, n)
	}
}

// R-T-2 / R-DB-7: the HTTP client disconnects while the command is blocked at
// each executor step (after the claim, after the limiter, inside the money
// transaction after the entries). Nothing commits, the claim is released, a
// REQUEST_CANCELLED row is audited, and a retry with the same key executes
// exactly once.
func TestClientDisconnectAtEachStepOverHTTP(t *testing.T) {
	for _, st := range []app.Step{app.StepAfterClaim, app.StepAfterRateLimit, app.StepAfterEntries} {
		t.Run(string(st), func(t *testing.T) {
			entered := make(chan struct{})
			var once sync.Once
			f := apptest.New(t, apptest.Options{Limiter: ratelimit.Unlimited{}, Hooks: hookFunc(func(ctx context.Context, got app.Step) error {
				if got != st {
					return nil
				}
				first := false
				once.Do(func() { first = true })
				if !first {
					return nil
				}
				close(entered)
				<-ctx.Done() // the client is gone ⇒ the request context ends
				return ctx.Err()
			})})
			a := setupWallet(t, f, "alice", domain.USD, 1_000)
			b := setupWallet(t, f, "bob", domain.USD, 0)
			body := fmt.Sprintf(`{"from_wallet_id":%q,"to_wallet_id":%q,"amount":"1.00","currency":"USD"}`, a, b)
			hdr := map[string]string{"X-User-Id": "alice", "Idempotency-Key": "dc", "X-Request-Id": "rid-dc"}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan httpResult, 1)
			go func() { done <- send(ctx, f, "POST", "/transfers", body, hdr) }()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("hook not reached")
			}
			cancel()
			if r := <-done; !errors.Is(r.err, context.Canceled) {
				t.Fatalf("client: %+v", r)
			}
			// the server notices the disconnect asynchronously: wait for the audit row
			deadline := time.Now().Add(10 * time.Second)
			for f.Count(t, "SELECT count(*) FROM audit_logs WHERE request_id = 'rid-dc' AND outcome = 'failed' AND error_code = 'REQUEST_CANCELLED'") != 1 {
				if time.Now().After(deadline) {
					t.Fatal("no REQUEST_CANCELLED audit row")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if n := f.Count(t, "SELECT count(*) FROM idempotency_records WHERE idempotency_key = 'dc'"); n != 0 {
				t.Fatalf("claim not released: %d", n)
			}
			if walletBalance(t, f, a) != 1_000 || f.Count(t, "SELECT count(*) FROM transactions WHERE type = 'transfer'") != 0 {
				t.Fatal("money moved for a cancelled request")
			}
			r := send(context.Background(), f, "POST", "/transfers", body, map[string]string{"X-User-Id": "alice", "Idempotency-Key": "dc"})
			if r.err != nil || r.status != 201 || r.header.Get("Idempotent-Replayed") != "" {
				t.Fatalf("retry: %+v %s", r, r.body)
			}
			if walletBalance(t, f, a) != 900 || walletBalance(t, f, b) != 100 {
				t.Fatal("retry not executed exactly once")
			}
		})
	}
}

// R-G-1/2, R-ID-2, R-API-1: REST and gRPC see one ledger. A REST user's
// transfers and deposits are visible through gRPC GetBalance/GetTransaction
// and vice versa; the same Idempotency-Key used by a user (REST) and a
// service (gRPC) belongs to two scopes and executes twice by design (dev
// identity: REST actors are users, gRPC actors are services); a gRPC retry
// replays with the same transaction id.
func TestCrossProtocolConsistency(t *testing.T) {
	f := apptest.New(t, apptest.Options{Limiter: ratelimit.Unlimited{}})
	a := setupWallet(t, f, "alice", domain.USD, 50_000)
	b := setupWallet(t, f, "bob", domain.USD, 0)
	user := map[string]string{"X-User-Id": "alice", "Idempotency-Key": "k-1"}
	r := send(context.Background(), f, "POST", "/transfers",
		fmt.Sprintf(`{"from_wallet_id":%q,"to_wallet_id":%q,"amount":"100.00","currency":"USD","reference":"rest"}`, a, b), user)
	if r.err != nil || r.status != 201 {
		t.Fatalf("REST transfer: %+v %s", r, r.body)
	}
	var restTx rest.TransferJSON
	if err := json.Unmarshal(r.body, &restTx); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sctx := metadata.NewOutgoingContext(ctx, metadata.Pairs("x-service-name", "billing"))
	g, err := f.Ledger.GetTransaction(sctx, &ledgerv1.GetTransactionRequest{TransactionId: restTx.ID})
	if err != nil || g.GetTransaction().GetAmountMinor() != 10_000 || g.GetTransaction().GetReference() != "rest" ||
		g.GetTransaction().GetType() != ledgerv1.TransactionType_TRANSACTION_TYPE_TRANSFER {
		t.Fatalf("gRPC GetTransaction of a REST transfer: %v %v", g, err)
	}
	req := &ledgerv1.TransferRequest{IdempotencyKey: "k-1", FromWalletId: string(a), ToWalletId: string(b), AmountMinor: 2_500,
		Currency: "USD", Reference: "grpc", Metadata: map[string]string{"src": "billing"}}
	first, err := f.Ledger.Transfer(sctx, req)
	if err != nil || first.GetReplayed() {
		t.Fatalf("gRPC transfer with a key a user already used (other scope): %v %v", first, err)
	}
	again, err := f.Ledger.Transfer(sctx, req)
	if err != nil || !again.GetReplayed() || again.GetTransaction().GetId() != first.GetTransaction().GetId() {
		t.Fatalf("gRPC replay: %v %v", again, err)
	}
	bal, err := f.Ledger.GetBalance(sctx, &ledgerv1.GetBalanceRequest{WalletId: string(b)})
	if err != nil || bal.GetBalanceMinor() != 12_500 || bal.GetScale() != 2 || bal.GetCurrency() != "USD" {
		t.Fatalf("gRPC balance: %v %v", bal, err)
	}
	// REST sees the gRPC transfer: alice (sender) may read it; bob's balance and history show it
	if r := send(context.Background(), f, "GET", "/transfers/"+first.GetTransaction().GetId(), "", map[string]string{"X-User-Id": "alice"}); r.status != 200 {
		t.Fatalf("REST GET of a gRPC transfer: %d %s", r.status, r.body)
	}
	r = send(context.Background(), f, "GET", "/wallets/"+string(b), "", map[string]string{"X-User-Id": "bob"})
	var w rest.WalletJSON
	if err := json.Unmarshal(r.body, &w); err != nil || w.Balance != "125.00" {
		t.Fatalf("REST balance after gRPC transfer: %s", r.body)
	}
	r = send(context.Background(), f, "GET", "/wallets/"+string(b)+"/transactions", "", map[string]string{"X-User-Id": "bob"})
	if r.status != 200 || !bytes.Contains(r.body, []byte(first.GetTransaction().GetId())) || !bytes.Contains(r.body, []byte(restTx.ID)) {
		t.Fatalf("history: %d %s", r.status, r.body)
	}
	// the gRPC replay is audited on the grpc channel, the REST call on rest
	if n := f.Count(t, "SELECT count(*) FROM audit_logs WHERE channel = 'grpc' AND outcome = 'replayed' AND actor_scope = 'service:billing'"); n != 1 {
		t.Fatalf("grpc replay audit rows %d", n)
	}
	if n := f.Count(t, "SELECT count(*) FROM idempotency_records WHERE idempotency_key = 'k-1'"); n != 2 {
		t.Fatalf("scopes for key k-1: %d", n)
	}
}

// R-API-1 (/health/ready), R-RL-7, ops: the database really becomes
// unreachable for the application role (connections refused, existing
// backends terminated). Readiness and the legacy alias answer 503 with
// checks.database=fail, liveness stays 200, reads/writes answer 503
// SERVICE_UNAVAILABLE with Retry-After (gRPC UNAVAILABLE), gRPC health is
// unaffected (it reports lifecycle state), and everything recovers once the
// database accepts connections again — without a restart.
func TestDatabaseReallyDown(t *testing.T) {
	f := apptest.New(t, apptest.Options{Limiter: ratelimit.Unlimited{}})
	a := setupWallet(t, f, "alice", domain.USD, 1_000)
	su := f.DB.SuperConn(t)
	ctx := ctxT(t)
	down := func() {
		t.Helper()
		if _, err := su.Exec(ctx, "ALTER DATABASE "+f.DB.Name+" CONNECTION LIMIT 0"); err != nil {
			t.Fatal(err)
		}
		if _, err := su.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND usename = 'wallet_app'", f.DB.Name); err != nil {
			t.Fatal(err)
		}
	}
	up := func() {
		if _, err := su.Exec(context.Background(), "ALTER DATABASE "+f.DB.Name+" CONNECTION LIMIT -1"); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(up) // before reconcile/drop (cleanups run in reverse order)
	down()

	for _, p := range []string{"/health/ready", "/health"} {
		r := send(ctx, f, "GET", p, "", nil)
		var pr rest.Problem
		_ = json.Unmarshal(r.body, &pr)
		if r.status != 503 || pr.Code != string(domain.CodeServiceUnavailable) || pr.Checks["database"] != "fail" || r.header.Get("Retry-After") == "" {
			t.Fatalf("%s with database down: %d %s", p, r.status, r.body)
		}
	}
	if r := send(ctx, f, "GET", "/health/live", "", nil); r.status != 200 {
		t.Fatalf("live: %d", r.status)
	}
	checks := []struct {
		method, path, body string
		hdr                map[string]string
	}{
		{"GET", "/wallets", "", map[string]string{"X-User-Id": "alice"}},
		{"GET", "/wallets/" + string(a), "", map[string]string{"X-User-Id": "alice"}},
		{"GET", "/wallets/" + string(a) + "/transactions", "", map[string]string{"X-User-Id": "alice"}},
		{"GET", "/dashboard", "", map[string]string{"X-User-Id": "alice"}},
		{"GET", "/transfers/01J00000000000000000000000", "", map[string]string{"X-User-Id": "alice"}},
		{"POST", "/wallets", `{"currency":"EUR"}`, map[string]string{"X-User-Id": "alice"}},
		{"POST", "/wallets/" + string(a) + "/deposits", `{"amount":"1","currency":"USD"}`, map[string]string{"X-User-Id": "alice", "Idempotency-Key": "dd"}},
	}
	for _, c := range checks {
		r := send(ctx, f, c.method, c.path, c.body, c.hdr)
		var pr rest.Problem
		_ = json.Unmarshal(r.body, &pr)
		if r.status != 503 || pr.Code != string(domain.CodeServiceUnavailable) || r.header.Get("Retry-After") == "" {
			t.Errorf("%s %s with database down: %d %s", c.method, c.path, r.status, r.body)
		}
	}
	sctx := metadata.NewOutgoingContext(ctx, metadata.Pairs("x-service-name", "billing"))
	var trailer metadata.MD
	if _, err := f.Ledger.GetBalance(sctx, &ledgerv1.GetBalanceRequest{WalletId: string(a)}, grpclib.Trailer(&trailer)); status.Code(err) != codes.Unavailable ||
		len(trailer.Get("x-error-code")) != 1 || trailer.Get("x-error-code")[0] != string(domain.CodeServiceUnavailable) {
		t.Errorf("gRPC GetBalance with database down: %v %v", err, trailer)
	}
	hc := healthpb.NewHealthClient(f.Conn)
	if h, err := hc.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil || h.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("gRPC health: %v %v", h, err)
	}

	up()
	deadline := time.Now().Add(10 * time.Second)
	for send(ctx, f, "GET", "/health/ready", "", nil).status != 200 {
		if time.Now().After(deadline) {
			t.Fatal("not ready after the database came back")
		}
		time.Sleep(50 * time.Millisecond)
	}
	r := send(ctx, f, "POST", "/wallets/"+string(a)+"/deposits", `{"amount":"1","currency":"USD"}`, map[string]string{"X-User-Id": "alice", "Idempotency-Key": "dd"})
	if r.status != 201 || r.header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("deposit after recovery: %d %s", r.status, r.body)
	}
	if walletBalance(t, f, a) != 1_100 {
		t.Fatalf("balance %d", walletBalance(t, f, a))
	}
}

// R-ID-5, R-T-4, R-A-1 over the wire: duplicate or reserved X-User-Id on a
// money command ⇒ 401 + one audit row without actor scope and nothing
// claimed; identities are case-sensitive scopes, so "Alice" cannot read or
// spend alice's wallet (404, stored WALLET_NOT_FOUND) and has her own key
// space.
func TestDevIdentityOverHTTP(t *testing.T) {
	f := apptest.New(t, apptest.Options{Limiter: ratelimit.Unlimited{}})
	a := setupWallet(t, f, "alice", domain.USD, 1_000)
	b := setupWallet(t, f, "bob", domain.USD, 0)
	body := fmt.Sprintf(`{"from_wallet_id":%q,"to_wallet_id":%q,"amount":"1.00","currency":"USD"}`, a, b)
	ctx := ctxT(t)
	req, err := http.NewRequestWithContext(ctx, "POST", f.HTTP.URL+rest.Prefix+"/transfers", bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "dup-id")
	req.Header.Set("X-Request-Id", "rid-dup-id")
	req.Header.Add("X-User-Id", "alice")
	req.Header.Add("X-User-Id", "mallory")
	res, err := f.HTTP.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != 401 {
		t.Fatalf("duplicate X-User-Id: %d", res.StatusCode)
	}
	if n := f.Count(t, "SELECT count(*) FROM audit_logs WHERE request_id = 'rid-dup-id' AND outcome = 'refused' AND error_code = 'UNAUTHENTICATED' AND actor_scope IS NULL"); n != 1 {
		t.Fatalf("401 audit rows %d", n)
	}
	if r := send(ctx, f, "POST", "/transfers", body, map[string]string{"X-User-Id": "system", "Idempotency-Key": "sys"}); r.status != 401 {
		t.Fatalf("reserved identity: %d", r.status)
	}
	if n := f.Count(t, "SELECT count(*) FROM idempotency_records WHERE idempotency_key IN ('dup-id', 'sys')"); n != 0 {
		t.Fatalf("unauthenticated calls claimed keys: %d", n)
	}
	// case-sensitive identities
	if r := send(ctx, f, "GET", "/wallets/"+string(a), "", map[string]string{"X-User-Id": "Alice"}); r.status != 404 {
		t.Fatalf("Alice reads alice's wallet: %d", r.status)
	}
	if r := send(ctx, f, "POST", "/transfers", body, map[string]string{"X-User-Id": "Alice", "Idempotency-Key": "k"}); r.status != 404 {
		t.Fatalf("Alice spends alice's money: %d %s", r.status, r.body)
	}
	if r := send(ctx, f, "POST", "/transfers", body, map[string]string{"X-User-Id": "alice", "Idempotency-Key": "k"}); r.status != 201 {
		t.Fatalf("alice with the same key (other scope): %d %s", r.status, r.body)
	}
	if walletBalance(t, f, a) != 900 {
		t.Fatalf("balance %d", walletBalance(t, f, a))
	}
}
