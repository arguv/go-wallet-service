package integration

// Phase-7 REST contract suite (R-API-5, R-API-1..4): every status documented
// in openapi.yaml for every operation is produced by real traffic and each of
// those responses is validated against the spec by the contract wrapper
// (kin-openapi). The only statuses not produced are listed in `unreachable`
// with the reason.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
	"github.com/arguv/go-wallet-service/internal/testsupport/apptest"
	"github.com/arguv/go-wallet-service/internal/testsupport/contract"
	"github.com/arguv/go-wallet-service/internal/transport/rest"
)

// unreachable: documented 500s of operations whose handlers never reach a
// fault-injection seam (app hooks exist only in the money executor). The
// generic panic → 500 recovery itself is exercised on deposit/createTransfer.
var unreachable = map[string][]int{
	"healthLive":    {500},
	"healthReady":   {500},
	"health":        {500},
	"getDashboard":  {500},
	"listWallets":   {500},
	"createWallet":  {500},
	"getWallet":     {500},
	"walletHistory": {500},
	"getTransfer":   {500},
}

func TestContractStatusMatrix(t *testing.T) {
	v := contract.Load(t)
	u := func(id string) map[string]string { return map[string]string{"X-User-Id": id} }
	k := func(id, key string) map[string]string {
		return map[string]string{"X-User-Id": id, "Idempotency-Key": key}
	}
	big := `{"amount":"1","currency":"USD","reference":"` + strings.Repeat("x", rest.MaxBodyBytes) + `"}`
	expect := func(t *testing.T, r httpResult, status int) {
		t.Helper()
		if r.err != nil || r.status != status {
			t.Fatalf("got %d %v %s, want %d", r.status, r.err, r.body, status)
		}
	}
	ctx := ctxT(t)

	// --- main fixture: real GCRA limiter (burst 5) ---
	f := apptest.New(t, apptest.Options{Contract: v})
	a := setupWallet(t, f, "alice", domain.USD, 100_000)
	b := setupWallet(t, f, "bob", domain.USD, 0)
	tr := func(from, to domain.WalletID, amt string) string {
		return fmt.Sprintf(`{"from_wallet_id":%q,"to_wallet_id":%q,"amount":%q,"currency":"USD"}`, from, to, amt)
	}
	dep := "/wallets/" + string(a) + "/deposits"
	// SEC-1: 421 HOST_NOT_ALLOWED on every operation (DNS-rebinding guard,
	// before identity and validation)
	for _, c := range []struct{ m, p, body string }{
		{"GET", "/health/live", ""}, {"GET", "/health/ready", ""}, {"GET", "/health", ""}, {"GET", "/dashboard", ""},
		{"GET", "/wallets", ""}, {"POST", "/wallets", `{"currency":"EUR"}`}, {"GET", "/wallets/" + string(a), ""},
		{"POST", dep, `{"amount":"1","currency":"USD"}`}, {"GET", "/wallets/" + string(a) + "/transactions", ""},
		{"POST", "/transfers", tr(a, b, "1")}, {"GET", "/transfers/01ARZ3NDEKTSV4RRFFQ69G5FAV", ""},
	} {
		expect(t, send(ctx, f, c.m, c.p, c.body, map[string]string{"X-User-Id": "alice", "Idempotency-Key": "host-421",
			"Host": "attacker.example"}), 421)
	}
	// health
	expect(t, send(ctx, f, "GET", "/health/live", "", nil), 200)
	expect(t, send(ctx, f, "GET", "/health/ready", "", nil), 200)
	expect(t, send(ctx, f, "GET", "/health", "", nil), 200)
	// dashboard / wallets
	expect(t, send(ctx, f, "GET", "/dashboard", "", u("alice")), 200)
	expect(t, send(ctx, f, "GET", "/dashboard", "", nil), 401)
	expect(t, send(ctx, f, "GET", "/dashboard?recent_transactions_limit=0", "", u("alice")), 422)
	expect(t, send(ctx, f, "GET", "/wallets", "", u("alice")), 200)
	expect(t, send(ctx, f, "GET", "/wallets", "", nil), 401)
	expect(t, send(ctx, f, "POST", "/wallets", `{"currency":"EUR"}`, u("alice")), 201)
	expect(t, send(ctx, f, "POST", "/wallets", `{"currency":`, u("alice")), 400)
	expect(t, send(ctx, f, "POST", "/wallets", `{"currency":"EUR"}`, nil), 401)
	expect(t, send(ctx, f, "POST", "/wallets", `{"currency":"EUR"}`, u("alice")), 409)
	expect(t, send(ctx, f, "POST", "/wallets", `{"currency":"`+strings.Repeat("x", rest.MaxBodyBytes)+`"}`, u("alice")), 413)
	expect(t, send(ctx, f, "POST", "/wallets", `{"currency":"EUR"}`, map[string]string{"X-User-Id": "alice", "Content-Type": "text/plain"}), 415)
	expect(t, send(ctx, f, "POST", "/wallets", `{"currency":"GBP"}`, u("alice")), 422)
	expect(t, send(ctx, f, "GET", "/wallets/"+string(a), "", u("alice")), 200)
	expect(t, send(ctx, f, "GET", "/wallets/"+string(a), "", nil), 401)
	expect(t, send(ctx, f, "GET", "/wallets/"+string(a), "", u("bob")), 404)
	// deposits
	expect(t, send(ctx, f, "POST", dep, `{"amount":"1.00","currency":"USD"}`, k("alice", "d-1")), 201)
	expect(t, send(ctx, f, "POST", dep, `{"amount":"1.00","currency":"USD"}`, u("alice")), 400)
	expect(t, send(ctx, f, "POST", dep, `{"amount":"1.00","currency":"USD"}`, map[string]string{"Idempotency-Key": "d-2"}), 401)
	expect(t, send(ctx, f, "POST", "/wallets/"+string(b)+"/deposits", `{"amount":"1.00","currency":"USD"}`, k("alice", "d-3")), 404)
	expect(t, send(ctx, f, "POST", dep, big, k("alice", "d-4")), 413)
	expect(t, send(ctx, f, "POST", dep, `{"amount":"1.00","currency":"USD"}`, map[string]string{"X-User-Id": "alice", "Idempotency-Key": "d-5", "Content-Type": "text/plain"}), 415)
	expect(t, send(ctx, f, "POST", dep, `{"amount":"1.001","currency":"USD"}`, k("alice", "d-6")), 422)
	// history / transfers
	expect(t, send(ctx, f, "GET", "/wallets/"+string(a)+"/transactions", "", u("alice")), 200)
	expect(t, send(ctx, f, "GET", "/wallets/"+string(a)+"/transactions", "", nil), 401)
	expect(t, send(ctx, f, "GET", "/wallets/"+string(a)+"/transactions", "", u("bob")), 404)
	expect(t, send(ctx, f, "GET", "/wallets/"+string(a)+"/transactions?limit=0", "", u("alice")), 422)
	r := send(ctx, f, "POST", "/transfers", tr(a, b, "2.00"), k("alice", "t-1"))
	expect(t, r, 201)
	txID := string(r.body[strings.Index(string(r.body), `"id":"`)+6:][:26])
	expect(t, send(ctx, f, "POST", "/transfers", tr(a, b, "2.00"), u("alice")), 400)
	expect(t, send(ctx, f, "POST", "/transfers", tr(a, b, "2.00"), map[string]string{"Idempotency-Key": "t-2"}), 401)
	expect(t, send(ctx, f, "POST", "/transfers", tr(b, a, "2.00"), k("alice", "t-3")), 404)
	expect(t, send(ctx, f, "POST", "/transfers", big, k("alice", "t-4")), 413)
	expect(t, send(ctx, f, "POST", "/transfers", tr(a, b, "2.00"), map[string]string{"X-User-Id": "alice", "Idempotency-Key": "t-5", "Content-Type": "text/xml"}), 415)
	// a deposit key reused for a transfer: same scope, different command ⇒ 422 REUSED
	expect(t, send(ctx, f, "POST", "/transfers", tr(a, b, "2.00"), k("alice", "d-1")), 422)
	expect(t, send(ctx, f, "GET", "/transfers/"+txID, "", u("alice")), 200)
	expect(t, send(ctx, f, "GET", "/transfers/"+txID, "", nil), 401)
	expect(t, send(ctx, f, "GET", "/transfers/"+txID, "", u("bob")), 200)   // recipient
	expect(t, send(ctx, f, "GET", "/transfers/"+txID, "", u("carol")), 404) // not a party
	// 422 IDEMPOTENCY_KEY_REUSED on transfer
	expect(t, send(ctx, f, "POST", "/transfers", tr(a, b, "3.00"), k("alice", "t-1")), 422)
	// 429: a fresh user exhausts the burst of 5 deposits, then 5 transfers
	carol := setupWallet(t, f, "carol", domain.USD, 10_000)
	cdep := "/wallets/" + string(carol) + "/deposits"
	for i := range 5 {
		expect(t, send(ctx, f, "POST", cdep, `{"amount":"1","currency":"USD"}`, k("carol", fmt.Sprintf("rl-d%d", i))), 201)
		expect(t, send(ctx, f, "POST", "/transfers", tr(carol, b, "0.01"), k("carol", fmt.Sprintf("rl-t%d", i))), 201)
	}
	expect(t, send(ctx, f, "POST", cdep, `{"amount":"1","currency":"USD"}`, k("carol", "rl-d5")), 429)
	expect(t, send(ctx, f, "POST", "/transfers", tr(carol, b, "0.01"), k("carol", "rl-t5")), 429)
	// 503: Redis down ⇒ RATE_LIMITER_UNAVAILABLE (fail closed)
	f.Redis.Stop()
	expect(t, send(ctx, f, "POST", dep, `{"amount":"1","currency":"USD"}`, k("alice", "down-d")), 503)
	expect(t, send(ctx, f, "POST", "/transfers", tr(a, b, "1"), k("alice", "down-t")), 503)

	// --- fault fixture: 409 in progress and 500 panic on money commands ---
	var mode atomic.Int32 // 0 pass, 1 park until released, 2 panic
	release := make(chan struct{})
	parked := make(chan struct{}, 4)
	g := apptest.New(t, apptest.Options{Contract: v, Limiter: ratelimit.Unlimited{}, Hooks: hookFunc(func(c context.Context, st app.Step) error {
		if st != app.StepAfterClaim {
			return nil
		}
		switch mode.Load() {
		case 1:
			parked <- struct{}{}
			select {
			case <-release:
			case <-c.Done():
			}
		case 2:
			panic("contract matrix: injected panic")
		}
		return nil
	})})
	ga := setupWallet(t, g, "alice", domain.USD, 10_000)
	gb := setupWallet(t, g, "bob", domain.USD, 0)
	gdep := "/wallets/" + string(ga) + "/deposits"
	mode.Store(1)
	done := make(chan httpResult, 2)
	go func() { done <- send(ctx, g, "POST", gdep, `{"amount":"1","currency":"USD"}`, k("alice", "ip-d")) }()
	<-parked
	go func() { done <- send(ctx, g, "POST", "/transfers", tr(ga, gb, "1"), k("alice", "ip-t")) }()
	<-parked
	mode.Store(0)
	expect(t, send(ctx, g, "POST", gdep, `{"amount":"1","currency":"USD"}`, k("alice", "ip-d")), 409)
	expect(t, send(ctx, g, "POST", "/transfers", tr(ga, gb, "1"), k("alice", "ip-t")), 409)
	close(release)
	expect(t, <-done, 201)
	expect(t, <-done, 201)
	mode.Store(2)
	expect(t, send(ctx, g, "POST", gdep, `{"amount":"1","currency":"USD"}`, k("alice", "p-d")), 500)
	expect(t, send(ctx, g, "POST", "/transfers", tr(ga, gb, "1"), k("alice", "p-t")), 500)
	mode.Store(0)

	// --- database down fixture: 503 for every database-backed operation ---
	h := apptest.New(t, apptest.Options{Contract: v, Limiter: ratelimit.Unlimited{}})
	ha := setupWallet(t, h, "alice", domain.USD, 1_000)
	su := h.DB.SuperConn(t)
	if _, err := su.Exec(ctx, "ALTER DATABASE "+h.DB.Name+" CONNECTION LIMIT 0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = su.Exec(context.Background(), "ALTER DATABASE "+h.DB.Name+" CONNECTION LIMIT -1") })
	if _, err := su.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND usename = 'wallet_app'", h.DB.Name); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ m, p, body string }{
		{"GET", "/health/ready", ""}, {"GET", "/health", ""}, {"GET", "/dashboard", ""}, {"GET", "/wallets", ""},
		{"POST", "/wallets", `{"currency":"EUR"}`}, {"GET", "/wallets/" + string(ha), ""}, {"GET", "/wallets/" + string(ha) + "/transactions", ""},
		{"GET", "/transfers/" + txID, ""},
	} {
		expect(t, send(ctx, h, c.m, c.p, c.body, u("alice")), 503)
	}
	if _, err := su.Exec(ctx, "ALTER DATABASE "+h.DB.Name+" CONNECTION LIMIT -1"); err != nil {
		t.Fatal(err)
	}
	// wait until the app pool can reach the database again (REV-3: a
	// condition, not a fixed pause)
	deadline := time.Now().Add(10 * time.Second)
	for send(ctx, h, "GET", "/health/ready", "", nil).status != 200 {
		if time.Now().After(deadline) {
			t.Fatal("database not reachable again after lifting the connection limit")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// --- coverage: documented ⊆ seen ∪ unreachable ---
	ops, documented := v.Operations(), 0
	if len(ops) != 11 {
		t.Fatalf("spec operations %d, want 11", len(ops))
	}
	for _, op := range ops {
		seen := v.Seen(op)
		documented += len(v.Documented(op))
		if len(v.Documented(op)) == 0 {
			t.Errorf("%s: no documented statuses", op)
		}
		var missing []int
		for _, st := range v.Documented(op) {
			if !seen[st] && !slices.Contains(unreachable[op], st) {
				missing = append(missing, st)
			}
		}
		if len(missing) > 0 {
			t.Errorf("%s: documented statuses never produced: %v (seen %v)", op, missing, seen)
		}
		for _, st := range unreachable[op] {
			if seen[st] {
				t.Errorf("%s: status %d listed unreachable but produced; drop it from the list", op, st)
			}
		}
	}
	t.Logf("%d operations, %d documented statuses, %d unreachable by design", len(ops), documented, len(unreachable))
}
