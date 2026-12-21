//go:build e2e

package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
)

// TestE2E is one ordered acceptance run against a single `wallet serve`
// process. Each scenario uses its own actors, so GCRA budgets are independent.
func TestE2E(t *testing.T) {
	// Before serve: refusal of non-loopback listeners (R-ID-5).
	t.Run("ServeRefusesNonLoopback", testServeRefusesNonLoopback)

	t.Run("MigrateAndSeed", func(t *testing.T) {
		for _, step := range []struct {
			name string
			args []string
		}{
			{"migrate", []string{"migrate"}},
			{"migrate-status", []string{"migrate", "-status"}},
			{"seed", []string{"seed"}},
			{"seed-rerun", []string{"seed"}},
		} {
			r := runWallet(t, "cli-"+step.name, nil, step.args...)
			if r.Code != 0 {
				t.Fatalf("wallet %v exit %d:\n%s", step.args, r.Code, r.Output)
			}
			t.Logf("wallet %s: exit 0 in %s", strings.Join(step.args, " "), r.Took.Round(time.Millisecond))
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	sp, err := startServe("serve-main")
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Kill()
	t.Logf("serve: REST %s gRPC %s", sp.RESTAddr, sp.GRPCAddr)
	c := newClient(sp.RESTAddr)
	g := newGRPC(t, sp.GRPCAddr)
	if !strings.HasPrefix(sp.RESTAddr, "127.0.0.1:") || !strings.HasPrefix(sp.GRPCAddr, "127.0.0.1:") {
		t.Fatalf("listeners not loopback: %s %s", sp.RESTAddr, sp.GRPCAddr)
	}
	if !strings.Contains(sp.Log(), "NOT production authentication") {
		t.Errorf("serve did not log the development-identity warning")
	}

	t.Run("Health", func(t *testing.T) { testHealth(t, c, g) })
	t.Run("SeedVisible", func(t *testing.T) { testSeedVisible(t, c) })
	t.Run("Wallets", func(t *testing.T) { testWallets(t, c) })
	t.Run("DepositTransferIdempotency", func(t *testing.T) { testDepositTransferIdempotency(t, c) })
	t.Run("InsufficientFundsStoredAndReplayed", func(t *testing.T) { testInsufficientFunds(t, c) })
	t.Run("GRPC", func(t *testing.T) { testGRPC(t, c, g) })
	t.Run("GRPCInvalidProtoIDs", func(t *testing.T) { testGRPCInvalidProtoIDs(t, g) })
	t.Run("CrossTransportIdempotency", func(t *testing.T) { testCrossTransport(t, c, g) })
	t.Run("DashboardAndHistory", func(t *testing.T) { testDashboardAndHistory(t, c, g) })
	t.Run("RateLimitREST", func(t *testing.T) { testRateLimitREST(t, c) })
	t.Run("RateLimitGRPC", func(t *testing.T) { testRateLimitGRPC(t, c, g) })
	t.Run("FailClosedRedisStopped", func(t *testing.T) { testFailClosed(t, c, g) })
	t.Run("DevIdentityRefusals", func(t *testing.T) { testIdentity(t, c, g) })
	t.Run("TransportGuards", func(t *testing.T) { testTransportGuards(t, c) })
	t.Run("PruneAndCompactedReplay", func(t *testing.T) { testPrune(t, c) })
	t.Run("AuditRows", testAudit)
	t.Run("GracefulShutdown", func(t *testing.T) { testShutdown(t, sp, c, g) })

	t.Run("ReconcileAfterRun", func(t *testing.T) {
		r := runWallet(t, "cli-reconcile", nil, "reconcile")
		if r.Code != 0 {
			t.Fatalf("reconcile exit %d:\n%s", r.Code, r.Output)
		}
		t.Logf("wallet reconcile: exit 0 in %s", r.Took.Round(time.Millisecond))
	})
}

// ---------------------------------------------------------------- scenarios

func testServeRefusesNonLoopback(t *testing.T) {
	cases := []struct{ name, k, v string }{
		{"rest-wildcard-v4", "WALLET_REST_ADDR", "0.0.0.0:0"},
		{"rest-empty-host", "WALLET_REST_ADDR", ":0"},
		{"grpc-wildcard-v6", "WALLET_GRPC_ADDR", "[::]:0"},
		{"grpc-hostname", "WALLET_GRPC_ADDR", "example.com:0"},
	}
	for _, tc := range cases {
		r := runWallet(t, "serve-refuse-"+tc.name, []string{tc.k + "=" + tc.v}, "serve")
		if r.Code != 2 || !strings.Contains(r.Output, "refusing to start") {
			t.Fatalf("%s=%s: exit %d, output:\n%s", tc.k, tc.v, r.Code, r.Output)
		}
		t.Logf("%s=%s → exit 2 (refusing to start) in %s", tc.k, tc.v, r.Took.Round(time.Millisecond))
	}
}

func testHealth(t *testing.T, c *client, g *gclient) {
	live := c.do(t, req{Path: "/health/live"})
	expect(t, live, 200, "")
	if live.str(t, "status") != "ok" {
		t.Fatalf("live body %s", live.Body)
	}
	ready := c.do(t, req{Path: "/health/ready"})
	expect(t, ready, 200, "")
	legacy := c.do(t, req{Path: "/health"})
	expect(t, legacy, 200, "")
	want := map[string]any{"status": "ok", "checks": map[string]any{"database": "ok"}}
	if !reflect.DeepEqual(ready.json(t), want) || !reflect.DeepEqual(legacy.json(t), want) {
		t.Fatalf("ready %s legacy %s", ready.Body, legacy.Body)
	}
	echo := c.do(t, req{Path: "/health/live", Header: map[string]string{"X-Request-Id": "e2e-req-123"}})
	if echo.Header.Get("X-Request-Id") != "e2e-req-123" {
		t.Fatalf("X-Request-Id not echoed: %q", echo.Header.Get("X-Request-Id"))
	}
	ctx, cancel := svcCtx("")
	defer cancel()
	hr, err := healthpb.NewHealthClient(g.conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || hr.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("grpc health: %v %v", hr, err)
	}
	t.Logf("live 200 %s; ready 200 %s; legacy /health 200 identical; grpc health SERVING; X-Request-Id echoed", live.Body, ready.Body)
}

func testSeedVisible(t *testing.T, c *client) {
	r := c.do(t, req{Path: "/wallets", User: "alice"})
	expect(t, r, 200, "")
	var wl struct {
		Wallets []struct{ ID, Currency, Balance string }
	}
	_ = json.Unmarshal(r.Body, &wl)
	got := map[string]string{}
	for _, w := range wl.Wallets {
		got[w.ID] = w.Currency + " " + w.Balance
	}
	want := map[string]string{aliceAMD: "AMD 500000.00", aliceUSD: "USD 1500.00"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("alice wallets %v, want %v", got, want)
	}
	if c.balance(t, "bob", bobUSD) != "250.00" || c.balance(t, "bob", bobAMD) != "100000.00" {
		t.Fatal("bob seed balances wrong")
	}
	t.Logf("seed (run twice) → alice USD 1500.00 / AMD 500000.00, bob USD 250.00 / AMD 100000.00")
}

func testWallets(t *testing.T, c *client) {
	u, other := uniq("w-owner"), uniq("w-other")
	r := c.do(t, req{Method: http.MethodPost, Path: "/wallets", User: u, Body: `{"currency":"USD"}`})
	expect(t, r, 201, "")
	usd := r.str(t, "id")
	if loc := r.Header.Get("Location"); loc != "/api/v1/wallets/"+usd {
		t.Fatalf("Location %q", loc)
	}
	if r.str(t, "balance") != "0.00" || r.str(t, "currency") != "USD" || r.str(t, "status") != "active" {
		t.Fatalf("created wallet %s", r.Body)
	}
	dup := c.do(t, req{Method: http.MethodPost, Path: "/wallets", User: u, Body: `{"currency":"USD"}`})
	expect(t, dup, 409, "WALLET_ALREADY_EXISTS")
	eur := c.createWallet(t, u, "EUR")
	jpy := c.createWallet(t, u, "JPY")
	bad := c.do(t, req{Method: http.MethodPost, Path: "/wallets", User: u, Body: `{"currency":"XXX"}`})
	if bad.Status != 422 {
		t.Fatalf("unsupported currency: %d %s", bad.Status, bad.Body)
	}
	l := c.do(t, req{Path: "/wallets", User: u})
	expect(t, l, 200, "")
	var wl struct {
		Wallets []struct{ ID, Currency, Balance string }
	}
	_ = json.Unmarshal(l.Body, &wl)
	var order []string
	for _, w := range wl.Wallets {
		order = append(order, w.Currency+"="+w.ID)
	}
	if want := []string{"EUR=" + eur, "JPY=" + jpy, "USD=" + usd}; !reflect.DeepEqual(order, want) {
		t.Fatalf("list %v, want %v", order, want)
	}
	if c.balance(t, u, jpy) != "0" {
		t.Fatalf("JPY balance should have scale 0")
	}
	expect(t, c.do(t, req{Path: "/wallets/" + usd, User: other}), 404, "WALLET_NOT_FOUND")
	expect(t, c.do(t, req{Path: "/wallets/" + aliceUSD, User: u}), 404, "WALLET_NOT_FOUND")
	if r := c.do(t, req{Path: "/wallets/not-a-ulid", User: u}); r.Status != 404 {
		t.Fatalf("invalid id %d", r.Status)
	}
	t.Logf("create 201 (+Location, 0.00), duplicate 409 WALLET_ALREADY_EXISTS, XXX 422, list ordered EUR/JPY/USD, get 200, foreign/seed wallet 404")
}

func testDepositTransferIdempotency(t *testing.T, c *client) {
	a, b := uniq("dt-a"), uniq("dt-b")
	wa, wb := c.createWallet(t, a, "USD"), c.createWallet(t, b, "USD")

	d := c.deposit(t, a, wa, "dep-1", "100.00", "USD")
	expect(t, d, 201, "")
	if d.Header.Get("Idempotent-Replayed") == "true" || d.str(t, "amount") != "100.00" || d.str(t, "wallet_id") != wa {
		t.Fatalf("deposit %v %s", d.Header, d.Body)
	}
	dr := c.deposit(t, a, wa, "dep-1", "100.00", "USD")
	expect(t, dr, 201, "")
	if dr.Header.Get("Idempotent-Replayed") != "true" || dr.str(t, "id") != d.str(t, "id") {
		t.Fatalf("deposit replay %v %s", dr.Header, dr.Body)
	}

	tr := c.transfer(t, a, wa, wb, "tr-1", "30.25", "USD")
	expect(t, tr, 201, "")
	id := tr.str(t, "id")
	if tr.Header.Get("Location") != "/api/v1/transfers/"+id || tr.Header.Get("Idempotent-Replayed") == "true" {
		t.Fatalf("transfer headers %v", tr.Header)
	}
	if c.balance(t, a, wa) != "69.75" || c.balance(t, b, wb) != "30.25" {
		t.Fatalf("balances after transfer a=%s b=%s", c.balance(t, a, wa), c.balance(t, b, wb))
	}
	// Replay: same key + same body.
	rp := c.transfer(t, a, wa, wb, "tr-1", "30.25", "USD")
	expect(t, rp, 201, "")
	if rp.Header.Get("Idempotent-Replayed") != "true" || !jsonEqual(rp.Body, tr.Body) {
		t.Fatalf("replay %v %s vs %s", rp.Header, rp.Body, tr.Body)
	}
	// Bare vs quoted key are the same key.
	rq := c.transfer(t, a, wa, wb, `"tr-1"`, "30.25", "USD")
	if rq.Status != 201 || rq.Header.Get("Idempotent-Replayed") != "true" || rq.str(t, "id") != id {
		t.Fatalf("quoted key replay %d %v %s", rq.Status, rq.Header, rq.Body)
	}
	// Reuse with a different command.
	expect(t, c.transfer(t, a, wa, wb, "tr-1", "30.26", "USD"), 422, "IDEMPOTENCY_KEY_REUSED")
	// Missing key.
	expect(t, c.transfer(t, a, wa, wb, "", "1.00", "USD"), 400, "IDEMPOTENCY_KEY_MISSING")
	// GET /transfers/{id}: sender and recipient see the same body; nobody else.
	g := c.do(t, req{Path: "/transfers/" + id, User: a})
	expect(t, g, 200, "")
	if !jsonEqual(g.Body, tr.Body) {
		t.Fatalf("GET transfer %s vs %s", g.Body, tr.Body)
	}
	gb := c.do(t, req{Path: "/transfers/" + id, User: b})
	expect(t, gb, 200, "")
	if !jsonEqual(gb.Body, tr.Body) {
		t.Fatalf("GET transfer as recipient %s vs %s", gb.Body, tr.Body)
	}
	expect(t, c.do(t, req{Path: "/transfers/" + id, User: "e2e-outsider"}), 404, "TRANSACTION_NOT_FOUND")
	// Balances unchanged by replays and refusals.
	if c.balance(t, a, wa) != "69.75" || c.balance(t, b, wb) != "30.25" {
		t.Fatal("balances changed by replay/refusal")
	}
	t.Logf("deposit 201 then replay 201 Idempotent-Replayed:true (same id); transfer 30.25 → 201 + Location, A 69.75 / B 30.25; replay (bare and quoted key) identical body + header; different amount 422 IDEMPOTENCY_KEY_REUSED; missing key 400; GET by sender and recipient 200, by others 404")
}

func testInsufficientFunds(t *testing.T, c *client) {
	a, b := uniq("if-a"), uniq("if-b")
	wa, wb := c.createWallet(t, a, "USD"), c.createWallet(t, b, "USD")
	expect(t, c.deposit(t, a, wa, "d", "10.00", "USD"), 201, "")
	r1 := c.transfer(t, a, wa, wb, "big", "10.01", "USD")
	expect(t, r1, 422, "INSUFFICIENT_FUNDS")
	if r1.Header.Get("Idempotent-Replayed") == "true" {
		t.Fatal("first rejection marked replayed")
	}
	r2 := c.transfer(t, a, wa, wb, "big", "10.01", "USD")
	expect(t, r2, 422, "INSUFFICIENT_FUNDS")
	if r2.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("stored rejection not replayed: %v", r2.Header)
	}
	// The stored rejection is final even after funds arrive.
	expect(t, c.deposit(t, a, wa, "d2", "5.00", "USD"), 201, "")
	r3 := c.transfer(t, a, wa, wb, "big", "10.01", "USD")
	expect(t, r3, 422, "INSUFFICIENT_FUNDS")
	if r3.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatal("rejection re-executed after deposit")
	}
	if c.balance(t, a, wa) != "15.00" || c.balance(t, b, wb) != "0.00" {
		t.Fatal("balances moved by a rejected transfer")
	}
	// Exactly the balance succeeds.
	expect(t, c.transfer(t, a, wa, wb, "exact", "15.00", "USD"), 201, "")
	if c.balance(t, a, wa) != "0.00" || c.balance(t, b, wb) != "15.00" {
		t.Fatal("exact-balance transfer wrong")
	}
	t.Logf("10.01 from 10.00 → 422 INSUFFICIENT_FUNDS; replay 422 Idempotent-Replayed:true (also after a later deposit); exact balance 15.00 → 201, A 0.00 / B 15.00")
}

func testGRPC(t *testing.T, c *client, g *gclient) {
	a, b := uniq("g-a"), uniq("g-b")
	wa, wb := c.createWallet(t, a, "USD"), c.createWallet(t, b, "USD")
	dep := c.deposit(t, a, wa, "gd", "50.00", "USD")
	expect(t, dep, 201, "")
	ctx, cancel := svcCtx("e2e-svc")
	defer cancel()

	bal, err := g.L.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: wa})
	if err != nil || bal.BalanceMinor != 5000 || bal.Currency != "USD" || bal.Scale != 2 || bal.WalletId != wa || bal.Status != "active" {
		t.Fatalf("GetBalance %v %v", bal, err)
	}
	treq := &ledgerv1.TransferRequest{IdempotencyKey: "g-1", FromWalletId: wa, ToWalletId: wb, AmountMinor: 1234,
		Currency: "USD", Reference: "grpc-e2e", Metadata: map[string]string{"order": "42", "batch": "x"}}
	tr, err := g.L.Transfer(ctx, treq)
	if err != nil || tr.Replayed || tr.Transaction.GetAmountMinor() != 1234 {
		t.Fatalf("Transfer %v %v", tr, err)
	}
	tr2, err := g.L.Transfer(ctx, treq)
	if err != nil || !tr2.Replayed || tr2.Transaction.GetId() != tr.Transaction.GetId() {
		t.Fatalf("Transfer replay %v %v", tr2, err)
	}
	gt, err := g.L.GetTransaction(ctx, &ledgerv1.GetTransactionRequest{TransactionId: tr.Transaction.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	x := gt.Transaction
	if x.Type != ledgerv1.TransactionType_TRANSACTION_TYPE_TRANSFER || x.FromWalletId != wa || x.ToWalletId != wb ||
		x.Currency != "USD" || x.Reference != "grpc-e2e" || x.Metadata["order"] != "42" || x.CreatedAt == nil {
		t.Fatalf("GetTransaction %v", x)
	}
	gd, err := g.L.GetTransaction(ctx, &ledgerv1.GetTransactionRequest{TransactionId: dep.str(t, "id")})
	if err != nil || gd.Transaction.Type != ledgerv1.TransactionType_TRANSACTION_TYPE_DEPOSIT || gd.Transaction.FromWalletId != "" || gd.Transaction.ToWalletId != wa {
		t.Fatalf("GetTransaction(deposit) %v %v", gd, err)
	}
	// REST sees the gRPC transfer.
	if c.balance(t, a, wa) != "37.66" || c.balance(t, b, wb) != "12.34" {
		t.Fatalf("REST balances after gRPC transfer: %s %s", c.balance(t, a, wa), c.balance(t, b, wb))
	}

	// Errors: status code + x-error-code trailer.
	errCases := []struct {
		name string
		call func(opt grpc.CallOption) error
		code codes.Code
		app  string
	}{
		{"GetTransaction unknown", func(o grpc.CallOption) error {
			_, err := g.L.GetTransaction(ctx, &ledgerv1.GetTransactionRequest{TransactionId: "01J0ZZZZZZZZZZZZZZZZZZZZZZ"}, o)
			return err
		}, codes.NotFound, "TRANSACTION_NOT_FOUND"},
		{"GetBalance unknown wallet", func(o grpc.CallOption) error {
			_, err := g.L.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: "01J0ZZZZZZZZZZZZZZZZZZZZZZ"}, o)
			return err
		}, codes.NotFound, "WALLET_NOT_FOUND"},
		{"Transfer invalid from id", func(o grpc.CallOption) error {
			_, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "g-bad", FromWalletId: "nope", ToWalletId: wb, AmountMinor: 1, Currency: "USD"}, o)
			return err
		}, codes.InvalidArgument, "VALIDATION_FAILED"},
		{"Transfer insufficient funds", func(o grpc.CallOption) error {
			_, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "g-big", FromWalletId: wa, ToWalletId: wb, AmountMinor: 999999, Currency: "USD"}, o)
			return err
		}, codes.FailedPrecondition, "INSUFFICIENT_FUNDS"},
		{"Transfer insufficient funds replay", func(o grpc.CallOption) error {
			_, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "g-big", FromWalletId: wa, ToWalletId: wb, AmountMinor: 999999, Currency: "USD"}, o)
			return err
		}, codes.FailedPrecondition, "INSUFFICIENT_FUNDS"},
		{"Transfer key reused", func(o grpc.CallOption) error {
			r := proto.Clone(treq).(*ledgerv1.TransferRequest)
			r.AmountMinor = 1
			_, err := g.L.Transfer(ctx, r, o)
			return err
		}, codes.Unknown, "IDEMPOTENCY_KEY_REUSED"},
		{"Transfer missing key", func(o grpc.CallOption) error {
			_, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{FromWalletId: wa, ToWalletId: wb, AmountMinor: 1, Currency: "USD"}, o)
			return err
		}, codes.InvalidArgument, "IDEMPOTENCY_KEY_MISSING"},
		{"Transfer same wallet", func(o grpc.CallOption) error {
			_, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "g-same", FromWalletId: wa, ToWalletId: wa, AmountMinor: 1, Currency: "USD"}, o)
			return err
		}, codes.Unknown, "SAME_WALLET_TRANSFER"},
	}
	var summary []string
	for _, ec := range errCases {
		var md metadata.MD
		err := ec.call(grpc.Trailer(&md))
		st, _ := status.FromError(err)
		if err == nil || trailerCode(md) != ec.app {
			t.Fatalf("%s: err %v trailer %v", ec.name, err, md)
		}
		// codes.Unknown in the table means "any non-OK code"; record what we got.
		if ec.code != codes.Unknown && st.Code() != ec.code {
			t.Fatalf("%s: code %s, want %s", ec.name, st.Code(), ec.code)
		}
		summary = append(summary, fmt.Sprintf("%s→%s/%s", ec.name, st.Code(), trailerCode(md)))
	}
	if c.balance(t, a, wa) != "37.66" {
		t.Fatal("gRPC refusals moved money")
	}
	t.Logf("GetBalance 5000 minor scale 2; Transfer 1234 replayed=false then true (same id); GetTransaction transfer+deposit (from empty); REST balances 37.66/12.34; errors: %s", strings.Join(summary, "; "))
}

// testGRPCInvalidProtoIDs checks 03 §5.4 / NOTES.md: "body/proto ids that
// fail ParseID → INVALID_ARGUMENT VALIDATION_FAILED" (only path ids are 404).
func testGRPCInvalidProtoIDs(t *testing.T, g *gclient) {
	ctx, cancel := svcCtx("e2e-svc")
	defer cancel()
	var got []string
	check := func(name string, call func(o grpc.CallOption) error) {
		var md metadata.MD
		err := call(grpc.Trailer(&md))
		st, _ := status.FromError(err)
		got = append(got, fmt.Sprintf("%s → %s/%s", name, st.Code(), trailerCode(md)))
		if st.Code() != codes.InvalidArgument || trailerCode(md) != "VALIDATION_FAILED" {
			t.Errorf("QA-1: %s: got %s / x-error-code %q, want InvalidArgument / VALIDATION_FAILED", name, st.Code(), trailerCode(md))
		}
	}
	check(`GetBalance{wallet_id:"nope"}`, func(o grpc.CallOption) error {
		_, err := g.L.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: "nope"}, o)
		return err
	})
	check(`GetTransaction{transaction_id:"nope"}`, func(o grpc.CallOption) error {
		_, err := g.L.GetTransaction(ctx, &ledgerv1.GetTransactionRequest{TransactionId: "nope"}, o)
		return err
	})
	t.Logf("%s", strings.Join(got, "; "))
}

func testCrossTransport(t *testing.T, c *client, g *gclient) {
	// In dev identity mode REST actors are always users and gRPC actors are
	// always services, so one actor cannot use both transports (NOTES.md).
	// Verified here: (1) the same key from a user over REST and a service over
	// gRPC is two scopes, two executions, no 422; (2) the same actor + key +
	// command repeated on its transport executes once.
	a, b := uniq("x-a"), uniq("x-b")
	wa, wb := c.createWallet(t, a, "USD"), c.createWallet(t, b, "USD")
	expect(t, c.deposit(t, a, wa, "xd", "20.00", "USD"), 201, "")
	key := uniq("shared-key")
	r := c.transfer(t, a, wa, wb, key, "1.00", "USD")
	expect(t, r, 201, "")
	ctx, cancel := svcCtx("e2e-xk")
	defer cancel()
	gr, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: key, FromWalletId: wa, ToWalletId: wb, AmountMinor: 100, Currency: "USD", Reference: "e2e"})
	if err != nil || gr.Replayed || gr.Transaction.GetId() == r.str(t, "id") {
		t.Fatalf("gRPC with same key string: %v %v", gr, err)
	}
	gr2, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: key, FromWalletId: wa, ToWalletId: wb, AmountMinor: 100, Currency: "USD", Reference: "e2e"})
	if err != nil || !gr2.Replayed || gr2.Transaction.GetId() != gr.Transaction.GetId() {
		t.Fatalf("gRPC replay: %v %v", gr2, err)
	}
	r2 := c.transfer(t, a, wa, wb, key, "1.00", "USD")
	if r2.Status != 201 || r2.Header.Get("Idempotent-Replayed") != "true" || r2.str(t, "id") != r.str(t, "id") {
		t.Fatalf("REST replay: %d %s", r2.Status, r2.Body)
	}
	if c.balance(t, a, wa) != "18.00" || c.balance(t, b, wb) != "2.00" {
		t.Fatalf("balances %s %s", c.balance(t, a, wa), c.balance(t, b, wb))
	}
	n := countRows(t, `SELECT count(*) FROM idempotency_records WHERE idempotency_key = $1`, key)
	if n != 2 {
		t.Fatalf("idempotency records for shared key: %d, want 2 (user + service scope)", n)
	}
	t.Logf("same key string: user over REST and service over gRPC → 2 scopes, 2 transactions (A 18.00 / B 2.00); each replays on its transport with the same id; 2 idempotency rows")
}

func testDashboardAndHistory(t *testing.T, c *client, g *gclient) {
	d, e := uniq("dash-d"), uniq("dash-e")
	wd, wdAMD, we := c.createWallet(t, d, "USD"), c.createWallet(t, d, "AMD"), c.createWallet(t, e, "USD")
	// D: 4 USD deposits + 1 AMD deposit (5 deposits = the burst).
	for i := 1; i <= 4; i++ {
		expect(t, c.deposit(t, d, wd, fmt.Sprintf("dd%d", i), "10.00", "USD"), 201, "")
	}
	expect(t, c.deposit(t, d, wdAMD, "dd-amd", "1000.00", "AMD"), 201, "")
	// D → E: 4 transfers (debits on D USD).
	for i := 1; i <= 4; i++ {
		expect(t, c.transfer(t, d, wd, we, fmt.Sprintf("dt%d", i), "1.50", "USD"), 201, "")
	}
	// E funds itself and a service moves 3 transfers E → D (credits on D USD).
	expect(t, c.deposit(t, e, we, "ed", "100.00", "USD"), 201, "")
	ctx, cancel := svcCtx("e2e-dash")
	defer cancel()
	for i := 1; i <= 3; i++ {
		if _, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: fmt.Sprintf("ed%d", i), FromWalletId: we, ToWalletId: wd, AmountMinor: 200, Currency: "USD"}); err != nil {
			t.Fatal(err)
		}
	}
	// D USD: 4 deposits, 4 debits, 3 credits = 11; plus 1 AMD = 12 across D's wallets.
	wantUSD := "40.00" // 40 - 6 + 6
	if bal := c.balance(t, d, wd); bal != wantUSD {
		t.Fatalf("D USD balance %s want %s", bal, wantUSD)
	}

	type dash struct {
		Wallets            []struct{ ID, Currency, Balance string }
		RecentTransactions []struct {
			ID, WalletID, Amount, Currency, Direction, CreatedAt string
		} `json:"recent_transactions"`
	}
	getDash := func(q string) (dash, resp) {
		r := c.do(t, req{Path: "/dashboard" + q, User: d})
		var x dash
		if r.Status == 200 {
			if err := json.Unmarshal(r.Body, &x); err != nil {
				t.Fatal(err)
			}
		}
		return x, r
	}
	// recent_transactions JSON uses wallet_id/created_at; decode via map for robustness.
	recent := func(r resp) []map[string]any {
		var m struct {
			R []map[string]any `json:"recent_transactions"`
		}
		_ = json.Unmarshal(r.Body, &m)
		return m.R
	}
	x, r := getDash("")
	expect(t, r, 200, "")
	if len(x.Wallets) != 2 || len(recent(r)) != 10 {
		t.Fatalf("default dashboard: %d wallets, %d recent", len(x.Wallets), len(recent(r)))
	}
	assertNewestFirst(t, recent(r))
	_, r20 := getDash("?recent_transactions_limit=20")
	expect(t, r20, 200, "")
	if n := len(recent(r20)); n != 12 {
		t.Fatalf("limit 20: %d recent, want all 12", n)
	}
	assertNewestFirst(t, recent(r20))
	sawAMD := false
	for _, tx := range recent(r20) {
		if tx["wallet_id"] == wdAMD {
			sawAMD = true
		}
	}
	if !sawAMD {
		t.Fatal("dashboard does not span all of the user's wallets")
	}
	_, r3 := getDash("?recent_transactions_limit=3")
	if len(recent(r3)) != 3 || recent(r3)[0]["id"] != recent(r20)[0]["id"] {
		t.Fatal("limit 3 not the newest 3")
	}
	for _, bad := range []string{"0", "21", "-1", "abc", "1.5", ""} {
		_, rb := getDash("?recent_transactions_limit=" + bad)
		expect(t, rb, 422, "VALIDATION_FAILED")
	}
	expect(t, c.do(t, req{Path: "/dashboard", User: d, NoUser: true}), 401, "UNAUTHENTICATED")

	// History of D USD: 11 items, pages of 4.
	var all []map[string]any
	cursor := ""
	pages := 0
	for {
		q := "/wallets/" + wd + "/transactions?limit=4"
		if cursor != "" {
			q += "&cursor=" + cursor
		}
		hr := c.do(t, req{Path: q, User: d})
		expect(t, hr, 200, "")
		var h struct {
			Transactions []map[string]any `json:"transactions"`
			NextCursor   *string          `json:"next_cursor"`
		}
		if err := json.Unmarshal(hr.Body, &h); err != nil {
			t.Fatal(err)
		}
		pages++
		all = append(all, h.Transactions...)
		if h.NextCursor == nil {
			break
		}
		if len(h.Transactions) != 4 || pages > 5 {
			t.Fatalf("page %d has %d items with a next cursor", pages, len(h.Transactions))
		}
		cursor = *h.NextCursor
	}
	if pages != 3 || len(all) != 11 {
		t.Fatalf("history: %d pages, %d items; want 3 pages, 11 items", pages, len(all))
	}
	assertNewestFirst(t, all)
	seen := map[string]bool{}
	dir := map[string]int{}
	for _, it := range all {
		id := it["id"].(string)
		if seen[id] {
			t.Fatalf("duplicate %s across pages", id)
		}
		seen[id] = true
		k := it["type"].(string) + "/" + it["direction"].(string)
		dir[k]++
		if it["type"] == "deposit" && it["counterparty_wallet_id"] != nil {
			t.Fatalf("deposit with counterparty %v", it)
		}
		if it["type"] == "transfer" {
			cp := it["counterparty_wallet_id"]
			if cp != we {
				t.Fatalf("transfer counterparty %v want %s", cp, we)
			}
		}
	}
	if want := map[string]int{"deposit/credit": 4, "transfer/debit": 4, "transfer/credit": 3}; !reflect.DeepEqual(dir, want) {
		t.Fatalf("directions %v, want %v", dir, want)
	}
	if all[0]["balance_after"] != wantUSD {
		t.Fatalf("newest balance_after %v, want %s", all[0]["balance_after"], wantUSD)
	}
	// balance_after chain is consistent from oldest to newest.
	run := int64(0)
	for i := len(all) - 1; i >= 0; i-- {
		amt := minor(t, all[i]["amount"].(string))
		if all[i]["direction"] == "debit" {
			amt = -amt
		}
		run += amt
		if minor(t, all[i]["balance_after"].(string)) != run {
			t.Fatalf("balance_after chain broken at %v (running %d)", all[i], run)
		}
	}
	for _, bad := range []string{"limit=0", "limit=101", "limit=x", "cursor=garbage"} {
		expect(t, c.do(t, req{Path: "/wallets/" + wd + "/transactions?" + bad, User: d}), 422, "VALIDATION_FAILED")
	}
	expect(t, c.do(t, req{Path: "/wallets/" + wd + "/transactions", User: e}), 404, "WALLET_NOT_FOUND")
	t.Logf("dashboard: 2 wallets, default 10 recent newest-first, limit=20 → all 12 (spans USD+AMD), limit=3 → newest 3, limits 0/21/-1/abc/1.5/empty → 422; history: 3 pages (4+4+3) via next_cursor, no duplicates, deposit/credit 4, transfer/debit 4, transfer/credit 3, balance_after chain consistent ending at %s; limit 0/101/x and bad cursor → 422; foreign wallet 404", wantUSD)
}

func testRateLimitREST(t *testing.T, c *client) {
	u := uniq("rl-user")
	w := c.createWallet(t, u, "USD")
	start := time.Now()
	for i := 1; i <= 5; i++ {
		expect(t, c.deposit(t, u, w, fmt.Sprintf("k%d", i), "1.00", "USD"), 201, "")
	}
	r6 := c.deposit(t, u, w, "k6", "1.00", "USD")
	burstTook := time.Since(start)
	expect(t, r6, 429, "RATE_LIMITED")
	ra, err := strconv.Atoi(r6.Header.Get("Retry-After"))
	if err != nil || ra < 1 {
		t.Fatalf("Retry-After %q", r6.Header.Get("Retry-After"))
	}
	// Read endpoints are never limited.
	for i := 0; i < 10; i++ {
		expect(t, c.do(t, req{Path: "/wallets/" + w, User: u}), 200, "")
	}
	// Transfers have their own budget (actor + operation).
	other := c.createWallet(t, uniq("rl-peer"), "USD")
	expect(t, c.transfer(t, u, w, other, "t1", "0.01", "USD"), 201, "")
	// Wait for exactly one emission interval (60/min ⇒ 1 s).
	time.Sleep(1100 * time.Millisecond)
	t0 := time.Now()
	// Replays of completed keys do not consume the allowance.
	for i := 1; i <= 5; i++ {
		rp := c.deposit(t, u, w, fmt.Sprintf("k%d", i), "1.00", "USD")
		if rp.Status != 201 || rp.Header.Get("Idempotent-Replayed") != "true" {
			t.Fatalf("replay k%d: %d %v", i, rp.Status, rp.Header)
		}
	}
	// The refused key's claim was released: k6 now executes fresh.
	r6b := c.deposit(t, u, w, "k6", "1.00", "USD")
	expect(t, r6b, 201, "")
	if r6b.Header.Get("Idempotent-Replayed") == "true" {
		t.Fatal("k6 was replayed; the 429 must not have been stored")
	}
	// The single regenerated token is now used up.
	r7 := c.deposit(t, u, w, "k7", "1.00", "USD")
	window := time.Since(t0)
	expect(t, r7, 429, "RATE_LIMITED")
	if window > 900*time.Millisecond {
		t.Logf("warning: replay window took %s (timing-sensitive)", window)
	}
	if bal := c.balance(t, u, w); bal != "5.99" {
		t.Fatalf("balance %s, want 5.99 (6 deposits of 1.00 − one 0.01 transfer)", bal)
	}
	t.Logf("5 deposits 201 then 6th → 429 RATE_LIMITED Retry-After %d (burst took %s); 10 reads 200 while limited; transfer budget independent (201); after 1.1 s: 5 replays 201 Idempotent-Replayed:true, refused key k6 → 201 fresh (claim released), k7 → 429 (replays consumed nothing; window %s); balance 5.99",
		ra, burstTook.Round(time.Millisecond), window.Round(time.Millisecond))
}

func testRateLimitGRPC(t *testing.T, c *client, g *gclient) {
	a, b := uniq("rlg-a"), uniq("rlg-b")
	wa, wb := c.createWallet(t, a, "USD"), c.createWallet(t, b, "USD")
	expect(t, c.deposit(t, a, wa, "fund", "100.00", "USD"), 201, "")
	ctx, cancel := svcCtx("e2e-rl")
	defer cancel()
	tr := func(k string) (*ledgerv1.TransferResponse, metadata.MD, error) {
		var md metadata.MD
		r, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: k, FromWalletId: wa, ToWalletId: wb, AmountMinor: 100, Currency: "USD"}, grpc.Trailer(&md))
		return r, md, err
	}
	for i := 1; i <= 5; i++ {
		if _, _, err := tr(fmt.Sprintf("g%d", i)); err != nil {
			t.Fatalf("transfer %d: %v", i, err)
		}
	}
	_, md, err := tr("g6")
	if status.Code(err) != codes.ResourceExhausted || trailerCode(md) != "RATE_LIMITED" || len(md.Get("x-retry-after-ms")) != 1 {
		t.Fatalf("6th: %v trailer %v", err, md)
	}
	rp, _, err := tr("g1")
	if err != nil || !rp.Replayed {
		t.Fatalf("replay while limited: %v %v", rp, err)
	}
	if c.balance(t, b, wb) != "5.00" {
		t.Fatal("wrong recipient balance")
	}
	t.Logf("gRPC service e2e-rl: 5 transfers OK, 6th RESOURCE_EXHAUSTED x-error-code RATE_LIMITED x-retry-after-ms %v; replay while limited OK replayed=true; B 5.00", md.Get("x-retry-after-ms"))
}

func testFailClosed(t *testing.T, c *client, g *gclient) {
	u, peer := uniq("fc-user"), uniq("fc-peer")
	w, wp := c.createWallet(t, u, "USD"), c.createWallet(t, peer, "USD")
	expect(t, c.deposit(t, u, w, "f1", "10.00", "USD"), 201, "")
	addr := redisSrv.Addr()
	redisSrv.Close() // miniredis really stopped: the port is closed
	t.Cleanup(func() { _ = redisSrv.Restart() })

	t0 := time.Now()
	r := c.deposit(t, u, w, "f2", "1.00", "USD")
	took := time.Since(t0)
	expect(t, r, 503, "RATE_LIMITER_UNAVAILABLE")
	if r.Header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After %q", r.Header.Get("Retry-After"))
	}
	expect(t, c.transfer(t, u, w, wp, "ft1", "1.00", "USD"), 503, "RATE_LIMITER_UNAVAILABLE")
	// Completed replays need no limiter.
	rp := c.deposit(t, u, w, "f1", "10.00", "USD")
	if rp.Status != 201 || rp.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay while Redis down: %d %s", rp.Status, rp.Body)
	}
	// Reads and readiness unaffected.
	expect(t, c.do(t, req{Path: "/wallets", User: u}), 200, "")
	expect(t, c.do(t, req{Path: "/wallets/" + w, User: u}), 200, "")
	expect(t, c.do(t, req{Path: "/dashboard", User: u}), 200, "")
	expect(t, c.do(t, req{Path: "/wallets/" + w + "/transactions", User: u}), 200, "")
	expect(t, c.do(t, req{Path: "/health/ready"}), 200, "")
	ctx, cancel := svcCtx("e2e-fc")
	defer cancel()
	var md metadata.MD
	_, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "gf1", FromWalletId: w, ToWalletId: wp, AmountMinor: 100, Currency: "USD"}, grpc.Trailer(&md))
	if status.Code(err) != codes.Unavailable || trailerCode(md) != "RATE_LIMITER_UNAVAILABLE" {
		t.Fatalf("gRPC while Redis down: %v %v", err, md)
	}
	if _, err := g.L.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: w}); err != nil {
		t.Fatalf("gRPC read while Redis down: %v", err)
	}
	if c.balance(t, u, w) != "10.00" {
		t.Fatal("money moved while limiter unavailable")
	}

	if err := redisSrv.Restart(); err != nil {
		t.Fatalf("restart miniredis: %v", err)
	}
	if redisSrv.Addr() != addr {
		t.Fatalf("miniredis restarted on %s, was %s", redisSrv.Addr(), addr)
	}
	// Same keys retried after recovery: claims were released.
	var ok bool
	for i := 0; i < 20 && !ok; i++ { // go-redis may need a moment to redial
		r2 := c.deposit(t, u, w, "f2", "1.00", "USD")
		if r2.Status == 201 {
			ok = true
			if r2.Header.Get("Idempotent-Replayed") == "true" {
				t.Fatal("f2 replayed; the 503 must not have been stored")
			}
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !ok {
		t.Fatal("deposit did not recover after miniredis restart")
	}
	if _, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "gf1", FromWalletId: w, ToWalletId: wp, AmountMinor: 100, Currency: "USD"}); err != nil {
		t.Fatalf("gRPC retry after recovery: %v", err)
	}
	if c.balance(t, u, w) != "10.00" { // +1.00 deposit −1.00 transfer
		t.Fatalf("balance after recovery %s", c.balance(t, u, w))
	}
	t.Logf("miniredis stopped: deposit 503 RATE_LIMITER_UNAVAILABLE Retry-After 1 in %s, transfer 503, completed replay 201 replayed, reads/dashboard/history/ready 200, gRPC Transfer UNAVAILABLE x-error-code RATE_LIMITER_UNAVAILABLE, gRPC GetBalance OK; restarted on same addr: same keys execute fresh (claims released)", took.Round(time.Millisecond))
}

func testIdentity(t *testing.T, c *client, g *gclient) {
	expect(t, c.do(t, req{Path: "/wallets"}), 401, "UNAUTHENTICATED")
	expect(t, c.do(t, req{Path: "/wallets", User: "system"}), 401, "UNAUTHENTICATED")
	expect(t, c.do(t, req{Path: "/wallets", User: "bad id!"}), 401, "UNAUTHENTICATED")
	w := c.createWallet(t, uniq("id-u"), "USD")
	expect(t, c.do(t, req{Method: http.MethodPost, Path: "/wallets/" + w + "/deposits", Key: "x", Body: `{"amount":"1.00","currency":"USD"}`}), 401, "UNAUTHENTICATED")
	var got []string
	for _, svc := range []string{"intruder", "", "BILLING"} {
		ctx, cancel := svcCtx(svc)
		var md metadata.MD
		_, err := g.L.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: aliceUSD}, grpc.Trailer(&md))
		cancel()
		if status.Code(err) != codes.Unauthenticated || trailerCode(md) != "UNAUTHENTICATED" {
			t.Fatalf("service %q: %v %v", svc, err, md)
		}
		got = append(got, fmt.Sprintf("%q→Unauthenticated", svc))
	}
	ctx, cancel := svcCtx("intruder")
	defer cancel()
	var md metadata.MD
	_, err := g.L.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "i1", FromWalletId: aliceUSD, ToWalletId: bobUSD, AmountMinor: 1, Currency: "USD"}, grpc.Trailer(&md))
	if status.Code(err) != codes.Unauthenticated || trailerCode(md) != "UNAUTHENTICATED" {
		t.Fatalf("Transfer by intruder: %v", err)
	}
	if c.balance(t, "alice", aliceUSD) != "1500.00" {
		t.Fatal("alice balance changed")
	}
	t.Logf("REST: missing / system / malformed X-User-Id → 401 UNAUTHENTICATED (also on a deposit); gRPC: %s; Transfer by intruder Unauthenticated, no money moved", strings.Join(got, ", "))
}

func testTransportGuards(t *testing.T, c *client) {
	u := uniq("guard")
	w := c.createWallet(t, u, "USD")
	port := c.base[strings.LastIndex(c.base[:strings.Index(c.base, "/api")], ":")+1 : strings.Index(c.base, "/api")]
	// Forged Host (DNS rebinding) → 421, before identity/body/idempotency.
	expect(t, c.do(t, req{Path: "/wallets", User: u, Host: "attacker.example:" + port}), 421, "HOST_NOT_ALLOWED")
	expect(t, c.do(t, req{Path: "/health/live", Host: "127.0.0.1.attacker.example"}), 421, "HOST_NOT_ALLOWED")
	fd := c.do(t, req{Method: http.MethodPost, Path: "/wallets/" + w + "/deposits", User: u, Key: "h1", Host: "attacker.example", Body: `{"amount":"1.00","currency":"USD"}`})
	expect(t, fd, 421, "HOST_NOT_ALLOWED")
	ld := c.deposit(t, u, w, "h1", "1.00", "USD") // the 421 claimed no key
	if ld.Status != 201 || ld.Header.Get("Idempotent-Replayed") == "true" {
		t.Fatalf("deposit after 421: %d %v", ld.Status, ld.Header)
	}
	expect(t, c.do(t, req{Path: "/wallets", User: u, Host: "localhost:" + port}), 200, "")
	// 413: body over 64 KiB.
	big := `{"from_wallet_id":"` + w + `","to_wallet_id":"` + aliceUSD + `","amount":"1.00","currency":"USD","reference":"` + strings.Repeat("a", 70*1024) + `"}`
	r413 := c.do(t, req{Method: http.MethodPost, Path: "/transfers", User: u, Key: "big", Body: big})
	expect(t, r413, 413, "PAYLOAD_TOO_LARGE")
	// 415: wrong / missing content type.
	expect(t, c.do(t, req{Method: http.MethodPost, Path: "/transfers", User: u, Key: "ct", Body: `{}`, ContentType: "text/plain"}), 415, "UNSUPPORTED_MEDIA_TYPE")
	expect(t, c.do(t, req{Method: http.MethodPost, Path: "/wallets", User: u, Body: `{"currency":"EUR"}`, ContentType: "application/x-www-form-urlencoded"}), 415, "UNSUPPORTED_MEDIA_TYPE")
	// JSON policy samples.
	expect(t, c.do(t, req{Method: http.MethodPost, Path: "/wallets/" + w + "/deposits", User: u, Key: "j1", Body: `{"amount":1.00,"currency":"USD"}`}), 422, "")
	expect(t, c.do(t, req{Method: http.MethodPost, Path: "/wallets/" + w + "/deposits", User: u, Key: "j2", Body: `{"amount":"1.00","amount":"2.00","currency":"USD"}`}), 400, "MALFORMED_JSON")
	expect(t, c.do(t, req{Method: http.MethodPost, Path: "/wallets/" + w + "/deposits", User: u, Key: "j3", Body: `{"amount":"1.005","currency":"USD"}`}), 422, "INVALID_AMOUNT")
	expect(t, c.do(t, req{Path: "/no-such-route", User: u}), 404, "ROUTE_NOT_FOUND")
	if bal := c.balance(t, u, w); bal != "1.00" {
		t.Fatalf("balance %s after refusals", bal)
	}
	t.Logf("Host attacker.example / 127.0.0.1.attacker.example → 421 HOST_NOT_ALLOWED (deposit refused, key not claimed: later 201 fresh); localhost Host 200; 70 KiB body → 413 PAYLOAD_TOO_LARGE; text/plain and form content types → 415; number amount 422, duplicate key 400 MALFORMED_JSON, 1.005 USD 422 INVALID_AMOUNT; unknown route 404")
}

func testPrune(t *testing.T, c *client) {
	a, b := uniq("pr-a"), uniq("pr-b")
	wa, wb := c.createWallet(t, a, "USD"), c.createWallet(t, b, "USD")
	expect(t, c.deposit(t, a, wa, "pd", "20.00", "USD"), 201, "")
	ok := c.transfer(t, a, wa, wb, "p-ok", "7.00", "USD")
	expect(t, ok, 201, "")
	rej := c.transfer(t, a, wa, wb, "p-rej", "99.00", "USD")
	expect(t, rej, 422, "INSUFFICIENT_FUNDS")

	// Nothing is older than the minimum retention yet.
	dry := runWallet(t, "cli-prune-dry-run", nil, "prune", "-older-than", "1h", "-dry-run")
	if dry.Code != 0 || !strings.Contains(dry.Output, `"compacted":0`) {
		t.Fatalf("dry run: %d %s", dry.Code, dry.Output)
	}
	// Fixture time travel: age these three records by 2 h. completed_at is
	// guarded by a trigger, so the owner disables it for this one statement
	// inside a transaction (test fixture only; no production code involved).
	conn := ownerConn(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{
		`ALTER TABLE idempotency_records DISABLE TRIGGER idempotency_guard_update`,
		`UPDATE idempotency_records SET completed_at = completed_at - interval '2 hours' WHERE scope = 'user:` + a + `' AND idempotency_key IN ('pd','p-ok','p-rej')`,
		`ALTER TABLE idempotency_records ENABLE TRIGGER idempotency_guard_update`,
	} {
		if _, err := tx.Exec(ctx, s); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("%s: %v", s, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	pr := runWallet(t, "cli-prune", nil, "prune", "-older-than", "1h")
	if pr.Code != 0 || !strings.Contains(pr.Output, `"compacted":3`) {
		t.Fatalf("prune: %d %s", pr.Code, pr.Output)
	}
	if n := countRows(t, `SELECT count(*) FROM idempotency_records WHERE scope = $1 AND compacted_at IS NOT NULL AND outcome_data IS NULL`, "user:"+a); n != 3 {
		t.Fatalf("compacted rows %d, want 3", n)
	}
	if n := countRows(t, `SELECT count(*) FROM idempotency_records WHERE compacted_at IS NOT NULL AND scope <> $1`, "user:"+a); n != 0 {
		t.Fatalf("prune compacted %d records younger than the retention", n)
	}
	// Replay of compacted keys: rebuilt from the ledger / stored error code.
	rp := c.transfer(t, a, wa, wb, "p-ok", "7.00", "USD")
	expect(t, rp, 201, "")
	if rp.Header.Get("Idempotent-Replayed") != "true" || !jsonEqual(rp.Body, ok.Body) {
		t.Fatalf("compacted replay %v\n%s\nvs original\n%s", rp.Header, rp.Body, ok.Body)
	}
	rr := c.transfer(t, a, wa, wb, "p-rej", "99.00", "USD")
	expect(t, rr, 422, "INSUFFICIENT_FUNDS")
	if rr.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatal("compacted rejection not replayed")
	}
	dr := c.deposit(t, a, wa, "pd", "20.00", "USD")
	if dr.Status != 201 || dr.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("compacted deposit replay %d %s", dr.Status, dr.Body)
	}
	expect(t, c.transfer(t, a, wa, wb, "p-ok", "7.01", "USD"), 422, "IDEMPOTENCY_KEY_REUSED")
	if c.balance(t, a, wa) != "13.00" || c.balance(t, b, wb) != "7.00" {
		t.Fatal("compacted replay moved money")
	}
	again := runWallet(t, "cli-prune-again", nil, "prune", "-older-than", "1h")
	if again.Code != 0 || !strings.Contains(again.Output, `"compacted":0`) {
		t.Fatalf("second prune: %d %s", again.Code, again.Output)
	}
	t.Logf("prune -dry-run compacted 0; after aging 3 records by 2h: prune -older-than 1h compacted 3 (exit 0, %s), only those; replay of compacted transfer → 201 Idempotent-Replayed:true body identical to original; compacted rejection → 422 INSUFFICIENT_FUNDS replayed; compacted deposit replayed; different amount → 422 IDEMPOTENCY_KEY_REUSED; second prune compacted 0", pr.Took.Round(time.Millisecond))
}

func testAudit(t *testing.T) {
	q := `SELECT count(*) FROM audit_logs WHERE error_code = $1`
	var parts []string
	for _, code := range []string{"RATE_LIMITED", "RATE_LIMITER_UNAVAILABLE", "PAYLOAD_TOO_LARGE", "HOST_NOT_ALLOWED", "UNAUTHENTICATED", "INSUFFICIENT_FUNDS", "IDEMPOTENCY_KEY_REUSED"} {
		n := countRows(t, q, code)
		if n < 1 {
			t.Errorf("no audit row with error_code %s", code)
		}
		parts = append(parts, fmt.Sprintf("%s=%d", code, n))
	}
	n := countRows(t, `SELECT count(*) FROM audit_logs WHERE outcome = 'replayed'`)
	if n < 1 {
		t.Error("no replayed audit rows")
	}
	parts = append(parts, fmt.Sprintf("replayed=%d", n))
	n = countRows(t, `SELECT count(*) FROM audit_logs WHERE channel = 'grpc'`)
	parts = append(parts, fmt.Sprintf("grpc rows=%d", n))
	t.Logf("audit_logs: %s", strings.Join(parts, ", "))
}

func testShutdown(t *testing.T, sp *serveProc, c *client, g *gclient) {
	u := uniq("sd")
	w := c.createWallet(t, u, "USD")
	// In-flight request: headers + half the body now, the rest during the drain.
	body := `{"amount":"3.00","currency":"USD","reference":"in-flight"}`
	var dialer net.Dialer
	conn, err := dialer.DialContext(context.Background(), "tcp", sp.RESTAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	head := fmt.Sprintf("POST /api/v1/wallets/%s/deposits HTTP/1.1\r\nHost: %s\r\nX-User-Id: %s\r\nIdempotency-Key: sd1\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", w, sp.RESTAddr, u, len(body))
	if _, err := conn.Write([]byte(head + body[:10])); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond) // the handler is now running (reading the body)

	sigAt := time.Now()
	if err := sp.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	// Readiness flips to 503 during the drain delay; liveness stays 200.
	var readyAt time.Duration
	for i := 0; i < 40; i++ {
		r := c.do(t, req{Path: "/health/ready"})
		if r.Status == 503 {
			readyAt = time.Since(sigAt)
			m := r.json(t)
			chk, _ := m["checks"].(map[string]any)
			if m["code"] != "SERVICE_UNAVAILABLE" || chk["shutdown"] != "draining" {
				t.Fatalf("not-ready body %s", r.Body)
			}
			leg := c.do(t, req{Path: "/health"})
			if leg.Status != 503 {
				t.Fatalf("legacy /health during drain: %d", leg.Status)
			}
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if readyAt == 0 {
		t.Fatal("readiness never turned 503")
	}
	expect(t, c.do(t, req{Path: "/health/live"}), 200, "")
	ctx, cancel := svcCtx("")
	hr, err := healthpb.NewHealthClient(g.conn).Check(ctx, &healthpb.HealthCheckRequest{})
	cancel()
	if err != nil || hr.Status != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("gRPC health during drain: %v %v", hr, err)
	}
	// Finish the in-flight request after the drain delay (2 s), i.e. while
	// http.Server.Shutdown is already waiting for it.
	time.Sleep(2500*time.Millisecond - time.Since(sigAt))
	if _, err := conn.Write([]byte(body[10:])); err != nil {
		t.Fatalf("finishing in-flight body: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("in-flight response: %v", err)
	}
	_ = res.Body.Close()
	if res.StatusCode != 201 {
		t.Fatalf("in-flight deposit status %d", res.StatusCode)
	}
	finishedAt := time.Since(sigAt)
	code, exited := sp.Wait(20 * time.Second)
	exitAt := time.Since(sigAt)
	if !exited {
		t.Fatal("serve did not exit within 20 s of SIGTERM")
	}
	if code != 0 {
		t.Fatalf("serve exit code %d\n%s", code, sp.Log())
	}
	logs := sp.Log()
	for _, want := range []string{`"shutdown signal received"`, `"shutdown complete"`, `"forced":false`} {
		if !strings.Contains(logs, want) {
			t.Fatalf("serve log lacks %s", want)
		}
	}
	// New connections are refused after exit; the in-flight deposit committed.
	dctx, dcancel := context.WithTimeout(context.Background(), time.Second)
	defer dcancel()
	if c2, err := dialer.DialContext(dctx, "tcp", sp.RESTAddr); err == nil {
		_ = c2.Close()
		t.Fatal("REST listener still accepting after exit")
	}
	if n := countRows(t, `SELECT count(*) FROM idempotency_records WHERE scope = $1 AND idempotency_key = 'sd1' AND status = 'completed'`, "user:"+u); n != 1 {
		t.Fatalf("in-flight deposit not committed (%d)", n)
	}
	t.Logf("SIGTERM: /health/ready + /health 503 (shutdown=draining) after %s, live 200, gRPC health NOT_SERVING; in-flight deposit body completed at %s → 201 committed; serve exit 0 at %s; log: shutdown complete forced=false; listener closed",
		readyAt.Round(time.Millisecond), finishedAt.Round(time.Millisecond), exitAt.Round(time.Millisecond))
}

// ---------------------------------------------------------------- helpers

func countRows(t *testing.T, q string, args ...any) int {
	t.Helper()
	conn := ownerConn(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var n int
	if err := conn.QueryRow(ctx, q, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func jsonEqual(a, b []byte) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

func assertNewestFirst(t *testing.T, items []map[string]any) {
	t.Helper()
	var prev time.Time
	for i, it := range items {
		s, _ := it["created_at"].(string)
		ts, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatalf("created_at %q: %v", s, err)
		}
		if i > 0 && ts.After(prev) {
			t.Fatalf("item %d newer than item %d", i, i-1)
		}
		prev = ts
	}
}

func minor(t *testing.T, s string) int64 {
	t.Helper()
	whole, frac, _ := strings.Cut(s, ".")
	n, err := strconv.ParseInt(whole+frac, 10, 64)
	if err != nil {
		t.Fatalf("amount %q: %v", s, err)
	}
	return n
}
