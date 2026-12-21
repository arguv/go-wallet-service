package grpc_test

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/idgen"
	"github.com/arguv/go-wallet-service/internal/server"
	"github.com/arguv/go-wallet-service/internal/testsupport/apptest"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	grpct "github.com/arguv/go-wallet-service/internal/transport/grpc"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

func svcCtx(t *testing.T, kv ...string) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(kv...))
}

func billing(t *testing.T, kv ...string) context.Context {
	return svcCtx(t, append([]string{"x-service-name", "billing"}, kv...)...)
}

// wallet creates and funds a customer wallet through the use cases.
func wallet(t *testing.T, f *apptest.Fixture, owner string, cur domain.Currency, fund int64) string {
	t.Helper()
	a, _ := app.NewUserActor(owner)
	call := app.Call{Actor: a, RequestID: "setup", Channel: app.ChannelCLI}
	w, err := f.Setup.CreateWallet(context.Background(), call, app.CreateWalletCommand{Currency: cur})
	if err != nil {
		t.Fatal(err)
	}
	if fund > 0 {
		if _, err := f.Setup.Deposit(context.Background(), call, app.DepositCommand{IdempotencyKey: "fund-" + string(w.ID),
			WalletID: w.ID, Amount: domain.Money{AmountMinor: fund, Currency: cur}}); err != nil {
			t.Fatal(err)
		}
	}
	return string(w.ID)
}

type callMD struct{ header, trailer metadata.MD }

func opts(m *callMD) []grpclib.CallOption {
	return []grpclib.CallOption{grpclib.Header(&m.header), grpclib.Trailer(&m.trailer)}
}

func wantCode(t *testing.T, err error, c codes.Code, app domain.ErrorCode, m callMD) {
	t.Helper()
	if status.Code(err) != c {
		t.Fatalf("code = %v (%v), want %v", status.Code(err), err, c)
	}
	if got := m.trailer.Get("x-error-code"); len(got) != 1 || got[0] != string(app) {
		t.Fatalf("x-error-code = %v, want %s", got, app)
	}
}

func TestLedgerMethods(t *testing.T) {
	f := apptest.New(t, apptest.Options{})
	a := wallet(t, f, "alice", domain.USD, 10_000)
	b := wallet(t, f, "bob", domain.USD, 0)
	j := wallet(t, f, "bob", domain.JPY, 0)

	var m callMD
	bal, err := f.Ledger.GetBalance(billing(t, "x-request-id", "rid-g1"), &ledgerv1.GetBalanceRequest{WalletId: strings.ToLower(a)}, opts(&m)...)
	if err != nil || bal.GetBalanceMinor() != 10_000 || bal.GetScale() != 2 || bal.GetCurrency() != "USD" || bal.GetStatus() != "active" || bal.GetWalletId() != a {
		t.Fatalf("GetBalance = %v, %v", bal, err)
	}
	if got := m.header.Get("x-request-id"); len(got) != 1 || got[0] != "rid-g1" {
		t.Fatalf("x-request-id header = %v", got)
	}
	if jb, err := f.Ledger.GetBalance(billing(t), &ledgerv1.GetBalanceRequest{WalletId: j}); err != nil || jb.GetScale() != 0 {
		t.Fatalf("JPY scale: %v %v", jb, err)
	}

	req := &ledgerv1.TransferRequest{IdempotencyKey: "g-1", FromWalletId: a, ToWalletId: b, AmountMinor: 2_500, Currency: "USD",
		Reference: "invoice-7", Metadata: map[string]string{"order": "7"}}
	m = callMD{}
	tr, err := f.Ledger.Transfer(billing(t), req, opts(&m)...)
	if err != nil || tr.GetReplayed() || tr.GetTransaction().GetAmountMinor() != 2_500 ||
		tr.GetTransaction().GetType() != ledgerv1.TransactionType_TRANSACTION_TYPE_TRANSFER ||
		tr.GetTransaction().GetMetadata()["order"] != "7" || tr.GetTransaction().GetFromWalletId() != a {
		t.Fatalf("Transfer = %v, %v", tr, err)
	}
	if len(m.header.Get("idempotent-replayed")) != 0 {
		t.Fatal("first execution marked as replay")
	}
	// replay: same transaction, replayed=true and header
	m = callMD{}
	tr2, err := f.Ledger.Transfer(billing(t), req, opts(&m)...)
	if err != nil || !tr2.GetReplayed() || tr2.GetTransaction().GetId() != tr.GetTransaction().GetId() {
		t.Fatalf("replay = %v, %v", tr2, err)
	}
	if got := m.header.Get("idempotent-replayed"); len(got) != 1 || got[0] != "true" {
		t.Fatalf("idempotent-replayed = %v", got)
	}
	// same key, different command ⇒ FAILED_PRECONDITION / IDEMPOTENCY_KEY_REUSED
	m = callMD{}
	_, err = f.Ledger.Transfer(billing(t), &ledgerv1.TransferRequest{IdempotencyKey: "g-1", FromWalletId: a, ToWalletId: b,
		AmountMinor: 1, Currency: "USD"}, opts(&m)...)
	wantCode(t, err, codes.FailedPrecondition, domain.CodeIdempotencyKeyReused, m)
	// a different service is a different scope: the same key executes again
	tr3, err := f.Ledger.Transfer(svcCtx(t, "x-service-name", "payouts"), req)
	if err != nil || tr3.GetReplayed() || tr3.GetTransaction().GetId() == tr.GetTransaction().GetId() {
		t.Fatalf("other scope = %v, %v", tr3, err)
	}

	// GetTransaction: transfers and deposits; deposits hide the system wallet
	got, err := f.Ledger.GetTransaction(billing(t), &ledgerv1.GetTransactionRequest{TransactionId: tr.GetTransaction().GetId()})
	if err != nil || got.GetTransaction().GetId() != tr.GetTransaction().GetId() || !got.GetTransaction().GetCreatedAt().IsValid() {
		t.Fatalf("GetTransaction = %v, %v", got, err)
	}
	var depID string
	if err := f.DB.Owner.QueryRow(context.Background(), "SELECT id FROM transactions WHERE type = 'deposit' AND to_wallet_id = $1", a).Scan(&depID); err != nil {
		t.Fatal(err)
	}
	dep, err := f.Ledger.GetTransaction(billing(t), &ledgerv1.GetTransactionRequest{TransactionId: depID})
	if err != nil || dep.GetTransaction().GetType() != ledgerv1.TransactionType_TRANSACTION_TYPE_DEPOSIT || dep.GetTransaction().GetFromWalletId() != "" {
		t.Fatalf("deposit = %v, %v", dep, err)
	}

	// error mapping with x-error-code trailers
	cases := []struct {
		name string
		call func(ctx context.Context, o ...grpclib.CallOption) error
		code codes.Code
		app  domain.ErrorCode
	}{
		// QA-1 (03 §5.4): malformed proto ids are INVALID_ARGUMENT / VALIDATION_FAILED;
		// canonical but unknown ids stay NOT_FOUND.
		{"malformed wallet id", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: "nope"}, o...)
			return err
		}, codes.InvalidArgument, domain.CodeValidationFailed},
		{"empty wallet id", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetBalance(ctx, &ledgerv1.GetBalanceRequest{}, o...)
			return err
		}, codes.InvalidArgument, domain.CodeValidationFailed},
		{"wallet id with alias letter", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: "01J0SEEDA0000000000000084O"}, o...)
			return err
		}, codes.InvalidArgument, domain.CodeValidationFailed},
		{"wallet id out of ULID range", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: "8ZZZZZZZZZZZZZZZZZZZZZ0840"}, o...)
			return err
		}, codes.InvalidArgument, domain.CodeValidationFailed},
		{"unknown wallet", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: "01J0ZZZZZZZZZZZZZZZZZZZZZZ"}, o...)
			return err
		}, codes.NotFound, domain.CodeWalletNotFound},
		{"lower-case wallet id normalizes", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: "01j0zzzzzzzzzzzzzzzzzzzzzz"}, o...)
			return err
		}, codes.NotFound, domain.CodeWalletNotFound},
		{"malformed transaction id", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetTransaction(ctx, &ledgerv1.GetTransactionRequest{TransactionId: "nope"}, o...)
			return err
		}, codes.InvalidArgument, domain.CodeValidationFailed},
		{"empty transaction id", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetTransaction(ctx, &ledgerv1.GetTransactionRequest{}, o...)
			return err
		}, codes.InvalidArgument, domain.CodeValidationFailed},
		{"bad to wallet id", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "w2", FromWalletId: a, ToWalletId: "nope", AmountMinor: 1, Currency: "USD"}),
			codes.InvalidArgument, domain.CodeValidationFailed},
		{"system wallet hidden", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetBalance(ctx, &ledgerv1.GetBalanceRequest{WalletId: string(domain.SystemWalletID(domain.USD))}, o...)
			return err
		}, codes.NotFound, domain.CodeWalletNotFound},
		{"unknown transaction", func(ctx context.Context, o ...grpclib.CallOption) error {
			_, err := f.Ledger.GetTransaction(ctx, &ledgerv1.GetTransactionRequest{TransactionId: b}, o...)
			return err
		}, codes.NotFound, domain.CodeTransactionNotFound},
		{"zero amount", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "z", FromWalletId: a, ToWalletId: b, Currency: "USD"}),
			codes.InvalidArgument, domain.CodeInvalidAmount},
		{"negative amount", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "n", FromWalletId: a, ToWalletId: b, AmountMinor: -5, Currency: "USD"}),
			codes.InvalidArgument, domain.CodeInvalidAmount},
		{"over the limit", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "o", FromWalletId: a, ToWalletId: b, AmountMinor: 100_000_001, Currency: "USD"}),
			codes.InvalidArgument, domain.CodeAmountLimitExceeded},
		{"unsupported currency", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "c", FromWalletId: a, ToWalletId: b, AmountMinor: 1, Currency: "usd"}),
			codes.InvalidArgument, domain.CodeUnsupportedCurrency},
		{"missing key", transfer(f, &ledgerv1.TransferRequest{FromWalletId: a, ToWalletId: b, AmountMinor: 1, Currency: "USD"}),
			codes.InvalidArgument, domain.CodeIdempotencyKeyMissing},
		{"invalid key", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "has space", FromWalletId: a, ToWalletId: b, AmountMinor: 1, Currency: "USD"}),
			codes.InvalidArgument, domain.CodeIdempotencyKeyInvalid},
		{"bad wallet id", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "w", FromWalletId: "x", ToWalletId: b, AmountMinor: 1, Currency: "USD"}),
			codes.InvalidArgument, domain.CodeValidationFailed},
		{"same wallet", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "s", FromWalletId: a, ToWalletId: a, AmountMinor: 1, Currency: "USD"}),
			codes.InvalidArgument, domain.CodeSameWalletTransfer},
		{"insufficient funds", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "i", FromWalletId: b, ToWalletId: a, AmountMinor: 10_000_000, Currency: "USD"}),
			codes.FailedPrecondition, domain.CodeInsufficientFunds},
		{"currency mismatch", transfer(f, &ledgerv1.TransferRequest{IdempotencyKey: "m", FromWalletId: a, ToWalletId: j, AmountMinor: 1, Currency: "USD"}),
			codes.FailedPrecondition, domain.CodeCurrencyMismatch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var m callMD
			wantCode(t, c.call(billing(t), opts(&m)...), c.code, c.app, m)
		})
	}
}

func transfer(f *apptest.Fixture, r *ledgerv1.TransferRequest) func(ctx context.Context, o ...grpclib.CallOption) error {
	return func(ctx context.Context, o ...grpclib.CallOption) error {
		_, err := f.Ledger.Transfer(ctx, r, o...)
		return err
	}
}

// R-ID-5, R-T-4: dev identity via x-service-name and the allowlist; refusals
// of Transfer are audited without an actor scope.
func TestDevIdentity(t *testing.T) {
	f := apptest.New(t, apptest.Options{})
	a := wallet(t, f, "alice", domain.USD, 100)
	cases := []struct {
		name string
		md   []string
	}{
		{"missing", nil},
		{"not on allowlist", []string{"x-service-name", "ledger-admin"}},
		{"invalid grammar", []string{"x-service-name", "Billing"}},
		{"empty", []string{"x-service-name", ""}},
		{"duplicate", []string{"x-service-name", "billing", "x-service-name", "payouts"}},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rid := "rid-unauth-" + strconv.Itoa(i)
			var m callMD
			_, err := f.Ledger.GetBalance(svcCtx(t, append([]string{"x-request-id", rid}, c.md...)...), &ledgerv1.GetBalanceRequest{WalletId: a}, opts(&m)...)
			wantCode(t, err, codes.Unauthenticated, domain.CodeUnauthenticated, m)
			m = callMD{}
			_, err = f.Ledger.Transfer(svcCtx(t, append([]string{"x-request-id", rid}, c.md...)...),
				&ledgerv1.TransferRequest{IdempotencyKey: "k-" + rid, FromWalletId: a, ToWalletId: a, AmountMinor: 1, Currency: "USD"}, opts(&m)...)
			wantCode(t, err, codes.Unauthenticated, domain.CodeUnauthenticated, m)
			if n := f.Count(t, `SELECT count(*) FROM audit_logs WHERE request_id = $1 AND operation = 'transfer' AND outcome = 'refused'
				AND error_code = 'UNAUTHENTICATED' AND actor_scope IS NULL AND channel = 'grpc' AND idempotency_key = $2`, rid, "k-"+rid); n != 1 {
				t.Fatalf("audit rows = %d", n)
			}
			if n := f.Count(t, `SELECT count(*) FROM audit_logs WHERE request_id = $1`, rid); n != 1 {
				t.Fatalf("reads must not be audited: %d rows", n)
			}
		})
	}
	// health is exempt from identity
	hc := healthpb.NewHealthClient(f.Conn)
	if r, err := hc.Check(svcCtx(t), &healthpb.HealthCheckRequest{Service: grpct.ServiceName}); err != nil || r.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("health without identity: %v %v", r, err)
	}
	// a custom allowlist replaces the default
	g := apptest.New(t, apptest.Options{Allowlist: []string{"ops"}})
	var m callMD
	_, err := g.Ledger.GetBalance(svcCtx(t, "x-service-name", "billing"), &ledgerv1.GetBalanceRequest{WalletId: a}, opts(&m)...)
	wantCode(t, err, codes.Unauthenticated, domain.CodeUnauthenticated, m)
	if _, err := g.Ledger.GetBalance(svcCtx(t, "x-service-name", "ops"), &ledgerv1.GetBalanceRequest{WalletId: "01J0SEEDA00000000000000840"}); status.Code(err) != codes.NotFound {
		t.Fatalf("allowlisted ops: %v", err)
	}
}

// auditSettle is how long a count must stay at its expected value after
// reaching it, so that a late duplicate write from stats.End is still caught.
const auditSettle = 200 * time.Millisecond

// exactlyEventually waits (up to 5 s) until the count query returns want,
// fails at once if it ever exceeds want, and then re-checks after
// auditSettle that it is still exactly want. Audit rows written by the
// gRPC stats handler land after the client already has its status (REV-8).
func exactlyEventually(t *testing.T, f *apptest.Fixture, what string, want int64, query string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		n := f.Count(t, query, args...)
		if n > want {
			t.Fatalf("%s = %d, want exactly %d", what, n, want)
		}
		if n == want {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s = %d, want %d (timed out after 5s)", what, n, want)
		}
		time.Sleep(15 * time.Millisecond)
	}
	time.Sleep(auditSettle)
	if n := f.Count(t, query, args...); n != want {
		t.Fatalf("%s = %d after settle, want exactly %d", what, n, want)
	}
}

// R-G-3: message size cap, panic ⇒ INTERNAL (audited), rate limit ⇒
// RESOURCE_EXHAUSTED with x-retry-after-ms, limiter down ⇒ UNAVAILABLE.
func TestLimitsPanicAndRateLimit(t *testing.T) {
	panicOn := "never"
	f := apptest.New(t, apptest.Options{Hooks: hookFunc(func(_ context.Context, s app.Step) error {
		if string(s) == panicOn {
			panic("boom: secret internals")
		}
		return nil
	})})
	a := wallet(t, f, "alice", domain.USD, 100_000)
	b := wallet(t, f, "bob", domain.USD, 0)

	big := map[string]string{"blob": strings.Repeat("x", grpct.MaxRecvMsgSize)}
	_, err := f.Ledger.Transfer(billing(t, "x-request-id", "rid-gbig"), &ledgerv1.TransferRequest{IdempotencyKey: "big", FromWalletId: a,
		ToWalletId: b, AmountMinor: 1, Currency: "USD", Metadata: big})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized message: %v", err)
	}
	// REV-1: the refusal happens before any interceptor; the stats handler
	// audits it exactly once (actor unknown, key unread).
	// REV-8/REV-4: that row is written from stats.End, after the status was
	// already sent, so poll for it and then prove it stays exactly one.
	exactlyEventually(t, f, "oversize audit rows", 1, `SELECT count(*) FROM audit_logs WHERE request_id = 'rid-gbig' AND operation = 'transfer'
		AND outcome = 'refused' AND error_code = 'PAYLOAD_TOO_LARGE' AND channel = 'grpc' AND actor_scope IS NULL AND COALESCE(idempotency_key, '') = ''`)
	exactlyEventually(t, f, "oversize total audit rows", 1, `SELECT count(*) FROM audit_logs WHERE request_id = 'rid-gbig'`)
	// without a valid x-request-id a fresh id is generated; still one row
	before := f.Count(t, `SELECT count(*) FROM audit_logs WHERE error_code = 'PAYLOAD_TOO_LARGE'`)
	_, err = f.Ledger.Transfer(billing(t, "x-request-id", "bad id!"), &ledgerv1.TransferRequest{IdempotencyKey: "big2", FromWalletId: a,
		ToWalletId: b, AmountMinor: 1, Currency: "USD", Metadata: big})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized message: %v", err)
	}
	exactlyEventually(t, f, "oversize audit rows (generated id)", before+1,
		`SELECT count(*) FROM audit_logs WHERE error_code = 'PAYLOAD_TOO_LARGE' AND request_id <> 'bad id!'`)
	// oversized reads are refused but not audited
	_, err = f.Ledger.GetBalance(billing(t, "x-request-id", "rid-gbigread"), &ledgerv1.GetBalanceRequest{WalletId: strings.Repeat("x", grpct.MaxRecvMsgSize)})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized read: %v", err)
	}
	exactlyEventually(t, f, "oversized read audit rows", 0, `SELECT count(*) FROM audit_logs WHERE request_id = 'rid-gbigread'`)

	panicOn = string(app.StepAfterClaim)
	var m callMD
	_, err = f.Ledger.Transfer(billing(t, "x-request-id", "rid-gpanic"), &ledgerv1.TransferRequest{IdempotencyKey: "p", FromWalletId: a,
		ToWalletId: b, AmountMinor: 1, Currency: "USD"}, opts(&m)...)
	wantCode(t, err, codes.Internal, domain.CodeInternal, m)
	if strings.Contains(err.Error(), "secret") {
		t.Fatalf("leaked: %v", err)
	}
	if n := f.Count(t, `SELECT count(*) FROM audit_logs WHERE request_id = 'rid-gpanic' AND outcome = 'failed' AND error_code = 'INTERNAL'
		AND actor_scope = 'service:billing'`); n != 1 {
		t.Fatalf("panic audit rows = %d", n)
	}
	panicOn = "never"

	for i := range 5 {
		if _, err := f.Ledger.Transfer(billing(t), &ledgerv1.TransferRequest{IdempotencyKey: "rl-" + strconv.Itoa(i), FromWalletId: a,
			ToWalletId: b, AmountMinor: 1, Currency: "USD"}); err != nil {
			t.Fatalf("burst %d: %v", i, err)
		}
	}
	m = callMD{}
	_, err = f.Ledger.Transfer(billing(t, "x-request-id", "rid-grl"), &ledgerv1.TransferRequest{IdempotencyKey: "rl-f", FromWalletId: a,
		ToWalletId: b, AmountMinor: 1, Currency: "USD"}, opts(&m)...)
	wantCode(t, err, codes.ResourceExhausted, domain.CodeRateLimited, m)
	// a handler-level RESOURCE_EXHAUSTED is audited once, not again by the stats handler
	exactlyEventually(t, f, "rate-limit audit rows", 1, `SELECT count(*) FROM audit_logs WHERE request_id = 'rid-grl'`)
	if ra := m.trailer.Get("x-retry-after-ms"); len(ra) != 1 || ra[0] == "0" {
		t.Fatalf("x-retry-after-ms = %v", ra)
	}
	// reads never touch the limiter
	if _, err := f.Ledger.GetBalance(billing(t), &ledgerv1.GetBalanceRequest{WalletId: a}); err != nil {
		t.Fatal(err)
	}
	f.Redis.Stop()
	m = callMD{}
	_, err = f.Ledger.Transfer(svcCtx(t, "x-service-name", "payouts"), &ledgerv1.TransferRequest{IdempotencyKey: "down", FromWalletId: a,
		ToWalletId: b, AmountMinor: 1, Currency: "USD"}, opts(&m)...)
	wantCode(t, err, codes.Unavailable, domain.CodeRateLimiterUnavailable, m)
	if ra := m.trailer.Get("x-retry-after-ms"); len(ra) != 1 || ra[0] != "1000" {
		t.Fatalf("x-retry-after-ms = %v", ra)
	}
}

type hookFunc func(ctx context.Context, s app.Step) error

func (h hookFunc) Step(ctx context.Context, s app.Step) error { return h(ctx, s) }

// R-G-1: health SERVING/NOT_SERVING and reflection only when enabled, over a
// real loopback TCP listener (dev identity requires loopback).
func TestHealthReflectionOverTCP(t *testing.T) {
	f := apptest.New(t, apptest.Options{})
	for _, refl := range []bool{true, false} {
		gs, err := grpct.NewServer(grpct.Config{Service: f.Svc, Inflight: &server.Inflight{}, IDs: idgen.New(),
			Allowlist: []string{"billing"}, Reflection: refl})
		if err != nil {
			t.Fatal(err)
		}
		_, hasRefl := gs.GRPC.GetServiceInfo()["grpc.reflection.v1.ServerReflection"]
		if hasRefl != refl {
			t.Fatalf("reflection registered = %v, want %v", hasRefl, refl)
		}
		if !refl {
			continue
		}
		ln, err := server.Listen(context.Background(), "127.0.0.1:0", true)
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = gs.GRPC.Serve(ln) }()
		t.Cleanup(gs.GRPC.Stop)
		conn, err := grpclib.NewClient(ln.Addr().String(), grpclib.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		hc := healthpb.NewHealthClient(conn)
		check := func(svc string) healthpb.HealthCheckResponse_ServingStatus {
			r, err := hc.Check(svcCtx(t), &healthpb.HealthCheckRequest{Service: svc})
			if err != nil {
				t.Fatal(err)
			}
			return r.GetStatus()
		}
		// NOT_SERVING until the lifecycle resumes it
		if s := check(grpct.ServiceName); s != healthpb.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("before start: %v", s)
		}
		gs.Health.Resume()
		if check("") != healthpb.HealthCheckResponse_SERVING || check(grpct.ServiceName) != healthpb.HealthCheckResponse_SERVING {
			t.Fatal("not serving after Resume")
		}
		if _, err := ledgerv1.NewLedgerClient(conn).GetBalance(billing(t), &ledgerv1.GetBalanceRequest{WalletId: "01J0SEEDA00000000000000840"}); status.Code(err) != codes.NotFound {
			t.Fatalf("ledger over TCP: %v", err)
		}
		gs.Health.Shutdown()
		if check(grpct.ServiceName) != healthpb.HealthCheckResponse_NOT_SERVING {
			t.Fatal("still serving after Shutdown")
		}
	}
}

// R-G-2: every ErrorCode has a gRPC code; only INTERNAL maps to Internal.
func TestCodeCoversEveryErrorCode(t *testing.T) {
	want := []struct {
		c domain.ErrorCode
		g codes.Code
	}{
		{domain.CodeValidationFailed, codes.InvalidArgument}, {domain.CodeIdempotencyKeyInProgress, codes.Aborted},
		{domain.CodeIdempotencyKeyReused, codes.FailedPrecondition}, {domain.CodeUnauthenticated, codes.Unauthenticated},
		{domain.CodeWalletNotFound, codes.NotFound}, {domain.CodeWalletAlreadyExists, codes.AlreadyExists},
		{domain.CodeRateLimited, codes.ResourceExhausted}, {domain.CodeLockTimeout, codes.Unavailable},
		{domain.CodeOutcomeUnknown, codes.Unavailable}, {domain.CodePayloadTooLarge, codes.ResourceExhausted},
		{domain.CodeRouteNotFound, codes.Unimplemented}, {domain.CodeRequestCancelled, codes.Canceled},
		{domain.CodeHostNotAllowed, codes.PermissionDenied},
		{domain.CodeInternal, codes.Internal},
	}
	for _, c := range domain.AllErrorCodes() {
		if got := grpct.Code(c); got == codes.Internal && c != domain.CodeInternal {
			t.Errorf("%s maps to Internal", c)
		}
	}
	for _, w := range want {
		if got := grpct.Code(w.c); got != w.g {
			t.Errorf("%s = %v, want %v", w.c, got, w.g)
		}
	}
}

// SEC-2: request metadata is capped at MaxHeaderListSize (16 KiB, like REST
// MaxHeaderBytes) instead of grpc-go's 16 MiB default. A call well under the
// cap still works; one above it is refused before any handler runs.
func TestMaxHeaderListSize(t *testing.T) {
	f := apptest.New(t, apptest.Options{})
	a := wallet(t, f, "alice", domain.USD, 0)
	if grpct.MaxHeaderListSize != 16<<10 {
		t.Fatalf("MaxHeaderListSize = %d", grpct.MaxHeaderListSize)
	}
	if _, err := f.Ledger.GetBalance(billing(t, "x-pad", strings.Repeat("p", 8<<10)), &ledgerv1.GetBalanceRequest{WalletId: a}); err != nil {
		t.Fatalf("8 KiB metadata refused: %v", err)
	}
	for _, size := range []int{grpct.MaxHeaderListSize + 1, 64 << 10, 1 << 20} {
		_, err := f.Ledger.GetBalance(billing(t, "x-request-id", "rid-bighdr", "x-pad", strings.Repeat("p", size)),
			&ledgerv1.GetBalanceRequest{WalletId: a})
		if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "header list size") {
			t.Fatalf("%d-byte metadata: %v, want Internal header list size violation", size, err)
		}
	}
	// the connection stays usable after a refused oversized header list
	if _, err := f.Ledger.GetBalance(billing(t), &ledgerv1.GetBalanceRequest{WalletId: a}); err != nil {
		t.Fatalf("after oversized metadata: %v", err)
	}
}
