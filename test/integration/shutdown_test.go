package integration

// Phase-7 graceful-shutdown suite (R-SD-1, R-T-5, architecture §16.6) with the
// real REST handler + http.Server, the real gRPC server, real loopback TCP
// listeners, a dedicated PostgreSQL pool and a real go-redis client (both
// closed by the lifecycle closers) and in-flight money commands.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/idgen"
	"github.com/arguv/go-wallet-service/internal/logx"
	"github.com/arguv/go-wallet-service/internal/server"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
	"github.com/arguv/go-wallet-service/internal/store/redis"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	"github.com/arguv/go-wallet-service/internal/testsupport/redistest"
	grpct "github.com/arguv/go-wallet-service/internal/transport/grpc"
	"github.com/arguv/go-wallet-service/internal/transport/rest"
)

type events struct {
	mu  sync.Mutex
	log []string
	ch  chan string
}

func newEvents() *events { return &events{ch: make(chan string, 64)} }

func (e *events) add(s string) {
	e.mu.Lock()
	e.log = append(e.log, s)
	e.mu.Unlock()
	e.ch <- s
}

func (e *events) list() []string { e.mu.Lock(); defer e.mu.Unlock(); return slices.Clone(e.log) }

func (e *events) idx(s string) int { return slices.Index(e.list(), s) }

func (e *events) waitFor(t *testing.T, want string) {
	t.Helper()
	timeout := time.After(15 * time.Second)
	for {
		if e.idx(want) >= 0 {
			return
		}
		select {
		case <-e.ch:
		case <-timeout:
			t.Fatalf("event %q not observed; got %v", want, e.list())
		}
	}
}

// liveServer is an in-process `wallet serve`.
type liveServer struct {
	db       *pgtest.DB
	ev       *events
	sig      chan os.Signal
	runErr   chan error
	restURL  string
	grpcAddr string
	inflight *server.Inflight
	setup    *app.Service
	conn     *grpclib.ClientConn
	ledger   ledgerv1.LedgerClient
}

func startServer(t *testing.T, hooks app.Hooks, drainDelay, timeout time.Duration) *liveServer {
	t.Helper()
	ls := &liveServer{db: pgtest.NewDB(t), ev: newEvents(), sig: make(chan os.Signal, 2), runErr: make(chan error, 1),
		inflight: &server.Inflight{}}
	// the service gets its own pool so the lifecycle can close it (the
	// fixture pools stay open for reconcile in cleanup)
	cfg, err := pgxpool.ParseConfig(ls.db.AppDSN)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	rd := redistest.Start(t)
	rc, err := redis.NewClient(rd.URL(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	lim, err := redis.NewLimiter(rc, 60, 5, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	store := postgres.New(pool, postgres.Options{})
	ids := idgen.New()
	svc, err := app.NewService(app.Deps{UoW: store, Idempotency: store.Idempotency(), Audit: store.AuditLog(), Limiter: lim,
		Queries: store, IDs: ids, Log: logx.Discard()}, app.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	direct := postgres.New(ls.db.App, postgres.Options{})
	ls.setup, err = app.NewService(app.Deps{UoW: direct, Idempotency: direct.Idempotency(), Audit: direct.AuditLog(),
		Limiter: ratelimit.Unlimited{}, Queries: direct, IDs: ids}, app.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ready := &server.Readiness{}
	h, err := rest.NewHandler(rest.Config{Service: svc, Health: store, Ready: ready, Inflight: ls.inflight, IDs: ids, Log: logx.Discard()})
	if err != nil {
		t.Fatal(err)
	}
	base, cancelBase := context.WithCancel(context.Background())
	t.Cleanup(cancelBase)
	httpSrv := rest.NewHTTPServer(h, base, logx.Discard())
	gs, err := grpct.NewServer(grpct.Config{Service: svc, Inflight: ls.inflight, IDs: ids, Log: logx.Discard(),
		Allowlist: []string{"billing"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	httpLn, err := server.Listen(ctx, "127.0.0.1:0", true)
	if err != nil {
		t.Fatal(err)
	}
	grpcLn, err := server.Listen(ctx, "127.0.0.1:0", true)
	if err != nil {
		t.Fatal(err)
	}
	ls.restURL = "http://" + httpLn.Addr().String() + rest.Prefix
	ls.grpcAddr = grpcLn.Addr().String()
	lc := &server.Lifecycle{HTTP: httpSrv, GRPC: gs.GRPC, Health: gs.Health, Ready: ready, Inflight: ls.inflight,
		CancelBase: cancelBase, DrainDelay: drainDelay, Timeout: timeout, ForcedWait: 5 * time.Second, Signals: ls.sig,
		Closers: []func(){
			func() { ls.ev.add(fmt.Sprintf("pg_close inflight=%d", ls.inflight.Count())); pool.Close() },
			func() { ls.ev.add(fmt.Sprintf("redis_close inflight=%d", ls.inflight.Count())); _ = rc.Close() },
		},
		OnEvent: ls.ev.add}
	go func() { ls.runErr <- lc.Run(ctx, httpLn, grpcLn) }()
	t.Cleanup(func() {
		select {
		case ls.sig <- syscall.SIGTERM:
		default:
		}
	})
	ls.ev.waitFor(t, server.EventStarted)
	ls.conn, err = grpclib.NewClient("passthrough:///"+ls.grpcAddr, grpclib.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ls.conn.Close() })
	ls.ledger = ledgerv1.NewLedgerClient(ls.conn)
	return ls
}

func (ls *liveServer) wallet(t *testing.T, owner string, fund int64) domain.WalletID {
	t.Helper()
	a, _ := app.NewUserActor(owner)
	c := app.Call{Actor: a, RequestID: "setup", Channel: app.ChannelCLI}
	w, err := ls.setup.CreateWallet(context.Background(), c, app.CreateWalletCommand{Currency: domain.USD})
	if err != nil {
		t.Fatal(err)
	}
	if fund > 0 {
		if _, err := ls.setup.Deposit(context.Background(), c, app.DepositCommand{IdempotencyKey: "fund-" + string(w.ID), WalletID: w.ID, Amount: usd(fund)}); err != nil {
			t.Fatal(err)
		}
	}
	return w.ID
}

func (ls *liveServer) count(t *testing.T, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := ls.db.Owner.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (ls *liveServer) post(ctx context.Context, path, body string, hdr map[string]string) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", ls.restURL+path, strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b), nil
}

func (ls *liveServer) get(path string) (int, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ls.restURL+path, nil)
	tr := &http.Transport{DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	res, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b), nil
}

// SIGTERM with a REST and a gRPC money command in flight (both parked inside
// the money transaction): readiness flips to 503 and gRPC health to
// NOT_SERVING before draining starts; both in-flight commands complete
// successfully within the deadline; the run ends gracefully (nil); the
// PostgreSQL pool and then the Redis client are closed only after draining
// with zero requests in flight; new connections are refused afterwards.
func TestShutdownDrainsInFlightCommands(t *testing.T) {
	proceed := make(chan struct{})
	var parked atomic.Int32
	ls := startServer(t, hookFunc(func(ctx context.Context, st app.Step) error {
		if st == app.StepAfterEntries {
			parked.Add(1)
			select {
			case <-proceed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}), time.Second, 10*time.Second)
	a := ls.wallet(t, "alice", 10_000)
	b := ls.wallet(t, "bob", 0)
	c := ls.wallet(t, "carol", 10_000) // separate wallets: the two parked
	d := ls.wallet(t, "dave", 0)       // transactions must not wait on each other's locks

	restDone := make(chan string, 1)
	go func() {
		st, body, err := ls.post(context.Background(), "/transfers",
			fmt.Sprintf(`{"from_wallet_id":%q,"to_wallet_id":%q,"amount":"10.00","currency":"USD"}`, a, b),
			map[string]string{"X-User-Id": "alice", "Idempotency-Key": "inflight-rest"})
		restDone <- fmt.Sprintf("%d %v %s", st, err, body)
	}()
	grpcDone := make(chan error, 1)
	go func() {
		ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-service-name", "billing"))
		_, err := ls.ledger.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "inflight-grpc", FromWalletId: string(c),
			ToWalletId: string(d), AmountMinor: 500, Currency: "USD"})
		grpcDone <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for parked.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("in-flight commands not parked (%d); rest=%v grpc=%v", parked.Load(), peek(restDone), peek(grpcDone))
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st, _, err := ls.get("/health/ready"); err != nil || st != 200 {
		t.Fatalf("ready before signal: %d %v", st, err)
	}

	ls.sig <- syscall.SIGTERM
	ls.ev.waitFor(t, server.EventNotReady)
	st, body, err := ls.get("/health/ready")
	if err != nil || st != 503 || !strings.Contains(body, `"shutdown":"draining"`) {
		t.Fatalf("ready during drain delay: %d %v %s", st, err, body)
	}
	ls.ev.add("probe_ready_503")
	hctx, hcancel := context.WithTimeout(context.Background(), 5*time.Second)
	h, err := healthpb.NewHealthClient(ls.conn).Check(hctx, &healthpb.HealthCheckRequest{})
	hcancel()
	if err != nil || h.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("gRPC health during drain delay: %v %v", h, err)
	}
	ls.ev.add("probe_grpc_not_serving")
	ls.ev.waitFor(t, server.EventDrainStart)
	// the servers are draining and waiting for the two parked commands.
	// Negative check: a slow host only shortens what this window proves; it
	// cannot fail a correct lifecycle.
	time.Sleep(200 * time.Millisecond)
	if ls.ev.idx(server.EventDrained) >= 0 {
		t.Fatal("drained while commands were still in flight")
	}
	close(proceed)

	if got := <-restDone; !strings.HasPrefix(got, "201 <nil>") {
		t.Fatalf("in-flight REST command: %s", got)
	}
	if err := <-grpcDone; err != nil {
		t.Fatalf("in-flight gRPC command: %v", err)
	}
	select {
	case err := <-ls.runErr:
		if err != nil {
			t.Fatalf("Run = %v, want graceful nil", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("lifecycle did not finish")
	}
	ev := ls.ev.list()
	order := []string{server.EventStarted, server.EventNotReady, "probe_ready_503", "probe_grpc_not_serving", server.EventDrainStart,
		server.EventDrained, "pg_close inflight=0", "redis_close inflight=0", server.EventClosed}
	last := -1
	for _, e := range order {
		i := slices.Index(ev, e)
		if i <= last {
			t.Fatalf("event %q out of order in %v", e, ev)
		}
		last = i
	}
	if slices.Contains(ev, server.EventForcedStop) {
		t.Fatalf("forced stop on a graceful drain: %v", ev)
	}
	if _, _, err := ls.get("/health/live"); err == nil {
		t.Fatal("server still accepts connections after shutdown")
	}
	if ls.count(t, "SELECT balance_minor FROM wallets WHERE id = $1", string(b)) != 1_000 ||
		ls.count(t, "SELECT balance_minor FROM wallets WHERE id = $1", string(d)) != 500 {
		t.Fatal("in-flight commands did not commit exactly once")
	}
}

// Forced stop at the deadline: a command parked inside its money transaction
// that would never finish is cut off when the deadline passes; the base
// context is cancelled so the transaction rolls back, the claim is released
// and REQUEST_CANCELLED is audited; Run returns ErrForcedStop; dependencies
// are closed only after the handlers returned; a later retry with the same
// key executes exactly once.
func TestShutdownForcedStopAtDeadline(t *testing.T) {
	var parked atomic.Int32
	ls := startServer(t, hookFunc(func(ctx context.Context, st app.Step) error {
		if st == app.StepAfterEntries {
			parked.Add(1)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}), 0, 300*time.Millisecond)
	a := ls.wallet(t, "alice", 10_000)
	b := ls.wallet(t, "bob", 0)
	c := ls.wallet(t, "carol", 10_000)
	d := ls.wallet(t, "dave", 0)
	restDone := make(chan error, 1)
	go func() {
		_, _, err := ls.post(context.Background(), "/transfers",
			fmt.Sprintf(`{"from_wallet_id":%q,"to_wallet_id":%q,"amount":"10.00","currency":"USD"}`, a, b),
			map[string]string{"X-User-Id": "alice", "Idempotency-Key": "stuck", "X-Request-Id": "rid-stuck"})
		restDone <- err
	}()
	grpcDone := make(chan error, 1)
	go func() {
		ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-service-name", "billing"))
		_, err := ls.ledger.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "stuck-grpc", FromWalletId: string(c),
			ToWalletId: string(d), AmountMinor: 500, Currency: "USD"})
		grpcDone <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for parked.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("commands not parked (%d); rest=%v grpc=%v", parked.Load(), peek(restDone), peek(grpcDone))
		}
		time.Sleep(5 * time.Millisecond)
	}
	start := time.Now()
	ls.sig <- syscall.SIGTERM
	select {
	case err := <-ls.runErr:
		if !errors.Is(err, server.ErrForcedStop) {
			t.Fatalf("Run = %v, want ErrForcedStop", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("lifecycle did not finish")
	}
	if el := time.Since(start); el > 6*time.Second {
		t.Fatalf("forced stop took %s", el)
	}
	if err := <-restDone; err == nil {
		t.Fatal("cut-off REST request reported success")
	}
	if err := <-grpcDone; err == nil {
		t.Fatal("cut-off gRPC request reported success")
	}
	ev := ls.ev.list()
	fi, di, pi := slices.Index(ev, server.EventForcedStop), slices.Index(ev, server.EventDrained), slices.Index(ev, "pg_close inflight=0")
	if fi < 0 || di < fi || pi < di || slices.Index(ev, "redis_close inflight=0") < pi {
		t.Fatalf("event order %v", ev)
	}
	for _, key := range []string{"stuck", "stuck-grpc"} {
		if n := ls.count(t, "SELECT count(*) FROM idempotency_records WHERE idempotency_key = $1", key); n != 0 {
			t.Errorf("claim %s kept after forced stop: %d", key, n)
		}
	}
	if n := ls.count(t, "SELECT count(*) FROM audit_logs WHERE request_id = 'rid-stuck' AND error_code = 'REQUEST_CANCELLED'"); n != 1 {
		t.Errorf("REQUEST_CANCELLED audit rows for the cut-off REST command: %d", n)
	}
	if ls.count(t, "SELECT count(*) FROM transactions WHERE type = 'transfer'") != 0 {
		t.Fatal("cut-off command committed")
	}
	// a client retry after restart executes exactly once
	al, _ := app.NewUserActor("alice")
	res, err := ls.setup.Transfer(context.Background(), app.Call{Actor: al, RequestID: "retry", Channel: app.ChannelREST},
		app.TransferCommand{IdempotencyKey: "stuck", From: a, To: b, Amount: usd(1_000)})
	if err != nil || res.Replayed || res.Outcome.Status != ports.StatusCompleted {
		t.Fatalf("retry after restart: %+v %v", res, err)
	}
	if ls.count(t, "SELECT balance_minor FROM wallets WHERE id = $1", string(b)) != 1_000 {
		t.Fatal("retry not exactly once")
	}
}

// peek reports a finished goroutine's result without blocking (diagnostics).
func peek[T any](ch chan T) any {
	select {
	case v := <-ch:
		return v
	default:
		return "still running"
	}
}
