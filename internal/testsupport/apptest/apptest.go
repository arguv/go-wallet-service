// Package apptest builds the full-stack test fixture (architecture §16.1):
// a PostgreSQL clone (pgtest), miniredis with the real GCRA limiter, the
// application service, the REST handler wrapped by the OpenAPI contract
// validator (served by httptest) and the gRPC server over bufconn.
// Test-only. Packages using it call pgtest.Main from TestMain.
package apptest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/idgen"
	"github.com/arguv/go-wallet-service/internal/logx"
	"github.com/arguv/go-wallet-service/internal/server"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
	"github.com/arguv/go-wallet-service/internal/store/redis"
	"github.com/arguv/go-wallet-service/internal/testsupport/contract"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	"github.com/arguv/go-wallet-service/internal/testsupport/redistest"
	grpct "github.com/arguv/go-wallet-service/internal/transport/grpc"
	"github.com/arguv/go-wallet-service/internal/transport/rest"
)

// Options tune the fixture.
type Options struct {
	Contract *contract.Validator // nil ⇒ a fresh validator per fixture
	Limiter  ports.RateLimiter   // nil ⇒ GCRA on miniredis (60/min, burst 5)
	Health   ports.HealthChecker // nil ⇒ the store
	Hooks    app.Hooks
	// Wrap lets a test interpose on the REST handler (inside the contract wrapper).
	Wrap      func(http.Handler) http.Handler
	Allowlist []string // nil ⇒ billing, payouts
}

// Fixture is one isolated stack.
type Fixture struct {
	DB       *pgtest.DB
	Store    *postgres.Store
	Redis    *redistest.Redis // nil with an explicit limiter
	Svc      *app.Service
	Setup    *app.Service // unlimited limiter: funds wallets without consuming allowance
	Ready    *server.Readiness
	Inflight *server.Inflight
	Contract *contract.Validator
	HTTP     *httptest.Server
	GRPC     *grpct.Server
	Conn     *grpclib.ClientConn
	Ledger   ledgerv1.LedgerClient
}

// New builds a fixture; everything is closed on test cleanup.
func New(t *testing.T, o Options) *Fixture {
	t.Helper()
	f := &Fixture{DB: pgtest.NewDB(t), Ready: &server.Readiness{}, Inflight: &server.Inflight{}}
	f.Store = postgres.New(f.DB.App, postgres.Options{})
	lim := o.Limiter
	if lim == nil {
		f.Redis = redistest.Start(t)
		c, err := redis.NewClient(f.Redis.URL(), 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		if lim, err = redis.NewLimiter(c, 60, 5, 2*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	ids := idgen.New()
	var err error
	f.Svc, err = app.NewService(app.Deps{UoW: f.Store, Idempotency: f.Store.Idempotency(), Audit: f.Store.AuditLog(),
		Limiter: lim, Queries: f.Store, IDs: ids, Log: logx.Discard()}, app.Options{Hooks: o.Hooks})
	if err != nil {
		t.Fatal(err)
	}
	f.Setup, err = app.NewService(app.Deps{UoW: f.Store, Idempotency: f.Store.Idempotency(), Audit: f.Store.AuditLog(),
		Limiter: ratelimit.Unlimited{}, Queries: f.Store, IDs: ids}, app.Options{})
	if err != nil {
		t.Fatal(err)
	}
	health := o.Health
	if health == nil {
		health = f.Store
	}
	// LoopbackHostOnly as in `serve` (development identity): httptest serves
	// on 127.0.0.1, and tests forge Host through the "Host" header key of Do.
	h, err := rest.NewHandler(rest.Config{Service: f.Svc, Health: health, Ready: f.Ready, Inflight: f.Inflight, IDs: ids,
		Log: logx.Discard(), LoopbackHostOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var handler http.Handler = h
	if o.Wrap != nil {
		handler = o.Wrap(handler)
	}
	f.Contract = o.Contract
	if f.Contract == nil {
		f.Contract = contract.Load(t)
	}
	f.HTTP = httptest.NewServer(f.Contract.Wrap(t, handler))
	t.Cleanup(f.HTTP.Close)

	allow := o.Allowlist
	if allow == nil {
		allow = []string{"billing", "payouts"}
	}
	f.GRPC, err = grpct.NewServer(grpct.Config{Service: f.Svc, Inflight: f.Inflight, IDs: ids, Log: logx.Discard(),
		Allowlist: allow, Reflection: true})
	if err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = f.GRPC.GRPC.Serve(lis) }()
	t.Cleanup(f.GRPC.GRPC.Stop)
	f.GRPC.Health.Resume()
	f.Ready.MarkStarted()
	f.Conn, err = grpclib.NewClient("passthrough:///bufconn",
		grpclib.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpclib.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Conn.Close() })
	f.Ledger = ledgerv1.NewLedgerClient(f.Conn)
	return f
}

// Response is a decoded REST response.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// JSON decodes the body into v.
func (r Response) JSON(t testing.TB, v any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, v); err != nil {
		t.Fatalf("decode %s: %v", r.Body, err)
	}
}

// Problem decodes a problem document.
func (r Response) Problem(t testing.TB) rest.Problem {
	t.Helper()
	var p rest.Problem
	r.JSON(t, &p)
	return p
}

// Do sends a request; body may be nil, a []byte, a string or a value to encode
// as JSON. headers are set as given ("Content-Type" defaults to
// application/json when a body is present; a non-empty "Host" overrides the
// request Host).
func (f *Fixture) Do(t testing.TB, method, path string, body any, headers map[string]string) Response {
	t.Helper()
	var rd io.Reader
	switch b := body.(type) {
	case nil:
	case []byte:
		rd = bytes.NewReader(b)
	case string:
		rd = bytes.NewReader([]byte(b))
	default:
		enc, err := json.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		rd = bytes.NewReader(enc)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, f.HTTP.URL+rest.Prefix+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	if rd != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		if k == "Host" { // net/http sends req.Host, never Header["Host"]
			req.Host = v
			continue
		}
		if v == "" {
			req.Header.Del(k)
			continue
		}
		req.Header.Set(k, v)
	}
	res, err := f.HTTP.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return Response{Status: res.StatusCode, Header: res.Header, Body: b}
}

// Count runs a COUNT(*)-style query as the owner role.
func (f *Fixture) Count(t testing.TB, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := f.DB.Owner.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
