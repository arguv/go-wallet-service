package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/server"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	"github.com/arguv/go-wallet-service/internal/testsupport/redistest"
)

// syncBuf is a goroutine-safe log sink.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// servingAddrs waits for the "serving" log record and returns the bound addresses.
func servingAddrs(t *testing.T, out *syncBuf, done <-chan int) (string, string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		for _, line := range strings.Split(out.String(), "\n") {
			var rec struct {
				Msg      string `json:"msg"`
				RestAddr string `json:"rest_addr"`
				GRPCAddr string `json:"grpc_addr"`
			}
			if json.Unmarshal([]byte(line), &rec) != nil || rec.Msg != "serving" {
				continue
			}
			return rec.RestAddr, rec.GRPCAddr
		}
		select {
		case code := <-done:
			t.Fatalf("serve exited early with %d: %s", code, out.String())
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatalf("serve did not start: %s", out.String())
	return "", ""
}

func httpDo(t *testing.T, method, url, body string, hdr map[string]string) (int, string) {
	t.Helper()
	req, _ := http.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

// R-OPS-1 serve, R-SD-1: the real wiring serves REST and gRPC on loopback
// against a migrated database and Redis, then shuts down gracefully on SIGTERM.
func TestServeEndToEndAndGracefulShutdown(t *testing.T) {
	db := pgtest.NewDB(t)
	rd := redistest.Start(t)
	env := map[string]string{"WALLET_DATABASE_URL": db.AppDSN, "WALLET_REDIS_URL": rd.URL(),
		"WALLET_REST_ADDR": "127.0.0.1:0", "WALLET_GRPC_ADDR": "localhost:0", "WALLET_SHUTDOWN_DRAIN_DELAY": "100ms",
		"WALLET_SHUTDOWN_TIMEOUT": "5s", "WALLET_DB_MIN_CONNS": "0"}
	sigs := make(chan os.Signal, 2)
	var mu sync.Mutex
	var events []string
	var out, errb syncBuf
	done := make(chan int, 1)
	go func() {
		done <- runWith(context.Background(), []string{"serve"}, &out, &errb, func(k string) string { return env[k] },
			hooks{signals: sigs, onEvent: func(e string) { mu.Lock(); events = append(events, e); mu.Unlock() }})
	}()
	restAddr, grpcAddr := servingAddrs(t, &out, done)
	if !strings.HasPrefix(restAddr, "127.0.0.1:") || !strings.HasPrefix(grpcAddr, "127.0.0.1:") {
		t.Fatalf("listeners not on loopback: %s %s", restAddr, grpcAddr)
	}
	if !strings.Contains(out.String(), "NOT production authentication") {
		t.Fatal("dev identity warning not logged")
	}
	base := "http://" + restAddr + "/api/v1"
	if code, body := httpDo(t, "GET", base+"/health/ready", "", nil); code != 200 {
		t.Fatalf("ready: %d %s", code, body)
	}
	code, body := httpDo(t, "POST", base+"/wallets", `{"currency":"USD"}`, map[string]string{"X-User-Id": "alice", "Content-Type": "application/json"})
	if code != 201 {
		t.Fatalf("create wallet: %d %s", code, body)
	}
	var w struct{ ID string }
	_ = json.Unmarshal([]byte(body), &w)
	code, body = httpDo(t, "POST", base+"/wallets/"+w.ID+"/deposits", `{"amount":"5.00","currency":"USD"}`,
		map[string]string{"X-User-Id": "alice", "Content-Type": "application/json", "Idempotency-Key": "serve-1"})
	if code != 201 {
		t.Fatalf("deposit (real GCRA limiter on Redis): %d %s", code, body)
	}

	conn, err := grpclib.NewClient(grpcAddr, grpclib.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	hc := healthpb.NewHealthClient(conn)
	if r, err := hc.Check(ctx, &healthpb.HealthCheckRequest{Service: "wallet.ledger.v1.Ledger"}); err != nil || r.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("grpc health: %v %v", r, err)
	}
	bal, err := ledgerv1.NewLedgerClient(conn).GetBalance(metadata.AppendToOutgoingContext(ctx, "x-service-name", "billing"),
		&ledgerv1.GetBalanceRequest{WalletId: w.ID})
	if err != nil || bal.GetBalanceMinor() != 500 {
		t.Fatalf("GetBalance: %v %v", bal, err)
	}

	sigs <- syscall.SIGTERM
	select {
	case code := <-done:
		if code != exitOK {
			t.Fatalf("serve exit = %d: %s", code, errb.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop")
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{server.EventStarted, server.EventNotReady, server.EventDrainStart, server.EventDrained, server.EventClosed}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	probe, _ := http.NewRequestWithContext(context.Background(), "GET", "http://"+restAddr+"/api/v1/health/live", nil)
	if res, err := http.DefaultClient.Do(probe); err == nil {
		_ = res.Body.Close()
		t.Fatal("REST still listening after shutdown")
	}
}

// R-DB-2: serve refuses the table-owner role and any superuser before listening.
func TestServeRefusesOwnerRole(t *testing.T) {
	db := pgtest.NewDB(t)
	for _, c := range []struct{ name, dsn, want string }{
		{"owner", db.OwnerDSN, "table owner"},
		{"superuser", db.SuperDSN, "superuser"},
	} {
		code, _, errOut := runCmd(t, map[string]string{"WALLET_DATABASE_URL": c.dsn, "WALLET_REST_ADDR": "127.0.0.1:0",
			"WALLET_GRPC_ADDR": "127.0.0.1:0"}, "serve")
		if code != exitUsageCfg || !strings.Contains(errOut, c.want) {
			t.Fatalf("serve as %s: %d %s", c.name, code, errOut)
		}
	}
}
