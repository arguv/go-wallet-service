//go:build e2e

// End-to-end acceptance harness (QA Automation). It drives the real built
// binary bin/wallet as a subprocess over real HTTP and a real grpc-go client:
//
//   - `devenv up` (the dev launcher) provides a disposable embedded PostgreSQL 16
//     (auto port, cache .cache/postgres, runtime .tmp/postgres);
//   - the harness owns the miniredis that `wallet serve` uses, so a scenario can
//     really stop and restart it (devenv's own miniredis has no stop control);
//   - `wallet migrate`, `wallet seed`, `wallet serve`, `wallet prune` and
//     `wallet reconcile` run as separate processes with WALLET_* variables only.
//
// Run with scripts/e2e.sh (builds the binaries, then
// `go test -tags e2e -count=1 ./test/e2e`). Nothing here is in any production
// build graph; the build tag keeps it out of the normal `go test ./...`.
package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/testsupport/workroot"
)

// Fixed seed ids (internal/seed).
const (
	aliceUSD = "01J0SEEDA00000000000000840"
	aliceAMD = "01J0SEEDA00000000000000051"
	bobUSD   = "01J0SEEDB00000000000000840"
	bobAMD   = "01J0SEEDB00000000000000051"
)

// Allowlisted gRPC services for the run (each scenario uses its own so the
// per-actor GCRA budgets never interfere).
const grpcAllowlist = "billing,payouts,e2e-svc,e2e-xk,e2e-rl,e2e-dash,e2e-fc"

var (
	root      string
	walletBin string
	logDir    string
	runID     = fmt.Sprintf("r%d", time.Now().UnixNano()%1_000_000_000)
	devEnv    map[string]string // WALLET_DATABASE_URL, WALLET_MIGRATE_DATABASE_URL
	redisSrv  *miniredis.Miniredis
)

func TestMain(m *testing.M) { os.Exit(mainE2E(m)) }

func mainE2E(m *testing.M) int {
	var err error
	root, err = workroot.Find()
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		return 1
	}
	walletBin = envOr("E2E_WALLET_BIN", filepath.Join(root, "bin", "wallet"))
	devenvBin := envOr("E2E_DEVENV_BIN", filepath.Join(root, ".tmp", "e2e", "devenv"))
	logDir = envOr("E2E_LOG_DIR", filepath.Join(root, ".tmp", "e2e", "logs"))
	for _, b := range []string{walletBin, devenvBin} {
		if _, err := os.Stat(b); err != nil {
			fmt.Fprintf(os.Stderr, "e2e: binary %s missing (run scripts/e2e.sh): %v\n", b, err)
			return 1
		}
	}
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		return 1
	}

	// 1. Dev launcher: embedded PostgreSQL (+ its own miniredis, unused).
	stopDevenv, env, err := startDevenv(devenvBin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e: devenv:", err)
		return 1
	}
	defer stopDevenv()
	devEnv = env

	// 2. Harness-owned miniredis on loopback, real clock (Redis TIME = wall clock).
	redisSrv = miniredis.NewMiniRedis()
	if err := redisSrv.StartAddr("127.0.0.1:0"); err != nil {
		fmt.Fprintln(os.Stderr, "e2e: miniredis:", err)
		return 1
	}
	defer redisSrv.Close()

	return m.Run()
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// startDevenv runs `devenv up` and waits for its environment file.
func startDevenv(bin string) (stop func(), env map[string]string, err error) {
	logf, err := os.Create(filepath.Join(logDir, "devenv.log")) // #nosec G304 -- fixed name under .tmp/e2e
	if err != nil {
		return nil, nil, err
	}
	cmd := exec.CommandContext(context.Background(), bin, "up") // #nosec G204 -- dev launcher built by scripts/e2e.sh
	cmd.Dir = root
	cmd.Env = append(baseEnv(), "WALLET_WORK_ROOT="+root)
	pr, pw := io.Pipe()
	cmd.Stdout, cmd.Stderr = pw, pw
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	done := make(chan struct{})
	var waitErr error
	go func() { waitErr = cmd.Wait(); _ = pw.Close(); close(done) }()
	envFile := make(chan string, 1)
	re := regexp.MustCompile(`environment in (\S+)$`)
	go func() {
		sc := bufio.NewScanner(pr)
		for sc.Scan() {
			line := sc.Text()
			_, _ = fmt.Fprintln(logf, redact(line))
			if m := re.FindStringSubmatch(line); m != nil {
				envFile <- m[1]
			}
		}
		_ = logf.Close()
	}()
	stop = func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(60 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	}
	select {
	case p := <-envFile:
		b, err := os.ReadFile(p) // #nosec G304 -- path printed by our own dev launcher under .tmp
		if err != nil {
			stop()
			return nil, nil, err
		}
		env = map[string]string{}
		for _, l := range strings.Split(string(b), "\n") {
			l = strings.TrimPrefix(strings.TrimSpace(l), "export ")
			if k, v, ok := strings.Cut(l, "="); ok {
				env[k] = v
			}
		}
		return stop, env, nil
	case <-done:
		return nil, nil, fmt.Errorf("devenv exited early: %w", waitErr)
	case <-time.After(5 * time.Minute):
		stop()
		return nil, nil, errors.New("devenv did not become ready in 5m")
	}
}

// baseEnv is the host environment without any WALLET_* variable.
func baseEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "WALLET_") {
			out = append(out, kv)
		}
	}
	return out
}

var dsnRe = regexp.MustCompile(`(postgres(?:ql)?://[^:/\s]+):[^@\s]+@`)

// redact removes passwords from DSNs (evidence must not contain secrets).
func redact(s string) string { return dsnRe.ReplaceAllString(s, "$1:REDACTED@") }

// walletEnv is the WALLET_* configuration every wallet subprocess gets.
func walletEnv(extra ...string) []string {
	env := append(baseEnv(),
		"WALLET_ENV=development",
		"WALLET_IDENTITY_MODE=dev",
		"WALLET_DATABASE_URL="+devEnv["WALLET_DATABASE_URL"],
		"WALLET_MIGRATE_DATABASE_URL="+devEnv["WALLET_MIGRATE_DATABASE_URL"],
		"WALLET_REDIS_URL=redis://"+redisSrv.Addr()+"/0",
		"WALLET_REST_ADDR=127.0.0.1:0",
		"WALLET_GRPC_ADDR=127.0.0.1:0",
		"WALLET_GRPC_SERVICE_ALLOWLIST="+grpcAllowlist,
		"WALLET_SHUTDOWN_TIMEOUT=15s",
		"WALLET_SHUTDOWN_DRAIN_DELAY=2s",
		"WALLET_LOG_LEVEL=info",
	)
	return append(env, extra...)
}

// cliResult is a finished wallet CLI invocation.
type cliResult struct {
	Code   int
	Output string // combined stdout+stderr, redacted
	Took   time.Duration
}

// runWallet runs a one-shot wallet subcommand and saves its redacted output.
func runWallet(t *testing.T, name string, extraEnv []string, args ...string) cliResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, walletBin, args...) // #nosec G204 -- test binary path
	cmd.Dir = root
	cmd.Env = walletEnv(extraEnv...)
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	start := time.Now()
	err := cmd.Run()
	res := cliResult{Output: redact(buf.String()), Took: time.Since(start)}
	var ee *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &ee):
		res.Code = ee.ExitCode()
	default:
		t.Fatalf("wallet %v: %v", args, err)
	}
	_ = os.WriteFile(filepath.Join(logDir, name+".log"),
		[]byte(fmt.Sprintf("$ wallet %s\nexit=%d took=%s\n%s", strings.Join(args, " "), res.Code, res.Took.Round(time.Millisecond), res.Output)), 0o600)
	return res
}

// serveProc is a running `wallet serve`.
type serveProc struct {
	cmd      *exec.Cmd
	RESTAddr string
	GRPCAddr string
	done     chan struct{}
	exitCode int
	mu       sync.Mutex
	logBuf   bytes.Buffer
}

// startServe launches `wallet serve` and waits for its "serving" log record.
func startServe(name string, extraEnv ...string) (*serveProc, error) {
	logf, err := os.Create(filepath.Join(logDir, name+".log")) // #nosec G304 -- name chosen by the suite, under .tmp/e2e
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(context.Background(), walletBin, "serve") // #nosec G204 -- test binary path
	cmd.Dir = root
	cmd.Env = walletEnv(extraEnv...)
	pr, pw := io.Pipe()
	cmd.Stdout, cmd.Stderr = pw, pw
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	sp := &serveProc{cmd: cmd, done: make(chan struct{})}
	go func() {
		err := cmd.Wait()
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			sp.exitCode = ee.ExitCode()
		} else if err != nil {
			sp.exitCode = -1
		}
		_ = pw.Close()
		close(sp.done)
	}()
	serving := make(chan [2]string, 1)
	go func() {
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			line := redact(sc.Text())
			_, _ = fmt.Fprintln(logf, line)
			sp.mu.Lock()
			sp.logBuf.WriteString(line + "\n")
			sp.mu.Unlock()
			var m map[string]any
			if json.Unmarshal([]byte(line), &m) == nil && m["msg"] == "serving" {
				r, _ := m["rest_addr"].(string)
				g, _ := m["grpc_addr"].(string)
				serving <- [2]string{r, g}
			}
		}
		_ = logf.Close()
	}()
	select {
	case a := <-serving:
		sp.RESTAddr, sp.GRPCAddr = a[0], a[1]
		return sp, nil
	case <-sp.done:
		return sp, fmt.Errorf("serve exited early with code %d:\n%s", sp.exitCode, sp.Log())
	case <-time.After(60 * time.Second):
		sp.Kill()
		return nil, errors.New("serve did not start in 60s")
	}
}

// Log returns everything serve printed so far (redacted).
func (s *serveProc) Log() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logBuf.String()
}

// Signal sends a signal to serve.
func (s *serveProc) Signal(sig os.Signal) error { return s.cmd.Process.Signal(sig) }

// Wait waits for exit (or the timeout) and returns the exit code.
func (s *serveProc) Wait(d time.Duration) (int, bool) {
	select {
	case <-s.done:
		return s.exitCode, true
	case <-time.After(d):
		return 0, false
	}
}

// Kill force-stops serve if it is still running.
func (s *serveProc) Kill() {
	select {
	case <-s.done:
	default:
		_ = s.cmd.Process.Kill()
		<-s.done
	}
}

// ---------- HTTP client ----------

type resp struct {
	Status int
	Header http.Header
	Body   []byte
}

func (r resp) json(t *testing.T) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(r.Body, &m); err != nil {
		t.Fatalf("decode body %q: %v", r.Body, err)
	}
	return m
}

func (r resp) str(t *testing.T, k string) string {
	t.Helper()
	v, _ := r.json(t)[k].(string)
	return v
}

type client struct {
	base string
	hc   *http.Client
}

func newClient(restAddr string) *client {
	return &client{base: "http://" + restAddr + "/api/v1", hc: &http.Client{Timeout: 30 * time.Second}}
}

// req describes one REST call.
type req struct {
	Method, Path, User, Key, Body string
	ContentType                   string // default application/json when Body != ""
	Host                          string
	Header                        map[string]string
	NoUser                        bool
}

func (c *client) do(t *testing.T, q req) resp {
	t.Helper()
	var body io.Reader
	if q.Body != "" {
		body = strings.NewReader(q.Body)
	}
	if q.Method == "" {
		q.Method = http.MethodGet
	}
	r, err := http.NewRequestWithContext(context.Background(), q.Method, c.base+q.Path, body)
	if err != nil {
		t.Fatal(err)
	}
	if q.User != "" && !q.NoUser {
		r.Header.Set("X-User-Id", q.User)
	}
	if q.Key != "" {
		r.Header.Set("Idempotency-Key", q.Key)
	}
	if q.Body != "" {
		ct := q.ContentType
		if ct == "" {
			ct = "application/json"
		}
		r.Header.Set("Content-Type", ct)
	}
	for k, v := range q.Header {
		r.Header.Set(k, v)
	}
	if q.Host != "" {
		r.Host = q.Host
	}
	res, err := c.hc.Do(r)
	if err != nil {
		t.Fatalf("%s %s: %v", q.Method, q.Path, err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	return resp{Status: res.StatusCode, Header: res.Header, Body: b}
}

// expect asserts status (and problem code when code != "").
func expect(t *testing.T, r resp, status int, code string) {
	t.Helper()
	if r.Status != status {
		t.Fatalf("status %d, want %d; body %s", r.Status, status, r.Body)
	}
	if r.Header.Get("X-Request-Id") == "" {
		t.Fatalf("missing X-Request-Id on %d response", r.Status)
	}
	if code != "" {
		if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
			t.Fatalf("content type %q, want application/problem+json", ct)
		}
		m := r.json(t)
		if m["code"] != code {
			t.Fatalf("code %v, want %s; body %s", m["code"], code, r.Body)
		}
		if m["request_id"] != r.Header.Get("X-Request-Id") {
			t.Fatalf("problem request_id %v != header %s", m["request_id"], r.Header.Get("X-Request-Id"))
		}
	}
}

func uniq(s string) string { return runID + "-" + s }

// createWallet opens a wallet and returns its id.
func (c *client) createWallet(t *testing.T, user, cur string) string {
	t.Helper()
	r := c.do(t, req{Method: http.MethodPost, Path: "/wallets", User: user, Body: `{"currency":"` + cur + `"}`})
	expect(t, r, http.StatusCreated, "")
	return r.str(t, "id")
}

func (c *client) deposit(t *testing.T, user, wallet, key, amount, cur string) resp {
	t.Helper()
	return c.do(t, req{Method: http.MethodPost, Path: "/wallets/" + wallet + "/deposits", User: user, Key: key,
		Body: fmt.Sprintf(`{"amount":%q,"currency":%q}`, amount, cur)})
}

func (c *client) transfer(t *testing.T, user, from, to, key, amount, cur string) resp {
	t.Helper()
	return c.do(t, req{Method: http.MethodPost, Path: "/transfers", User: user, Key: key,
		Body: fmt.Sprintf(`{"from_wallet_id":%q,"to_wallet_id":%q,"amount":%q,"currency":%q,"reference":"e2e"}`, from, to, amount, cur)})
}

func (c *client) balance(t *testing.T, user, wallet string) string {
	t.Helper()
	r := c.do(t, req{Path: "/wallets/" + wallet, User: user})
	expect(t, r, http.StatusOK, "")
	return r.str(t, "balance")
}

// ---------- gRPC client ----------

type gclient struct {
	conn *grpc.ClientConn
	L    ledgerv1.LedgerClient
}

func newGRPC(t *testing.T, addr string) *gclient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &gclient{conn: conn, L: ledgerv1.NewLedgerClient(conn)}
}

// svcCtx is a context carrying x-service-name (empty ⇒ none).
func svcCtx(svc string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	if svc != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-service-name", svc)
	}
	return ctx, cancel
}

func trailerCode(md metadata.MD) string {
	if v := md.Get("x-error-code"); len(v) == 1 {
		return v[0]
	}
	return ""
}

// ---------- database helpers (owner role; fixture time travel + assertions) ----------

func ownerConn(t *testing.T) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := pgx.Connect(ctx, devEnv["WALLET_MIGRATE_DATABASE_URL"])
	if err != nil {
		t.Fatalf("owner connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}
