package rest_test

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/testsupport/apptest"
)

// SEC-1 regression: while development identity is active (apptest mirrors
// `serve`), a request whose Host is not a loopback name or literal is refused
// with 421 HOST_NOT_ALLOWED before identity, routing or validation, so a page
// that DNS-rebinds its own name to 127.0.0.1 cannot use the API. This is the
// security report's reproduction (Host attacker.example + X-User-Id alice ⇒
// 200 wallet list and 201 deposit), which must now fail.
func TestHostGuardDNSRebinding(t *testing.T) {
	f := newFixture(t, apptest.Options{})
	w := createWallet(t, f, "alice", "USD")
	_, port, err := net.SplitHostPort(f.HTTP.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	dep := `{"amount":"999.00","currency":"USD"}`

	// the reproduction: list and deposit with a rebinding Host
	evil := "attacker.example:" + port
	wantProblem(t, f.Do(t, "GET", "/wallets", nil, with(user("alice"), "Host", evil)), 421, domain.CodeHostNotAllowed)
	r := f.Do(t, "POST", "/wallets/"+w.ID+"/deposits", dep,
		with(user("alice"), "Host", evil, "Idempotency-Key", "rebind-1", "X-Request-Id", "rid-rebind"))
	wantProblem(t, r, 421, domain.CodeHostNotAllowed)
	if r.Header.Get("X-Request-Id") != "rid-rebind" || r.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("421 headers = %v", r.Header)
	}
	// audited like the other early refusals (no actor: identity never ran)
	if n := auditCount(t, f, "rid-rebind", app.OpDeposit, app.AuditRefused, domain.CodeHostNotAllowed); n != 1 {
		t.Fatalf("421 audit rows = %d", n)
	}
	if n := f.Count(t, `SELECT count(*) FROM audit_logs WHERE request_id = 'rid-rebind' AND actor_scope IS NULL`); n != 1 {
		t.Fatalf("421 audit rows without actor = %d", n)
	}
	// no money moved and the key was never claimed
	if n := f.Count(t, `SELECT count(*) FROM transactions`); n != 0 {
		t.Fatalf("transactions after refused deposit = %d", n)
	}
	if n := f.Count(t, `SELECT count(*) FROM idempotency_records`); n != 0 {
		t.Fatalf("idempotency keys after refused deposit = %d", n)
	}

	// every other non-loopback Host is refused on every kind of route
	for _, host := range []string{
		"attacker.example", "127.0.0.1.attacker.example", "127.0.0.1.attacker.example:" + port,
		"localhost.attacker.example:" + port, "localhost.:" + port, "10.0.0.1:" + port, "0.0.0.0:" + port,
		"[::]:" + port, "[fe80::1]:" + port, "evil.localhost:" + port,
	} {
		for _, c := range []struct{ m, p string }{
			{"GET", "/health/live"}, {"GET", "/health/ready"}, {"GET", "/wallets/" + w.ID}, {"POST", "/transfers"},
			{"DELETE", "/wallets"}, {"GET", "/no/such/route"},
		} {
			var body any
			if c.m == "POST" {
				body = `{}`
			}
			wantProblem(t, f.Do(t, c.m, c.p, body, with(user("alice"), "Host", host)), 421, domain.CodeHostNotAllowed)
		}
	}

	// empty Host (HTTP/1.0 without a Host header) is refused too
	d := net.Dialer{Timeout: 5 * time.Second}
	conn, err := d.DialContext(t.Context(), "tcp", f.HTTP.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(conn, "GET /api/v1/wallets HTTP/1.0\r\nX-User-Id: alice\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != 421 || !strings.Contains(string(b), `"HOST_NOT_ALLOWED"`) {
		t.Fatalf("empty Host: %d %s", res.StatusCode, b)
	}

	// loopback names and literals (any port, any case) are accepted
	for _, host := range []string{"localhost:8080", "127.0.0.1:8080", "[::1]:8080", "LocalHost:" + port, "127.0.0.2",
		"[::1]", "localhost"} {
		if r := f.Do(t, "GET", "/wallets", nil, with(user("alice"), "Host", host)); r.Status != http.StatusOK {
			t.Fatalf("Host %q: %d %s", host, r.Status, r.Body)
		}
	}
	// the refused key is still usable from a legitimate origin
	r = f.Do(t, "POST", "/wallets/"+w.ID+"/deposits", dep, with(user("alice"), "Host", "localhost:"+port, "Idempotency-Key", "rebind-1"))
	if r.Status != http.StatusCreated {
		t.Fatalf("deposit from loopback Host: %d %s", r.Status, r.Body)
	}
}
