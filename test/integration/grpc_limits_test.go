package integration

// Phase-7 behavioural tests of the gRPC server limits (R-G-3): concurrent
// stream limit, keepalive enforcement and connection (handshake) timeout.
// MaxRecvMsgSize and panic recovery are covered in internal/transport/grpc.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
	"github.com/arguv/go-wallet-service/internal/testsupport/apptest"
)

// MaxConcurrentStreams(100): with 110 Transfer calls in flight on one
// connection and every handler parked after its claim, exactly 100 reach the
// handler; the other 10 wait for stream quota (they are not refused) and all
// 110 complete once the handlers are released.
func TestGRPCMaxConcurrentStreams(t *testing.T) {
	release := make(chan struct{})
	var parked atomic.Int32
	f := apptest.New(t, apptest.Options{Limiter: ratelimit.Unlimited{}, Hooks: hookFunc(func(ctx context.Context, st app.Step) error {
		if st != app.StepAfterClaim {
			return nil
		}
		parked.Add(1)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})})
	a := setupWallet(t, f, "alice", domain.USD, 1_000_000)
	b := setupWallet(t, f, "bob", domain.USD, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sctx := metadata.NewOutgoingContext(ctx, metadata.Pairs("x-service-name", "payouts"))
	const n = 110
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := f.Ledger.Transfer(sctx, &ledgerv1.TransferRequest{IdempotencyKey: fmt.Sprintf("s-%d", i), FromWalletId: string(a),
				ToWalletId: string(b), AmountMinor: 1, Currency: "USD"})
			errs <- err
		}()
	}
	deadline := time.Now().Add(20 * time.Second)
	for parked.Load() < 100 {
		if time.Now().After(deadline) {
			close(release)
			t.Fatalf("only %d handlers reached", parked.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Negative check: give any extra stream the chance to (wrongly) start. A
	// slow host can only make this window weaker, never fail a correct server.
	time.Sleep(500 * time.Millisecond)
	if got := parked.Load(); got != 100 {
		close(release)
		t.Fatalf("handlers running concurrently = %d, want 100 (stream limit)", got)
	}
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("queued call failed: %v", err)
		}
	}
	if walletBalance(t, f, b) != n {
		t.Fatalf("bob %d, want %d", walletBalance(t, f, b), n)
	}
}

// serveTCP serves the fixture's gRPC server on a loopback TCP listener too.
func serveTCP(t *testing.T, f *apptest.Fixture) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = f.GRPC.GRPC.Serve(ln) }()
	return ln.Addr().String()
}

const (
	h2FrameSettings = 0x4
	h2FramePing     = 0x6
	h2FrameGoAway   = 0x7
	h2EnhanceCalm   = 0xb
)

func writeFrame(w io.Writer, typ, flags byte, payload []byte) error {
	hdr := make([]byte, 9)
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(len(payload))) // #nosec G115 -- test frames are tiny (≤ 8 bytes)
	copy(hdr[0:3], l[1:4])
	hdr[3], hdr[4] = typ, flags
	_, err := w.Write(append(hdr, payload...))
	return err
}

func readFrame(r io.Reader) (typ byte, payload []byte, err error) {
	hdr := make([]byte, 9)
	if _, err = io.ReadFull(r, hdr); err != nil {
		return 0, nil, err
	}
	n := int(hdr[0])<<16 | int(hdr[1])<<8 | int(hdr[2])
	payload = make([]byte, n)
	_, err = io.ReadFull(r, payload)
	return hdr[3], payload, err
}

// Keepalive enforcement (MinTime 10s, PermitWithoutStream=false): a raw
// HTTP/2 client that pings repeatedly with no active stream is told to go
// away with ENHANCE_YOUR_CALM / "too_many_pings" and disconnected.
func TestGRPCKeepaliveEnforcement(t *testing.T) {
	f := apptest.New(t, apptest.Options{Limiter: ratelimit.Unlimited{}})
	addr := serveTCP(t, f)
	conn, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(conn, h2FrameSettings, 0, nil); err != nil {
		t.Fatal(err)
	}
	go func() {
		for i := range 10 {
			p := make([]byte, 8)
			binary.BigEndian.PutUint64(p, uint64(i+1))
			if writeFrame(conn, h2FramePing, 0, p) != nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	for {
		typ, payload, err := readFrame(conn)
		if err != nil {
			t.Fatalf("connection ended without GOAWAY: %v", err)
		}
		if typ != h2FrameGoAway {
			continue
		}
		if len(payload) < 8 {
			t.Fatalf("short GOAWAY %x", payload)
		}
		code := binary.BigEndian.Uint32(payload[4:8])
		if code != h2EnhanceCalm || string(payload[8:]) != "too_many_pings" {
			t.Fatalf("GOAWAY code %#x debug %q", code, payload[8:])
		}
		return
	}
}

// ConnectionTimeout(5s): a TCP client that never sends the HTTP/2 preface is
// disconnected by the server after about 5 s (not kept forever).
func TestGRPCConnectionTimeout(t *testing.T) {
	t.Parallel()
	f := apptest.New(t, apptest.Options{Limiter: ratelimit.Unlimited{}})
	addr := serveTCP(t, f)
	conn, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	// The server's 5 s timer cannot fire early, so the lower bound is firm.
	// The upper bound only has to prove "not kept forever": it is generous
	// so that a loaded CI host cannot fail it (REV-3).
	start := time.Now()
	_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	_, err = io.Copy(io.Discard, conn)
	elapsed := time.Since(start)
	if ne := net.Error(nil); errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("server kept a silent connection open for %s", elapsed)
	}
	if elapsed < 4*time.Second || elapsed > 20*time.Second {
		t.Fatalf("silent connection closed after %s, want ≈5s", elapsed)
	}
}
