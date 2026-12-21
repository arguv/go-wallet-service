package server

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// recorder collects the ordered event log of one lifecycle run.
type recorder struct {
	mu  sync.Mutex
	log []string
}

func (r *recorder) add(e string) { r.mu.Lock(); r.log = append(r.log, e); r.mu.Unlock() }

func (r *recorder) events() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.log)
}

func (r *recorder) index(e string) int { return slices.Index(r.events(), e) }

// fakeGRPC stands in for *grpc.Server: Serve blocks until GracefulStop/Stop.
type fakeGRPC struct {
	rec      *recorder
	stop     chan struct{}
	once     sync.Once
	serveErr error
	hang     bool // GracefulStop blocks until Stop (a stream that never ends)
}

func newFakeGRPC(rec *recorder) *fakeGRPC { return &fakeGRPC{rec: rec, stop: make(chan struct{})} }

func (g *fakeGRPC) Serve(ln net.Listener) error {
	defer func() { _ = ln.Close() }()
	if g.serveErr != nil {
		return g.serveErr
	}
	<-g.stop
	return nil
}

func (g *fakeGRPC) GracefulStop() {
	g.rec.add("grpc_graceful_stop")
	if g.hang {
		<-g.stop
		return
	}
	g.once.Do(func() { close(g.stop) })
}

func (g *fakeGRPC) Stop() {
	g.rec.add("grpc_stop")
	g.once.Do(func() { close(g.stop) })
}

type fakeHealth struct{ rec *recorder }

func (h fakeHealth) Resume()   { h.rec.add("health_serving") }
func (h fakeHealth) Shutdown() { h.rec.add("health_not_serving") }

type harness struct {
	rec      *recorder
	lc       *Lifecycle
	sigs     chan os.Signal
	httpURL  string
	base     context.Context
	done     chan error
	inflight *Inflight
	grpc     *fakeGRPC
}

// start runs a lifecycle with a real http.Server whose handler is h.
func start(t *testing.T, h http.HandlerFunc, mod func(*Lifecycle)) *harness {
	t.Helper()
	rec := &recorder{}
	hs := &harness{rec: rec, sigs: make(chan os.Signal, 2), done: make(chan error, 1), inflight: &Inflight{}, grpc: newFakeGRPC(rec)}
	base, cancel := context.WithCancel(context.Background())
	hs.base = base
	ready := &Readiness{}
	srv := &http.Server{ReadHeaderTimeout: time.Second, BaseContext: func(net.Listener) context.Context { return base },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hs.inflight.Begin()
			defer hs.inflight.End()
			h(w, r)
		})}
	hs.lc = &Lifecycle{HTTP: srv, GRPC: hs.grpc, Health: fakeHealth{rec}, Ready: ready, Inflight: hs.inflight,
		CancelBase: func() { rec.add("cancel_base"); cancel() },
		Closers:    []func(){func() { rec.add("pg_close") }, func() { rec.add("redis_close") }},
		Timeout:    5 * time.Second, ForcedWait: 2 * time.Second, Signals: hs.sigs, OnEvent: rec.add}
	if mod != nil {
		mod(hs.lc)
	}
	httpLn, err := Listen(context.Background(), "127.0.0.1:0", true)
	if err != nil {
		t.Fatal(err)
	}
	grpcLn, err := Listen(context.Background(), "127.0.0.1:0", true)
	if err != nil {
		t.Fatal(err)
	}
	hs.httpURL = "http://" + httpLn.Addr().String()
	go func() { hs.done <- hs.lc.Run(context.Background(), httpLn, grpcLn) }()
	waitFor(t, func() bool { return ready.Ready() })
	return hs
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func get(url string) (int, error) {
	req, _ := http.NewRequestWithContext(context.Background(), "GET", url, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res.StatusCode, nil
}

func (h *harness) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-h.done:
		return err
	case <-time.After(15 * time.Second):
		t.Fatal("lifecycle did not stop")
		return nil
	}
}

// R-SD-1 / R-T-5: readiness flips before draining, the in-flight request
// completes, and the pools close only after draining.
func TestGracefulShutdownOrder(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	var hs *harness
	hs = start(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(entered)
			<-release
			hs.rec.add("request_done")
		}
		w.WriteHeader(http.StatusOK)
	}, func(l *Lifecycle) { l.DrainDelay = 50 * time.Millisecond })

	result := make(chan int, 1)
	go func() {
		code, err := get(hs.httpURL + "/slow")
		if err != nil {
			code = -1
		}
		result <- code
	}()
	<-entered
	hs.sigs <- syscall.SIGTERM
	waitFor(t, func() bool { return hs.rec.index(EventDrainStart) >= 0 })
	if hs.lc.Ready.Ready() || !hs.lc.Ready.Draining() {
		t.Fatal("readiness must be false while draining")
	}
	if hs.inflight.Count() != 1 {
		t.Fatalf("inflight = %d", hs.inflight.Count())
	}
	time.Sleep(50 * time.Millisecond)
	if slices.Contains(hs.rec.events(), "pg_close") {
		t.Fatal("pool closed while a request is in flight")
	}
	close(release)
	if code := <-result; code != http.StatusOK {
		t.Fatalf("in-flight request = %d", code)
	}
	if err := hs.wait(t); err != nil {
		t.Fatalf("graceful run returned %v", err)
	}
	ev := hs.rec.events()
	order := []string{"health_serving", EventStarted, "health_not_serving", EventNotReady, EventDrainStart,
		"grpc_graceful_stop", "request_done", EventDrained, "pg_close", "redis_close", EventClosed}
	pos := -1
	for _, e := range order {
		i := slices.Index(ev, e)
		if i < 0 || i < pos {
			t.Fatalf("event %q out of order in %v", e, ev)
		}
		pos = i
	}
	if slices.Contains(ev, EventForcedStop) || slices.Contains(ev, "grpc_stop") {
		t.Fatalf("graceful run was forced: %v", ev)
	}
	// new connections are refused after shutdown
	if _, err := get(hs.httpURL + "/"); err == nil {
		t.Fatal("server still accepting after shutdown")
	}
}

// R-T-5: at the deadline the servers are force-stopped, the base context is
// cancelled and the closers still run, after the handler returned.
func TestForcedStopAtDeadline(t *testing.T) {
	entered := make(chan struct{})
	var hs *harness
	hs = start(t, func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done() // never finishes on its own
		hs.rec.add("handler_cancelled")
	}, func(l *Lifecycle) { l.Timeout = 300 * time.Millisecond })
	hs.grpc.hang = true
	go func() { _, _ = get(hs.httpURL + "/") }()
	<-entered
	start := time.Now()
	hs.sigs <- syscall.SIGINT
	if err := hs.wait(t); !errors.Is(err, ErrForcedStop) {
		t.Fatalf("Run = %v, want ErrForcedStop", err)
	}
	if d := time.Since(start); d < 300*time.Millisecond || d > 5*time.Second {
		t.Fatalf("forced stop after %v", d)
	}
	ev := hs.rec.events()
	for _, pair := range [][2]string{{EventForcedStop, "grpc_stop"}, {"grpc_stop", "cancel_base"},
		{"handler_cancelled", EventDrained}, {EventDrained, "pg_close"}, {"pg_close", "redis_close"}} {
		i, j := slices.Index(ev, pair[0]), slices.Index(ev, pair[1])
		if i < 0 || j < 0 || i > j {
			t.Fatalf("%s must precede %s: %v", pair[0], pair[1], ev)
		}
	}
	if hs.base.Err() == nil {
		t.Fatal("base context not cancelled")
	}
}

// A second signal skips the drain delay.
func TestSecondSignalSkipsDrainDelay(t *testing.T) {
	hs := start(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) },
		func(l *Lifecycle) { l.DrainDelay = time.Minute })
	t0 := time.Now()
	hs.sigs <- syscall.SIGTERM
	waitFor(t, func() bool { return hs.rec.index(EventNotReady) >= 0 })
	hs.sigs <- syscall.SIGTERM
	if err := hs.wait(t); err != nil {
		t.Fatal(err)
	}
	if time.Since(t0) > 10*time.Second {
		t.Fatal("drain delay not skipped")
	}
}

// Cancelling the run context also shuts down; a server failure shuts down and
// is returned, with the closers still run.
func TestContextCancelAndServerFailure(t *testing.T) {
	rec := &recorder{}
	g := newFakeGRPC(rec)
	g.serveErr = errors.New("grpc listener broke")
	srv := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.NotFoundHandler()}
	lc := &Lifecycle{HTTP: srv, GRPC: g, Health: fakeHealth{rec}, Ready: &Readiness{}, Inflight: &Inflight{},
		Closers: []func(){func() { rec.add("pg_close") }}, DrainDelay: time.Minute, Timeout: time.Second, OnEvent: rec.add}
	h, _ := Listen(context.Background(), "127.0.0.1:0", true)
	gl, _ := Listen(context.Background(), "127.0.0.1:0", true)
	if err := lc.Run(context.Background(), h, gl); err == nil || !strings.Contains(err.Error(), "grpc listener broke") {
		t.Fatalf("Run = %v", err)
	}
	if !slices.Contains(rec.events(), "pg_close") {
		t.Fatal("closers not run after a server failure")
	}

	rec2 := &recorder{}
	ctx, cancel := context.WithCancel(context.Background())
	lc2 := &Lifecycle{HTTP: &http.Server{ReadHeaderTimeout: time.Second}, GRPC: newFakeGRPC(rec2), Health: fakeHealth{rec2},
		Ready: &Readiness{}, Inflight: &Inflight{}, Timeout: time.Second, OnEvent: rec2.add}
	h2, _ := Listen(context.Background(), "127.0.0.1:0", true)
	g2, _ := Listen(context.Background(), "127.0.0.1:0", true)
	done := make(chan error, 1)
	go func() { done <- lc2.Run(ctx, h2, g2) }()
	waitFor(t, func() bool { return lc2.Ready.Ready() })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("context cancel did not stop the lifecycle")
	}
}

func TestInflightWait(t *testing.T) {
	var f Inflight
	if !f.Wait(context.Background()) {
		t.Fatal("zero count must not block")
	}
	f.Begin()
	f.Begin()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if f.Wait(ctx) {
		t.Fatal("Wait returned true with requests active")
	}
	done := make(chan bool)
	go func() { done <- f.Wait(context.Background()) }()
	f.End()
	f.Begin() // Begin while a Wait is pending is allowed (unlike sync.WaitGroup)
	f.End()
	f.End()
	if !<-done || f.Count() != 0 {
		t.Fatal("Wait did not observe zero")
	}
	f.End() // never negative
	if f.Count() != 0 {
		t.Fatal("negative count")
	}
}

// R-ID-5: listeners are loopback-only while dev identity is active; the bound
// address is re-checked after Listen.
func TestListenLoopbackRule(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:0", "127.0.0.2:0", "localhost:0", "[::1]:0"} {
		ln, err := Listen(context.Background(), addr, true)
		if err != nil {
			if strings.Contains(addr, "::1") || strings.Contains(addr, "127.0.0.2") {
				t.Logf("%s unavailable on this host: %v", addr, err)
				continue
			}
			t.Fatalf("%s: %v", addr, err)
		}
		_ = ln.Close()
	}
	for _, addr := range []string{"0.0.0.0:0", ":0", "[::]:0", "10.0.0.1:0", "example.com:80", "192.168.1.1:0"} {
		if ln, err := Listen(context.Background(), addr, true); err == nil {
			_ = ln.Close()
			t.Fatalf("%s accepted", addr)
		}
	}
	for _, a := range []net.Addr{&net.TCPAddr{IP: net.IPv4zero}, &net.TCPAddr{IP: net.ParseIP("10.1.2.3")}, &net.UnixAddr{Name: "x"}, &net.TCPAddr{}} {
		if checkBound(a) == nil {
			t.Fatalf("%v accepted as loopback", a)
		}
	}
	if checkBound(&net.TCPAddr{IP: net.ParseIP("::1")}) != nil || checkBound(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}) != nil {
		t.Fatal("loopback refused")
	}
	// without dev identity any address may be used (phase 8)
	ln, err := Listen(context.Background(), "127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	_ = ln.Close()
}
