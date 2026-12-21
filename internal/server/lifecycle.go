// Package server owns listeners, readiness, in-flight tracking and graceful
// shutdown (architecture §13, R-SD-1). It depends only on the standard
// library: the HTTP server, the gRPC server and the gRPC health service are
// passed in through small interfaces (*http.Server, *grpc.Server and
// *health.Server satisfy them).
package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Readiness is the process-wide readiness flag. Ready() is true only after
// startup and before shutdown begins.
type Readiness struct {
	started  atomic.Bool
	draining atomic.Bool
}

// MarkStarted marks the servers as serving.
func (r *Readiness) MarkStarted() { r.started.Store(true) }

// MarkDraining marks the instance as shutting down (readiness 503).
func (r *Readiness) MarkDraining() { r.draining.Store(true) }

// Draining reports whether shutdown has begun.
func (r *Readiness) Draining() bool { return r.draining.Load() }

// Ready reports started && !draining.
func (r *Readiness) Ready() bool { return r.started.Load() && !r.draining.Load() }

// Inflight counts active requests (REST middleware and gRPC interceptor).
// Unlike sync.WaitGroup it allows Begin after a Wait has started.
type Inflight struct {
	mu      sync.Mutex
	n       int
	waiters []chan struct{}
}

// Begin registers one active request.
func (f *Inflight) Begin() {
	f.mu.Lock()
	f.n++
	f.mu.Unlock()
}

// End unregisters one active request.
func (f *Inflight) End() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.n > 0 {
		f.n--
	}
	if f.n == 0 {
		for _, w := range f.waiters {
			close(w)
		}
		f.waiters = nil
	}
}

// Count returns the number of active requests.
func (f *Inflight) Count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.n
}

// Wait blocks until no request is active or ctx ends; it reports whether the
// count reached zero.
func (f *Inflight) Wait(ctx context.Context) bool {
	f.mu.Lock()
	if f.n == 0 {
		f.mu.Unlock()
		return true
	}
	ch := make(chan struct{})
	f.waiters = append(f.waiters, ch)
	f.mu.Unlock()
	select {
	case <-ch:
		return true
	case <-ctx.Done():
		return false
	}
}

// HTTPServer is the subset of *http.Server the lifecycle drives.
type HTTPServer interface {
	Serve(net.Listener) error
	Shutdown(context.Context) error
	Close() error
}

// GRPCServer is the subset of *grpc.Server the lifecycle drives.
type GRPCServer interface {
	Serve(net.Listener) error
	GracefulStop()
	Stop()
}

// HealthService is the subset of *health.Server the lifecycle drives.
type HealthService interface {
	Resume()   // all services SERVING
	Shutdown() // all services NOT_SERVING
}

// ErrForcedStop is returned by Run when the drain deadline passed and the
// servers were force-stopped.
var ErrForcedStop = errors.New("server: drain deadline exceeded; forced stop")

// Lifecycle runs both servers and orchestrates the shutdown sequence.
type Lifecycle struct {
	HTTP       HTTPServer
	GRPC       GRPCServer
	Health     HealthService
	Ready      *Readiness
	Inflight   *Inflight
	CancelBase context.CancelFunc // cancels the request base context at a forced stop
	// Closers run in order only after request draining (PostgreSQL pool, then Redis).
	Closers    []func()
	DrainDelay time.Duration
	Timeout    time.Duration
	// ForcedWait bounds the extra wait for in-flight requests after a forced stop (default 5s).
	ForcedWait time.Duration
	Signals    <-chan os.Signal
	Log        *slog.Logger
	// OnEvent observes the sequence (tests); nil in production.
	OnEvent func(event string)
}

// Lifecycle events reported to OnEvent, in order of occurrence.
const (
	EventStarted    = "started"
	EventNotReady   = "not_ready"
	EventDrainStart = "drain_start"
	EventDrained    = "drained"
	EventForcedStop = "forced_stop"
	EventClosed     = "closed"
)

func (l *Lifecycle) event(e string) {
	if l.OnEvent != nil {
		l.OnEvent(e)
	}
}

func (l *Lifecycle) logger() *slog.Logger {
	if l.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return l.Log
}

// Run serves on both listeners until a signal arrives, ctx ends or a server
// fails, then shuts down (architecture §13 steps 1–9). It returns nil after a
// graceful stop, ErrForcedStop after a forced stop, or the server error.
func (l *Lifecycle) Run(ctx context.Context, httpLn, grpcLn net.Listener) error {
	log := l.logger()
	errc := make(chan error, 2)
	go func() {
		if err := l.HTTP.Serve(httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()
	go func() {
		// grpc.Server.Serve returns nil after GracefulStop/Stop.
		if err := l.GRPC.Serve(grpcLn); err != nil {
			errc <- err
		}
	}()
	// 1. serving
	l.Health.Resume()
	l.Ready.MarkStarted()
	l.event(EventStarted)
	log.InfoContext(ctx, "serving", "rest_addr", httpLn.Addr().String(), "grpc_addr", grpcLn.Addr().String())

	// 2. wait for a signal, cancellation or a server failure
	var serveErr error
	select {
	case sig := <-l.Signals:
		log.InfoContext(ctx, "shutdown signal received", "signal", sig.String())
	case <-ctx.Done():
		log.InfoContext(ctx, "shutdown requested", "reason", context.Cause(ctx).Error())
	case serveErr = <-errc:
		log.ErrorContext(ctx, "server failed; shutting down", "err", serveErr)
	}

	// 3. not ready
	l.Ready.MarkDraining()
	l.Health.Shutdown()
	l.event(EventNotReady)

	// 4. drain delay (a second signal skips it)
	if l.DrainDelay > 0 && serveErr == nil {
		t := time.NewTimer(l.DrainDelay)
		select {
		case <-t.C:
		case <-l.Signals:
			log.InfoContext(ctx, "second signal: skipping drain delay")
		}
		t.Stop()
	}

	// 5. drain both servers in parallel under one deadline
	l.event(EventDrainStart)
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.Timeout)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := l.HTTP.Shutdown(deadline); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			log.WarnContext(ctx, "http shutdown", "err", err)
		}
	}()
	go func() {
		defer wg.Done()
		l.GRPC.GracefulStop()
	}()
	drained := make(chan struct{})
	go func() { wg.Wait(); close(drained) }()

	forced := false
	select {
	case <-drained:
	case <-deadline.Done():
		// 6. force-stop what is left
		forced = true
		l.event(EventForcedStop)
		log.WarnContext(ctx, "drain deadline exceeded; forcing stop", "timeout", l.Timeout.String())
		l.GRPC.Stop()
		_ = l.HTTP.Close()
		if l.CancelBase != nil {
			l.CancelBase()
		}
		<-drained
	}

	// 7. wait for handlers still running (bounded after a forced stop)
	wait := context.WithoutCancel(ctx)
	if forced {
		fw := l.ForcedWait
		if fw <= 0 {
			fw = 5 * time.Second
		}
		var c context.CancelFunc
		wait, c = context.WithTimeout(wait, fw)
		defer c()
	}
	if l.Inflight != nil {
		if !l.Inflight.Wait(wait) {
			log.ErrorContext(ctx, "requests still running after forced stop", "inflight", l.Inflight.Count())
		}
	}
	l.event(EventDrained)
	if l.CancelBase != nil {
		l.CancelBase()
	}

	// 8. close dependencies only after draining
	for _, c := range l.Closers {
		c()
	}
	l.event(EventClosed)
	log.InfoContext(ctx, "shutdown complete", "forced", forced)

	// 9. result
	switch {
	case serveErr != nil:
		return serveErr
	case forced:
		return ErrForcedStop
	}
	return nil
}
