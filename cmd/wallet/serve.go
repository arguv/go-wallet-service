package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/idgen"
	"github.com/arguv/go-wallet-service/internal/server"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/redis"
	grpct "github.com/arguv/go-wallet-service/internal/transport/grpc"
	"github.com/arguv/go-wallet-service/internal/transport/rest"
)

// cmdServe runs REST and gRPC with graceful shutdown (architecture §13–14):
// config + loopback check → pool (restricted-role check) → Redis client →
// app → REST/gRPC → listeners (loopback re-check) → lifecycle.
// Exit: 0 graceful, 1 forced stop or runtime failure, 2 configuration.
func cmdServe(ctx context.Context, e env, _ []string) int {
	cfg := e.cfg
	devIdentity := cfg.IdentityMode == "dev"
	// R-ID-5: refuse non-loopback listeners before opening any dependency.
	if err := cfg.CheckListeners(); err != nil {
		_, _ = fmt.Fprintf(e.stderr, "wallet serve: refusing to start: %v\n", err)
		return exitUsageCfg
	}
	if err := cfg.RequireDatabase(); err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitUsageCfg
	}
	if devIdentity {
		e.log.WarnContext(ctx, "development identity is active: X-User-Id / x-service-name are trusted; NOT production authentication; loopback listeners only")
	}

	pool, err := postgres.NewPool(ctx, cfg.DatabaseURL, postgres.PoolOptions{MaxConns: cfg.DBMaxConns, MinConns: cfg.DBMinConns})
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitUsageCfg
	}
	closePool := sync1(pool.Close)
	defer closePool()
	if err := postgres.CheckRestrictedRole(ctx, pool); err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitUsageCfg
	}
	redis.SetLogger(e.log) // go-redis lines into the JSON log (MQA-2)
	rdb, err := redis.NewClient(cfg.RedisURL, cfg.RedisTimeout)
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitUsageCfg
	}
	closeRedis := sync1(func() { _ = rdb.Close() })
	defer closeRedis()
	limiter, err := redis.NewLimiter(rdb, cfg.RateLimitPerMinute, cfg.RateLimitBurst, cfg.RedisTimeout)
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitUsageCfg
	}

	store := postgres.New(pool, postgres.Options{Log: e.log})
	ids := idgen.New()
	svc, err := app.NewService(app.Deps{UoW: store, Idempotency: store.Idempotency(), Audit: store.AuditLog(),
		Limiter: limiter, Queries: store, IDs: ids, Log: e.log},
		app.Options{Lease: cfg.IdempotencyLease, CommandDeadline: cfg.CommandDeadline})
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitUsageCfg
	}

	base, cancelBase := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelBase()
	ready, inflight := &server.Readiness{}, &server.Inflight{}
	h, err := rest.NewHandler(rest.Config{Service: svc, Health: store, Ready: ready, Inflight: inflight, IDs: ids, Log: e.log,
		LoopbackHostOnly: devIdentity}) // SEC-1: DNS-rebinding guard
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitFailure
	}
	httpSrv := rest.NewHTTPServer(h, base, e.log)
	gs, err := grpct.NewServer(grpct.Config{Service: svc, Inflight: inflight, IDs: ids, Log: e.log,
		Allowlist: cfg.GRPCServiceAllowlist, Reflection: cfg.Env == "development"})
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitFailure
	}

	httpLn, err := server.Listen(ctx, cfg.RESTAddr, devIdentity)
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitFailure
	}
	grpcLn, err := server.Listen(ctx, cfg.GRPCAddr, devIdentity)
	if err != nil {
		_ = httpLn.Close()
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitFailure
	}

	sigs := e.signals
	if sigs == nil {
		ch := make(chan os.Signal, 2)
		signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(ch)
		sigs = ch
	}
	lc := &server.Lifecycle{HTTP: httpSrv, GRPC: gs.GRPC, Health: gs.Health, Ready: ready, Inflight: inflight,
		CancelBase: cancelBase, Closers: []func(){closePool, closeRedis},
		DrainDelay: cfg.ShutdownDrainDelay, Timeout: cfg.ShutdownTimeout, Signals: sigs, Log: e.log, OnEvent: e.onEvent}
	switch err := lc.Run(ctx, httpLn, grpcLn); {
	case err == nil:
		return exitOK
	case errors.Is(err, server.ErrForcedStop):
		return exitFailure
	default:
		_, _ = fmt.Fprintln(e.stderr, "wallet serve:", err)
		return exitFailure
	}
}

// sync1 makes a close function idempotent (lifecycle closers + defers).
func sync1(f func()) func() {
	done := false
	return func() {
		if !done {
			done = true
			f()
		}
	}
}
