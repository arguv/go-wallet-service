package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/arguv/go-wallet-service/internal/app/ports"
)

// Options tunes the service. Zero values take the defaults below.
type Options struct {
	Lease           time.Duration // idempotency claim lease, default 30s
	CommandDeadline time.Duration // whole money transaction incl. retries, default 25s, must be < Lease
	CleanupTimeout  time.Duration // release/audit on a detached context, default 2s
	Hooks           Hooks         // test-only; nil in production
}

// Deps are the ports the service needs.
type Deps struct {
	UoW         ports.UnitOfWork
	Idempotency ports.IdempotencyStore
	Audit       ports.AuditLog
	Limiter     ports.RateLimiter
	Queries     ports.Queries
	Clock       ports.Clock
	IDs         ports.IDGenerator
	Log         *slog.Logger
}

// Service implements every use case.
type Service struct {
	uow     ports.UnitOfWork
	idem    ports.IdempotencyStore
	audit   ports.AuditLog
	limiter ports.RateLimiter
	q       ports.Queries
	clock   ports.Clock
	ids     ports.IDGenerator
	log     *slog.Logger
	opt     Options
}

// NewService validates dependencies and options.
func NewService(d Deps, opt Options) (*Service, error) {
	if d.UoW == nil || d.Idempotency == nil || d.Audit == nil || d.Limiter == nil || d.Queries == nil || d.IDs == nil {
		return nil, errors.New("app: missing dependency")
	}
	if d.Clock == nil {
		d.Clock = SystemClock{}
	}
	if d.Log == nil {
		d.Log = slog.New(slog.DiscardHandler)
	}
	if opt.Lease == 0 {
		opt.Lease = 30 * time.Second
	}
	if opt.CommandDeadline == 0 {
		opt.CommandDeadline = 25 * time.Second
	}
	if opt.CleanupTimeout == 0 {
		opt.CleanupTimeout = 2 * time.Second
	}
	if opt.CommandDeadline >= opt.Lease {
		return nil, errors.New("app: command deadline must be shorter than the idempotency lease")
	}
	return &Service{uow: d.UoW, idem: d.Idempotency, audit: d.Audit, limiter: d.Limiter, q: d.Queries,
		clock: d.Clock, ids: d.IDs, log: d.Log, opt: opt}, nil
}

// SystemClock is the wall clock.
type SystemClock struct{}

// Now returns time.Now().
func (SystemClock) Now() time.Time { return time.Now() }

func (s *Service) now() time.Time { return s.clock.Now().UTC().Truncate(time.Microsecond) }

// cleanupCtx is detached from client cancellation and bounded by CleanupTimeout.
func (s *Service) cleanupCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), s.opt.CleanupTimeout)
}
