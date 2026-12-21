// Package grpc is the gRPC transport for wallet.ledger.v1.Ledger
// (architecture §11): interceptors, error mapping, health and (development
// only) reflection. Plaintext on loopback until phase 8.
package grpc

import (
	"context"
	"errors"
	"log/slog"
	"time"

	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/server"
)

// MaxRecvMsgSize is close to the largest valid TransferRequest (R-G-3).
const MaxRecvMsgSize = 128 << 10

// MaxHeaderListSize caps the request metadata (header list) a client may send,
// consistent with the REST MaxHeaderBytes of 16 KiB (SEC-2). Without it
// grpc-go accepts up to 16 MiB of metadata per stream.
const MaxHeaderListSize = 16 << 10

// ServiceName is the registered Ledger service name (health status key).
const ServiceName = "wallet.ledger.v1.Ledger"

// Service is the subset of *app.Service the gRPC transport uses.
type Service interface {
	GetBalance(ctx context.Context, call app.Call, id string) (app.WalletView, error)
	Transfer(ctx context.Context, call app.Call, cmd app.TransferCommand) (app.CommandResult, error)
	GetTransaction(ctx context.Context, call app.Call, txID string) (app.TransactionView, error)
	RecordRefusal(ctx context.Context, call app.Call, op string, code domain.ErrorCode, idempotencyKey string)
	RecordFailure(ctx context.Context, call app.Call, op string, code domain.ErrorCode, idempotencyKey string)
}

var _ Service = (*app.Service)(nil)

// Config wires the gRPC server.
type Config struct {
	Service   Service
	Inflight  *server.Inflight
	IDs       ports.IDGenerator
	Log       *slog.Logger
	Allowlist []string // dev identity: accepted x-service-name values
	// Reflection registers server reflection (WALLET_ENV=development only).
	Reflection bool
}

// Server bundles the grpc.Server and its health service.
type Server struct {
	GRPC   *grpclib.Server
	Health *health.Server
	cfg    Config
	allow  map[string]struct{}
}

// NewServer builds the server of architecture §11.2. Health starts
// NOT_SERVING; the lifecycle calls Health.Resume() once both servers run.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Service == nil || cfg.Inflight == nil || cfg.IDs == nil {
		return nil, errors.New("grpc: missing dependency")
	}
	if len(cfg.Allowlist) == 0 {
		return nil, errors.New("grpc: empty service allowlist")
	}
	if cfg.Log == nil {
		cfg.Log = discard()
	}
	s := &Server{cfg: cfg, allow: make(map[string]struct{}, len(cfg.Allowlist))}
	for _, n := range cfg.Allowlist {
		s.allow[n] = struct{}{}
	}
	s.GRPC = grpclib.NewServer(
		grpclib.ChainUnaryInterceptor(s.requestIDInterceptor, s.recoveryInterceptor, s.accessLogInterceptor,
			s.inflightInterceptor, s.identityInterceptor),
		grpclib.MaxRecvMsgSize(MaxRecvMsgSize),
		grpclib.MaxHeaderListSize(MaxHeaderListSize),
		grpclib.StatsHandler(refusalStats{s: s}), // audits the oversize refusal (R-A-1)
		grpclib.MaxConcurrentStreams(100),
		grpclib.ConnectionTimeout(5*time.Second),
		grpclib.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: false}),
		grpclib.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 5 * time.Minute, Time: 2 * time.Minute,
			Timeout: 20 * time.Second}),
	)
	ledgerv1.RegisterLedgerServer(s.GRPC, &ledgerService{s: s})
	s.Health = health.NewServer()
	s.Health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	s.Health.SetServingStatus(ServiceName, healthpb.HealthCheckResponse_SERVING)
	s.Health.Shutdown() // NOT_SERVING until the lifecycle resumes it
	healthpb.RegisterHealthServer(s.GRPC, s.Health)
	if cfg.Reflection {
		reflection.Register(s.GRPC)
	}
	return s, nil
}
