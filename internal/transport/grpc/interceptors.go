package grpc

import (
	"context"
	"errors"
	"log/slog"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/logx"
)

// Metadata keys.
const (
	MDRequestID   = "x-request-id"
	MDServiceName = "x-service-name"
	MDErrorCode   = "x-error-code"
	MDRetryAfter  = "x-retry-after-ms"
	MDReplayed    = "idempotent-replayed"
)

// callState is the mutable per-call state shared by the interceptors.
type callState struct {
	requestID string
	actor     app.Actor
	op        string // audited operation ("" for reads)
	idemKey   string
}

type stateKey struct{}

func stateOf(ctx context.Context) *callState {
	if st, ok := ctx.Value(stateKey{}).(*callState); ok {
		return st
	}
	return &callState{}
}

func (st *callState) call() app.Call {
	return app.Call{Actor: st.actor, RequestID: st.requestID, Channel: app.ChannelGRPC}
}

var requestIDRe = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)

// mdValue returns the single valid-UTF-8 value of a metadata key and the
// number of values present.
func mdValue(md metadata.MD, key string) (string, int) {
	vals := md.Get(key)
	if len(vals) != 1 || !utf8.ValidString(vals[0]) {
		return "", len(vals)
	}
	return vals[0], 1
}

// requestIDFrom returns the single valid x-request-id or a fresh id.
func (s *Server) requestIDFrom(md metadata.MD) string {
	if v, n := mdValue(md, MDRequestID); n == 1 && requestIDRe.MatchString(v) {
		return v
	}
	return s.cfg.IDs.NewID()
}

func (s *Server) requestIDInterceptor(ctx context.Context, req any, _ *grpclib.UnaryServerInfo, next grpclib.UnaryHandler) (any, error) {
	markReached(ctx)
	md, _ := metadata.FromIncomingContext(ctx)
	st := &callState{requestID: s.requestIDFrom(md)}
	_ = grpclib.SetHeader(ctx, metadata.Pairs(MDRequestID, st.requestID))
	ctx = logx.WithRequestID(context.WithValue(ctx, stateKey{}, st), st.requestID)
	return next(ctx, req)
}

func (s *Server) recoveryInterceptor(ctx context.Context, req any, info *grpclib.UnaryServerInfo, next grpclib.UnaryHandler) (resp any, err error) {
	defer func() {
		v := recover()
		if v == nil {
			return
		}
		st := stateOf(ctx)
		s.cfg.Log.ErrorContext(ctx, "panic in grpc handler", "method", info.FullMethod, "panic", v, "stack", string(debug.Stack()))
		if st.op != "" {
			s.cfg.Service.RecordFailure(ctx, st.call(), st.op, domain.CodeInternal, st.idemKey)
		}
		resp, err = nil, s.statusErr(ctx, app.NewError(domain.CodeInternal, app.Message(domain.CodeInternal)))
	}()
	return next(ctx, req)
}

func (s *Server) accessLogInterceptor(ctx context.Context, req any, info *grpclib.UnaryServerInfo, next grpclib.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := next(ctx, req)
	s.cfg.Log.InfoContext(ctx, "grpc request", "method", info.FullMethod, "code", status.Code(err).String(),
		"duration_ms", time.Since(start).Milliseconds())
	return resp, err
}

func (s *Server) inflightInterceptor(ctx context.Context, req any, _ *grpclib.UnaryServerInfo, next grpclib.UnaryHandler) (any, error) {
	s.cfg.Inflight.Begin()
	defer s.cfg.Inflight.End()
	return next(ctx, req)
}

// identityInterceptor is the development identity stub (identity_dev): the
// caller is the service named by exactly one x-service-name value, accepted
// only if it is on the configured allowlist. NOT production authentication;
// phase 8 replaces it with mTLS + SPIFFE. Health and reflection are exempt.
func (s *Server) identityInterceptor(ctx context.Context, req any, info *grpclib.UnaryServerInfo, next grpclib.UnaryHandler) (any, error) {
	if exemptMethod(info.FullMethod) {
		return next(ctx, req)
	}
	st := stateOf(ctx)
	if info.FullMethod == ledgerv1.Ledger_Transfer_FullMethodName {
		st.op = app.OpTransfer
		if t, ok := req.(*ledgerv1.TransferRequest); ok {
			st.idemKey = t.GetIdempotencyKey()
		}
	}
	actor, ok := s.devIdentity(ctx)
	if !ok {
		if st.op != "" {
			s.cfg.Service.RecordRefusal(ctx, st.call(), st.op, domain.CodeUnauthenticated, st.idemKey)
		}
		return nil, s.statusErr(ctx, app.NewError(domain.CodeUnauthenticated, app.Message(domain.CodeUnauthenticated)))
	}
	st.actor = actor
	return next(ctx, req)
}

func exemptMethod(full string) bool {
	return strings.HasPrefix(full, "/grpc.health.v1.Health/") || strings.HasPrefix(full, "/grpc.reflection.")
}

func (s *Server) devIdentity(ctx context.Context) (app.Actor, bool) {
	md, _ := metadata.FromIncomingContext(ctx)
	name, n := mdValue(md, MDServiceName)
	if n != 1 {
		return app.Actor{}, false
	}
	if _, ok := s.allow[name]; !ok {
		return app.Actor{}, false
	}
	a, err := app.NewServiceActor(name)
	if err != nil {
		return app.Actor{}, false
	}
	return a, true
}

// statusErr converts an application error into a gRPC status with the
// x-error-code trailer (and x-retry-after-ms for 429/503-class codes).
func (s *Server) statusErr(ctx context.Context, err error) error {
	var e *app.Error
	if !errors.As(err, &e) {
		s.cfg.Log.ErrorContext(ctx, "unexpected grpc handler error", "err", err)
		e = app.NewError(domain.CodeInternal, app.Message(domain.CodeInternal))
	}
	tr := metadata.Pairs(MDErrorCode, string(e.Code))
	if retryable(e.Code) {
		ms := e.RetryAfter.Milliseconds()
		if ms < 1 {
			ms = 1000
		}
		tr.Append(MDRetryAfter, strconv.FormatInt(ms, 10))
	}
	_ = grpclib.SetTrailer(ctx, tr)
	return status.Error(Code(e.Code), e.Message)
}

// discard is a logger that drops everything.
func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }
