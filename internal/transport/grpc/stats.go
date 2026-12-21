package grpc

import (
	"context"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/logx"
)

// refusalStats audits state-changing calls that grpc-go refuses before any
// unary interceptor runs (R-A-1). The only such refusal in practice is a
// request over MaxRecvMsgSize: the generated handler decodes the message
// before calling the interceptor chain, so the identity interceptor never
// sees it. grpc-go has already written RESOURCE_EXHAUSTED when stats.End
// fires, so no x-request-id header or x-error-code trailer can be added;
// the audit row carries the client's valid x-request-id (or a fresh id).
type refusalStats struct{ s *Server }

// rpcTag records whether the interceptor chain was reached for one RPC.
type rpcTag struct {
	method  string
	reached atomic.Bool
}

type rpcTagKey struct{}

// markReached flags the RPC as handled by the interceptor chain.
func markReached(ctx context.Context) {
	if t, ok := ctx.Value(rpcTagKey{}).(*rpcTag); ok {
		t.reached.Store(true)
	}
}

func (h refusalStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return context.WithValue(ctx, rpcTagKey{}, &rpcTag{method: info.FullMethodName})
}

func (h refusalStats) HandleRPC(ctx context.Context, rs stats.RPCStats) {
	end, ok := rs.(*stats.End)
	if !ok || end.Error == nil {
		return
	}
	t, ok := ctx.Value(rpcTagKey{}).(*rpcTag)
	if !ok || t.reached.Load() || t.method != ledgerv1.Ledger_Transfer_FullMethodName ||
		status.Code(end.Error) != codes.ResourceExhausted {
		return
	}
	s := h.s
	s.cfg.Inflight.Begin()
	defer s.cfg.Inflight.End()
	md, _ := metadata.FromIncomingContext(ctx)
	rid := s.requestIDFrom(md)
	ctx = logx.WithRequestID(ctx, rid)
	s.cfg.Log.InfoContext(ctx, "grpc request refused before handler", "method", t.method, "code", codes.ResourceExhausted.String())
	s.cfg.Service.RecordRefusal(ctx, app.Call{RequestID: rid, Channel: app.ChannelGRPC}, app.OpTransfer,
		domain.CodePayloadTooLarge, "")
}

func (refusalStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (refusalStats) HandleConn(context.Context, stats.ConnStats)                       {}
