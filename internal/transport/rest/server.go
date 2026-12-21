// Package rest is the net/http REST transport (/api/v1, architecture §10).
// Handlers build an app.Call (actor, request id, channel) and pass it
// explicitly to the use cases; business logic never reads HTTP headers.
package rest

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/server"
)

// Prefix is the base path of every route.
const Prefix = "/api/v1"

// MaxBodyBytes caps request bodies (R-API-4).
const MaxBodyBytes = 64 << 10

// Service is the subset of *app.Service the REST transport uses.
type Service interface {
	CreateWallet(ctx context.Context, call app.Call, cmd app.CreateWalletCommand) (app.WalletView, error)
	ListWallets(ctx context.Context, call app.Call) ([]app.WalletView, error)
	GetWallet(ctx context.Context, call app.Call, id string) (app.WalletView, error)
	Deposit(ctx context.Context, call app.Call, cmd app.DepositCommand) (app.CommandResult, error)
	Transfer(ctx context.Context, call app.Call, cmd app.TransferCommand) (app.CommandResult, error)
	History(ctx context.Context, call app.Call, walletID, cursor string, limit *int) (app.HistoryPage, error)
	GetTransfer(ctx context.Context, call app.Call, txID string) (app.TransactionView, error)
	Dashboard(ctx context.Context, call app.Call, recentLimit *int) (app.DashboardView, error)
	RecordRefusal(ctx context.Context, call app.Call, op string, code domain.ErrorCode, idempotencyKey string)
	RecordFailure(ctx context.Context, call app.Call, op string, code domain.ErrorCode, idempotencyKey string)
}

var _ Service = (*app.Service)(nil)

// Config wires the handler.
type Config struct {
	Service  Service
	Health   ports.HealthChecker // database ping for readiness
	Ready    *server.Readiness
	Inflight *server.Inflight
	IDs      ports.IDGenerator // request ids
	Log      *slog.Logger
	// PingTimeout bounds the readiness database ping (default 1s).
	PingTimeout time.Duration
	// LoopbackHostOnly refuses every request whose Host is not a loopback
	// name or literal with 421 HOST_NOT_ALLOWED (DNS-rebinding guard, SEC-1).
	// `serve` sets it while development identity mode is active.
	LoopbackHostOnly bool
}

// Handler is the REST http.Handler.
type Handler struct {
	cfg Config
	mux *http.ServeMux
	eps map[string]map[string]endpoint // mux pattern → method → endpoint
}

// NewHandler builds the router and middleware chain.
func NewHandler(cfg Config) (*Handler, error) {
	if cfg.Service == nil || cfg.Health == nil || cfg.Ready == nil || cfg.Inflight == nil || cfg.IDs == nil {
		return nil, errors.New("rest: missing dependency")
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	if cfg.PingTimeout <= 0 {
		cfg.PingTimeout = time.Second
	}
	h := &Handler{cfg: cfg, mux: http.NewServeMux(), eps: map[string]map[string]endpoint{}}
	h.routes()
	return h, nil
}

// WriteTimeout is the http.Server write timeout. It must exceed
// config.MaxCommandDeadline (25 s) + the 5 s detached COMMIT budget + render;
// config validation caps WALLET_COMMAND_DEADLINE accordingly (REV-2).
const WriteTimeout = 35 * time.Second

// NewHTTPServer returns the http.Server of architecture §10.7. base supplies
// the lifecycle base context (cancelled at a forced stop).
func NewHTTPServer(h http.Handler, base context.Context, log *slog.Logger) *http.Server {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      WriteTimeout,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		BaseContext:       func(net.Listener) context.Context { return base },
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
}

// refuseHost answers a request refused by the loopback Host guard (SEC-1)
// with 421 HOST_NOT_ALLOWED before routing side effects, identity or any
// handler. The route is resolved without running it so that refusals on
// state-changing routes are audited like the other early refusals.
func (h *Handler) refuseHost(w http.ResponseWriter, r *http.Request, st *reqState) {
	if _, pattern := h.mux.Handler(r); pattern != "" {
		if eps, ok := h.eps[pattern]; ok {
			st.route = strings.TrimPrefix(pattern, Prefix)
			st.op = eps[r.Method].op
		}
	}
	h.refuse(w, r, st, domain.CodeHostNotAllowed, nil)
}

// endpoint is one method of one route.
type endpoint struct {
	op       string // audited operation ("" for reads)
	identity bool   // requires X-User-Id
	json     bool   // requires application/json body (read under the 64 KiB cap)
	handle   func(w http.ResponseWriter, r *http.Request, st *reqState)
}

func (h *Handler) routes() {
	reg := func(pattern string, eps map[string]endpoint) {
		methods := make([]string, 0, len(eps))
		for m := range eps {
			methods = append(methods, m)
		}
		sort.Strings(methods)
		allow := strings.Join(methods, ", ")
		h.eps[Prefix+pattern] = eps
		h.mux.HandleFunc(Prefix+pattern, func(w http.ResponseWriter, r *http.Request) {
			st := stateOf(r.Context())
			st.route = pattern
			ep, ok := eps[r.Method]
			if !ok {
				w.Header().Set("Allow", allow)
				h.writeProblem(w, r, domain.CodeMethodNotAllowed, "")
				return
			}
			h.serveEndpoint(w, r, st, ep)
		})
	}
	reg("/health/live", map[string]endpoint{http.MethodGet: {handle: h.live}})
	reg("/health/ready", map[string]endpoint{http.MethodGet: {handle: h.ready}})
	reg("/health", map[string]endpoint{http.MethodGet: {handle: h.ready}})
	reg("/dashboard", map[string]endpoint{http.MethodGet: {identity: true, handle: h.dashboard}})
	reg("/wallets", map[string]endpoint{
		http.MethodGet:  {identity: true, handle: h.listWallets},
		http.MethodPost: {op: app.OpWalletCreate, identity: true, json: true, handle: h.createWallet},
	})
	reg("/wallets/{id}", map[string]endpoint{http.MethodGet: {identity: true, handle: h.getWallet}})
	reg("/wallets/{id}/deposits", map[string]endpoint{
		http.MethodPost: {op: app.OpDeposit, identity: true, json: true, handle: h.deposit},
	})
	reg("/wallets/{id}/transactions", map[string]endpoint{http.MethodGet: {identity: true, handle: h.history}})
	reg("/transfers", map[string]endpoint{
		http.MethodPost: {op: app.OpTransfer, identity: true, json: true, handle: h.transfer},
	})
	reg("/transfers/{id}", map[string]endpoint{http.MethodGet: {identity: true, handle: h.getTransfer}})
	h.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		h.writeProblem(w, r, domain.CodeRouteNotFound, "")
	})
}

// serveEndpoint runs the per-route chain: auditScope → identity (401) →
// contentType (415) → bodyLimit (413) → handler (architecture §10.2).
func (h *Handler) serveEndpoint(w http.ResponseWriter, r *http.Request, st *reqState, ep endpoint) {
	st.op = ep.op
	if ep.identity {
		actor, ok := devIdentity(r.Header)
		if !ok {
			h.refuse(w, r, st, domain.CodeUnauthenticated, nil)
			return
		}
		st.actor = actor
	}
	if ep.json {
		if !jsonContentType(r.Header) {
			h.refuse(w, r, st, domain.CodeUnsupportedMediaType, nil)
			return
		}
		body, code := readBody(w, r)
		if code == domain.CodeRequestCancelled {
			// the body never fully arrived: audited as failed, like a command
			// cancelled by the client
			if st.op != "" {
				h.cfg.Service.RecordFailure(r.Context(), st.call(), st.op, code, "")
			}
			writeProblem(w, newProblem(code, "", st.requestID), 0)
			return
		}
		if code != "" {
			h.refuse(w, r, st, code, nil)
			return
		}
		st.body = body
	}
	ep.handle(w, r, st)
}

// call builds the explicit per-request call for the use cases.
func (st *reqState) call() app.Call {
	return app.Call{Actor: st.actor, RequestID: st.requestID, Channel: app.ChannelREST}
}

// writeProblem writes a problem document without auditing (reads, routing).
func (h *Handler) writeProblem(w http.ResponseWriter, r *http.Request, code domain.ErrorCode, detail string) {
	writeProblem(w, newProblem(code, detail, stateOf(r.Context()).requestID), 0)
}

// refuse writes a transport-level refusal and audits it on state-changing
// routes (401, 413, 415, 400 key/JSON, 422 decode or money parse).
func (h *Handler) refuse(w http.ResponseWriter, r *http.Request, st *reqState, code domain.ErrorCode, e *app.Error) {
	var p Problem
	if e != nil {
		p, _, _ = problemFromError(e, st.requestID)
	} else {
		p = newProblem(code, "", st.requestID)
	}
	if st.op != "" {
		h.cfg.Service.RecordRefusal(r.Context(), st.call(), st.op, domain.ErrorCode(p.Code), st.idemKey)
	}
	writeProblem(w, p, time.Second)
}

// writeErr renders a use-case error (already audited by the use case).
func (h *Handler) writeErr(w http.ResponseWriter, r *http.Request, st *reqState, err error) {
	p, ra, ok := problemFromError(err, st.requestID)
	if !ok {
		h.cfg.Log.ErrorContext(r.Context(), "unexpected handler error", "route", st.route, "err", err)
	}
	if ra <= 0 {
		ra = time.Second
	}
	writeProblem(w, p, ra)
}
