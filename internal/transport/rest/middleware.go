package rest

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"regexp"
	"runtime/debug"
	"strings"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/logx"
)

// reqState is the mutable per-request state shared by the global middleware
// (request id, access log, recover) and the per-route chain.
type reqState struct {
	requestID string
	route     string
	op        string
	actor     app.Actor
	idemKey   string
	body      []byte
}

type stateKey struct{}

func stateOf(ctx context.Context) *reqState {
	if st, ok := ctx.Value(stateKey{}).(*reqState); ok {
		return st
	}
	return &reqState{}
}

var requestIDRe = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)

// statusWriter records the status for the access log and recover.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// ServeHTTP is the global chain: requestID → accessLog → recover → inflight →
// secureHeaders → hostGuard → mux (architecture §10.2, hostGuard: SEC-1).
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// requestID: accept exactly one well-formed X-Request-Id, else generate
	st := &reqState{}
	if v, n := headerValue(r.Header, "X-Request-Id"); n == 1 && requestIDRe.MatchString(v) {
		st.requestID = v
	} else {
		st.requestID = h.cfg.IDs.NewID()
	}
	w.Header().Set("X-Request-Id", st.requestID)
	ctx := logx.WithRequestID(context.WithValue(r.Context(), stateKey{}, st), st.requestID)
	r = r.WithContext(ctx)

	// accessLog (never bodies)
	sw := &statusWriter{ResponseWriter: w}
	start := time.Now()
	defer func() {
		h.cfg.Log.InfoContext(ctx, "http request", "method", r.Method, "route", st.route, "status", sw.status,
			"duration_ms", time.Since(start).Milliseconds())
	}()

	// recover: panic → stack in the log, safe 500, audit "failed" on state-changing routes
	defer func() {
		v := recover()
		if v == nil {
			return
		}
		if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
			panic(v)
		}
		h.cfg.Log.ErrorContext(ctx, "panic in handler", "route", st.route, "panic", v, "stack", string(debug.Stack()))
		if st.op != "" {
			h.cfg.Service.RecordFailure(ctx, st.call(), st.op, domain.CodeInternal, st.idemKey)
		}
		if sw.status == 0 {
			writeProblem(sw, newProblem(domain.CodeInternal, "", st.requestID), 0)
		}
	}()

	// inflight (graceful shutdown waits for it)
	h.cfg.Inflight.Begin()
	defer h.cfg.Inflight.End()

	// secureHeaders
	sw.Header().Set("X-Content-Type-Options", "nosniff")
	sw.Header().Set("Cache-Control", "no-store")

	// hostGuard (development identity mode only, SEC-1)
	if h.cfg.LoopbackHostOnly && !loopbackHost(r.Host) {
		h.refuseHost(sw, r, st)
		return
	}

	h.mux.ServeHTTP(sw, r)
}

// devIdentity is the development identity stub (identity_dev): exactly one
// valid-UTF-8 X-User-Id accepted by app.NewUserActor. NOT production
// authentication; phase 8 replaces it with JWT.
func devIdentity(hd http.Header) (app.Actor, bool) {
	v, n := headerValue(hd, "X-User-Id")
	if n != 1 || len(hd.Values("X-User-Id")) != 1 {
		return app.Actor{}, false
	}
	a, err := app.NewUserActor(v)
	if err != nil {
		return app.Actor{}, false
	}
	return a, true
}

// jsonContentType accepts application/json with at most a utf-8 charset.
func jsonContentType(hd http.Header) bool {
	vals := hd.Values("Content-Type")
	if len(vals) != 1 {
		return false
	}
	mt, params, err := mime.ParseMediaType(vals[0])
	if err != nil || mt != "application/json" {
		return false
	}
	for k, v := range params {
		if k != "charset" || !strings.EqualFold(v, "utf-8") {
			return false
		}
	}
	return true
}

// readBody enforces the 64 KiB cap before the handler: a declared
// Content-Length above the cap is refused at once; otherwise the body is read
// through http.MaxBytesReader. It returns "" when the whole body was read,
// PAYLOAD_TOO_LARGE over the cap, and REQUEST_CANCELLED when the read broke
// (client went away, read timeout): a truncated body is not the client's
// malformed JSON, so it is never handed to the decoder.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, domain.ErrorCode) {
	if r.ContentLength > MaxBodyBytes {
		return nil, domain.CodePayloadTooLarge
	}
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, domain.CodePayloadTooLarge
		}
		return nil, domain.CodeRequestCancelled
	}
	return b, ""
}
