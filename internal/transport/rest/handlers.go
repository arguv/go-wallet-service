package rest

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// ---- health (no identity, not audited) ----

func (h *Handler) live(w http.ResponseWriter, _ *http.Request, _ *reqState) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// ready serves /health/ready and its legacy alias /health: 200 when the
// database answers and the instance is not shutting down, else a 503 problem
// with checks. Redis is deliberately not part of readiness (R-RL-7).
func (h *Handler) ready(w http.ResponseWriter, r *http.Request, st *reqState) {
	db := "ok"
	ctx, cancel := context.WithTimeout(r.Context(), h.cfg.PingTimeout)
	defer cancel()
	if err := h.cfg.Health.Ping(ctx); err != nil {
		db = "fail"
	}
	shutdown := "ok"
	if !h.cfg.Ready.Ready() {
		shutdown = "draining"
	}
	if db == "ok" && shutdown == "ok" {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "checks": map[string]string{"database": "ok"}})
		return
	}
	p := newProblem(domain.CodeServiceUnavailable, "", st.requestID)
	p.Checks = map[string]string{"database": db, "shutdown": shutdown}
	writeProblem(w, p, time.Second)
}

// ---- wallets ----

func (h *Handler) createWallet(w http.ResponseWriter, r *http.Request, st *reqState) {
	req, e := DecodeCreateWallet(st.body)
	if e != nil {
		h.refuse(w, r, st, e.Code, e)
		return
	}
	v, err := h.cfg.Service.CreateWallet(r.Context(), st.call(), app.CreateWalletCommand{Currency: domain.Currency(req.Currency)})
	if err != nil {
		h.writeErr(w, r, st, err)
		return
	}
	w.Header().Set("Location", Prefix+"/wallets/"+string(v.ID))
	writeJSON(w, http.StatusCreated, walletJSON(v))
}

func (h *Handler) listWallets(w http.ResponseWriter, r *http.Request, st *reqState) {
	ws, err := h.cfg.Service.ListWallets(r.Context(), st.call())
	if err != nil {
		h.writeErr(w, r, st, err)
		return
	}
	out := WalletListJSON{Wallets: make([]WalletJSON, 0, len(ws))}
	for _, v := range ws {
		out.Wallets = append(out.Wallets, walletJSON(v))
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *Handler) getWallet(w http.ResponseWriter, r *http.Request, st *reqState) {
	v, err := h.cfg.Service.GetWallet(r.Context(), st.call(), r.PathValue("id"))
	if err != nil {
		h.writeErr(w, r, st, err)
		return
	}
	writeJSON(w, http.StatusOK, walletJSON(v))
}

// ---- money commands: Idempotency-Key → decode → parse money → use case ----

func (h *Handler) deposit(w http.ResponseWriter, r *http.Request, st *reqState) {
	key, code := ParseIdempotencyKey(r.Header)
	if code != "" {
		h.refuse(w, r, st, code, nil)
		return
	}
	st.idemKey = key
	req, e := DecodeDeposit(st.body)
	if e != nil {
		h.refuse(w, r, st, e.Code, e)
		return
	}
	m, e := parseMoney(req.Amount, req.Currency)
	if e != nil {
		h.refuse(w, r, st, e.Code, e)
		return
	}
	res, err := h.cfg.Service.Deposit(r.Context(), st.call(), app.DepositCommand{IdempotencyKey: key,
		WalletID: domain.WalletID(r.PathValue("id")), Amount: m, Reference: req.Reference, Metadata: req.Metadata})
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	if err == nil && res.Outcome.Result == nil {
		err = app.NewError(domain.CodeInternal, app.Message(domain.CodeInternal))
	}
	if err != nil {
		h.writeErr(w, r, st, err)
		return
	}
	writeJSON(w, http.StatusCreated, depositJSON(*res.Outcome.Result))
}

func (h *Handler) transfer(w http.ResponseWriter, r *http.Request, st *reqState) {
	key, code := ParseIdempotencyKey(r.Header)
	if code != "" {
		h.refuse(w, r, st, code, nil)
		return
	}
	st.idemKey = key
	req, e := DecodeTransfer(st.body)
	if e != nil {
		h.refuse(w, r, st, e.Code, e)
		return
	}
	m, e := parseMoney(req.Amount, req.Currency)
	if e != nil {
		h.refuse(w, r, st, e.Code, e)
		return
	}
	res, err := h.cfg.Service.Transfer(r.Context(), st.call(), app.TransferCommand{IdempotencyKey: key,
		From: domain.WalletID(req.FromWalletID), To: domain.WalletID(req.ToWalletID), Amount: m,
		Reference: req.Reference, Metadata: req.Metadata})
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	if err == nil && res.Outcome.Result == nil {
		err = app.NewError(domain.CodeInternal, app.Message(domain.CodeInternal))
	}
	if err != nil {
		h.writeErr(w, r, st, err)
		return
	}
	t := transferJSON(*res.Outcome.Result)
	w.Header().Set("Location", Prefix+"/transfers/"+t.ID)
	writeJSON(w, http.StatusCreated, t)
}

// ---- reads ----

// queryInt reads an optional integer query parameter: absent ⇒ nil; repeated
// or not a base-10 integer ⇒ VALIDATION_FAILED for the field.
func queryInt(r *http.Request, name string) (*int, *app.Error) {
	vals, ok := r.URL.Query()[name]
	if !ok {
		return nil, nil
	}
	if len(vals) != 1 {
		return nil, invalidField(name, "must be given once")
	}
	n, err := strconv.Atoi(vals[0])
	if err != nil {
		return nil, invalidField(name, "must be an integer")
	}
	return &n, nil
}

func (h *Handler) history(w http.ResponseWriter, r *http.Request, st *reqState) {
	limit, e := queryInt(r, "limit")
	if e != nil {
		h.writeErr(w, r, st, e)
		return
	}
	q := r.URL.Query()
	if len(q["cursor"]) > 1 {
		h.writeErr(w, r, st, invalidField("cursor", "must be given once"))
		return
	}
	if vals, ok := q["cursor"]; ok && vals[0] == "" { // openapi: minLength 1 (MQA-4)
		h.writeErr(w, r, st, invalidField("cursor", "must not be empty"))
		return
	}
	p, err := h.cfg.Service.History(r.Context(), st.call(), r.PathValue("id"), q.Get("cursor"), limit)
	if err != nil {
		h.writeErr(w, r, st, err)
		return
	}
	writeJSON(w, http.StatusOK, historyJSON(p))
}

func (h *Handler) getTransfer(w http.ResponseWriter, r *http.Request, st *reqState) {
	t, err := h.cfg.Service.GetTransfer(r.Context(), st.call(), r.PathValue("id"))
	if err != nil {
		h.writeErr(w, r, st, err)
		return
	}
	writeJSON(w, http.StatusOK, transferJSON(t))
}

func (h *Handler) dashboard(w http.ResponseWriter, r *http.Request, st *reqState) {
	limit, e := queryInt(r, "recent_transactions_limit")
	if e != nil {
		h.writeErr(w, r, st, e)
		return
	}
	v, err := h.cfg.Service.Dashboard(r.Context(), st.call(), limit)
	if err != nil {
		h.writeErr(w, r, st, err)
		return
	}
	writeJSON(w, http.StatusOK, dashboardJSON(v))
}
