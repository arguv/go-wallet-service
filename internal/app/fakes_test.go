package app_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// mem is an in-memory implementation of every port, for unit tests (no DB).
// Do serializes units of work and restores a snapshot on error.
type mem struct {
	mu       sync.Mutex
	inTx     atomic.Bool
	wallets  map[domain.WalletID]domain.Wallet
	txs      map[domain.TransactionID]domain.Transaction
	entries  []domain.Entry
	idem     map[string]ports.IdempotencyRecord
	locked   map[string]bool
	audits   []ports.AuditRecord
	clock    *fakeClock
	nextID   atomic.Int64
	doErr    func(applied bool) error // injected result of Do (nil = normal)
	claimErr error
	recentQ  atomic.Int64
	// restoreOnUnknown rolls the work back before returning doErr (nothing committed).
	restoreOnUnknown bool
}

func newMem() *mem {
	return &mem{wallets: map[domain.WalletID]domain.Wallet{}, txs: map[domain.TransactionID]domain.Transaction{},
		idem: map[string]ports.IdempotencyRecord{}, locked: map[string]bool{},
		clock: &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

// NewID returns deterministic canonical ULIDs.
func (m *mem) NewID() string { return fmt.Sprintf("01J%023d", m.nextID.Add(1)) }

func ik(scope, key string) string { return scope + "\x00" + key }

type snapshot struct {
	wallets map[domain.WalletID]domain.Wallet
	txs     map[domain.TransactionID]domain.Transaction
	entries []domain.Entry
	idem    map[string]ports.IdempotencyRecord
	audits  []ports.AuditRecord
}

func (m *mem) snap() snapshot {
	return snapshot{maps.Clone(m.wallets), maps.Clone(m.txs), slices.Clone(m.entries), maps.Clone(m.idem), slices.Clone(m.audits)}
}

func (m *mem) restore(s snapshot) {
	m.wallets, m.txs, m.entries, m.idem, m.audits = s.wallets, s.txs, s.entries, s.idem, s.audits
}

// ---- UnitOfWork ----

func (m *mem) Do(ctx context.Context, _ ports.TxOptions, fn func(context.Context, ports.Tx) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inTx.Store(true)
	defer m.inTx.Store(false)
	s := m.snap()
	err := fn(ctx, memTx{m})
	if err != nil {
		m.restore(s)
		return err
	}
	if m.doErr != nil {
		if e := m.doErr(true); e != nil {
			if m.restoreOnUnknown {
				m.restore(s)
			}
			return e
		}
	}
	return nil
}

type memTx struct{ m *mem }

func (t memTx) Wallets() ports.WalletRepo            { return t }
func (t memTx) Ledger() ports.LedgerRepo             { return memLedger(t) }
func (t memTx) Idempotency() ports.IdempotencyTxRepo { return memIdemTx(t) }
func (t memTx) Audit() ports.AuditRepo               { return memAudit(t) }

func (t memTx) LockCustomerWallets(_ context.Context, ids []domain.WalletID) ([]domain.Wallet, error) {
	var out []domain.Wallet
	ids = slices.Clone(ids)
	slices.Sort(ids)
	for _, id := range slices.Compact(ids) {
		if w, ok := t.m.wallets[id]; ok && !w.IsSystem {
			out = append(out, w)
		}
	}
	return out, nil
}

func (t memTx) UpdateBalance(_ context.Context, id domain.WalletID, b int64, now time.Time) error {
	w := t.m.wallets[id]
	if b < 0 {
		return errors.New("negative balance")
	}
	w.BalanceMinor, w.UpdatedAt = b, now
	t.m.wallets[id] = w
	return nil
}

func (t memTx) Create(_ context.Context, w domain.Wallet) error {
	for _, x := range t.m.wallets {
		if x.OwnerID == w.OwnerID && x.Currency == w.Currency {
			return ports.ErrWalletExists
		}
	}
	t.m.wallets[w.ID] = w
	return nil
}

func (t memTx) Ensure(ctx context.Context, w domain.Wallet) (bool, error) {
	if _, ok := t.m.wallets[w.ID]; ok {
		return false, nil
	}
	return true, t.Create(ctx, w)
}

type memLedger memTx

func (l memLedger) InsertTransaction(_ context.Context, tr domain.Transaction) error {
	l.m.txs[tr.ID] = tr
	return nil
}

func (l memLedger) InsertEntries(_ context.Context, es []domain.Entry) error {
	var sum int64
	for _, e := range es {
		sum += e.AmountMinor
	}
	if sum != 0 {
		return errors.New("unbalanced")
	}
	l.m.entries = append(l.m.entries, es...)
	return nil
}

type memIdemTx memTx

func (r memIdemTx) LockForFence(_ context.Context, scope, key string) (ports.IdempotencyRecord, error) {
	rec, ok := r.m.idem[ik(scope, key)]
	if !ok {
		return rec, ports.ErrNotFound
	}
	return rec, nil
}

func (r memIdemTx) Complete(_ context.Context, scope, key, token string, o ports.StoredOutcome) error {
	rec, ok := r.m.idem[ik(scope, key)]
	if !ok || rec.Status != ports.StatusProcessing || rec.OwnerToken != token {
		return ports.ErrFenceLost
	}
	rec.Status = o.Status
	oc := o
	rec.Outcome = &oc
	r.m.idem[ik(scope, key)] = rec
	return nil
}

type memAudit memTx

func (a memAudit) Append(_ context.Context, r ports.AuditRecord) error {
	a.m.audits = append(a.m.audits, r)
	return nil
}

// ---- autocommit stores ----

type memIdem struct{ m *mem }

func (s memIdem) Claim(_ context.Context, r ports.ClaimRequest) (ports.ClaimResult, error) {
	m := s.m
	if m.claimErr != nil {
		return ports.ClaimResult{}, m.claimErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := ik(r.Scope, r.Key)
	if m.locked[k] {
		return ports.ClaimResult{Locked: true}, nil
	}
	rec, ok := m.idem[k]
	now := m.clock.Now()
	if !ok {
		m.idem[k] = ports.IdempotencyRecord{Scope: r.Scope, Key: r.Key, Operation: r.Operation, RequestHash: r.RequestHash,
			OwnerToken: r.OwnerToken, Status: ports.StatusProcessing, LeaseExpiresAt: now.Add(r.Lease)}
		return ports.ClaimResult{Won: true}, nil
	}
	if rec.Status == ports.StatusProcessing && rec.LeaseExpiresAt.Before(now) && rec.RequestHash == r.RequestHash {
		rec.OwnerToken, rec.LeaseExpiresAt = r.OwnerToken, now.Add(r.Lease)
		m.idem[k] = rec
		return ports.ClaimResult{Won: true, TookOver: true}, nil
	}
	return ports.ClaimResult{Existing: &rec}, nil
}

func (s memIdem) Release(_ context.Context, scope, key, token string) error {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if rec, ok := s.m.idem[ik(scope, key)]; ok && rec.Status == ports.StatusProcessing && rec.OwnerToken == token {
		delete(s.m.idem, ik(scope, key))
	}
	return nil
}

func (s memIdem) Get(_ context.Context, scope, key string) (ports.IdempotencyRecord, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	rec, ok := s.m.idem[ik(scope, key)]
	if !ok {
		return rec, ports.ErrNotFound
	}
	return rec, nil
}

type memAuditLog struct{ m *mem }

func (a memAuditLog) Append(_ context.Context, r ports.AuditRecord) error {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	a.m.audits = append(a.m.audits, r)
	return nil
}

// ---- queries ----

func (m *mem) GetWallet(_ context.Context, id domain.WalletID) (domain.Wallet, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.wallets[id]
	if !ok {
		return w, ports.ErrNotFound
	}
	return w, nil
}

func (m *mem) ListWalletsByOwner(_ context.Context, owner string) ([]domain.Wallet, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []domain.Wallet
	for _, w := range m.wallets {
		if w.OwnerID == owner {
			out = append(out, w)
		}
	}
	slices.SortFunc(out, func(a, b domain.Wallet) int { return compare(string(a.Currency), string(b.Currency)) })
	return out, nil
}

func compare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (m *mem) rows(match func(domain.Entry) bool, before int64, limit int) []ports.HistoryRow {
	var out []ports.HistoryRow
	for i := len(m.entries) - 1; i >= 0 && len(out) < limit; i-- {
		e := m.entries[i]
		id := int64(i + 1)
		if !match(e) || (before > 0 && id >= before) {
			continue
		}
		t := m.txs[e.TransactionID]
		out = append(out, ports.HistoryRow{EntryID: id, TransactionID: e.TransactionID, Type: t.Type, WalletID: e.WalletID,
			AmountMinor: e.AmountMinor, Currency: e.Currency, BalanceAfterMinor: e.BalanceAfterMinor, FromWalletID: t.FromWalletID,
			ToWalletID: t.ToWalletID, Reference: t.Reference, CreatedAt: t.CreatedAt})
	}
	return out
}

func (m *mem) WalletHistory(_ context.Context, id domain.WalletID, before int64, limit int) ([]ports.HistoryRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rows(func(e domain.Entry) bool { return e.WalletID == id }, before, limit), nil
}

func (m *mem) RecentEntries(_ context.Context, ids []domain.WalletID, limit int) ([]ports.HistoryRow, error) {
	m.recentQ.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rows(func(e domain.Entry) bool { return slices.Contains(ids, e.WalletID) }, 0, limit), nil
}

func (m *mem) GetTransaction(_ context.Context, id domain.TransactionID) (domain.Transaction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.txs[id]
	if !ok {
		return t, ports.ErrNotFound
	}
	return t, nil
}

// ---- limiter ----

type fakeLimiter struct {
	m        *mem
	calls    atomic.Int64
	deny     atomic.Bool
	err      error
	inTxSeen atomic.Bool
}

func (l *fakeLimiter) Allow(context.Context, ports.RateLimitKey) (ports.RateDecision, error) {
	l.calls.Add(1)
	if l.m.inTx.Load() {
		l.inTxSeen.Store(true)
	}
	if l.err != nil {
		return ports.RateDecision{}, l.err
	}
	if l.deny.Load() {
		return ports.RateDecision{Allowed: false, RetryAfter: 1500 * time.Millisecond}, nil
	}
	return ports.RateDecision{Allowed: true, Remaining: 4}, nil
}

// ---- hooks ----

type hookFunc func(ctx context.Context, s app.Step) error

func (h hookFunc) Step(ctx context.Context, s app.Step) error { return h(ctx, s) }

// ---- fixture ----

type fixture struct {
	m    *mem
	lim  *fakeLimiter
	svc  *app.Service
	logs *syncBuffer // JSON log of the service
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func newFixture(t interface{ Fatal(...any) }, hooks app.Hooks) *fixture {
	m := newMem()
	for _, c := range domain.Currencies() {
		m.wallets[domain.SystemWalletID(c)] = domain.Wallet{ID: domain.SystemWalletID(c), OwnerID: "system", Currency: c,
			Status: domain.WalletActive, IsSystem: true}
	}
	lim := &fakeLimiter{m: m}
	logs := &syncBuffer{}
	svc, err := app.NewService(app.Deps{UoW: m, Idempotency: memIdem{m}, Audit: memAuditLog{m}, Limiter: lim, Queries: m,
		Clock: m.clock, IDs: m, Log: slog.New(slog.NewJSONHandler(logs, nil))}, app.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{m: m, lim: lim, svc: svc, logs: logs}
}

func (f *fixture) addWallet(owner string, c domain.Currency, bal int64) domain.WalletID {
	id := domain.WalletID(f.m.NewID())
	f.m.wallets[id] = domain.Wallet{ID: id, OwnerID: owner, Currency: c, Status: domain.WalletActive, BalanceMinor: bal}
	return id
}

func (f *fixture) auditOutcomes() []string {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	var out []string
	for _, a := range f.m.audits {
		out = append(out, a.Outcome+":"+string(a.ErrorCode))
	}
	return out
}
