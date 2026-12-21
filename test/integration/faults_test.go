package integration

// Phase-7 money-safety suite with random fault injection (R-T-2, R-DB-6,
// R-DB-7, R-ID-1). The money unit of work runs through the PostgreSQL fault
// proxy and UoW hooks; COMMITs are randomly dropped before reaching the server
// or applied without an answer, and backends are randomly terminated right
// after BEGIN or right before COMMIT. Every command is then driven to a
// terminal outcome the way a well-behaved client would (retry the same key;
// after an unknown outcome wait for the lease). Invariants: money moved
// exactly once per key whose final outcome is "completed" and never for any
// other key, every key settles to exactly one terminal record, and reconcile
// is clean (pgtest cleanup).

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
	"github.com/arguv/go-wallet-service/internal/testsupport/faultproxy"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
)

// chaos holds the random fault configuration shared by the proxy rules and
// the UoW hooks.
type chaos struct {
	mu      sync.Mutex
	r       *rand.Rand
	enabled atomic.Bool
	super   *pgxpool.Pool
	stats   sync.Map // name → *atomic.Int64
}

func (c *chaos) roll(p float64) bool {
	if !c.enabled.Load() {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.r.Float64() < p
}

func (c *chaos) hit(name string) {
	v, _ := c.stats.LoadOrStore(name, new(atomic.Int64))
	v.(*atomic.Int64).Add(1)
}

func (c *chaos) n(name string) int64 {
	v, ok := c.stats.Load(name)
	if !ok {
		return 0
	}
	return v.(*atomic.Int64).Load()
}

func (c *chaos) kill(ctx context.Context, pid uint32, name string) {
	c.hit(name)
	_, _ = c.super.Exec(context.WithoutCancel(ctx), "SELECT pg_terminate_backend($1)", int64(pid))
}

// chaosStore builds the money store behind the fault proxy with random rules
// and UoW hooks.
func chaosStore(c *chaos) func(t *testing.T, db *pgtest.DB) *postgres.Store {
	return func(t *testing.T, db *pgtest.DB) *postgres.Store {
		cfg, err := pgxpool.ParseConfig(db.AppDSN)
		if err != nil {
			t.Fatal(err)
		}
		px := faultproxy.Start(t, net.JoinHostPort(cfg.ConnConfig.Host, fmt.Sprint(cfg.ConnConfig.Port)))
		host, port, _ := net.SplitHostPort(px.Addr())
		cfg.ConnConfig.Host = host
		_, _ = fmt.Sscan(port, &cfg.ConnConfig.Port)
		cfg.MaxConns = 6
		pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		px.OnQuery(func(sql string) bool {
			if faultproxy.IsCommit(sql) && c.roll(0.12) {
				c.hit("commit_dropped")
				return true
			}
			return false
		}, faultproxy.DropBeforeForward, false)
		px.OnQuery(func(sql string) bool {
			if faultproxy.IsCommit(sql) && c.roll(0.12) {
				c.hit("commit_unanswered")
				return true
			}
			return false
		}, faultproxy.ForwardThenDrop, false)
		su, err := pgxpool.New(context.Background(), db.SuperDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(su.Close)
		c.super = su
		hooks := &postgres.Hooks{
			AfterBegin: func(ctx context.Context, pid uint32) error {
				if c.roll(0.05) {
					c.kill(ctx, pid, "killed_after_begin")
				}
				return nil
			},
			BeforeCommit: func(ctx context.Context, pid uint32) error {
				if c.roll(0.05) {
					c.kill(ctx, pid, "killed_before_commit")
				}
				return nil
			},
		}
		return postgres.New(pool, postgres.Options{Hooks: hooks})
	}
}

// expireLease is a goroutine-safe ExpireLease that tolerates a record that is
// no longer processing (it may have settled meanwhile).
func expireLease(ctx context.Context, db *pgtest.DB, scope, key string) error {
	_, err := db.Owner.Exec(ctx, `UPDATE idempotency_records SET lease_expires_at = now() - interval '1 second'
		WHERE scope = $1 AND idempotency_key = $2 AND status = 'processing'`, scope, key)
	return err
}

type settled struct {
	key    string
	from   domain.WalletID // "" for deposits
	to     domain.WalletID
	amount int64
	status ports.OutcomeStatus
	txID   domain.TransactionID
	tries  int
}

func TestRandomFaultInjectionMoneySafety(t *testing.T) {
	seed := testSeed(t)
	c := &chaos{r: rand.New(rand.NewPCG(seed, 1))} // #nosec G404 -- seeded PRNG: reproducible faults
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}, pool: chaosStore(c)})
	users := []string{"ann", "ben", "cat", "dan"}
	wallets := map[string]domain.WalletID{}
	start := map[domain.WalletID]int64{}
	for _, u := range users {
		wallets[u] = s.wallet(t, u, domain.USD, 20_000)
		start[wallets[u]] = 20_000
	}
	c.enabled.Store(true)

	const workers, perWorker = 8, 15
	results := make(chan settled, workers*perWorker)
	var wg sync.WaitGroup
	for wk := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(100+wk))) // #nosec G404 G115 -- seeded PRNG: reproducible test workload
			for i := range perWorker {
				key := fmt.Sprintf("x%d-%d", wk, i)
				u := users[r.IntN(len(users))]
				cl := call(t, u)
				cl.RequestID = key
				amt := int64(1 + r.IntN(4_000))
				st := settled{key: key, to: wallets[u], amount: amt}
				var do func() (app.CommandResult, error)
				if r.IntN(4) == 0 {
					cmd := app.DepositCommand{IdempotencyKey: key, WalletID: wallets[u], Amount: usd(amt)}
					do = func() (app.CommandResult, error) { return s.svc.Deposit(context.Background(), cl, cmd) }
				} else {
					v := users[r.IntN(len(users))]
					for v == u {
						v = users[r.IntN(len(users))]
					}
					st.from, st.to = wallets[u], wallets[v]
					cmd := app.TransferCommand{IdempotencyKey: key, From: st.from, To: st.to, Amount: usd(amt)}
					do = func() (app.CommandResult, error) { return s.svc.Transfer(context.Background(), cl, cmd) }
				}
				res, tries, err := settleKey(context.Background(), s, cl, key, do)
				st.tries = tries
				// tests assert a subset of codes; anything else fails the test
				//exhaustive:ignore
				switch code(err) {
				case "":
					st.status = ports.StatusCompleted
					if res.Outcome.Result == nil {
						t.Errorf("%s: completed without result", key)
						continue
					}
					st.txID = res.Outcome.Result.TransactionID
				case domain.CodeInsufficientFunds:
					st.status = ports.StatusRejected
				default:
					t.Errorf("%s: %v", key, err)
					continue
				}
				results <- st
			}
		}()
	}
	wg.Wait()
	c.enabled.Store(false)
	close(results)
	if t.Failed() {
		return
	}
	for _, name := range []string{"commit_dropped", "commit_unanswered", "killed_after_begin", "killed_before_commit"} {
		t.Logf("fault %-22s %d", name, c.n(name))
	}
	if c.n("commit_dropped")+c.n("commit_unanswered")+c.n("killed_before_commit") == 0 {
		t.Fatal("no fault was injected; raise the probabilities")
	}

	want := map[domain.WalletID]int64{}
	for id, v := range start {
		want[id] = v
	}
	completed := 0
	maxTries := 0
	txSeen := map[domain.TransactionID]string{}
	for st := range results {
		maxTries = max(maxTries, st.tries)
		rec, err := s.record(t, scopeOf(t, s, st.key), st.key)
		if err != nil || rec.Status != st.status {
			t.Errorf("%s: final record %+v %v, client saw %s", st.key, rec, err, st.status)
			continue
		}
		if st.status != ports.StatusCompleted {
			continue
		}
		completed++
		if prev, dup := txSeen[st.txID]; dup {
			t.Errorf("transaction %s returned for %s and %s", st.txID, prev, st.key)
		}
		txSeen[st.txID] = st.key
		if st.from != "" {
			want[st.from] -= st.amount
		}
		want[st.to] += st.amount
	}
	t.Logf("completed %d commands, max tries per key %d", completed, maxTries)
	for id, v := range want {
		if got := s.balance(t, id); got != v {
			t.Errorf("wallet %s: balance %d, want %d (money moved more or less than once)", id, got, v)
		}
	}
	// money moved once per completed key: one transaction row per key, no extras
	if n := s.count(t, "SELECT count(*) FROM transactions WHERE idempotency_key LIKE 'x%'"); n != int64(completed) {
		t.Errorf("transaction rows %d, completed keys %d", n, completed)
	}
	if n := s.count(t, "SELECT count(*) FROM idempotency_records WHERE status = 'processing'"); n != 0 {
		t.Errorf("records left processing: %d", n)
	}
	if n := s.count(t, `SELECT count(*) FROM idempotency_records r WHERE r.status = 'completed'
		AND NOT EXISTS (SELECT 1 FROM transactions x WHERE x.id = r.command_id)`); n != 0 {
		t.Errorf("completed records without a transaction: %d", n)
	}
}

// scopeOf finds the scope of a key (keys are unique across users here).
func scopeOf(t *testing.T, s *stack, key string) string {
	t.Helper()
	var scope string
	if err := s.db.Owner.QueryRow(context.Background(), "SELECT scope FROM idempotency_records WHERE idempotency_key = $1", key).Scan(&scope); err != nil {
		t.Errorf("%s: no record: %v", key, err)
	}
	return scope
}

// settleKey drives one command to a terminal outcome like a correct client:
// retry the same key; after an unknown outcome or IN_PROGRESS let the lease
// lapse (stale takeover or replay); after SERVICE_UNAVAILABLE (nothing
// committed, claim released) simply retry.
//
// It is bounded by time (30 s), not by a fixed number of tries, so a slow host
// that needs more retries before the injected faults stop does not fail a
// correct service (REV-3).
func settleKey(ctx context.Context, s *stack, c app.Call, key string, do func() (app.CommandResult, error)) (app.CommandResult, int, error) {
	var last error
	deadline := time.Now().Add(30 * time.Second)
	try := 0
	for time.Now().Before(deadline) {
		try++
		res, err := do()
		// tests assert a subset of codes; anything else fails the test
		//exhaustive:ignore
		switch code(err) {
		case "", domain.CodeInsufficientFunds:
			return res, try, err
		case domain.CodeOutcomeUnknown, domain.CodeIdempotencyKeyInProgress:
			time.Sleep(5 * time.Millisecond)
			if e := expireLease(ctx, s.db, c.Actor.Scope(), key); e != nil {
				return res, try, e
			}
		case domain.CodeServiceUnavailable:
		default:
			return res, try, err
		}
		last = err
	}
	return app.CommandResult{}, try, fmt.Errorf("not settled after %d tries in 30s: %w", try, last)
}
