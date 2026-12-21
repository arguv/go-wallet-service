package integration

// Phase-7 concurrency suite (R-T-1, R-T-2, R-DB-4, R-L-1..3, R-ID-1/2/4,
// R-API-1). Every test runs on its own database clone (independent state) and
// pgtest reconciles the clone after the test (R-T-7).

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
)

// testSeed returns a reproducible random seed: WALLET_TEST_SEED when set,
// otherwise the clock. The seed is logged so a failure can be replayed.
func testSeed(t *testing.T) uint64 {
	t.Helper()
	seed := uint64(time.Now().UnixNano())
	if v := os.Getenv("WALLET_TEST_SEED"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("WALLET_TEST_SEED: %v", err)
		}
		seed = n
	}
	t.Logf("seed %d (rerun with WALLET_TEST_SEED=%d)", seed, seed)
	return seed
}

// R-DB-4 / R-L-3: 40 concurrent transfers of 1.00 from a wallet holding
// exactly 10.00 (distinct keys). Funds are checked on values read under the
// wallet lock, so exactly 10 succeed, 30 are INSUFFICIENT_FUNDS, the balance
// ends at zero and never goes negative.
func TestConcurrentOverdraftRaceExactFunds(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 1_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	const n = 40
	var ok, insufficient atomic.Int32
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.svc.Transfer(context.Background(), call(t, "alice"),
				app.TransferCommand{IdempotencyKey: fmt.Sprintf("od-%d", i), From: a, To: b, Amount: usd(100)})
			// tests assert a subset of codes; anything else fails the test
			//exhaustive:ignore
			switch code(err) {
			case "":
				ok.Add(1)
			case domain.CodeInsufficientFunds:
				insufficient.Add(1)
			default:
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("unexpected: %v", err)
	}
	if ok.Load() != 10 || insufficient.Load() != 30 {
		t.Fatalf("succeeded %d, insufficient %d; want 10/30", ok.Load(), insufficient.Load())
	}
	if s.balance(t, a) != 0 || s.balance(t, b) != 1_000 {
		t.Fatalf("balances %d/%d", s.balance(t, a), s.balance(t, b))
	}
	// every rejection is a stored terminal outcome; no key is left processing
	if n := s.count(t, "SELECT count(*) FROM idempotency_records WHERE idempotency_key LIKE 'od-%' AND status = 'rejected'"); n != 30 {
		t.Fatalf("stored rejections %d", n)
	}
	if n := s.count(t, "SELECT count(*) FROM idempotency_records WHERE status = 'processing'"); n != 0 {
		t.Fatalf("processing records left: %d", n)
	}
}

// R-L-3: 60 concurrent deposits into one wallet serialize on the wallet row:
// every customer entry carries balance_after_minor, the chain is gap-free and
// strictly increasing, and the cached balance equals the last balance_after.
// Option A: the system wallet never gets a balance_after or a cached balance.
func TestConcurrentDepositsKeepBalanceAfterChain(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	w := s.wallet(t, "alice", domain.USD, 0)
	const n = 60
	var wg sync.WaitGroup
	var sum atomic.Int64
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			amt := int64(1 + i)
			if _, err := s.svc.Deposit(context.Background(), call(t, "alice"),
				app.DepositCommand{IdempotencyKey: fmt.Sprintf("dep-%d", i), WalletID: w, Amount: usd(amt)}); err != nil {
				t.Errorf("deposit %d: %v", i, err)
				return
			}
			sum.Add(amt)
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	rows, err := s.db.Owner.Query(ctxT(t), `SELECT amount_minor, balance_after_minor FROM ledger_entries
		WHERE wallet_id = $1 ORDER BY id`, string(w))
	if err != nil {
		t.Fatal(err)
	}
	var prev int64
	entries := 0
	for rows.Next() {
		var amt int64
		var after *int64
		if err := rows.Scan(&amt, &after); err != nil {
			t.Fatal(err)
		}
		if after == nil || *after != prev+amt || *after <= prev {
			t.Fatalf("entry %d: amount %d balance_after %v after %d", entries, amt, after, prev)
		}
		prev = *after
		entries++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if entries != n || prev != sum.Load() || s.balance(t, w) != prev {
		t.Fatalf("entries %d, chain end %d, sum %d, cached %d", entries, prev, sum.Load(), s.balance(t, w))
	}
	sys := string(domain.SystemWalletID(domain.USD))
	if n := s.count(t, "SELECT count(*) FROM ledger_entries WHERE wallet_id = $1 AND balance_after_minor IS NOT NULL", sys); n != 0 {
		t.Fatalf("system entries with balance_after: %d", n)
	}
	if n := s.count(t, "SELECT coalesce(-sum(amount_minor), 0) FROM ledger_entries WHERE wallet_id = $1", sys); n != sum.Load() {
		t.Fatalf("system wallet entries sum %d, want -%d", -n, sum.Load())
	}
}

// R-T-2 money safety under a randomized concurrent workload: several users
// with USD and JPY wallets, 16 workers issuing random transfers (users and a
// service actor) and deposits. Afterwards, per currency, customer balances
// sum to the deposits that succeeded, the system wallet entries sum to minus
// that total, every transaction's entries sum to zero, no balance is negative
// and no idempotency record is left processing.
func TestRandomizedWorkloadConservation(t *testing.T) {
	seed := testSeed(t)
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	users := []string{"u0", "u1", "u2", "u3", "u4"}
	curs := []domain.Currency{domain.USD, domain.JPY}
	type wal struct {
		id    domain.WalletID
		owner string
		cur   domain.Currency
	}
	var wallets []wal
	var deposited sync.Map // currency → *atomic.Int64
	for _, c := range curs {
		deposited.Store(c, new(atomic.Int64))
	}
	add := func(c domain.Currency, v int64) {
		p, _ := deposited.Load(c)
		p.(*atomic.Int64).Add(v)
	}
	for _, u := range users {
		for _, c := range curs {
			id := s.wallet(t, u, c, 5_000)
			add(c, 5_000)
			wallets = append(wallets, wal{id: id, owner: u, cur: c})
		}
	}
	const workers, perWorker = 16, 25
	var wg sync.WaitGroup
	var transfers, rejections atomic.Int32
	for wk := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(wk))) // #nosec G404 G115 -- seeded PRNG: reproducible test workload
			for i := range perWorker {
				key := fmt.Sprintf("w%d-%d", wk, i)
				from := wallets[r.IntN(len(wallets))]
				switch r.IntN(10) {
				case 0, 1: // deposit by the owner
					amt := int64(1 + r.IntN(500))
					if _, err := s.svc.Deposit(context.Background(), call(t, from.owner),
						app.DepositCommand{IdempotencyKey: key, WalletID: from.id, Amount: domain.Money{AmountMinor: amt, Currency: from.cur}}); err != nil {
						t.Errorf("deposit %s: %v", key, err)
						continue
					}
					add(from.cur, amt)
				default: // transfer to another wallet of the same currency
					var to wal
					for {
						to = wallets[r.IntN(len(wallets))]
						if to.cur == from.cur && to.id != from.id {
							break
						}
					}
					c := call(t, from.owner)
					if r.IntN(5) == 0 {
						c = svcCall(t, "billing") // AD-9: services move between any customer wallets
					}
					amt := int64(1 + r.IntN(3_000))
					_, err := s.svc.Transfer(context.Background(), c, app.TransferCommand{IdempotencyKey: key, From: from.id, To: to.id,
						Amount: domain.Money{AmountMinor: amt, Currency: from.cur}})
					// tests assert a subset of codes; anything else fails the test
					//exhaustive:ignore
					switch code(err) {
					case "":
						transfers.Add(1)
					case domain.CodeInsufficientFunds:
						rejections.Add(1)
					default:
						t.Errorf("transfer %s: %v", key, err)
					}
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("transfers %d, insufficient-funds rejections %d", transfers.Load(), rejections.Load())
	for _, c := range curs {
		p, _ := deposited.Load(c)
		want := p.(*atomic.Int64).Load()
		got := s.count(t, "SELECT coalesce(sum(balance_minor), 0) FROM wallets WHERE owner_id <> 'system' AND currency = $1", string(c))
		if got != want {
			t.Errorf("%s: customer balances %d, deposits %d", c, got, want)
		}
		sys := s.count(t, "SELECT coalesce(sum(amount_minor), 0) FROM ledger_entries WHERE wallet_id = $1", string(domain.SystemWalletID(c)))
		if sys != -want {
			t.Errorf("%s: system entries %d, want %d", c, sys, -want)
		}
	}
	if n := s.count(t, "SELECT count(*) FROM (SELECT transaction_id FROM ledger_entries GROUP BY transaction_id HAVING sum(amount_minor) <> 0) x"); n != 0 {
		t.Errorf("unbalanced transactions: %d", n)
	}
	if n := s.count(t, "SELECT count(*) FROM wallets WHERE balance_minor < 0"); n != 0 {
		t.Errorf("negative customer balances: %d", n)
	}
	if n := s.count(t, "SELECT count(*) FROM idempotency_records WHERE status = 'processing'"); n != 0 {
		t.Errorf("processing records left: %d", n)
	}
	if n := s.count(t, "SELECT count(*) FROM transactions WHERE type = 'transfer'"); n != int64(transfers.Load()) {
		t.Errorf("transfer rows %d, successful calls %d", n, transfers.Load())
	}
}

// R-ID-1/2: concurrent requests with one key but different commands: exactly
// one command executes; every other caller gets IDEMPOTENCY_KEY_REUSED (the
// winner's fingerprint differs), IN_PROGRESS, or the replay of its own
// command if it was the winner's twin. Money moved exactly once.
func TestSameKeyDifferentCommandsConcurrent(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 100_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	const n = 30
	var wg sync.WaitGroup
	type res struct {
		amt int64
		err error
	}
	out := make(chan res, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			amt := int64(100 + i%3) // three distinct commands
			_, err := s.svc.Transfer(context.Background(), call(t, "alice"),
				app.TransferCommand{IdempotencyKey: "shared", From: a, To: b, Amount: usd(amt)})
			out <- res{amt, err}
		}()
	}
	wg.Wait()
	close(out)
	won := map[int64]int{}
	for r := range out {
		// tests assert a subset of codes; anything else fails the test
		//exhaustive:ignore
		switch code(r.err) {
		case "":
			won[r.amt]++
		case domain.CodeIdempotencyKeyReused, domain.CodeIdempotencyKeyInProgress:
		default:
			t.Errorf("unexpected: %v", r.err)
		}
	}
	if len(won) != 1 {
		t.Fatalf("more than one command succeeded: %v", won)
	}
	var amt int64
	for k := range won {
		amt = k
	}
	if s.balance(t, b) != amt || s.count(t, "SELECT count(*) FROM transactions WHERE type = 'transfer'") != 1 {
		t.Fatalf("bob %d, winner amount %d", s.balance(t, b), amt)
	}
}

// R-ID-4: prune compacts records while other goroutines replay the same
// keys. Every replay returns the original transaction id (whether it read the
// full outcome or the tombstone), nothing executes twice and prune deletes
// nothing.
func TestPruneConcurrentWithReplays(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 100_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	ctx := ctxT(t)
	const keys = 20
	orig := map[string]domain.TransactionID{}
	cmd := func(i int) app.TransferCommand {
		return app.TransferCommand{IdempotencyKey: fmt.Sprintf("pr-%d", i), From: a, To: b, Amount: usd(int64(10 + i)),
			Metadata: map[string]string{"i": strconv.Itoa(i)}}
	}
	for i := range keys {
		r, err := s.svc.Transfer(ctx, call(t, "alice"), cmd(i))
		if err != nil {
			t.Fatal(err)
		}
		orig[cmd(i).IdempotencyKey] = r.Outcome.Result.TransactionID
	}
	before := s.count(t, "SELECT count(*) FROM idempotency_records")
	time.Sleep(20 * time.Millisecond) // every record is now older than the 10 ms prune threshold
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var replayed atomic.Int64
	// waitReplays blocks until the replay goroutines have made at least n more
	// replays, so prune really overlaps with replays however slow the host is
	// (REV-3); a hang or an early failure ends it.
	waitReplays := func(n int64) {
		target := replayed.Load() + n
		deadline := time.Now().Add(10 * time.Second)
		for replayed.Load() < target && !t.Failed() {
			if time.Now().After(deadline) {
				t.Errorf("replays stalled at %d, want %d", replayed.Load(), target)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	for g := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				c := cmd((g + i) % keys)
				r, err := s.svc.Transfer(context.Background(), call(t, "alice"), c)
				if err != nil || !r.Replayed || r.Outcome.Result == nil || r.Outcome.Result.TransactionID != orig[c.IdempotencyKey] ||
					r.Outcome.Result.Metadata["i"] != strconv.Itoa((g+i)%keys) {
					t.Errorf("replay %s: %+v %v", c.IdempotencyKey, r, err)
					return
				}
				replayed.Add(1)
			}
		}()
	}
	waitReplays(6) // replays are running before the first prune
	var compacted int64
	for range 3 {
		n, err := postgres.Prune(ctx, s.db.App, postgres.PruneOptions{OlderThan: 10 * time.Millisecond})
		if err != nil {
			t.Error(err)
			break
		}
		compacted += n
		waitReplays(6) // and keep running between prunes
	}
	waitReplays(keys) // more replays after the last prune, now served from compacted records
	close(stop)
	wg.Wait()
	if compacted < keys {
		t.Fatalf("compacted %d records, want ≥ %d", compacted, keys)
	}
	if after := s.count(t, "SELECT count(*) FROM idempotency_records"); after != before {
		t.Fatalf("prune deleted records: %d → %d", before, after)
	}
	if n := s.count(t, "SELECT count(*) FROM transactions WHERE type = 'transfer'"); n != keys {
		t.Fatalf("transfers %d, want %d", n, keys)
	}
}

// R-API-1: wallet creation is one per user per currency even under
// concurrency: 20 parallel creates ⇒ one wallet, 19 WALLET_ALREADY_EXISTS.
func TestConcurrentWalletCreateOnePerCurrency(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	const n = 20
	var ok, dup atomic.Int32
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.svc.CreateWallet(context.Background(), call(t, "carol"), app.CreateWalletCommand{Currency: domain.EUR})
			// tests assert a subset of codes; anything else fails the test
			//exhaustive:ignore
			switch code(err) {
			case "":
				ok.Add(1)
			case domain.CodeWalletAlreadyExists:
				dup.Add(1)
			default:
				t.Errorf("unexpected: %v", err)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 1 || dup.Load() != n-1 {
		t.Fatalf("created %d, duplicates %d", ok.Load(), dup.Load())
	}
	if c := s.count(t, "SELECT count(*) FROM wallets WHERE owner_id = 'carol'"); c != 1 {
		t.Fatalf("wallets %d", c)
	}
}
