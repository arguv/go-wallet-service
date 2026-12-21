package postgres_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
)

var hashA, hashB = strings.Repeat("a1", 32), strings.Repeat("b2", 32)

func claimReq(key, hash, token string) ports.ClaimRequest {
	return ports.ClaimRequest{Scope: "user:alice", Key: key, Operation: "transfer", RequestHash: hash, OwnerToken: token, Lease: 30 * time.Second}
}

func complete(t *testing.T, e *env, key, token string, o ports.StoredOutcome) error {
	t.Helper()
	return e.st.Do(ctxT(t), ports.TxOptions{Name: "complete"}, func(ctx context.Context, tx ports.Tx) error {
		rec, err := tx.Idempotency().LockForFence(ctx, "user:alice", key)
		if err != nil {
			return err
		}
		if rec.OwnerToken != token || rec.Status != ports.StatusProcessing {
			return ports.ErrFenceLost
		}
		return tx.Idempotency().Complete(ctx, "user:alice", key, token, o)
	})
}

// R-ID-1: claim, live record, locked record, stale takeover with a new token,
// old token fenced out.
func TestClaimLifecycle(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	ctx := ctxT(t)
	idem := e.st.Idempotency()
	tok1 := newID()
	res, err := idem.Claim(ctx, claimReq("k", hashA, tok1))
	if err != nil || !res.Won || res.TookOver {
		t.Fatalf("fresh claim: %+v %v", res, err)
	}
	// live lease: existing processing record (same or different hash)
	for _, h := range []string{hashA, hashB} {
		res, err = idem.Claim(ctx, claimReq("k", h, newID()))
		if err != nil || res.Won || res.Locked || res.Existing == nil || res.Existing.Status != ports.StatusProcessing || res.Existing.RequestHash != hashA {
			t.Fatalf("live claim (%s): %+v %v", h[:2], res, err)
		}
	}
	// held by a fenced worker ⇒ Locked (SKIP LOCKED)
	locked := make(chan struct{})
	release := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = e.st.Do(context.Background(), ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
			if _, err := tx.Idempotency().LockForFence(ctx, "user:alice", "k"); err != nil {
				return err
			}
			close(locked)
			<-release
			return nil
		})
	}()
	<-locked
	res, err = idem.Claim(ctx, claimReq("k", hashA, newID()))
	close(release)
	wg.Wait()
	if err != nil || !res.Locked || res.Won {
		t.Fatalf("locked claim: %+v %v", res, err)
	}
	// expired lease + different hash ⇒ no takeover, existing record (caller ⇒ REUSED)
	e.db.ExpireLease(t, "user:alice", "k")
	res, err = idem.Claim(ctx, claimReq("k", hashB, newID()))
	if err != nil || res.Won || res.Existing == nil {
		t.Fatalf("expired + other hash: %+v %v", res, err)
	}
	// expired lease + same hash ⇒ takeover with the new token
	tok2 := newID()
	res, err = idem.Claim(ctx, claimReq("k", hashA, tok2))
	if err != nil || !res.Won || !res.TookOver {
		t.Fatalf("takeover: %+v %v", res, err)
	}
	rec, err := idem.Get(ctx, "user:alice", "k")
	if err != nil || rec.OwnerToken != tok2 || !rec.LeaseExpiresAt.After(time.Now().Add(20*time.Second)) {
		t.Fatalf("after takeover: %+v %v", rec, err)
	}
	// the old worker is fenced out, its late release is a no-op
	out := ports.StoredOutcome{Version: 1, Type: ports.OutcomeTransferRejected, Status: ports.StatusRejected, CommandID: newID(),
		ErrorCode: domain.CodeInsufficientFunds, CompletedAt: time.Now().UTC()}
	if err := complete(t, e, "k", tok1, out); !errors.Is(err, ports.ErrFenceLost) {
		t.Fatalf("old token complete: %v", err)
	}
	if err := idem.Release(ctx, "user:alice", "k", tok1); err != nil {
		t.Fatal(err)
	}
	if err := complete(t, e, "k", tok2, out); err != nil {
		t.Fatalf("new owner complete: %v", err)
	}
	// direct Complete with a wrong token in a tx ⇒ ErrFenceLost (0 rows)
	err = e.st.Do(ctx, ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
		return tx.Idempotency().Complete(ctx, "user:alice", "k", tok2, out)
	})
	if !errors.Is(err, ports.ErrFenceLost) {
		t.Fatalf("complete on terminal record: %v", err)
	}
	// terminal ⇒ Existing with the stored rejection
	res, err = idem.Claim(ctx, claimReq("k", hashA, newID()))
	if err != nil || res.Existing == nil || res.Existing.Outcome == nil || res.Existing.Outcome.ErrorCode != domain.CodeInsufficientFunds {
		t.Fatalf("terminal claim: %+v %v", res, err)
	}
	if _, err := idem.Get(ctx, "user:alice", "missing"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing record: %v", err)
	}
}

// A terminal record that another session happens to hold a row lock on (a
// concurrent replay inspection or prune) is replayed, not reported in progress.
func TestClaimTerminalRecordUnderRowLockIsReplayed(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	ctx := ctxT(t)
	tok := newID()
	if _, err := e.st.Idempotency().Claim(ctx, claimReq("k", hashA, tok)); err != nil {
		t.Fatal(err)
	}
	out := ports.StoredOutcome{Version: 1, Type: ports.OutcomeTransferRejected, Status: ports.StatusRejected, CommandID: newID(),
		ErrorCode: domain.CodeWalletNotActive, CompletedAt: time.Now().UTC()}
	if err := complete(t, e, "k", tok, out); err != nil {
		t.Fatal(err)
	}
	holder, err := e.db.Owner.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	if _, err := holder.Exec(ctx, "SELECT 1 FROM idempotency_records WHERE idempotency_key = 'k' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	res, err := e.st.Idempotency().Claim(ctx, claimReq("k", hashA, newID()))
	if err != nil || res.Locked || res.Existing == nil || res.Existing.Status != ports.StatusRejected {
		t.Fatalf("got %+v %v", res, err)
	}
}

// R-ID-1: N concurrent claims of one key ⇒ exactly one winner.
func TestConcurrentClaimsSingleWinner(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	const n = 30
	var wg sync.WaitGroup
	won := make(chan string, n)
	errs := make(chan error, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok := newID()
			res, err := e.st.Idempotency().Claim(context.Background(), claimReq("same", hashA, tok))
			if err != nil {
				errs <- err
				return
			}
			if res.Won {
				won <- tok
			}
		}()
	}
	wg.Wait()
	close(won)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if len(won) != 1 {
		t.Fatalf("winners = %d", len(won))
	}
}

// R-ID-3: the stored outcome is protocol neutral (no HTTP data), version 1,
// snake_case JSON with RFC 3339 µs UTC timestamps, and round-trips.
func TestStoredOutcomeRoundTrip(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	e.db.SkipReconcile = true // synthetic outcome: its command_id has no transaction row
	ctx := ctxT(t)
	tok := newID()
	if _, err := e.st.Idempotency().Claim(ctx, claimReq("k", hashA, tok)); err != nil {
		t.Fatal(err)
	}
	created := time.Date(2026, 12, 20, 10, 11, 12, 123456000, time.UTC)
	r := &ports.TransferResult{TransactionID: domain.TransactionID(newID()), Type: domain.TxTransfer, FromWalletID: domain.WalletID(newID()),
		ToWalletID: domain.WalletID(newID()), AmountMinor: 1050, Currency: domain.USD, Reference: "rent", Metadata: map[string]string{"a": "1"}, CreatedAt: created}
	out := ports.StoredOutcome{Version: 1, Type: ports.OutcomeTransferSucceeded, Status: ports.StatusCompleted, CommandID: string(r.TransactionID),
		Result: r, CompletedAt: created}
	if err := complete(t, e, "k", tok, out); err != nil {
		t.Fatal(err)
	}
	rec, err := e.st.Idempotency().Get(ctx, "user:alice", "k")
	if err != nil {
		t.Fatal(err)
	}
	got := rec.Outcome
	if got == nil || got.Version != 1 || got.Type != out.Type || got.CommandID != out.CommandID || got.Result == nil ||
		got.Result.AmountMinor != 1050 || !got.Result.CreatedAt.Equal(created) || got.Result.Metadata["a"] != "1" || got.ErrorCode != "" {
		t.Fatalf("round trip: %+v", got)
	}
	var data string
	if err := e.db.Owner.QueryRow(ctx, "SELECT outcome_data::text FROM idempotency_records WHERE idempotency_key = 'k'").Scan(&data); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"transaction_id"`, `"amount_minor": 1050`, `"created_at": "2026-12-20T10:11:12.123456Z"`} {
		if !strings.Contains(data, want) {
			t.Errorf("outcome_data %s lacks %s", data, want)
		}
	}
	for _, bad := range []string{"status", "http", "body", "header"} {
		if strings.Contains(strings.ToLower(data), `"`+bad) {
			t.Errorf("outcome_data contains protocol field %q: %s", bad, data)
		}
	}
}

// R-ID-4: prune compacts only records older than the retention, never deletes,
// keeps the tombstone columns, and is idempotent; dry-run changes nothing.
func TestPruneCompactsNeverDeletes(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	ctx := ctxT(t)
	w := e.createWallet(t, "alice", domain.USD)
	txID := e.deposit(t, w, domain.USD, 10)
	for i, key := range []string{"old-ok", "old-rejected", "processing"} {
		tok := newID()
		if _, err := e.st.Idempotency().Claim(ctx, ports.ClaimRequest{Scope: "user:alice", Key: key, Operation: "deposit", RequestHash: hashA, OwnerToken: tok, Lease: time.Minute}); err != nil {
			t.Fatal(err)
		}
		var o ports.StoredOutcome
		switch i {
		case 0:
			o = ports.StoredOutcome{Version: 1, Type: ports.OutcomeDepositSucceeded, Status: ports.StatusCompleted, CommandID: string(txID), CompletedAt: time.Now().UTC(),
				Result: &ports.TransferResult{TransactionID: txID, Type: domain.TxDeposit, ToWalletID: w, AmountMinor: 10, Currency: domain.USD, CreatedAt: time.Now().UTC()}}
		case 1:
			o = ports.StoredOutcome{Version: 1, Type: ports.OutcomeDepositRejected, Status: ports.StatusRejected, CommandID: newID(), ErrorCode: domain.CodeWalletNotFound, CompletedAt: time.Now().UTC()}
		default:
			continue
		}
		err := e.st.Do(ctx, ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
			return tx.Idempotency().Complete(ctx, "user:alice", key, tok, o)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// retention not reached ⇒ nothing compacted
	n, err := postgres.Prune(ctx, e.db.App, postgres.PruneOptions{OlderThan: time.Hour})
	if err != nil || n != 0 {
		t.Fatalf("young records compacted: %d %v", n, err)
	}
	time.Sleep(20 * time.Millisecond)
	n, err = postgres.Prune(ctx, e.db.App, postgres.PruneOptions{OlderThan: 10 * time.Millisecond, DryRun: true})
	if err != nil || n != 2 {
		t.Fatalf("dry run: %d %v", n, err)
	}
	if c := e.count(t, "SELECT count(*) FROM idempotency_records WHERE compacted_at IS NOT NULL"); c != 0 {
		t.Fatal("dry run compacted")
	}
	n, err = postgres.Prune(ctx, e.db.App, postgres.PruneOptions{OlderThan: 10 * time.Millisecond, Batch: 1})
	if err != nil || n != 2 {
		t.Fatalf("prune: %d %v", n, err)
	}
	if c := e.count(t, "SELECT count(*) FROM idempotency_records"); c != 3 {
		t.Fatalf("prune deleted records: %d left", c)
	}
	if c := e.count(t, `SELECT count(*) FROM idempotency_records WHERE compacted_at IS NOT NULL AND outcome_data IS NULL
		AND command_id IS NOT NULL AND outcome_type IS NOT NULL AND completed_at IS NOT NULL AND request_hash IS NOT NULL`); c != 2 {
		t.Fatalf("tombstones: %d", c)
	}
	if n, err := postgres.Prune(ctx, e.db.App, postgres.PruneOptions{OlderThan: 10 * time.Millisecond}); err != nil || n != 0 {
		t.Fatalf("second prune: %d %v", n, err)
	}
	rec, err := e.st.Idempotency().Get(ctx, "user:alice", "old-ok")
	if err != nil || rec.CompactedAt == nil || rec.Outcome == nil || rec.Outcome.Result != nil || rec.Outcome.CommandID != string(txID) {
		t.Fatalf("compacted success: %+v %v", rec, err)
	}
	rec, err = e.st.Idempotency().Get(ctx, "user:alice", "old-rejected")
	if err != nil || rec.Outcome == nil || rec.Outcome.ErrorCode != domain.CodeWalletNotFound {
		t.Fatalf("compacted rejection: %+v %v", rec, err)
	}
}
