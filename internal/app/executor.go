package app

import (
	"context"
	"errors"
	"time"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// moneyCmd is the protocol-neutral form of a deposit or transfer.
type moneyCmd struct {
	op       string
	key      string
	fp       string
	amount   domain.Money
	from     domain.WalletID // "" for deposits
	to       domain.WalletID
	ref      string
	md       map[string]string
	walletID domain.WalletID // audited wallet (deposit target / transfer source)
}

func (m moneyCmd) details() map[string]any {
	return map[string]any{"amount_minor": m.amount.AmountMinor, "currency": string(m.amount.Currency)}
}

// Deposit credits the caller's own active wallet (idempotent, rate limited).
func (s *Service) Deposit(ctx context.Context, call Call, cmd DepositCommand) (CommandResult, error) {
	if e := validateDeposit(&cmd); e != nil {
		s.auditAuto(ctx, call, auditEntry{op: OpDeposit, outcome: AuditRefused, code: e.Code, key: cmd.IdempotencyKey,
			walletID: auditID(cmd.WalletID)})
		return CommandResult{}, e
	}
	md := normMetadata(cmd.Metadata)
	return s.execute(ctx, call, moneyCmd{op: OpDeposit, key: cmd.IdempotencyKey, fp: depositFingerprint(cmd),
		amount: cmd.Amount, to: cmd.WalletID, ref: cmd.Reference, md: md, walletID: cmd.WalletID})
}

// Transfer moves money between customer wallets (idempotent, rate limited).
func (s *Service) Transfer(ctx context.Context, call Call, cmd TransferCommand) (CommandResult, error) {
	if e := validateTransfer(&cmd); e != nil {
		s.auditAuto(ctx, call, auditEntry{op: OpTransfer, outcome: AuditRefused, code: e.Code, key: cmd.IdempotencyKey,
			walletID: auditID(cmd.From)})
		return CommandResult{}, e
	}
	md := normMetadata(cmd.Metadata)
	return s.execute(ctx, call, moneyCmd{op: OpTransfer, key: cmd.IdempotencyKey, fp: transferFingerprint(cmd),
		amount: cmd.Amount, from: cmd.From, to: cmd.To, ref: cmd.Reference, md: md, walletID: cmd.From})
}

func auditID(id domain.WalletID) string {
	if v, ok := domain.ParseWalletID(string(id)); ok {
		return string(v)
	}
	return ""
}

func normMetadata(md map[string]string) map[string]string {
	out := make(map[string]string, len(md))
	for k, v := range md {
		out[k] = v
	}
	return out
}

// execute is the idempotent executor of architecture §8.5 / R-RL-5:
// claim → replay/409 (no limiter) → limiter with NO DB transaction open →
// release on refusal → fenced money transaction → outcome mapping.
func (s *Service) execute(ctx context.Context, call Call, mc moneyCmd) (CommandResult, error) {
	if !call.Actor.Valid() {
		s.auditAuto(ctx, call, auditEntry{op: mc.op, outcome: AuditRefused, code: domain.CodeUnauthenticated, key: mc.key})
		return CommandResult{}, codeErr(domain.CodeUnauthenticated)
	}
	scope := call.Actor.Scope()
	token := s.ids.NewID()
	base := auditEntry{op: mc.op, key: mc.key, walletID: string(mc.walletID), details: mc.details()}

	// 3. claim (autocommit; nothing is held afterwards)
	res, err := s.idem.Claim(ctx, ports.ClaimRequest{Scope: scope, Key: mc.key, Operation: mc.op,
		RequestHash: mc.fp, OwnerToken: token, Lease: s.opt.Lease})
	if err != nil {
		if ctx.Err() != nil {
			return s.fail(ctx, call, base, AuditFailed, domain.CodeRequestCancelled, err)
		}
		return s.fail(ctx, call, base, AuditFailed, domain.CodeServiceUnavailable, err)
	}
	// 4. existing record: replay or refuse, never touching the limiter
	if !res.Won {
		if res.Locked || res.Existing == nil {
			return s.fail(ctx, call, base, AuditRefused, domain.CodeIdempotencyKeyInProgress, nil)
		}
		rec := *res.Existing
		if rec.RequestHash != mc.fp {
			return s.fail(ctx, call, base, AuditRefused, domain.CodeIdempotencyKeyReused, nil)
		}
		if rec.Terminal() {
			return s.replay(ctx, call, base, rec)
		}
		return s.fail(ctx, call, base, AuditRefused, domain.CodeIdempotencyKeyInProgress, nil)
	}
	if res.TookOver {
		s.log.InfoContext(ctx, "idempotency takeover", "scope", scope, "operation", mc.op)
	}

	// 5. rate limit — no PostgreSQL transaction is open here (R-RL-4)
	if err := s.step(ctx, StepAfterClaim); err != nil {
		return s.releaseAndFail(ctx, call, base, token, err)
	}
	dec, err := s.limiter.Allow(ctx, ports.RateLimitKey{Scope: scope, Operation: mc.op})
	switch {
	case ctx.Err() != nil:
		s.release(ctx, scope, mc.key, token)
		return s.fail(ctx, call, base, AuditFailed, domain.CodeRequestCancelled, ctx.Err())
	case err != nil:
		s.log.WarnContext(ctx, "rate limiter unavailable; refusing the command (fail closed)",
			"operation", mc.op, "err", err)
		s.release(ctx, scope, mc.key, token)
		r, e := s.fail(ctx, call, base, AuditRefused, domain.CodeRateLimiterUnavailable, err)
		return r, withRetryAfter(e, domain.CodeRateLimiterUnavailable, time.Second)
	case !dec.Allowed:
		s.release(ctx, scope, mc.key, token)
		ra := dec.RetryAfter
		if ra < time.Millisecond {
			ra = time.Millisecond
		}
		b := base
		b.details = mergeDetails(base.details, map[string]any{"retry_after_ms": ra.Milliseconds()})
		s.auditAuto(ctx, call, withOutcome(b, AuditRefused, domain.CodeRateLimited))
		return CommandResult{}, &Error{Code: domain.CodeRateLimited, Message: message(domain.CodeRateLimited), RetryAfter: ra}
	}
	if err := s.step(ctx, StepAfterRateLimit); err != nil {
		return s.releaseAndFail(ctx, call, base, token, err)
	}

	// 6. fenced money transaction
	cmdCtx, cancel := context.WithTimeout(ctx, s.opt.CommandDeadline)
	defer cancel()
	var out ports.StoredOutcome
	err = s.uow.Do(cmdCtx, ports.TxOptions{Name: mc.op}, func(ctx context.Context, tx ports.Tx) error {
		out = ports.StoredOutcome{}
		rec, err := tx.Idempotency().LockForFence(ctx, scope, mc.key)
		if errors.Is(err, ports.ErrNotFound) {
			return ports.ErrFenceLost
		}
		if err != nil {
			return err
		}
		if rec.Status != ports.StatusProcessing || rec.OwnerToken != token {
			return ports.ErrFenceLost
		}
		o, err := s.apply(ctx, tx, call, mc)
		if err != nil {
			return err
		}
		if err := tx.Idempotency().Complete(ctx, scope, mc.key, token, o); err != nil {
			return err
		}
		a := withOutcome(base, AuditSucceeded, "")
		a.txID = o.CommandID
		if o.Status == ports.StatusRejected {
			a = withOutcome(base, AuditRejected, o.ErrorCode)
			a.txID = o.CommandID
		}
		if err := tx.Audit().Append(ctx, s.record(call, a)); err != nil {
			return err
		}
		out = o
		return nil
	})

	// 7. outcome mapping
	switch {
	case err == nil:
		return CommandResult{Outcome: out}, rejectionErr(out)
	case errors.Is(err, ports.ErrFenceLost):
		return s.afterFenceLost(ctx, call, base, scope, mc.key)
	case errors.Is(err, ports.ErrCommitUnknown):
		return s.afterCommitUnknown(ctx, call, base, scope, mc.key, token, err)
	case errors.Is(err, ports.ErrLockTimeout):
		s.release(ctx, scope, mc.key, token)
		r, e := s.fail(ctx, call, base, AuditRefused, domain.CodeLockTimeout, err)
		return r, withRetryAfter(e, domain.CodeLockTimeout, time.Second)
	case ctx.Err() != nil:
		s.release(ctx, scope, mc.key, token)
		return s.fail(ctx, call, base, AuditFailed, domain.CodeRequestCancelled, err)
	case errors.Is(err, ports.ErrCommitRejected):
		s.release(ctx, scope, mc.key, token)
		s.log.ErrorContext(ctx, "commit rejected by database invariant", "operation", mc.op, "err", err)
		return s.fail(ctx, call, base, AuditFailed, domain.CodeInternal, err)
	case errors.Is(err, ports.ErrUnavailable), errors.Is(err, ports.ErrRetriesExhausted),
		cmdCtx.Err() != nil, isHookErr(err):
		s.release(ctx, scope, mc.key, token)
		r, e := s.fail(ctx, call, base, AuditFailed, domain.CodeServiceUnavailable, err)
		return r, withRetryAfter(e, domain.CodeServiceUnavailable, time.Second)
	default:
		s.release(ctx, scope, mc.key, token)
		s.log.ErrorContext(ctx, "money command failed", "operation", mc.op, "err", err)
		return s.fail(ctx, call, base, AuditFailed, domain.CodeInternal, err)
	}
}

func isHookErr(err error) bool {
	var h *hookError
	return errors.As(err, &h)
}

func withOutcome(e auditEntry, outcome string, code domain.ErrorCode) auditEntry {
	e.outcome, e.code = outcome, code
	return e
}

func mergeDetails(a, b map[string]any) map[string]any {
	out := make(map[string]any, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func withRetryAfter(err error, code domain.ErrorCode, d time.Duration) error {
	var e *Error
	if errors.As(err, &e) && e.Code == code {
		e.RetryAfter = d
		return e
	}
	return &Error{Code: code, Message: message(code), RetryAfter: d, cause: err}
}

// fail audits once (autocommit) and returns the mapped error.
func (s *Service) fail(ctx context.Context, call Call, base auditEntry, outcome string, code domain.ErrorCode, cause error) (CommandResult, error) {
	s.auditAuto(ctx, call, withOutcome(base, outcome, code))
	return CommandResult{}, wrapErr(code, message(code), cause)
}

func (s *Service) releaseAndFail(ctx context.Context, call Call, base auditEntry, token string, err error) (CommandResult, error) {
	s.release(ctx, call.Actor.Scope(), base.key, token)
	if ctx.Err() != nil {
		return s.fail(ctx, call, base, AuditFailed, domain.CodeRequestCancelled, err)
	}
	return s.fail(ctx, call, base, AuditFailed, domain.CodeServiceUnavailable, err)
}

// release deletes our uncompleted claim on a cleanup context. A release after
// a takeover is a no-op (token mismatch).
func (s *Service) release(ctx context.Context, scope, key, token string) {
	cctx, cancel := s.cleanupCtx(ctx)
	defer cancel()
	if err := s.idem.Release(cctx, scope, key, token); err != nil {
		s.log.WarnContext(ctx, "idempotency release failed; the lease will expire", "scope", scope, "err", err)
	}
}

func rejectionErr(o ports.StoredOutcome) error {
	if o.Status == ports.StatusRejected {
		return codeErr(o.ErrorCode)
	}
	return nil
}

// replay returns a terminal outcome without calling the limiter.
func (s *Service) replay(ctx context.Context, call Call, base auditEntry, rec ports.IdempotencyRecord) (CommandResult, error) {
	if rec.Outcome == nil {
		return s.fail(ctx, call, base, AuditFailed, domain.CodeInternal, errors.New("terminal record without outcome"))
	}
	out := *rec.Outcome
	if out.Status == ports.StatusCompleted && out.Result == nil {
		// compacted record: rebuild from the transaction row (R-ID-4)
		t, err := s.q.GetTransaction(ctx, domain.TransactionID(out.CommandID))
		if err != nil {
			code := domain.CodeServiceUnavailable
			if errors.Is(err, ports.ErrNotFound) {
				code = domain.CodeInternal
			}
			return s.fail(ctx, call, base, AuditFailed, code, err)
		}
		r := resultFromTransaction(t)
		out.Result = &r
	}
	a := withOutcome(base, AuditReplayed, out.ErrorCode)
	a.txID = out.CommandID
	s.auditAuto(ctx, call, a)
	return CommandResult{Outcome: out, Replayed: true}, rejectionErr(out)
}

func resultFromTransaction(t domain.Transaction) ports.TransferResult {
	return ports.TransferResult{TransactionID: t.ID, Type: t.Type, FromWalletID: t.FromWalletID, ToWalletID: t.ToWalletID,
		AmountMinor: t.AmountMinor, Currency: t.Currency, Reference: t.Reference, Metadata: normMetadata(t.Metadata),
		CreatedAt: t.CreatedAt}
}

func (s *Service) afterFenceLost(ctx context.Context, call Call, base auditEntry, scope, key string) (CommandResult, error) {
	cctx, cancel := s.cleanupCtx(ctx)
	defer cancel()
	rec, err := s.idem.Get(cctx, scope, key)
	if err == nil && rec.Terminal() {
		return s.replay(cctx, call, base, rec)
	}
	return s.fail(ctx, call, base, AuditRefused, domain.CodeIdempotencyKeyInProgress, err)
}

// afterCommitUnknown never releases the claim: it reads the record on a fresh
// context and returns the stored outcome or OUTCOME_UNKNOWN (R-DB-7).
func (s *Service) afterCommitUnknown(ctx context.Context, call Call, base auditEntry, scope, key, token string, cause error) (CommandResult, error) {
	cctx, cancel := s.cleanupCtx(ctx)
	defer cancel()
	rec, err := s.idem.Get(cctx, scope, key)
	if err == nil && rec.Terminal() && rec.Outcome != nil {
		if rec.OwnerToken == token {
			out := *rec.Outcome
			return CommandResult{Outcome: out}, rejectionErr(out)
		}
		return s.replay(cctx, call, base, rec)
	}
	s.log.ErrorContext(ctx, "commit outcome unknown", "scope", scope, "operation", base.op, "err", cause)
	r, e := s.fail(ctx, call, base, AuditFailed, domain.CodeOutcomeUnknown, cause)
	return r, withRetryAfter(e, domain.CodeOutcomeUnknown, time.Second)
}

// apply runs the business checks on values read under lock and, on success,
// appends the transaction, its balanced entries and the new balances.
func (s *Service) apply(ctx context.Context, tx ports.Tx, call Call, mc moneyCmd) (ports.StoredOutcome, error) {
	lockIDs := []domain.WalletID{mc.to}
	if mc.from != "" {
		lockIDs = append(lockIDs, mc.from)
	}
	ws, err := tx.Wallets().LockCustomerWallets(ctx, lockIDs)
	if err != nil {
		return ports.StoredOutcome{}, err
	}
	byID := make(map[domain.WalletID]domain.Wallet, len(ws))
	for _, w := range ws {
		byID[w.ID] = w
	}
	now := s.now()
	reject := func(code domain.ErrorCode) (ports.StoredOutcome, error) {
		return ports.StoredOutcome{Version: ports.OutcomeVersion, Type: ports.OutcomeType(mc.op + ".rejected"),
			Status: ports.StatusRejected, CommandID: s.ids.NewID(), ErrorCode: code, CompletedAt: now}, nil
	}
	amt, cur := mc.amount.AmountMinor, mc.amount.Currency
	to, okTo := byID[mc.to]
	var from domain.Wallet
	if mc.op == OpTransfer {
		var okFrom bool
		from, okFrom = byID[mc.from]
		if !okFrom || (call.Actor.IsUser() && from.OwnerID != call.Actor.ID()) || !okTo {
			return reject(domain.CodeWalletNotFound)
		}
		if from.Status != domain.WalletActive || to.Status != domain.WalletActive {
			return reject(domain.CodeWalletNotActive)
		}
		if from.Currency != cur || to.Currency != cur {
			return reject(domain.CodeCurrencyMismatch)
		}
		if from.BalanceMinor < amt {
			return reject(domain.CodeInsufficientFunds)
		}
	} else {
		if !okTo || !call.Actor.IsUser() || to.OwnerID != call.Actor.ID() {
			return reject(domain.CodeWalletNotFound)
		}
		if to.Status != domain.WalletActive {
			return reject(domain.CodeWalletNotActive)
		}
		if to.Currency != cur {
			return reject(domain.CodeCurrencyMismatch)
		}
	}
	newTo, err := domain.AddChecked(to.BalanceMinor, amt)
	if err != nil {
		return reject(domain.CodeBalanceOverflow)
	}
	txID := domain.TransactionID(s.ids.NewID())
	t := domain.Transaction{ID: txID, Currency: cur, AmountMinor: amt, ToWalletID: mc.to, Reference: mc.ref,
		Metadata: mc.md, InitiatedBy: call.Actor.Scope(), IdempotencyKey: mc.key, RequestID: s.requestID(call), CreatedAt: now}
	var fromAfter *int64
	if mc.op == OpTransfer {
		newFrom, err := domain.SubChecked(from.BalanceMinor, amt)
		if err != nil || newFrom < 0 {
			return reject(domain.CodeInsufficientFunds)
		}
		fromAfter = &newFrom
		t.Type, t.FromWalletID = domain.TxTransfer, mc.from
	} else {
		t.Type, t.FromWalletID = domain.TxDeposit, domain.SystemWalletID(cur)
	}
	if err := tx.Ledger().InsertTransaction(ctx, t); err != nil {
		return ports.StoredOutcome{}, err
	}
	if err := tx.Ledger().InsertEntries(ctx, domain.Postings(txID, cur, amt, t.FromWalletID, fromAfter, mc.to, newTo, now)); err != nil {
		return ports.StoredOutcome{}, err
	}
	if fromAfter != nil {
		if err := tx.Wallets().UpdateBalance(ctx, mc.from, *fromAfter, now); err != nil {
			return ports.StoredOutcome{}, err
		}
	}
	if err := tx.Wallets().UpdateBalance(ctx, mc.to, newTo, now); err != nil {
		return ports.StoredOutcome{}, err
	}
	if err := s.step(ctx, StepAfterEntries); err != nil {
		return ports.StoredOutcome{}, err
	}
	r := resultFromTransaction(t)
	return ports.StoredOutcome{Version: ports.OutcomeVersion, Type: ports.OutcomeType(mc.op + ".succeeded"),
		Status: ports.StatusCompleted, CommandID: string(txID), Result: &r, CompletedAt: now}, nil
}
