package app

import (
	"context"
	"unicode/utf8"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// Audit outcomes (audit_logs.outcome).
const (
	AuditSucceeded = "succeeded"
	AuditRejected  = "rejected"
	AuditReplayed  = "replayed"
	AuditRefused   = "refused"
	AuditFailed    = "failed"
)

// auditEntry describes one audit row before ids and times are filled in.
type auditEntry struct {
	op, outcome string
	code        domain.ErrorCode
	key         string
	txID        string
	walletID    string
	details     map[string]any
}

func (s *Service) record(call Call, e auditEntry) ports.AuditRecord {
	reqID := s.requestID(call)
	key := e.key
	if !ValidIdempotencyKey(key) {
		key = "" // never store an invalid (possibly oversized) key: the row must not be lost
	}
	ch := string(call.Channel)
	if ch == "" {
		ch = string(ChannelCLI)
	}
	d := e.details
	if d == nil {
		d = map[string]any{}
	}
	return ports.AuditRecord{ID: s.ids.NewID(), RequestID: reqID, Channel: ch, ActorScope: call.Actor.Scope(),
		Operation: e.op, Outcome: e.outcome, ErrorCode: e.code, IdempotencyKey: key, TransactionID: e.txID,
		WalletID: e.walletID, Details: d, OccurredAt: s.now()}
}

// auditAuto writes an autocommit audit row on a cleanup context. Failures are
// logged and never change the response.
func (s *Service) auditAuto(ctx context.Context, call Call, e auditEntry) {
	cctx, cancel := s.cleanupCtx(ctx)
	defer cancel()
	if err := s.audit.Append(cctx, s.record(call, e)); err != nil {
		s.log.ErrorContext(ctx, "audit write failed", "operation", e.op, "outcome", e.outcome, "error_code", string(e.code), "err", err)
	}
}

// RecordRefusal audits a refusal produced by a transport before any use case
// ran (401, 413, 415, malformed JSON …). call.Actor may be the zero value
// (unauthenticated ⇒ actor_scope NULL).
func (s *Service) RecordRefusal(ctx context.Context, call Call, op string, code domain.ErrorCode, idempotencyKey string) {
	s.auditAuto(ctx, call, auditEntry{op: op, outcome: AuditRefused, code: code, key: idempotencyKey})
}

// maxRequestIDBytes matches audit_logs.request_id / transactions.request_id.
const maxRequestIDBytes = 64

// requestID returns the call's request id when it fits the storage column,
// otherwise a fresh ULID (transports validate it; this is defence in depth).
func (s *Service) requestID(call Call) string {
	if call.RequestID == "" || len(call.RequestID) > maxRequestIDBytes || !utf8.ValidString(call.RequestID) {
		return s.ids.NewID()
	}
	return call.RequestID
}

// RecordFailure audits a state-changing call that failed in a transport
// (e.g. a recovered panic ⇒ INTERNAL) after no use case could audit it.
func (s *Service) RecordFailure(ctx context.Context, call Call, op string, code domain.ErrorCode, idempotencyKey string) {
	s.auditAuto(ctx, call, auditEntry{op: op, outcome: AuditFailed, code: code, key: idempotencyKey})
}
