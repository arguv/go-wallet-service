package app

import "context"

// Step names a fault-injection point of the idempotent executor.
type Step string

// Steps.
const (
	StepAfterClaim     Step = "after_claim"
	StepAfterRateLimit Step = "after_rate_limit"
	StepAfterEntries   Step = "after_entries" // inside the money transaction
)

// Hooks is a test-only fault-injection seam; nil in production. A returned
// error is treated like an infrastructure failure at that point.
type Hooks interface {
	Step(ctx context.Context, s Step) error
}

type hookError struct{ err error }

func (h *hookError) Error() string { return "hook: " + h.err.Error() }
func (h *hookError) Unwrap() error { return h.err }

func (s *Service) step(ctx context.Context, st Step) error {
	if s.opt.Hooks == nil {
		return nil
	}
	if err := s.opt.Hooks.Step(ctx, st); err != nil {
		return &hookError{err: err}
	}
	return nil
}
