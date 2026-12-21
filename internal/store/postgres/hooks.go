package postgres

import "context"

// Hooks are test-only fault-injection points of the unit of work (nil in
// production). backendPID identifies the server process of the transaction,
// so a test can pg_terminate_backend it.
type Hooks struct {
	AfterBegin   func(ctx context.Context, backendPID uint32) error
	BeforeCommit func(ctx context.Context, backendPID uint32) error
}
