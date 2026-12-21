package postgres

import (
	"github.com/jackc/pgx/v5"

	"github.com/arguv/go-wallet-service/internal/app/ports"
)

// RawTx exposes the pgx.Tx behind a ports.Tx to the external test package.
func RawTx(tx ports.Tx) pgx.Tx { return tx.(*txAdapter).raw }

// ClassifyWork / ClassifyCommit expose the error classification by name.
func ClassifyWork(err error) string   { return className(classifyWork(err)) }
func ClassifyCommit(err error) string { return className(classifyCommit(err)) }

// WrapDB marks an error as coming from the driver.
func WrapDB(err error) error { return wrapDB(err) }

// BeginQuery exposes the BEGIN statement.
func BeginQuery(o ports.TxOptions) string { return beginQuery(o) }

func className(c class) string {
	switch c {
	case classOther:
		return "other"
	case classRetryable:
		return "retryable"
	case classLockTimeout:
		return "lock_timeout"
	case classUnavailable:
		return "unavailable"
	case classRejected:
		return "rejected"
	case classUnknown:
		return "unknown"
	}
	return "?"
}
