package postgres

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// dbError marks an error that came from the database driver (as opposed to a
// business or fence error returned by the application's work function).
type dbError struct{ err error }

func (e *dbError) Error() string { return "postgres: " + e.err.Error() }
func (e *dbError) Unwrap() error { return e.err }

func wrapDB(err error) error {
	if err == nil {
		return nil
	}
	var d *dbError
	if errors.As(err, &d) {
		return err
	}
	return &dbError{err: err}
}

// class is the outcome of classifying an error.
type class int

const (
	classOther       class = iota // not a database problem: return unchanged
	classRetryable                // 40P01 / 40001
	classLockTimeout              // 55P03
	classUnavailable              // connection/infrastructure, nothing committed
	classRejected                 // explicit, non-retryable abort at COMMIT
	classUnknown                  // COMMIT sent, no answer
)

func pgCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

func isConnErr(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	var ne net.Error
	var ce *pgconn.ConnectError
	return errors.As(err, &ne) || errors.As(err, &ce) || pgconn.SafeToRetry(err) || pgconn.Timeout(err)
}

// classifyWork classifies an error returned by the work function (before COMMIT).
func classifyWork(err error) class {
	switch code := pgCode(err); {
	case code == "40P01" || code == "40001":
		return classRetryable
	case code == "55P03":
		return classLockTimeout
	case len(code) >= 2 && (code[:2] == "08" || code[:2] == "57" || code[:2] == "53"):
		return classUnavailable
	case code != "":
		return classOther
	}
	var d *dbError
	if errors.As(err, &d) || isConnErr(err) {
		return classUnavailable
	}
	return classOther
}

// classifyCommit distinguishes an explicit abort (the server answered, or
// nothing was sent) from a COMMIT whose outcome is unknown.
func classifyCommit(err error) class {
	if err == nil {
		return classOther
	}
	if errors.Is(err, pgx.ErrTxCommitRollback) {
		return classRejected
	}
	if code := pgCode(err); code != "" {
		switch {
		case code == "40P01" || code == "40001":
			return classRetryable
		case code[:2] == "08" || code == "57P01" || code == "57P02" || code == "57P03":
			// the server told us it is going away; the COMMIT may or may not have applied
			return classUnknown
		default:
			return classRejected
		}
	}
	if pgconn.SafeToRetry(err) {
		return classUnavailable // never sent
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return classUnknown
	}
	return classUnknown
}
