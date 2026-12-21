package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// PruneOptions configure compaction.
type PruneOptions struct {
	OlderThan time.Duration // default 168h (7 days of full outcomes)
	Batch     int           // default 1000
	DryRun    bool
}

// Prune compacts terminal idempotency records older than the retention into
// permanent tombstones (clears outcome_data, sets compacted_at). It never
// deletes (R-ID-4). Runs as the application role; intended for an external
// hourly scheduler. Returns the number of compacted (or, dry-run, eligible) rows.
func Prune(ctx context.Context, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}, o PruneOptions) (int64, error) {
	if o.OlderThan <= 0 {
		o.OlderThan = 168 * time.Hour
	}
	if o.Batch <= 0 {
		o.Batch = 1000
	}
	ms := o.OlderThan.Milliseconds()
	if o.DryRun {
		var n int64
		err := db.QueryRow(ctx, `SELECT count(*) FROM idempotency_records
WHERE status <> 'processing' AND compacted_at IS NULL AND completed_at < now() - (interval '1 millisecond' * $1::bigint)`, ms).Scan(&n)
		if err != nil {
			return 0, fmt.Errorf("prune: count: %w", err)
		}
		return n, nil
	}
	var total int64
	for {
		tag, err := db.Exec(ctx, `WITH c AS (
  SELECT scope, idempotency_key FROM idempotency_records
  WHERE status <> 'processing' AND compacted_at IS NULL AND completed_at < now() - (interval '1 millisecond' * $1::bigint)
  ORDER BY completed_at LIMIT $2 FOR UPDATE SKIP LOCKED)
UPDATE idempotency_records r SET outcome_data = NULL, compacted_at = now()
FROM c WHERE r.scope = c.scope AND r.idempotency_key = c.idempotency_key`, ms, o.Batch)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return total, err
			}
			return total, fmt.Errorf("prune: compact: %w", err)
		}
		n := tag.RowsAffected()
		total += n
		if n == 0 {
			return total, nil
		}
	}
}
