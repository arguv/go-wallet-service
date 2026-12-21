package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Finding is one reconcile mismatch.
type Finding struct {
	Check string `json:"check"`
	ID    string `json:"id"`
}

// ReconcileReport is the result of Reconcile. SystemBalances are informational.
type ReconcileReport struct {
	Findings         []Finding        `json:"findings"`
	SystemBalances   map[string]int64 `json:"system_balances_minor"`
	CustomerBalances map[string]int64 `json:"customer_balances_minor"`
}

// OK reports whether no finding was produced.
func (r ReconcileReport) OK() bool { return len(r.Findings) == 0 }

var reconcileChecks = []struct{ name, sql string }{
	{"transaction_too_few_entries", `
SELECT t.id FROM transactions t LEFT JOIN ledger_entries e ON e.transaction_id = t.id
GROUP BY t.id HAVING count(e.id) < 2 ORDER BY t.id`},
	{"transaction_unbalanced", `
SELECT transaction_id FROM ledger_entries GROUP BY transaction_id HAVING sum(amount_minor) <> 0 ORDER BY 1`},
	{"currency_mismatch", `
SELECT e.id::text FROM ledger_entries e
JOIN transactions t ON t.id = e.transaction_id JOIN wallets w ON w.id = e.wallet_id
WHERE e.currency <> t.currency OR e.currency <> w.currency ORDER BY e.id`},
	{"credit_sum_mismatch", `
SELECT t.id FROM transactions t JOIN ledger_entries e ON e.transaction_id = t.id
GROUP BY t.id, t.amount_minor
HAVING COALESCE(sum(e.amount_minor) FILTER (WHERE e.amount_minor > 0), 0) <> t.amount_minor ORDER BY t.id`},
	{"wallet_balance_mismatch", `
SELECT w.id FROM wallets w LEFT JOIN ledger_entries e ON e.wallet_id = w.id
WHERE w.owner_id <> 'system'
GROUP BY w.id, w.balance_minor HAVING w.balance_minor IS DISTINCT FROM COALESCE(sum(e.amount_minor), 0) ORDER BY w.id`},
	{"balance_after_chain", `
WITH c AS (
  SELECT e.id, e.wallet_id, e.amount_minor, e.balance_after_minor,
         lag(e.balance_after_minor) OVER (PARTITION BY e.wallet_id ORDER BY e.id) AS prev,
         row_number() OVER (PARTITION BY e.wallet_id ORDER BY e.id DESC) AS rn
  FROM ledger_entries e JOIN wallets w ON w.id = e.wallet_id WHERE w.owner_id <> 'system')
SELECT c.wallet_id || ':' || c.id FROM c JOIN wallets w ON w.id = c.wallet_id
WHERE c.balance_after_minor IS NULL OR c.balance_after_minor < 0
   OR c.balance_after_minor <> COALESCE(c.prev, 0) + c.amount_minor
   OR (c.rn = 1 AND c.balance_after_minor IS DISTINCT FROM w.balance_minor)
ORDER BY c.id`},
	{"system_wallet_option_a", `
SELECT id FROM wallets WHERE owner_id = 'system' AND balance_minor IS NOT NULL
UNION ALL
SELECT e.id::text FROM ledger_entries e JOIN wallets w ON w.id = e.wallet_id
WHERE w.owner_id = 'system' AND e.balance_after_minor IS NOT NULL`},
	{"idempotency_outcome_mismatch", `
SELECT r.scope || '/' || r.idempotency_key FROM idempotency_records r
LEFT JOIN transactions t ON t.id = r.command_id
WHERE (r.status = 'completed' AND (t.id IS NULL OR t.type <> r.operation))
   OR (r.status = 'rejected' AND t.id IS NOT NULL)
ORDER BY 1`},
}

// Reconcile runs every Option A check (architecture §14) in one REPEATABLE
// READ READ ONLY snapshot as the application role.
func Reconcile(ctx context.Context, q interface {
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}) (ReconcileReport, error) {
	rep := ReconcileReport{Findings: []Finding{}, SystemBalances: map[string]int64{}, CustomerBalances: map[string]int64{}}
	tx, err := q.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return rep, fmt.Errorf("reconcile: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, c := range reconcileChecks {
		ids, err := collect(ctx, tx, c.sql)
		if err != nil {
			return rep, fmt.Errorf("reconcile: %s: %w", c.name, err)
		}
		for _, id := range ids {
			rep.Findings = append(rep.Findings, Finding{Check: c.name, ID: id})
		}
	}
	if err := sums(ctx, tx, `SELECT w.currency, COALESCE(sum(e.amount_minor), 0)::bigint FROM wallets w
LEFT JOIN ledger_entries e ON e.wallet_id = w.id WHERE w.owner_id = 'system' GROUP BY w.currency`, rep.SystemBalances); err != nil {
		return rep, fmt.Errorf("reconcile: system balances: %w", err)
	}
	if err := sums(ctx, tx, `SELECT currency, COALESCE(sum(balance_minor), 0)::bigint FROM wallets
WHERE owner_id <> 'system' GROUP BY currency`, rep.CustomerBalances); err != nil {
		return rep, fmt.Errorf("reconcile: customer balances: %w", err)
	}
	for cur, sys := range rep.SystemBalances {
		if sys > 0 || sys != -rep.CustomerBalances[cur] {
			rep.Findings = append(rep.Findings, Finding{Check: "system_balance_mismatch", ID: cur})
		}
	}
	for cur, c := range rep.CustomerBalances {
		if _, ok := rep.SystemBalances[cur]; !ok && c != 0 {
			rep.Findings = append(rep.Findings, Finding{Check: "system_balance_mismatch", ID: cur})
		}
	}
	return rep, nil
}

func collect(ctx context.Context, tx pgx.Tx, sql string) ([]string, error) {
	rows, err := tx.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func sums(ctx context.Context, tx pgx.Tx, sql string, into map[string]int64) error {
	rows, err := tx.Query(ctx, sql)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var cur string
		var v int64
		if err := rows.Scan(&cur, &v); err != nil {
			return err
		}
		into[cur] = v
	}
	return rows.Err()
}
