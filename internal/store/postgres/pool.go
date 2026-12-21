// Package postgres implements the application ports on PostgreSQL 16 via
// pgx/v5 (sqlc-generated queries) and runs the goose migrations. pgx types
// never leave this package.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PoolOptions sizes the application pool (architecture §6.5).
type PoolOptions struct {
	MaxConns int32
	MinConns int32
}

// NewPool opens a pgx pool with the session defaults of architecture §6.5.
func NewPool(ctx context.Context, dsn string, o PoolOptions) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("postgres: invalid database URL")
	}
	if o.MaxConns > 0 {
		cfg.MaxConns = o.MaxConns
	}
	if o.MinConns >= 0 && o.MinConns <= cfg.MaxConns {
		cfg.MinConns = o.MinConns
	}
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = 30 * time.Second
	rp := cfg.ConnConfig.RuntimeParams
	rp["application_name"] = "wallet"
	rp["statement_timeout"] = "15s"
	rp["lock_timeout"] = "10s"
	rp["idle_in_transaction_session_timeout"] = "20s"
	rp["TimeZone"] = "UTC"
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: open pool: %w", err)
	}
	return p, nil
}

// CheckRestrictedRole refuses a connection whose user is a superuser or owns
// the ledger tables (R-DB-2: serve/reconcile/prune/seed must run as the
// restricted app role). A superuser bypasses every grant the migrations set
// up, so it is refused even though it is not the table owner.
func CheckRestrictedRole(ctx context.Context, p *pgxpool.Pool) error {
	var super, owner bool
	err := p.QueryRow(ctx, `SELECT r.rolsuper, t.tableowner = current_user
FROM pg_roles r CROSS JOIN pg_tables t
WHERE r.rolname = current_user AND t.schemaname = 'public' AND t.tablename = 'ledger_entries'`).Scan(&super, &owner)
	if err != nil {
		return fmt.Errorf("postgres: role check (are migrations applied?): %w", err)
	}
	if super {
		return errors.New("postgres: connected as a superuser; use the restricted application role")
	}
	if owner {
		return errors.New("postgres: connected as the table owner; use the restricted application role")
	}
	return nil
}
