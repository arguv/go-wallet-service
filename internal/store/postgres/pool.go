// Package postgres implements the application ports on PostgreSQL 16 via
// pgx/v5 (sqlc-generated queries) and runs the goose migrations. pgx types
// never leave this package.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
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

// forbiddenPrivileges are the table privileges the restricted role must not
// hold (R-DB-2, SEC-3). Each one would let it rewrite or erase the ledger or
// its audit trail, read the audit trail, or attach triggers. has_table_privilege
// checks table-level grants only, so the column-level UPDATE on
// wallets(balance_minor, updated_at) that the migrations grant is allowed,
// while a table-level UPDATE on wallets (owner_id, currency, status) is not.
var forbiddenPrivileges = []struct{ table, privilege string }{
	{"transactions", "UPDATE"}, {"transactions", "DELETE"}, {"transactions", "TRUNCATE"}, {"transactions", "TRIGGER"},
	{"ledger_entries", "UPDATE"}, {"ledger_entries", "DELETE"}, {"ledger_entries", "TRUNCATE"}, {"ledger_entries", "TRIGGER"},
	{"audit_logs", "SELECT"}, {"audit_logs", "UPDATE"}, {"audit_logs", "DELETE"}, {"audit_logs", "TRUNCATE"}, {"audit_logs", "TRIGGER"},
	{"wallets", "UPDATE"}, {"wallets", "DELETE"}, {"wallets", "TRUNCATE"}, {"wallets", "TRIGGER"},
	{"currencies", "INSERT"}, {"currencies", "UPDATE"}, {"currencies", "DELETE"}, {"currencies", "TRUNCATE"}, {"currencies", "TRIGGER"},
	{"idempotency_records", "TRUNCATE"}, {"idempotency_records", "TRIGGER"},
}

// CheckRestrictedRole refuses a connection whose user could get around the
// ledger's database protections (R-DB-2, SEC-3): serve, reconcile, prune and
// seed must run as the restricted app role. It refuses
//   - a superuser, or a role with BYPASSRLS;
//   - the owner of the ledger tables, or a member of the owner role (members
//     inherit ownership and could, for example, disable the triggers);
//   - a role holding any of forbiddenPrivileges (directly, through PUBLIC or
//     through another role);
//   - a role that can CREATE in the public schema.
//
// Every violation is reported in one error.
func CheckRestrictedRole(ctx context.Context, p *pgxpool.Pool) error {
	var super, bypassRLS, owner, member, create bool
	err := p.QueryRow(ctx, `SELECT r.rolsuper, r.rolbypassrls, t.tableowner = current_user,
       pg_has_role(current_user, t.tableowner, 'MEMBER'), has_schema_privilege(current_user, 'public', 'CREATE')
FROM pg_roles r CROSS JOIN pg_tables t
WHERE r.rolname = current_user AND t.schemaname = 'public' AND t.tablename = 'ledger_entries'`).
		Scan(&super, &bypassRLS, &owner, &member, &create)
	if err != nil {
		return fmt.Errorf("postgres: role check (are migrations applied?): %w", err)
	}
	// A superuser holds every privilege; one clear reason is enough.
	if super {
		return errors.New("postgres: connected as a superuser; use the restricted application role")
	}
	if owner {
		return errors.New("postgres: connected as the table owner; use the restricted application role")
	}
	var problems []string
	if bypassRLS {
		problems = append(problems, "role has BYPASSRLS")
	}
	if member {
		problems = append(problems, "role is a member of the table owner role")
	}
	if create {
		problems = append(problems, "role can CREATE in schema public")
	}
	tables := make([]string, len(forbiddenPrivileges))
	privs := make([]string, len(forbiddenPrivileges))
	for i, f := range forbiddenPrivileges {
		tables[i], privs[i] = f.table, f.privilege
	}
	rows, err := p.Query(ctx, `SELECT x.tbl || ' ' || x.priv FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS x(tbl, priv, n)
WHERE has_table_privilege(current_user, format('public.%I', x.tbl), x.priv) ORDER BY x.n`, tables, privs)
	if err != nil {
		return fmt.Errorf("postgres: role check: %w", err)
	}
	held, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("postgres: role check: %w", err)
	}
	if len(held) > 0 {
		problems = append(problems, "role holds forbidden privileges: "+strings.Join(held, ", "))
	}
	if len(problems) > 0 {
		return errors.New("postgres: connection role is not restricted enough (" + strings.Join(problems, "; ") +
			"); use the restricted application role (docs/database.md)")
	}
	return nil
}
