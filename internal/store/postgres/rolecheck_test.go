package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
)

// SEC-3: the startup role check refuses every role that could get around the
// ledger's database protections, not only the owner and superusers. Each case
// starts from a login role that holds exactly wallet_app's rights (which must
// pass) and adds one dangerous extra.
func TestRestrictedRoleRefusesLooseRoles(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	inst := pgtest.Current(t)
	su := e.db.SuperConn(t)
	ctx := ctxT(t)

	// loginLike returns a pool for a new role that is a member of wallet_app
	// plus whatever extra the statements grant ({role} is replaced).
	loginLike := func(t *testing.T, extra ...string) *pgxpool.Pool {
		t.Helper()
		role := "sec3_" + pgtest.RandomHex(6)
		pw := pgtest.RandomHex(12)
		stmts := append([]string{
			"CREATE ROLE " + role + " LOGIN PASSWORD '" + pw + "'",
			"GRANT wallet_app TO " + role,
		}, extra...)
		for _, s := range stmts {
			if _, err := su.Exec(ctx, strings.ReplaceAll(s, "{role}", role)); err != nil {
				t.Fatalf("%s: %v", s, err)
			}
		}
		t.Cleanup(func() {
			cctx := context.WithoutCancel(ctx) // cleanup must run even after the test context ends
			_, _ = su.Exec(cctx, "DROP OWNED BY "+role)
			_, _ = su.Exec(cctx, "DROP ROLE "+role)
		})
		p, err := postgres.NewPool(ctx, inst.DSN(role, pw, e.db.Name), postgres.PoolOptions{MaxConns: 1})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		return p
	}

	t.Run("app role rights only", func(t *testing.T) {
		if err := postgres.CheckRestrictedRole(ctx, loginLike(t)); err != nil {
			t.Fatalf("a role with exactly wallet_app's rights must pass: %v", err)
		}
	})
	for _, c := range []struct {
		name  string
		extra []string
		want  []string
	}{
		{"member of the owner role", []string{"GRANT wallet_owner TO {role}"}, []string{"member of the table owner role"}},
		{"bypassrls", []string{"ALTER ROLE {role} BYPASSRLS"}, []string{"BYPASSRLS"}},
		{"create in public", []string{"GRANT CREATE ON SCHEMA public TO {role}"}, []string{"CREATE in schema public"}},
		{"ledger rewrite and audit read", []string{"GRANT UPDATE ON transactions TO {role}", "GRANT SELECT ON audit_logs TO {role}",
			"GRANT TRUNCATE ON ledger_entries TO {role}"},
			[]string{"transactions UPDATE", "ledger_entries TRUNCATE", "audit_logs SELECT"}},
		{"table-level update on wallets", []string{"GRANT UPDATE ON wallets TO {role}"}, []string{"wallets UPDATE"}},
		{"triggers", []string{"GRANT TRIGGER ON transactions TO {role}"}, []string{"transactions TRIGGER"}},
		{"currency registry", []string{"GRANT INSERT ON currencies TO {role}"}, []string{"currencies INSERT"}},
		{"several at once", []string{"GRANT wallet_owner TO {role}", "GRANT DELETE ON wallets TO {role}"},
			[]string{"member of the table owner role", "wallets DELETE"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := postgres.CheckRestrictedRole(ctx, loginLike(t, c.extra...))
			if err == nil {
				t.Fatal("check passed")
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not mention %q", err, w)
				}
			}
		})
	}

	// A privilege granted to PUBLIC reaches wallet_app itself.
	t.Run("privilege through PUBLIC", func(t *testing.T) {
		if _, err := su.Exec(ctx, "GRANT DELETE ON ledger_entries TO PUBLIC"); err != nil {
			t.Fatal(err)
		}
		defer func() { _, _ = su.Exec(context.WithoutCancel(ctx), "REVOKE DELETE ON ledger_entries FROM PUBLIC") }()
		err := postgres.CheckRestrictedRole(ctx, e.db.App)
		if err == nil || !strings.Contains(err.Error(), "ledger_entries DELETE") {
			t.Fatalf("wallet_app with DELETE through PUBLIC: %v", err)
		}
	})
	if err := postgres.CheckRestrictedRole(ctx, e.db.App); err != nil {
		t.Fatalf("wallet_app after revoking: %v", err)
	}
}
