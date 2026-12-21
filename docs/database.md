# Database setup and permissions

The service needs PostgreSQL 16 and two roles with fixed names. One owns the
schema and runs migrations; the other is the restricted role every other
command runs as. The ledger's safety rules (append-only tables, no balance
edits outside the money transaction, audit logs that cannot be read back or
changed) depend on this split, so the service refuses to run with the wrong
role.

## Roles

| Role | Used by | What it can do |
|---|---|---|
| `wallet_owner` | `wallet migrate` (`WALLET_MIGRATE_DATABASE_URL`) | Owns the database, the `public` schema and every table. Creates and alters objects. |
| `wallet_app` | `wallet serve`, `reconcile`, `prune`, `seed` (`WALLET_DATABASE_URL`) | Only the table privileges below. No DDL, no ownership. |

Both roles are `LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS`.

The service enforces the split at startup:

- `serve`, `reconcile`, `prune` and `seed` exit with code 2 if the role they
  connect as could get around the ledger's protections
  (`CheckRestrictedRole`, `internal/store/postgres/pool.go`). They refuse a role
  that:
  - is a superuser or has `BYPASSRLS`;
  - owns `ledger_entries`, or is a member of the role that owns it (members
    inherit ownership and could disable the triggers);
  - can `CREATE` in schema `public`;
  - holds, directly, through `PUBLIC` or through another role, any of:
    `UPDATE`, `DELETE`, `TRUNCATE` or `TRIGGER` on `transactions`,
    `ledger_entries` or `wallets` (table-level; the column-level `UPDATE` on
    `wallets(balance_minor, updated_at)` is expected); `SELECT`, `UPDATE`,
    `DELETE`, `TRUNCATE` or `TRIGGER` on `audit_logs`; `INSERT`, `UPDATE`,
    `DELETE`, `TRUNCATE` or `TRIGGER` on `currencies`; `TRUNCATE` or `TRIGGER`
    on `idempotency_records`.

  The error lists every problem it found. A role that holds exactly the
  privileges below, or is a member of `wallet_app` only, passes.
- `migrate` refuses to connect as `wallet_app`
  (`internal/store/postgres/migrate.go`).

Do not grant `wallet_owner` (or any role that owns objects) to `wallet_app`:
membership would give it the owner's rights, and the service will refuse to
start. The bootstrap script removes any memberships `wallet_app` holds.

## One-time bootstrap

Run [`deploy/postgres/bootstrap.sql`](../deploy/postgres/bootstrap.sql) once
per cluster, as a superuser, with `psql`:

```bash
psql "postgres://postgres@db.example:5432/postgres" -X \
  -v db=wallet \
  -v owner_password="$WALLET_OWNER_PASSWORD" \
  -v app_password="$WALLET_APP_PASSWORD" \
  -f deploy/postgres/bootstrap.sql
```

It:

1. creates `wallet_owner` and `wallet_app` (or resets their attributes and
   passwords if they exist) and removes any role memberships of `wallet_app`;
2. creates the database (default `wallet`; UTF8, C collation) owned by
   `wallet_owner`, or re-owns it if it exists;
3. revokes every database privilege from `PUBLIC` and grants `CONNECT` to
   `wallet_app` (the owner can always connect);
4. makes `wallet_owner` the owner of the `public` schema, revokes `CREATE` on it
   from `PUBLIC` and grants `USAGE` to `wallet_app`.

It never drops anything and is safe to re-run, for example to rotate passwords.

The script needs a real superuser, because it sets the `SUPERUSER`,
`REPLICATION` and `BYPASSRLS` attributes. It is tested against PostgreSQL 16
(`internal/store/postgres/bootstrap_test.go`). On a managed service that does
not give you a superuser, run the same statements with the administrator role
it provides and adjust what that role is not allowed to set; this has not been
tested.

## Order of operations

```bash
# 1. once per cluster, as a superuser
psql ... -f deploy/postgres/bootstrap.sql

# 2. on every deploy, as wallet_owner
WALLET_MIGRATE_DATABASE_URL="postgres://wallet_owner:...@db.example:5432/wallet" wallet migrate

# 3. optional demo data, as wallet_app
WALLET_DATABASE_URL="postgres://wallet_app:...@db.example:5432/wallet" wallet seed

# 4. run, as wallet_app
WALLET_DATABASE_URL="postgres://wallet_app:...@db.example:5432/wallet" wallet serve
```

`wallet_app` must exist before the first `wallet migrate`, because the last
migration grants it its privileges.

## Privileges of `wallet_app`

Granted by [`migrations/00007_grants.sql`](../migrations/00007_grants.sql),
which also revokes everything from `PUBLIC`:

| Object | Privileges | Why |
|---|---|---|
| schema `public` | `USAGE` | reach the tables |
| `currencies` | `SELECT` | currency registry |
| `wallets` | `SELECT`, `INSERT`; `UPDATE` on `balance_minor`, `updated_at` only | open wallets, update cached balances in the money transaction |
| `transactions` | `SELECT`, `INSERT` | append transactions, read them back |
| `ledger_entries` | `SELECT`, `INSERT` | append entries, history, reconcile |
| sequence `ledger_entries_id_seq` | `USAGE` | entry ids |
| `idempotency_records` | `SELECT`, `INSERT`, `UPDATE`, `DELETE` | claim, complete, release and compact records |
| `audit_logs` | `INSERT` | append-only; the role cannot read the audit trail |

Triggers add rules that no grant can lift: `transactions`, `ledger_entries` and
`audit_logs` reject `UPDATE`, `DELETE` and `TRUNCATE`; `wallets` and
`currencies` reject `DELETE` and `TRUNCATE`; terminal idempotency records cannot
be changed or deleted except for compaction
(`migrations/00004_idempotency.sql`, `migrations/00006_append_only.sql`).

A new migration that adds a table must grant `wallet_app` exactly what it needs.
No default privileges are set, so new objects are not reachable by
`wallet_app` until a migration grants them.

## Development and tests

You do not need the bootstrap for local work. `go run ./cmd/devenv` and the test
harness (`internal/testsupport/pgtest`) start an embedded PostgreSQL 16 and
create the same two roles with random passwords.
