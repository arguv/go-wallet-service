# Wallet Service (Go)

A double-entry wallet ledger with a REST API (`/api/v1`) and a gRPC API
(`wallet.ledger.v1.Ledger`), PostgreSQL 16 for money and idempotency state,
and a Redis GCRA rate limiter that fails closed.

> **WARNING: development identity is NOT production authentication.**
> REST trusts the `X-User-Id` header; gRPC trusts the `x-service-name`
> metadata (checked only against `WALLET_GRPC_SERVICE_ALLOWLIST`). While this
> mode is active, `wallet serve` refuses to start unless both listeners bind to
> a loopback address (127.0.0.0/8, `::1`, `localhost`). Phase 8 replaces it
> with JWT (users) and mTLS/SPIFFE (services).

## Layout

| Path | Contents |
|---|---|
| `cmd/wallet` | the binary: `serve`, `migrate`, `reconcile`, `prune`, `seed` |
| `cmd/devenv` | dev only: embedded PostgreSQL 16 + miniredis on loopback |
| `internal/domain` | currencies, money, the decimal parser, ids, error codes |
| `internal/app` (+`ports`) | use cases, the idempotent executor, audit |
| `internal/store/postgres`, `internal/store/redis` | adapters (pgx + sqlc, go-redis + Lua GCRA) |
| `internal/transport/rest`, `internal/transport/grpc` | transports and the dev identity adapters |
| `internal/server` | listeners (loopback rule), readiness, in-flight tracking, graceful shutdown |
| `openapi.yaml`, `proto/ledger.proto` | the v1 contracts |
| `migrations/` | goose SQL migrations (embedded) |
| `internal/testsupport`, `test/` | test-only helpers and cross-layer suites |

## Setup (project-local, nothing installed system-wide)

```bash
source scripts/env.sh     # caches in .cache/, runtime files in .tmp/
go mod download
scripts/tools.sh          # pinned tools into .cache/bin
scripts/pg-warm.sh        # PostgreSQL 16 bundle into .cache/postgres
```

## Run locally

```bash
go build -o bin/wallet ./cmd/wallet
go run ./cmd/devenv run -seed -- ./bin/wallet serve
```

`devenv` starts embedded PostgreSQL and miniredis, migrates, seeds Alice and
Bob (USD and AMD wallets) and runs `serve` with `WALLET_DATABASE_URL`,
`WALLET_MIGRATE_DATABASE_URL` and `WALLET_REDIS_URL` set. Defaults: REST on
`127.0.0.1:8080`, gRPC on `127.0.0.1:9090`. Every variable is documented in
`.env.example`.

To run the other subcommands against the dev database, keep the environment
up in one terminal and load its settings in a second one:

```bash
# terminal 1: PostgreSQL + miniredis, migrated; runs until Ctrl-C
source scripts/env.sh
go run ./cmd/devenv up            # add -seed for Alice and Bob, -persist to keep data

# terminal 2: from the repository root
source scripts/env.sh
source .tmp/devenv.env            # exports WALLET_DATABASE_URL, WALLET_MIGRATE_DATABASE_URL, WALLET_REDIS_URL
go build -o bin/wallet ./cmd/wallet
./bin/wallet migrate -status
./bin/wallet seed
./bin/wallet reconcile
./bin/wallet prune -dry-run
./bin/wallet serve
```

`.tmp/devenv.env` exists only while `devenv up` runs; it is removed on exit.

```bash
curl -s localhost:8080/api/v1/dashboard -H 'X-User-Id: alice'
curl -s -X POST localhost:8080/api/v1/transfers -H 'X-User-Id: alice' \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"from_wallet_id":"01J0SEEDA00000000000000840","to_wallet_id":"01J0SEEDB00000000000000840","amount":"12.50","currency":"USD"}'
```

gRPC callers send `x-service-name: billing` (or another allowlisted name).
Server reflection is registered only when `WALLET_ENV=development`.

## Database setup (real PostgreSQL)

Before the first `wallet migrate`, run the bootstrap script once as a superuser.
It creates the `wallet_owner` and `wallet_app` roles and a locked-down database:

```bash
psql "postgres://postgres@db.example:5432/postgres" -X -v db=wallet \
  -v owner_password="$WALLET_OWNER_PASSWORD" -v app_password="$WALLET_APP_PASSWORD" \
  -f deploy/postgres/bootstrap.sql
```

Then run `wallet migrate` as `wallet_owner` and everything else as `wallet_app`.
[`docs/database.md`](docs/database.md) lists the roles, every privilege they
need and why.

## Operations

- `wallet migrate [-status]` runs as the owner role (`WALLET_MIGRATE_DATABASE_URL`).
- `wallet serve`, `reconcile`, `prune` and `seed` run as the restricted
  application role (`WALLET_DATABASE_URL`) and refuse the table owner and any
  PostgreSQL superuser.
- `wallet prune` compacts idempotency records older than the retention
  (default 168h) into permanent tombstones. It never deletes. Run it from an
  external scheduler (cron or a systemd timer) every hour.
- `wallet reconcile` checks every ledger invariant in one snapshot; exit 1 on a mismatch.
- `SIGTERM`/`SIGINT`: readiness turns 503 and gRPC health `NOT_SERVING`, then
  after `WALLET_SHUTDOWN_DRAIN_DELAY` both servers drain under one
  `WALLET_SHUTDOWN_TIMEOUT` deadline; PostgreSQL and Redis close last. A second
  signal skips the drain delay.

## Checks

```bash
scripts/check.sh          # full gate set (gofmt, build, vet, lint, buf, generated code, -race tests, fuzz, deps)
scripts/check.sh --fast   # without fuzzing
scripts/check.sh lint vet # only the named gates (ids: mod-verify gofmt build vet lint buf-lint generated test fuzz prod-deps binary)
scripts/e2e.sh            # end-to-end suite against real processes
scripts/security.sh       # govulncheck, gosec, gitleaks
```

GitHub Actions (`.github/workflows/ci.yml`) runs these same gates by id on every
push to `main` and every pull request, plus `scripts/e2e.sh`. The tests in CI
also run the real-Redis GCRA parity tests against a Redis 7 service container.

See `NOTES.md` for interpretations, deviations and known limits.

## License

[MIT](LICENSE) © arguv
