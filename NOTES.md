# Notes: interpretations, deviations, limits

## Development identity (not production authentication)

- REST: exactly one `X-User-Id` value, valid UTF-8, matching
  `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$` and not `system` (any case). Otherwise
  401 `UNAUTHENTICATED`, audited on state-changing routes with no actor scope.
- gRPC: exactly one `x-service-name` value matching `^[a-z][a-z0-9-]{0,62}$`
  and present in `WALLET_GRPC_SERVICE_ALLOWLIST`. Otherwise `UNAUTHENTICATED`
  with `x-error-code: UNAUTHENTICATED` (audited for `Transfer`). Health and
  reflection need no identity.
- Anyone who can reach the port can claim any identity. `serve` therefore
  refuses non-loopback listeners (wildcards, other IPs, other host names)
  before opening any dependency, and re-checks the bound address after
  `Listen`. Phase 8 replaces only these adapters.
- DNS-rebinding guard (SEC-1): while this mode is active, REST refuses any
  request whose `Host` is not `localhost`, a 127.0.0.0/8 literal or `[::1]`
  (port ignored, case-insensitive; empty Host, other names such as
  `127.0.0.1.attacker.example` or `localhost.`, unbracketed IPv6 and zones are
  refused) with 421 `HOST_NOT_ALLOWED`. It runs before routing, identity and
  validation; on state-changing routes the refusal is audited (`refused`, no
  actor). There is no configurable host allowlist: loopback binding means a
  legitimate client always uses a loopback name. gRPC needs no such guard
  (browsers cannot speak native gRPC).
- gRPC request metadata is capped at 16 KiB (`MaxHeaderListSize`, SEC-2), the
  same as REST `MaxHeaderBytes`; larger header lists fail with `INTERNAL`
  before any interceptor runs.
- Because REST callers are always users and gRPC callers are always services
  in this mode, the "same actor over REST and gRPC" idempotency rule is
  exercised at the application level (one scope, two channels), not through
  the two transports.

## Deviations from the source design (agreed overrides)

- OV-1 no PHP code, data, baseline or parity run. OV-2 no Docker; `prune` is a
  CLI for an external scheduler. OV-3 `openapi.yaml`, `proto/ledger.proto` and
  this file are the new v1 contract. OV-4 AMD has scale 2 (ISO 4217); JPY 0.
  OV-5 phases 1–7 plus GCRA, dev identity and basic graceful shutdown; phases
  8–10 remain on the roadmap. OV-6 loopback only until phase 8. OV-7 tools and
  caches stay in `.cache/`, runtime files in `.tmp/`.

## Interpretations

- Money: `int64` minor units, no floating point in domain or application code
  (AST test). Amount grammar: `0 | [1-9][0-9]*` with an optional `.` and
  1..scale digits; no sign, exponent, whitespace, leading or trailing dot;
  never rounded; at most 1,000,000 major units per command.
- Ids: canonical upper-case Crockford ULIDs; input is upper-cased, no I/L/O
  aliasing. Invalid path ids are 404; invalid body or proto ids are
  `VALIDATION_FAILED`.
- Health endpoints live under `/api/v1`. `/health` is the legacy alias of
  `/health/ready` with the same body and status (no earlier contract exists).
  Redis is not part of readiness.
- `REQUEST_CANCELLED` (499) is for logs and audit only; the client is gone.
  A request body whose read breaks (client went away, read timeout) is also
  `REQUEST_CANCELLED`, audited as `failed`; the truncated bytes are never
  decoded, so it is not reported as `MALFORMED_JSON`.
- `GET /transfers/{id}` shows a transfer to its sender and to its recipient
  (the owner of either customer wallet), with the same body, including
  `reference` and `metadata`. Deposits and other users' transfers are 404.
- An amount that is well formed but does not fit in `int64` minor units is
  `AMOUNT_LIMIT_EXCEEDED`, like any other amount over the limit. Malformed
  input, and input longer than 32 characters (`maxLength` in `openapi.yaml`),
  is `INVALID_AMOUNT`.
- An empty `cursor=` query parameter is `VALIDATION_FAILED` (`minLength: 1`).
- JSON policy: duplicate keys at any depth and trailing data are
  `MALFORMED_JSON`; unknown members on deposits and transfers are
  `VALIDATION_FAILED` (matched case-sensitively); `POST /wallets` ignores
  unknown members. Optional string fields reject `null` like required ones.
- `Idempotency-Key`: an empty header counts as missing; a quoted empty value
  (`""`) is invalid.
- `Retry-After` is whole seconds, at least 1 (429 uses the limiter's wait;
  503-class responses use 1). gRPC carries `x-retry-after-ms`.
- gRPC deposits are visible through `GetTransaction` with `from_wallet_id` empty
  (system wallets are never exposed).
- Service actors (gRPC) may read any customer wallet or transaction and move
  money between any customer wallets; users only their own (AD-9).
- GCRA "burst 5" means at most 5 back-to-back requests from idle (AD-6).
  The emission interval is kept in microseconds (`60000000 / rate`), so high
  rates are not rounded to whole milliseconds; keys use the `wallet:rl:v2:`
  prefix (v1 stored milliseconds and is ignored).
- go-redis's own log lines go through the JSON logger as `WARN` entries, and a
  limiter failure is logged as a structured warning as well as audited.
- `wallet prune` exits 1 on a database failure, like `migrate` and `seed`; 2 is
  for usage and configuration errors. `wallet reconcile` keeps 1 for a ledger
  mismatch and 2 for any error, and prints system balances in currency order.
- COMMIT runs on a detached context (AD-5). System wallets have fixed ids, no
  cached balance and are never locked (Option A, AD-11).
- Seed data: Alice USD 1500.00 and AMD 500000.00, Bob USD 250.00 and AMD
  100000.00, funded through the normal deposit use case; re-running replays.
- A gRPC `Transfer` over 128 KiB is refused by grpc-go (`RESOURCE_EXHAUSTED`)
  before any interceptor runs. A `stats.Handler` audits it once as
  `refused`/`PAYLOAD_TOO_LARGE` with no actor and no idempotency key (the
  message was never decoded). grpc-go has already written the status, so this
  one refusal carries no `x-request-id` header or `x-error-code` trailer; the
  audit row uses the client's valid `x-request-id`, else a fresh id. Oversized
  reads are refused and not audited.
- `WALLET_COMMAND_DEADLINE` is capped at 25 s and must be shorter than the
  lease, so it always fits the fixed 35 s REST `WriteTimeout` (25 s + 5 s
  COMMIT + render).
- Graceful shutdown waits for in-flight requests (bounded by 5 s after a forced
  stop) before closing PostgreSQL and Redis. Telemetry flush is phase 9.

## miniredis caveats

miniredis runs Lua on gopher-lua 5.1 and implements a subset of Redis. The
GCRA script uses only `TIME`, `GET`, `SET … PX` and integer arithmetic in
microseconds formatted with `%.0f` (exact in Lua's doubles at today's epoch). Tests pin `TIME` with `SetTime` and
`ClockTTL`, and compare the script with a pure Go model. Real Redis 7 parity
tests run only when `REDIS_TEST_DSN` is set and are skipped otherwise.

## Known gaps

- Phases 8 (JWT, mTLS/SPIFFE) and 9 (OpenTelemetry, metrics, telemetry flush)
  are not implemented. Of phase 10, the CI workflow exists
  (`.github/workflows/ci.yml`); nothing else of it does.
- gRPC runs in plaintext on loopback until phase 8.
- Real Redis 7 parity tests run only in CI (a Redis 7 service container), or
  locally when `REDIS_TEST_DSN` is set.
- The `R-*`, `AD-*`, `OV-*`, `ENV-*` and `§` references in code comments point
  to the design documents of the original delivery, which are not part of this
  repository.

## Fixed after delivery

The four Low defects found in manual QA and accepted at delivery are fixed:

- **MQA-1:** an amount that does not fit in `int64` minor units is now
  `AMOUNT_LIMIT_EXCEEDED`, not `INVALID_AMOUNT`.
- **MQA-2:** go-redis no longer prints plain text into the JSON log, and a
  limiter failure is logged as a structured warning.
- **MQA-3:** the README explains how to run `migrate`, `seed`, `reconcile`,
  `prune` and `serve` against the dev database (`devenv up` plus
  `.tmp/devenv.env`).
- **MQA-4:** an empty `cursor=` is refused with `VALIDATION_FAILED`.

**SEC-3** is fixed: besides the table owner, `CheckRestrictedRole` now refuses a
superuser, a role with `BYPASSRLS`, a member of the owner role, a role that can
`CREATE` in `public`, and a role holding any privilege that would let it rewrite
or erase the ledger, read or change the audit trail, or attach triggers
(`docs/database.md` lists them). Privileges granted through `PUBLIC` or another
role count.

Two test-robustness findings from the review are fixed too:

- **REV-3:** integration tests no longer depend on fixed timing where a slow
  host could fail a correct build. The same-key REST test holds the winner
  until another request has seen it in progress; the prune/replay overlap
  waits for replay progress; the contract matrix polls readiness after the
  database comes back; `settleKey` retries for up to 30 s instead of a fixed
  40 tries; the gRPC connection-timeout test keeps its firm lower bound and
  allows up to 20 s. The remaining fixed sleeps are pauses inside bounded
  polling loops, record-age waits before a prune, or negative checks ("nothing
  happened in this window"), which a slow host can only weaken, never fail.
- **REV-4:** the oversized gRPC `Transfer` audit row is polled for (and then
  re-checked to stay exactly one) instead of counted at once.

## Open Low findings

From the review and security passes of the original delivery; none blocks use.

- **REV-5:** gRPC `Transfer` refusals that happen before the interceptors (a
  malformed protobuf body, an unsupported `grpc-encoding`) are not audited;
  only the oversized-message case is. The REST equivalent is audited.
- **REV-6:** the 25 s command deadline starts after the body read, the
  idempotency claim and the limiter call, while the 35 s REST `WriteTimeout`
  counts from the end of the headers. A very slow body plus a maximal command
  can exceed it and cut the response; an idempotent retry still returns the
  stored outcome.
- **REV-7:** the contract validator accepts a 421 on an unmatched route without
  checking that the code is `HOST_NOT_ALLOWED` (test support only).
- **SEC-4 / SEC-5:** every unauthenticated or early-refused request on a money
  route (including 421 `HOST_NOT_ALLOWED` after DNS rebinding) writes one
  append-only `audit_logs` row before any rate limit, and audit logs have no
  retention, so the table can be grown without bound from the local machine.
  Planned with phase 8: limit or aggregate early refusals per peer and define
  audit retention.
