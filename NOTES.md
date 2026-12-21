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
milliseconds formatted with `%.0f`. Tests pin `TIME` with `SetTime` and
`ClockTTL`, and compare the script with a pure Go model. Real Redis 7 parity
tests run only when `REDIS_TEST_DSN` is set and are skipped otherwise.

## Known gaps

- Phases 8 (JWT, mTLS/SPIFFE), 9 (OpenTelemetry, metrics, telemetry flush) and
  10 (CI workflow, black-box QA suite) are not implemented.
- gRPC runs in plaintext on loopback until phase 8.
- Real Redis 7 parity has not been run in this environment (no Redis available).

## Known defects accepted for this delivery (waived by the user, 2026-12-20)

Found in manual QA (`description/10_manual_qa_report.md`), all Low. The user chose to deliver
with them open rather than run another fix cycle. Each should be fixed in a later change:

- **MQA-1:** an amount that does not fit in `int64` minor units is answered with
  `INVALID_AMOUNT`, not `AMOUNT_LIMIT_EXCEEDED`. The request is still refused; only the code differs.
- **MQA-2:** when Redis is unreachable, go-redis prints plain-text lines into the JSON log, and no
  structured log entry records the rate-limiter failure. Refusals are still audited (503
  `RATE_LIMITER_UNAVAILABLE`).
- **MQA-3:** the README does not explain how to run `wallet migrate`, `seed`, `reconcile` or `prune`
  against the dev database. Workaround: start the dev environment with
  `go run ./cmd/devenv up` (from `work/`, after `source scripts/env.sh`), load the settings it writes
  to `.tmp/devenv.env`, then run the subcommand from a second terminal (`devenv up` keeps running
  until Ctrl-C). Without `-seed` the dev database is empty until `wallet seed` runs.
- **MQA-4:** an empty `cursor=` query parameter is accepted (treated as no cursor), although
  `openapi.yaml` declares `minLength: 1`.

Other Low review and security findings still tracked: REV-3, REV-5..REV-7 (`07_review_report.md`),
SEC-3..SEC-5 (`08_security_report.md`).
