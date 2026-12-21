-- +goose Up
CREATE TABLE audit_logs (
  id              VARCHAR(26) COLLATE "C" PRIMARY KEY CHECK (id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  occurred_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  request_id      VARCHAR(64) NOT NULL,
  channel         VARCHAR(8) NOT NULL CHECK (channel IN ('rest', 'grpc', 'cli')),
  actor_scope     VARCHAR(80) COLLATE "C" NULL,
  operation       VARCHAR(32) NOT NULL,
  outcome         VARCHAR(16) NOT NULL CHECK (outcome IN ('succeeded', 'rejected', 'replayed', 'refused', 'failed')),
  error_code      VARCHAR(40) NULL,
  idempotency_key VARCHAR(64) NULL,
  transaction_id  VARCHAR(26) COLLATE "C" NULL,
  wallet_id       VARCHAR(26) COLLATE "C" NULL,
  details         JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX audit_logs_actor_idx ON audit_logs (actor_scope, occurred_at);
CREATE INDEX audit_logs_request_idx ON audit_logs (request_id);

-- +goose Down
DROP TABLE audit_logs;
