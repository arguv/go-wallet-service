-- name: InsertAudit :exec
-- The app role has INSERT only (no SELECT, no RETURNING).
INSERT INTO audit_logs (id, occurred_at, request_id, channel, actor_scope, operation, outcome, error_code,
                        idempotency_key, transaction_id, wallet_id, details)
VALUES (@id, @occurred_at, @request_id, @channel, @actor_scope, @operation, @outcome, @error_code,
        @idempotency_key, @transaction_id, @wallet_id, @details);
