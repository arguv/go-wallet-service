-- name: ClaimIdempotency :execrows
-- Autocommit claim, lease uses database time only.
INSERT INTO idempotency_records (scope, idempotency_key, operation, request_hash, status, owner_token, lease_expires_at)
VALUES (@scope, @idem_key, @operation, @request_hash, 'processing', @owner_token,
        now() + (interval '1 millisecond' * @lease_ms::bigint))
ON CONFLICT (scope, idempotency_key) DO NOTHING;

-- name: LockIdempotencyForTakeover :one
SELECT scope, idempotency_key, operation, request_hash, status, owner_token, lease_expires_at,
       outcome_version, outcome_type, outcome_data, error_code, command_id, completed_at, compacted_at,
       (status = 'processing' AND lease_expires_at < now())::boolean AS lease_expired
FROM idempotency_records
WHERE scope = @scope AND idempotency_key = @idem_key
FOR UPDATE SKIP LOCKED;

-- name: TakeOverIdempotency :execrows
UPDATE idempotency_records
SET owner_token = @new_token, lease_expires_at = now() + (interval '1 millisecond' * @lease_ms::bigint)
WHERE scope = @scope AND idempotency_key = @idem_key AND status = 'processing' AND lease_expires_at < now();

-- name: LockIdempotencyForFence :one
SELECT scope, idempotency_key, operation, request_hash, status, owner_token, lease_expires_at,
       outcome_version, outcome_type, outcome_data, error_code, command_id, created_at, completed_at, compacted_at
FROM idempotency_records
WHERE scope = @scope AND idempotency_key = @idem_key
FOR UPDATE;

-- name: GetIdempotency :one
SELECT scope, idempotency_key, operation, request_hash, status, owner_token, lease_expires_at,
       outcome_version, outcome_type, outcome_data, error_code, command_id, created_at, completed_at, compacted_at
FROM idempotency_records
WHERE scope = @scope AND idempotency_key = @idem_key;

-- name: CompleteIdempotency :execrows
UPDATE idempotency_records
SET status = @status, outcome_version = @outcome_version, outcome_type = @outcome_type, outcome_data = @outcome_data,
    error_code = @error_code, command_id = @command_id, completed_at = @completed_at
WHERE scope = @scope AND idempotency_key = @idem_key AND status = 'processing' AND owner_token = @owner_token;

-- name: ReleaseIdempotency :execrows
DELETE FROM idempotency_records
WHERE scope = @scope AND idempotency_key = @idem_key AND status = 'processing' AND owner_token = @owner_token;
