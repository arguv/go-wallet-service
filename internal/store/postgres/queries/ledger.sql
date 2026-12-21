-- name: InsertTransaction :exec
INSERT INTO transactions (id, type, currency, amount_minor, from_wallet_id, to_wallet_id, reference, metadata,
                          initiated_by, idempotency_key, request_id, created_at)
VALUES (@id, @type, @currency, @amount_minor, @from_wallet_id, @to_wallet_id, @reference, @metadata,
        @initiated_by, @idempotency_key, @request_id, @created_at);

-- name: InsertEntry :exec
INSERT INTO ledger_entries (transaction_id, wallet_id, currency, amount_minor, balance_after_minor, created_at)
VALUES (@transaction_id, @wallet_id, @currency, @amount_minor, @balance_after_minor, @created_at);

-- name: GetTransaction :one
SELECT id, type, currency, amount_minor, from_wallet_id, to_wallet_id, reference, metadata,
       initiated_by, idempotency_key, request_id, created_at
FROM transactions WHERE id = @id;
