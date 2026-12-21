-- name: LockCustomerWallets :many
-- One ordered lock statement (R-DB-4). Never locks system wallets.
SELECT id, owner_id, currency, status, balance_minor, created_at, updated_at
FROM wallets
WHERE id = ANY(@ids::varchar[]) AND owner_id <> 'system'
ORDER BY id
FOR NO KEY UPDATE;

-- name: UpdateWalletBalance :execrows
UPDATE wallets SET balance_minor = @balance, updated_at = @now
WHERE id = @id AND owner_id <> 'system';

-- name: CreateWallet :exec
INSERT INTO wallets (id, owner_id, currency, status, balance_minor, created_at, updated_at)
VALUES (@id, @owner_id, @currency, @status, @balance_minor, @created_at, @created_at);

-- name: EnsureWallet :execrows
INSERT INTO wallets (id, owner_id, currency, status, balance_minor, created_at, updated_at)
VALUES (@id, @owner_id, @currency, 'active', 0, @created_at, @created_at)
ON CONFLICT (id) DO NOTHING;

-- name: GetWallet :one
SELECT id, owner_id, currency, status, balance_minor, created_at, updated_at
FROM wallets WHERE id = @id;

-- name: ListWalletsByOwner :many
SELECT id, owner_id, currency, status, balance_minor, created_at, updated_at
FROM wallets WHERE owner_id = @owner_id ORDER BY currency;
