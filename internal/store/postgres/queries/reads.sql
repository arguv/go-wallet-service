-- name: RecentEntriesForWallets :many
-- Dashboard: ONE batched query across all of a user's wallets.
SELECT e.id, e.transaction_id, e.wallet_id, e.amount_minor, e.currency, e.balance_after_minor,
       t.type, t.from_wallet_id, t.to_wallet_id, t.reference, t.created_at
FROM ledger_entries e
JOIN transactions t ON t.id = e.transaction_id
WHERE e.wallet_id = ANY(@wallet_ids::varchar[])
ORDER BY e.id DESC
LIMIT @lim;

-- name: WalletHistory :many
SELECT e.id, e.transaction_id, e.wallet_id, e.amount_minor, e.currency, e.balance_after_minor,
       t.type, t.from_wallet_id, t.to_wallet_id, t.reference, t.created_at
FROM ledger_entries e
JOIN transactions t ON t.id = e.transaction_id
WHERE e.wallet_id = @wallet_id AND (@before_id::bigint = 0 OR e.id < @before_id::bigint)
ORDER BY e.id DESC
LIMIT @lim;
