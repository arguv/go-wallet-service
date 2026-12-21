-- +goose Up
-- Roles wallet_owner (runs migrations, owns objects) and wallet_app (restricted)
-- are cluster prerequisites created by bootstrap/DBA (architecture AD-10).
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO wallet_app;
GRANT SELECT ON currencies TO wallet_app;
GRANT SELECT, INSERT ON wallets TO wallet_app;
GRANT UPDATE (balance_minor, updated_at) ON wallets TO wallet_app;
GRANT SELECT, INSERT ON transactions, ledger_entries TO wallet_app;
GRANT USAGE ON SEQUENCE ledger_entries_id_seq TO wallet_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON idempotency_records TO wallet_app;
GRANT INSERT ON audit_logs TO wallet_app;

-- +goose Down
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM wallet_app;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM wallet_app;
REVOKE USAGE ON SCHEMA public FROM wallet_app;
