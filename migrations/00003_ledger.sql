-- +goose Up
CREATE TABLE transactions (
  id              VARCHAR(26) COLLATE "C" PRIMARY KEY CHECK (id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  type            VARCHAR(16) NOT NULL CHECK (type IN ('deposit', 'transfer', 'reversal', 'failed')),
  currency        CHAR(3) COLLATE "C" NOT NULL REFERENCES currencies (code),
  amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
  from_wallet_id  VARCHAR(26) COLLATE "C" NOT NULL REFERENCES wallets (id) CHECK (from_wallet_id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  to_wallet_id    VARCHAR(26) COLLATE "C" NOT NULL REFERENCES wallets (id) CHECK (to_wallet_id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  reference       VARCHAR(128) NULL,
  metadata        JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(metadata) = 'object'),
  initiated_by    VARCHAR(80) COLLATE "C" NOT NULL,
  idempotency_key VARCHAR(64) COLLATE "C" NULL,
  request_id      VARCHAR(64) NULL,
  created_at      TIMESTAMPTZ NOT NULL,
  CONSTRAINT transactions_distinct_wallets_ck CHECK (from_wallet_id <> to_wallet_id)
);
CREATE INDEX transactions_from_idx ON transactions (from_wallet_id);
CREATE INDEX transactions_to_idx ON transactions (to_wallet_id);

CREATE TABLE ledger_entries (
  id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  transaction_id      VARCHAR(26) COLLATE "C" NOT NULL REFERENCES transactions (id) CHECK (transaction_id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  wallet_id           VARCHAR(26) COLLATE "C" NOT NULL REFERENCES wallets (id) CHECK (wallet_id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  currency            CHAR(3) COLLATE "C" NOT NULL REFERENCES currencies (code),
  amount_minor        BIGINT NOT NULL CHECK (amount_minor <> 0),
  balance_after_minor BIGINT NULL,
  created_at          TIMESTAMPTZ NOT NULL,
  CONSTRAINT ledger_entries_tx_wallet_uq UNIQUE (transaction_id, wallet_id)
);
CREATE INDEX ledger_entries_wallet_hist_idx ON ledger_entries (wallet_id, id DESC);

-- +goose StatementBegin
CREATE FUNCTION ledger_entries_check_wallet() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  w_owner    VARCHAR;
  w_currency CHAR(3);
  t_currency CHAR(3);
BEGIN
  SELECT owner_id, currency INTO w_owner, w_currency FROM wallets WHERE id = NEW.wallet_id;
  SELECT currency INTO t_currency FROM transactions WHERE id = NEW.transaction_id;
  IF w_owner IS NULL OR t_currency IS NULL THEN
    RAISE EXCEPTION 'ledger entry references unknown wallet or transaction' USING ERRCODE = '23514';
  END IF;
  IF NEW.currency <> w_currency OR NEW.currency <> t_currency THEN
    RAISE EXCEPTION 'ledger entry currency mismatch for transaction %', NEW.transaction_id USING ERRCODE = '23514';
  END IF;
  IF w_owner = 'system' THEN
    IF NEW.balance_after_minor IS NOT NULL THEN
      RAISE EXCEPTION 'system wallet entries carry no balance_after' USING ERRCODE = '23514';
    END IF;
  ELSIF NEW.balance_after_minor IS NULL OR NEW.balance_after_minor < 0 THEN
    RAISE EXCEPTION 'customer wallet entry needs a non-negative balance_after' USING ERRCODE = '23514';
  END IF;
  RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER ledger_entries_check_wallet BEFORE INSERT ON ledger_entries
  FOR EACH ROW EXECUTE FUNCTION ledger_entries_check_wallet();

-- +goose StatementBegin
CREATE FUNCTION check_transaction_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  tx_id      VARCHAR(26);
  n          BIGINT;
  total      NUMERIC;
  currencies BIGINT;
  credits    NUMERIC;
  tx_amount  BIGINT;
BEGIN
  IF TG_TABLE_NAME = 'ledger_entries' THEN
    tx_id := NEW.transaction_id;
  ELSE
    tx_id := NEW.id;
  END IF;
  SELECT count(*), COALESCE(sum(amount_minor), 0), count(DISTINCT currency),
         COALESCE(sum(amount_minor) FILTER (WHERE amount_minor > 0), 0)
    INTO n, total, currencies, credits
    FROM ledger_entries WHERE transaction_id = tx_id;
  SELECT amount_minor INTO tx_amount FROM transactions WHERE id = tx_id;
  IF n < 2 OR total <> 0 OR currencies <> 1 OR tx_amount IS NULL OR credits <> tx_amount THEN
    RAISE EXCEPTION 'unbalanced transaction %', tx_id USING ERRCODE = '23514';
  END IF;
  RETURN NULL;
END;
$$;
-- +goose StatementEnd

CREATE CONSTRAINT TRIGGER ledger_entries_balanced AFTER INSERT ON ledger_entries
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_transaction_balanced();
CREATE CONSTRAINT TRIGGER transactions_have_entries AFTER INSERT ON transactions
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_transaction_balanced();

-- +goose Down
DROP TABLE ledger_entries;
DROP TABLE transactions;
DROP FUNCTION check_transaction_balanced();
DROP FUNCTION ledger_entries_check_wallet();
