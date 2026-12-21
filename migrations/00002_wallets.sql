-- +goose Up
CREATE TABLE wallets (
  id            VARCHAR(26) COLLATE "C" PRIMARY KEY CHECK (id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  owner_id      VARCHAR(64) COLLATE "C" NOT NULL CHECK (owner_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
  currency      CHAR(3) COLLATE "C" NOT NULL REFERENCES currencies (code),
  status        VARCHAR(16) NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'frozen', 'closed')),
  balance_minor BIGINT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT wallets_owner_currency_uq UNIQUE (owner_id, currency),
  CONSTRAINT wallets_balance_ck CHECK (balance_minor >= 0 OR owner_id = 'system'),
  CONSTRAINT wallets_option_a_ck CHECK ((owner_id = 'system') = (balance_minor IS NULL))
);

-- System wallets (Option A): no cached balance, never locked or updated.
INSERT INTO wallets (id, owner_id, currency, balance_minor) VALUES
  ('7ZZZZZZZZZZZZZZZZZZZZZ0840', 'system', 'USD', NULL),
  ('7ZZZZZZZZZZZZZZZZZZZZZ0978', 'system', 'EUR', NULL),
  ('7ZZZZZZZZZZZZZZZZZZZZZ0051', 'system', 'AMD', NULL),
  ('7ZZZZZZZZZZZZZZZZZZZZZ0392', 'system', 'JPY', NULL);

-- +goose Down
DROP TABLE wallets;
