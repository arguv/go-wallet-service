-- +goose Up
CREATE TABLE idempotency_records (
  scope            VARCHAR(80) COLLATE "C" NOT NULL CHECK (scope ~ '^(user|service):[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
  idempotency_key  VARCHAR(64) COLLATE "C" NOT NULL CHECK (idempotency_key ~ '^[!#-~]{1,64}$'),
  operation        VARCHAR(16) NOT NULL CHECK (operation IN ('transfer', 'deposit')),
  request_hash     CHAR(64) COLLATE "C" NOT NULL CHECK (request_hash ~ '^[0-9a-f]{64}$'),
  status           VARCHAR(16) NOT NULL CHECK (status IN ('processing', 'completed', 'rejected')),
  owner_token      VARCHAR(26) COLLATE "C" NOT NULL CHECK (owner_token ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  lease_expires_at TIMESTAMPTZ NOT NULL,
  outcome_version  SMALLINT NULL,
  outcome_type     VARCHAR(40) NULL,
  outcome_data     JSONB NULL,
  error_code       VARCHAR(40) NULL,
  command_id       VARCHAR(26) COLLATE "C" NULL CHECK (command_id ~ '^[0-9A-HJKMNP-TV-Z]{26}$'),
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at     TIMESTAMPTZ NULL,
  compacted_at     TIMESTAMPTZ NULL,
  PRIMARY KEY (scope, idempotency_key),
  CONSTRAINT idem_processing_ck CHECK (status <> 'processing' OR (completed_at IS NULL AND outcome_type IS NULL AND command_id IS NULL AND compacted_at IS NULL)),
  CONSTRAINT idem_terminal_ck CHECK (status = 'processing' OR (completed_at IS NOT NULL AND outcome_version IS NOT NULL AND outcome_type IS NOT NULL AND command_id IS NOT NULL)),
  CONSTRAINT idem_completed_ck CHECK (status <> 'completed' OR error_code IS NULL),
  CONSTRAINT idem_rejected_ck CHECK (status <> 'rejected' OR error_code IS NOT NULL),
  CONSTRAINT idem_compact_ck CHECK (compacted_at IS NULL OR outcome_data IS NULL),
  CONSTRAINT idem_outcome_ck CHECK (status = 'processing' OR compacted_at IS NOT NULL OR outcome_data IS NOT NULL)
);
CREATE INDEX idempotency_records_prune_idx ON idempotency_records (completed_at)
  WHERE compacted_at IS NULL AND status <> 'processing';

-- +goose StatementBegin
CREATE FUNCTION idempotency_guard_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.scope IS DISTINCT FROM OLD.scope OR NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key
     OR NEW.operation IS DISTINCT FROM OLD.operation OR NEW.request_hash IS DISTINCT FROM OLD.request_hash
     OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
    RAISE EXCEPTION 'idempotency record identity is immutable' USING ERRCODE = '42501';
  END IF;
  IF OLD.status <> 'processing' THEN
    IF NEW.outcome_data IS NULL AND OLD.compacted_at IS NULL AND NEW.compacted_at IS NOT NULL
       AND NEW.status IS NOT DISTINCT FROM OLD.status
       AND NEW.owner_token IS NOT DISTINCT FROM OLD.owner_token
       AND NEW.lease_expires_at IS NOT DISTINCT FROM OLD.lease_expires_at
       AND NEW.outcome_version IS NOT DISTINCT FROM OLD.outcome_version
       AND NEW.outcome_type IS NOT DISTINCT FROM OLD.outcome_type
       AND NEW.error_code IS NOT DISTINCT FROM OLD.error_code
       AND NEW.command_id IS NOT DISTINCT FROM OLD.command_id
       AND NEW.completed_at IS NOT DISTINCT FROM OLD.completed_at THEN
      RETURN NEW;
    END IF;
    RAISE EXCEPTION 'terminal idempotency record is immutable' USING ERRCODE = '42501';
  END IF;
  RETURN NEW;
END;
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION idempotency_guard_delete() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.status <> 'processing' THEN
    RAISE EXCEPTION 'terminal idempotency record cannot be deleted' USING ERRCODE = '42501';
  END IF;
  RETURN OLD;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER idempotency_guard_update BEFORE UPDATE ON idempotency_records
  FOR EACH ROW EXECUTE FUNCTION idempotency_guard_update();
CREATE TRIGGER idempotency_guard_delete BEFORE DELETE ON idempotency_records
  FOR EACH ROW EXECUTE FUNCTION idempotency_guard_delete();

-- +goose Down
DROP TABLE idempotency_records;
DROP FUNCTION idempotency_guard_delete();
DROP FUNCTION idempotency_guard_update();
