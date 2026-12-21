-- +goose Up
CREATE TABLE currencies (
  code  CHAR(3) COLLATE "C" PRIMARY KEY CHECK (code ~ '^[A-Z]{3}$'),
  scale SMALLINT NOT NULL CHECK (scale BETWEEN 0 AND 4)
);
INSERT INTO currencies (code, scale) VALUES ('USD', 2), ('EUR', 2), ('AMD', 2), ('JPY', 0);

-- +goose Down
DROP TABLE currencies;
