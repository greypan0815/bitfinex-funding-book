-- Example MySQL 8 table for MySQLSink. The sink never creates or migrates
-- schema; run this (or your own migration) before starting the service.
-- Adjust the symbol check if you record a currency other than fUSD.
CREATE TABLE funding_book_snapshots (
  snapshot_id    VARCHAR(36)  NOT NULL PRIMARY KEY,
  symbol         VARCHAR(10)  NOT NULL,
  captured_at    DATETIME(6)  NOT NULL,
  observed_at    DATETIME(6)  NULL,
  connection_id  VARCHAR(36)  NULL,
  last_sequence  BIGINT       NULL,
  status         VARCHAR(16)  NOT NULL,
  schema_version SMALLINT     NOT NULL,
  features       JSON         NOT NULL,
  dropped_count  BIGINT       NOT NULL,
  expires_at     DATETIME(6)  NOT NULL,
  -- One row per symbol per minute.
  capture_minute BIGINT GENERATED ALWAYS AS
    (TIMESTAMPDIFF(MINUTE, '1970-01-01 00:00:00', captured_at)) STORED,
  UNIQUE KEY ux_capture_symbol_minute (symbol, capture_minute),
  INDEX ix_funding_book_symbol_time (symbol, captured_at),
  INDEX ix_funding_book_expiry (expires_at),
  CONSTRAINT funding_book_payload_size CHECK (JSON_STORAGE_SIZE(features) <= 65536)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
