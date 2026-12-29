CREATE TABLE IF NOT EXISTS inspection_records (
  id TEXT PRIMARY KEY,
  ts INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_inspection_records_ts ON inspection_records(ts DESC);

CREATE TABLE IF NOT EXISTS deleted_records (
  id TEXT PRIMARY KEY,
  deleted_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sig_registry (
  reg_key TEXT PRIMARY KEY,
  updated_at INTEGER NOT NULL DEFAULT 0,
  payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS personnel_registry (
  reg_key TEXT PRIMARY KEY,
  updated_at INTEGER NOT NULL DEFAULT 0,
  payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS app_meta (
  meta_key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO app_meta (meta_key, value_json, updated_at)
VALUES ('syncVersion', '{"rev":1,"updatedAt":"1970-01-01T00:00:00.000Z"}', '1970-01-01T00:00:00.000Z');
