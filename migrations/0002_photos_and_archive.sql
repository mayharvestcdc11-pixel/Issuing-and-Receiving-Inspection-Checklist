CREATE TABLE IF NOT EXISTS record_photos (
  photo_id TEXT PRIMARY KEY,
  record_id TEXT NOT NULL,
  mime_type TEXT NOT NULL DEFAULT 'image/jpeg',
  data_base64 TEXT NOT NULL,
  updated_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_record_photos_record_id ON record_photos(record_id);

CREATE TABLE IF NOT EXISTS records_archive (
  archive_id INTEGER PRIMARY KEY AUTOINCREMENT,
  record_id TEXT NOT NULL,
  archived_at TEXT NOT NULL,
  reason TEXT NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_records_archive_record_id ON records_archive(record_id);
