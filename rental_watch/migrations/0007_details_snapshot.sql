BEGIN IMMEDIATE;
ALTER TABLE listings ADD COLUMN details_snapshot_json TEXT;
PRAGMA user_version = 7;
COMMIT;
