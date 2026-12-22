BEGIN IMMEDIATE;

ALTER TABLE runs ADD COLUMN digest_type TEXT CHECK (digest_type IN ('morning','evening'));
ALTER TABLE runs ADD COLUMN digest_status TEXT CHECK (digest_status IN ('full','changed','no_change','delivery_off'));
ALTER TABLE runs ADD COLUMN digest_change_count INTEGER CHECK (digest_change_count IS NULL OR digest_change_count >= 0);

CREATE TABLE IF NOT EXISTS delivery_cursor (
    profile_id TEXT NOT NULL,
    profile_version INTEGER NOT NULL,
    source TEXT NOT NULL,
    listing_id TEXT NOT NULL,
    checkin TEXT NOT NULL,
    checkout TEXT NOT NULL,
    guests INTEGER NOT NULL,
    property_type TEXT NOT NULL,
    candidate_status TEXT NOT NULL,
    quote_kind TEXT NOT NULL,
    quote_currency TEXT,
    quote_amount TEXT,
    updated_at_utc TEXT NOT NULL,
    PRIMARY KEY (profile_id, profile_version, source, listing_id, checkin, checkout, guests)
);

CREATE INDEX IF NOT EXISTS delivery_cursor_profile_idx
    ON delivery_cursor(profile_id, profile_version, checkin, checkout, guests);

PRAGMA user_version=5;
COMMIT;
