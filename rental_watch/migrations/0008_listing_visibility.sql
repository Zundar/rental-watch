BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS listing_visibility (
    source TEXT NOT NULL,
    listing_id TEXT NOT NULL,
    hidden INTEGER NOT NULL CHECK (hidden IN (0, 1)),
    revision TEXT NOT NULL,
    previous_revision TEXT NOT NULL,
    PRIMARY KEY (source, listing_id)
);
CREATE TABLE IF NOT EXISTS delivery_visibility_suppression (
    message_key TEXT NOT NULL REFERENCES delivery_outbox(message_key) ON DELETE CASCADE,
    source TEXT NOT NULL,
    listing_id TEXT NOT NULL,
    PRIMARY KEY (message_key, source, listing_id)
);
PRAGMA user_version=8;
COMMIT;
