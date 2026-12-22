BEGIN IMMEDIATE;
ALTER TABLE listing_observations ADD COLUMN filter_attributes_json TEXT NOT NULL DEFAULT '{}';
CREATE TABLE control_panels (
    profile_id TEXT PRIMARY KEY REFERENCES profiles(profile_id),
    profile_version INTEGER NOT NULL,
    nonce TEXT NOT NULL UNIQUE,
    chat_id TEXT NOT NULL,
    thread_id TEXT,
    message_id TEXT NOT NULL,
    consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0,1)),
    UNIQUE (chat_id, thread_id)
);
CREATE TABLE source_incidents (
    profile_id TEXT NOT NULL REFERENCES profiles(profile_id),
    source TEXT NOT NULL,
    degraded INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    reminders INTEGER NOT NULL DEFAULT 0,
    notified_at_utc TEXT,
    last_success_at_utc TEXT,
    PRIMARY KEY (profile_id, source)
);
CREATE TABLE edit_sessions (
    actor_id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL REFERENCES profiles(profile_id),
    profile_version INTEGER NOT NULL,
    expires_at_utc TEXT NOT NULL
);
CREATE TABLE delivery_health (
    chat_id TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK(status IN ('ok','forbidden')),
    observed_at_utc TEXT NOT NULL
);
PRAGMA user_version=2;
COMMIT;
