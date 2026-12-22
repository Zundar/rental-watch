BEGIN IMMEDIATE;

CREATE TABLE IF NOT EXISTS profiles (
    profile_id TEXT PRIMARY KEY,
    active_version INTEGER NOT NULL,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS profile_versions (
    profile_id TEXT NOT NULL REFERENCES profiles(profile_id),
    version INTEGER NOT NULL,
    config_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    PRIMARY KEY (profile_id, version)
);

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL,
    profile_version INTEGER NOT NULL,
    started_at_utc TEXT NOT NULL,
    finished_at_utc TEXT,
    status TEXT NOT NULL CHECK (status IN ('running','complete','partial','failed')),
    FOREIGN KEY (profile_id, profile_version) REFERENCES profile_versions(profile_id, version)
);

CREATE TABLE IF NOT EXISTS source_run_coverage (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    source TEXT NOT NULL,
    started_at_utc TEXT NOT NULL,
    finished_at_utc TEXT,
    api_requests INTEGER NOT NULL DEFAULT 0,
    pages_seen INTEGER NOT NULL DEFAULT 0,
    received_count INTEGER NOT NULL DEFAULT 0,
    unique_count INTEGER NOT NULL DEFAULT 0,
    deduped_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('running','complete','partial','failed')),
    stop_reason TEXT,
    last_success_at_utc TEXT,
    PRIMARY KEY (run_id, source)
);

CREATE TABLE IF NOT EXISTS listings (
    source TEXT NOT NULL,
    listing_id TEXT NOT NULL,
    property_type TEXT NOT NULL CHECK (property_type IN ('entire_home_apt','room','other','type_unknown')),
    original_url TEXT,
    canonical_url TEXT,
    bedrooms INTEGER,
    beds INTEGER,
    bathrooms INTEGER,
    accommodates INTEGER,
    first_seen_at_utc TEXT NOT NULL,
    last_seen_at_utc TEXT NOT NULL,
    PRIMARY KEY (source, listing_id)
);

CREATE TABLE IF NOT EXISTS listing_observations (
    observation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    source TEXT NOT NULL,
    listing_id TEXT NOT NULL,
    profile_version INTEGER NOT NULL,
    stay_key TEXT NOT NULL,
    checkin TEXT,
    checkout TEXT,
    guests INTEGER,
    observed_at_utc TEXT NOT NULL,
    quote_amount TEXT,
    quote_kind TEXT NOT NULL CHECK (quote_kind IN ('monthly','full_period','unknown')),
    quote_currency TEXT,
    monthly_total_amount TEXT,
    monthly_total_currency TEXT,
    stay_total_amount TEXT,
    stay_total_currency TEXT,
    extra_fees_known INTEGER CHECK (extra_fees_known IN (0,1) OR extra_fees_known IS NULL),
    total_complete INTEGER CHECK (total_complete IN (0,1) OR total_complete IS NULL),
    price_breakdown_json TEXT NOT NULL DEFAULT '{}',
    provenance TEXT NOT NULL,
    completeness TEXT NOT NULL CHECK (completeness IN ('complete','partial','unknown')),
    FOREIGN KEY (source, listing_id) REFERENCES listings(source, listing_id),
    UNIQUE (run_id, source, listing_id, profile_version, stay_key)
);

CREATE INDEX IF NOT EXISTS observations_run_idx ON listing_observations(run_id, source, listing_id);

CREATE TABLE IF NOT EXISTS jobs (
    job_id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_key TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','leased','complete','failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    run_after_utc TEXT NOT NULL,
    lease_until_utc TEXT,
    lease_token TEXT,
    last_error TEXT,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS jobs_due_idx ON jobs(state, run_after_utc, lease_until_utc);

CREATE TABLE IF NOT EXISTS delivery_outbox (
    message_key TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL,
    profile_version INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','leased','delivered','ambiguous','cancelled','failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    run_after_utc TEXT NOT NULL,
    lease_until_utc TEXT,
    lease_token TEXT,
    last_error TEXT,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS outbox_due_idx ON delivery_outbox(state, run_after_utc, lease_until_utc);

PRAGMA user_version=1;
COMMIT;
