CREATE SCHEMA IF NOT EXISTS stg;

CREATE TABLE IF NOT EXISTS stg.batches (
    batch_id TEXT PRIMARY KEY,
    snapshot_at TIMESTAMPTZ NOT NULL,
    source_sha256 CHAR(64) NOT NULL,
    row_count INTEGER NOT NULL CHECK (row_count > 0),
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    built_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS stg.posts_raw (
    batch_id TEXT NOT NULL REFERENCES stg.batches(batch_id),
    post_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    raw_record JSONB NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (batch_id, post_id)
);

CREATE TABLE IF NOT EXISTS stg.current_batch (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    batch_id TEXT NOT NULL REFERENCES stg.batches(batch_id)
);

CREATE TABLE IF NOT EXISTS stg.pipeline_state (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    current_batch_id TEXT REFERENCES stg.batches(batch_id),
    owner TEXT,
    started_at TIMESTAMPTZ
);

INSERT INTO stg.pipeline_state (singleton)
VALUES (true)
ON CONFLICT (singleton) DO NOTHING;
