-- Staging area for real published revision records (populate only on primary).
CREATE TABLE IF NOT EXISTS wiki_revision_events (
    revision_id BIGINT PRIMARY KEY,
    page_id BIGINT NOT NULL,
    revision_ts TIMESTAMPTZ NOT NULL,
    content_sha1 TEXT,
    content TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_events_time ON wiki_revision_events(revision_ts, revision_id);
CREATE INDEX IF NOT EXISTS ix_events_page_time ON wiki_revision_events(page_id, revision_ts DESC, revision_id DESC);

-- Defined logical state for replica recovery experiments.
CREATE TABLE IF NOT EXISTS wiki_pages (
    page_id BIGINT PRIMARY KEY,
    revision_id BIGINT NOT NULL,
    revision_ts TIMESTAMPTZ NOT NULL,
    content_sha1 TEXT,
    content TEXT NOT NULL
);
