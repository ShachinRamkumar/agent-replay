CREATE TABLE meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE runs (
    run_id TEXT PRIMARY KEY,
    schema_version INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    finished_at_ms INTEGER,
    command TEXT NOT NULL,
    workspace_root TEXT NOT NULL,
    exit_code INTEGER,
    parent_run_id TEXT,
    forked_from_step INTEGER,
    model_override TEXT,
    notes TEXT,
    env_pins TEXT NOT NULL,
    imported_workspace_diffs TEXT
);

CREATE INDEX runs_created_at ON runs (created_at_ms);

CREATE TABLE steps (
    run_id TEXT NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    step_index INTEGER NOT NULL,
    kind TEXT NOT NULL,
    started_at_ms INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    label TEXT NOT NULL,
    provider TEXT,
    model TEXT,
    status_code INTEGER,
    is_error INTEGER NOT NULL,
    error_message TEXT,
    input_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    cached_input_tokens INTEGER NOT NULL,
    pre_snapshot_id TEXT,
    post_snapshot_id TEXT,
    injected_fault TEXT,
    request_fingerprint TEXT,
    PRIMARY KEY (run_id, step_index)
);

CREATE TABLE http_exchanges (
    run_id TEXT NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    step_index INTEGER NOT NULL,
    method TEXT NOT NULL,
    path_and_query TEXT NOT NULL,
    upstream_url TEXT NOT NULL,
    request_headers TEXT NOT NULL,
    request_body BLOB NOT NULL,
    request_fingerprint TEXT NOT NULL,
    response_status INTEGER NOT NULL,
    response_headers TEXT NOT NULL,
    response_body BLOB NOT NULL,
    is_sse INTEGER NOT NULL,
    sse_chunks TEXT NOT NULL,
    duration_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, step_index)
);

CREATE TABLE blobs (
    sha256 TEXT PRIMARY KEY,
    size_bytes INTEGER NOT NULL,
    data BLOB NOT NULL
);

CREATE TABLE snapshots (
    snapshot_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    created_at_ms INTEGER NOT NULL,
    root_hash TEXT NOT NULL,
    file_count INTEGER NOT NULL,
    total_bytes INTEGER NOT NULL
);

CREATE INDEX snapshots_run_created_at ON snapshots (run_id, created_at_ms);

CREATE TABLE snapshot_entries (
    snapshot_id TEXT NOT NULL REFERENCES snapshots (snapshot_id) ON DELETE CASCADE,
    rel_path TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    unix_mode INTEGER NOT NULL,
    PRIMARY KEY (snapshot_id, rel_path)
);
