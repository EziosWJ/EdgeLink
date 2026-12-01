-- EdgeLink single-database schema (storage-forward.md §2).

CREATE TABLE IF NOT EXISTS schema_migrations (
    version     INTEGER PRIMARY KEY,
    name        TEXT NOT NULL,
    applied_at  INTEGER NOT NULL -- Unix ms
);

CREATE TABLE IF NOT EXISTS config_draft (
    id              INTEGER PRIMARY KEY CHECK (id = 1),
    schema_version  INTEGER NOT NULL,
    base_revision   INTEGER NOT NULL,
    payload_json    TEXT NOT NULL,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS config_revisions (
    revision        INTEGER PRIMARY KEY AUTOINCREMENT,
    schema_version  INTEGER NOT NULL,
    payload_json    TEXT NOT NULL,
    comment         TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL,
    created_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS point_history (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms           INTEGER NOT NULL,
    device_id       TEXT NOT NULL,
    point_id        TEXT NOT NULL,
    data_type       TEXT NOT NULL,
    value_num       REAL,
    value_text      TEXT NOT NULL,
    quality         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_history_dev_pt_ts
    ON point_history (device_id, point_id, ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_history_ts
    ON point_history (ts_ms);

CREATE TABLE IF NOT EXISTS fault_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms           INTEGER NOT NULL,
    entity_type     TEXT NOT NULL,
    entity_id       TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    severity        TEXT NOT NULL,
    message         TEXT NOT NULL,
    resolved_at     INTEGER
);

CREATE INDEX IF NOT EXISTS idx_fault_ts ON fault_events (ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_fault_entity ON fault_events (entity_type, entity_id, ts_ms DESC);

CREATE TABLE IF NOT EXISTS control_executions (
    exec_id             TEXT PRIMARY KEY,
    idempotency_key     TEXT UNIQUE,
    source              TEXT NOT NULL,
    device_id           TEXT NOT NULL,
    control_template_id TEXT NOT NULL,
    params_json         TEXT NOT NULL,
    status              TEXT NOT NULL,
    result              TEXT NOT NULL DEFAULT '',
    error_code          TEXT NOT NULL DEFAULT '',
    error_message       TEXT NOT NULL DEFAULT '',
    steps_json          TEXT NOT NULL DEFAULT '[]',
    cleanup_error       TEXT NOT NULL DEFAULT '',
    created_at          INTEGER NOT NULL,
    finished_at         INTEGER
);

CREATE INDEX IF NOT EXISTS idx_ctrl_dev_created ON control_executions (device_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ctrl_created ON control_executions (created_at DESC);

CREATE TABLE IF NOT EXISTS forward_queue (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    target_id       TEXT NOT NULL,
    msg_id          TEXT NOT NULL,
    created_at      INTEGER NOT NULL,
    payload         BLOB NOT NULL,
    payload_bytes   INTEGER NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_retry_at   INTEGER NOT NULL,
    last_error      TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_fwd_target_retry
    ON forward_queue (target_id, next_retry_at, id);
