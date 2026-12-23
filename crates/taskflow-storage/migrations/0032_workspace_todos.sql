CREATE TABLE IF NOT EXISTS workspace_todos (
    todo_id          TEXT PRIMARY KEY,
    workspace_id     TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    kind             TEXT NOT NULL, -- PLAN_CONFIRM | INFO_SUPPLEMENT | MANUAL_FOLLOWUP
    status           TEXT NOT NULL, -- OPEN | RESOLVED | DISMISSED | SUPERSEDED
    priority         TEXT NOT NULL DEFAULT 'P2',
    title            TEXT NOT NULL,
    summary          TEXT NOT NULL DEFAULT '',
    options_json     TEXT NOT NULL DEFAULT '[]',
    session_key      TEXT NOT NULL DEFAULT 'main',
    task_id          TEXT,
    item_id          TEXT,
    turn_index       INTEGER,
    draft_id         TEXT,
    dedup_key        TEXT NOT NULL,
    created_by       TEXT NOT NULL, -- TURN_HARVEST | ORCHESTRATOR_API | ADMIN_UI
    resolution_kind  TEXT,
    resolution_note  TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    resolved_at      TEXT
);

-- Idempotency: at most one OPEN todo per (workspace_id, session_key, dedup_key).
CREATE UNIQUE INDEX IF NOT EXISTS idx_workspace_todos_open_dedup
    ON workspace_todos(workspace_id, session_key, dedup_key)
    WHERE status = 'OPEN';

-- Hot aggregation and listing index.
CREATE INDEX IF NOT EXISTS idx_workspace_todos_status_ws_updated
    ON workspace_todos(status, workspace_id, updated_at DESC);
