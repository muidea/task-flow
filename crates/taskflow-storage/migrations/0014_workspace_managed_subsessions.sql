CREATE TABLE IF NOT EXISTS workspace_managed_subsessions (
    subsession_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    session_key TEXT NOT NULL,
    parent_session_key TEXT NOT NULL DEFAULT 'main',
    title TEXT NOT NULL,
    goal TEXT NOT NULL,
    context_brief TEXT NOT NULL DEFAULT '',
    context_files_json TEXT NOT NULL DEFAULT '[]',
    task_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    status TEXT NOT NULL,
    review_item_id TEXT,
    review_decision TEXT,
    review_note TEXT,
    rework_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    destroyed_at TEXT,
    FOREIGN KEY (workspace_id) REFERENCES workspaces(workspace_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_managed_subsessions_ws_status
    ON workspace_managed_subsessions (workspace_id, status);

CREATE INDEX IF NOT EXISTS idx_managed_subsessions_ws_sk
    ON workspace_managed_subsessions (workspace_id, session_key);

CREATE INDEX IF NOT EXISTS idx_managed_subsessions_item
    ON workspace_managed_subsessions (item_id);
