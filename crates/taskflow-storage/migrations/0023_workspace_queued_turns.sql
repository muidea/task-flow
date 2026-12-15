CREATE TABLE IF NOT EXISTS workspace_queued_turns (
    queue_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    session_key TEXT NOT NULL,
    agent_profile TEXT NOT NULL,
    permission_mode TEXT NOT NULL,
    prompt TEXT NOT NULL,
    model TEXT,
    thought_level TEXT,
    target_node_id TEXT,
    attachments_json TEXT NOT NULL DEFAULT '[]',
    idempotency_key TEXT,
    urgent INTEGER NOT NULL DEFAULT 0,
    sort_order INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'QUEUED',
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_workspace_queued_turns_ws_order
    ON workspace_queued_turns(workspace_id, status, urgent DESC, sort_order ASC, created_at ASC);

CREATE UNIQUE INDEX IF NOT EXISTS idx_workspace_queued_turns_idem
    ON workspace_queued_turns(workspace_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
