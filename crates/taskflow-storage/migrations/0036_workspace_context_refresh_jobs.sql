-- v2.18: Persistent async ReadOnly ACP context refresh audit jobs.
CREATE TABLE IF NOT EXISTS workspace_context_refresh_jobs (
    job_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    status TEXT NOT NULL,
    agent_profile TEXT,
    model_id TEXT,
    focus_hint TEXT,
    base_metadata_version INTEGER NOT NULL DEFAULT 0,
    workspace_was_active INTEGER NOT NULL DEFAULT 0,
    phase TEXT NOT NULL DEFAULT 'QUEUED',
    tool_calls_count INTEGER NOT NULL DEFAULT 0,
    recent_steps_json TEXT NOT NULL DEFAULT '[]',
    proposal_json TEXT,
    governance_suggestions_json TEXT NOT NULL DEFAULT '[]',
    warnings_json TEXT NOT NULL DEFAULT '[]',
    error_message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    finished_at TEXT,
    FOREIGN KEY (workspace_id) REFERENCES workspaces(workspace_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_ws_ctx_refresh_jobs_ws_created
    ON workspace_context_refresh_jobs (workspace_id, created_at DESC);
