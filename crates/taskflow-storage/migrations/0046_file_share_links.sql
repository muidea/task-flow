CREATE TABLE IF NOT EXISTS workspace_file_shares (
    share_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    repo_id TEXT,
    file_path TEXT NOT NULL,
    source_mode TEXT NOT NULL DEFAULT 'auto',
    token_hash TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    revoked_at TEXT,
    access_count INTEGER NOT NULL DEFAULT 0,
    last_accessed_at TEXT,
    FOREIGN KEY (workspace_id) REFERENCES workspaces(workspace_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_workspace_file_shares_ws_file
    ON workspace_file_shares(workspace_id, scope, file_path, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_workspace_file_shares_expires
    ON workspace_file_shares(expires_at);
