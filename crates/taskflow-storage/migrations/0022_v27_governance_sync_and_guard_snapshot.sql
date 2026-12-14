ALTER TABLE workspaces ADD COLUMN node_synced_governance_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspaces ADD COLUMN latest_manual_guard_runs_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE workspaces ADD COLUMN latest_manual_guard_runs_at TEXT;
