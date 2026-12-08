ALTER TABLE draft_entries ADD COLUMN action_items_done_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE draft_entries ADD COLUMN dispatched_mode TEXT;
ALTER TABLE draft_entries ADD COLUMN completed_at TEXT;
ALTER TABLE draft_entries ADD COLUMN completed_by TEXT;
ALTER TABLE draft_entries ADD COLUMN resolution_summary TEXT;
ALTER TABLE draft_entries ADD COLUMN reopen_count INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_draft_entries_dispatched_ws
    ON draft_entries (dispatched_workspace_id, status);
CREATE INDEX IF NOT EXISTS idx_draft_entries_dispatched_item
    ON draft_entries (dispatched_item_id, status);
CREATE INDEX IF NOT EXISTS idx_draft_entries_terminal_cleanup
    ON draft_entries (status, completed_at, updated_at);

CREATE TABLE IF NOT EXISTS draft_cleanup_settings (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    enabled INTEGER NOT NULL DEFAULT 0,
    statuses_json TEXT NOT NULL DEFAULT '["COMPLETED","MERGED","ARCHIVED"]',
    retention_days INTEGER NOT NULL DEFAULT 30,
    preserve_retained_fallback_attachments INTEGER NOT NULL DEFAULT 1,
    last_run_at TEXT,
    last_deleted_count INTEGER NOT NULL DEFAULT 0,
    last_freed_bytes INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO draft_cleanup_settings (singleton_id, enabled, updated_at)
VALUES (1, 0, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'));
