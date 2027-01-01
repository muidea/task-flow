ALTER TABLE draft_entries ADD COLUMN origin_workspace_id TEXT;
ALTER TABLE draft_entries ADD COLUMN origin_meta_json TEXT;
ALTER TABLE draft_entries ADD COLUMN handoff_depth INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_draft_entries_origin_ws_created
    ON draft_entries (origin_workspace_id, created_at DESC)
    WHERE origin_workspace_id IS NOT NULL;

ALTER TABLE draft_triage_settings ADD COLUMN auto_handoff_drafts_enabled INTEGER NOT NULL DEFAULT 1;
