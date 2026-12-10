ALTER TABLE draft_entries ADD COLUMN subsession_reclaim_status TEXT;
ALTER TABLE draft_entries ADD COLUMN subsession_reclaimed_at TEXT;
ALTER TABLE draft_entries ADD COLUMN subsession_destroyed_at TEXT;
ALTER TABLE draft_entries ADD COLUMN main_review_item_id TEXT;
ALTER TABLE draft_entries ADD COLUMN main_review_summary TEXT;

CREATE INDEX IF NOT EXISTS idx_draft_entries_subsession_reclaim
    ON draft_entries (dispatched_workspace_id, subsession_reclaim_status)
    WHERE dispatched_workspace_id IS NOT NULL AND subsession_reclaim_status IS NOT NULL;
