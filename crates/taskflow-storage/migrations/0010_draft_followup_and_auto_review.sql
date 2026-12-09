ALTER TABLE draft_entries ADD COLUMN followup_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE draft_entries ADD COLUMN last_review_status TEXT;
ALTER TABLE draft_entries ADD COLUMN last_review_note TEXT;
ALTER TABLE draft_entries ADD COLUMN last_reviewed_at TEXT;

ALTER TABLE draft_triage_settings ADD COLUMN auto_review_enabled INTEGER NOT NULL DEFAULT 0;
ALTER TABLE draft_triage_settings ADD COLUMN auto_review_max_followups INTEGER NOT NULL DEFAULT 1;
