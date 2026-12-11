-- v2.5 remediation: per-draft pending DRAFT.md delivery flush flag and optional delivery sync note.
ALTER TABLE draft_entries ADD COLUMN delivery_md_pending INTEGER NOT NULL DEFAULT 0;
ALTER TABLE draft_entries ADD COLUMN delivery_sync_note TEXT NULL;
