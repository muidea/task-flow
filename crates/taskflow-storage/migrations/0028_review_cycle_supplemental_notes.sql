-- Persist user-appended supplemental review notes across active/remediate/reverify review stages.
ALTER TABLE workspace_review_cycles ADD COLUMN supplemental_notes_json TEXT NOT NULL DEFAULT '[]';
