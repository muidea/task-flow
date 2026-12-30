-- v2.12.x: Per-finding human decision records on workspace_review_cycles.
ALTER TABLE workspace_review_cycles ADD COLUMN finding_decisions_json TEXT NOT NULL DEFAULT '[]';
