-- Add workspace catalog revision tracking for draft workspace rematching
-- and dispatch audit history for draft rerouting.

ALTER TABLE draft_entries
    ADD COLUMN matched_catalog_rev INTEGER NOT NULL DEFAULT 0;

ALTER TABLE draft_entries
    ADD COLUMN dispatch_history_json TEXT NOT NULL DEFAULT '[]';

ALTER TABLE draft_triage_settings
    ADD COLUMN workspace_catalog_rev INTEGER NOT NULL DEFAULT 1;

UPDATE draft_entries
SET matched_catalog_rev = 1
WHERE status IN ('TRIAGED', 'KEPT')
  AND triage_status = 'DONE'
  AND matched_catalog_rev = 0;
