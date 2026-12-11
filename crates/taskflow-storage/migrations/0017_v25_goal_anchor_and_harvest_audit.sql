-- v2.5: Stratified T0-T3 context manifest, metadata hot-sync version, UUID main reclaim isolation,
-- two-stage delivery tracking, structured turn harvest, and cached harvest audit.
ALTER TABLE workspaces ADD COLUMN metadata_version BIGINT NOT NULL DEFAULT 1;
ALTER TABLE workspaces ADD COLUMN context_manifest_json TEXT NULL;
ALTER TABLE workspaces ADD COLUMN last_harvest_audit_json TEXT NULL;
ALTER TABLE workspaces ADD COLUMN last_harvest_audited_at TEXT NULL;

ALTER TABLE draft_entries ADD COLUMN main_review_turn_id TEXT NULL;
ALTER TABLE draft_entries ADD COLUMN delivered_commit_sha TEXT NULL;
ALTER TABLE draft_entries ADD COLUMN delivered_release_tag TEXT NULL;

ALTER TABLE task_items ADD COLUMN turn_harvest_json TEXT NULL;
