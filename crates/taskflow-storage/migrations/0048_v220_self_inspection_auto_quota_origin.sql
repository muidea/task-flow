-- TaskFlow v2.20: Isolate threshold-driven automatic self-inspection drafts/todos from manual UI conversions
-- so manual "转草案 / 转待办" clicks never exhaust 24h automatic rate-limit quotas.
ALTER TABLE draft_entries ADD COLUMN auto_created INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspace_todos ADD COLUMN auto_created INTEGER NOT NULL DEFAULT 0;

UPDATE draft_entries
SET auto_created = 1
WHERE source = 'SELF_INSPECTION'
  AND tags_json LIKE '%"auto-threshold"%';

UPDATE workspace_todos
SET auto_created = 1
WHERE created_by = 'SELF_INSPECTION';
