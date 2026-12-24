-- v2.16 A4: Preserve initial Round-0 review findings counts and per-round metrics history.
ALTER TABLE workspace_review_cycles ADD COLUMN initial_p0_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspace_review_cycles ADD COLUMN initial_p1_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspace_review_cycles ADD COLUMN initial_p2_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspace_review_cycles ADD COLUMN round_metrics_json TEXT NOT NULL DEFAULT '[]';

-- v2.16 A5: Support explicit acknowledgement and cross-task supersession of historical PARTIAL/BLOCKED task_items.
ALTER TABLE task_items ADD COLUMN outcome_acknowledged_at TEXT;
ALTER TABLE task_items ADD COLUMN superseded_by_item_id TEXT;
ALTER TABLE task_items ADD COLUMN outcome_ack_note TEXT;
