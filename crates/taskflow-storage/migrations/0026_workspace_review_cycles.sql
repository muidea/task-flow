-- v2.12 Automatic Independent Read-Only Review & Controlled Auto-Remediation
ALTER TABLE workspaces ADD COLUMN last_reviewed_commits_json TEXT;
ALTER TABLE workspaces ADD COLUMN auto_review_override_json TEXT;

CREATE TABLE IF NOT EXISTS workspace_review_cycles (
    cycle_id                   TEXT PRIMARY KEY,
    workspace_id               TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    source_kind                TEXT NOT NULL, -- 'CONSOLE_MULTITURN' | 'WORK_TASK'
    source_task_id             TEXT NOT NULL,
    source_item_id             TEXT NOT NULL,
    source_session_key         TEXT NOT NULL,
    source_draft_id            TEXT,
    status                     TEXT NOT NULL, -- PENDING_REVIEW | REVIEWING | PENDING_REMEDIATE | REMEDIATING | REVERIFYING | PASSED | AWAITING_HUMAN | CANCELLED_BY_USER | FAILED
    trigger_tier               TEXT NOT NULL, -- 'TIER1' | 'TIER2'
    trigger_reasons_json       TEXT NOT NULL DEFAULT '[]',
    review_base_commits_json   TEXT NOT NULL DEFAULT '{}',
    review_target_commits_json TEXT NOT NULL DEFAULT '{}',
    dirty_fingerprint_before   TEXT,
    current_review_item_id     TEXT,
    current_review_session_key TEXT,
    current_remediate_item_id  TEXT,
    remediate_round            INTEGER NOT NULL DEFAULT 0,
    max_remediate_rounds       INTEGER NOT NULL DEFAULT 1,
    total_auto_rounds_used     INTEGER NOT NULL DEFAULT 0,
    max_total_auto_rounds      INTEGER NOT NULL DEFAULT 3,
    last_verdict               TEXT,
    last_p0_count              INTEGER NOT NULL DEFAULT 0,
    last_p1_count              INTEGER NOT NULL DEFAULT 0,
    last_p2_count              INTEGER NOT NULL DEFAULT 0,
    findings_json              TEXT NOT NULL DEFAULT '[]',
    escalation_reason          TEXT,
    barrier_released           INTEGER NOT NULL DEFAULT 0,
    expected_epoch             INTEGER NOT NULL DEFAULT 1,
    context_revision           INTEGER NOT NULL DEFAULT 0,
    created_at                 TEXT NOT NULL,
    updated_at                 TEXT NOT NULL,
    finished_at                TEXT
);

-- Single-active barrier constraint per workspace: prevents concurrent reviews or queue cutting.
CREATE UNIQUE INDEX IF NOT EXISTS idx_workspace_review_cycles_single_active
ON workspace_review_cycles(workspace_id)
WHERE status IN ('PENDING_REVIEW', 'REVIEWING', 'PENDING_REMEDIATE', 'REMEDIATING', 'REVERIFYING')
   OR (status = 'AWAITING_HUMAN' AND barrier_released = 0);

CREATE INDEX IF NOT EXISTS idx_workspace_review_cycles_ws_created
ON workspace_review_cycles(workspace_id, created_at DESC);
