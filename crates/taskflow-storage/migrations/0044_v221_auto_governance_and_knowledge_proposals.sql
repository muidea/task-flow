-- v2.21: Auto-governance, Track 2 $DATA contract exports, zero-copy sync state,
-- and unified governance/knowledge proposal tables (strictly additive & backward-compatible).

-- 1. Extend Track 2 workspace_context_exports with declarative $DATA repo exports & snapshot state.
ALTER TABLE workspace_context_exports ADD COLUMN data_repo_exports_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE workspace_context_exports ADD COLUMN data_export_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspace_context_exports ADD COLUMN last_data_content_digest TEXT;
ALTER TABLE workspace_context_exports ADD COLUMN data_export_snapshot_json TEXT NOT NULL DEFAULT '[]';

-- 2. Extend governance profiles and shared knowledge packs with optional auto-attach rules.
ALTER TABLE governance_profiles ADD COLUMN auto_attach_rules_json TEXT;
ALTER TABLE shared_knowledge_packs ADD COLUMN auto_attach_rules_json TEXT;

-- 3. Unified governance & knowledge proposal queue (Phase 3 engine backing store).
CREATE TABLE IF NOT EXISTS governance_knowledge_proposals (
    proposal_id                 TEXT PRIMARY KEY,
    fingerprint                 TEXT NOT NULL,
    kind                        TEXT NOT NULL,
    autonomy_level              TEXT NOT NULL,
    target_kind                 TEXT NOT NULL,
    target_id                   TEXT NOT NULL,
    title                       TEXT NOT NULL,
    summary                     TEXT NOT NULL DEFAULT '',
    diff_json                   TEXT NOT NULL DEFAULT '{}',
    affected_workspace_ids_json TEXT NOT NULL DEFAULT '[]',
    budget_impact_json          TEXT NOT NULL DEFAULT '{}',
    reason_evidence_json        TEXT NOT NULL DEFAULT '{}',
    base_revision               INTEGER NOT NULL DEFAULT 0,
    applied_revision            INTEGER,
    rollback_snapshot_json      TEXT,
    status                      TEXT NOT NULL DEFAULT 'PENDING',
    cooldown_until              TEXT,
    created_at                  TEXT NOT NULL,
    updated_at                  TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_gk_proposals_pending_fp
    ON governance_knowledge_proposals (fingerprint)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_gk_proposals_status_updated
    ON governance_knowledge_proposals (status, updated_at DESC);

-- 4. Per-binding sync health & cold-binding tracking table.
CREATE TABLE IF NOT EXISTS shared_binding_sync_states (
    workspace_id          TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    alias                 TEXT NOT NULL,
    binding_health_status TEXT NOT NULL DEFAULT 'OK',
    materialization_mode  TEXT NOT NULL DEFAULT 'PROJECTED',
    last_sync_error       TEXT,
    zero_hit_streak       INTEGER NOT NULL DEFAULT 0,
    is_cold               INTEGER NOT NULL DEFAULT 0,
    updated_at            TEXT NOT NULL,
    PRIMARY KEY (workspace_id, alias)
);

-- 5. Singleton automation policy settings row (default L2 keeps existing workspace creation untouched).
CREATE TABLE IF NOT EXISTS automation_policy_settings (
    singleton_id                    INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    origin_default_sync_mode        TEXT NOT NULL DEFAULT 'MANUAL',
    auto_bind_autonomy_level        TEXT NOT NULL DEFAULT 'L2_HUMAN_APPROVAL_REQUIRED',
    freshness_barrier_failure_policy TEXT NOT NULL DEFAULT 'WARN_AND_PROCEED',
    per_binding_max_bytes           INTEGER NOT NULL DEFAULT 524288,
    cold_binding_zero_hit_turns     INTEGER NOT NULL DEFAULT 30,
    kind_autonomy_overrides_json    TEXT NOT NULL DEFAULT '{}',
    updated_at                      TEXT NOT NULL DEFAULT '1970-01-01T00:00:00Z'
);

INSERT OR IGNORE INTO automation_policy_settings (singleton_id) VALUES (1);
