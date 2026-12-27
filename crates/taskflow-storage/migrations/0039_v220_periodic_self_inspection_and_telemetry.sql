-- TaskFlow v2.20 Rev.2: Append-only turn telemetry events, periodic idle self-inspection,
-- pack origin metadata, diagnostic snapshot cache, and active self-inspection draft dedup.

ALTER TABLE shared_knowledge_packs ADD COLUMN origin_metadata_json TEXT NULL;
ALTER TABLE workspaces ADD COLUMN last_diagnostic_snapshot_json TEXT NULL;

CREATE TABLE IF NOT EXISTS workspace_turn_telemetry_events (
    event_id                 TEXT PRIMARY KEY,
    workspace_id             TEXT NOT NULL,
    task_id                  TEXT NOT NULL,
    item_id                  TEXT NOT NULL,
    session_key              TEXT NOT NULL,
    turn_index               INTEGER NOT NULL DEFAULT 0,
    outcome_status           TEXT NOT NULL, -- COMPLETED | SESSION_IDLE | FAILED | CANCELLED
    error_class              TEXT,
    turn_telemetry_json      TEXT NOT NULL DEFAULT '{}',
    guard_summary_json       TEXT NOT NULL DEFAULT '[]',
    shared_ref_aliases_json  TEXT NOT NULL DEFAULT '[]',
    recorded_at              TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_turn_telemetry_events_ws_recorded
    ON workspace_turn_telemetry_events (workspace_id, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_turn_telemetry_events_recorded
    ON workspace_turn_telemetry_events (recorded_at DESC);

-- Prevent duplicate active self-inspection drafts while allowing reopen after terminal status.
CREATE UNIQUE INDEX IF NOT EXISTS idx_draft_entries_self_inspect_active_dedup
    ON draft_entries (external_ref)
    WHERE source = 'SELF_INSPECTION'
      AND external_ref IS NOT NULL
      AND status NOT IN ('COMPLETED', 'MERGED', 'ARCHIVED');

CREATE TABLE IF NOT EXISTS platform_self_inspection_settings (
    id                                  INTEGER PRIMARY KEY CHECK (id = 1),
    enabled                             INTEGER NOT NULL DEFAULT 1,
    schedule_mode                       TEXT NOT NULL DEFAULT 'DAILY_TIME', -- INTERVAL_HOURS | DAILY_TIME
    interval_hours                      INTEGER NOT NULL DEFAULT 24,
    daily_time_hhmm                     TEXT NOT NULL DEFAULT '03:00',
    timezone_offset_mins                INTEGER NOT NULL DEFAULT 480,
    min_new_turns                       INTEGER NOT NULL DEFAULT 3,
    stage2_mode                         TEXT NOT NULL DEFAULT 'OFF', -- OFF | LLM_API | READONLY_ACP_ON_SELF_WS
    stage2_trigger_min_severity         TEXT NOT NULL DEFAULT 'P1',
    deep_full_review_interval_runs      INTEGER NOT NULL DEFAULT 4,
    self_dev_workspace_id               TEXT,
    stage2_agent_profile                TEXT,
    stage2_llm_endpoint_resource_id     TEXT,
    stage2_model_id                     TEXT,
    stage2_timeout_secs                 INTEGER NOT NULL DEFAULT 300,
    idle_quiet_mins                     INTEGER NOT NULL DEFAULT 15,
    yield_on_user_activity              INTEGER NOT NULL DEFAULT 1,
    auto_action_mode                    TEXT NOT NULL DEFAULT 'SUGGEST_ONLY', -- SUGGEST_ONLY | AUTO_CREATE_DRAFTS_AND_TODOS
    auto_min_severity                   TEXT NOT NULL DEFAULT 'P1',
    auto_min_confidence                 REAL NOT NULL DEFAULT 0.80,
    auto_min_affected_workspaces        INTEGER NOT NULL DEFAULT 2,
    auto_min_occurrences                INTEGER NOT NULL DEFAULT 5,
    auto_min_config_occurrences         INTEGER NOT NULL DEFAULT 3,
    auto_require_stage2_for_code_draft  INTEGER NOT NULL DEFAULT 1,
    auto_max_drafts_per_24h             INTEGER NOT NULL DEFAULT 3,
    auto_max_todos_per_24h              INTEGER NOT NULL DEFAULT 5,
    auto_target_dev_workspace_id        TEXT,
    last_watermark_at                   TEXT,
    pending_stage2_run_id               TEXT,
    export_revisions_snapshot_json      TEXT NOT NULL DEFAULT '{}',
    stage1_runs_since_deep_review       INTEGER NOT NULL DEFAULT 0,
    updated_at                          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS platform_self_inspection_runs (
    run_id                        TEXT PRIMARY KEY,
    trigger_kind                  TEXT NOT NULL, -- SCHEDULED | MANUAL
    status                        TEXT NOT NULL, -- RUNNING_STAGE1 | RUNNING_STAGE2 | COMPLETED | PARTIAL_STAGE1_ONLY | CANCELLED | FAILED
    window_from                   TEXT NOT NULL,
    window_to                     TEXT NOT NULL,
    inspected_workspace_ids_json  TEXT NOT NULL DEFAULT '[]',
    active_turns_count            INTEGER NOT NULL DEFAULT 0,
    stage1_health_score           INTEGER NOT NULL DEFAULT 100,
    stage1_metrics_json           TEXT NOT NULL DEFAULT '{}',
    stage2_mode                   TEXT NOT NULL DEFAULT 'OFF',
    stage2_status                 TEXT NOT NULL DEFAULT 'SKIPPED', -- SKIPPED | RUNNING | COMPLETED | DEFERRED_BUSY | SUPERSEDED | YIELDED_TO_USER_WORK | FAILED
    stage2_job_id                 TEXT,
    stage2_summary_json           TEXT,
    findings_json                 TEXT NOT NULL DEFAULT '[]',
    auto_actions_json             TEXT NOT NULL DEFAULT '[]',
    warnings_json                 TEXT NOT NULL DEFAULT '[]',
    error_message                 TEXT,
    duration_ms                   INTEGER NOT NULL DEFAULT 0,
    created_at                    TEXT NOT NULL,
    updated_at                    TEXT NOT NULL,
    finished_at                   TEXT
);

CREATE INDEX IF NOT EXISTS idx_self_inspection_runs_created
    ON platform_self_inspection_runs (created_at DESC);

CREATE TABLE IF NOT EXISTS platform_self_inspection_finding_states (
    finding_fingerprint      TEXT PRIMARY KEY,
    dimension                TEXT NOT NULL, -- EXEC_RUNTIME | GOVERNANCE | KNOWLEDGE | PLATFORM_CODE
    code                     TEXT NOT NULL,
    status                   TEXT NOT NULL DEFAULT 'OPEN', -- OPEN | ACKNOWLEDGED | SNOOZED | WONT_FIX | DRAFT_CREATED | RESOLVED
    snoozed_until            TEXT,
    note                     TEXT,
    linked_draft_id          TEXT,
    linked_todo_id           TEXT,
    reopened_from_draft_id   TEXT,
    first_seen_run_id        TEXT NOT NULL,
    first_seen_at            TEXT NOT NULL,
    last_seen_run_id         TEXT NOT NULL,
    last_seen_window_to      TEXT,
    consecutive_missed_runs  INTEGER NOT NULL DEFAULT 0,
    occurrence_count         INTEGER NOT NULL DEFAULT 1,
    updated_at               TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_self_inspection_findings_status
    ON platform_self_inspection_finding_states (status, updated_at DESC);
