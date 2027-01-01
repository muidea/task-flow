//! Persistent repository for TaskFlow v2.20 Rev.2 periodic idle self-inspection and
//! append-only turn telemetry events.

use crate::{
    drafts_repo::{gen_draft_id, gen_short_id, is_sqlite_unique_violation},
    repo::{TaskFlowRepo, db_err, now_utc_ms_str, parse_utc},
};
use chrono::{Duration, Utc};
use serde_json::{Value, json};
use sqlx::{SqliteConnection, SqlitePool};
use std::collections::{BTreeMap, HashMap, HashSet};
use taskflow_proto::{
    CredentialKind, CredentialSecretPayload, DraftKind, DraftStatus, DraftTriageStatus,
    ListSelfInspectionRunsResponse, MAX_SELF_INSPECTION_RUNS_RETAINED,
    MAX_TELEMETRY_EVENT_RETENTION_DAYS, MAX_TELEMETRY_EVENTS_PER_WORKSPACE,
    SELF_INSPECTION_AUTO_RESOLVE_MISSED_RUNS, SelfInspectionAutoActionMode,
    SelfInspectionClassification, SelfInspectionDimension, SelfInspectionFinding,
    SelfInspectionFindingPatchAction, SelfInspectionFindingStateRecord,
    SelfInspectionFindingStatus, SelfInspectionRunDetail, SelfInspectionRunStatus,
    SelfInspectionRunSummary, SelfInspectionScheduleMode, SelfInspectionSettings,
    SelfInspectionSeverity, SelfInspectionStage2Mode, SelfInspectionStage2Status,
    SelfInspectionTriggerKind, TaskFlowError, TaskFlowResult, TaskItem, TaskItemStatus,
    TaskPriority, TodoCreatedBy, TodoKind, TodoResolutionKind, TurnTelemetry,
    TurnTelemetryEventRecord, TurnTelemetryGuardSummary, UpdateSelfInspectionSettingsRequest,
    WorkspaceDiagnosticSnapshot, truncate_utf8_bytes,
};

const TELEMETRY_EVENT_SELECT: &str = r#"
    SELECT event_id, workspace_id, task_id, item_id, session_key, turn_index,
           outcome_status, error_class, turn_telemetry_json, guard_summary_json,
           shared_ref_aliases_json, recorded_at
    FROM workspace_turn_telemetry_events
"#;

const RUN_SELECT: &str = r#"
    SELECT run_id, trigger_kind, status, window_from, window_to,
           inspected_workspace_ids_json, active_turns_count, stage1_health_score,
           stage1_metrics_json, stage2_mode, stage2_status, stage2_job_id,
           stage2_summary_json, findings_json, auto_actions_json, warnings_json,
           error_message, duration_ms, created_at, updated_at, finished_at
    FROM platform_self_inspection_runs
"#;

const FINDING_STATE_SELECT: &str = r#"
    SELECT finding_fingerprint, dimension, code, status, snoozed_until, note,
           linked_draft_id, linked_todo_id, reopened_from_draft_id,
           first_seen_run_id, first_seen_at, last_seen_run_id,
           last_seen_window_to, consecutive_missed_runs, occurrence_count, updated_at
    FROM platform_self_inspection_finding_states
"#;

#[derive(Debug, sqlx::FromRow)]
struct TurnTelemetryEventRow {
    event_id: String,
    workspace_id: String,
    task_id: String,
    item_id: String,
    session_key: String,
    turn_index: i64,
    outcome_status: String,
    error_class: Option<String>,
    turn_telemetry_json: String,
    guard_summary_json: String,
    shared_ref_aliases_json: String,
    recorded_at: String,
}

impl TurnTelemetryEventRow {
    fn into_record(self) -> TurnTelemetryEventRecord {
        TurnTelemetryEventRecord {
            event_id: self.event_id,
            workspace_id: self.workspace_id,
            task_id: self.task_id,
            item_id: self.item_id,
            session_key: self.session_key,
            turn_index: self.turn_index,
            outcome_status: self.outcome_status,
            error_class: self.error_class,
            telemetry: serde_json::from_str(&self.turn_telemetry_json).unwrap_or_default(),
            guard_summaries: serde_json::from_str(&self.guard_summary_json).unwrap_or_default(),
            shared_ref_aliases: serde_json::from_str(&self.shared_ref_aliases_json)
                .unwrap_or_default(),
            recorded_at: self.recorded_at,
        }
    }
}

#[derive(Debug, sqlx::FromRow)]
struct SettingsRow {
    enabled: i64,
    schedule_mode: String,
    interval_hours: i64,
    daily_time_hhmm: String,
    timezone_offset_mins: i64,
    min_new_turns: i64,
    stage2_mode: String,
    stage2_trigger_min_severity: String,
    deep_full_review_interval_runs: i64,
    self_dev_workspace_id: Option<String>,
    stage2_agent_profile: Option<String>,
    stage2_llm_endpoint_resource_id: Option<String>,
    stage2_model_id: Option<String>,
    stage2_timeout_secs: i64,
    idle_quiet_mins: i64,
    yield_on_user_activity: i64,
    auto_action_mode: String,
    auto_min_severity: String,
    auto_min_confidence: f64,
    auto_min_affected_workspaces: i64,
    auto_min_occurrences: i64,
    auto_min_config_occurrences: i64,
    auto_create_p2_config_todos: i64,
    auto_p2_config_min_occurrences: i64,
    auto_require_stage2_for_code_draft: i64,
    auto_max_drafts_per_24h: i64,
    auto_max_todos_per_24h: i64,
    auto_target_dev_workspace_id: Option<String>,
    last_watermark_at: Option<String>,
    pending_stage2_run_id: Option<String>,
    export_revisions_snapshot_json: String,
    stage1_runs_since_deep_review: i64,
    updated_at: String,
}

impl SettingsRow {
    fn into_model(self) -> SelfInspectionSettings {
        SelfInspectionSettings {
            enabled: self.enabled != 0,
            schedule_mode: SelfInspectionScheduleMode::parse(&self.schedule_mode)
                .unwrap_or_default(),
            interval_hours: self.interval_hours.clamp(1, 168) as u32,
            daily_time_hhmm: self.daily_time_hhmm,
            timezone_offset_mins: self.timezone_offset_mins.clamp(-720, 840) as i32,
            min_new_turns: self.min_new_turns.max(0) as u32,
            stage2_mode: SelfInspectionStage2Mode::parse(&self.stage2_mode).unwrap_or_default(),
            stage2_trigger_min_severity: SelfInspectionSeverity::parse(
                &self.stage2_trigger_min_severity,
            )
            .unwrap_or(SelfInspectionSeverity::P1),
            deep_full_review_interval_runs: self.deep_full_review_interval_runs.clamp(1, 100)
                as u32,
            self_dev_workspace_id: self.self_dev_workspace_id,
            stage2_agent_profile: self.stage2_agent_profile,
            stage2_llm_endpoint_resource_id: self.stage2_llm_endpoint_resource_id,
            stage2_model_id: self.stage2_model_id,
            stage2_timeout_secs: self.stage2_timeout_secs.clamp(30, 1800) as u32,
            idle_quiet_mins: self.idle_quiet_mins.clamp(1, 240) as u32,
            yield_on_user_activity: self.yield_on_user_activity != 0,
            auto_action_mode: SelfInspectionAutoActionMode::parse(&self.auto_action_mode)
                .unwrap_or_default(),
            auto_min_severity: SelfInspectionSeverity::parse(&self.auto_min_severity)
                .filter(|s| s.is_auto_threshold_allowed())
                .unwrap_or(SelfInspectionSeverity::P1),
            auto_min_confidence: self.auto_min_confidence.clamp(0.5, 1.0),
            auto_min_affected_workspaces: self.auto_min_affected_workspaces.clamp(1, 20) as u32,
            auto_min_occurrences: self.auto_min_occurrences.clamp(1, 100) as u32,
            auto_min_config_occurrences: self.auto_min_config_occurrences.clamp(1, 50) as u32,
            auto_create_p2_config_todos: self.auto_create_p2_config_todos != 0,
            auto_p2_config_min_occurrences: self.auto_p2_config_min_occurrences.clamp(1, 50) as u32,
            auto_require_stage2_for_code_draft: self.auto_require_stage2_for_code_draft != 0,
            auto_max_drafts_per_24h: self.auto_max_drafts_per_24h.clamp(0, 20) as u32,
            auto_max_todos_per_24h: self.auto_max_todos_per_24h.clamp(0, 30) as u32,
            auto_target_dev_workspace_id: self.auto_target_dev_workspace_id,
            last_watermark_at: self.last_watermark_at,
            pending_stage2_run_id: self.pending_stage2_run_id,
            export_revisions_snapshot: serde_json::from_str(&self.export_revisions_snapshot_json)
                .unwrap_or_default(),
            stage1_runs_since_deep_review: self.stage1_runs_since_deep_review.max(0) as u32,
            updated_at: self.updated_at,
        }
    }
}

#[derive(Debug, sqlx::FromRow)]
struct RunRow {
    run_id: String,
    trigger_kind: String,
    status: String,
    window_from: String,
    window_to: String,
    inspected_workspace_ids_json: String,
    active_turns_count: i64,
    stage1_health_score: i64,
    stage1_metrics_json: String,
    stage2_mode: String,
    stage2_status: String,
    stage2_job_id: Option<String>,
    stage2_summary_json: Option<String>,
    findings_json: String,
    auto_actions_json: String,
    warnings_json: String,
    error_message: Option<String>,
    duration_ms: i64,
    created_at: String,
    updated_at: String,
    finished_at: Option<String>,
}

impl RunRow {
    fn into_detail(self) -> SelfInspectionRunDetail {
        SelfInspectionRunDetail {
            run_id: self.run_id,
            trigger_kind: SelfInspectionTriggerKind::parse(&self.trigger_kind).unwrap_or_default(),
            status: SelfInspectionRunStatus::parse(&self.status).unwrap_or_default(),
            window_from: self.window_from,
            window_to: self.window_to,
            inspected_workspace_ids: serde_json::from_str(&self.inspected_workspace_ids_json)
                .unwrap_or_default(),
            active_turns_count: self.active_turns_count,
            stage1_health_score: self.stage1_health_score as i32,
            stage1_metrics: serde_json::from_str(&self.stage1_metrics_json)
                .unwrap_or_else(|_| json!({})),
            stage2_mode: SelfInspectionStage2Mode::parse(&self.stage2_mode).unwrap_or_default(),
            stage2_status: SelfInspectionStage2Status::parse(&self.stage2_status)
                .unwrap_or_default(),
            stage2_job_id: self.stage2_job_id,
            stage2_summary: self
                .stage2_summary_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok()),
            findings: serde_json::from_str(&self.findings_json).unwrap_or_default(),
            auto_actions: serde_json::from_str(&self.auto_actions_json).unwrap_or_default(),
            warnings: serde_json::from_str(&self.warnings_json).unwrap_or_default(),
            error_message: self.error_message,
            duration_ms: self.duration_ms,
            created_at: self.created_at,
            updated_at: self.updated_at,
            finished_at: self.finished_at,
            live_progress: None,
        }
    }

    fn into_summary(self) -> SelfInspectionRunSummary {
        let detail = self.into_detail();
        SelfInspectionRunSummary {
            run_id: detail.run_id,
            trigger_kind: detail.trigger_kind,
            status: detail.status,
            window_from: detail.window_from,
            window_to: detail.window_to,
            inspected_workspace_count: detail.inspected_workspace_ids.len(),
            active_turns_count: detail.active_turns_count,
            stage1_health_score: detail.stage1_health_score,
            findings_count: detail.findings.len(),
            stage2_mode: detail.stage2_mode,
            stage2_status: detail.stage2_status,
            duration_ms: detail.duration_ms,
            created_at: detail.created_at,
            finished_at: detail.finished_at,
        }
    }
}

#[derive(Debug, sqlx::FromRow)]
struct FindingStateRow {
    finding_fingerprint: String,
    dimension: String,
    code: String,
    status: String,
    snoozed_until: Option<String>,
    note: Option<String>,
    linked_draft_id: Option<String>,
    linked_todo_id: Option<String>,
    reopened_from_draft_id: Option<String>,
    first_seen_run_id: String,
    first_seen_at: String,
    last_seen_run_id: String,
    last_seen_window_to: Option<String>,
    consecutive_missed_runs: i64,
    occurrence_count: i64,
    updated_at: String,
}

impl FindingStateRow {
    fn into_model(self) -> SelfInspectionFindingStateRecord {
        SelfInspectionFindingStateRecord {
            finding_fingerprint: self.finding_fingerprint,
            dimension: SelfInspectionDimension::parse(&self.dimension)
                .unwrap_or(SelfInspectionDimension::ExecRuntime),
            code: self.code,
            status: SelfInspectionFindingStatus::parse(&self.status).unwrap_or_default(),
            snoozed_until: self.snoozed_until,
            note: self.note,
            linked_draft_id: self.linked_draft_id,
            linked_todo_id: self.linked_todo_id,
            reopened_from_draft_id: self.reopened_from_draft_id,
            first_seen_run_id: self.first_seen_run_id,
            first_seen_at: self.first_seen_at,
            last_seen_run_id: self.last_seen_run_id,
            last_seen_window_to: self.last_seen_window_to,
            consecutive_missed_runs: self.consecutive_missed_runs,
            occurrence_count: self.occurrence_count,
            updated_at: self.updated_at,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SelfInspectionWorkspaceRow {
    pub workspace_id: String,
    pub name: String,
    pub status: String,
    pub assigned_node_id: Option<String>,
    pub head_commit_sha: Option<String>,
    pub context_manifest_json: Option<String>,
    pub last_harvest_audit_json: Option<String>,
    pub last_diagnostic_snapshot: Option<WorkspaceDiagnosticSnapshot>,
    pub process_data_store_json: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionReviewCycleRow {
    pub cycle_id: String,
    pub workspace_id: String,
    pub status: String,
    pub initial_p0_count: i64,
    pub initial_p1_count: i64,
    pub last_p0_count: i64,
    pub last_p1_count: i64,
    pub last_verdict: Option<String>,
    pub remediate_round: i64,
    pub escalation_reason: Option<String>,
    pub findings_json: String,
    pub created_at: String,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionStagnantQueueRow {
    pub queue_id: String,
    pub workspace_id: String,
    pub status: String,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionStagnantSubsessionRow {
    pub subsession_id: String,
    pub workspace_id: String,
    pub status: String,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionGovBindingRow {
    pub binding_id: String,
    pub workspace_id: String,
    pub profile_id: String,
    pub profile_slug: String,
    pub is_builtin: bool,
    pub latest_revision: i64,
    pub version_mode: String,
    pub pinned_revision: Option<i64>,
    pub enabled: bool,
    pub guard_overrides_json: String,
    pub extra_guard_rules_json: String,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionSharedBindingRow {
    pub binding_id: String,
    pub workspace_id: String,
    pub alias: String,
    pub source_kind: String,
    pub source_ref_id: String,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionExportRow {
    pub workspace_id: String,
    pub enabled: bool,
    pub files_export_revision: i64,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionPackRow {
    pub pack_id: String,
    pub slug: String,
    pub name: String,
    pub origin_metadata_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionContextRefreshJobRow {
    pub job_id: String,
    pub workspace_id: String,
    pub status: String,
    pub error_message: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionErrorSample {
    pub workspace_id: String,
    pub item_id: String,
    pub last_error: String,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
pub struct SaveSelfInspectionStage1SnapshotInput {
    pub run_id: String,
    pub inspected_workspace_ids: Vec<String>,
    pub active_turns_count: i64,
    pub stage1_health_score: i32,
    pub stage1_metrics: Value,
    pub findings: Vec<SelfInspectionFinding>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct FinishSelfInspectionRunInput {
    pub run_id: String,
    pub status: SelfInspectionRunStatus,
    pub inspected_workspace_ids: Vec<String>,
    pub active_turns_count: i64,
    pub stage1_health_score: i32,
    pub stage1_metrics: Value,
    pub stage2_mode: SelfInspectionStage2Mode,
    pub stage2_status: SelfInspectionStage2Status,
    pub stage2_job_id: Option<String>,
    pub stage2_summary: Option<Value>,
    pub findings: Vec<SelfInspectionFinding>,
    pub auto_actions: Vec<Value>,
    pub warnings: Vec<String>,
    pub error_message: Option<String>,
    pub duration_ms: i64,
}

#[derive(Debug, Clone)]
pub struct CreateSelfInspectionDraftInput {
    pub finding_fingerprint: String,
    pub workspace_id: String,
    pub title: String,
    pub summary: String,
    pub raw_content: String,
    pub priority: TaskPriority,
    pub kind: DraftKind,
    pub tags: Vec<String>,
    pub extra_finding_fingerprints: Vec<String>,
    pub external_ref_override: Option<String>,
    pub auto_created: bool,
}

#[derive(Debug, Clone)]
pub struct CarriedStage2Assessment {
    pub source_run_id: String,
    pub source_git_head_sha: Option<String>,
    pub classification: SelfInspectionClassification,
    pub confidence: Option<f64>,
    pub evidence_refs: Vec<String>,
    pub stage2_evidence: Value,
}

#[derive(Debug, Clone, Default)]
pub struct ReconcileFindingsOutcome {
    pub resolved_fingerprints: Vec<String>,
    pub cascade_closed_todo_ids: Vec<String>,
    pub reopened_fingerprints: Vec<String>,
}

#[derive(Debug, Default)]
pub struct ReconcileFindingsContext<'a> {
    pub window_from: Option<&'a str>,
    /// Active non-completed workspace IDs in the cluster (`None` = legacy/unspecified).
    pub live_workspace_ids: Option<&'a HashSet<String>>,
    /// Authoritative currently enabled guard rule IDs per workspace (`Some` = compiled_gov_authoritative).
    pub active_guard_rule_ids_by_ws: Option<&'a BTreeMap<String, HashSet<String>>>,
}

fn is_finding_authoritatively_refuted(
    prev_finding: &SelfInspectionFinding,
    live_workspace_ids: Option<&HashSet<String>>,
    active_guard_rule_ids_by_ws: &BTreeMap<String, HashSet<String>>,
) -> bool {
    if prev_finding.affected_workspace_ids.is_empty() {
        return false;
    }
    let threshold = if prev_finding.affected_workspace_ids.len() >= 2 {
        2
    } else {
        1
    };
    let rule_ids: Vec<&str> = match prev_finding.code.as_str() {
        "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED" | "GLOBAL_RULE_CROSS_WS_TIMEOUT_OR_MISSING_TOOL" => {
            match prev_finding
                .evidence
                .get("rule_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(r) => vec![r],
                None => return false,
            }
        }
        "PLATFORM_BUILTIN_PROFILE_MISMATCH_PATTERN" => {
            let mut ids = Vec::new();
            if let Some(single) = prev_finding
                .evidence
                .get("rule_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                ids.push(single);
            }
            for key in ["rule_ids", "builtin_rules"] {
                if let Some(arr) = prev_finding
                    .evidence
                    .get(key)
                    .and_then(serde_json::Value::as_array)
                {
                    for item in arr {
                        if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty())
                            && !ids.contains(&s)
                        {
                            ids.push(s);
                        }
                    }
                }
            }
            if ids.is_empty() {
                return false;
            }
            ids
        }
        _ => return false,
    };

    let active_bound_count = prev_finding
        .affected_workspace_ids
        .iter()
        .filter(|ws_id| {
            live_workspace_ids.is_none_or(|live| live.contains(ws_id.as_str()))
                && active_guard_rule_ids_by_ws
                    .get(ws_id.as_str())
                    .is_some_and(|rules| rule_ids.iter().any(|rid| rules.contains(*rid)))
        })
        .count();
    active_bound_count < threshold
}

#[derive(Debug, Clone)]
pub struct NodeIdleActivitySnapshot {
    pub active_workspaces: i64,
    pub active_items: i64,
    pub active_review_cycles: i64,
    pub active_refresh_jobs: i64,
    pub active_update_jobs: i64,
    pub latest_telemetry_at: Option<String>,
}

fn extract_missing_tool_tag(output: &str) -> Option<String> {
    if let Some(pos) = output.find("[MISSING_TOOL:") {
        let rest = &output[pos + "[MISSING_TOOL:".len()..];
        let end = rest.find(']').unwrap_or(rest.len()).min(64);
        let tag = rest[..end].trim();
        if !tag.is_empty() {
            return Some(tag.to_string());
        }
    }
    if output.contains("[PREFLIGHT_MISSING_DEPENDENCY]") {
        return Some("preflight_missing_dependency".to_string());
    }
    None
}

fn normalize_error_class(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let first_line = trimmed.lines().next().unwrap_or(trimmed).trim();
    let mut out = String::with_capacity(first_line.len().min(160));
    for tok in first_line.split_whitespace() {
        if tok.starts_with("WS-") || tok.starts_with("TSK-") || tok.starts_with("ITM-") {
            out.push_str("<id>");
        } else if tok.len() >= 32 && tok.bytes().all(|b| b.is_ascii_hexdigit()) {
            out.push_str("<sha>");
        } else if tok.contains('/') || tok.contains('\\') {
            out.push_str("<path>");
        } else if let Some((host, port)) = tok.rsplit_once(':')
            && !host.is_empty()
            && !port.is_empty()
            && port.bytes().all(|b| b.is_ascii_digit())
        {
            out.push_str(host);
            out.push_str(":<port>");
        } else {
            out.push_str(tok);
        }
        out.push(' ');
        if out.len() >= 160 {
            break;
        }
    }
    let cleaned = truncate_utf8_bytes(out.trim(), 160);
    (!cleaned.is_empty()).then_some(cleaned)
}

fn extract_shared_ref_aliases(
    sanitized_outcome: Option<&Value>,
    turn_harvest_json: Option<&str>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut push_alias = |raw: &str| {
        let a = raw.trim();
        if !a.is_empty() && a.len() <= 64 && seen.insert(a.to_ascii_lowercase()) {
            out.push(a.to_string());
        }
    };
    if let Some(arr) = sanitized_outcome
        .and_then(|v| v.get("shared_ref_aliases"))
        .and_then(|v| v.as_array())
    {
        for item in arr {
            if let Some(s) = item.as_str() {
                push_alias(s);
            }
        }
    }
    if let Some(raw_harvest) = turn_harvest_json {
        let mut idx = 0usize;
        while let Some(pos) = raw_harvest[idx..].find("[Shared Ref:") {
            let start = idx + pos + "[Shared Ref:".len();
            if let Some(end_rel) = raw_harvest[start..].find(']') {
                push_alias(&raw_harvest[start..start + end_rel]);
                idx = start + end_rel + 1;
            } else {
                break;
            }
        }
    }
    out.truncate(32);
    out
}

fn validate_hhmm(raw: &str) -> TaskFlowResult<String> {
    let t = raw.trim();
    let parts: Vec<&str> = t.split(':').collect();
    if parts.len() != 2 || parts[0].len() != 2 || parts[1].len() != 2 {
        return Err(TaskFlowError::InvalidRequest(
            "daily_time_hhmm must be in HH:MM format".into(),
        ));
    }
    let hh: u32 = parts[0]
        .parse()
        .map_err(|_| TaskFlowError::InvalidRequest("invalid hour in daily_time_hhmm".into()))?;
    let mm: u32 = parts[1]
        .parse()
        .map_err(|_| TaskFlowError::InvalidRequest("invalid minute in daily_time_hhmm".into()))?;
    if hh >= 24 || mm >= 60 {
        return Err(TaskFlowError::InvalidRequest(
            "daily_time_hhmm must be within 00:00..=23:59".into(),
        ));
    }
    Ok(format!("{hh:02}:{mm:02}"))
}

async fn ensure_settings_row_tx(conn: &mut SqliteConnection) -> TaskFlowResult<SettingsRow> {
    let existing: Option<SettingsRow> = sqlx::query_as(
        r#"
        SELECT enabled, schedule_mode, interval_hours, daily_time_hhmm, timezone_offset_mins,
               min_new_turns, stage2_mode, stage2_trigger_min_severity, deep_full_review_interval_runs,
               self_dev_workspace_id, stage2_agent_profile, stage2_llm_endpoint_resource_id,
               stage2_model_id, stage2_timeout_secs, idle_quiet_mins, yield_on_user_activity,
               auto_action_mode, auto_min_severity, auto_min_confidence,
               auto_min_affected_workspaces, auto_min_occurrences, auto_min_config_occurrences,
               auto_create_p2_config_todos, auto_p2_config_min_occurrences,
               auto_require_stage2_for_code_draft, auto_max_drafts_per_24h, auto_max_todos_per_24h,
               auto_target_dev_workspace_id, last_watermark_at, pending_stage2_run_id,
               export_revisions_snapshot_json, stage1_runs_since_deep_review, updated_at
        FROM platform_self_inspection_settings
        WHERE id = 1
        "#,
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if let Some(row) = existing {
        return Ok(row);
    }
    let now = now_utc_ms_str();
    sqlx::query(
        r#"
        INSERT OR IGNORE INTO platform_self_inspection_settings (id, updated_at)
        VALUES (1, ?)
        "#,
    )
    .bind(&now)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    sqlx::query_as(
        r#"
        SELECT enabled, schedule_mode, interval_hours, daily_time_hhmm, timezone_offset_mins,
               min_new_turns, stage2_mode, stage2_trigger_min_severity, deep_full_review_interval_runs,
               self_dev_workspace_id, stage2_agent_profile, stage2_llm_endpoint_resource_id,
               stage2_model_id, stage2_timeout_secs, idle_quiet_mins, yield_on_user_activity,
               auto_action_mode, auto_min_severity, auto_min_confidence,
               auto_min_affected_workspaces, auto_min_occurrences, auto_min_config_occurrences,
               auto_create_p2_config_todos, auto_p2_config_min_occurrences,
               auto_require_stage2_for_code_draft, auto_max_drafts_per_24h, auto_max_todos_per_24h,
               auto_target_dev_workspace_id, last_watermark_at, pending_stage2_run_id,
               export_revisions_snapshot_json, stage1_runs_since_deep_review, updated_at
        FROM platform_self_inspection_settings
        WHERE id = 1
        "#,
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)
}

async fn validate_optional_workspace_exists(
    conn: &mut SqliteConnection,
    ws_id: Option<&str>,
    field_name: &str,
) -> TaskFlowResult<Option<String>> {
    let Some(raw) = ws_id else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let exists: Option<(String,)> =
        sqlx::query_as("SELECT workspace_id FROM workspaces WHERE workspace_id = ?")
            .bind(trimmed)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    if exists.is_none() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_name} '{trimmed}' does not exist"
        )));
    }
    Ok(Some(trimmed.to_string()))
}

async fn prune_telemetry_events_for_workspace_tx(
    conn: &mut SqliteConnection,
    workspace_id: &str,
) -> TaskFlowResult<()> {
    let cutoff = (Utc::now() - Duration::days(MAX_TELEMETRY_EVENT_RETENTION_DAYS))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    sqlx::query(
        r#"
        DELETE FROM workspace_turn_telemetry_events
        WHERE workspace_id = ? AND recorded_at < ?
        "#,
    )
    .bind(workspace_id)
    .bind(&cutoff)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    sqlx::query(
        r#"
        DELETE FROM workspace_turn_telemetry_events
        WHERE workspace_id = ?
          AND event_id NOT IN (
              SELECT event_id FROM workspace_turn_telemetry_events
              WHERE workspace_id = ?
              ORDER BY recorded_at DESC, rowid DESC
              LIMIT ?
          )
        "#,
    )
    .bind(workspace_id)
    .bind(workspace_id)
    .bind(MAX_TELEMETRY_EVENTS_PER_WORKSPACE as i64)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

impl TaskFlowRepo {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn append_turn_telemetry_event_tx(
        conn: &mut SqliteConnection,
        workspace_id: &str,
        cur_item: &TaskItem,
        next_status: TaskItemStatus,
        sanitized_outcome: Option<&Value>,
        turn_harvest_json: Option<&str>,
        active_item_cursor: &Value,
        item_error: Option<&str>,
        guard_runs: &[taskflow_proto::GuardRunEvidence],
        turn_telemetry: Option<&TurnTelemetry>,
    ) -> TaskFlowResult<bool> {
        let outcome_status = if sanitized_outcome
            .and_then(|v| v.get("status"))
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.eq_ignore_ascii_case("cancelled"))
        {
            "CANCELLED"
        } else {
            next_status.as_str()
        };
        let session_key = cur_item
            .driver_config
            .as_ref()
            .and_then(|v| v.get("session_key"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("main");
        let turn_index = active_item_cursor
            .get("turn_count")
            .and_then(|v| v.as_i64())
            .or_else(|| {
                sanitized_outcome
                    .and_then(|v| v.get("turn_count"))
                    .and_then(|v| v.as_i64())
            })
            .unwrap_or(0);
        let error_class = if outcome_status == "FAILED" {
            item_error
                .or_else(|| {
                    sanitized_outcome
                        .and_then(|v| v.get("error"))
                        .and_then(|v| v.as_str())
                })
                .and_then(normalize_error_class)
        } else {
            None
        };
        let mut telemetry: TurnTelemetry = turn_telemetry.cloned().unwrap_or_default();
        if telemetry.guard_wall_ms == 0
            && let Some(gw) = sanitized_outcome
                .and_then(|v| v.get("guard_batch_wall_ms"))
                .and_then(|v| v.as_u64())
        {
            telemetry.guard_wall_ms = gw;
        }
        telemetry.normalize_and_truncate();
        let telemetry_json = serde_json::to_string(&telemetry).unwrap_or_else(|_| "{}".to_string());
        let guard_summaries: Vec<TurnTelemetryGuardSummary> = guard_runs
            .iter()
            .map(|g| TurnTelemetryGuardSummary {
                rule_id: g.rule_id.clone(),
                rule_fingerprint: g.rule_fingerprint.clone(),
                status: g.status.as_str().to_string(),
                duration_ms: g.duration_ms,
                missing_tool: extract_missing_tool_tag(&g.output_tail_redacted),
                skip_reason: if g.status == taskflow_proto::GuardRunStatus::SkippedNoMatch {
                    g.skip_reason.or_else(|| {
                        taskflow_proto::GuardSkipReason::infer_from_output_tail(
                            &g.output_tail_redacted,
                        )
                    })
                } else {
                    None
                },
            })
            .collect();
        let guard_summary_json =
            serde_json::to_string(&guard_summaries).unwrap_or_else(|_| "[]".to_string());
        let aliases = extract_shared_ref_aliases(sanitized_outcome, turn_harvest_json);
        let shared_ref_aliases_json =
            serde_json::to_string(&aliases).unwrap_or_else(|_| "[]".to_string());
        let event_id = gen_short_id("TTE");
        let recorded_at = now_utc_ms_str();
        sqlx::query(
            r#"
            INSERT INTO workspace_turn_telemetry_events (
                event_id, workspace_id, task_id, item_id, session_key, turn_index,
                outcome_status, error_class, turn_telemetry_json, guard_summary_json,
                shared_ref_aliases_json, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&event_id)
        .bind(workspace_id)
        .bind(&cur_item.task_id)
        .bind(&cur_item.item_id)
        .bind(session_key)
        .bind(turn_index)
        .bind(outcome_status)
        .bind(&error_class)
        .bind(&telemetry_json)
        .bind(&guard_summary_json)
        .bind(&shared_ref_aliases_json)
        .bind(&recorded_at)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        let is_review_item = cur_item
            .driver_config
            .as_ref()
            .and_then(|v| v.get("session_key"))
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.trim().to_ascii_lowercase().starts_with("review-"));
        let is_lifecycle_close = turn_harvest_json.is_none()
            && sanitized_outcome
                .and_then(|v| v.get("status"))
                .and_then(Value::as_str)
                .is_some_and(|st| {
                    matches!(
                        st,
                        "closed_session"
                            | "completed_session"
                            | "destroyed_session"
                            | "reclaimed_session"
                    )
                });
        let effective_turn = (outcome_status == "COMPLETED"
            || (next_status == TaskItemStatus::SessionIdle && cur_item.is_multiturn_acp()))
            && !is_review_item
            && !is_lifecycle_close;
        let cold_flipped = if effective_turn {
            TaskFlowRepo::record_shared_binding_turn_hits_tx(conn, workspace_id, &aliases).await?
        } else {
            false
        };
        prune_telemetry_events_for_workspace_tx(conn, workspace_id).await?;
        Ok(cold_flipped)
    }

    pub async fn get_or_init_self_inspection_settings(
        &self,
    ) -> TaskFlowResult<SelfInspectionSettings> {
        let mut tx = self.begin_write().await?;
        let row = ensure_settings_row_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(row.into_model())
    }

    pub async fn update_self_inspection_settings(
        &self,
        req: UpdateSelfInspectionSettingsRequest,
    ) -> TaskFlowResult<SelfInspectionSettings> {
        let mut tx = self.begin_write().await?;
        let mut cur = ensure_settings_row_tx(&mut tx).await?.into_model();

        if let Some(v) = req.enabled {
            cur.enabled = v;
        }
        if let Some(v) = req.schedule_mode {
            cur.schedule_mode = v;
        }
        if let Some(v) = req.interval_hours {
            if !(1..=168).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "interval_hours must be within 1..=168".into(),
                ));
            }
            cur.interval_hours = v;
        }
        if let Some(ref v) = req.daily_time_hhmm {
            cur.daily_time_hhmm = validate_hhmm(v)?;
        }
        if let Some(v) = req.timezone_offset_mins {
            if !(-720..=840).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "timezone_offset_mins must be within -720..=840".into(),
                ));
            }
            cur.timezone_offset_mins = v;
        }
        if let Some(v) = req.min_new_turns {
            if v > 500 {
                return Err(TaskFlowError::InvalidRequest(
                    "min_new_turns must be within 0..=500".into(),
                ));
            }
            cur.min_new_turns = v;
        }
        if let Some(v) = req.stage2_mode {
            cur.stage2_mode = v;
        }
        if let Some(v) = req.stage2_trigger_min_severity {
            cur.stage2_trigger_min_severity = v;
        }
        if let Some(v) = req.deep_full_review_interval_runs {
            if !(1..=100).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "deep_full_review_interval_runs must be within 1..=100".into(),
                ));
            }
            cur.deep_full_review_interval_runs = v;
        }
        if req.self_dev_workspace_id.is_some() {
            cur.self_dev_workspace_id = validate_optional_workspace_exists(
                &mut tx,
                req.self_dev_workspace_id.as_deref(),
                "self_dev_workspace_id",
            )
            .await?;
        }
        if let Some(ref v) = req.stage2_agent_profile {
            let t = v.trim();
            cur.stage2_agent_profile = (!t.is_empty()).then(|| truncate_utf8_bytes(t, 128));
        }
        if let Some(ref v) = req.stage2_llm_endpoint_resource_id {
            let t = v.trim();
            cur.stage2_llm_endpoint_resource_id =
                (!t.is_empty()).then(|| truncate_utf8_bytes(t, 128));
        }
        if let Some(ref v) = req.stage2_model_id {
            let t = v.trim();
            cur.stage2_model_id = (!t.is_empty()).then(|| truncate_utf8_bytes(t, 160));
        }
        if let Some(v) = req.stage2_timeout_secs {
            if !(30..=1800).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "stage2_timeout_secs must be within 30..=1800".into(),
                ));
            }
            cur.stage2_timeout_secs = v;
        }
        if let Some(v) = req.idle_quiet_mins {
            if !(1..=240).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "idle_quiet_mins must be within 1..=240".into(),
                ));
            }
            cur.idle_quiet_mins = v;
        }
        if let Some(v) = req.yield_on_user_activity {
            cur.yield_on_user_activity = v;
        }
        if let Some(v) = req.auto_action_mode {
            cur.auto_action_mode = v;
        }
        if let Some(v) = req.auto_min_severity {
            if !v.is_auto_threshold_allowed() {
                return Err(TaskFlowError::InvalidRequest(
                    "auto_min_severity must be P0 or P1".into(),
                ));
            }
            cur.auto_min_severity = v;
        }
        if let Some(v) = req.auto_min_confidence {
            if !v.is_finite() || !(0.50..=1.00).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "auto_min_confidence must be within 0.50..=1.00".into(),
                ));
            }
            cur.auto_min_confidence = v;
        }
        if let Some(v) = req.auto_min_affected_workspaces {
            if !(1..=20).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "auto_min_affected_workspaces must be within 1..=20".into(),
                ));
            }
            cur.auto_min_affected_workspaces = v;
        }
        if let Some(v) = req.auto_min_occurrences {
            if !(1..=100).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "auto_min_occurrences must be within 1..=100".into(),
                ));
            }
            cur.auto_min_occurrences = v;
        }
        if let Some(v) = req.auto_min_config_occurrences {
            if !(1..=50).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "auto_min_config_occurrences must be within 1..=50".into(),
                ));
            }
            cur.auto_min_config_occurrences = v;
        }
        if let Some(v) = req.auto_create_p2_config_todos {
            cur.auto_create_p2_config_todos = v;
        }
        if let Some(v) = req.auto_p2_config_min_occurrences {
            if !(1..=50).contains(&v) {
                return Err(TaskFlowError::InvalidRequest(
                    "auto_p2_config_min_occurrences must be within 1..=50".into(),
                ));
            }
            cur.auto_p2_config_min_occurrences = v;
        }
        if let Some(v) = req.auto_require_stage2_for_code_draft {
            cur.auto_require_stage2_for_code_draft = v;
        }
        if let Some(v) = req.auto_max_drafts_per_24h {
            if v > 20 {
                return Err(TaskFlowError::InvalidRequest(
                    "auto_max_drafts_per_24h must be within 0..=20".into(),
                ));
            }
            cur.auto_max_drafts_per_24h = v;
        }
        if let Some(v) = req.auto_max_todos_per_24h {
            if v > 30 {
                return Err(TaskFlowError::InvalidRequest(
                    "auto_max_todos_per_24h must be within 0..=30".into(),
                ));
            }
            cur.auto_max_todos_per_24h = v;
        }
        if req.auto_target_dev_workspace_id.is_some() {
            cur.auto_target_dev_workspace_id = validate_optional_workspace_exists(
                &mut tx,
                req.auto_target_dev_workspace_id.as_deref(),
                "auto_target_dev_workspace_id",
            )
            .await?;
        }

        let now = now_utc_ms_str();
        cur.updated_at = now.clone();
        sqlx::query(
            r#"
            UPDATE platform_self_inspection_settings
            SET enabled = ?,
                schedule_mode = ?,
                interval_hours = ?,
                daily_time_hhmm = ?,
                timezone_offset_mins = ?,
                min_new_turns = ?,
                stage2_mode = ?,
                stage2_trigger_min_severity = ?,
                deep_full_review_interval_runs = ?,
                self_dev_workspace_id = ?,
                stage2_agent_profile = ?,
                stage2_llm_endpoint_resource_id = ?,
                stage2_model_id = ?,
                stage2_timeout_secs = ?,
                idle_quiet_mins = ?,
                yield_on_user_activity = ?,
                auto_action_mode = ?,
                auto_min_severity = ?,
                auto_min_confidence = ?,
                auto_min_affected_workspaces = ?,
                auto_min_occurrences = ?,
                auto_min_config_occurrences = ?,
                auto_create_p2_config_todos = ?,
                auto_p2_config_min_occurrences = ?,
                auto_require_stage2_for_code_draft = ?,
                auto_max_drafts_per_24h = ?,
                auto_max_todos_per_24h = ?,
                auto_target_dev_workspace_id = ?,
                updated_at = ?
            WHERE id = 1
            "#,
        )
        .bind(cur.enabled as i64)
        .bind(cur.schedule_mode.as_str())
        .bind(cur.interval_hours as i64)
        .bind(&cur.daily_time_hhmm)
        .bind(cur.timezone_offset_mins as i64)
        .bind(cur.min_new_turns as i64)
        .bind(cur.stage2_mode.as_str())
        .bind(cur.stage2_trigger_min_severity.as_str())
        .bind(cur.deep_full_review_interval_runs as i64)
        .bind(&cur.self_dev_workspace_id)
        .bind(&cur.stage2_agent_profile)
        .bind(&cur.stage2_llm_endpoint_resource_id)
        .bind(&cur.stage2_model_id)
        .bind(cur.stage2_timeout_secs as i64)
        .bind(cur.idle_quiet_mins as i64)
        .bind(cur.yield_on_user_activity as i64)
        .bind(cur.auto_action_mode.as_str())
        .bind(cur.auto_min_severity.as_str())
        .bind(cur.auto_min_confidence)
        .bind(cur.auto_min_affected_workspaces as i64)
        .bind(cur.auto_min_occurrences as i64)
        .bind(cur.auto_min_config_occurrences as i64)
        .bind(cur.auto_create_p2_config_todos as i64)
        .bind(cur.auto_p2_config_min_occurrences as i64)
        .bind(cur.auto_require_stage2_for_code_draft as i64)
        .bind(cur.auto_max_drafts_per_24h as i64)
        .bind(cur.auto_max_todos_per_24h as i64)
        .bind(&cur.auto_target_dev_workspace_id)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(cur)
    }

    pub async fn advance_self_inspection_watermark_and_snapshot(
        &self,
        watermark_at: &str,
        export_revisions: &BTreeMap<String, i64>,
        increment_runs_since_deep: bool,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let _ = ensure_settings_row_tx(&mut tx).await?;
        let snap_json = serde_json::to_string(export_revisions).unwrap_or_else(|_| "{}".into());
        let now = now_utc_ms_str();
        sqlx::query(
            r#"
            UPDATE platform_self_inspection_settings
            SET last_watermark_at = ?,
                export_revisions_snapshot_json = ?,
                stage1_runs_since_deep_review = CASE WHEN ? THEN stage1_runs_since_deep_review + 1 ELSE stage1_runs_since_deep_review END,
                updated_at = ?
            WHERE id = 1
            "#,
        )
        .bind(watermark_at)
        .bind(&snap_json)
        .bind(increment_runs_since_deep)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn set_pending_stage2_run_id(&self, run_id: Option<&str>) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let _ = ensure_settings_row_tx(&mut tx).await?;
        let now = now_utc_ms_str();
        sqlx::query(
            "UPDATE platform_self_inspection_settings SET pending_stage2_run_id = ?, updated_at = ? WHERE id = 1",
        )
        .bind(run_id)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn list_turn_telemetry_events_in_window(
        &self,
        window_from: &str,
        window_to: &str,
    ) -> TaskFlowResult<Vec<TurnTelemetryEventRecord>> {
        let rows: Vec<TurnTelemetryEventRow> = sqlx::query_as(&format!(
            "{TELEMETRY_EVENT_SELECT} WHERE recorded_at >= ? AND recorded_at <= ? ORDER BY recorded_at ASC"
        ))
        .bind(window_from)
        .bind(window_to)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(TurnTelemetryEventRow::into_record)
            .collect())
    }

    pub async fn list_turn_telemetry_events_for_workspace(
        &self,
        workspace_id: &str,
        limit: i64,
    ) -> TaskFlowResult<Vec<TurnTelemetryEventRecord>> {
        let rows: Vec<TurnTelemetryEventRow> = sqlx::query_as(&format!(
            "{TELEMETRY_EVENT_SELECT} WHERE workspace_id = ? ORDER BY recorded_at DESC LIMIT ?"
        ))
        .bind(workspace_id)
        .bind(limit.clamp(1, MAX_TELEMETRY_EVENTS_PER_WORKSPACE as i64))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(TurnTelemetryEventRow::into_record)
            .collect())
    }

    pub async fn latest_node_turn_telemetry_at(
        &self,
        node_id: &str,
    ) -> TaskFlowResult<Option<String>> {
        let row: Option<(Option<String>,)> = sqlx::query_as(
            r#"
            SELECT MAX(e.recorded_at)
            FROM workspace_turn_telemetry_events e
            INNER JOIN workspaces w ON w.workspace_id = e.workspace_id
            WHERE w.assigned_node_id = ?
            "#,
        )
        .bind(node_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.and_then(|(ts,)| ts))
    }

    pub async fn count_recent_self_inspection_drafts_within_mins(
        &self,
        window_mins: i64,
    ) -> TaskFlowResult<i64> {
        let cutoff = (Utc::now() - Duration::minutes(window_mins.max(1)))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM draft_entries WHERE source = 'SELF_INSPECTION' AND auto_created = 1 AND created_at >= ?",
        )
        .bind(&cutoff)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)
    }

    pub async fn count_recent_self_inspection_drafts_24h(&self) -> TaskFlowResult<i64> {
        self.count_recent_self_inspection_drafts_within_mins(24 * 60)
            .await
    }

    pub async fn count_recent_self_inspection_todos_within_mins(
        &self,
        window_mins: i64,
    ) -> TaskFlowResult<i64> {
        let cutoff = (Utc::now() - Duration::minutes(window_mins.max(1)))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM workspace_todos WHERE created_by = 'SELF_INSPECTION' AND auto_created = 1 AND created_at >= ?",
        )
        .bind(&cutoff)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)
    }

    pub async fn count_recent_self_inspection_todos_24h(&self) -> TaskFlowResult<i64> {
        self.count_recent_self_inspection_todos_within_mins(24 * 60)
            .await
    }

    pub async fn create_self_inspection_run(
        &self,
        trigger_kind: SelfInspectionTriggerKind,
        window_from: &str,
        window_to: &str,
        stage2_mode: SelfInspectionStage2Mode,
    ) -> TaskFlowResult<SelfInspectionRunDetail> {
        let run_id = gen_short_id("SIR");
        let now = now_utc_ms_str();
        sqlx::query(
            r#"
            INSERT INTO platform_self_inspection_runs (
                run_id, trigger_kind, status, window_from, window_to, stage2_mode, stage2_status,
                created_at, updated_at
            ) VALUES (?, ?, 'RUNNING_STAGE1', ?, ?, ?, 'SKIPPED', ?, ?)
            "#,
        )
        .bind(&run_id)
        .bind(trigger_kind.as_str())
        .bind(window_from)
        .bind(window_to)
        .bind(stage2_mode.as_str())
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        self.get_self_inspection_run(&run_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("created self-inspection run vanished".into()))
    }

    pub async fn finish_self_inspection_run(
        &self,
        input: FinishSelfInspectionRunInput,
    ) -> TaskFlowResult<SelfInspectionRunDetail> {
        self.finish_self_inspection_run_inner(input, false).await
    }

    pub async fn finish_self_inspection_run_registering_pending_stage2(
        &self,
        input: FinishSelfInspectionRunInput,
    ) -> TaskFlowResult<SelfInspectionRunDetail> {
        self.finish_self_inspection_run_inner(input, true).await
    }

    async fn finish_self_inspection_run_inner(
        &self,
        input: FinishSelfInspectionRunInput,
        register_pending_stage2: bool,
    ) -> TaskFlowResult<SelfInspectionRunDetail> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_ms_str();
        let ws_json =
            serde_json::to_string(&input.inspected_workspace_ids).unwrap_or_else(|_| "[]".into());
        let metrics_json =
            serde_json::to_string(&input.stage1_metrics).unwrap_or_else(|_| "{}".into());
        let summary_json = input
            .stage2_summary
            .as_ref()
            .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "{}".into()));
        let findings_json = serde_json::to_string(&input.findings).unwrap_or_else(|_| "[]".into());
        let auto_actions_json =
            serde_json::to_string(&input.auto_actions).unwrap_or_else(|_| "[]".into());
        let warnings_json = serde_json::to_string(&input.warnings).unwrap_or_else(|_| "[]".into());
        let finished_at = input.status.is_terminal().then(|| now.clone());
        let normalized_stage2_status = if input.status == SelfInspectionRunStatus::Cancelled
            && matches!(
                input.stage2_status,
                SelfInspectionStage2Status::Running | SelfInspectionStage2Status::DeferredBusy
            ) {
            SelfInspectionStage2Status::Skipped
        } else if input.status.is_terminal()
            && input.stage2_status == SelfInspectionStage2Status::Running
        {
            if input.status == SelfInspectionRunStatus::Failed {
                SelfInspectionStage2Status::Failed
            } else {
                SelfInspectionStage2Status::Skipped
            }
        } else {
            input.stage2_status
        };
        let update_res = sqlx::query(
            r#"
            UPDATE platform_self_inspection_runs
            SET status = ?,
                inspected_workspace_ids_json = ?,
                active_turns_count = ?,
                stage1_health_score = ?,
                stage1_metrics_json = ?,
                stage2_mode = ?,
                stage2_status = ?,
                stage2_job_id = ?,
                stage2_summary_json = ?,
                findings_json = ?,
                auto_actions_json = ?,
                warnings_json = ?,
                error_message = ?,
                duration_ms = ?,
                updated_at = ?,
                finished_at = ?
            WHERE run_id = ?
              AND status IN ('RUNNING_STAGE1', 'RUNNING_STAGE2')
            "#,
        )
        .bind(input.status.as_str())
        .bind(&ws_json)
        .bind(input.active_turns_count)
        .bind(input.stage1_health_score as i64)
        .bind(&metrics_json)
        .bind(input.stage2_mode.as_str())
        .bind(normalized_stage2_status.as_str())
        .bind(&input.stage2_job_id)
        .bind(&summary_json)
        .bind(&findings_json)
        .bind(&auto_actions_json)
        .bind(&warnings_json)
        .bind(&input.error_message)
        .bind(input.duration_ms)
        .bind(&now)
        .bind(&finished_at)
        .bind(&input.run_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        if update_res.rows_affected() > 0 {
            if register_pending_stage2
                && input.status == SelfInspectionRunStatus::PartialStage1Only
                && normalized_stage2_status == SelfInspectionStage2Status::DeferredBusy
            {
                let _ = ensure_settings_row_tx(&mut tx).await?;
                let prev_pending: Option<(Option<String>,)> = sqlx::query_as(
                    "SELECT pending_stage2_run_id FROM platform_self_inspection_settings WHERE id = 1",
                )
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                if let Some((Some(old_pending),)) = prev_pending
                    && old_pending != input.run_id
                {
                    let old_row: Option<(String,)> = sqlx::query_as(
                        r#"
                        SELECT warnings_json FROM platform_self_inspection_runs
                        WHERE run_id = ?
                          AND status = 'PARTIAL_STAGE1_ONLY'
                          AND stage2_status = 'DEFERRED_BUSY'
                        "#,
                    )
                    .bind(&old_pending)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    if let Some((old_warnings_json,)) = old_row {
                        let mut old_warnings: Vec<String> =
                            serde_json::from_str(&old_warnings_json).unwrap_or_default();
                        let note = "已被更新的自检运行覆盖。";
                        if !old_warnings.iter().any(|x| x == note) {
                            old_warnings.push(note.to_string());
                        }
                        let next_old_warnings_json =
                            serde_json::to_string(&old_warnings).unwrap_or_else(|_| "[]".into());
                        sqlx::query(
                            r#"
                            UPDATE platform_self_inspection_runs
                            SET stage2_status = 'SUPERSEDED',
                                warnings_json = ?,
                                updated_at = ?
                            WHERE run_id = ?
                              AND status = 'PARTIAL_STAGE1_ONLY'
                              AND stage2_status = 'DEFERRED_BUSY'
                            "#,
                        )
                        .bind(&next_old_warnings_json)
                        .bind(&now)
                        .bind(&old_pending)
                        .execute(&mut *tx)
                        .await
                        .map_err(db_err)?;
                    }
                }
                sqlx::query(
                    "UPDATE platform_self_inspection_settings SET pending_stage2_run_id = ?, updated_at = ? WHERE id = 1",
                )
                .bind(Some(&input.run_id))
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            } else if input.status == SelfInspectionRunStatus::Completed
                && normalized_stage2_status == SelfInspectionStage2Status::Completed
            {
                let _ = ensure_settings_row_tx(&mut tx).await?;
                let prev_pending: Option<(Option<String>,)> = sqlx::query_as(
                    "SELECT pending_stage2_run_id FROM platform_self_inspection_settings WHERE id = 1",
                )
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                if let Some((Some(old_pending),)) = prev_pending {
                    if old_pending != input.run_id {
                        let old_row: Option<(String,)> = sqlx::query_as(
                            r#"
                            SELECT warnings_json FROM platform_self_inspection_runs
                            WHERE run_id = ?
                              AND status = 'PARTIAL_STAGE1_ONLY'
                              AND stage2_status = 'DEFERRED_BUSY'
                            "#,
                        )
                        .bind(&old_pending)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(db_err)?;
                        if let Some((old_warnings_json,)) = old_row {
                            let mut old_warnings: Vec<String> =
                                serde_json::from_str(&old_warnings_json).unwrap_or_default();
                            let note = "已被更新的 Stage 2 深度自检覆盖。";
                            if !old_warnings.iter().any(|x| x == note) {
                                old_warnings.push(note.to_string());
                            }
                            let next_old_warnings_json = serde_json::to_string(&old_warnings)
                                .unwrap_or_else(|_| "[]".into());
                            sqlx::query(
                                r#"
                                UPDATE platform_self_inspection_runs
                                SET stage2_status = 'SUPERSEDED',
                                    warnings_json = ?,
                                    updated_at = ?
                                WHERE run_id = ?
                                  AND status = 'PARTIAL_STAGE1_ONLY'
                                  AND stage2_status = 'DEFERRED_BUSY'
                                "#,
                            )
                            .bind(&next_old_warnings_json)
                            .bind(&now)
                            .bind(&old_pending)
                            .execute(&mut *tx)
                            .await
                            .map_err(db_err)?;
                        }
                    }
                    sqlx::query(
                        "UPDATE platform_self_inspection_settings SET pending_stage2_run_id = NULL, updated_at = ? WHERE id = 1",
                    )
                    .bind(&now)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
            }
            // Retain latest 90 runs while exempting runs still referenced by finding_states or pending_stage2_run_id.
            sqlx::query(
                r#"
                DELETE FROM platform_self_inspection_runs
                WHERE run_id NOT IN (
                    SELECT run_id FROM platform_self_inspection_runs
                    ORDER BY created_at DESC, rowid DESC
                    LIMIT ?
                )
                  AND run_id NOT IN (SELECT first_seen_run_id FROM platform_self_inspection_finding_states)
                  AND run_id NOT IN (SELECT last_seen_run_id FROM platform_self_inspection_finding_states)
                  AND run_id NOT IN (
                      SELECT pending_stage2_run_id FROM platform_self_inspection_settings
                      WHERE pending_stage2_run_id IS NOT NULL
                  )
                "#,
            )
            .bind(MAX_SELF_INSPECTION_RUNS_RETAINED as i64)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        let row: Option<RunRow> = sqlx::query_as(&format!("{RUN_SELECT} WHERE run_id = ?"))
            .bind(&input.run_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
        let Some(row) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "self-inspection run '{}' not found",
                input.run_id
            )));
        };
        tx.commit().await.map_err(db_err)?;
        Ok(row.into_detail())
    }

    pub async fn list_self_inspection_runs(
        &self,
        limit: i64,
        offset: i64,
    ) -> TaskFlowResult<ListSelfInspectionRunsResponse> {
        let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM platform_self_inspection_runs")
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)?;
        let rows: Vec<RunRow> = sqlx::query_as(&format!(
            "{RUN_SELECT} ORDER BY created_at DESC, rowid DESC LIMIT ? OFFSET ?"
        ))
        .bind(limit.clamp(1, 200))
        .bind(offset.max(0))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(ListSelfInspectionRunsResponse {
            runs: rows.into_iter().map(RunRow::into_summary).collect(),
            total,
        })
    }

    pub async fn get_self_inspection_run(
        &self,
        run_id: &str,
    ) -> TaskFlowResult<Option<SelfInspectionRunDetail>> {
        let row: Option<RunRow> = sqlx::query_as(&format!("{RUN_SELECT} WHERE run_id = ?"))
            .bind(run_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(row.map(RunRow::into_detail))
    }

    pub async fn get_latest_self_inspection_run(
        &self,
    ) -> TaskFlowResult<Option<SelfInspectionRunDetail>> {
        let row: Option<RunRow> = sqlx::query_as(&format!(
            "{RUN_SELECT} ORDER BY created_at DESC, rowid DESC LIMIT 1"
        ))
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(RunRow::into_detail))
    }

    /// Scans up to 30 recent completed Stage 2 runs (newest first) to recover the latest
    /// classification/confidence/evidence for findings not freshly assessed in the current run.
    pub async fn load_latest_stage2_assessments_by_fingerprints(
        &self,
        fingerprints: &[String],
    ) -> TaskFlowResult<HashMap<String, CarriedStage2Assessment>> {
        let mut wanted: HashSet<&str> = fingerprints
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if wanted.is_empty() {
            return Ok(HashMap::new());
        }
        let rows: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
            r#"
            SELECT run_id, findings_json, stage1_metrics_json, stage2_summary_json
            FROM platform_self_inspection_runs
            WHERE stage2_status = 'COMPLETED'
            ORDER BY created_at DESC, rowid DESC
            LIMIT 30
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        let extract_run_head_sha =
            |stage1_metrics_json: &str, stage2_summary_json: Option<&str>| {
                stage2_summary_json
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
                    .and_then(|v| {
                        v.get("inspected_git_head_sha")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                    })
                    .or_else(|| {
                        serde_json::from_str::<Value>(stage1_metrics_json)
                            .ok()
                            .and_then(|v| {
                                v.get("stage1_self_dev_git_head_sha")
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string)
                            })
                    })
            };

        let mut run_head_shas: HashMap<String, String> = HashMap::new();
        for (run_id, _findings_json, stage1_metrics_json, stage2_summary_json) in &rows {
            if let Some(sha) =
                extract_run_head_sha(stage1_metrics_json, stage2_summary_json.as_deref())
            {
                run_head_shas.insert(run_id.clone(), sha);
            }
        }

        let mut out = HashMap::new();
        for (run_id, findings_json, _stage1_metrics_json, _stage2_summary_json) in rows {
            if wanted.is_empty() {
                break;
            }
            let Ok(parsed) = serde_json::from_str::<Vec<SelfInspectionFinding>>(&findings_json)
            else {
                continue;
            };
            for f in parsed {
                let fp = f.finding_fingerprint.as_str();
                if !wanted.contains(fp) {
                    continue;
                }
                let Some(classification) = f.classification else {
                    continue;
                };
                let stage2_ev = f
                    .evidence
                    .get("stage2")
                    .cloned()
                    .filter(Value::is_object)
                    .unwrap_or_else(|| json!({}));
                let source_run_id = stage2_ev
                    .get("carried_from_run_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&run_id)
                    .to_string();
                let source_git_head_sha = stage2_ev
                    .get("carried_from_git_head_sha")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .or_else(|| run_head_shas.get(&source_run_id).cloned())
                    .or_else(|| {
                        if source_run_id == run_id {
                            run_head_shas.get(&run_id).cloned()
                        } else {
                            None
                        }
                    });
                let fp_owned = f.finding_fingerprint.clone();
                wanted.remove(fp);
                out.insert(
                    fp_owned,
                    CarriedStage2Assessment {
                        source_run_id,
                        source_git_head_sha,
                        classification,
                        confidence: f.confidence,
                        evidence_refs: f.evidence_refs,
                        stage2_evidence: stage2_ev,
                    },
                );
            }
        }
        Ok(out)
    }

    pub async fn recover_orphaned_self_inspection_runs_on_startup(&self) -> TaskFlowResult<u64> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_ms_str();
        let res = sqlx::query(
            r#"
            UPDATE platform_self_inspection_runs
            SET status = 'FAILED',
                stage2_status = CASE WHEN stage2_status = 'RUNNING' THEN 'FAILED' ELSE stage2_status END,
                error_message = COALESCE(error_message, 'interrupted by control restart'),
                updated_at = ?,
                finished_at = COALESCE(finished_at, ?)
            WHERE status IN ('RUNNING_STAGE1', 'RUNNING_STAGE2')
            "#,
        )
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        // Preserve pending_stage2_run_id only if it still points to a valid PARTIAL_STAGE1_ONLY + DEFERRED_BUSY run.
        let pending_opt: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT pending_stage2_run_id FROM platform_self_inspection_settings WHERE id = 1",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some((Some(pid),)) = pending_opt {
            let valid: Option<(String,)> = sqlx::query_as(
                "SELECT run_id FROM platform_self_inspection_runs WHERE run_id = ? AND status = 'PARTIAL_STAGE1_ONLY' AND stage2_status = 'DEFERRED_BUSY'",
            )
            .bind(&pid)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if valid.is_none() {
                sqlx::query(
                    "UPDATE platform_self_inspection_settings SET pending_stage2_run_id = NULL, updated_at = ? WHERE id = 1",
                )
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn save_self_inspection_stage1_snapshot(
        &self,
        input: SaveSelfInspectionStage1SnapshotInput,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_ms_str();
        let ws_json =
            serde_json::to_string(&input.inspected_workspace_ids).unwrap_or_else(|_| "[]".into());
        let metrics_json =
            serde_json::to_string(&input.stage1_metrics).unwrap_or_else(|_| "{}".into());
        let findings_json = serde_json::to_string(&input.findings).unwrap_or_else(|_| "[]".into());
        let warnings_json = serde_json::to_string(&input.warnings).unwrap_or_else(|_| "[]".into());
        let res = sqlx::query(
            r#"
            UPDATE platform_self_inspection_runs
            SET inspected_workspace_ids_json = ?,
                active_turns_count = ?,
                stage1_health_score = ?,
                stage1_metrics_json = ?,
                findings_json = ?,
                warnings_json = ?,
                updated_at = ?
            WHERE run_id = ?
              AND status = 'RUNNING_STAGE1'
            "#,
        )
        .bind(&ws_json)
        .bind(input.active_turns_count)
        .bind(input.stage1_health_score as i64)
        .bind(&metrics_json)
        .bind(&findings_json)
        .bind(&warnings_json)
        .bind(&now)
        .bind(&input.run_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn begin_self_inspection_stage2(
        &self,
        run_id: &str,
        stage2_mode: SelfInspectionStage2Mode,
        stage2_job_id: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_ms_str();
        let res = sqlx::query(
            r#"
            UPDATE platform_self_inspection_runs
            SET status = 'RUNNING_STAGE2',
                stage2_mode = ?,
                stage2_status = 'RUNNING',
                stage2_job_id = COALESCE(?, stage2_job_id),
                updated_at = ?,
                finished_at = NULL
            WHERE run_id = ?
              AND status IN ('RUNNING_STAGE1', 'PARTIAL_STAGE1_ONLY')
            "#,
        )
        .bind(stage2_mode.as_str())
        .bind(stage2_job_id)
        .bind(&now)
        .bind(run_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn update_self_inspection_stage2_job_id(
        &self,
        run_id: &str,
        stage2_job_id: &str,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_ms_str();
        let res = sqlx::query(
            r#"
            UPDATE platform_self_inspection_runs
            SET stage2_job_id = ?,
                updated_at = ?
            WHERE run_id = ?
              AND status = 'RUNNING_STAGE2'
            "#,
        )
        .bind(stage2_job_id)
        .bind(&now)
        .bind(run_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn mark_self_inspection_run_stage2_superseded(
        &self,
        run_id: &str,
        stage2_status: SelfInspectionStage2Status,
        warning: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let row: Option<(String,)> = sqlx::query_as(
            r#"
            SELECT warnings_json FROM platform_self_inspection_runs
            WHERE run_id = ?
              AND status = 'PARTIAL_STAGE1_ONLY'
              AND stage2_status = 'DEFERRED_BUSY'
            "#,
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((warnings_json,)) = row else {
            tx.commit().await.map_err(db_err)?;
            return Ok(false);
        };
        let mut warnings: Vec<String> = serde_json::from_str(&warnings_json).unwrap_or_default();
        if let Some(w) = warning.map(str::trim).filter(|s| !s.is_empty())
            && !warnings.iter().any(|x| x == w)
        {
            warnings.push(w.to_string());
        }
        let next_warnings_json = serde_json::to_string(&warnings).unwrap_or_else(|_| "[]".into());
        let now = now_utc_ms_str();
        let res = sqlx::query(
            r#"
            UPDATE platform_self_inspection_runs
            SET stage2_status = ?,
                warnings_json = ?,
                updated_at = ?
            WHERE run_id = ?
              AND status = 'PARTIAL_STAGE1_ONLY'
              AND stage2_status = 'DEFERRED_BUSY'
            "#,
        )
        .bind(stage2_status.as_str())
        .bind(&next_warnings_json)
        .bind(&now)
        .bind(run_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn reset_stage1_runs_since_deep_review(&self) -> TaskFlowResult<()> {
        let now = now_utc_ms_str();
        sqlx::query(
            "UPDATE platform_self_inspection_settings SET stage1_runs_since_deep_review = 0, updated_at = ? WHERE id = 1",
        )
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn count_active_cluster_workspaces(&self) -> TaskFlowResult<i64> {
        sqlx::query_scalar("SELECT COUNT(*) FROM workspaces")
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)
    }

    /// Decrypts all managed vault credentials for exact redaction before Stage 2 LLM/ACP prompts.
    pub async fn list_all_vault_redaction_secrets(&self) -> TaskFlowResult<Vec<String>> {
        type CredSecretRow = (String, String, i64, Vec<u8>, Vec<u8>);
        let rows: Vec<CredSecretRow> = sqlx::query_as(
            "SELECT credential_id, kind, revision, secret_nonce, secret_cipher FROM credentials",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut out = Vec::new();
        for (cred_id, kind_raw, revision, nonce, cipher) in rows {
            let Some(kind) = CredentialKind::parse(&kind_raw) else {
                tracing::warn!(
                    credential_id = %cred_id,
                    kind = %kind_raw,
                    "skipping credential with unrecognized kind during self-inspection secret redaction"
                );
                continue;
            };
            let payload = match self
                .master_key
                .decrypt_secret(&cred_id, kind, revision, &nonce, &cipher)
            {
                Ok(p) => p,
                Err(err) => {
                    tracing::warn!(
                        credential_id = %cred_id,
                        error = %err,
                        "failed decrypting credential during self-inspection secret redaction"
                    );
                    continue;
                }
            };
            let mut push_if_valid = |s: String| {
                if s.trim().chars().count() >= 4 {
                    out.push(s);
                }
            };
            match payload {
                CredentialSecretPayload::Password { password, .. } => push_if_valid(password),
                CredentialSecretPayload::ApiToken { token, .. } => push_if_valid(token),
                CredentialSecretPayload::SshKey {
                    private_key,
                    passphrase,
                    ..
                } => {
                    push_if_valid(private_key);
                    if let Some(pp) = passphrase {
                        push_if_valid(pp);
                    }
                }
                CredentialSecretPayload::KvSecret { entries } => {
                    for val in entries.into_values() {
                        push_if_valid(val);
                    }
                }
            }
        }
        out.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        out.dedup();
        Ok(out)
    }

    pub async fn list_self_inspection_finding_states(
        &self,
    ) -> TaskFlowResult<Vec<SelfInspectionFindingStateRecord>> {
        let rows: Vec<FindingStateRow> =
            sqlx::query_as(&format!("{FINDING_STATE_SELECT} ORDER BY updated_at DESC"))
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;
        Ok(rows.into_iter().map(FindingStateRow::into_model).collect())
    }

    pub async fn get_self_inspection_finding_state(
        &self,
        fingerprint: &str,
    ) -> TaskFlowResult<Option<SelfInspectionFindingStateRecord>> {
        let row: Option<FindingStateRow> = sqlx::query_as(&format!(
            "{FINDING_STATE_SELECT} WHERE finding_fingerprint = ?"
        ))
        .bind(fingerprint)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(FindingStateRow::into_model))
    }

    /// Reconciles detected findings with `platform_self_inspection_finding_states` according to
    /// Rev.2 §6.2 (auto-un-snooze, regression reopen, overlap guard on MANUAL runs, and K=2 auto-RESOLVED).
    pub async fn reconcile_self_inspection_finding_states_after_run(
        &self,
        run_id: &str,
        trigger_kind: SelfInspectionTriggerKind,
        window_to: &str,
        inspected_workspace_ids: &[String],
        findings: &mut [SelfInspectionFinding],
    ) -> TaskFlowResult<ReconcileFindingsOutcome> {
        self.reconcile_self_inspection_finding_states_after_run_with_context(
            run_id,
            trigger_kind,
            window_to,
            inspected_workspace_ids,
            findings,
            &ReconcileFindingsContext::default(),
        )
        .await
    }

    pub async fn reconcile_self_inspection_finding_states_after_run_with_context(
        &self,
        run_id: &str,
        trigger_kind: SelfInspectionTriggerKind,
        window_to: &str,
        inspected_workspace_ids: &[String],
        findings: &mut [SelfInspectionFinding],
        ctx: &ReconcileFindingsContext<'_>,
    ) -> TaskFlowResult<ReconcileFindingsOutcome> {
        let mut tx = self.begin_write().await?;
        let now_dt = Utc::now();
        let now = now_dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let mut outcome = ReconcileFindingsOutcome::default();
        let detected_set: HashSet<String> = findings
            .iter()
            .map(|f| f.finding_fingerprint.clone())
            .collect();

        let existing_rows: Vec<FindingStateRow> = sqlx::query_as(FINDING_STATE_SELECT)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;
        let mut existing_map: BTreeMap<String, SelfInspectionFindingStateRecord> = existing_rows
            .into_iter()
            .map(FindingStateRow::into_model)
            .map(|r| (r.finding_fingerprint.clone(), r))
            .collect();

        let effective_window_from: Option<String> = match ctx.window_from {
            Some(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
            _ => sqlx::query_scalar::<_, String>(
                "SELECT window_from FROM platform_self_inspection_runs WHERE run_id = ?",
            )
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?,
        };
        let window_from_dt = effective_window_from.as_deref().and_then(parse_utc);
        let window_to_dt = parse_utc(window_to);
        for finding in findings.iter_mut() {
            let fp = finding.finding_fingerprint.clone();
            if let Some(mut state) = existing_map.remove(&fp) {
                let mut next_status = state.status;
                let mut snoozed_until = state.snoozed_until.clone();
                let mut linked_draft_id = state.linked_draft_id.clone();
                let mut reopened_from_draft_id = state.reopened_from_draft_id.clone();

                // Expired snooze automatically returns to OPEN.
                if next_status == SelfInspectionFindingStatus::Snoozed
                    && snoozed_until
                        .as_deref()
                        .and_then(parse_utc)
                        .is_some_and(|until| now_dt >= until)
                {
                    next_status = SelfInspectionFindingStatus::Open;
                    snoozed_until = None;
                }

                // Reopen DRAFT_CREATED if linked draft reached terminal state and cooled down >= 24h.
                if next_status == SelfInspectionFindingStatus::DraftCreated
                    && let Some(ref did) = linked_draft_id
                {
                    let draft_row: Option<(String, String)> = sqlx::query_as(
                        "SELECT status, updated_at FROM draft_entries WHERE draft_id = ?",
                    )
                    .bind(did)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    if let Some((dst, updated_at)) = draft_row
                        && DraftStatus::parse(&dst).is_some_and(|s| s.is_terminal())
                        && parse_utc(&updated_at)
                            .is_some_and(|ts| now_dt - ts >= Duration::hours(24))
                    {
                        reopened_from_draft_id = Some(did.clone());
                        linked_draft_id = None;
                        next_status = SelfInspectionFindingStatus::Open;
                        outcome.reopened_fingerprints.push(fp.clone());
                    }
                }

                if next_status == SelfInspectionFindingStatus::Resolved {
                    next_status = SelfInspectionFindingStatus::Open;
                }

                let overlapping_manual = trigger_kind == SelfInspectionTriggerKind::Manual
                    && state.last_seen_window_to.as_deref().is_some_and(|prev_to| {
                        let prev_to_dt = parse_utc(prev_to);
                        let cur_to_le_prev = match (prev_to_dt, window_to_dt) {
                            (Some(p), Some(cur)) => cur <= p,
                            _ => window_to <= prev_to,
                        };
                        let cur_from_lt_prev =
                            effective_window_from.as_deref().is_some_and(|cur_from| {
                                match (prev_to_dt, window_from_dt) {
                                    (Some(p), Some(cur)) => cur < p,
                                    _ => cur_from < prev_to,
                                }
                            });
                        cur_to_le_prev || cur_from_lt_prev
                    });
                let next_occurrence = if overlapping_manual {
                    state.occurrence_count
                } else {
                    state.occurrence_count.saturating_add(1)
                };
                let next_last_window_to = if overlapping_manual {
                    state.last_seen_window_to.clone()
                } else {
                    Some(window_to.to_string())
                };

                sqlx::query(
                    r#"
                    UPDATE platform_self_inspection_finding_states
                    SET status = ?,
                        snoozed_until = ?,
                        linked_draft_id = ?,
                        reopened_from_draft_id = ?,
                        last_seen_run_id = ?,
                        last_seen_window_to = ?,
                        consecutive_missed_runs = 0,
                        occurrence_count = ?,
                        updated_at = ?
                    WHERE finding_fingerprint = ?
                    "#,
                )
                .bind(next_status.as_str())
                .bind(&snoozed_until)
                .bind(&linked_draft_id)
                .bind(&reopened_from_draft_id)
                .bind(run_id)
                .bind(&next_last_window_to)
                .bind(next_occurrence)
                .bind(&now)
                .bind(&fp)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;

                state.status = next_status;
                state.snoozed_until = snoozed_until;
                state.linked_draft_id = linked_draft_id;
                state.reopened_from_draft_id = reopened_from_draft_id;
                state.occurrence_count = next_occurrence;
                finding.status = state.status;
                finding.snoozed_until = state.snoozed_until;
                finding.note = state.note;
                finding.linked_draft_id = state.linked_draft_id;
                finding.linked_todo_id = state.linked_todo_id;
                finding.reopened_from_draft_id = state.reopened_from_draft_id;
                finding.occurrence_count = state.occurrence_count;
            } else {
                sqlx::query(
                    r#"
                    INSERT INTO platform_self_inspection_finding_states (
                        finding_fingerprint, dimension, code, status,
                        first_seen_run_id, first_seen_at, last_seen_run_id,
                        last_seen_window_to, consecutive_missed_runs, occurrence_count, updated_at
                    ) VALUES (?, ?, ?, 'OPEN', ?, ?, ?, ?, 0, 1, ?)
                    "#,
                )
                .bind(&fp)
                .bind(finding.dimension.as_str())
                .bind(&finding.code)
                .bind(run_id)
                .bind(&now)
                .bind(run_id)
                .bind(window_to)
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                finding.status = SelfInspectionFindingStatus::Open;
                finding.occurrence_count = 1;
            }
        }

        // Advance stale finding resolution across SCHEDULED (K=2) and MANUAL (authoritative
        // rule/profile refutation or full disjoint clean window) runs.
        let inspected_set: HashSet<&str> =
            inspected_workspace_ids.iter().map(String::as_str).collect();
        let mut cached_run_findings: BTreeMap<String, Vec<SelfInspectionFinding>> = BTreeMap::new();
        for (fp, state) in existing_map {
            if detected_set.contains(&fp) {
                continue;
            }
            if trigger_kind == SelfInspectionTriggerKind::Scheduled
                && state.status == SelfInspectionFindingStatus::Snoozed
                && state
                    .snoozed_until
                    .as_deref()
                    .and_then(parse_utc)
                    .is_some_and(|until| now_dt >= until)
            {
                sqlx::query(
                    r#"
                    UPDATE platform_self_inspection_finding_states
                    SET status = 'OPEN', snoozed_until = NULL, updated_at = ?
                    WHERE finding_fingerprint = ?
                    "#,
                )
                .bind(&now)
                .bind(&fp)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                continue;
            }
            if state.status == SelfInspectionFindingStatus::DraftCreated {
                let draft_terminal_or_missing = match state.linked_draft_id.as_deref() {
                    None => true,
                    Some(did) => {
                        let row: Option<(String,)> =
                            sqlx::query_as("SELECT status FROM draft_entries WHERE draft_id = ?")
                                .bind(did)
                                .fetch_optional(&mut *tx)
                                .await
                                .map_err(db_err)?;
                        match row {
                            None => true,
                            Some((dst,)) => {
                                DraftStatus::parse(&dst).is_some_and(|s| s.is_terminal())
                            }
                        }
                    }
                };
                if !draft_terminal_or_missing {
                    continue;
                }
            } else if !matches!(
                state.status,
                SelfInspectionFindingStatus::Open | SelfInspectionFindingStatus::Acknowledged
            ) {
                continue;
            }
            if !cached_run_findings.contains_key(&state.last_seen_run_id) {
                let raw: Option<(String,)> = sqlx::query_as(
                    "SELECT findings_json FROM platform_self_inspection_runs WHERE run_id = ?",
                )
                .bind(&state.last_seen_run_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                let parsed = raw
                    .and_then(|(s,)| serde_json::from_str::<Vec<SelfInspectionFinding>>(&s).ok())
                    .unwrap_or_default();
                cached_run_findings.insert(state.last_seen_run_id.clone(), parsed);
            }
            let Some(prev_finding) = cached_run_findings
                .get(&state.last_seen_run_id)
                .and_then(|list| list.iter().find(|f| f.finding_fingerprint == fp))
            else {
                // Fail-closed when prior run findings_json cannot confirm affected workspaces.
                continue;
            };
            let authoritatively_refuted = ctx.active_guard_rule_ids_by_ws.is_some_and(|rules| {
                is_finding_authoritatively_refuted(prev_finding, ctx.live_workspace_ids, rules)
            });
            let covered = if prev_finding.affected_workspace_ids.is_empty() {
                !inspected_set.is_empty()
            } else {
                prev_finding.affected_workspace_ids.iter().all(|w| {
                    inspected_set.contains(w.as_str())
                        || ctx
                            .live_workspace_ids
                            .is_some_and(|live| !live.contains(w.as_str()))
                })
            };
            let (missed, resolve_note): (i64, Option<&'static str>) = if authoritatively_refuted {
                (
                    SELF_INSPECTION_AUTO_RESOLVE_MISSED_RUNS,
                    Some(
                        "auto-resolved: rule/profile binding no longer active on affected workspaces",
                    ),
                )
            } else if trigger_kind == SelfInspectionTriggerKind::Scheduled && covered {
                let next_missed = state.consecutive_missed_runs.saturating_add(1);
                let note = (next_missed >= SELF_INSPECTION_AUTO_RESOLVE_MISSED_RUNS)
                    .then_some("auto-resolved after K=2 consecutive clean self-inspections");
                (next_missed, note)
            } else if trigger_kind == SelfInspectionTriggerKind::Manual && covered {
                let disjoint_clean_window = match (
                    effective_window_from.as_deref(),
                    state.last_seen_window_to.as_deref(),
                ) {
                    (Some(cur_from), Some(prev_to)) => match (window_from_dt, parse_utc(prev_to)) {
                        (Some(cf), Some(pt)) => cf >= pt,
                        _ => cur_from >= prev_to,
                    },
                    _ => false,
                };
                if disjoint_clean_window {
                    (
                        SELF_INSPECTION_AUTO_RESOLVE_MISSED_RUNS,
                        Some("auto-resolved after full disjoint clean self-inspection window"),
                    )
                } else {
                    continue;
                }
            } else {
                continue;
            };
            if let Some(note_text) = resolve_note {
                sqlx::query(
                    r#"
                    UPDATE platform_self_inspection_finding_states
                    SET status = 'RESOLVED',
                        linked_draft_id = CASE WHEN status = 'DRAFT_CREATED' THEN NULL ELSE linked_draft_id END,
                        consecutive_missed_runs = ?,
                        updated_at = ?
                    WHERE finding_fingerprint = ?
                    "#,
                )
                .bind(missed)
                .bind(&now)
                .bind(&fp)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                outcome.resolved_fingerprints.push(fp.clone());

                let dedup_key = format!("self-inspect:{fp}");
                let todo_ids: Vec<(String,)> = sqlx::query_as(
                    r#"
                    SELECT todo_id FROM workspace_todos
                    WHERE dedup_key = ?
                      AND created_by = 'SELF_INSPECTION'
                      AND status = 'OPEN'
                    "#,
                )
                .bind(&dedup_key)
                .fetch_all(&mut *tx)
                .await
                .map_err(db_err)?;
                for (todo_id,) in todo_ids {
                    sqlx::query(
                        r#"
                        UPDATE workspace_todos
                        SET status = 'RESOLVED',
                            resolution_kind = ?,
                            resolution_note = ?,
                            updated_at = ?,
                            resolved_at = ?
                        WHERE todo_id = ? AND status = 'OPEN'
                        "#,
                    )
                    .bind(TodoResolutionKind::AutoSuperseded.as_str())
                    .bind(note_text)
                    .bind(&now)
                    .bind(&now)
                    .bind(&todo_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    outcome.cascade_closed_todo_ids.push(todo_id);
                }
            } else {
                sqlx::query(
                    r#"
                    UPDATE platform_self_inspection_finding_states
                    SET consecutive_missed_runs = ?, updated_at = ?
                    WHERE finding_fingerprint = ?
                    "#,
                )
                .bind(missed)
                .bind(&now)
                .bind(&fp)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
        }

        tx.commit().await.map_err(db_err)?;
        Ok(outcome)
    }

    pub async fn patch_self_inspection_finding_state(
        &self,
        fingerprint: &str,
        action: SelfInspectionFindingPatchAction,
        snooze_days: Option<u32>,
        note: Option<&str>,
    ) -> TaskFlowResult<SelfInspectionFindingStateRecord> {
        let mut tx = self.begin_write().await?;
        let existing: Option<FindingStateRow> = sqlx::query_as(&format!(
            "{FINDING_STATE_SELECT} WHERE finding_fingerprint = ?"
        ))
        .bind(fingerprint)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if existing.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "self-inspection finding '{fingerprint}' not found"
            )));
        }
        let now_dt = Utc::now();
        let now = now_dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let (next_status, snoozed_until) = match action {
            SelfInspectionFindingPatchAction::Ack => {
                (SelfInspectionFindingStatus::Acknowledged, None)
            }
            SelfInspectionFindingPatchAction::Snooze => {
                let days = snooze_days.unwrap_or(7).clamp(1, 90) as i64;
                let until = (now_dt + Duration::days(days))
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                (SelfInspectionFindingStatus::Snoozed, Some(until))
            }
            SelfInspectionFindingPatchAction::WontFix => {
                (SelfInspectionFindingStatus::WontFix, None)
            }
            SelfInspectionFindingPatchAction::Reopen => (SelfInspectionFindingStatus::Open, None),
        };
        let clean_note = note
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_utf8_bytes(s, 512));
        sqlx::query(
            r#"
            UPDATE platform_self_inspection_finding_states
            SET status = ?,
                snoozed_until = ?,
                note = COALESCE(?, note),
                consecutive_missed_runs = CASE WHEN ? = 'OPEN' THEN 0 ELSE consecutive_missed_runs END,
                updated_at = ?
            WHERE finding_fingerprint = ?
            "#,
        )
        .bind(next_status.as_str())
        .bind(&snoozed_until)
        .bind(&clean_note)
        .bind(next_status.as_str())
        .bind(&now)
        .bind(fingerprint)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let row: FindingStateRow = sqlx::query_as(&format!(
            "{FINDING_STATE_SELECT} WHERE finding_fingerprint = ?"
        ))
        .bind(fingerprint)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(row.into_model())
    }

    /// Atomically creates a `TRIAGED` + `DONE` + locked-field `SELF_INSPECTION` draft and binds
    /// `finding_states.linked_draft_id`, enforcing the partial unique index against duplicate active drafts.
    pub async fn create_self_inspection_draft_atomic(
        &self,
        input: CreateSelfInspectionDraftInput,
    ) -> TaskFlowResult<String> {
        let mut tx = self.begin_write().await?;
        let ws_exists: Option<(String,)> =
            sqlx::query_as("SELECT workspace_id FROM workspaces WHERE workspace_id = ?")
                .bind(&input.workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if ws_exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "workspace '{}' not found",
                input.workspace_id
            )));
        }
        let state_exists: Option<(String,)> = sqlx::query_as(
            "SELECT finding_fingerprint FROM platform_self_inspection_finding_states WHERE finding_fingerprint = ?",
        )
        .bind(&input.finding_fingerprint)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if state_exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "self-inspection finding '{}' not found",
                input.finding_fingerprint
            )));
        }

        let draft_id = gen_draft_id();
        let external_ref = input
            .external_ref_override
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("self-inspect:{}", input.finding_fingerprint));
        let now = now_utc_ms_str();
        let tags_json = serde_json::to_string(&input.tags).unwrap_or_else(|_| "[]".into());
        let locked_json = r#"["title","organized_summary","matched_workspace_id"]"#;

        sqlx::query(
            r#"
            INSERT INTO draft_entries (
                draft_id, raw_content, source, source_token_id, external_ref, status,
                title, organized_summary, domain, kind, tags_json, priority,
                user_locked_fields_json, triage_status, triage_provider, triaged_at,
                matched_workspace_id, match_confidence, match_reason, auto_created,
                created_at, updated_at
            ) VALUES (?, ?, 'SELF_INSPECTION', NULL, ?, ?, ?, ?, 'WORK', ?, ?, ?, ?, ?, 'self_inspection', ?, ?, 1.0, 'created from platform self-inspection finding', ?, ?, ?)
            "#,
        )
        .bind(&draft_id)
        .bind(&input.raw_content)
        .bind(&external_ref)
        .bind(DraftStatus::Triaged.as_str())
        .bind(&input.title)
        .bind(&input.summary)
        .bind(input.kind.as_str())
        .bind(&tags_json)
        .bind(input.priority.as_str())
        .bind(locked_json)
        .bind(DraftTriageStatus::Done.as_str())
        .bind(&now)
        .bind(&input.workspace_id)
        .bind(i64::from(input.auto_created))
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if is_sqlite_unique_violation(&e) {
                TaskFlowError::Conflict(format!(
                    "an active self-inspection draft already exists for external_ref '{external_ref}'"
                ))
            } else {
                db_err(e)
            }
        })?;

        let mut all_fps = vec![input.finding_fingerprint.as_str()];
        for extra in &input.extra_finding_fingerprints {
            let trimmed = extra.trim();
            if !trimmed.is_empty() && !all_fps.contains(&trimmed) {
                all_fps.push(trimmed);
            }
        }
        for fp in all_fps {
            sqlx::query(
                r#"
                UPDATE platform_self_inspection_finding_states
                SET status = 'DRAFT_CREATED',
                    linked_draft_id = ?,
                    updated_at = ?
                WHERE finding_fingerprint = ?
                "#,
            )
            .bind(&draft_id)
            .bind(&now)
            .bind(fp)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        tx.commit().await.map_err(db_err)?;
        Ok(draft_id)
    }

    /// Looks up an active `SELF_INSPECTION` draft by `external_ref` (matching the partial unique
    /// index predicate in migration 0039) and links any unlinked constituent finding fingerprints.
    pub async fn find_and_link_active_self_inspection_draft_by_external_ref(
        &self,
        external_ref: &str,
        fingerprints: &[String],
    ) -> TaskFlowResult<Option<String>> {
        let mut tx = self.begin_write().await?;
        let found: Option<(String,)> = sqlx::query_as(
            r#"
            SELECT draft_id
            FROM draft_entries
            WHERE source = 'SELF_INSPECTION'
              AND external_ref = ?
              AND status NOT IN ('COMPLETED', 'MERGED', 'ARCHIVED')
            LIMIT 1
            "#,
        )
        .bind(external_ref)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((draft_id,)) = found else {
            return Ok(None);
        };
        let now = now_utc_ms_str();
        for fp in fingerprints {
            let trimmed = fp.trim();
            if trimmed.is_empty() {
                continue;
            }
            sqlx::query(
                r#"
                UPDATE platform_self_inspection_finding_states
                SET status = 'DRAFT_CREATED',
                    linked_draft_id = ?,
                    updated_at = ?
                WHERE finding_fingerprint = ?
                  AND (linked_draft_id IS NULL OR linked_draft_id != ? OR status != 'DRAFT_CREATED')
                "#,
            )
            .bind(&draft_id)
            .bind(&now)
            .bind(trimmed)
            .bind(&draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(Some(draft_id))
    }

    /// Lists all open self-inspection todos on session `main` keyed by `(workspace_id, dedup_key)`.
    pub async fn list_open_self_inspection_todo_dedup_map(
        &self,
    ) -> TaskFlowResult<std::collections::HashMap<(String, String), String>> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            r#"
            SELECT workspace_id, dedup_key, todo_id
            FROM workspace_todos
            WHERE created_by = ?
              AND session_key = 'main'
              AND status = 'OPEN'
              AND dedup_key LIKE 'self-inspect:%'
            "#,
        )
        .bind(TodoCreatedBy::SelfInspection.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|(ws_id, dedup_key, todo_id)| ((ws_id, dedup_key), todo_id))
            .collect())
    }

    pub async fn link_self_inspection_todo(
        &self,
        fingerprint: &str,
        todo_id: &str,
    ) -> TaskFlowResult<()> {
        let now = now_utc_ms_str();
        sqlx::query(
            r#"
            UPDATE platform_self_inspection_finding_states
            SET linked_todo_id = ?, updated_at = ?
            WHERE finding_fingerprint = ?
            "#,
        )
        .bind(todo_id)
        .bind(&now)
        .bind(fingerprint)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn get_workspace_diagnostic_snapshot(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceDiagnosticSnapshot>> {
        let row: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT last_diagnostic_snapshot_json FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row
            .and_then(|(json,)| json)
            .as_deref()
            .and_then(|s| serde_json::from_str::<WorkspaceDiagnosticSnapshot>(s).ok()))
    }

    pub async fn merge_workspace_diagnostic_snapshot_full(
        &self,
        workspace_id: &str,
        patch: &WorkspaceDiagnosticSnapshot,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        Self::merge_workspace_diagnostic_snapshot_tx(&mut tx, workspace_id, patch).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn merge_workspace_diagnostic_snapshot(
        &self,
        workspace_id: &str,
        tmp_dir_bytes: Option<u64>,
        git_dir_bytes: Option<u64>,
        unassigned_core_docs_count: Option<u32>,
    ) -> TaskFlowResult<()> {
        let patch = WorkspaceDiagnosticSnapshot {
            tmp_dir_bytes,
            git_dir_bytes,
            unassigned_core_docs_count,
            ..Default::default()
        };
        self.merge_workspace_diagnostic_snapshot_full(workspace_id, &patch)
            .await
    }

    pub(crate) async fn merge_workspace_diagnostic_snapshot_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        workspace_id: &str,
        patch: &WorkspaceDiagnosticSnapshot,
    ) -> TaskFlowResult<()> {
        let existing: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT last_diagnostic_snapshot_json FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let Some((existing_json,)) = existing else {
            return Err(TaskFlowError::NotFound(format!(
                "workspace '{workspace_id}' not found"
            )));
        };
        let mut snap = existing_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<WorkspaceDiagnosticSnapshot>(s).ok())
            .unwrap_or_default();
        let ts = if !patch.captured_at.trim().is_empty() {
            patch.captured_at.clone()
        } else {
            now_utc_ms_str()
        };
        let has_agent_patch = patch.tmp_dir_bytes.is_some()
            || patch.git_dir_bytes.is_some()
            || patch.session_jsonl_bytes.is_some()
            || patch.seq_wrap_detected.is_some();
        let has_ctx_patch = patch.unassigned_core_docs_count.is_some()
            || patch.readonly_bound_profiles.is_some()
            || patch.missing_marker_rule_ids.is_some();
        let has_t2_only = patch.t2_docs_bytes.is_some() && !has_agent_patch && !has_ctx_patch;
        // Backfill legacy single-timestamp snapshots BEFORE overwriting snap.captured_at
        // so unrelated fields do not silently inherit renewed TTL from the other source.
        if !snap.captured_at.trim().is_empty() {
            if !has_ctx_patch
                && snap.context_refresh_captured_at.is_none()
                && (snap.unassigned_core_docs_count.is_some()
                    || snap.readonly_bound_profiles.is_some()
                    || snap.missing_marker_rule_ids.is_some())
            {
                snap.context_refresh_captured_at = Some(snap.captured_at.clone());
            }
            if !has_agent_patch
                && snap.agent_captured_at.is_none()
                && (snap.tmp_dir_bytes.is_some()
                    || snap.git_dir_bytes.is_some()
                    || snap.session_jsonl_bytes.is_some()
                    || snap.seq_wrap_detected.is_some())
            {
                snap.agent_captured_at = Some(snap.captured_at.clone());
            }
        }
        if let Some(v) = patch.tmp_dir_bytes {
            snap.tmp_dir_bytes = Some(v);
        }
        if let Some(v) = patch.git_dir_bytes {
            snap.git_dir_bytes = Some(v);
        }
        if let Some(v) = patch.unassigned_core_docs_count {
            snap.unassigned_core_docs_count = Some(v);
        }
        if let Some(v) = patch.session_jsonl_bytes {
            snap.session_jsonl_bytes = Some(v);
        }
        if let Some(v) = patch.t2_docs_bytes {
            snap.t2_docs_bytes = Some(v);
        }
        if let Some(v) = patch.seq_wrap_detected {
            snap.seq_wrap_detected = Some(v);
        }
        if let Some(ref v) = patch.readonly_bound_profiles {
            snap.readonly_bound_profiles = Some(v.clone());
        }
        if let Some(ref v) = patch.missing_marker_rule_ids {
            snap.missing_marker_rule_ids = Some(v.clone());
        }
        if patch.agent_captured_at.is_some() {
            snap.agent_captured_at = patch.agent_captured_at.clone();
        } else if has_agent_patch {
            snap.agent_captured_at = Some(ts.clone());
        }
        if patch.context_refresh_captured_at.is_some() {
            snap.context_refresh_captured_at = patch.context_refresh_captured_at.clone();
        } else if has_ctx_patch || has_t2_only {
            snap.context_refresh_captured_at = Some(ts.clone());
        }
        snap.captured_at = ts;
        let json = serde_json::to_string(&snap)
            .map_err(|e| TaskFlowError::Internal(format!("serialize diagnostic snapshot: {e}")))?;
        sqlx::query(
            "UPDATE workspaces SET last_diagnostic_snapshot_json = ? WHERE workspace_id = ?",
        )
        .bind(&json)
        .bind(workspace_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub(crate) async fn clear_workspace_governance_diagnostics_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<()> {
        let existing: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT last_diagnostic_snapshot_json FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let Some((Some(existing_json),)) = existing else {
            return Ok(());
        };
        let Ok(mut snap) = serde_json::from_str::<WorkspaceDiagnosticSnapshot>(&existing_json)
        else {
            return Ok(());
        };
        snap.readonly_bound_profiles = Some(Vec::new());
        snap.missing_marker_rule_ids = Some(Vec::new());
        let json = serde_json::to_string(&snap)
            .map_err(|e| TaskFlowError::Internal(format!("serialize diagnostic snapshot: {e}")))?;
        sqlx::query(
            "UPDATE workspaces SET last_diagnostic_snapshot_json = ? WHERE workspace_id = ?",
        )
        .bind(&json)
        .bind(workspace_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn list_all_self_inspection_finding_states(
        &self,
    ) -> TaskFlowResult<Vec<SelfInspectionFindingStateRecord>> {
        let rows: Vec<FindingStateRow> = sqlx::query_as(FINDING_STATE_SELECT)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(rows.into_iter().map(FindingStateRow::into_model).collect())
    }

    // --- Stage 1 Read-Only Snapshot Queries ---

    pub async fn list_self_inspection_workspaces(
        &self,
    ) -> TaskFlowResult<Vec<SelfInspectionWorkspaceRow>> {
        type WorkspaceSnapshotTuple = (
            String,
            String,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let rows: Vec<WorkspaceSnapshotTuple> = sqlx::query_as(
            r#"
            SELECT workspace_id, name, status, assigned_node_id,
                   head_commit_sha, context_manifest_json, last_harvest_audit_json,
                   last_diagnostic_snapshot_json, process_data_store_json, last_error
            FROM workspaces
            ORDER BY workspace_id ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(
                    workspace_id,
                    name,
                    status,
                    assigned_node_id,
                    head_commit_sha,
                    context_manifest_json,
                    last_harvest_audit_json,
                    snap_json,
                    process_data_store_json,
                    last_error,
                )| SelfInspectionWorkspaceRow {
                    workspace_id,
                    name,
                    status,
                    assigned_node_id,
                    head_commit_sha,
                    context_manifest_json,
                    last_harvest_audit_json,
                    last_diagnostic_snapshot: snap_json
                        .as_deref()
                        .and_then(|s| serde_json::from_str(s).ok()),
                    process_data_store_json,
                    last_error,
                },
            )
            .collect())
    }

    pub async fn list_self_inspection_review_cycles_in_window(
        &self,
        window_from: &str,
        window_to: &str,
    ) -> TaskFlowResult<Vec<SelfInspectionReviewCycleRow>> {
        type ReviewCycleSnapshotTuple = (
            String,
            String,
            String,
            i64,
            i64,
            i64,
            i64,
            Option<String>,
            i64,
            Option<String>,
            String,
            String,
            Option<String>,
        );
        let rows: Vec<ReviewCycleSnapshotTuple> = sqlx::query_as(
            r#"
            SELECT cycle_id, workspace_id, status, initial_p0_count, initial_p1_count,
                   last_p0_count, last_p1_count, last_verdict, remediate_round,
                   escalation_reason, findings_json, created_at, finished_at
            FROM workspace_review_cycles
            WHERE (created_at >= ? AND created_at <= ?)
               OR (updated_at >= ? AND updated_at <= ?)
            ORDER BY created_at ASC
            "#,
        )
        .bind(window_from)
        .bind(window_to)
        .bind(window_from)
        .bind(window_to)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(
                    cycle_id,
                    workspace_id,
                    status,
                    initial_p0_count,
                    initial_p1_count,
                    last_p0_count,
                    last_p1_count,
                    last_verdict,
                    remediate_round,
                    escalation_reason,
                    findings_json,
                    created_at,
                    finished_at,
                )| SelfInspectionReviewCycleRow {
                    cycle_id,
                    workspace_id,
                    status,
                    initial_p0_count,
                    initial_p1_count,
                    last_p0_count,
                    last_p1_count,
                    last_verdict,
                    remediate_round,
                    escalation_reason,
                    findings_json,
                    created_at,
                    finished_at,
                },
            )
            .collect())
    }

    pub async fn list_stagnant_queued_turns(
        &self,
        older_than_iso: &str,
    ) -> TaskFlowResult<Vec<SelfInspectionStagnantQueueRow>> {
        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            r#"
            SELECT q.queue_id, q.workspace_id, q.status, q.created_at
            FROM workspace_queued_turns q
            INNER JOIN workspaces w ON w.workspace_id = q.workspace_id
            WHERE q.status = 'QUEUED'
              AND q.created_at <= ?
              AND w.status IN ('IDLE', 'ACTIVE')
            "#,
        )
        .bind(older_than_iso)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(queue_id, workspace_id, status, created_at)| SelfInspectionStagnantQueueRow {
                    queue_id,
                    workspace_id,
                    status,
                    created_at,
                },
            )
            .collect())
    }

    pub async fn list_stagnant_managed_subsessions(
        &self,
        older_than_iso: &str,
    ) -> TaskFlowResult<Vec<SelfInspectionStagnantSubsessionRow>> {
        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            r#"
            SELECT subsession_id, workspace_id, status, updated_at
            FROM workspace_managed_subsessions
            WHERE status NOT IN ('DESTROYED', 'ACCEPTED', 'CANCELLED', 'RECLAIMED')
              AND updated_at <= ?
            "#,
        )
        .bind(older_than_iso)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|(subsession_id, workspace_id, status, updated_at)| {
                SelfInspectionStagnantSubsessionRow {
                    subsession_id,
                    workspace_id,
                    status,
                    updated_at,
                }
            })
            .collect())
    }

    pub async fn list_self_inspection_governance_bindings(
        &self,
    ) -> TaskFlowResult<Vec<SelfInspectionGovBindingRow>> {
        type GovBindingSnapshotTuple = (
            String,
            String,
            String,
            String,
            i64,
            i64,
            String,
            Option<i64>,
            i64,
            String,
            String,
        );
        let rows: Vec<GovBindingSnapshotTuple> = sqlx::query_as(
            r#"
            SELECT b.binding_id, b.workspace_id, b.profile_id, p.slug, p.is_builtin,
                   p.revision, b.version_mode, b.pinned_revision, b.enabled,
                   b.guard_overrides_json, b.extra_guard_rules_json
            FROM workspace_governance_bindings b
            INNER JOIN governance_profiles p ON p.profile_id = b.profile_id
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(
                    binding_id,
                    workspace_id,
                    profile_id,
                    profile_slug,
                    is_builtin,
                    latest_revision,
                    version_mode,
                    pinned_revision,
                    enabled,
                    guard_overrides_json,
                    extra_guard_rules_json,
                )| SelfInspectionGovBindingRow {
                    binding_id,
                    workspace_id,
                    profile_id,
                    profile_slug,
                    is_builtin: is_builtin != 0,
                    latest_revision,
                    version_mode,
                    pinned_revision,
                    enabled: enabled != 0,
                    guard_overrides_json,
                    extra_guard_rules_json,
                },
            )
            .collect())
    }

    pub async fn list_self_inspection_shared_bindings(
        &self,
    ) -> TaskFlowResult<Vec<SelfInspectionSharedBindingRow>> {
        let rows: Vec<(String, String, String, String, String, String)> = sqlx::query_as(
            r#"
            SELECT binding_id, workspace_id, alias, source_kind, source_ref_id, created_at
            FROM workspace_shared_context_bindings
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(binding_id, workspace_id, alias, source_kind, source_ref_id, created_at)| {
                    SelfInspectionSharedBindingRow {
                        binding_id,
                        workspace_id,
                        alias,
                        source_kind,
                        source_ref_id,
                        created_at,
                    }
                },
            )
            .collect())
    }

    pub async fn list_self_inspection_context_exports(
        &self,
    ) -> TaskFlowResult<Vec<SelfInspectionExportRow>> {
        let rows: Vec<(String, i64, i64)> = sqlx::query_as(
            r#"
            SELECT workspace_id, enabled, files_export_revision
            FROM workspace_context_exports
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(workspace_id, enabled, files_export_revision)| SelfInspectionExportRow {
                    workspace_id,
                    enabled: enabled != 0,
                    files_export_revision,
                },
            )
            .collect())
    }

    pub async fn list_self_inspection_knowledge_packs(
        &self,
    ) -> TaskFlowResult<Vec<SelfInspectionPackRow>> {
        let rows: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT pack_id, slug, name, origin_metadata_json FROM shared_knowledge_packs",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(pack_id, slug, name, origin_metadata_json)| SelfInspectionPackRow {
                    pack_id,
                    slug,
                    name,
                    origin_metadata_json,
                },
            )
            .collect())
    }

    pub async fn list_context_refresh_jobs_in_window(
        &self,
        window_from: &str,
        window_to: &str,
    ) -> TaskFlowResult<Vec<SelfInspectionContextRefreshJobRow>> {
        let rows: Vec<(String, String, String, Option<String>, String)> = sqlx::query_as(
            r#"
            SELECT job_id, workspace_id, status, error_message, created_at
            FROM workspace_context_refresh_jobs
            WHERE created_at >= ? AND created_at <= ?
            "#,
        )
        .bind(window_from)
        .bind(window_to)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(job_id, workspace_id, status, error_message, created_at)| {
                    SelfInspectionContextRefreshJobRow {
                        job_id,
                        workspace_id,
                        status,
                        error_message,
                        created_at,
                    }
                },
            )
            .collect())
    }

    pub async fn list_failed_item_errors_in_window(
        &self,
        window_from: &str,
        window_to: &str,
    ) -> TaskFlowResult<Vec<SelfInspectionErrorSample>> {
        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            r#"
            SELECT workspace_id, item_id, last_error, updated_at
            FROM task_items
            WHERE status = 'FAILED'
              AND last_error IS NOT NULL
              AND TRIM(last_error) != ''
              AND updated_at >= ? AND updated_at <= ?
            "#,
        )
        .bind(window_from)
        .bind(window_to)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(
                |(workspace_id, item_id, last_error, updated_at)| SelfInspectionErrorSample {
                    workspace_id,
                    item_id,
                    last_error,
                    updated_at,
                },
            )
            .collect())
    }

    pub async fn query_node_idle_activity(
        &self,
        node_id: &str,
    ) -> TaskFlowResult<NodeIdleActivitySnapshot> {
        let active_workspaces: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*) FROM workspaces
            WHERE assigned_node_id = ?
              AND status IN ('ACTIVE', 'MIGRATING', 'UPDATING')
            "#,
        )
        .bind(node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        let active_items: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM task_items i
            INNER JOIN workspaces w ON w.workspace_id = i.workspace_id
            WHERE w.assigned_node_id = ?
              AND i.status IN ('RUNNING', 'AWAITING_INPUT')
            "#,
        )
        .bind(node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        let active_review_cycles: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM workspace_review_cycles r
            INNER JOIN workspaces w ON w.workspace_id = r.workspace_id
            WHERE w.assigned_node_id = ?
              AND r.status IN ('PENDING_REVIEW', 'REVIEWING', 'PENDING_REMEDIATE', 'REMEDIATING', 'REVERIFYING')
            "#,
        )
        .bind(node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        let active_refresh_jobs: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM workspace_context_refresh_jobs j
            INNER JOIN workspaces w ON w.workspace_id = j.workspace_id
            WHERE w.assigned_node_id = ?
              AND j.status IN ('QUEUED', 'RUNNING')
            "#,
        )
        .bind(node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        let active_update_jobs: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*) FROM update_jobs
            WHERE role = 'AGENT' AND target_id = ?
              AND COALESCE(job_mode, 'UPGRADE') != 'PRESTAGE'
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            "#,
        )
        .bind(node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        let latest_telemetry_at = self.latest_node_turn_telemetry_at(node_id).await?;
        Ok(NodeIdleActivitySnapshot {
            active_workspaces,
            active_items,
            active_review_cycles,
            active_refresh_jobs,
            active_update_jobs,
            latest_telemetry_at,
        })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn count_workspace_telemetry_events(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<i64> {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM workspace_turn_telemetry_events WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)
    }

    /// Ensures `TodoKind::ManualFollowup` / `TodoCreatedBy::SelfInspection` helper constants remain linked.
    pub fn self_inspection_todo_defaults() -> (TodoKind, TodoCreatedBy) {
        (TodoKind::ManualFollowup, TodoCreatedBy::SelfInspection)
    }

    #[doc(hidden)]
    pub async fn drop_queued_turns_table_for_in_memory_test(&self) -> TaskFlowResult<()> {
        let dbs: Vec<(i64, String, String)> = sqlx::query_as("PRAGMA database_list")
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        if dbs.is_empty() || dbs.iter().any(|(_, _, file)| !file.is_empty()) {
            return Err(TaskFlowError::InvalidRequest(
                "drop_queued_turns_table_for_in_memory_test requires sqlite::memory:".into(),
            ));
        }
        sqlx::query("DROP TABLE workspace_queued_turns")
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{
        CommitReason, CommitWorkspaceStateRequest, CreateTaskItemRequest, CreateWorkTaskRequest,
        CreateWorkspaceRequest, ExecutionDriverMode, GitRepoSource, GuardEnforcementMode,
        GuardRunEvidence, GuardRunStatus, InteractionTimeoutPolicy, SessionMode,
    };

    async fn setup_repo() -> (TaskFlowRepo, String, String, String) {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "si-test".into(),
                    owner_group: "default".into(),
                    common_goal: "test goal".into(),
                    retention_policy: Default::default(),
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "main".into(),
                    },
                    default_input_timeout: InteractionTimeoutPolicy::default(),
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P1,
                    required_slots: 1,
                    disk_quota_mb: 1024,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    work_dir: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();
        let task = repo
            .create_work_task(
                &ws.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "console".into(),
                    goal_description: String::new(),
                    priority: TaskPriority::P1,
                    task_params: json!({}),
                },
            )
            .await
            .unwrap();
        let item = repo
            .create_task_item(
                &ws.workspace_id,
                &task.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    name: "main".into(),
                    exec_type: "ACP_TURN".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({
                        "session_mode": SessionMode::MultiTurn,
                        "session_key": "main"
                    })),
                    exec_command: "hello".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    depends_on: vec![],
                    resumable: true,
                    cross_platform: false,
                },
            )
            .await
            .unwrap();
        // Put workspace in ACTIVE with instance_token so state commit accepts.
        sqlx::query(
            "UPDATE workspaces SET status = 'ACTIVE', current_epoch = 1, instance_token = 'tok-1' WHERE workspace_id = ?",
        )
        .bind(&ws.workspace_id)
        .execute(&repo.pool)
        .await
        .unwrap();
        (repo, ws.workspace_id, task.task_id, item.item_id)
    }

    #[tokio::test]
    async fn multiturn_appends_distinct_telemetry_events_and_prunes_at_500() {
        let (repo, ws_id, task_id, item_id) = setup_repo().await;
        for rev in 1..=3i64 {
            repo.commit_authoritative_state(
                &ws_id,
                CommitWorkspaceStateRequest {
                    epoch: 1,
                    context_revision: rev,
                    instance_token: "tok-1".into(),
                    git_branch: "main".into(),
                    git_commit_sha: format!("{rev:040x}"),
                    context_digest_sha256: format!("{rev:064x}"),
                    trigger_task_id: Some(task_id.clone()),
                    trigger_item_id: Some(item_id.clone()),
                    active_item_cursor: json!({ "turn_count": rev }),
                    purged_ephemeral_count: 0,
                    purged_ephemeral_paths: vec![],
                    committed_by_node: Some("N1".into()),
                    commit_reason: CommitReason::TaskOutcome,
                    item_status: Some(TaskItemStatus::SessionIdle),
                    item_progress_pct: Some(100),
                    structured_outcome: Some(json!({
                        "status": "idle",
                        "shared_ref_aliases": ["api-spec"]
                    })),
                    guard_runs: vec![
                        GuardRunEvidence {
                            rule_id: "r1".into(),
                            rule_name: "R1".into(),
                            source_profile_slug: "core".into(),
                            enforcement: GuardEnforcementMode::Required,
                            status: GuardRunStatus::Failed,
                            exit_code: Some(1),
                            duration_ms: 120,
                            matched_files: vec![],
                            repo_id: None,
                            output_tail_redacted: "[MISSING_TOOL:eslint] not found".into(),
                            executed_at: now_utc_ms_str(),
                            rule_fingerprint: Some("fp-r1".into()),
                            skip_reason: None,
                        },
                        GuardRunEvidence {
                            rule_id: "r-explicit-skip".into(),
                            rule_name: "R Explicit".into(),
                            source_profile_slug: "rust-workspace".into(),
                            enforcement: GuardEnforcementMode::Required,
                            status: GuardRunStatus::SkippedNoMatch,
                            exit_code: None,
                            duration_ms: 0,
                            matched_files: vec![],
                            repo_id: None,
                            output_tail_redacted: "skipped".into(),
                            executed_at: now_utc_ms_str(),
                            rule_fingerprint: Some("fp-exp".into()),
                            skip_reason: Some(taskflow_proto::GuardSkipReason::MarkerMismatch),
                        },
                        GuardRunEvidence {
                            rule_id: "r-legacy-mm".into(),
                            rule_name: "R Legacy MM".into(),
                            source_profile_slug: "rust-workspace".into(),
                            enforcement: GuardEnforcementMode::Required,
                            status: GuardRunStatus::SkippedNoMatch,
                            exit_code: None,
                            duration_ms: 0,
                            matched_files: vec![],
                            repo_id: None,
                            output_tail_redacted: "data repo does not match repo_marker_files"
                                .into(),
                            executed_at: now_utc_ms_str(),
                            rule_fingerprint: Some("fp-lmm".into()),
                            skip_reason: None,
                        },
                        GuardRunEvidence {
                            rule_id: "r-legacy-nc".into(),
                            rule_name: "R Legacy NC".into(),
                            source_profile_slug: "rust-workspace".into(),
                            enforcement: GuardEnforcementMode::Required,
                            status: GuardRunStatus::SkippedNoMatch,
                            exit_code: None,
                            duration_ms: 0,
                            matched_files: vec![],
                            repo_id: None,
                            output_tail_redacted: "no single-root data files matched file_globs"
                                .into(),
                            executed_at: now_utc_ms_str(),
                            rule_fingerprint: Some("fp-lnc".into()),
                            skip_reason: None,
                        },
                        GuardRunEvidence {
                            rule_id: "r-legacy-na".into(),
                            rule_name: "R Legacy NA".into(),
                            source_profile_slug: "rust-workspace".into(),
                            enforcement: GuardEnforcementMode::Required,
                            status: GuardRunStatus::SkippedNoMatch,
                            exit_code: None,
                            duration_ms: 0,
                            matched_files: vec![],
                            repo_id: None,
                            output_tail_redacted:
                                "only binary crate(s) touched; no lib target affected".into(),
                            executed_at: now_utc_ms_str(),
                            rule_fingerprint: Some("fp-lna".into()),
                            skip_reason: None,
                        },
                    ],
                    item_error: None,
                    data_repo_branch: None,
                    data_repo_commit_sha: None,
                    data_repos_snapshot: vec![],
                    data_repo_dirty_count: None,
                    data_repos_state: vec![],
                    runtime_seq: rev as u64,
                    item_status_already_reported: false,
                    turn_changed_files: vec![],
                    turn_telemetry: Some(TurnTelemetry {
                        reanchor_triggered: rev == 2,
                        reanchor_reasons: if rev == 2 {
                            vec!["turn_interval".into()]
                        } else {
                            vec![]
                        },
                        session_open_kind: "reused_live".into(),
                        t0_policy_folded_count: 5,
                        t1_matched_features_count: 2,
                        ..Default::default()
                    }),
                    diagnostic_snapshot: None,
                    data_repo_export_snapshots: Vec::new(),
                },
            )
            .await
            .unwrap();
        }
        let events = repo
            .list_turn_telemetry_events_for_workspace(&ws_id, 50)
            .await
            .unwrap();
        assert_eq!(events.len(), 3, "MultiTurn must append one event per turn");
        assert_eq!(
            events[0].guard_summaries[0].missing_tool.as_deref(),
            Some("eslint")
        );
        assert_eq!(events[0].guard_summaries[0].skip_reason, None);
        assert_eq!(
            events[0].guard_summaries[1].skip_reason,
            Some(taskflow_proto::GuardSkipReason::MarkerMismatch)
        );
        assert_eq!(
            events[0].guard_summaries[2].skip_reason,
            Some(taskflow_proto::GuardSkipReason::MarkerMismatch)
        );
        assert_eq!(
            events[0].guard_summaries[3].skip_reason,
            Some(taskflow_proto::GuardSkipReason::NoChangedFiles)
        );
        assert_eq!(
            events[0].guard_summaries[4].skip_reason,
            Some(taskflow_proto::GuardSkipReason::NoAffectedTarget)
        );
        assert_eq!(events[0].shared_ref_aliases, vec!["api-spec".to_string()]);
        assert!(events.iter().any(|e| e.telemetry.reanchor_triggered));
    }

    #[tokio::test]
    async fn draft_dedup_and_k2_auto_resolve_cascade_todo() {
        let (repo, ws_id, _task_id, _item_id) = setup_repo().await;
        let run1 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-26T00:00:00.000Z",
                "2026-12-27T00:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let mut findings = vec![SelfInspectionFinding {
            finding_fingerprint: "fp-test-001".into(),
            dimension: SelfInspectionDimension::Governance,
            code: "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED".into(),
            severity: SelfInspectionSeverity::P1,
            title: "Rule skipped".into(),
            summary: "Skipped across workspaces".into(),
            affected_workspace_ids: vec![ws_id.clone()],
            occurrences: 3,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: None,
            evidence: json!({}),
            status: SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        }];
        repo.reconcile_self_inspection_finding_states_after_run(
            &run1.run_id,
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T00:00:00.000Z",
            std::slice::from_ref(&ws_id),
            &mut findings,
        )
        .await
        .unwrap();

        // Create draft & verify duplicate active draft is rejected with Conflict.
        let did = repo
            .create_self_inspection_draft_atomic(CreateSelfInspectionDraftInput {
                finding_fingerprint: "fp-test-001".into(),
                workspace_id: ws_id.clone(),
                title: "Fix skipped rule".into(),
                summary: "Summary".into(),
                raw_content: "Details".into(),
                priority: TaskPriority::P1,
                kind: DraftKind::Issue,
                tags: vec!["self-inspection".into()],
                extra_finding_fingerprints: Vec::new(),
                external_ref_override: None,
                auto_created: true,
            })
            .await
            .unwrap();
        let dup_err = repo
            .create_self_inspection_draft_atomic(CreateSelfInspectionDraftInput {
                finding_fingerprint: "fp-test-001".into(),
                workspace_id: ws_id.clone(),
                title: "Dup".into(),
                summary: "Dup".into(),
                raw_content: "Dup".into(),
                priority: TaskPriority::P1,
                kind: DraftKind::Issue,
                tags: vec![],
                extra_finding_fingerprints: Vec::new(),
                external_ref_override: None,
                auto_created: false,
            })
            .await
            .unwrap_err();
        assert!(matches!(dup_err, TaskFlowError::Conflict(_)));

        // Verify draft is TRIAGED + DONE + SELF_INSPECTION + locked fields.
        let (src, st, ts, tp, locked): (String, String, String, Option<String>, String) =
            sqlx::query_as(
                "SELECT source, status, triage_status, triage_provider, user_locked_fields_json FROM draft_entries WHERE draft_id = ?",
            )
            .bind(&did)
            .fetch_one(&repo.pool)
            .await
            .unwrap();
        assert_eq!(src, "SELF_INSPECTION");
        assert_eq!(st, "TRIAGED");
        assert_eq!(ts, "DONE");
        assert_eq!(tp.as_deref(), Some("self_inspection"));
        assert!(locked.contains("matched_workspace_id"));

        // Create a second OPEN finding with a ManualFollowup todo so we verify:
        // (1) DRAFT_CREATED (fp-test-001) is NOT auto-resolved while its draft is active;
        // (2) OPEN (fp-test-002) IS auto-resolved after K=2 clean covered scheduled scans and cascades todo closure.
        let mut findings_open = vec![SelfInspectionFinding {
            finding_fingerprint: "fp-test-002".into(),
            dimension: SelfInspectionDimension::Governance,
            code: "PINNED_REVISION_DEBT".into(),
            severity: SelfInspectionSeverity::P2,
            title: "Pinned debt".into(),
            summary: "Behind latest".into(),
            affected_workspace_ids: vec![ws_id.clone()],
            occurrences: 1,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: None,
            evidence: json!({}),
            status: SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        }];
        repo.reconcile_self_inspection_finding_states_after_run(
            &run1.run_id,
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T00:00:00.000Z",
            std::slice::from_ref(&ws_id),
            &mut findings_open,
        )
        .await
        .unwrap();
        // Persist run1's findings_json as production execute_stage1_run does so subsequent
        // scheduled coverage lookups resolve affected_workspace_ids authoritatively.
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: run1.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![ws_id.clone()],
            active_turns_count: 1,
            stage1_health_score: 80,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::Off,
            stage2_status: SelfInspectionStage2Status::Skipped,
            stage2_job_id: None,
            stage2_summary: None,
            findings: vec![findings[0].clone(), findings_open[0].clone()],
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 1,
        })
        .await
        .unwrap();

        repo.create_or_dedup_workspace_todo(crate::CreateWorkspaceTodoInput {
            workspace_id: ws_id.clone(),
            kind: TodoKind::ManualFollowup,
            priority: TaskPriority::P1,
            title: "Check rule".into(),
            summary: "Summary".into(),
            options: vec!["打开治理诊断".into()],
            session_key: "main".into(),
            task_id: None,
            item_id: None,
            turn_index: None,
            draft_id: None,
            dedup_key: "self-inspect:fp-test-002".into(),
            created_by: TodoCreatedBy::SelfInspection,
        })
        .await
        .unwrap();

        let run2 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-27T00:00:00.000Z",
                "2026-12-27T06:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let o1 = repo
            .reconcile_self_inspection_finding_states_after_run(
                &run2.run_id,
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-27T06:00:00.000Z",
                std::slice::from_ref(&ws_id),
                &mut [],
            )
            .await
            .unwrap();
        assert!(o1.resolved_fingerprints.is_empty());

        let run3 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-27T06:00:00.000Z",
                "2026-12-27T12:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let o2 = repo
            .reconcile_self_inspection_finding_states_after_run(
                &run3.run_id,
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-27T12:00:00.000Z",
                std::slice::from_ref(&ws_id),
                &mut [],
            )
            .await
            .unwrap();
        assert_eq!(o2.resolved_fingerprints, vec!["fp-test-002".to_string()]);
        assert_eq!(o2.cascade_closed_todo_ids.len(), 1);
        let draft_st = repo
            .get_self_inspection_finding_state("fp-test-001")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(draft_st.status, SelfInspectionFindingStatus::DraftCreated);
    }

    #[tokio::test]
    async fn run_retention_prunes_beyond_90_unreferenced_runs() {
        let (repo, _ws_id, _task_id, _item_id) = setup_repo().await;
        for i in 0..95usize {
            let run = repo
                .create_self_inspection_run(
                    SelfInspectionTriggerKind::Manual,
                    "2026-12-26T00:00:00.000Z",
                    "2026-12-27T00:00:00.000Z",
                    SelfInspectionStage2Mode::Off,
                )
                .await
                .unwrap();
            repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
                run_id: run.run_id,
                status: SelfInspectionRunStatus::Completed,
                inspected_workspace_ids: vec![],
                active_turns_count: i as i64,
                stage1_health_score: 100,
                stage1_metrics: json!({}),
                stage2_mode: SelfInspectionStage2Mode::Off,
                stage2_status: SelfInspectionStage2Status::Skipped,
                stage2_job_id: None,
                stage2_summary: None,
                findings: vec![],
                auto_actions: vec![],
                warnings: vec![],
                error_message: None,
                duration_ms: 1,
            })
            .await
            .unwrap();
        }
        let list = repo.list_self_inspection_runs(200, 0).await.unwrap();
        assert_eq!(list.total, MAX_SELF_INSPECTION_RUNS_RETAINED as i64);
    }

    #[tokio::test]
    async fn finish_self_inspection_run_cas_blocks_terminal_resurrection() {
        let (repo, _ws_id, _task_id, _item_id) = setup_repo().await;

        // 1. RUNNING_STAGE1 -> CANCELLED blocks late COMPLETED overwrite.
        let run_cancel = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-26T00:00:00.000Z",
                "2026-12-27T00:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let cancelled = repo
            .finish_self_inspection_run(FinishSelfInspectionRunInput {
                run_id: run_cancel.run_id.clone(),
                status: SelfInspectionRunStatus::Cancelled,
                inspected_workspace_ids: vec![],
                active_turns_count: 0,
                stage1_health_score: 100,
                stage1_metrics: json!({}),
                stage2_mode: SelfInspectionStage2Mode::Off,
                stage2_status: SelfInspectionStage2Status::Skipped,
                stage2_job_id: None,
                stage2_summary: None,
                findings: vec![],
                auto_actions: vec![],
                warnings: vec![],
                error_message: Some("cancelled by administrator".into()),
                duration_ms: 5,
            })
            .await
            .unwrap();
        assert_eq!(cancelled.status, SelfInspectionRunStatus::Cancelled);

        let late_complete = repo
            .finish_self_inspection_run(FinishSelfInspectionRunInput {
                run_id: run_cancel.run_id.clone(),
                status: SelfInspectionRunStatus::Completed,
                inspected_workspace_ids: vec!["WS-1".into()],
                active_turns_count: 9,
                stage1_health_score: 40,
                stage1_metrics: json!({ "late": true }),
                stage2_mode: SelfInspectionStage2Mode::Off,
                stage2_status: SelfInspectionStage2Status::Skipped,
                stage2_job_id: None,
                stage2_summary: None,
                findings: vec![],
                auto_actions: vec![],
                warnings: vec![],
                error_message: None,
                duration_ms: 99,
            })
            .await
            .unwrap();
        assert_eq!(late_complete.status, SelfInspectionRunStatus::Cancelled);
        assert_eq!(
            late_complete.error_message.as_deref(),
            Some("cancelled by administrator")
        );
        assert_eq!(late_complete.active_turns_count, 0);

        // 2. RUNNING_STAGE1 -> COMPLETED blocks late CANCELLED overwrite.
        let run_done = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-26T00:00:00.000Z",
                "2026-12-27T00:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let completed = repo
            .finish_self_inspection_run(FinishSelfInspectionRunInput {
                run_id: run_done.run_id.clone(),
                status: SelfInspectionRunStatus::Completed,
                inspected_workspace_ids: vec!["WS-1".into()],
                active_turns_count: 3,
                stage1_health_score: 90,
                stage1_metrics: json!({}),
                stage2_mode: SelfInspectionStage2Mode::Off,
                stage2_status: SelfInspectionStage2Status::Skipped,
                stage2_job_id: None,
                stage2_summary: None,
                findings: vec![],
                auto_actions: vec![],
                warnings: vec![],
                error_message: None,
                duration_ms: 10,
            })
            .await
            .unwrap();
        assert_eq!(completed.status, SelfInspectionRunStatus::Completed);

        let late_cancel = repo
            .finish_self_inspection_run(FinishSelfInspectionRunInput {
                run_id: run_done.run_id.clone(),
                status: SelfInspectionRunStatus::Cancelled,
                inspected_workspace_ids: vec![],
                active_turns_count: 0,
                stage1_health_score: 100,
                stage1_metrics: json!({}),
                stage2_mode: SelfInspectionStage2Mode::Off,
                stage2_status: SelfInspectionStage2Status::Skipped,
                stage2_job_id: None,
                stage2_summary: None,
                findings: vec![],
                auto_actions: vec![],
                warnings: vec![],
                error_message: Some("too late".into()),
                duration_ms: 11,
            })
            .await
            .unwrap();
        assert_eq!(late_cancel.status, SelfInspectionRunStatus::Completed);
        assert!(late_cancel.error_message.is_none());
    }

    #[tokio::test]
    async fn k2_auto_resolve_requires_all_affected_workspaces_and_fail_closed_when_missing() {
        let (repo, ws_a, _task_id, _item_id) = setup_repo().await;
        let ws_b = "WS-BETA-COV".to_string();

        let mk_finding = |fp: &str, code: &str, ws: Vec<String>| SelfInspectionFinding {
            finding_fingerprint: fp.into(),
            dimension: SelfInspectionDimension::Governance,
            code: code.into(),
            severity: SelfInspectionSeverity::P1,
            title: fp.into(),
            summary: fp.into(),
            affected_workspace_ids: ws,
            occurrences: 2,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: None,
            evidence: json!({}),
            status: SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        };

        let run1 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-26T00:00:00.000Z",
                "2026-12-27T00:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let mut init_findings = vec![
            mk_finding(
                "fp-cross",
                "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED",
                vec![ws_a.clone(), ws_b.clone()],
            ),
            mk_finding("fp-cluster", "REVIEW_STALL_OR_ABORT_SPIKE", vec![]),
            mk_finding(
                "fp-missing",
                "PLATFORM_CROSS_WS_INTERNAL_ERROR",
                vec![ws_a.clone()],
            ),
        ];
        repo.reconcile_self_inspection_finding_states_after_run(
            &run1.run_id,
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T00:00:00.000Z",
            &[ws_a.clone(), ws_b.clone()],
            &mut init_findings,
        )
        .await
        .unwrap();
        // Deliberately omit fp-missing from persisted findings_json to simulate missing lookup.
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: run1.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![ws_a.clone(), ws_b.clone()],
            active_turns_count: 2,
            stage1_health_score: 50,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::Off,
            stage2_status: SelfInspectionStage2Status::Skipped,
            stage2_job_id: None,
            stage2_summary: None,
            findings: vec![init_findings[0].clone(), init_findings[1].clone()],
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 1,
        })
        .await
        .unwrap();

        let todo_res = repo
            .create_or_dedup_workspace_todo(crate::CreateWorkspaceTodoInput {
                workspace_id: ws_a.clone(),
                kind: TodoKind::ManualFollowup,
                priority: TaskPriority::P1,
                title: "Cross-ws rule".into(),
                summary: "Summary".into(),
                options: vec!["打开治理诊断".into()],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: "self-inspect:fp-cross".into(),
                created_by: TodoCreatedBy::SelfInspection,
            })
            .await
            .unwrap();

        // 1. Two clean runs covering ZERO workspaces must NOT resolve fp-cross, fp-cluster, or fp-missing.
        for hour in [1, 2] {
            let r = repo
                .create_self_inspection_run(
                    SelfInspectionTriggerKind::Scheduled,
                    "2026-12-27T00:00:00.000Z",
                    &format!("2026-12-27T0{hour}:00:00.000Z"),
                    SelfInspectionStage2Mode::Off,
                )
                .await
                .unwrap();
            let o = repo
                .reconcile_self_inspection_finding_states_after_run(
                    &r.run_id,
                    SelfInspectionTriggerKind::Scheduled,
                    &format!("2026-12-27T0{hour}:00:00.000Z"),
                    &[],
                    &mut [],
                )
                .await
                .unwrap();
            assert!(o.resolved_fingerprints.is_empty());
        }
        assert_eq!(
            repo.get_self_inspection_finding_state("fp-cluster")
                .await
                .unwrap()
                .unwrap()
                .status,
            SelfInspectionFindingStatus::Open
        );

        // 2. Two clean runs covering ONLY ws_a must NOT resolve fp-cross (needs BOTH ws_a & ws_b)
        // or fp-missing (fail-closed), while fp-cluster (empty affected_ws + non-empty inspected) resolves.
        for hour in [3, 4] {
            let r = repo
                .create_self_inspection_run(
                    SelfInspectionTriggerKind::Scheduled,
                    "2026-12-27T02:00:00.000Z",
                    &format!("2026-12-27T0{hour}:00:00.000Z"),
                    SelfInspectionStage2Mode::Off,
                )
                .await
                .unwrap();
            let o = repo
                .reconcile_self_inspection_finding_states_after_run(
                    &r.run_id,
                    SelfInspectionTriggerKind::Scheduled,
                    &format!("2026-12-27T0{hour}:00:00.000Z"),
                    std::slice::from_ref(&ws_a),
                    &mut [],
                )
                .await
                .unwrap();
            if hour == 4 {
                assert_eq!(o.resolved_fingerprints, vec!["fp-cluster".to_string()]);
            } else {
                assert!(o.resolved_fingerprints.is_empty());
            }
        }
        let cross_after_partial = repo
            .get_self_inspection_finding_state("fp-cross")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            cross_after_partial.status,
            SelfInspectionFindingStatus::Open
        );
        assert_eq!(cross_after_partial.consecutive_missed_runs, 0);
        let missing_after_partial = repo
            .get_self_inspection_finding_state("fp-missing")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            missing_after_partial.status,
            SelfInspectionFindingStatus::Open
        );
        assert_eq!(missing_after_partial.consecutive_missed_runs, 0);
        let todo_status: String =
            sqlx::query_scalar("SELECT status FROM workspace_todos WHERE todo_id = ?")
                .bind(&todo_res.record.todo_id)
                .fetch_one(&repo.pool)
                .await
                .unwrap();
        assert_eq!(todo_status, "OPEN");

        // 3. Two clean runs covering BOTH ws_a and ws_b resolve fp-cross and cascade close its todo,
        // while fp-missing still stays OPEN (fail-closed).
        for hour in [5, 6] {
            let r = repo
                .create_self_inspection_run(
                    SelfInspectionTriggerKind::Scheduled,
                    "2026-12-27T04:00:00.000Z",
                    &format!("2026-12-27T0{hour}:00:00.000Z"),
                    SelfInspectionStage2Mode::Off,
                )
                .await
                .unwrap();
            let o = repo
                .reconcile_self_inspection_finding_states_after_run(
                    &r.run_id,
                    SelfInspectionTriggerKind::Scheduled,
                    &format!("2026-12-27T0{hour}:00:00.000Z"),
                    &[ws_a.clone(), ws_b.clone()],
                    &mut [],
                )
                .await
                .unwrap();
            if hour == 6 {
                assert_eq!(o.resolved_fingerprints, vec!["fp-cross".to_string()]);
                assert_eq!(
                    o.cascade_closed_todo_ids,
                    vec![todo_res.record.todo_id.clone()]
                );
            } else {
                assert!(o.resolved_fingerprints.is_empty());
            }
        }
        assert_eq!(
            repo.get_self_inspection_finding_state("fp-missing")
                .await
                .unwrap()
                .unwrap()
                .status,
            SelfInspectionFindingStatus::Open
        );
    }

    #[tokio::test]
    async fn merge_workspace_diagnostic_snapshot_preserves_fields() {
        let (repo, ws_a, _task_id, _item_id) = setup_repo().await;
        repo.merge_workspace_diagnostic_snapshot(&ws_a, Some(1024), Some(2048), None)
            .await
            .unwrap();
        repo.merge_workspace_diagnostic_snapshot(&ws_a, None, None, Some(5))
            .await
            .unwrap();
        let ws_rows = repo.list_self_inspection_workspaces().await.unwrap();
        let row = ws_rows
            .into_iter()
            .find(|w| w.workspace_id == ws_a)
            .unwrap();
        let snap = row.last_diagnostic_snapshot.expect("snapshot must persist");
        assert_eq!(snap.tmp_dir_bytes, Some(1024));
        assert_eq!(snap.git_dir_bytes, Some(2048));
        assert_eq!(snap.unassigned_core_docs_count, Some(5));
        assert!(!snap.captured_at.is_empty());
    }

    #[tokio::test]
    async fn phase3_stage2_cas_superseded_startup_recovery_and_vault_secrets() {
        let (repo, _ws_a, _task_id, _item_id) = setup_repo().await;

        // 1. Create a DEFERRED_BUSY run and point pending_stage2_run_id to it.
        let r_def = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-27T00:00:00.000Z",
                "2026-12-27T06:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: r_def.run_id.clone(),
            status: SelfInspectionRunStatus::PartialStage1Only,
            inspected_workspace_ids: vec![],
            active_turns_count: 0,
            stage1_health_score: 90,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            stage2_status: SelfInspectionStage2Status::DeferredBusy,
            stage2_job_id: None,
            stage2_summary: None,
            findings: vec![],
            auto_actions: vec![],
            warnings: vec!["busy".into()],
            error_message: None,
            duration_ms: 10,
        })
        .await
        .unwrap();
        repo.set_pending_stage2_run_id(Some(&r_def.run_id))
            .await
            .unwrap();

        // 2. Startup recovery preserves valid DEFERRED_BUSY pending slot while failing orphaned RUNNING_STAGE2.
        let r_orphan = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-27T01:00:00.000Z",
                "2026-12-27T06:00:00.000Z",
                SelfInspectionStage2Mode::LlmApi,
            )
            .await
            .unwrap();
        assert!(
            repo.begin_self_inspection_stage2(
                &r_orphan.run_id,
                SelfInspectionStage2Mode::LlmApi,
                Some("SIA-ORPHAN")
            )
            .await
            .unwrap()
        );
        let recovered = repo
            .recover_orphaned_self_inspection_runs_on_startup()
            .await
            .unwrap();
        assert_eq!(recovered, 1);
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .as_deref(),
            Some(r_def.run_id.as_str())
        );

        // 3. mark_self_inspection_run_stage2_superseded transitions DEFERRED_BUSY -> SUPERSEDED once.
        assert!(
            repo.mark_self_inspection_run_stage2_superseded(
                &r_def.run_id,
                SelfInspectionStage2Status::Superseded,
                Some("superseded by newer run")
            )
            .await
            .unwrap()
        );
        assert!(
            !repo
                .mark_self_inspection_run_stage2_superseded(
                    &r_def.run_id,
                    SelfInspectionStage2Status::Skipped,
                    None
                )
                .await
                .unwrap()
        );
        // Startup recovery now clears stale pending_stage2_run_id because status is SUPERSEDED.
        let _ = repo
            .recover_orphaned_self_inspection_runs_on_startup()
            .await
            .unwrap();
        assert!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .is_none()
        );

        // 3b. Registering DEFERRED_BUSY run1, finishing newer run2 with Completed+Skipped preserves run1;
        //     finishing newer run3 with Completed+Completed supersedes run1 and clears pending slot.
        let r_pend = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-27T02:00:00.000Z",
                "2026-12-27T06:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        repo.finish_self_inspection_run_registering_pending_stage2(FinishSelfInspectionRunInput {
            run_id: r_pend.run_id.clone(),
            status: SelfInspectionRunStatus::PartialStage1Only,
            inspected_workspace_ids: vec![],
            active_turns_count: 0,
            stage1_health_score: 88,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            stage2_status: SelfInspectionStage2Status::DeferredBusy,
            stage2_job_id: None,
            stage2_summary: None,
            findings: vec![],
            auto_actions: vec![],
            warnings: vec!["quiet window".into()],
            error_message: None,
            duration_ms: 10,
        })
        .await
        .unwrap();
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .as_deref(),
            Some(r_pend.run_id.as_str())
        );

        let r_skip = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-27T02:10:00.000Z",
                "2026-12-27T06:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: r_skip.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![],
            active_turns_count: 0,
            stage1_health_score: 90,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            stage2_status: SelfInspectionStage2Status::Skipped,
            stage2_job_id: None,
            stage2_summary: None,
            findings: vec![],
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 10,
        })
        .await
        .unwrap();
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .as_deref(),
            Some(r_pend.run_id.as_str()),
            "Stage-1-only Completed+Skipped run must preserve pending_stage2_run_id"
        );

        let r_done = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-27T02:20:00.000Z",
                "2026-12-27T06:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: r_done.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![],
            active_turns_count: 0,
            stage1_health_score: 92,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            stage2_status: SelfInspectionStage2Status::Completed,
            stage2_job_id: Some("SIA-DONE".into()),
            stage2_summary: Some(json!({ "executive_summary": "ok" })),
            findings: vec![],
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 20,
        })
        .await
        .unwrap();
        assert!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .is_none(),
            "Completed+Completed run must clear pending_stage2_run_id"
        );
        let r_pend_after = repo
            .get_self_inspection_run(&r_pend.run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            r_pend_after.stage2_status,
            SelfInspectionStage2Status::Superseded
        );
        assert!(
            r_pend_after
                .warnings
                .iter()
                .any(|w| w.contains("已被更新的 Stage 2 深度自检覆盖。"))
        );

        // 4. begin_self_inspection_stage2 transitions PARTIAL_STAGE1_ONLY -> RUNNING_STAGE2 and resets counter.
        assert!(
            repo.begin_self_inspection_stage2(
                &r_def.run_id,
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
                Some("SIA-RESUME")
            )
            .await
            .unwrap()
        );
        let resumed = repo
            .get_self_inspection_run(&r_def.run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.status, SelfInspectionRunStatus::RunningStage2);
        assert_eq!(resumed.stage2_status, SelfInspectionStage2Status::Running);
        assert_eq!(resumed.stage2_job_id.as_deref(), Some("SIA-RESUME"));

        repo.advance_self_inspection_watermark_and_snapshot(
            "2026-12-27T06:00:00.000Z",
            &BTreeMap::new(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .stage1_runs_since_deep_review,
            1
        );
        repo.reset_stage1_runs_since_deep_review().await.unwrap();
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .stage1_runs_since_deep_review,
            0
        );

        // 5. list_all_vault_redaction_secrets decrypts Password, ApiToken, and KvSecret values.
        repo.create_credential(taskflow_proto::CreateCredentialRequest {
            credential_id: None,
            name: "api-cred".into(),
            owner_group: "default".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "vault-api-token-xyz987".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
        repo.create_credential(taskflow_proto::CreateCredentialRequest {
            credential_id: None,
            name: "pw-cred".into(),
            owner_group: "default".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::Password {
                username: "admin".into(),
                password: "vault-password-abc123".into(),
            },
        })
        .await
        .unwrap();
        let mut kv = BTreeMap::new();
        kv.insert("WEBHOOK_SECRET".into(), "vault-kv-secret-456".into());
        repo.create_credential(taskflow_proto::CreateCredentialRequest {
            credential_id: None,
            name: "kv-cred".into(),
            owner_group: "default".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::KvSecret { entries: kv },
        })
        .await
        .unwrap();

        let secrets = repo.list_all_vault_redaction_secrets().await.unwrap();
        assert!(secrets.contains(&"vault-api-token-xyz987".to_string()));
        assert!(secrets.contains(&"vault-password-abc123".to_string()));
        assert!(secrets.contains(&"vault-kv-secret-456".to_string()));
        assert_eq!(repo.count_active_cluster_workspaces().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn rcy_7a60_f01_stage1_snapshot_persists_before_stage2_and_normalizes_running() {
        let (repo, ws_a, _task_id, _item_id) = setup_repo().await;
        let run = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-27T00:00:00.000Z",
                "2026-12-27T06:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        let finding = SelfInspectionFinding {
            finding_fingerprint: "fp-snap-1".into(),
            dimension: SelfInspectionDimension::Governance,
            code: "RULE_TEST".into(),
            severity: SelfInspectionSeverity::P1,
            title: "Snap Finding".into(),
            summary: "Persisted before Stage 2".into(),
            affected_workspace_ids: vec![ws_a.clone()],
            occurrences: 2,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: Some("OPEN_GOV_PROMOTE".into()),
            evidence: json!({}),
            status: SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        };
        assert!(
            repo.save_self_inspection_stage1_snapshot(SaveSelfInspectionStage1SnapshotInput {
                run_id: run.run_id.clone(),
                inspected_workspace_ids: vec![ws_a.clone()],
                active_turns_count: 9,
                stage1_health_score: 77,
                stage1_metrics: json!({ "turns": 9 }),
                findings: vec![finding.clone()],
                warnings: vec!["w1".into()],
            })
            .await
            .unwrap()
        );
        assert!(
            repo.begin_self_inspection_stage2(
                &run.run_id,
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
                Some("SIA-1"),
            )
            .await
            .unwrap()
        );
        // Terminal CANCELLED with stage2_status=Running must coerce away from Running and keep snapshot.
        let cancelled = repo
            .finish_self_inspection_run(FinishSelfInspectionRunInput {
                run_id: run.run_id.clone(),
                status: SelfInspectionRunStatus::Cancelled,
                inspected_workspace_ids: vec![ws_a.clone()],
                active_turns_count: 9,
                stage1_health_score: 77,
                stage1_metrics: json!({ "turns": 9 }),
                stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
                stage2_status: SelfInspectionStage2Status::Running,
                stage2_job_id: Some("SIA-1".into()),
                stage2_summary: None,
                findings: vec![finding],
                auto_actions: vec![],
                warnings: vec!["w1".into()],
                error_message: Some("cancelled".into()),
                duration_ms: 15,
            })
            .await
            .unwrap();
        assert_eq!(cancelled.status, SelfInspectionRunStatus::Cancelled);
        assert_eq!(cancelled.stage2_status, SelfInspectionStage2Status::Skipped);
        assert_eq!(cancelled.findings.len(), 1);
        assert_eq!(cancelled.stage1_health_score, 77);
        assert_eq!(cancelled.active_turns_count, 9);
    }

    #[tokio::test]
    async fn finish_self_inspection_run_registering_pending_stage2_is_atomic_and_skips_cancelled() {
        let (repo, _ws_a, _task_id, _item_id) = setup_repo().await;

        let mk_input = |run_id: String,
                        status: SelfInspectionRunStatus,
                        stage2: SelfInspectionStage2Status| {
            FinishSelfInspectionRunInput {
                run_id,
                status,
                inspected_workspace_ids: vec![],
                active_turns_count: 1,
                stage1_health_score: 92,
                stage1_metrics: json!({}),
                stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
                stage2_status: stage2,
                stage2_job_id: None,
                stage2_summary: None,
                findings: vec![],
                auto_actions: vec![],
                warnings: vec![],
                error_message: None,
                duration_ms: 10,
            }
        };

        let r1 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-29T00:00:00.000Z",
                "2026-12-29T06:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        let r1_done = repo
            .finish_self_inspection_run_registering_pending_stage2(mk_input(
                r1.run_id.clone(),
                SelfInspectionRunStatus::PartialStage1Only,
                SelfInspectionStage2Status::DeferredBusy,
            ))
            .await
            .unwrap();
        assert_eq!(
            r1_done.stage2_status,
            SelfInspectionStage2Status::DeferredBusy
        );
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .as_deref(),
            Some(r1.run_id.as_str())
        );

        // Finishing r2 atomically supersedes r1 and updates pending_stage2_run_id in one write tx.
        let r2 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-29T01:00:00.000Z",
                "2026-12-29T07:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        let r2_done = repo
            .finish_self_inspection_run_registering_pending_stage2(mk_input(
                r2.run_id.clone(),
                SelfInspectionRunStatus::PartialStage1Only,
                SelfInspectionStage2Status::DeferredBusy,
            ))
            .await
            .unwrap();
        assert_eq!(
            r2_done.stage2_status,
            SelfInspectionStage2Status::DeferredBusy
        );
        let r1_after = repo
            .get_self_inspection_run(&r1.run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            r1_after.stage2_status,
            SelfInspectionStage2Status::Superseded
        );
        assert!(
            r1_after
                .warnings
                .iter()
                .any(|w| w == "已被更新的自检运行覆盖。"),
            "expected supersede warning, got {:?}",
            r1_after.warnings
        );
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .as_deref(),
            Some(r2.run_id.as_str())
        );

        // A concurrently cancelled run (rows_affected == 0) must NOT supersede r2 or hijack pending slot.
        let r3 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-29T02:00:00.000Z",
                "2026-12-29T08:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        repo.finish_self_inspection_run(mk_input(
            r3.run_id.clone(),
            SelfInspectionRunStatus::Cancelled,
            SelfInspectionStage2Status::Skipped,
        ))
        .await
        .unwrap();
        let _ = repo
            .finish_self_inspection_run_registering_pending_stage2(mk_input(
                r3.run_id.clone(),
                SelfInspectionRunStatus::PartialStage1Only,
                SelfInspectionStage2Status::DeferredBusy,
            ))
            .await
            .unwrap();
        let r2_still = repo
            .get_self_inspection_run(&r2.run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            r2_still.stage2_status,
            SelfInspectionStage2Status::DeferredBusy
        );
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .as_deref(),
            Some(r2.run_id.as_str())
        );

        // A live RUNNING_STAGE1 run finished as Cancelled + DeferredBusy (rows_affected == 1)
        // must normalize stage2_status to Skipped and must NOT supersede r2 or hijack pending slot.
        let r4 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-29T03:00:00.000Z",
                "2026-12-29T09:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        let r4_done = repo
            .finish_self_inspection_run_registering_pending_stage2(mk_input(
                r4.run_id.clone(),
                SelfInspectionRunStatus::Cancelled,
                SelfInspectionStage2Status::DeferredBusy,
            ))
            .await
            .unwrap();
        assert_eq!(r4_done.status, SelfInspectionRunStatus::Cancelled);
        assert_eq!(r4_done.stage2_status, SelfInspectionStage2Status::Skipped);
        let r2_after_r4 = repo
            .get_self_inspection_run(&r2.run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            r2_after_r4.stage2_status,
            SelfInspectionStage2Status::DeferredBusy
        );
        assert_eq!(
            repo.get_or_init_self_inspection_settings()
                .await
                .unwrap()
                .pending_stage2_run_id
                .as_deref(),
            Some(r2.run_id.as_str())
        );
    }

    #[tokio::test]
    async fn s02_manual_overlap_guard_prevents_sliding_window_inflation() {
        let (repo, ws_id, _task_id, _item_id) = setup_repo().await;
        let mk_finding = || {
            vec![SelfInspectionFinding {
                finding_fingerprint: "fp-s02".into(),
                dimension: SelfInspectionDimension::Governance,
                code: "T2_INDEX_DOCS_BLOAT".into(),
                severity: SelfInspectionSeverity::P2,
                title: "T2 bloat".into(),
                summary: "s".into(),
                affected_workspace_ids: vec![ws_id.clone()],
                occurrences: 1,
                classification: None,
                confidence: None,
                evidence_refs: vec![],
                recommended_action: None,
                evidence: json!({}),
                status: SelfInspectionFindingStatus::Open,
                snoozed_until: None,
                note: None,
                linked_draft_id: None,
                linked_todo_id: None,
                reopened_from_draft_id: None,
                occurrence_count: 1,
            }]
        };

        let r1 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-30T02:00:00.000Z",
                "2026-12-31T02:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let mut f1 = mk_finding();
        repo.reconcile_self_inspection_finding_states_after_run_with_context(
            &r1.run_id,
            SelfInspectionTriggerKind::Manual,
            "2026-12-31T02:00:00.000Z",
            std::slice::from_ref(&ws_id),
            &mut f1,
            &ReconcileFindingsContext {
                window_from: Some("2026-12-30T02:00:00.000Z"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(f1[0].occurrence_count, 1);

        // 25 seconds later: window_to advanced, but window_from < prev_window_to -> MUST NOT increment.
        let r2 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-30T02:00:25.000Z",
                "2026-12-31T02:00:25.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let mut f2 = mk_finding();
        repo.reconcile_self_inspection_finding_states_after_run_with_context(
            &r2.run_id,
            SelfInspectionTriggerKind::Manual,
            "2026-12-31T02:00:25.000Z",
            std::slice::from_ref(&ws_id),
            &mut f2,
            &ReconcileFindingsContext {
                window_from: Some("2026-12-30T02:00:25.000Z"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(f2[0].occurrence_count, 1);
        assert_eq!(
            repo.get_self_inspection_finding_state("fp-s02")
                .await
                .unwrap()
                .unwrap()
                .last_seen_window_to
                .as_deref(),
            Some("2026-12-31T02:00:00.000Z"),
            "overlapping manual run must not ratchet last_seen_window_to forward"
        );

        // Full disjoint window (window_from >= prev_window_to) MUST increment occurrence_count.
        let r3 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-31T02:00:00.000Z",
                "2027-01-01T02:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let mut f3 = mk_finding();
        repo.reconcile_self_inspection_finding_states_after_run_with_context(
            &r3.run_id,
            SelfInspectionTriggerKind::Manual,
            "2027-01-01T02:00:00.000Z",
            std::slice::from_ref(&ws_id),
            &mut f3,
            &ReconcileFindingsContext {
                window_from: Some("2026-12-31T02:00:00.000Z"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(f3[0].occurrence_count, 2);
    }

    #[tokio::test]
    async fn s03_authoritative_refutation_disjoint_manual_and_retired_ws_converge_todos() {
        let (repo, ws_a, _task_id, _item_id) = setup_repo().await;
        let ws_b = "WS-S03-B".to_string();
        let ws_retired = "WS-S03-RETIRED".to_string();
        let now = "2026-12-27T00:00:00Z";
        for wid in [&ws_b, &ws_retired] {
            sqlx::query(
                r#"
                INSERT INTO workspaces (
                    workspace_id, name, work_dir, owner_group, common_goal, retention_policy_json,
                    git_source_json, status, current_epoch, context_revision, created_at, updated_at
                ) VALUES (?, ?, ?, 'core', 'g', '{"mode":"CONTEXT_ONLY"}', '{"type":"BUILTIN_MANAGED","base_ref":"master"}', 'IDLE', 1, 0, ?, ?)
                "#,
            )
            .bind(wid)
            .bind(wid)
            .bind(wid.to_lowercase())
            .bind(now)
            .bind(now)
            .execute(&repo.pool)
            .await
            .unwrap();
        }

        let mk =
            |fp: &str, code: &str, ws: Vec<String>, ev: serde_json::Value| SelfInspectionFinding {
                finding_fingerprint: fp.into(),
                dimension: SelfInspectionDimension::Governance,
                code: code.into(),
                severity: SelfInspectionSeverity::P1,
                title: fp.into(),
                summary: fp.into(),
                affected_workspace_ids: ws,
                occurrences: 2,
                classification: None,
                confidence: None,
                evidence_refs: vec![],
                recommended_action: None,
                evidence: ev,
                status: SelfInspectionFindingStatus::Open,
                snoozed_until: None,
                note: None,
                linked_draft_id: None,
                linked_todo_id: None,
                reopened_from_draft_id: None,
                occurrence_count: 1,
            };

        let r1 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Scheduled,
                "2026-12-26T00:00:00.000Z",
                "2026-12-27T00:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let mut init = vec![
            mk(
                "fp-rule",
                "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED",
                vec![ws_a.clone(), ws_b.clone()],
                json!({ "rule_id": "fe-csp-inline-scan" }),
            ),
            mk(
                "fp-builtin-mismatch",
                "PLATFORM_BUILTIN_PROFILE_MISMATCH_PATTERN",
                vec![ws_a.clone(), ws_b.clone()],
                json!({ "builtin_rules": ["fe-csp-inline-scan"] }),
            ),
            mk(
                "fp-telemetry",
                "REANCHOR_STORM_OR_COLD_FALLBACK",
                vec![ws_a.clone()],
                json!({}),
            ),
            mk(
                "fp-retired",
                "REANCHOR_STORM_OR_COLD_FALLBACK",
                vec![ws_a.clone(), ws_retired.clone()],
                json!({}),
            ),
        ];
        repo.reconcile_self_inspection_finding_states_after_run(
            &r1.run_id,
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T00:00:00.000Z",
            &[ws_a.clone(), ws_b.clone(), ws_retired.clone()],
            &mut init,
        )
        .await
        .unwrap();
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: r1.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![ws_a.clone(), ws_b.clone(), ws_retired.clone()],
            active_turns_count: 3,
            stage1_health_score: 60,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::Off,
            stage2_status: SelfInspectionStage2Status::Skipped,
            stage2_job_id: None,
            stage2_summary: None,
            findings: init.clone(),
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 1,
        })
        .await
        .unwrap();

        let todo_rule = repo
            .create_or_dedup_workspace_todo(crate::CreateWorkspaceTodoInput {
                workspace_id: ws_a.clone(),
                kind: TodoKind::ManualFollowup,
                priority: TaskPriority::P1,
                title: "Rule todo".into(),
                summary: "s".into(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: "self-inspect:fp-rule".into(),
                created_by: TodoCreatedBy::SelfInspection,
            })
            .await
            .unwrap()
            .record
            .todo_id;
        let todo_builtin = repo
            .create_or_dedup_workspace_todo(crate::CreateWorkspaceTodoInput {
                workspace_id: ws_a.clone(),
                kind: TodoKind::ManualFollowup,
                priority: TaskPriority::P1,
                title: "Builtin rule todo".into(),
                summary: "s".into(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: "self-inspect:fp-builtin-mismatch".into(),
                created_by: TodoCreatedBy::SelfInspection,
            })
            .await
            .unwrap()
            .record
            .todo_id;
        let todo_tel = repo
            .create_or_dedup_workspace_todo(crate::CreateWorkspaceTodoInput {
                workspace_id: ws_a.clone(),
                kind: TodoKind::ManualFollowup,
                priority: TaskPriority::P1,
                title: "Tel todo".into(),
                summary: "s".into(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: "self-inspect:fp-telemetry".into(),
                created_by: TodoCreatedBy::SelfInspection,
            })
            .await
            .unwrap()
            .record
            .todo_id;

        // 1. Overlapping MANUAL run with rule STILL bound on both ws_a & ws_b -> NOTHING resolves.
        let mut live_ws: HashSet<String> = [ws_a.clone(), ws_b.clone()].into_iter().collect();
        let mut rules_bound = BTreeMap::new();
        rules_bound.insert(
            ws_a.clone(),
            ["fe-csp-inline-scan".to_string()].into_iter().collect(),
        );
        rules_bound.insert(
            ws_b.clone(),
            ["fe-csp-inline-scan".to_string()].into_iter().collect(),
        );
        let r2 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-26T12:00:00.000Z",
                "2026-12-27T12:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let o2 = repo
            .reconcile_self_inspection_finding_states_after_run_with_context(
                &r2.run_id,
                SelfInspectionTriggerKind::Manual,
                "2026-12-27T12:00:00.000Z",
                std::slice::from_ref(&ws_a),
                &mut [],
                &ReconcileFindingsContext {
                    window_from: Some("2026-12-26T12:00:00.000Z"),
                    live_workspace_ids: Some(&live_ws),
                    active_guard_rule_ids_by_ws: Some(&rules_bound),
                },
            )
            .await
            .unwrap();
        assert!(o2.resolved_fingerprints.is_empty());

        // 2. Overlapping MANUAL run where ws_b unbound fe-csp-inline-scan -> fp-rule resolves immediately
        // even though ws_b had 0 turns in inspected_workspace_ids! fp-telemetry & fp-retired stay OPEN.
        rules_bound.remove(&ws_b);
        let r3 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-26T13:00:00.000Z",
                "2026-12-27T13:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let o3 = repo
            .reconcile_self_inspection_finding_states_after_run_with_context(
                &r3.run_id,
                SelfInspectionTriggerKind::Manual,
                "2026-12-27T13:00:00.000Z",
                std::slice::from_ref(&ws_a),
                &mut [],
                &ReconcileFindingsContext {
                    window_from: Some("2026-12-26T13:00:00.000Z"),
                    live_workspace_ids: Some(&live_ws),
                    active_guard_rule_ids_by_ws: Some(&rules_bound),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            o3.resolved_fingerprints,
            vec!["fp-builtin-mismatch".to_string(), "fp-rule".to_string()]
        );
        assert_eq!(o3.cascade_closed_todo_ids.len(), 2);
        assert!(o3.cascade_closed_todo_ids.contains(&todo_rule));
        assert!(o3.cascade_closed_todo_ids.contains(&todo_builtin));

        // 3. Full disjoint clean MANUAL run (window_from >= last_seen_window_to) covering ws_a
        // resolves BOTH fp-telemetry and fp-retired (since ws_retired is no longer in live_ws).
        live_ws.remove(&ws_retired);
        let r4 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-27T00:00:00.000Z",
                "2026-12-28T00:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let o4 = repo
            .reconcile_self_inspection_finding_states_after_run_with_context(
                &r4.run_id,
                SelfInspectionTriggerKind::Manual,
                "2026-12-28T00:00:00.000Z",
                std::slice::from_ref(&ws_a),
                &mut [],
                &ReconcileFindingsContext {
                    window_from: Some("2026-12-27T00:00:00.000Z"),
                    live_workspace_ids: Some(&live_ws),
                    active_guard_rule_ids_by_ws: Some(&rules_bound),
                },
            )
            .await
            .unwrap();
        assert!(
            o4.resolved_fingerprints
                .contains(&"fp-telemetry".to_string())
        );
        assert!(o4.resolved_fingerprints.contains(&"fp-retired".to_string()));
        assert_eq!(o4.cascade_closed_todo_ids, vec![todo_tel]);
    }

    #[tokio::test]
    async fn auto_quota_isolation_carried_stage2_and_terminal_draft_resolve() {
        let (repo, ws_a, _task_id, _item_id) = setup_repo().await;

        let make_finding = |fp: &str, code: &str| SelfInspectionFinding {
            finding_fingerprint: fp.into(),
            dimension: SelfInspectionDimension::Governance,
            code: code.into(),
            severity: SelfInspectionSeverity::P2,
            title: format!("Title {fp}"),
            summary: "Summary".into(),
            affected_workspace_ids: vec![ws_a.clone()],
            occurrences: 1,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: None,
            evidence: json!({}),
            status: SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        };

        let r1 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-20T00:00:00.000Z",
                "2026-12-21T00:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        let mut f_list = vec![
            make_finding("fp-manual-d", "T2_INDEX_DOCS_BLOAT"),
            make_finding("fp-auto-d", "T2_INDEX_DOCS_BLOAT"),
            make_finding("fp-active-d", "T2_INDEX_DOCS_BLOAT"),
            make_finding("fp-term-d", "T2_INDEX_DOCS_BLOAT"),
        ];
        repo.reconcile_self_inspection_finding_states_after_run(
            &r1.run_id,
            SelfInspectionTriggerKind::Manual,
            "2026-12-21T00:00:00.000Z",
            std::slice::from_ref(&ws_a),
            &mut f_list,
        )
        .await
        .unwrap();

        // Save Stage 2 completed assessment on fp-manual-d and verify carryover preserves origin run_id.
        f_list[0].classification = Some(SelfInspectionClassification::ConfigOrOps);
        f_list[0].confidence = Some(0.91);
        f_list[0].evidence_refs =
            vec!["crates/taskflow-control-mods/src/self_inspection.rs:1".into()];
        f_list[0].evidence = json!({ "stage2": { "root_cause": "root" } });
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: r1.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![ws_a.clone()],
            active_turns_count: 1,
            stage1_health_score: 92,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            stage2_status: SelfInspectionStage2Status::Completed,
            stage2_job_id: Some("SIA-1".into()),
            stage2_summary: Some(json!({})),
            findings: f_list.clone(),
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 100,
        })
        .await
        .unwrap();

        let carried = repo
            .load_latest_stage2_assessments_by_fingerprints(&[
                "fp-manual-d".into(),
                "fp-auto-d".into(),
            ])
            .await
            .unwrap();
        assert_eq!(carried.len(), 1);
        assert_eq!(carried["fp-manual-d"].source_run_id, r1.run_id);
        assert_eq!(
            carried["fp-manual-d"].classification,
            SelfInspectionClassification::ConfigOrOps
        );

        // Manual vs auto draft/todo quota isolation.
        let _d_manual = repo
            .create_self_inspection_draft_atomic(CreateSelfInspectionDraftInput {
                finding_fingerprint: "fp-manual-d".into(),
                workspace_id: ws_a.clone(),
                title: "manual".into(),
                summary: "s".into(),
                raw_content: "r".into(),
                priority: TaskPriority::P2,
                kind: DraftKind::Issue,
                tags: vec!["self-inspection".into()],
                extra_finding_fingerprints: vec![],
                external_ref_override: None,
                auto_created: false,
            })
            .await
            .unwrap();
        let _d_auto = repo
            .create_self_inspection_draft_atomic(CreateSelfInspectionDraftInput {
                finding_fingerprint: "fp-auto-d".into(),
                workspace_id: ws_a.clone(),
                title: "auto".into(),
                summary: "s".into(),
                raw_content: "r".into(),
                priority: TaskPriority::P1,
                kind: DraftKind::Issue,
                tags: vec!["self-inspection".into(), "auto-threshold".into()],
                extra_finding_fingerprints: vec![],
                external_ref_override: None,
                auto_created: true,
            })
            .await
            .unwrap();
        assert_eq!(
            repo.count_recent_self_inspection_drafts_24h()
                .await
                .unwrap(),
            1
        );

        let _t_manual = repo
            .create_or_dedup_workspace_todo(crate::CreateWorkspaceTodoInput {
                workspace_id: ws_a.clone(),
                kind: TodoKind::ManualFollowup,
                priority: TaskPriority::P2,
                title: "manual todo".into(),
                summary: "s".into(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: "self-inspect:fp-manual-d".into(),
                created_by: TodoCreatedBy::SelfInspection,
            })
            .await
            .unwrap();
        let _t_auto = repo
            .create_or_dedup_workspace_todo_with_origin(
                crate::CreateWorkspaceTodoInput {
                    workspace_id: ws_a.clone(),
                    kind: TodoKind::ManualFollowup,
                    priority: TaskPriority::P2,
                    title: "auto todo".into(),
                    summary: "s".into(),
                    options: vec![],
                    session_key: "main".into(),
                    task_id: None,
                    item_id: None,
                    turn_index: None,
                    draft_id: None,
                    dedup_key: "self-inspect:fp-auto-d".into(),
                    created_by: TodoCreatedBy::SelfInspection,
                },
                true,
            )
            .await
            .unwrap();
        assert_eq!(
            repo.count_recent_self_inspection_todos_24h().await.unwrap(),
            1
        );

        // Create active draft for fp-active-d and ARCHIVED (terminal) draft for fp-term-d.
        let _d_active = repo
            .create_self_inspection_draft_atomic(CreateSelfInspectionDraftInput {
                finding_fingerprint: "fp-active-d".into(),
                workspace_id: ws_a.clone(),
                title: "active".into(),
                summary: "s".into(),
                raw_content: "r".into(),
                priority: TaskPriority::P2,
                kind: DraftKind::Issue,
                tags: vec![],
                extra_finding_fingerprints: vec![],
                external_ref_override: None,
                auto_created: false,
            })
            .await
            .unwrap();
        let d_term = repo
            .create_self_inspection_draft_atomic(CreateSelfInspectionDraftInput {
                finding_fingerprint: "fp-term-d".into(),
                workspace_id: ws_a.clone(),
                title: "term".into(),
                summary: "s".into(),
                raw_content: "r".into(),
                priority: TaskPriority::P2,
                kind: DraftKind::Issue,
                tags: vec![],
                extra_finding_fingerprints: vec![],
                external_ref_override: None,
                auto_created: false,
            })
            .await
            .unwrap();
        sqlx::query("UPDATE draft_entries SET status = 'ARCHIVED' WHERE draft_id = ?")
            .bind(&d_term)
            .execute(&repo.pool)
            .await
            .unwrap();

        let r2 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-22T00:00:00.000Z",
                "2026-12-23T00:00:00.000Z",
                SelfInspectionStage2Mode::Off,
            )
            .await
            .unwrap();
        let o2 = repo
            .reconcile_self_inspection_finding_states_after_run_with_context(
                &r2.run_id,
                SelfInspectionTriggerKind::Manual,
                "2026-12-23T00:00:00.000Z",
                std::slice::from_ref(&ws_a),
                &mut [],
                &ReconcileFindingsContext {
                    window_from: Some("2026-12-22T00:00:00.000Z"),
                    live_workspace_ids: Some(&HashSet::from([ws_a.clone()])),
                    active_guard_rule_ids_by_ws: None,
                },
            )
            .await
            .unwrap();
        assert!(o2.resolved_fingerprints.contains(&"fp-term-d".to_string()));
        assert!(
            !o2.resolved_fingerprints
                .contains(&"fp-active-d".to_string())
        );
        assert_eq!(
            repo.get_self_inspection_finding_state("fp-active-d")
                .await
                .unwrap()
                .unwrap()
                .status,
            SelfInspectionFindingStatus::DraftCreated
        );
        let resolved_term = repo
            .get_self_inspection_finding_state("fp-term-d")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resolved_term.status, SelfInspectionFindingStatus::Resolved);
        assert!(resolved_term.linked_draft_id.is_none());

        // Verify retry job_id update works only while RUNNING_STAGE2.
        assert!(
            repo.begin_self_inspection_stage2(
                &r2.run_id,
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
                Some("SIA-ATTEMPT-1"),
            )
            .await
            .unwrap()
        );
        assert!(
            repo.update_self_inspection_stage2_job_id(&r2.run_id, "SIA-ATTEMPT-2")
                .await
                .unwrap()
        );
        assert_eq!(
            repo.get_self_inspection_run(&r2.run_id)
                .await
                .unwrap()
                .unwrap()
                .stage2_job_id
                .as_deref(),
            Some("SIA-ATTEMPT-2")
        );
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: r2.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![ws_a.clone()],
            active_turns_count: 0,
            stage1_health_score: 100,
            stage1_metrics: json!({}),
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            stage2_status: SelfInspectionStage2Status::Completed,
            stage2_job_id: Some("SIA-ATTEMPT-2".into()),
            stage2_summary: None,
            findings: vec![],
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 10,
        })
        .await
        .unwrap();
        assert!(
            !repo
                .update_self_inspection_stage2_job_id(&r2.run_id, "SIA-ATTEMPT-3")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn load_carried_stage2_resolves_source_git_head_sha_across_fallbacks_and_chains() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let ws_a = "WS-SHA".to_string();

        let mk_f = |fp: &str, stage2_ev: Value| SelfInspectionFinding {
            finding_fingerprint: fp.into(),
            dimension: SelfInspectionDimension::ExecRuntime,
            code: "STORAGE_TMP_OR_GIT_BLOAT".into(),
            severity: SelfInspectionSeverity::P2,
            status: SelfInspectionFindingStatus::Open,
            title: "t".into(),
            summary: "s".into(),
            affected_workspace_ids: vec![ws_a.clone()],
            occurrences: 1,
            occurrence_count: 1,
            recommended_action: Some("OPEN_STORAGE_CLEANUP".into()),
            evidence: json!({ "stage2": stage2_ev }),
            classification: Some(SelfInspectionClassification::PlatformCodeImprovement),
            confidence: Some(0.9),
            evidence_refs: vec![],
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
        };

        // Run 1: SHA only in stage1_metrics.stage1_self_dev_git_head_sha
        let r1 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-30T00:00:00.000Z",
                "2026-12-30T01:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: r1.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![ws_a.clone()],
            active_turns_count: 1,
            stage1_health_score: 98,
            stage1_metrics: json!({ "stage1_self_dev_git_head_sha": "aaa111" }),
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            stage2_status: SelfInspectionStage2Status::Completed,
            stage2_job_id: None,
            stage2_summary: Some(json!({})),
            findings: vec![mk_f("fp-s1", json!({ "root_cause": "r1" }))],
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 10,
        })
        .await
        .unwrap();

        // Run 2: SHA in stage2_summary.inspected_git_head_sha + chained legacy carried row (no explicit carried_from_git_head_sha) + explicit carried SHA row
        let r2 = repo
            .create_self_inspection_run(
                SelfInspectionTriggerKind::Manual,
                "2026-12-30T02:00:00.000Z",
                "2026-12-30T03:00:00.000Z",
                SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            )
            .await
            .unwrap();
        repo.finish_self_inspection_run(FinishSelfInspectionRunInput {
            run_id: r2.run_id.clone(),
            status: SelfInspectionRunStatus::Completed,
            inspected_workspace_ids: vec![ws_a.clone()],
            active_turns_count: 1,
            stage1_health_score: 94,
            stage1_metrics: json!({ "stage1_self_dev_git_head_sha": "bbb222-s1" }),
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
            stage2_status: SelfInspectionStage2Status::Completed,
            stage2_job_id: None,
            stage2_summary: Some(json!({ "inspected_git_head_sha": "bbb222-s2" })),
            findings: vec![
                mk_f("fp-s2", json!({ "root_cause": "fresh r2" })),
                mk_f("fp-s1", json!({ "carried_from_run_id": r1.run_id })),
                mk_f(
                    "fp-exp",
                    json!({
                        "carried_from_run_id": r1.run_id,
                        "carried_from_git_head_sha": "ccc333-explicit"
                    }),
                ),
            ],
            auto_actions: vec![],
            warnings: vec![],
            error_message: None,
            duration_ms: 10,
        })
        .await
        .unwrap();

        let loaded = repo
            .load_latest_stage2_assessments_by_fingerprints(&[
                "fp-s1".into(),
                "fp-s2".into(),
                "fp-exp".into(),
            ])
            .await
            .unwrap();
        assert_eq!(loaded["fp-s2"].source_run_id, r2.run_id);
        assert_eq!(
            loaded["fp-s2"].source_git_head_sha.as_deref(),
            Some("bbb222-s2")
        );
        assert_eq!(loaded["fp-s1"].source_run_id, r1.run_id);
        assert_eq!(
            loaded["fp-s1"].source_git_head_sha.as_deref(),
            Some("aaa111")
        );
        assert_eq!(loaded["fp-exp"].source_run_id, r1.run_id);
        assert_eq!(
            loaded["fp-exp"].source_git_head_sha.as_deref(),
            Some("ccc333-explicit")
        );
    }
}
