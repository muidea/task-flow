//! Periodic idle self-inspection, turn telemetry, and meta-governance DTOs (TaskFlow v2.20 Rev.2).

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const MAX_TURN_TELEMETRY_JSON_BYTES: usize = 2048;
pub const MAX_TURN_TELEMETRY_REANCHOR_REASONS: usize = 8;
pub const MAX_TURN_TELEMETRY_REASON_CHARS: usize = 64;
pub const MAX_SELF_INSPECTION_RUNS_RETAINED: usize = 90;
pub const MAX_TELEMETRY_EVENTS_PER_WORKSPACE: usize = 500;
pub const MAX_TELEMETRY_EVENT_RETENTION_DAYS: i64 = 60;
pub const SELF_INSPECTION_AUTO_RESOLVE_MISSED_RUNS: i64 = 2;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnTelemetry {
    #[serde(default)]
    pub reanchor_triggered: bool,
    /// Optional tags: "cold_start" | "t0_drift" | "turn_interval" | "delta_bytes"
    ///              | "session_new_fallback" | "resume_err:<class>"
    ///              | "reopened_after_close" | "profile_switched"
    ///              | "manual_refresh" | "metadata_sync"
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reanchor_reasons: Vec<String>,
    /// "reused_live" | "resumed_persisted" | "fresh_session_new"
    /// | "reopened_after_close" | "profile_switched_new" | "fallback_session_new"
    #[serde(default)]
    pub session_open_kind: String,
    #[serde(default)]
    pub startup_ms: u64,
    #[serde(default)]
    pub prompt_ms: u64,
    /// Monotonic end-to-end elapsed duration (ms) of the turn's guard batch (not a UTC timestamp,
    /// and distinct from the cumulative sum of parallel rule `duration_ms`).
    #[serde(default)]
    pub guard_wall_ms: u64,
    #[serde(default)]
    pub checkpoint_ms: u64,
    #[serde(default)]
    pub checkpoint_retries: u32,
    #[serde(default)]
    pub acp_cold_start_respawns: u32,
    #[serde(default)]
    pub tool_calls_count: u32,
    #[serde(default)]
    pub changed_repos_count: u32,
    /// Estimated production-code lines changed during the turn (excluding vendor, lockfiles,
    /// non-code docs, and test-only files).
    #[serde(default)]
    pub changed_lines_est: u32,
    #[serde(default)]
    pub shared_ref_injected_count: u32,
    /// Number of T0 Policy SelfCheck rules folded by budget (`(+N)`).
    #[serde(default)]
    pub t0_policy_folded_count: u32,
    /// Number of T1 features matched on this turn.
    #[serde(default)]
    pub t1_matched_features_count: u32,
}

impl TurnTelemetry {
    /// Normalizes string tags and guarantees serialized JSON stays within `MAX_TURN_TELEMETRY_JSON_BYTES`.
    pub fn normalize_and_truncate(&mut self) {
        self.session_open_kind = truncate_chars(self.session_open_kind.trim(), 48);
        let mut cleaned = Vec::new();
        for reason in self.reanchor_reasons.drain(..) {
            let trimmed = reason.trim();
            if trimmed.is_empty() {
                continue;
            }
            let norm = truncate_chars(trimmed, MAX_TURN_TELEMETRY_REASON_CHARS);
            if !cleaned.iter().any(|r| r == &norm) {
                cleaned.push(norm);
            }
            if cleaned.len() >= MAX_TURN_TELEMETRY_REANCHOR_REASONS {
                break;
            }
        }
        self.reanchor_reasons = cleaned;

        while serde_json::to_vec(self)
            .map(|b| b.len() > MAX_TURN_TELEMETRY_JSON_BYTES)
            .unwrap_or(false)
        {
            if !self.reanchor_reasons.is_empty() {
                self.reanchor_reasons.pop();
            } else if !self.session_open_kind.is_empty() {
                self.session_open_kind.clear();
            } else {
                break;
            }
        }
    }
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// Extracts `N` from `[T0 Policy ...] SelfCheck: ... (+N)` or ` (+N; see _effective_playbook.md)`.
pub fn extract_t0_policy_folded_count(t0_compiled_anchor: &str) -> u32 {
    if t0_compiled_anchor.is_empty() {
        return 0;
    }
    let bytes = t0_compiled_anchor.as_bytes();
    let needle = b" (+";
    let mut best: u32 = 0;
    let mut idx = 0usize;
    while let Some(pos) = t0_compiled_anchor[idx..].find(" (+") {
        let start = idx + pos + needle.len();
        let mut end = start;
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        if end > start && end < bytes.len() && matches!(bytes[end], b')' | b';') {
            if let Ok(n) = t0_compiled_anchor[start..end].parse::<u32>() {
                best = n;
            }
        }
        idx = start;
    }
    best
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnTelemetryGuardSummary {
    pub rule_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_fingerprint: Option<String>,
    pub status: String,
    #[serde(default)]
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<crate::GuardSkipReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnTelemetryEventRecord {
    pub event_id: String,
    pub workspace_id: String,
    pub task_id: String,
    pub item_id: String,
    pub session_key: String,
    pub turn_index: i64,
    pub outcome_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(default)]
    pub telemetry: TurnTelemetry,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guard_summaries: Vec<TurnTelemetryGuardSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shared_ref_aliases: Vec<String>,
    pub recorded_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OriginSyncMode {
    #[default]
    Manual,
    AutoOnCommit,
    AutoOnIdle,
}

impl OriginSyncMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Manual => "MANUAL",
            Self::AutoOnCommit => "AUTO_ON_COMMIT",
            Self::AutoOnIdle => "AUTO_ON_IDLE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "MANUAL" => Some(Self::Manual),
            "AUTO_ON_COMMIT" => Some(Self::AutoOnCommit),
            "AUTO_ON_IDLE" => Some(Self::AutoOnIdle),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedPackOriginMetadata {
    pub origin_workspace_id: String,
    #[serde(default)]
    pub origin_rel_paths: Vec<String>,
    /// Deterministic SHA-256 prefix (16 hex chars) computed over sorted `origin_rel_paths`.
    pub origin_content_digest: String,
    pub synced_at: String,
    #[serde(default)]
    pub sync_mode: OriginSyncMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_auto_sync_error: Option<String>,
    #[serde(default)]
    pub auto_sync_paused: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceDiagnosticSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tmp_dir_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_dir_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unassigned_core_docs_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_jsonl_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t2_docs_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq_wrap_detected: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readonly_bound_profiles: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_marker_rule_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_captured_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_refresh_captured_at: Option<String>,
    pub captured_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionScheduleMode {
    IntervalHours,
    #[default]
    DailyTime,
}

impl SelfInspectionScheduleMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::IntervalHours => "INTERVAL_HOURS",
            Self::DailyTime => "DAILY_TIME",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "INTERVAL_HOURS" => Some(Self::IntervalHours),
            "DAILY_TIME" => Some(Self::DailyTime),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionStage2Mode {
    #[default]
    Off,
    LlmApi,
    ReadonlyAcpOnSelfWs,
}

impl SelfInspectionStage2Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::LlmApi => "LLM_API",
            Self::ReadonlyAcpOnSelfWs => "READONLY_ACP_ON_SELF_WS",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "OFF" => Some(Self::Off),
            "LLM_API" => Some(Self::LlmApi),
            "READONLY_ACP_ON_SELF_WS" => Some(Self::ReadonlyAcpOnSelfWs),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionAutoActionMode {
    #[default]
    SuggestOnly,
    AutoCreateDraftsAndTodos,
}

impl SelfInspectionAutoActionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SuggestOnly => "SUGGEST_ONLY",
            Self::AutoCreateDraftsAndTodos => "AUTO_CREATE_DRAFTS_AND_TODOS",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "SUGGEST_ONLY" => Some(Self::SuggestOnly),
            "AUTO_CREATE_DRAFTS_AND_TODOS" => Some(Self::AutoCreateDraftsAndTodos),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionTriggerKind {
    Scheduled,
    #[default]
    Manual,
}

impl SelfInspectionTriggerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "SCHEDULED",
            Self::Manual => "MANUAL",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "SCHEDULED" => Some(Self::Scheduled),
            "MANUAL" => Some(Self::Manual),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionRunStatus {
    #[default]
    RunningStage1,
    RunningStage2,
    Completed,
    PartialStage1Only,
    Cancelled,
    Failed,
}

impl SelfInspectionRunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RunningStage1 => "RUNNING_STAGE1",
            Self::RunningStage2 => "RUNNING_STAGE2",
            Self::Completed => "COMPLETED",
            Self::PartialStage1Only => "PARTIAL_STAGE1_ONLY",
            Self::Cancelled => "CANCELLED",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "RUNNING_STAGE1" => Some(Self::RunningStage1),
            "RUNNING_STAGE2" => Some(Self::RunningStage2),
            "COMPLETED" => Some(Self::Completed),
            "PARTIAL_STAGE1_ONLY" => Some(Self::PartialStage1Only),
            "CANCELLED" => Some(Self::Cancelled),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::RunningStage1 | Self::RunningStage2)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionStage2Status {
    #[default]
    Skipped,
    Running,
    Completed,
    DeferredBusy,
    Superseded,
    YieldedToUserWork,
    Failed,
}

impl SelfInspectionStage2Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Skipped => "SKIPPED",
            Self::Running => "RUNNING",
            Self::Completed => "COMPLETED",
            Self::DeferredBusy => "DEFERRED_BUSY",
            Self::Superseded => "SUPERSEDED",
            Self::YieldedToUserWork => "YIELDED_TO_USER_WORK",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "SKIPPED" => Some(Self::Skipped),
            "RUNNING" => Some(Self::Running),
            "COMPLETED" => Some(Self::Completed),
            "DEFERRED_BUSY" => Some(Self::DeferredBusy),
            "SUPERSEDED" => Some(Self::Superseded),
            "YIELDED_TO_USER_WORK" => Some(Self::YieldedToUserWork),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionDimension {
    ExecRuntime,
    Governance,
    Knowledge,
    PlatformCode,
}

impl SelfInspectionDimension {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ExecRuntime => "EXEC_RUNTIME",
            Self::Governance => "GOVERNANCE",
            Self::Knowledge => "KNOWLEDGE",
            Self::PlatformCode => "PLATFORM_CODE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "EXEC_RUNTIME" => Some(Self::ExecRuntime),
            "GOVERNANCE" => Some(Self::Governance),
            "KNOWLEDGE" => Some(Self::Knowledge),
            "PLATFORM_CODE" => Some(Self::PlatformCode),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionSeverity {
    P0,
    P1,
    P2,
    Info,
}

impl SelfInspectionSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::P0 => "P0",
            Self::P1 => "P1",
            Self::P2 => "P2",
            Self::Info => "INFO",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "P0" => Some(Self::P0),
            "P1" => Some(Self::P1),
            "P2" => Some(Self::P2),
            "INFO" => Some(Self::Info),
            _ => None,
        }
    }

    pub fn is_auto_threshold_allowed(self) -> bool {
        matches!(self, Self::P0 | Self::P1)
    }

    pub fn rank(self) -> u8 {
        match self {
            Self::P0 => 0,
            Self::P1 => 1,
            Self::P2 => 2,
            Self::Info => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionFindingStatus {
    #[default]
    Open,
    Acknowledged,
    Snoozed,
    WontFix,
    DraftCreated,
    Resolved,
}

impl SelfInspectionFindingStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "OPEN",
            Self::Acknowledged => "ACKNOWLEDGED",
            Self::Snoozed => "SNOOZED",
            Self::WontFix => "WONT_FIX",
            Self::DraftCreated => "DRAFT_CREATED",
            Self::Resolved => "RESOLVED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "OPEN" => Some(Self::Open),
            "ACKNOWLEDGED" => Some(Self::Acknowledged),
            "SNOOZED" => Some(Self::Snoozed),
            "WONT_FIX" => Some(Self::WontFix),
            "DRAFT_CREATED" => Some(Self::DraftCreated),
            "RESOLVED" => Some(Self::Resolved),
            _ => None,
        }
    }

    pub fn counts_against_health_score(self) -> bool {
        matches!(self, Self::Open | Self::Acknowledged | Self::DraftCreated)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionClassification {
    ConfigOrOps,
    PlatformCodeImprovement,
    ExternalOrEnv,
}

impl SelfInspectionClassification {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConfigOrOps => "CONFIG_OR_OPS",
            Self::PlatformCodeImprovement => "PLATFORM_CODE_IMPROVEMENT",
            Self::ExternalOrEnv => "EXTERNAL_OR_ENV",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CONFIG_OR_OPS" => Some(Self::ConfigOrOps),
            "PLATFORM_CODE_IMPROVEMENT" => Some(Self::PlatformCodeImprovement),
            "EXTERNAL_OR_ENV" => Some(Self::ExternalOrEnv),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionRunStage2Directive {
    #[default]
    Auto,
    Force,
    Skip,
}

impl SelfInspectionRunStage2Directive {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "AUTO",
            Self::Force => "FORCE",
            Self::Skip => "SKIP",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionFindingPatchAction {
    Ack,
    Snooze,
    WontFix,
    Reopen,
}

impl SelfInspectionFindingPatchAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ack => "ACK",
            Self::Snooze => "SNOOZE",
            Self::WontFix => "WONT_FIX",
            Self::Reopen => "REOPEN",
        }
    }
}

fn default_auto_p2_config_min_occurrences() -> u32 {
    3
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelfInspectionSettings {
    pub enabled: bool,
    pub schedule_mode: SelfInspectionScheduleMode,
    pub interval_hours: u32,
    pub daily_time_hhmm: String,
    pub timezone_offset_mins: i32,
    pub min_new_turns: u32,
    pub stage2_mode: SelfInspectionStage2Mode,
    pub stage2_trigger_min_severity: SelfInspectionSeverity,
    pub deep_full_review_interval_runs: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub self_dev_workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage2_agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage2_llm_endpoint_resource_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage2_model_id: Option<String>,
    pub stage2_timeout_secs: u32,
    pub idle_quiet_mins: u32,
    pub yield_on_user_activity: bool,
    pub auto_action_mode: SelfInspectionAutoActionMode,
    pub auto_min_severity: SelfInspectionSeverity,
    pub auto_min_confidence: f64,
    pub auto_min_affected_workspaces: u32,
    pub auto_min_occurrences: u32,
    pub auto_min_config_occurrences: u32,
    #[serde(default)]
    pub auto_create_p2_config_todos: bool,
    #[serde(default = "default_auto_p2_config_min_occurrences")]
    pub auto_p2_config_min_occurrences: u32,
    pub auto_require_stage2_for_code_draft: bool,
    pub auto_max_drafts_per_24h: u32,
    pub auto_max_todos_per_24h: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_target_dev_workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_watermark_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_stage2_run_id: Option<String>,
    #[serde(default)]
    pub export_revisions_snapshot: BTreeMap<String, i64>,
    #[serde(default)]
    pub stage1_runs_since_deep_review: u32,
    #[serde(default)]
    pub updated_at: String,
}

impl Default for SelfInspectionSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            schedule_mode: SelfInspectionScheduleMode::DailyTime,
            interval_hours: 24,
            daily_time_hhmm: "03:00".to_string(),
            timezone_offset_mins: 480,
            min_new_turns: 3,
            stage2_mode: SelfInspectionStage2Mode::Off,
            stage2_trigger_min_severity: SelfInspectionSeverity::P1,
            deep_full_review_interval_runs: 4,
            self_dev_workspace_id: None,
            stage2_agent_profile: None,
            stage2_llm_endpoint_resource_id: None,
            stage2_model_id: None,
            stage2_timeout_secs: 300,
            idle_quiet_mins: 15,
            yield_on_user_activity: true,
            auto_action_mode: SelfInspectionAutoActionMode::SuggestOnly,
            auto_min_severity: SelfInspectionSeverity::P1,
            auto_min_confidence: 0.80,
            auto_min_affected_workspaces: 2,
            auto_min_occurrences: 5,
            auto_min_config_occurrences: 3,
            auto_create_p2_config_todos: false,
            auto_p2_config_min_occurrences: 3,
            auto_require_stage2_for_code_draft: true,
            auto_max_drafts_per_24h: 3,
            auto_max_todos_per_24h: 5,
            auto_target_dev_workspace_id: None,
            last_watermark_at: None,
            pending_stage2_run_id: None,
            export_revisions_snapshot: BTreeMap::new(),
            stage1_runs_since_deep_review: 0,
            updated_at: String::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateSelfInspectionSettingsRequest {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub schedule_mode: Option<SelfInspectionScheduleMode>,
    #[serde(default)]
    pub interval_hours: Option<u32>,
    #[serde(default)]
    pub daily_time_hhmm: Option<String>,
    #[serde(default)]
    pub timezone_offset_mins: Option<i32>,
    #[serde(default)]
    pub min_new_turns: Option<u32>,
    #[serde(default)]
    pub stage2_mode: Option<SelfInspectionStage2Mode>,
    #[serde(default)]
    pub stage2_trigger_min_severity: Option<SelfInspectionSeverity>,
    #[serde(default)]
    pub deep_full_review_interval_runs: Option<u32>,
    #[serde(default)]
    pub self_dev_workspace_id: Option<String>,
    #[serde(default)]
    pub stage2_agent_profile: Option<String>,
    #[serde(default)]
    pub stage2_llm_endpoint_resource_id: Option<String>,
    #[serde(default)]
    pub stage2_model_id: Option<String>,
    #[serde(default)]
    pub stage2_timeout_secs: Option<u32>,
    #[serde(default)]
    pub idle_quiet_mins: Option<u32>,
    #[serde(default)]
    pub yield_on_user_activity: Option<bool>,
    #[serde(default)]
    pub auto_action_mode: Option<SelfInspectionAutoActionMode>,
    #[serde(default)]
    pub auto_min_severity: Option<SelfInspectionSeverity>,
    #[serde(default)]
    pub auto_min_confidence: Option<f64>,
    #[serde(default)]
    pub auto_min_affected_workspaces: Option<u32>,
    #[serde(default)]
    pub auto_min_occurrences: Option<u32>,
    #[serde(default)]
    pub auto_min_config_occurrences: Option<u32>,
    #[serde(default)]
    pub auto_create_p2_config_todos: Option<bool>,
    #[serde(default)]
    pub auto_p2_config_min_occurrences: Option<u32>,
    #[serde(default)]
    pub auto_require_stage2_for_code_draft: Option<bool>,
    #[serde(default)]
    pub auto_max_drafts_per_24h: Option<u32>,
    #[serde(default)]
    pub auto_max_todos_per_24h: Option<u32>,
    #[serde(default)]
    pub auto_target_dev_workspace_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelfInspectionFinding {
    pub finding_fingerprint: String,
    pub dimension: SelfInspectionDimension,
    pub code: String,
    pub severity: SelfInspectionSeverity,
    pub title: String,
    pub summary: String,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    #[serde(default)]
    pub occurrences: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub classification: Option<SelfInspectionClassification>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence_refs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended_action: Option<String>,
    #[serde(default)]
    pub evidence: Value,
    #[serde(default)]
    pub status: SelfInspectionFindingStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snoozed_until: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_draft_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_todo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reopened_from_draft_id: Option<String>,
    #[serde(default)]
    pub occurrence_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelfInspectionFindingStateRecord {
    pub finding_fingerprint: String,
    pub dimension: SelfInspectionDimension,
    pub code: String,
    pub status: SelfInspectionFindingStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snoozed_until: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_draft_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_todo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reopened_from_draft_id: Option<String>,
    pub first_seen_run_id: String,
    pub first_seen_at: String,
    pub last_seen_run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_window_to: Option<String>,
    pub consecutive_missed_runs: i64,
    pub occurrence_count: i64,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelfInspectionRunSummary {
    pub run_id: String,
    pub trigger_kind: SelfInspectionTriggerKind,
    pub status: SelfInspectionRunStatus,
    pub window_from: String,
    pub window_to: String,
    pub inspected_workspace_count: usize,
    pub active_turns_count: i64,
    pub stage1_health_score: i32,
    pub findings_count: usize,
    pub stage2_mode: SelfInspectionStage2Mode,
    pub stage2_status: SelfInspectionStage2Status,
    pub duration_ms: i64,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelfInspectionLiveProgress {
    pub run_id: String,
    /// STAGE1_AGGREGATING | STAGE2_STARTING | STAGE2_EXPLORING | STAGE2_SYNTHESIZING
    /// | STAGE2_VERIFYING_REFS | APPLYING_AUTO_ACTIONS | CANCELLING | YIELDING
    pub stage: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub started_at: String,
    pub stage_started_at: String,
    #[serde(default)]
    pub elapsed_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub stage1_findings_count: usize,
    #[serde(default)]
    pub stage2_candidate_count: usize,
    #[serde(default)]
    pub tool_calls_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent_steps: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_heartbeat_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default)]
    pub stage2_mode: SelfInspectionStage2Mode,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelfInspectionRunDetail {
    pub run_id: String,
    pub trigger_kind: SelfInspectionTriggerKind,
    pub status: SelfInspectionRunStatus,
    pub window_from: String,
    pub window_to: String,
    #[serde(default)]
    pub inspected_workspace_ids: Vec<String>,
    pub active_turns_count: i64,
    pub stage1_health_score: i32,
    #[serde(default)]
    pub stage1_metrics: Value,
    pub stage2_mode: SelfInspectionStage2Mode,
    pub stage2_status: SelfInspectionStage2Status,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage2_job_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage2_summary: Option<Value>,
    #[serde(default)]
    pub findings: Vec<SelfInspectionFinding>,
    #[serde(default)]
    pub auto_actions: Vec<Value>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    pub duration_ms: i64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_progress: Option<SelfInspectionLiveProgress>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelfInspectionDimensionCounts {
    pub exec_runtime: usize,
    pub governance: usize,
    pub knowledge: usize,
    pub platform_code: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelfInspectionSummaryResponse {
    pub enabled: bool,
    pub is_running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_run_id: Option<String>,
    pub schedule_mode: SelfInspectionScheduleMode,
    pub stage2_mode: SelfInspectionStage2Mode,
    pub auto_action_mode: SelfInspectionAutoActionMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run: Option<SelfInspectionRunSummary>,
    pub health_score: Option<i32>,
    pub open_findings_total: usize,
    #[serde(default)]
    pub action_required_findings_total: usize,
    #[serde(default)]
    pub in_progress_findings_total: usize,
    pub open_by_dimension: SelfInspectionDimensionCounts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_scheduled_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_stage2_run_id: Option<String>,
    pub stage2_idle_ready: bool,
    pub stage2_idle_reason: String,
    pub auto_drafts_created_24h: i64,
    pub auto_todos_created_24h: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_progress: Option<SelfInspectionLiveProgress>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ListSelfInspectionRunsResponse {
    pub runs: Vec<SelfInspectionRunSummary>,
    pub total: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TriggerSelfInspectionRunRequest {
    #[serde(default)]
    pub run_stage2: SelfInspectionRunStage2Directive,
    #[serde(default)]
    pub window_hours: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerSelfInspectionRunResponse {
    pub run_id: String,
    pub status: SelfInspectionRunStatus,
    pub window_from: String,
    pub window_to: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchSelfInspectionFindingRequest {
    pub action: SelfInspectionFindingPatchAction,
    #[serde(default)]
    pub snooze_days: Option<u32>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateSelfInspectionDraftRequest {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateSelfInspectionTodoRequest {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub options: Vec<String>,
}

// ---------------------------------------------------------------------------
// Phase 3: Stage 2 Read-Only ACP Sidecar RPC & Report DTOs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SelfInspectionAuditJobStatus {
    #[default]
    Running,
    Completed,
    Cancelled,
    Yielded,
    Failed,
}

impl SelfInspectionAuditJobStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Completed => "COMPLETED",
            Self::Cancelled => "CANCELLED",
            Self::Yielded => "YIELDED",
            Self::Failed => "FAILED",
        }
    }

    pub fn is_terminal(&self) -> bool {
        !matches!(self, Self::Running)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSelfInspectionAuditStartRequest {
    pub job_id: String,
    pub run_id: String,
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    pub prompt: String,
    #[serde(default)]
    pub timeout_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_layout: Option<String>,
    /// Strictly single-default WorkOrch injection bundle (no extra/fallback endpoints).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_llm_provider_injection: Option<crate::WorkOrchProviderInjectionBundle>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub acp_llm_env_vars: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub redaction_secrets: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSelfInspectionAuditStartResponse {
    pub job_id: String,
    pub status: SelfInspectionAuditJobStatus,
    pub phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_agent_profile: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSelfInspectionAuditStatusResponse {
    pub job_id: String,
    pub workspace_id: String,
    pub status: SelfInspectionAuditJobStatus,
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub tool_calls_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent_steps: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inspected_git_head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_dirty: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_output_redacted: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default)]
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stage2AssessmentItem {
    pub finding_fingerprint: String,
    pub classification: SelfInspectionClassification,
    pub confidence: f64,
    #[serde(default)]
    pub root_cause: String,
    #[serde(default)]
    pub evidence_refs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended_action: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_summary: Option<String>,
    #[serde(default)]
    pub suggested_fix_scope: Vec<String>,
    #[serde(default)]
    pub needs_code_verification: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Stage2ReportSummary {
    #[serde(default)]
    pub executive_summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inspected_git_head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_dirty: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_refs_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_refs_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yield_count: Option<u32>,
    #[serde(default)]
    pub assessments: Vec<Stage2AssessmentItem>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turn_telemetry_normalizes_and_truncates_within_2kb() {
        let mut t = TurnTelemetry {
            reanchor_triggered: true,
            reanchor_reasons: (0..20).map(|i| format!("{i}-{}", "x".repeat(90))).collect(),
            session_open_kind: "reused_live".repeat(10),
            t0_policy_folded_count: 3,
            t1_matched_features_count: 2,
            ..Default::default()
        };
        t.normalize_and_truncate();
        assert_eq!(
            t.reanchor_reasons.len(),
            MAX_TURN_TELEMETRY_REANCHOR_REASONS
        );
        assert!(t.reanchor_reasons.iter().all(|r| r.chars().count() <= 64));
        assert!(t.session_open_kind.chars().count() <= 48);
        let bytes = serde_json::to_vec(&t).unwrap();
        assert!(bytes.len() <= MAX_TURN_TELEMETRY_JSON_BYTES);
    }

    #[test]
    fn extract_t0_policy_folded_count_parses_both_formats() {
        assert_eq!(
            extract_t0_policy_folded_count(
                "[T0 Policy (rev=6 · core)] SelfCheck: 1) check (+11) | StopRule: block=P0/P1"
            ),
            11
        );
        assert_eq!(
            extract_t0_policy_folded_count(
                "[T0 Policy (rev=2)] SelfCheck: 1) check (+4; see _effective_playbook.md) | StopRule: block=P0/P1"
            ),
            4
        );
        assert_eq!(
            extract_t0_policy_folded_count(
                "[T0 Policy (rev=1)] SelfCheck: 1) check | AutoGuards: 2(2R/0A)"
            ),
            0
        );
        assert_eq!(extract_t0_policy_folded_count(""), 0);
    }

    #[test]
    fn self_inspection_enums_roundtrip() {
        for m in [
            SelfInspectionScheduleMode::IntervalHours,
            SelfInspectionScheduleMode::DailyTime,
        ] {
            assert_eq!(SelfInspectionScheduleMode::parse(m.as_str()), Some(m));
        }
        for s in [
            SelfInspectionStage2Mode::Off,
            SelfInspectionStage2Mode::LlmApi,
            SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
        ] {
            assert_eq!(SelfInspectionStage2Mode::parse(s.as_str()), Some(s));
        }
        for st in [
            SelfInspectionRunStatus::RunningStage1,
            SelfInspectionRunStatus::RunningStage2,
            SelfInspectionRunStatus::Completed,
            SelfInspectionRunStatus::PartialStage1Only,
            SelfInspectionRunStatus::Cancelled,
            SelfInspectionRunStatus::Failed,
        ] {
            assert_eq!(SelfInspectionRunStatus::parse(st.as_str()), Some(st));
        }
        for st in [
            SelfInspectionStage2Status::Skipped,
            SelfInspectionStage2Status::Running,
            SelfInspectionStage2Status::Completed,
            SelfInspectionStage2Status::DeferredBusy,
            SelfInspectionStage2Status::Superseded,
            SelfInspectionStage2Status::YieldedToUserWork,
            SelfInspectionStage2Status::Failed,
        ] {
            assert_eq!(SelfInspectionStage2Status::parse(st.as_str()), Some(st));
        }
        for sev in [
            SelfInspectionSeverity::P0,
            SelfInspectionSeverity::P1,
            SelfInspectionSeverity::P2,
            SelfInspectionSeverity::Info,
        ] {
            assert_eq!(SelfInspectionSeverity::parse(sev.as_str()), Some(sev));
        }
        assert!(SelfInspectionSeverity::P0.is_auto_threshold_allowed());
        assert!(SelfInspectionSeverity::P1.is_auto_threshold_allowed());
        assert!(!SelfInspectionSeverity::P2.is_auto_threshold_allowed());
        assert!(!SelfInspectionSeverity::Info.is_auto_threshold_allowed());
        let def = SelfInspectionSettings::default();
        assert_eq!(
            def.auto_action_mode,
            SelfInspectionAutoActionMode::SuggestOnly
        );
        assert_eq!(def.auto_min_config_occurrences, 3);
        assert_eq!(def.idle_quiet_mins, 15);
    }

    #[test]
    fn self_inspection_live_progress_and_legacy_json_compat() {
        let lp = SelfInspectionLiveProgress {
            run_id: "SIR-1".into(),
            stage: "STAGE2_EXPLORING".into(),
            detail: Some("正在只读检索平台源码".into()),
            started_at: "2026-12-29T01:00:00.000Z".into(),
            stage_started_at: "2026-12-29T01:00:02.000Z".into(),
            elapsed_ms: 2500,
            timeout_secs: Some(300),
            stage1_findings_count: 12,
            stage2_candidate_count: 8,
            tool_calls_count: 5,
            recent_steps: vec!["read self_inspection.rs".into()],
            last_heartbeat_at: Some("2026-12-29T01:00:02.500Z".into()),
            agent_profile: Some("agy".into()),
            model_id: None,
            stage2_mode: SelfInspectionStage2Mode::ReadonlyAcpOnSelfWs,
        };
        let encoded = serde_json::to_value(&lp).unwrap();
        let decoded: SelfInspectionLiveProgress = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, lp);

        let legacy_lp: SelfInspectionLiveProgress = serde_json::from_value(serde_json::json!({
            "run_id": "SIR-LEGACY",
            "stage": "STAGE1_AGGREGATING",
            "started_at": "2026-12-29T01:00:00.000Z",
            "stage_started_at": "2026-12-29T01:00:00.000Z"
        }))
        .unwrap();
        assert_eq!(legacy_lp.elapsed_ms, 0);
        assert!(legacy_lp.recent_steps.is_empty());
        assert_eq!(legacy_lp.stage2_mode, SelfInspectionStage2Mode::Off);

        let legacy_summary: SelfInspectionSummaryResponse =
            serde_json::from_value(serde_json::json!({
                "enabled": true,
                "is_running": false,
                "schedule_mode": "DAILY_TIME",
                "stage2_mode": "OFF",
                "auto_action_mode": "SUGGEST_ONLY",
                "health_score": 90,
                "open_findings_total": 0,
                "open_by_dimension": {
                    "exec_runtime": 0,
                    "governance": 0,
                    "knowledge": 0,
                    "platform_code": 0
                },
                "stage2_idle_ready": true,
                "stage2_idle_reason": "ok",
                "auto_drafts_created_24h": 0,
                "auto_todos_created_24h": 0
            }))
            .unwrap();
        assert!(legacy_summary.live_progress.is_none());

        let legacy_audit: AgentSelfInspectionAuditStatusResponse =
            serde_json::from_value(serde_json::json!({
                "job_id": "SIA-1",
                "workspace_id": "WS-1",
                "status": "RUNNING"
            }))
            .unwrap();
        assert!(legacy_audit.recent_steps.is_empty());
        assert!(legacy_audit.resolved_agent_profile.is_none());
    }
}
