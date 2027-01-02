use crate::model::{TaskItemStatus, TaskPriority, TaskStatus, WorkspaceStatus};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftDomain {
    #[default]
    Work,
    Life,
    Personal,
    Other,
}

impl DraftDomain {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Work => "WORK",
            Self::Life => "LIFE",
            Self::Personal => "PERSONAL",
            Self::Other => "OTHER",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "WORK" => Some(Self::Work),
            "LIFE" => Some(Self::Life),
            "PERSONAL" => Some(Self::Personal),
            "OTHER" => Some(Self::Other),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftKind {
    Idea,
    Issue,
    Todo,
    #[default]
    Note,
}

impl DraftKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Idea => "IDEA",
            Self::Issue => "ISSUE",
            Self::Todo => "TODO",
            Self::Note => "NOTE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "IDEA" => Some(Self::Idea),
            "ISSUE" => Some(Self::Issue),
            "TODO" => Some(Self::Todo),
            "NOTE" => Some(Self::Note),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftStatus {
    #[default]
    Captured,
    Triaged,
    Dispatched,
    Completed,
    Kept,
    Merged,
    Archived,
}

impl DraftStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Captured => "CAPTURED",
            Self::Triaged => "TRIAGED",
            Self::Dispatched => "DISPATCHED",
            Self::Completed => "COMPLETED",
            Self::Kept => "KEPT",
            Self::Merged => "MERGED",
            Self::Archived => "ARCHIVED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CAPTURED" => Some(Self::Captured),
            "TRIAGED" => Some(Self::Triaged),
            "DISPATCHED" => Some(Self::Dispatched),
            "COMPLETED" => Some(Self::Completed),
            "KEPT" => Some(Self::Kept),
            "MERGED" => Some(Self::Merged),
            "ARCHIVED" => Some(Self::Archived),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed | Self::Merged | Self::Archived)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftSource {
    #[default]
    WebQuick,
    WebInbox,
    Webhook,
    Shortcut,
    Merge,
    SelfInspection,
    WorkspaceHandoff,
}

impl DraftSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::WebQuick => "WEB_QUICK",
            Self::WebInbox => "WEB_INBOX",
            Self::Webhook => "WEBHOOK",
            Self::Shortcut => "SHORTCUT",
            Self::Merge => "MERGE",
            Self::SelfInspection => "SELF_INSPECTION",
            Self::WorkspaceHandoff => "WORKSPACE_HANDOFF",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "WEB_QUICK" => Some(Self::WebQuick),
            "WEB_INBOX" => Some(Self::WebInbox),
            "WEBHOOK" => Some(Self::Webhook),
            "SHORTCUT" => Some(Self::Shortcut),
            "MERGE" => Some(Self::Merge),
            "SELF_INSPECTION" => Some(Self::SelfInspection),
            "WORKSPACE_HANDOFF" => Some(Self::WorkspaceHandoff),
            _ => None,
        }
    }
}

pub const MAX_HANDOFF_DRAFTS_PER_TURN: usize = 3;
pub const MAX_HANDOFF_DRAFTS_PER_WORKSPACE_24H: u64 = 10;
pub const MAX_HANDOFF_CHAIN_DEPTH: u32 = 2;
pub const MAX_HANDOFF_TITLE_BYTES: usize = 200;
pub const MAX_HANDOFF_SUMMARY_BYTES: usize = 4000;
pub const MAX_HANDOFF_REASON_BYTES: usize = 1000;
pub const MAX_HANDOFF_ACTION_ITEMS: usize = 10;
pub const MAX_HANDOFF_ACTION_ITEM_BYTES: usize = 300;
pub const MAX_HANDOFF_TARGET_HINT_BYTES: usize = 120;

/// Origin provenance recorded when a draft is handed off from another workspace's leftover item.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DraftOriginMetadata {
    #[serde(default)]
    pub origin_workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_workspace_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_session_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_turn_index: Option<u32>,
    #[serde(default)]
    pub reason_outside_workspace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_workspace_hint: Option<String>,
    #[serde(default)]
    pub handoff_depth: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_channel: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftTriageStatus {
    #[default]
    Pending,
    Running,
    Done,
    Failed,
}

impl DraftTriageStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Running => "RUNNING",
            Self::Done => "DONE",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "PENDING" => Some(Self::Pending),
            "RUNNING" => Some(Self::Running),
            "DONE" => Some(Self::Done),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftTriageMode {
    #[default]
    RulesOnly,
    LlmApi,
    AcpAgent,
    SelfInspection,
}

impl DraftTriageMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::RulesOnly => "RULES_ONLY",
            Self::LlmApi => "LLM_API",
            Self::AcpAgent => "ACP_AGENT",
            Self::SelfInspection => "SELF_INSPECTION",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "RULES_ONLY" => Some(Self::RulesOnly),
            "LLM_API" => Some(Self::LlmApi),
            "ACP_AGENT" => Some(Self::AcpAgent),
            "SELF_INSPECTION" => Some(Self::SelfInspection),
            _ => None,
        }
    }

    pub fn is_configurable_engine(&self) -> bool {
        !matches!(self, Self::SelfInspection)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftDispatchMode {
    #[default]
    WorkTask,
    AcpTurn,
    NewWorkspacePrefill,
    KeepNote,
}

impl DraftDispatchMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::WorkTask => "WORK_TASK",
            Self::AcpTurn => "ACP_TURN",
            Self::NewWorkspacePrefill => "NEW_WORKSPACE_PREFILL",
            Self::KeepNote => "KEEP_NOTE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "WORK_TASK" => Some(Self::WorkTask),
            "ACP_TURN" => Some(Self::AcpTurn),
            "NEW_WORKSPACE_PREFILL" => Some(Self::NewWorkspacePrefill),
            "KEEP_NOTE" => Some(Self::KeepNote),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SubsessionReclaimStatus {
    Active,
    PendingMainReclaim,
    MainReclaiming,
    Reclaimed,
    Destroyed,
    ReclaimFailed,
}

impl SubsessionReclaimStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::PendingMainReclaim => "PENDING_MAIN_RECLAIM",
            Self::MainReclaiming => "MAIN_RECLAIMING",
            Self::Reclaimed => "RECLAIMED",
            Self::Destroyed => "DESTROYED",
            Self::ReclaimFailed => "RECLAIM_FAILED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ACTIVE" => Some(Self::Active),
            "PENDING_MAIN_RECLAIM" => Some(Self::PendingMainReclaim),
            "MAIN_RECLAIMING" => Some(Self::MainReclaiming),
            "RECLAIMED" => Some(Self::Reclaimed),
            "DESTROYED" => Some(Self::Destroyed),
            "RECLAIM_FAILED" => Some(Self::ReclaimFailed),
            _ => None,
        }
    }
}

/// Returns true when `session_key` identifies an ephemeral derived draft sub-session (`draft-*`).
pub fn is_ephemeral_draft_session_key(session_key: &str) -> bool {
    session_key
        .trim()
        .to_ascii_lowercase()
        .starts_with("draft-")
}

/// Returns true when `session_key` identifies an automated read-only review sub-session
/// (`review-*`), isolated from `"main"` and from `draft-*`/`sub-*` reclaim merging.
pub fn is_review_subsession_key(session_key: &str) -> bool {
    session_key
        .trim()
        .to_ascii_lowercase()
        .starts_with("review-")
}

/// Returns true when `session_key` identifies a managed isolated sub-session (`sub-*`).
pub fn is_managed_subsession_key(session_key: &str) -> bool {
    session_key.trim().to_ascii_lowercase().starts_with("sub-")
}

/// Returns true when `session_key` identifies any ephemeral isolated sub-session (`sub-*`,
/// legacy `draft-*`, or `review-*`) managed separately from `"main"`.
pub fn is_ephemeral_subsession_key(session_key: &str) -> bool {
    let lower = session_key.trim().to_ascii_lowercase();
    lower.starts_with("sub-") || lower.starts_with("draft-") || lower.starts_with("review-")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AttachmentHandoverStatus {
    #[default]
    ControlLocal,
    HandedOver,
    RetainedFallback,
}

impl AttachmentHandoverStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ControlLocal => "CONTROL_LOCAL",
            Self::HandedOver => "HANDED_OVER",
            Self::RetainedFallback => "RETAINED_FALLBACK",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CONTROL_LOCAL" => Some(Self::ControlLocal),
            "HANDED_OVER" => Some(Self::HandedOver),
            "RETAINED_FALLBACK" => Some(Self::RetainedFallback),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DraftMatchCandidate {
    pub workspace_id: String,
    pub workspace_name: String,
    pub confidence: f32,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DraftAttachment {
    pub attachment_id: String,
    pub draft_id: String,
    pub original_filename: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub handover_status: AttachmentHandoverStatus,
    #[serde(default)]
    pub handover_workspace_id: Option<String>,
    #[serde(default)]
    pub handover_rel_path: Option<String>,
    #[serde(default)]
    pub handover_commit_sha: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DraftExecutionSnapshot {
    pub workspace_id: String,
    #[serde(default)]
    pub workspace_name: Option<String>,
    #[serde(default)]
    pub workspace_status: Option<WorkspaceStatus>,
    #[serde(default)]
    pub workspace_deleted: bool,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub task_status: Option<TaskStatus>,
    #[serde(default)]
    pub task_progress_pct: Option<u8>,
    #[serde(default)]
    pub task_deleted: bool,
    #[serde(default)]
    pub item_id: Option<String>,
    #[serde(default)]
    pub item_status: Option<TaskItemStatus>,
    #[serde(default)]
    pub item_progress_pct: Option<u8>,
    #[serde(default)]
    pub item_deleted: bool,
    #[serde(default)]
    pub session_key: Option<String>,
    #[serde(default)]
    pub subsession_reclaim_status: Option<SubsessionReclaimStatus>,
    #[serde(default)]
    pub main_review_summary: Option<String>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub outcome_preview: Option<String>,
    /// Derived execution state for UI:
    /// `QUEUED` | `RUNNING` | `AWAITING_INPUT` | `AWAITING_REVIEW` | `FAILED` | `PAUSED` | `COMPLETED` | `TARGET_DELETED`
    pub summary_state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftEntry {
    pub draft_id: String,
    pub raw_content: String,
    pub source: DraftSource,
    #[serde(default)]
    pub source_token_id: Option<String>,
    #[serde(default)]
    pub external_ref: Option<String>,
    pub status: DraftStatus,

    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub organized_summary: Option<String>,
    #[serde(default)]
    pub action_items: Vec<String>,
    #[serde(default)]
    pub action_items_done: Vec<bool>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub priority: Option<TaskPriority>,
    #[serde(default)]
    pub user_locked_fields: Vec<String>,

    pub triage_status: DraftTriageStatus,
    #[serde(default)]
    pub triage_provider: Option<DraftTriageMode>,
    #[serde(default)]
    pub triage_error: Option<String>,
    #[serde(default)]
    pub triaged_at: Option<String>,

    #[serde(default)]
    pub matched_workspace_id: Option<String>,
    #[serde(default)]
    pub match_confidence: Option<f32>,
    #[serde(default)]
    pub match_reason: Option<String>,
    #[serde(default)]
    pub match_candidates: Vec<DraftMatchCandidate>,
    #[serde(default)]
    pub suggested_dispatch_mode: Option<DraftDispatchMode>,
    #[serde(default)]
    pub matched_catalog_rev: i64,
    #[serde(default)]
    pub match_stale: bool,

    #[serde(default)]
    pub merged_from_ids: Vec<String>,
    #[serde(default)]
    pub merged_into_draft_id: Option<String>,
    #[serde(default)]
    pub dispatched_mode: Option<DraftDispatchMode>,
    #[serde(default)]
    pub dispatched_workspace_id: Option<String>,
    #[serde(default)]
    pub dispatched_task_id: Option<String>,
    #[serde(default)]
    pub dispatched_item_id: Option<String>,
    #[serde(default)]
    pub dispatched_session_key: Option<String>,
    #[serde(default)]
    pub dispatched_commit_sha: Option<String>,
    #[serde(default)]
    pub dispatched_data_repo_head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dispatched_data_repo_heads: BTreeMap<String, String>,
    #[serde(default)]
    pub dispatched_at: Option<String>,
    #[serde(default)]
    pub dispatch_history: Vec<DraftDispatchAudit>,

    #[serde(default)]
    pub completed_at: Option<String>,
    #[serde(default)]
    pub completed_by: Option<String>,
    #[serde(default)]
    pub resolution_summary: Option<String>,
    #[serde(default)]
    pub reopen_count: u32,
    #[serde(default)]
    pub followup_count: u32,
    #[serde(default)]
    pub last_review_status: Option<String>,
    #[serde(default)]
    pub last_review_note: Option<String>,
    #[serde(default)]
    pub last_reviewed_at: Option<String>,
    #[serde(default)]
    pub subsession_reclaim_status: Option<SubsessionReclaimStatus>,
    #[serde(default)]
    pub subsession_reclaimed_at: Option<String>,
    #[serde(default)]
    pub subsession_destroyed_at: Option<String>,
    #[serde(default)]
    pub main_review_item_id: Option<String>,
    #[serde(default)]
    pub main_review_turn_id: Option<String>,
    #[serde(default)]
    pub main_review_summary: Option<String>,
    #[serde(default)]
    pub delivered_commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub delivered_commits: BTreeMap<String, String>,
    #[serde(default)]
    pub delivered_release_tag: Option<String>,
    #[serde(default)]
    pub delivery_md_pending: bool,
    #[serde(default)]
    pub delivery_sync_note: Option<String>,
    #[serde(default)]
    pub execution: Option<DraftExecutionSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit_notice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<DraftOriginMetadata>,

    #[serde(default)]
    pub attachments: Vec<DraftAttachment>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DraftListCounts {
    pub pending: u64,
    pub dispatched: u64,
    #[serde(default)]
    pub dispatched_attention: u64,
    #[serde(default)]
    pub dispatched_awaiting_review: u64,
    #[serde(default)]
    pub completed: u64,
    pub kept: u64,
    pub merged: u64,
    #[serde(default)]
    pub archived: u64,
    #[serde(default)]
    pub cleanable_terminal: u64,
    pub all: u64,
    pub with_attachments: u64,
    pub life_personal: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftListResponse {
    pub entries: Vec<DraftEntry>,
    pub counts: DraftListCounts,
    #[serde(default)]
    pub workspace_catalog_rev: i64,
    #[serde(default)]
    pub stale_match_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DraftListQuery {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub exec_state: Option<String>,
    #[serde(default)]
    pub domain: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub matched_workspace_id: Option<String>,
    #[serde(default)]
    pub origin_workspace_id: Option<String>,
    #[serde(default)]
    pub has_attachments: Option<bool>,
    #[serde(default)]
    pub sort_by: Option<String>,
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub offset: Option<u32>,
}

fn default_auto_review_max_followups() -> u32 {
    1
}

fn default_auto_handoff_drafts_enabled() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftTriageSettings {
    pub mode: DraftTriageMode,
    #[serde(default)]
    pub llm_endpoint_resource_id: Option<String>,
    #[serde(default)]
    pub llm_model_override: Option<String>,
    pub llm_timeout_secs: u64,
    #[serde(default)]
    pub enable_vision_for_images: bool,
    #[serde(default)]
    pub acp_agent_profile: Option<String>,
    #[serde(default)]
    pub acp_preferred_node_id: Option<String>,
    #[serde(default)]
    pub auto_review_enabled: bool,
    #[serde(default = "default_auto_review_max_followups")]
    pub auto_review_max_followups: u32,
    #[serde(default = "default_auto_handoff_drafts_enabled")]
    pub auto_handoff_drafts_enabled: bool,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateDraftTriageSettingsRequest {
    pub mode: DraftTriageMode,
    #[serde(default)]
    pub llm_endpoint_resource_id: Option<String>,
    #[serde(default)]
    pub llm_model_override: Option<String>,
    #[serde(default)]
    pub llm_timeout_secs: Option<u64>,
    #[serde(default)]
    pub enable_vision_for_images: Option<bool>,
    #[serde(default)]
    pub acp_agent_profile: Option<String>,
    #[serde(default)]
    pub acp_preferred_node_id: Option<String>,
    #[serde(default)]
    pub auto_review_enabled: Option<bool>,
    #[serde(default)]
    pub auto_review_max_followups: Option<u32>,
    #[serde(default)]
    pub auto_handoff_drafts_enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateWorkspaceHandoffDraftRequest {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub reason_outside_workspace: String,
    #[serde(default)]
    pub target_workspace_hint: Option<String>,
    #[serde(default)]
    pub action_items: Vec<String>,
    #[serde(default)]
    pub priority: Option<TaskPriority>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub item_id: Option<String>,
    #[serde(default)]
    pub session_key: Option<String>,
    #[serde(default)]
    pub turn_index: Option<u32>,
    #[serde(default)]
    pub source_open_item: Option<String>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkspaceHandoffDraftResponse {
    pub draft: DraftEntry,
    pub created: bool,
    #[serde(default)]
    pub triage_enqueued: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestDraftTriageSettingsResponse {
    pub ok: bool,
    pub mode: DraftTriageMode,
    pub detail: String,
    pub latency_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftIngestTokenSummary {
    pub token_id: String,
    pub name: String,
    pub masked_prefix: String,
    pub enabled: bool,
    pub default_source: DraftSource,
    #[serde(default)]
    pub default_domain: Option<DraftDomain>,
    #[serde(default)]
    pub default_kind: Option<DraftKind>,
    #[serde(default)]
    pub default_tags: Vec<String>,
    #[serde(default)]
    pub default_workspace_hint: Option<String>,
    #[serde(default)]
    pub allow_direct_dispatch: bool,
    #[serde(default)]
    pub last_used_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CreateDraftIngestTokenRequest {
    pub name: String,
    #[serde(default)]
    pub default_source: Option<DraftSource>,
    #[serde(default)]
    pub default_domain: Option<DraftDomain>,
    #[serde(default)]
    pub default_kind: Option<DraftKind>,
    #[serde(default)]
    pub default_tags: Option<Vec<String>>,
    #[serde(default)]
    pub default_workspace_hint: Option<String>,
    #[serde(default)]
    pub allow_direct_dispatch: Option<bool>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CreateDraftIngestTokenResponse {
    pub token: DraftIngestTokenSummary,
    pub plaintext_token: String,
}

impl std::fmt::Debug for CreateDraftIngestTokenResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateDraftIngestTokenResponse")
            .field("token", &self.token)
            .field("plaintext_token", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchDraftIngestTokenRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub default_source: Option<DraftSource>,
    #[serde(default)]
    pub default_domain: Option<DraftDomain>,
    #[serde(default)]
    pub clear_default_domain: Option<bool>,
    #[serde(default)]
    pub default_kind: Option<DraftKind>,
    #[serde(default)]
    pub clear_default_kind: Option<bool>,
    #[serde(default)]
    pub default_tags: Option<Vec<String>>,
    #[serde(default)]
    pub default_workspace_hint: Option<String>,
    #[serde(default)]
    pub allow_direct_dispatch: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CreateDraftRequest {
    #[serde(default)]
    pub raw_content: String,
    #[serde(default)]
    pub source: Option<DraftSource>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub priority: Option<TaskPriority>,
    #[serde(default, alias = "matched_workspace_id")]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_hint: Option<String>,
    #[serde(default)]
    pub dispatch_immediately: Option<bool>,
    #[serde(default)]
    pub dispatch_mode: Option<DraftDispatchMode>,
    #[serde(default)]
    pub dispatch_trigger_immediately: Option<bool>,
    #[serde(default)]
    pub strict_prefix: Option<bool>,
    #[serde(default)]
    pub auto_triage: Option<bool>,
    #[serde(default)]
    pub async_triage: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchDraftRequest {
    #[serde(default)]
    pub raw_content: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub organized_summary: Option<String>,
    #[serde(default)]
    pub action_items: Option<Vec<String>>,
    #[serde(default)]
    pub action_items_done: Option<Vec<bool>>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub priority: Option<TaskPriority>,
    #[serde(default)]
    pub matched_workspace_id: Option<String>,
    #[serde(default)]
    pub status: Option<DraftStatus>,
    #[serde(default)]
    pub resolution_summary: Option<String>,
    #[serde(default)]
    pub lock_edited_fields: Option<bool>,
    #[serde(default)]
    pub retriage: Option<bool>,
    #[serde(default)]
    pub async_triage: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CompleteDraftRequest {
    #[serde(default)]
    pub resolution_summary: Option<String>,
    #[serde(default)]
    pub complete_acp_session: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReopenDraftRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftBatchAction {
    Complete,
    Keep,
    Archive,
    Reopen,
    Delete,
    Retriage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchDraftActionRequest {
    pub draft_ids: Vec<String>,
    pub action: DraftBatchAction,
    #[serde(default)]
    pub resolution_summary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchDraftSkippedItem {
    pub draft_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BatchDraftActionResponse {
    pub succeeded_ids: Vec<String>,
    #[serde(default)]
    pub skipped: Vec<BatchDraftSkippedItem>,
    #[serde(default)]
    pub freed_attachments: u64,
    #[serde(default)]
    pub freed_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DraftCleanupRequest {
    #[serde(default)]
    pub statuses: Vec<DraftStatus>,
    #[serde(default)]
    pub older_than_days: Option<u32>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub preserve_retained_fallback_attachments: Option<bool>,
    #[serde(default)]
    pub draft_ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct DraftCleanupStatusBreakdown {
    pub completed: u64,
    pub merged: u64,
    pub archived: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DraftCleanupSample {
    pub draft_id: String,
    pub status: DraftStatus,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    pub terminal_at: String,
    pub local_attachments_count: u64,
    pub local_attachments_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DraftCleanupPreviewResponse {
    pub matched_count: u64,
    pub by_status: DraftCleanupStatusBreakdown,
    pub skipped_non_terminal_count: u64,
    pub skipped_protected_attachment_count: u64,
    pub local_attachments_count: u64,
    pub estimated_freed_bytes: u64,
    #[serde(default)]
    pub sample_entries: Vec<DraftCleanupSample>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DraftCleanupResponse {
    pub deleted_count: u64,
    #[serde(default)]
    pub deleted_ids: Vec<String>,
    pub skipped_non_terminal_count: u64,
    pub skipped_protected_attachment_count: u64,
    pub freed_attachments: u64,
    pub freed_bytes: u64,
    pub by_status: DraftCleanupStatusBreakdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftCleanupSettings {
    pub enabled: bool,
    pub statuses: Vec<DraftStatus>,
    pub retention_days: u32,
    pub preserve_retained_fallback_attachments: bool,
    #[serde(default)]
    pub last_run_at: Option<String>,
    #[serde(default)]
    pub last_deleted_count: u64,
    #[serde(default)]
    pub last_freed_bytes: u64,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateDraftCleanupSettingsRequest {
    pub enabled: bool,
    #[serde(default)]
    pub statuses: Vec<DraftStatus>,
    #[serde(default)]
    pub retention_days: Option<u32>,
    #[serde(default)]
    pub preserve_retained_fallback_attachments: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RetriageDraftRequest {
    #[serde(default)]
    pub force_overwrite: bool,
    #[serde(default)]
    pub async_triage: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeDraftsRequest {
    pub draft_ids: Vec<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub raw_content_override: Option<String>,
    #[serde(default)]
    pub auto_triage: Option<bool>,
    #[serde(default)]
    pub async_triage: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DraftDispatchAudit {
    pub from_workspace_id: String,
    pub to_workspace_id: String,
    #[serde(default)]
    pub from_task_id: Option<String>,
    #[serde(default)]
    pub from_item_id: Option<String>,
    #[serde(default)]
    pub from_session_key: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    pub rerouted_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RematchDraftsMode {
    L1Only,
    #[default]
    FullRetriage,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RematchDraftsRequest {
    #[serde(default)]
    pub draft_ids: Option<Vec<String>>,
    #[serde(default)]
    pub mode: RematchDraftsMode,
    #[serde(default)]
    pub only_stale: Option<bool>,
    #[serde(default)]
    pub force_overwrite: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RematchDraftsResponse {
    pub catalog_rev: i64,
    pub affected_count: u64,
    #[serde(default)]
    pub enqueued_ids: Vec<String>,
    #[serde(default)]
    pub l1_updated_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RerouteDraftRequest {
    pub target_workspace_id: String,
    #[serde(default)]
    pub mode: DraftDispatchMode,
    #[serde(default)]
    pub existing_task_id: Option<String>,
    #[serde(default)]
    pub task_name: Option<String>,
    #[serde(default)]
    pub agent_profile: Option<String>,
    #[serde(default)]
    pub session_target: Option<String>,
    #[serde(default)]
    pub trigger_immediately: Option<bool>,
    #[serde(default)]
    pub handover_attachments: Option<bool>,
    #[serde(default)]
    pub interrupt_running: Option<bool>,
    #[serde(default)]
    pub mark_old_handover: Option<bool>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RerouteDraftResponse {
    pub draft: DraftEntry,
    #[serde(default)]
    pub cancelled_old_item_id: Option<String>,
    #[serde(default)]
    pub created_task_id: Option<String>,
    #[serde(default)]
    pub created_item_id: Option<String>,
    #[serde(default)]
    pub created_session_key: Option<String>,
    #[serde(default)]
    pub handover_commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_warning: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatchDraftRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub mode: DraftDispatchMode,
    #[serde(default)]
    pub existing_task_id: Option<String>,
    #[serde(default)]
    pub task_name: Option<String>,
    #[serde(default)]
    pub agent_profile: Option<String>,
    #[serde(default)]
    pub session_target: Option<String>,
    #[serde(default)]
    pub trigger_immediately: Option<bool>,
    #[serde(default)]
    pub handover_attachments: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatchDraftResponse {
    pub draft: DraftEntry,
    #[serde(default)]
    pub created_task_id: Option<String>,
    #[serde(default)]
    pub created_item_id: Option<String>,
    #[serde(default)]
    pub handover_dir: Option<String>,
    #[serde(default)]
    pub handover_commit_sha: Option<String>,
    pub node_sync_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_warning: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrphanedDraftDispatchAnomaly {
    pub draft_id: String,
    pub draft_status: DraftStatus,
    pub workspace_id: String,
    pub task_id: String,
    pub item_id: String,
    pub item_status: TaskItemStatus,
    #[serde(default)]
    pub session_key: Option<String>,
    pub inferred_mode: DraftDispatchMode,
    pub reason: String,
    pub repaired: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct DraftDispatchConsistencyReport {
    pub checked_undispatched_drafts: u64,
    pub anomalies_found: u64,
    pub anomalies_repaired: u64,
    #[serde(default)]
    pub anomalies: Vec<OrphanedDraftDispatchAnomaly>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerDraftResponse {
    pub draft: DraftEntry,
    pub workspace_id: String,
    pub item_id: String,
    #[serde(default)]
    pub session_key: Option<String>,
    /// One of `"DISPATCHED"`, `"QUEUED_FOR_NEXT_IDLE"`, `"SCHEDULING"`.
    pub dispatch_state: String,
    #[serde(default)]
    pub migrated_session_key: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FollowupDraftRequest {
    #[serde(default)]
    pub instruction: Option<String>,
    #[serde(default)]
    pub include_unchecked_action_items: Option<bool>,
    #[serde(default)]
    pub agent_profile: Option<String>,
    #[serde(default)]
    pub trigger_immediately: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FollowupDraftResponse {
    pub draft: DraftEntry,
    pub workspace_id: String,
    pub task_id: String,
    pub created_item_id: String,
    pub session_key: String,
    pub followup_round: u32,
    /// One of `"DISPATCHED"`, `"QUEUED_FOR_NEXT_IDLE"`, `"SCHEDULING"`, `"QUEUED"`.
    pub dispatch_state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestAttachmentPayload {
    pub filename: String,
    pub mime_type: String,
    pub content_base64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct IngestDraftRequest {
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default, alias = "matched_workspace_id")]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_hint: Option<String>,
    #[serde(default)]
    pub dispatch_immediately: Option<bool>,
    #[serde(default)]
    pub dispatch_mode: Option<DraftDispatchMode>,
    #[serde(default)]
    pub dispatch_trigger_immediately: Option<bool>,
    #[serde(default)]
    pub strict_prefix: Option<bool>,
    #[serde(default)]
    pub external_ref: Option<String>,
    #[serde(default)]
    pub attachments: Vec<IngestAttachmentPayload>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestDraftResponse {
    pub draft: DraftEntry,
    pub deduplicated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTriageWorkspaceDigest {
    pub workspace_id: String,
    pub name: String,
    pub owner_group: String,
    pub common_goal: String,
    pub affinity_tags: Vec<String>,
    pub routing_keywords: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repo_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feature_hints: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub doc_hints: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shared_links: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AgentTriageAttachmentExcerpt {
    pub filename: String,
    pub mime_type: String,
    pub excerpt: String,
    #[serde(default)]
    pub truncated: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AgentTriageRequest {
    pub draft_id: String,
    pub agent_profile: String,
    pub raw_content: String,
    pub attachment_hints: Vec<String>,
    pub workspace_catalog: Vec<AgentTriageWorkspaceDigest>,
    #[serde(default)]
    pub locked_workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_workspace_brief: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub text_attachment_excerpts: Vec<AgentTriageAttachmentExcerpt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_provider_injection: Option<crate::WorkOrchProviderInjectionBundle>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub llm_env_vars: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_model_override: Option<String>,
}

impl std::fmt::Debug for AgentTriageRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentTriageRequest")
            .field("draft_id", &self.draft_id)
            .field("agent_profile", &self.agent_profile)
            .field("raw_content_len", &self.raw_content.len())
            .field("attachment_hints", &self.attachment_hints)
            .field("workspace_catalog_len", &self.workspace_catalog.len())
            .field("locked_workspace_id", &self.locked_workspace_id)
            .field("workspace_hint", &self.workspace_hint)
            .field(
                "target_workspace_brief_present",
                &self.target_workspace_brief.is_some(),
            )
            .field(
                "text_attachment_excerpts_len",
                &self.text_attachment_excerpts.len(),
            )
            .field("llm_provider_injection", &self.llm_provider_injection)
            .field(
                "llm_env_var_keys",
                &self.llm_env_vars.keys().collect::<Vec<_>>(),
            )
            .field("llm_model_override", &self.llm_model_override)
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTriageResponse {
    pub result_json: Value,
    pub provider_detail: String,
}

fn take_chars_and_bytes(s: &str, max_chars: usize, max_bytes: usize) -> String {
    let mut out = String::new();
    for ch in s.chars().take(max_chars) {
        if out.len() + ch.len_utf8() > max_bytes {
            break;
        }
        out.push(ch);
    }
    out
}

fn is_windows_reserved_stem(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name).to_ascii_uppercase();
    matches!(
        stem.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

/// Sanitize a user-supplied attachment filename to prevent path traversal, Windows reserved names,
/// and invalid path characters, preserving extension and keeping length <= 120 chars / <= 200 UTF-8 bytes.
pub fn sanitize_attachment_filename(raw: &str) -> String {
    let base = raw.rsplit(['/', '\\']).next().unwrap_or("").trim();
    let mut cleaned = String::with_capacity(base.len());
    for ch in base.chars() {
        if ch.is_control()
            || matches!(
                ch,
                '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\0'
            )
        {
            cleaned.push('_');
        } else {
            cleaned.push(ch);
        }
    }
    while cleaned.contains("..") {
        cleaned = cleaned.replace("..", ".");
    }
    let trimmed = cleaned.trim_matches(|c: char| c == '.' || c.is_whitespace());
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return "attachment.bin".to_string();
    }

    let candidate = if trimmed.chars().count() <= 120 && trimmed.len() <= 200 {
        trimmed.to_string()
    } else if let Some((stem, ext)) = trimmed.rsplit_once('.') {
        let ext_clean = take_chars_and_bytes(
            ext.trim_matches(|c: char| c == '.' || c.is_whitespace()),
            16,
            32,
        );
        if ext_clean.is_empty() {
            take_chars_and_bytes(trimmed, 120, 200)
        } else {
            let max_stem_chars = 120usize
                .saturating_sub(ext_clean.chars().count() + 1)
                .max(1);
            let max_stem_bytes = 200usize.saturating_sub(ext_clean.len() + 1).max(1);
            let stem_clean = take_chars_and_bytes(stem, max_stem_chars, max_stem_bytes)
                .trim_matches(|c: char| c == '.' || c.is_whitespace())
                .to_string();
            if stem_clean.is_empty() {
                format!("att.{ext_clean}")
            } else {
                format!("{stem_clean}.{ext_clean}")
            }
        }
    } else {
        take_chars_and_bytes(trimmed, 120, 200)
    };

    let normalized = candidate
        .trim_matches(|c: char| c == '.' || c.is_whitespace())
        .to_string();
    if normalized.is_empty() || normalized == "." || normalized == ".." {
        return "attachment.bin".to_string();
    }
    if is_windows_reserved_stem(&normalized) {
        let prefixed = format!("_{normalized}");
        return take_chars_and_bytes(&prefixed, 120, 200);
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_attachment_filename_handles_traversal_and_long_names() {
        assert_eq!(sanitize_attachment_filename("../../etc/passwd"), "passwd");
        assert_eq!(
            sanitize_attachment_filename(r"C:\fakepath\..hidden..png"),
            "hidden.png"
        );
        assert_eq!(sanitize_attachment_filename("..."), "attachment.bin");
        assert_eq!(sanitize_attachment_filename(". ."), "attachment.bin");
        assert_eq!(sanitize_attachment_filename(". .."), "attachment.bin");
        assert_eq!(sanitize_attachment_filename(""), "attachment.bin");
        assert_eq!(sanitize_attachment_filename("report."), "report");
        assert_eq!(sanitize_attachment_filename("CON.png"), "_CON.png");
        assert_eq!(sanitize_attachment_filename("nul"), "_nul");

        let long_name = format!("{}.png", "a".repeat(150));
        let sanitized = sanitize_attachment_filename(&long_name);
        assert!(sanitized.chars().count() <= 120);
        assert!(sanitized.len() <= 200);
        assert!(sanitized.ends_with(".png"));

        let cjk_long = format!("{}.png", "中".repeat(90));
        let cjk_sanitized = sanitize_attachment_filename(&cjk_long);
        assert!(cjk_sanitized.chars().count() <= 120);
        assert!(cjk_sanitized.len() <= 200);
        assert!(cjk_sanitized.ends_with(".png"));
    }

    #[test]
    fn ingest_token_response_redacts_debug_plaintext() {
        let resp = CreateDraftIngestTokenResponse {
            token: DraftIngestTokenSummary {
                token_id: "TOK-1".into(),
                name: "shortcut".into(),
                masked_prefix: "tf_in_abcd...".into(),
                enabled: true,
                default_source: DraftSource::Shortcut,
                default_domain: None,
                default_kind: None,
                default_tags: vec![],
                default_workspace_hint: None,
                allow_direct_dispatch: false,
                last_used_at: None,
                created_at: "2026-01-01T00:00:00Z".into(),
            },
            plaintext_token: "tf_in_super_secret_token_value".into(),
        };
        let dbg = format!("{resp:?}");
        assert!(!dbg.contains("tf_in_super_secret_token_value"));
        assert!(dbg.contains("[REDACTED]"));
    }

    #[test]
    fn draft_enums_parse_and_roundtrip() {
        assert_eq!(DraftDomain::parse("life"), Some(DraftDomain::Life));
        assert_eq!(DraftKind::parse("issue"), Some(DraftKind::Issue));
        assert_eq!(DraftStatus::parse("triaged"), Some(DraftStatus::Triaged));
        assert_eq!(DraftSource::parse("shortcut"), Some(DraftSource::Shortcut));
        assert_eq!(
            DraftSource::parse("SELF_INSPECTION"),
            Some(DraftSource::SelfInspection)
        );
        assert_eq!(DraftSource::SelfInspection.as_str(), "SELF_INSPECTION");
        assert_eq!(
            DraftTriageMode::parse("llm_api"),
            Some(DraftTriageMode::LlmApi)
        );
        assert_eq!(
            DraftTriageMode::parse("self_inspection"),
            Some(DraftTriageMode::SelfInspection)
        );
        assert_eq!(DraftTriageMode::SelfInspection.as_str(), "SELF_INSPECTION");
        assert!(DraftTriageMode::RulesOnly.is_configurable_engine());
        assert!(DraftTriageMode::LlmApi.is_configurable_engine());
        assert!(DraftTriageMode::AcpAgent.is_configurable_engine());
        assert!(!DraftTriageMode::SelfInspection.is_configurable_engine());
        assert_eq!(
            AttachmentHandoverStatus::parse("handed_over"),
            Some(AttachmentHandoverStatus::HandedOver)
        );

        let val = serde_json::to_string(&DraftTriageMode::AcpAgent).unwrap();
        assert_eq!(val, "\"ACP_AGENT\"");
    }

    #[test]
    fn ephemeral_subsession_key_covers_sub_and_draft_prefixes() {
        assert!(is_ephemeral_subsession_key("sub-1"));
        assert!(is_ephemeral_subsession_key("draft-1"));
        assert!(!is_ephemeral_subsession_key("main"));
    }

    #[test]
    fn agent_triage_request_debug_redacts_llm_env_values() {
        let req = AgentTriageRequest {
            draft_id: "DRF-DBG".into(),
            agent_profile: "workorch".into(),
            raw_content: "raw-secret-prompt".into(),
            attachment_hints: vec![],
            workspace_catalog: vec![],
            locked_workspace_id: None,
            workspace_hint: None,
            target_workspace_brief: Some("brief".into()),
            text_attachment_excerpts: vec![],
            llm_provider_injection: None,
            llm_env_vars: BTreeMap::from([("WORKORCH_API_KEY".into(), "sk-secret-dbg-999".into())]),
            llm_model_override: Some("gpt-4.1".into()),
        };
        let dbg = format!("{req:?}");
        assert!(dbg.contains("llm_env_var_keys"), "dbg={dbg}");
        assert!(dbg.contains("WORKORCH_API_KEY"), "dbg={dbg}");
        assert!(!dbg.contains("sk-secret-dbg-999"), "secret leaked: {dbg}");
        assert!(
            !dbg.contains("raw-secret-prompt"),
            "raw content leaked: {dbg}"
        );
    }

    #[test]
    fn v222_handoff_draft_proto_defaults_and_roundtrip() {
        assert_eq!(DraftSource::WorkspaceHandoff.as_str(), "WORKSPACE_HANDOFF");
        assert_eq!(
            DraftSource::parse("workspace_handoff"),
            Some(DraftSource::WorkspaceHandoff)
        );
        // Rolling-upgrade default on DraftTriageSettings
        let legacy_cfg: DraftTriageSettings = serde_json::from_str(
            r#"{"mode":"RULES_ONLY","llm_timeout_secs":25,"updated_at":"2026-12-31T00:00:00Z"}"#,
        )
        .unwrap();
        assert!(legacy_cfg.auto_handoff_drafts_enabled);

        let origin = DraftOriginMetadata {
            origin_workspace_id: "WS-SRC".into(),
            origin_workspace_name: Some("Source WS".into()),
            origin_task_id: Some("TSK-1".into()),
            origin_item_id: Some("ITM-1".into()),
            origin_session_key: Some("main".into()),
            origin_turn_index: Some(4),
            reason_outside_workspace: "requires backend repo in WS-DST".into(),
            target_workspace_hint: Some("WS-DST".into()),
            handoff_depth: 1,
            source_channel: Some("TURN_HARVEST".into()),
        };
        let rt: DraftOriginMetadata =
            serde_json::from_str(&serde_json::to_string(&origin).unwrap()).unwrap();
        assert_eq!(rt, origin);

        let harvest = crate::model::TurnHarvestRecord {
            summary: "ok".into(),
            handoff_drafts: vec![crate::model::TurnHandoffDraftItem {
                title: "Fix API".into(),
                summary: "Update endpoint".into(),
                reason_outside_workspace: "Owned by WS-DST".into(),
                target_workspace_hint: Some("WS-DST".into()),
                action_items: vec!["Add route".into()],
                priority: Some(TaskPriority::P1),
                kind: Some(DraftKind::Issue),
            }],
            ..Default::default()
        };
        let rt_h: crate::model::TurnHarvestRecord =
            serde_json::from_str(&serde_json::to_string(&harvest).unwrap()).unwrap();
        assert_eq!(rt_h.handoff_drafts.len(), 1);
        assert_eq!(rt_h.handoff_drafts[0].title, "Fix API");
    }
}
