use crate::repo::{TaskFlowRepo, db_err, now_utc_str, parse_utc};
use chrono::Utc;
use ring::rand::{SecureRandom, SystemRandom};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{FromRow, QueryBuilder, Sqlite, SqliteConnection};
use std::collections::{BTreeMap, HashMap, HashSet};
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, AttachmentHandoverStatus, CreateDraftIngestTokenRequest,
    CreateDraftIngestTokenResponse, CreateTaskItemRequest, CreateWorkTaskRequest,
    DataRepoRuntimeState, DataRepoSyncPolicy, DraftAttachment, DraftCleanupPreviewResponse,
    DraftCleanupRequest, DraftCleanupResponse, DraftCleanupSample, DraftCleanupSettings,
    DraftCleanupStatusBreakdown, DraftDispatchAudit, DraftDispatchConsistencyReport,
    DraftDispatchMode, DraftDomain, DraftEntry, DraftExecutionSnapshot, DraftIngestTokenSummary,
    DraftKind, DraftListCounts, DraftListQuery, DraftListResponse, DraftMatchCandidate,
    DraftOriginMetadata, DraftSource, DraftStatus, DraftTriageMode, DraftTriageSettings,
    DraftTriageStatus, MergeDraftsRequest, OrphanedDraftDispatchAnomaly,
    PatchDraftIngestTokenRequest, PatchDraftRequest, PatchTaskItemRequest, ProcessDataStoreConfig,
    SessionMode, SubsessionReclaimStatus, TaskFlowError, TaskFlowResult, TaskItem, TaskItemAction,
    TaskItemStatus, TaskPriority, TaskStatus, TurnAttachmentRef, UpdateDraftCleanupSettingsRequest,
    UpdateDraftTriageSettingsRequest, WorkTask, Workspace, WorkspaceStatus,
    is_ephemeral_draft_session_key,
};
use uuid::Uuid;

pub const MAX_DRAFT_RAW_CONTENT_BYTES: usize = 256 * 1024;
pub const MAX_DRAFT_TAGS_COUNT: usize = 50;
pub const MAX_DRAFT_ATTACHMENTS_COUNT: usize = 20;
pub const MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64: u64 = 50 * 1024 * 1024;

#[derive(Debug, Clone, Default)]
pub struct CreateDraftRecord {
    pub draft_id: Option<String>,
    pub raw_content: String,
    pub source: DraftSource,
    pub source_token_id: Option<String>,
    pub external_ref: Option<String>,
    pub title: Option<String>,
    pub domain: Option<DraftDomain>,
    pub kind: Option<DraftKind>,
    pub tags: Vec<String>,
    pub priority: Option<TaskPriority>,
    pub matched_workspace_id: Option<String>,
    pub match_confidence: Option<f32>,
    pub match_reason: Option<String>,
    pub match_candidates: Vec<DraftMatchCandidate>,
    pub matched_catalog_rev: Option<i64>,
    /// Optional explicit initial user-locked fields. When `None`, defaults to locking
    /// any non-empty `title`/`domain`/`kind`/`tags`/`priority`/`matched_workspace_id` supplied on creation.
    pub initial_locked_fields: Option<Vec<String>>,
    /// Cross-workspace handoff provenance when `source == DraftSource::WorkspaceHandoff`.
    pub origin: Option<DraftOriginMetadata>,
}

#[derive(Debug, Clone)]
pub struct DraftTriageUpdate {
    pub title: Option<String>,
    pub organized_summary: Option<String>,
    pub action_items: Vec<String>,
    pub domain: Option<DraftDomain>,
    pub kind: Option<DraftKind>,
    pub tags: Vec<String>,
    pub priority: Option<TaskPriority>,
    pub triage_status: DraftTriageStatus,
    pub triage_provider: DraftTriageMode,
    pub triage_error: Option<String>,
    pub matched_workspace_id: Option<String>,
    pub match_confidence: Option<f32>,
    pub match_reason: Option<String>,
    pub match_candidates: Vec<DraftMatchCandidate>,
    pub suggested_dispatch_mode: Option<DraftDispatchMode>,
    pub matched_catalog_rev: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct NewDraftAttachmentRecord {
    pub attachment_id: Option<String>,
    pub draft_id: String,
    pub original_filename: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub storage_rel_path: String,
}

#[derive(Debug, Clone)]
pub struct AttachmentHandoverUpdate {
    pub attachment_id: String,
    pub handover_status: AttachmentHandoverStatus,
    pub handover_workspace_id: Option<String>,
    pub handover_rel_path: Option<String>,
    pub handover_commit_sha: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DraftDispatchRecord {
    pub draft_id: String,
    pub dispatched_mode: DraftDispatchMode,
    pub workspace_id: String,
    pub task_id: Option<String>,
    pub item_id: Option<String>,
    pub session_key: Option<String>,
    pub commit_sha: Option<String>,
    pub attachment_updates: Vec<AttachmentHandoverUpdate>,
}

#[derive(Debug, Clone)]
pub struct AtomicWorkTaskDraftDispatch {
    pub draft_id: String,
    pub dispatched_mode: DraftDispatchMode,
    pub workspace_id: String,
    pub existing_task_id: Option<String>,
    pub create_task_req: Option<CreateWorkTaskRequest>,
    pub create_item_req: CreateTaskItemRequest,
    pub session_key: Option<String>,
    pub commit_sha: Option<String>,
    pub attachment_updates: Vec<AttachmentHandoverUpdate>,
}

#[derive(Debug, Clone)]
pub struct AtomicDraftDispatchResult {
    pub draft: DraftEntry,
    pub workspace: Workspace,
    pub task: WorkTask,
    pub item: TaskItem,
    pub cleanup_paths: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct AtomicAcpTurnDraftDispatch {
    pub draft_id: String,
    pub workspace_id: String,
    pub session_key: String,
    pub agent_profile: String,
    pub permission_mode: AcpPermissionMode,
    pub prompt: String,
    pub model: Option<String>,
    pub thought_level: Option<String>,
    pub attachments: Vec<TurnAttachmentRef>,
    pub main_system_context: Option<String>,
    pub commit_sha: Option<String>,
    pub attachment_updates: Vec<AttachmentHandoverUpdate>,
}

#[derive(Debug, Clone)]
pub struct AtomicAcpTurnDispatchResult {
    pub draft: DraftEntry,
    pub workspace: Workspace,
    pub task: WorkTask,
    pub item: TaskItem,
    pub reused_idle: bool,
    pub needs_start_or_resume: bool,
    pub cleanup_paths: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct AtomicDraftFollowupInput {
    pub draft_id: String,
    pub expected_item_id: Option<String>,
    pub workspace_id: String,
    pub existing_task_id: Option<String>,
    pub create_task_req: Option<CreateWorkTaskRequest>,
    pub create_item_req: CreateTaskItemRequest,
    pub session_key: String,
    pub review_status: Option<String>,
    pub review_note: Option<String>,
    pub supersede_failed_item_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AtomicDraftFollowupResult {
    pub draft: DraftEntry,
    pub task_id: String,
    pub item: TaskItem,
}

#[derive(Debug, Clone)]
pub struct PlannedMergedAttachment {
    pub new_attachment_id: String,
    pub src_rel_path: String,
    pub dst_rel_path: String,
    pub original_filename: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone)]
pub struct PreparedMergePlan {
    pub new_draft_id: String,
    pub unique_source_ids: Vec<String>,
    pub attachments: Vec<PlannedMergedAttachment>,
    pub copy_pairs: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryMdClearTarget {
    pub draft_id: String,
    pub delivered_commit_sha: Option<String>,
    pub delivered_release_tag: Option<String>,
    pub delivery_sync_note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryMdClearTargetEx {
    pub base: DeliveryMdClearTarget,
    pub delivered_commits_json: Option<String>,
}

/// Optional SQL CAS guards for [`TaskFlowRepo::record_drafts_delivery_state_with_cas`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeliveryStateCasGuard {
    pub only_if_unbound: bool,
    pub expected_item_id: Option<String>,
    pub expected_followup_count: Option<u32>,
    pub expected_reopen_count: Option<u32>,
}

#[derive(FromRow)]
struct DraftEntryRow {
    draft_id: String,
    raw_content: String,
    source: String,
    source_token_id: Option<String>,
    external_ref: Option<String>,
    status: String,
    title: Option<String>,
    organized_summary: Option<String>,
    action_items_json: String,
    action_items_done_json: String,
    domain: Option<String>,
    kind: Option<String>,
    tags_json: String,
    priority: Option<String>,
    user_locked_fields_json: String,
    triage_status: String,
    triage_provider: Option<String>,
    triage_error: Option<String>,
    triaged_at: Option<String>,
    matched_workspace_id: Option<String>,
    match_confidence: Option<f64>,
    match_reason: Option<String>,
    match_candidates_json: String,
    suggested_dispatch_mode: Option<String>,
    matched_catalog_rev: i64,
    merged_from_ids_json: String,
    merged_into_draft_id: Option<String>,
    dispatched_mode: Option<String>,
    dispatched_workspace_id: Option<String>,
    dispatched_task_id: Option<String>,
    dispatched_item_id: Option<String>,
    dispatched_session_key: Option<String>,
    dispatched_commit_sha: Option<String>,
    dispatched_data_repo_head_sha: Option<String>,
    dispatched_data_repo_heads_json: Option<String>,
    dispatched_at: Option<String>,
    dispatch_history_json: String,
    completed_at: Option<String>,
    completed_by: Option<String>,
    resolution_summary: Option<String>,
    reopen_count: i64,
    followup_count: i64,
    last_review_status: Option<String>,
    last_review_note: Option<String>,
    last_reviewed_at: Option<String>,
    subsession_reclaim_status: Option<String>,
    subsession_reclaimed_at: Option<String>,
    subsession_destroyed_at: Option<String>,
    main_review_item_id: Option<String>,
    main_review_turn_id: Option<String>,
    main_review_summary: Option<String>,
    delivered_commit_sha: Option<String>,
    delivered_commits_json: Option<String>,
    delivered_release_tag: Option<String>,
    delivery_md_pending: i64,
    delivery_sync_note: Option<String>,
    origin_workspace_id: Option<String>,
    origin_meta_json: Option<String>,
    handoff_depth: i64,
    created_at: String,
    updated_at: String,
}

fn align_action_items_done(
    old_items: &[String],
    old_done: &[bool],
    new_items: &[String],
    explicit_done: Option<Vec<bool>>,
) -> Vec<bool> {
    if let Some(mut done) = explicit_done {
        done.resize(new_items.len(), false);
        return done;
    }
    let mut prev_map: HashMap<&str, bool> = HashMap::new();
    for (idx, item) in old_items.iter().enumerate() {
        let checked = old_done.get(idx).copied().unwrap_or(false);
        prev_map.insert(item.as_str(), checked);
    }
    new_items
        .iter()
        .map(|it| prev_map.get(it.as_str()).copied().unwrap_or(false))
        .collect()
}

fn parse_json_vec<T: DeserializeOwned>(raw: &str, col: &str) -> TaskFlowResult<Vec<T>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str::<Vec<T>>(trimmed).map_err(|e| {
        tracing::warn!(column = col, error = %e, "failed to deserialize draft JSON column");
        TaskFlowError::Internal(format!("corrupted draft JSON column '{col}': {e}"))
    })
}

impl DraftEntryRow {
    fn into_model(self, attachments: Vec<DraftAttachment>) -> TaskFlowResult<DraftEntry> {
        let source = DraftSource::parse(&self.source).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft source '{}' on '{}'",
                self.source, self.draft_id
            ))
        })?;
        let status = DraftStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{}' on '{}'",
                self.status, self.draft_id
            ))
        })?;
        let triage_status = DraftTriageStatus::parse(&self.triage_status).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft triage_status '{}' on '{}'",
                self.triage_status, self.draft_id
            ))
        })?;
        let action_items: Vec<String> =
            parse_json_vec(&self.action_items_json, "action_items_json")?;
        let mut action_items_done: Vec<bool> =
            parse_json_vec(&self.action_items_done_json, "action_items_done_json")?;
        action_items_done.resize(action_items.len(), false);
        let tags = parse_json_vec(&self.tags_json, "tags_json")?;
        let user_locked_fields =
            parse_json_vec(&self.user_locked_fields_json, "user_locked_fields_json")?;
        let match_candidates =
            parse_json_vec(&self.match_candidates_json, "match_candidates_json")?;
        let merged_from_ids = parse_json_vec(&self.merged_from_ids_json, "merged_from_ids_json")?;
        let dispatch_history: Vec<DraftDispatchAudit> =
            parse_json_vec(&self.dispatch_history_json, "dispatch_history_json")?;
        let dispatched_data_repo_heads: BTreeMap<String, String> = self
            .dispatched_data_repo_heads_json
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| {
                TaskFlowError::Internal(format!(
                    "corrupted draft JSON column 'dispatched_data_repo_heads_json': {e}"
                ))
            })?
            .unwrap_or_default();
        let delivered_commits: BTreeMap<String, String> = self
            .delivered_commits_json
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| {
                TaskFlowError::Internal(format!(
                    "corrupted draft JSON column 'delivered_commits_json': {e}"
                ))
            })?
            .unwrap_or_default();

        let origin = self
            .origin_meta_json
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| serde_json::from_str::<DraftOriginMetadata>(s).ok())
            .map(|mut o| {
                if o.origin_workspace_id.trim().is_empty()
                    && let Some(ref wid) = self.origin_workspace_id
                {
                    o.origin_workspace_id = wid.clone();
                }
                if o.handoff_depth == 0 && self.handoff_depth > 0 {
                    o.handoff_depth = self.handoff_depth as u32;
                }
                o
            })
            .or_else(|| {
                self.origin_workspace_id
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .map(|wid| DraftOriginMetadata {
                        origin_workspace_id: wid,
                        handoff_depth: self.handoff_depth.max(0) as u32,
                        ..Default::default()
                    })
            });

        Ok(DraftEntry {
            draft_id: self.draft_id,
            raw_content: self.raw_content,
            source,
            source_token_id: self.source_token_id,
            external_ref: self.external_ref,
            status,
            title: self.title,
            organized_summary: self.organized_summary,
            action_items,
            action_items_done,
            domain: self.domain.as_deref().and_then(DraftDomain::parse),
            kind: self.kind.as_deref().and_then(DraftKind::parse),
            tags,
            priority: self.priority.as_deref().and_then(TaskPriority::parse),
            user_locked_fields,
            triage_status,
            triage_provider: self
                .triage_provider
                .as_deref()
                .and_then(DraftTriageMode::parse),
            triage_error: self.triage_error,
            triaged_at: self.triaged_at,
            matched_workspace_id: self.matched_workspace_id,
            match_confidence: self.match_confidence.map(|v| v as f32),
            match_reason: self.match_reason,
            match_candidates,
            suggested_dispatch_mode: self
                .suggested_dispatch_mode
                .as_deref()
                .and_then(DraftDispatchMode::parse),
            matched_catalog_rev: self.matched_catalog_rev,
            match_stale: false,
            merged_from_ids,
            merged_into_draft_id: self.merged_into_draft_id,
            dispatched_mode: self
                .dispatched_mode
                .as_deref()
                .and_then(DraftDispatchMode::parse),
            dispatched_workspace_id: self.dispatched_workspace_id,
            dispatched_task_id: self.dispatched_task_id,
            dispatched_item_id: self.dispatched_item_id,
            dispatched_session_key: self.dispatched_session_key,
            dispatched_commit_sha: self.dispatched_commit_sha,
            dispatched_data_repo_head_sha: self.dispatched_data_repo_head_sha,
            dispatched_data_repo_heads,
            dispatched_at: self.dispatched_at,
            dispatch_history,
            completed_at: self.completed_at,
            completed_by: self.completed_by,
            resolution_summary: self.resolution_summary,
            reopen_count: self.reopen_count.max(0) as u32,
            followup_count: self.followup_count.max(0) as u32,
            last_review_status: self.last_review_status,
            last_review_note: self.last_review_note,
            last_reviewed_at: self.last_reviewed_at,
            subsession_reclaim_status: self
                .subsession_reclaim_status
                .as_deref()
                .and_then(SubsessionReclaimStatus::parse),
            subsession_reclaimed_at: self.subsession_reclaimed_at,
            subsession_destroyed_at: self.subsession_destroyed_at,
            main_review_item_id: self.main_review_item_id,
            main_review_turn_id: self.main_review_turn_id,
            main_review_summary: self.main_review_summary,
            delivered_commit_sha: self.delivered_commit_sha,
            delivered_commits,
            delivered_release_tag: self.delivered_release_tag,
            delivery_md_pending: self.delivery_md_pending != 0,
            delivery_sync_note: self.delivery_sync_note,
            execution: None,
            submit_notice: None,
            origin,
            attachments,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(FromRow)]
struct DraftAttachmentRow {
    attachment_id: String,
    draft_id: String,
    original_filename: String,
    mime_type: String,
    size_bytes: i64,
    sha256: String,
    storage_rel_path: Option<String>,
    handover_status: String,
    handover_workspace_id: Option<String>,
    handover_rel_path: Option<String>,
    handover_commit_sha: Option<String>,
    created_at: String,
}

impl DraftAttachmentRow {
    fn into_model(self) -> TaskFlowResult<(DraftAttachment, Option<String>)> {
        let handover_status =
            AttachmentHandoverStatus::parse(&self.handover_status).ok_or_else(|| {
                TaskFlowError::Internal(format!(
                    "invalid attachment handover_status '{}' on '{}'",
                    self.handover_status, self.attachment_id
                ))
            })?;
        let model = DraftAttachment {
            attachment_id: self.attachment_id,
            draft_id: self.draft_id,
            original_filename: self.original_filename,
            mime_type: self.mime_type,
            size_bytes: self.size_bytes.max(0) as u64,
            sha256: self.sha256,
            handover_status,
            handover_workspace_id: self.handover_workspace_id,
            handover_rel_path: self.handover_rel_path,
            handover_commit_sha: self.handover_commit_sha,
            created_at: self.created_at,
        };
        Ok((model, self.storage_rel_path))
    }
}

#[derive(FromRow)]
struct DraftIngestTokenRow {
    token_id: String,
    name: String,
    masked_prefix: String,
    enabled: i64,
    default_source: String,
    default_domain: Option<String>,
    default_kind: Option<String>,
    default_tags_json: String,
    default_workspace_hint: Option<String>,
    allow_direct_dispatch: i64,
    last_used_at: Option<String>,
    created_at: String,
}

impl DraftIngestTokenRow {
    fn into_summary(self) -> TaskFlowResult<DraftIngestTokenSummary> {
        let default_source = DraftSource::parse(&self.default_source).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid token default_source '{}' on '{}'",
                self.default_source, self.token_id
            ))
        })?;
        let default_tags = parse_json_vec(&self.default_tags_json, "default_tags_json")?;
        Ok(DraftIngestTokenSummary {
            token_id: self.token_id,
            name: self.name,
            masked_prefix: self.masked_prefix,
            enabled: self.enabled != 0,
            default_source,
            default_domain: self.default_domain.as_deref().and_then(DraftDomain::parse),
            default_kind: self.default_kind.as_deref().and_then(DraftKind::parse),
            default_tags,
            default_workspace_hint: self.default_workspace_hint,
            allow_direct_dispatch: self.allow_direct_dispatch != 0,
            last_used_at: self.last_used_at,
            created_at: self.created_at,
        })
    }
}

#[derive(FromRow)]
struct DraftTriageSettingsRow {
    mode: String,
    llm_endpoint_resource_id: Option<String>,
    llm_model_override: Option<String>,
    llm_timeout_secs: i64,
    enable_vision_for_images: i64,
    acp_agent_profile: Option<String>,
    acp_preferred_node_id: Option<String>,
    auto_review_enabled: i64,
    auto_review_max_followups: i64,
    auto_handoff_drafts_enabled: i64,
    updated_at: String,
}

impl DraftTriageSettingsRow {
    fn into_model(self) -> TaskFlowResult<DraftTriageSettings> {
        let mode = DraftTriageMode::parse(&self.mode).ok_or_else(|| {
            TaskFlowError::Internal(format!("invalid draft triage mode '{}'", self.mode))
        })?;
        Ok(DraftTriageSettings {
            mode,
            llm_endpoint_resource_id: self.llm_endpoint_resource_id,
            llm_model_override: self.llm_model_override,
            llm_timeout_secs: self.llm_timeout_secs.clamp(5, 180) as u64,
            enable_vision_for_images: self.enable_vision_for_images != 0,
            acp_agent_profile: self.acp_agent_profile,
            acp_preferred_node_id: self.acp_preferred_node_id,
            auto_review_enabled: self.auto_review_enabled != 0,
            auto_review_max_followups: self.auto_review_max_followups.clamp(1, 3) as u32,
            auto_handoff_drafts_enabled: self.auto_handoff_drafts_enabled != 0,
            updated_at: self.updated_at,
        })
    }
}

#[derive(FromRow)]
struct DraftCleanupSettingsRow {
    enabled: i64,
    statuses_json: String,
    retention_days: i64,
    preserve_retained_fallback_attachments: i64,
    last_run_at: Option<String>,
    last_deleted_count: i64,
    last_freed_bytes: i64,
    updated_at: String,
}

impl DraftCleanupSettingsRow {
    fn into_model(self) -> TaskFlowResult<DraftCleanupSettings> {
        let raw_statuses: Vec<String> = parse_json_vec(&self.statuses_json, "statuses_json")?;
        let mut statuses: Vec<DraftStatus> = raw_statuses
            .iter()
            .filter_map(|s| DraftStatus::parse(s))
            .filter(DraftStatus::is_terminal)
            .collect();
        if statuses.is_empty() {
            statuses = vec![
                DraftStatus::Completed,
                DraftStatus::Merged,
                DraftStatus::Archived,
            ];
        }
        Ok(DraftCleanupSettings {
            enabled: self.enabled != 0,
            statuses,
            retention_days: self.retention_days.clamp(0, 3650) as u32,
            preserve_retained_fallback_attachments: self.preserve_retained_fallback_attachments
                != 0,
            last_run_at: self.last_run_at,
            last_deleted_count: self.last_deleted_count.max(0) as u64,
            last_freed_bytes: self.last_freed_bytes.max(0) as u64,
            updated_at: self.updated_at,
        })
    }
}

const DRAFT_ENTRY_SELECT: &str = r#"
    SELECT draft_id, raw_content, source, source_token_id, external_ref, status,
           title, organized_summary, action_items_json, action_items_done_json,
           domain, kind, tags_json, priority,
           user_locked_fields_json, triage_status, triage_provider, triage_error, triaged_at,
           matched_workspace_id, match_confidence, match_reason, match_candidates_json,
           suggested_dispatch_mode, matched_catalog_rev, merged_from_ids_json, merged_into_draft_id,
           dispatched_mode, dispatched_workspace_id, dispatched_task_id, dispatched_item_id,
           dispatched_session_key, dispatched_commit_sha, dispatched_data_repo_head_sha, dispatched_data_repo_heads_json, dispatched_at, dispatch_history_json,
           completed_at, completed_by, resolution_summary, reopen_count,
           followup_count, last_review_status, last_review_note, last_reviewed_at,
           subsession_reclaim_status, subsession_reclaimed_at, subsession_destroyed_at,
           main_review_item_id, main_review_turn_id, main_review_summary,
           delivered_commit_sha, delivered_commits_json, delivered_release_tag, delivery_md_pending, delivery_sync_note,
           origin_workspace_id, origin_meta_json, handoff_depth,
           created_at, updated_at
    FROM draft_entries
"#;

const DRAFT_ATTACHMENT_SELECT: &str = r#"
    SELECT attachment_id, draft_id, original_filename, mime_type, size_bytes, sha256,
           storage_rel_path, handover_status, handover_workspace_id, handover_rel_path,
           handover_commit_sha, created_at
    FROM draft_attachments
"#;

const INGEST_TOKEN_SELECT: &str = r#"
    SELECT token_id, name, masked_prefix, enabled, default_source, default_domain,
           default_kind, default_tags_json, default_workspace_hint, allow_direct_dispatch,
           last_used_at, created_at
    FROM draft_ingest_tokens
"#;

pub(crate) fn gen_draft_id() -> String {
    let day = Utc::now().format("%Y%m%d");
    let suffix = Uuid::new_v4().simple().to_string();
    format!("DRF-{day}-{}", suffix[..6].to_ascii_uppercase())
}

pub(crate) fn gen_short_id(prefix: &str) -> String {
    let suffix = Uuid::new_v4().simple().to_string();
    format!("{prefix}-{}", suffix[..8].to_ascii_uppercase())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    let digest = h.finalize();
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

fn generate_ingest_token_material() -> TaskFlowResult<(String, String, String)> {
    let rng = SystemRandom::new();
    let mut entropy = [0u8; 32];
    rng.fill(&mut entropy).map_err(|_| {
        TaskFlowError::Internal("system CSPRNG failed while generating ingest token".into())
    })?;
    let mut raw_hex = String::with_capacity(64);
    for b in entropy {
        use std::fmt::Write as _;
        let _ = write!(raw_hex, "{b:02x}");
    }
    let plaintext = format!("tf_in_{raw_hex}");
    let hash = sha256_hex(plaintext.as_bytes());
    let masked = format!("tf_in_{}••••", &raw_hex[..4]);
    Ok((plaintext, hash, masked))
}

pub(crate) fn normalize_string_list(items: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in items {
        let trimmed = item.trim().to_string();
        if trimmed.is_empty() {
            continue;
        }
        let key = trimmed.to_lowercase();
        if seen.insert(key) {
            out.push(trimmed);
        }
    }
    out
}

fn normalize_opt_str(val: Option<String>) -> Option<String> {
    val.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn escape_like_pattern(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn priority_rank(p: Option<TaskPriority>) -> u8 {
    match p {
        Some(TaskPriority::P0) => 0,
        Some(TaskPriority::P1) => 1,
        Some(TaskPriority::P2) => 2,
        Some(TaskPriority::P3) => 3,
        None => 4,
    }
}

pub(crate) fn is_sqlite_unique_violation(err: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_e) = err {
        return db_e.is_unique_violation() || db_e.message().contains("UNIQUE constraint failed");
    }
    false
}

fn validate_custom_draft_id(raw: &str) -> TaskFlowResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid draft_id '{trimmed}'"
        )));
    }
    Ok(trimmed.to_string())
}

async fn fetch_attachments_map_conn(
    conn: &mut SqliteConnection,
    draft_ids: &[String],
) -> TaskFlowResult<HashMap<String, Vec<DraftAttachment>>> {
    let mut out: HashMap<String, Vec<DraftAttachment>> = HashMap::new();
    if draft_ids.is_empty() {
        return Ok(out);
    }
    let mut qb: QueryBuilder<'_, Sqlite> =
        QueryBuilder::new(format!("{DRAFT_ATTACHMENT_SELECT} WHERE draft_id IN ("));
    {
        let mut sep = qb.separated(", ");
        for id in draft_ids {
            sep.push_bind(id);
        }
    }
    qb.push(") ORDER BY created_at ASC, attachment_id ASC");
    let rows: Vec<DraftAttachmentRow> = qb
        .build_query_as()
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    for row in rows {
        let (att, _) = row.into_model()?;
        out.entry(att.draft_id.clone()).or_default().push(att);
    }
    Ok(out)
}

fn truncate_chars(input: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (count, ch) in input.chars().enumerate() {
        if count >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

fn extract_outcome_preview(raw: Option<&str>, max_chars: usize) -> Option<String> {
    let text = raw?.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(text) {
        if let Some(s) = val
            .get("turn_harvest")
            .and_then(|h| h.get("summary"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(truncate_chars(s, max_chars));
        }
        for key in ["response_preview", "summary", "message", "output_preview"] {
            if let Some(s) = val
                .get(key)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(truncate_chars(s, max_chars));
            }
        }
        if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            return Some(truncate_chars(s, max_chars));
        }
    }
    None
}

struct ExecSummaryInput<'a> {
    draft_status: DraftStatus,
    workspace_deleted: bool,
    workspace_status: Option<WorkspaceStatus>,
    task_id: Option<&'a str>,
    task_deleted: bool,
    task_status: Option<TaskStatus>,
    item_id: Option<&'a str>,
    item_deleted: bool,
    item_status: Option<TaskItemStatus>,
}

fn derive_execution_summary_state(inp: &ExecSummaryInput<'_>) -> String {
    if inp.workspace_deleted
        || (inp.task_id.is_some() && inp.task_deleted)
        || (inp.item_id.is_some() && inp.item_deleted)
    {
        return "TARGET_DELETED".to_string();
    }
    if let Some(ist) = inp.item_status {
        return match ist {
            TaskItemStatus::AwaitingInput => "AWAITING_INPUT",
            TaskItemStatus::Running => "RUNNING",
            TaskItemStatus::SessionIdle => {
                if inp.draft_status == DraftStatus::Completed {
                    "COMPLETED"
                } else {
                    "AWAITING_REVIEW"
                }
            }
            TaskItemStatus::Completed => {
                if inp.draft_status == DraftStatus::Completed {
                    "COMPLETED"
                } else {
                    "AWAITING_REVIEW"
                }
            }
            TaskItemStatus::Failed => "FAILED",
            TaskItemStatus::Paused => "PAUSED",
            TaskItemStatus::Skipped => "COMPLETED",
            TaskItemStatus::Pending | TaskItemStatus::Ready => {
                if inp.workspace_status == Some(WorkspaceStatus::Paused) {
                    "PAUSED"
                } else {
                    "QUEUED"
                }
            }
        }
        .to_string();
    }
    if let Some(tst) = inp.task_status {
        return match tst {
            TaskStatus::AwaitingInput => "AWAITING_INPUT",
            TaskStatus::InProgress => "RUNNING",
            TaskStatus::Failed => "FAILED",
            TaskStatus::Paused => "PAUSED",
            TaskStatus::Completed => {
                if inp.draft_status == DraftStatus::Completed {
                    "COMPLETED"
                } else {
                    "AWAITING_REVIEW"
                }
            }
            TaskStatus::Pending => {
                if inp.workspace_status == Some(WorkspaceStatus::Paused) {
                    "PAUSED"
                } else {
                    "QUEUED"
                }
            }
        }
        .to_string();
    }
    if let Some(wst) = inp.workspace_status {
        return match wst {
            WorkspaceStatus::AwaitingInput => "AWAITING_INPUT",
            WorkspaceStatus::Active => "RUNNING",
            WorkspaceStatus::Blocked => "FAILED",
            WorkspaceStatus::Paused => "PAUSED",
            WorkspaceStatus::Completed => "COMPLETED",
            WorkspaceStatus::Unbound | WorkspaceStatus::Idle | WorkspaceStatus::Migrating => {
                "QUEUED"
            }
        }
        .to_string();
    }
    "QUEUED".to_string()
}

#[derive(FromRow)]
struct ItemExecRow {
    item_id: String,
    status: String,
    progress_pct: i64,
    last_error: Option<String>,
    structured_outcome_json: Option<String>,
}

#[derive(FromRow)]
struct DispatchedAttentionRow {
    dispatched_workspace_id: Option<String>,
    dispatched_task_id: Option<String>,
    dispatched_item_id: Option<String>,
    ws_status: Option<String>,
    task_status: Option<String>,
    item_status: Option<String>,
}

#[derive(FromRow)]
struct DispatchedSyncRow {
    draft_id: String,
    dispatched_mode: Option<String>,
    ws_status: Option<String>,
    item_status: Option<String>,
    structured_outcome_json: Option<String>,
}

#[derive(FromRow)]
struct CompleteDraftLookupRow {
    status: String,
    completed_at: Option<String>,
    completed_by: Option<String>,
    resolution_summary: Option<String>,
    dispatched_item_id: Option<String>,
    dispatched_workspace_id: Option<String>,
}

#[derive(FromRow)]
struct CleanupCandidateRow {
    draft_id: String,
    status: String,
    title: Option<String>,
    domain: Option<String>,
    completed_at: Option<String>,
    updated_at: String,
}

fn is_attention_summary_state(state: &str) -> bool {
    matches!(state, "AWAITING_INPUT" | "FAILED" | "TARGET_DELETED")
}

async fn enrich_draft_executions_conn(
    conn: &mut SqliteConnection,
    entries: &mut [DraftEntry],
) -> TaskFlowResult<()> {
    let mut ws_ids: HashSet<String> = HashSet::new();
    let mut task_ids: HashSet<String> = HashSet::new();
    let mut item_ids: HashSet<String> = HashSet::new();

    for e in entries.iter() {
        if !matches!(e.status, DraftStatus::Dispatched | DraftStatus::Completed) {
            continue;
        }
        if let Some(ws) = e
            .dispatched_workspace_id
            .as_deref()
            .filter(|s| !s.is_empty())
        {
            ws_ids.insert(ws.to_string());
        }
        if let Some(tid) = e.dispatched_task_id.as_deref().filter(|s| !s.is_empty()) {
            task_ids.insert(tid.to_string());
        }
        if let Some(iid) = e.dispatched_item_id.as_deref().filter(|s| !s.is_empty()) {
            item_ids.insert(iid.to_string());
        }
    }

    if ws_ids.is_empty() {
        return Ok(());
    }

    let mut ws_map: HashMap<String, (String, WorkspaceStatus)> = HashMap::new();
    {
        let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
            "SELECT workspace_id, name, status FROM workspaces WHERE workspace_id IN (",
        );
        {
            let mut sep = qb.separated(", ");
            for id in &ws_ids {
                sep.push_bind(id);
            }
        }
        qb.push(")");
        let rows: Vec<(String, String, String)> = qb
            .build_query_as()
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
        for (id, name, st_str) in rows {
            if let Some(st) = WorkspaceStatus::parse(&st_str) {
                ws_map.insert(id, (name, st));
            }
        }
    }

    let mut task_map: HashMap<String, (TaskStatus, u8)> = HashMap::new();
    if !task_ids.is_empty() {
        let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
            "SELECT task_id, status, progress_pct FROM work_tasks WHERE task_id IN (",
        );
        {
            let mut sep = qb.separated(", ");
            for id in &task_ids {
                sep.push_bind(id);
            }
        }
        qb.push(")");
        let rows: Vec<(String, String, i64)> = qb
            .build_query_as()
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
        for (id, st_str, pct) in rows {
            if let Some(st) = TaskStatus::parse(&st_str) {
                task_map.insert(id, (st, pct.clamp(0, 100) as u8));
            }
        }
    }

    let mut item_map: HashMap<String, (TaskItemStatus, u8, Option<String>, Option<String>)> =
        HashMap::new();
    if !item_ids.is_empty() {
        let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
            "SELECT item_id, status, progress_pct, last_error, structured_outcome_json FROM task_items WHERE item_id IN (",
        );
        {
            let mut sep = qb.separated(", ");
            for id in &item_ids {
                sep.push_bind(id);
            }
        }
        qb.push(")");
        let rows: Vec<ItemExecRow> = qb
            .build_query_as()
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
        for r in rows {
            if let Some(st) = TaskItemStatus::parse(&r.status) {
                let preview = extract_outcome_preview(r.structured_outcome_json.as_deref(), 240);
                item_map.insert(
                    r.item_id,
                    (
                        st,
                        r.progress_pct.clamp(0, 100) as u8,
                        r.last_error,
                        preview,
                    ),
                );
            }
        }
    }

    for e in entries.iter_mut() {
        if !matches!(e.status, DraftStatus::Dispatched | DraftStatus::Completed) {
            e.execution = None;
            continue;
        }
        let Some(ws_id) = e
            .dispatched_workspace_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(str::to_string)
        else {
            e.execution = None;
            continue;
        };

        let (workspace_name, workspace_status, workspace_deleted) = match ws_map.get(&ws_id) {
            Some((name, st)) => (Some(name.clone()), Some(*st), false),
            None => (None, None, true),
        };
        let (task_status, task_progress_pct, task_deleted) = match e.dispatched_task_id.as_deref() {
            Some(tid) if !tid.is_empty() => match task_map.get(tid) {
                Some((st, pct)) => (Some(*st), Some(*pct), false),
                None => (None, None, true),
            },
            _ => (None, None, false),
        };
        let (item_status, item_progress_pct, item_deleted, last_error, outcome_preview) =
            match e.dispatched_item_id.as_deref() {
                Some(iid) if !iid.is_empty() => match item_map.get(iid) {
                    Some((st, pct, err, prev)) => {
                        (Some(*st), Some(*pct), false, err.clone(), prev.clone())
                    }
                    None => (None, None, true, None, None),
                },
                _ => (None, None, false, None, None),
            };

        let summary_state = derive_execution_summary_state(&ExecSummaryInput {
            draft_status: e.status,
            workspace_deleted,
            workspace_status,
            task_id: e.dispatched_task_id.as_deref().filter(|s| !s.is_empty()),
            task_deleted,
            task_status,
            item_id: e.dispatched_item_id.as_deref().filter(|s| !s.is_empty()),
            item_deleted,
            item_status,
        });

        e.execution = Some(DraftExecutionSnapshot {
            workspace_id: ws_id,
            workspace_name,
            workspace_status,
            workspace_deleted,
            task_id: e.dispatched_task_id.clone(),
            task_status,
            task_progress_pct,
            task_deleted,
            item_id: e.dispatched_item_id.clone(),
            item_status,
            item_progress_pct,
            item_deleted,
            session_key: e.dispatched_session_key.clone(),
            subsession_reclaim_status: e.subsession_reclaim_status,
            main_review_summary: e.main_review_summary.clone(),
            last_error,
            outcome_preview,
            summary_state,
        });
    }

    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct DispatchedAwaitingReviewDraftInfo {
    pub draft_id: String,
    pub workspace_id: String,
    pub title: String,
    pub task_id: Option<String>,
    pub item_id: Option<String>,
    pub session_key: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(sqlx::FromRow)]
struct DispatchedAwaitingReviewRow {
    draft_id: String,
    title: Option<String>,
    created_at: String,
    updated_at: String,
    dispatched_workspace_id: Option<String>,
    dispatched_task_id: Option<String>,
    dispatched_item_id: Option<String>,
    dispatched_session_key: Option<String>,
    ws_status: Option<String>,
    task_status: Option<String>,
    item_status: Option<String>,
}

pub(crate) async fn list_dispatched_awaiting_review_drafts_in_conn(
    conn: &mut SqliteConnection,
) -> TaskFlowResult<Vec<DispatchedAwaitingReviewDraftInfo>> {
    let rows: Vec<DispatchedAwaitingReviewRow> = sqlx::query_as(
        r#"
        SELECT d.draft_id, d.title, d.created_at, d.updated_at,
               d.dispatched_workspace_id, d.dispatched_task_id, d.dispatched_item_id,
               d.dispatched_session_key,
               w.status AS ws_status, t.status AS task_status, i.status AS item_status
        FROM draft_entries d
        LEFT JOIN workspaces w ON w.workspace_id = d.dispatched_workspace_id
        LEFT JOIN work_tasks t ON t.task_id = d.dispatched_task_id
        LEFT JOIN task_items i ON i.item_id = d.dispatched_item_id
        WHERE d.status = 'DISPATCHED'
        "#,
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut out = Vec::new();
    for r in rows {
        let Some(ws_id) = r
            .dispatched_workspace_id
            .as_deref()
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let ws_status = r.ws_status.as_deref().and_then(WorkspaceStatus::parse);
        let ws_deleted = ws_status.is_none();
        let task_id_ref = r.dispatched_task_id.as_deref().filter(|s| !s.is_empty());
        let task_status = r.task_status.as_deref().and_then(TaskStatus::parse);
        let task_deleted = task_id_ref.is_some() && task_status.is_none();
        let item_id_ref = r.dispatched_item_id.as_deref().filter(|s| !s.is_empty());
        let item_status = r.item_status.as_deref().and_then(TaskItemStatus::parse);
        let item_deleted = item_id_ref.is_some() && item_status.is_none();

        let state = derive_execution_summary_state(&ExecSummaryInput {
            draft_status: DraftStatus::Dispatched,
            workspace_deleted: ws_deleted,
            workspace_status: ws_status,
            task_id: task_id_ref,
            task_deleted,
            task_status,
            item_id: item_id_ref,
            item_deleted,
            item_status,
        });
        if state == "AWAITING_REVIEW" {
            out.push(DispatchedAwaitingReviewDraftInfo {
                draft_id: r.draft_id,
                workspace_id: ws_id.to_string(),
                title: r.title.unwrap_or_default(),
                task_id: task_id_ref.map(str::to_string),
                item_id: item_id_ref.map(str::to_string),
                session_key: r.dispatched_session_key.filter(|s| !s.trim().is_empty()),
                created_at: r.created_at,
                updated_at: r.updated_at,
            });
        }
    }
    Ok(out)
}

async fn compute_dispatched_attention_conn(
    conn: &mut SqliteConnection,
) -> TaskFlowResult<(u64, u64)> {
    let rows: Vec<DispatchedAttentionRow> = sqlx::query_as(
        r#"
        SELECT d.dispatched_workspace_id, d.dispatched_task_id, d.dispatched_item_id,
               w.status AS ws_status, t.status AS task_status, i.status AS item_status
        FROM draft_entries d
        LEFT JOIN workspaces w ON w.workspace_id = d.dispatched_workspace_id
        LEFT JOIN work_tasks t ON t.task_id = d.dispatched_task_id
        LEFT JOIN task_items i ON i.item_id = d.dispatched_item_id
        WHERE d.status = 'DISPATCHED'
        "#,
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut attention = 0u64;
    let mut awaiting_review = 0u64;
    for r in rows {
        if r.dispatched_workspace_id
            .as_deref()
            .is_none_or(|s| s.is_empty())
        {
            continue;
        }
        let ws_status = r.ws_status.as_deref().and_then(WorkspaceStatus::parse);
        let ws_deleted = ws_status.is_none();
        let task_id_ref = r.dispatched_task_id.as_deref().filter(|s| !s.is_empty());
        let task_status = r.task_status.as_deref().and_then(TaskStatus::parse);
        let task_deleted = task_id_ref.is_some() && task_status.is_none();
        let item_id_ref = r.dispatched_item_id.as_deref().filter(|s| !s.is_empty());
        let item_status = r.item_status.as_deref().and_then(TaskItemStatus::parse);
        let item_deleted = item_id_ref.is_some() && item_status.is_none();

        let state = derive_execution_summary_state(&ExecSummaryInput {
            draft_status: DraftStatus::Dispatched,
            workspace_deleted: ws_deleted,
            workspace_status: ws_status,
            task_id: task_id_ref,
            task_deleted,
            task_status,
            item_id: item_id_ref,
            item_deleted,
            item_status,
        });
        if is_attention_summary_state(&state) {
            attention += 1;
        } else if state == "AWAITING_REVIEW" {
            awaiting_review += 1;
        }
    }
    Ok((attention, awaiting_review))
}

/// Atomically advance `DISPATCHED` drafts targeting `workspace_id` into `COMPLETED`.
///
/// Under Scheme B:
/// - `TaskItemStatus::Completed` and implicit workspace completion rolled up by
///   `recompute_rollup_tx` (`workspace_explicitly_completed = false`) leave `WORK_TASK` and
///   `ACP_TURN` drafts in `DISPATCHED` + `AWAITING_REVIEW` for human verification.
/// - Only explicit item skip (`AUTO_ITEM_SKIPPED`), explicit workspace completion
///   (`workspace_explicitly_completed = true` -> `AUTO_WORKSPACE_COMPLETED`), or workspace
///   completion for item-less `NEW_WORKSPACE_PREFILL` drafts auto-completes dispatched drafts.
pub(crate) async fn sync_dispatched_drafts_tx(
    conn: &mut SqliteConnection,
    workspace_id: &str,
    now: &str,
    workspace_explicitly_completed: bool,
) -> TaskFlowResult<u64> {
    let rows: Vec<DispatchedSyncRow> = sqlx::query_as(
        r#"
        SELECT d.draft_id, d.dispatched_mode,
               w.status AS ws_status,
               i.status AS item_status, i.structured_outcome_json
        FROM draft_entries d
        LEFT JOIN workspaces w ON w.workspace_id = d.dispatched_workspace_id
        LEFT JOIN task_items i ON i.item_id = d.dispatched_item_id
        WHERE d.status = 'DISPATCHED' AND d.dispatched_workspace_id = ?
        "#,
    )
    .bind(workspace_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    if rows.is_empty() {
        return Ok(0);
    }

    let mut completed_count = 0u64;
    for r in rows {
        let mode = r
            .dispatched_mode
            .as_deref()
            .and_then(DraftDispatchMode::parse)
            .unwrap_or(DraftDispatchMode::WorkTask);
        let ws_status = r.ws_status.as_deref().and_then(WorkspaceStatus::parse);
        let item_status = r.item_status.as_deref().and_then(TaskItemStatus::parse);

        let completed_by: Option<&'static str> = match mode {
            DraftDispatchMode::AcpTurn | DraftDispatchMode::WorkTask => {
                if item_status == Some(TaskItemStatus::Skipped) {
                    Some("AUTO_ITEM_SKIPPED")
                } else if workspace_explicitly_completed
                    && ws_status == Some(WorkspaceStatus::Completed)
                {
                    Some("AUTO_WORKSPACE_COMPLETED")
                } else {
                    None
                }
            }
            DraftDispatchMode::NewWorkspacePrefill => {
                if ws_status == Some(WorkspaceStatus::Completed) {
                    Some("AUTO_WORKSPACE_COMPLETED")
                } else {
                    None
                }
            }
            DraftDispatchMode::KeepNote => None,
        };

        if let Some(reason) = completed_by {
            let auto_summary = extract_outcome_preview(r.structured_outcome_json.as_deref(), 600);
            let res = sqlx::query(
                r#"
                UPDATE draft_entries
                SET status = 'COMPLETED',
                    completed_at = COALESCE(completed_at, ?),
                    completed_by = COALESCE(completed_by, ?),
                    resolution_summary = COALESCE(NULLIF(TRIM(resolution_summary), ''), ?),
                    updated_at = ?
                WHERE draft_id = ? AND status = 'DISPATCHED'
                "#,
            )
            .bind(now)
            .bind(reason)
            .bind(&auto_summary)
            .bind(now)
            .bind(&r.draft_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
            completed_count += res.rows_affected();
        }
    }

    if completed_count > 0 {
        invalidate_workspace_harvest_audit_tx(conn, workspace_id).await?;
    }

    Ok(completed_count)
}

async fn get_workspace_catalog_rev_conn(conn: &mut SqliteConnection) -> TaskFlowResult<i64> {
    let rev: Option<(i64,)> = sqlx::query_as(
        "SELECT workspace_catalog_rev FROM draft_triage_settings WHERE singleton_id = 1",
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(rev.map(|(r,)| r).unwrap_or(1))
}

fn mark_match_stale_for_entry(entry: &mut DraftEntry, catalog_rev: i64) {
    entry.match_stale = matches!(
        entry.status,
        DraftStatus::Captured | DraftStatus::Triaged | DraftStatus::Kept
    ) && entry.matched_catalog_rev > 0
        && entry.matched_catalog_rev < catalog_rev;
}

async fn get_draft_conn(conn: &mut SqliteConnection, draft_id: &str) -> TaskFlowResult<DraftEntry> {
    let row: Option<DraftEntryRow> =
        sqlx::query_as(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
            .bind(draft_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    let row =
        row.ok_or_else(|| TaskFlowError::NotFound(format!("draft '{draft_id}' not found")))?;
    let mut att_map = fetch_attachments_map_conn(conn, std::slice::from_ref(&row.draft_id)).await?;
    let atts = att_map.remove(&row.draft_id).unwrap_or_default();
    let mut entry = row.into_model(atts)?;
    let catalog_rev = get_workspace_catalog_rev_conn(conn).await?;
    mark_match_stale_for_entry(&mut entry, catalog_rev);
    enrich_draft_executions_conn(conn, std::slice::from_mut(&mut entry)).await?;
    Ok(entry)
}

async fn compute_draft_counts_conn(conn: &mut SqliteConnection) -> TaskFlowResult<DraftListCounts> {
    let row: (i64, i64, i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        r#"
        SELECT
            COALESCE(SUM(CASE WHEN status IN ('CAPTURED', 'TRIAGED') THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status = 'DISPATCHED' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status = 'KEPT' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status = 'MERGED' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status = 'ARCHIVED' THEN 1 ELSE 0 END), 0),
            COUNT(*),
            COALESCE(SUM(CASE WHEN EXISTS (
                SELECT 1 FROM draft_attachments a WHERE a.draft_id = draft_entries.draft_id
            ) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN domain IN ('LIFE', 'PERSONAL') THEN 1 ELSE 0 END), 0)
        FROM draft_entries
        "#,
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;

    let dispatched = row.1.max(0) as u64;
    let (dispatched_attention, dispatched_awaiting_review) = if dispatched > 0 {
        compute_dispatched_attention_conn(conn).await?
    } else {
        (0, 0)
    };
    let completed = row.2.max(0) as u64;
    let kept = row.3.max(0) as u64;
    let merged = row.4.max(0) as u64;
    let archived = row.5.max(0) as u64;

    Ok(DraftListCounts {
        pending: row.0.max(0) as u64,
        dispatched,
        dispatched_attention,
        dispatched_awaiting_review,
        completed,
        kept,
        merged,
        archived,
        cleanable_terminal: completed + merged + archived,
        all: row.6.max(0) as u64,
        with_attachments: row.7.max(0) as u64,
        life_personal: row.8.max(0) as u64,
    })
}

struct PreparedCreateDraft {
    draft_id: String,
    raw_content: String,
    source: DraftSource,
    source_token_id: Option<String>,
    external_ref: Option<String>,
    title: Option<String>,
    domain: Option<DraftDomain>,
    kind: Option<DraftKind>,
    tags: Vec<String>,
    priority: Option<TaskPriority>,
    matched_workspace_id: Option<String>,
    match_confidence: Option<f32>,
    match_reason: Option<String>,
    match_candidates: Vec<DraftMatchCandidate>,
    matched_catalog_rev: i64,
    locked: Vec<String>,
    origin_workspace_id: Option<String>,
    origin_meta_json: Option<String>,
    handoff_depth: i64,
}

async fn insert_draft_tx(
    conn: &mut SqliteConnection,
    prepared: &PreparedCreateDraft,
    now: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        INSERT INTO draft_entries (
            draft_id, raw_content, source, source_token_id, external_ref, status,
            title, domain, kind, tags_json, priority, user_locked_fields_json,
            matched_workspace_id, match_confidence, match_reason,
            match_candidates_json, matched_catalog_rev,
            origin_workspace_id, origin_meta_json, handoff_depth,
            triage_status, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 'CAPTURED', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?)
        "#,
    )
    .bind(&prepared.draft_id)
    .bind(&prepared.raw_content)
    .bind(prepared.source.as_str())
    .bind(prepared.source_token_id.as_deref())
    .bind(prepared.external_ref.as_deref())
    .bind(prepared.title.as_deref())
    .bind(prepared.domain.map(|d| d.as_str().to_string()))
    .bind(prepared.kind.map(|k| k.as_str().to_string()))
    .bind(serde_json::to_string(&prepared.tags).unwrap_or_else(|_| "[]".into()))
    .bind(prepared.priority.map(|p| p.as_str().to_string()))
    .bind(serde_json::to_string(&prepared.locked).unwrap_or_else(|_| "[]".into()))
    .bind(prepared.matched_workspace_id.as_deref())
    .bind(prepared.match_confidence.map(|c| c as f64))
    .bind(prepared.match_reason.as_deref())
    .bind(serde_json::to_string(&prepared.match_candidates).unwrap_or_else(|_| "[]".into()))
    .bind(prepared.matched_catalog_rev)
    .bind(prepared.origin_workspace_id.as_deref())
    .bind(prepared.origin_meta_json.as_deref())
    .bind(prepared.handoff_depth)
    .bind(now)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}

fn sanitize_triage_confidence(c: f32) -> f32 {
    if c.is_finite() {
        c.clamp(0.0, 1.0)
    } else {
        0.0
    }
}

fn sanitize_match_candidates(candidates: Vec<DraftMatchCandidate>) -> Vec<DraftMatchCandidate> {
    candidates
        .into_iter()
        .map(|mut c| {
            c.confidence = sanitize_triage_confidence(c.confidence);
            c
        })
        .collect()
}

fn merge_locked_match_candidates(
    locked_ws_id: &str,
    existing_candidates: &[DraftMatchCandidate],
    incoming_candidates: Vec<DraftMatchCandidate>,
) -> Vec<DraftMatchCandidate> {
    let mut out: Vec<DraftMatchCandidate> = Vec::with_capacity(3);
    let mut seen: HashSet<String> = HashSet::new();

    if let Some(existing_locked) = existing_candidates
        .iter()
        .find(|c| c.workspace_id == locked_ws_id)
    {
        let mut c = existing_locked.clone();
        c.confidence = sanitize_triage_confidence(c.confidence);
        seen.insert(c.workspace_id.clone());
        out.push(c);
    } else if let Some(incoming_locked) = incoming_candidates
        .iter()
        .find(|c| c.workspace_id == locked_ws_id)
    {
        let mut c = incoming_locked.clone();
        c.confidence = sanitize_triage_confidence(c.confidence);
        seen.insert(c.workspace_id.clone());
        out.push(c);
    } else if !existing_candidates.is_empty() {
        for cand in existing_candidates.iter().take(3) {
            let mut c = cand.clone();
            c.confidence = sanitize_triage_confidence(c.confidence);
            if seen.insert(c.workspace_id.clone()) {
                out.push(c);
            }
        }
        return out;
    }

    for mut cand in incoming_candidates {
        if out.len() >= 3 {
            break;
        }
        if cand.workspace_id == locked_ws_id || !seen.insert(cand.workspace_id.clone()) {
            continue;
        }
        cand.confidence = sanitize_triage_confidence(cand.confidence);
        out.push(cand);
    }
    out
}

fn prepare_create_draft_values(input: CreateDraftRecord) -> TaskFlowResult<PreparedCreateDraft> {
    if input.raw_content.trim().is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "draft raw_content cannot be empty".into(),
        ));
    }
    if input.raw_content.len() > MAX_DRAFT_RAW_CONTENT_BYTES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "draft raw_content exceeds {} KiB limit",
            MAX_DRAFT_RAW_CONTENT_BYTES / 1024
        )));
    }
    let draft_id = match input
        .draft_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(custom) => validate_custom_draft_id(custom)?,
        None => gen_draft_id(),
    };
    let source_token_id = normalize_opt_str(input.source_token_id);
    let external_ref = normalize_opt_str(input.external_ref);
    let title = normalize_opt_str(input.title);
    let mut tags = normalize_string_list(input.tags);
    if tags.len() > MAX_DRAFT_TAGS_COUNT {
        tags.truncate(MAX_DRAFT_TAGS_COUNT);
    }
    let matched_workspace_id = normalize_opt_str(input.matched_workspace_id);
    let match_confidence = input
        .match_confidence
        .filter(|c| c.is_finite())
        .map(|c| c.clamp(0.0, 1.0));
    let match_reason = normalize_opt_str(input.match_reason);
    let match_candidates = input
        .match_candidates
        .into_iter()
        .map(|mut c| {
            c.confidence = if c.confidence.is_finite() {
                c.confidence.clamp(0.0, 1.0)
            } else {
                0.0
            };
            c
        })
        .collect();
    let matched_catalog_rev = input.matched_catalog_rev.unwrap_or(0);

    let locked = if let Some(explicit) = input.initial_locked_fields {
        let allowed: HashSet<&'static str> = [
            "title",
            "domain",
            "kind",
            "tags",
            "priority",
            "matched_workspace_id",
        ]
        .into();
        let mut out = Vec::new();
        for f in explicit {
            let k = f.trim().to_ascii_lowercase();
            if allowed.contains(k.as_str()) && !out.contains(&k) {
                let present = match k.as_str() {
                    "title" => title.is_some(),
                    "domain" => input.domain.is_some(),
                    "kind" => input.kind.is_some(),
                    "tags" => !tags.is_empty(),
                    "priority" => input.priority.is_some(),
                    "matched_workspace_id" => matched_workspace_id.is_some(),
                    _ => false,
                };
                if present {
                    out.push(k);
                }
            }
        }
        out.sort();
        out
    } else {
        let mut out = Vec::new();
        if title.is_some() {
            out.push("title".to_string());
        }
        if input.domain.is_some() {
            out.push("domain".to_string());
        }
        if input.kind.is_some() {
            out.push("kind".to_string());
        }
        if !tags.is_empty() {
            out.push("tags".to_string());
        }
        if input.priority.is_some() {
            out.push("priority".to_string());
        }
        if matched_workspace_id.is_some() {
            out.push("matched_workspace_id".to_string());
        }
        out
    };

    let origin_workspace_id = input
        .origin
        .as_ref()
        .map(|o| o.origin_workspace_id.trim().to_string())
        .filter(|s| !s.is_empty());
    let handoff_depth = input
        .origin
        .as_ref()
        .map(|o| o.handoff_depth as i64)
        .unwrap_or(0);
    let origin_meta_json = input
        .origin
        .as_ref()
        .and_then(|o| serde_json::to_string(o).ok());

    Ok(PreparedCreateDraft {
        draft_id,
        raw_content: input.raw_content,
        source: input.source,
        source_token_id,
        external_ref,
        title,
        domain: input.domain,
        kind: input.kind,
        tags,
        priority: input.priority,
        matched_workspace_id,
        match_confidence,
        match_reason,
        match_candidates,
        matched_catalog_rev,
        locked,
        origin_workspace_id,
        origin_meta_json,
        handoff_depth,
    })
}

impl TaskFlowRepo {
    pub async fn list_drafts(&self, q: &DraftListQuery) -> TaskFlowResult<DraftListResponse> {
        let mut qb: QueryBuilder<'_, Sqlite> =
            QueryBuilder::new(format!("{DRAFT_ENTRY_SELECT} WHERE 1=1"));

        if let Some(status_raw) = q.status.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let up = status_raw.to_ascii_uppercase();
            match up.as_str() {
                "ALL" => {}
                "PENDING" => {
                    qb.push(" AND status IN ('CAPTURED', 'TRIAGED')");
                }
                "TERMINAL" => {
                    qb.push(" AND status IN ('COMPLETED', 'MERGED', 'ARCHIVED')");
                }
                _ => {
                    let parsed = DraftStatus::parse(&up).ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!(
                            "invalid draft status '{status_raw}'"
                        ))
                    })?;
                    qb.push(" AND status = ").push_bind(parsed.as_str());
                }
            }
        }
        if let Some(dom_raw) = q.domain.as_deref().map(str::trim).filter(|s| !s.is_empty())
            && !dom_raw.eq_ignore_ascii_case("ALL")
        {
            let dom = DraftDomain::parse(dom_raw).ok_or_else(|| {
                TaskFlowError::InvalidRequest(format!("invalid draft domain '{dom_raw}'"))
            })?;
            qb.push(" AND domain = ").push_bind(dom.as_str());
        }
        if let Some(kind_raw) = q.kind.as_deref().map(str::trim).filter(|s| !s.is_empty())
            && !kind_raw.eq_ignore_ascii_case("ALL")
        {
            let kind = DraftKind::parse(kind_raw).ok_or_else(|| {
                TaskFlowError::InvalidRequest(format!("invalid draft kind '{kind_raw}'"))
            })?;
            qb.push(" AND kind = ").push_bind(kind.as_str());
        }
        if let Some(ws_raw) = q
            .matched_workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && !ws_raw.eq_ignore_ascii_case("ALL")
        {
            if ws_raw.eq_ignore_ascii_case("NONE") {
                qb.push(" AND (matched_workspace_id IS NULL OR matched_workspace_id = '')");
            } else {
                let ws_owned = ws_raw.to_string();
                qb.push(" AND (matched_workspace_id = ")
                    .push_bind(ws_owned.clone())
                    .push(" OR dispatched_workspace_id = ")
                    .push_bind(ws_owned)
                    .push(")");
            }
        }
        if let Some(origin_ws) = q
            .origin_workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            qb.push(" AND origin_workspace_id = ")
                .push_bind(origin_ws.to_string());
        }
        if let Some(has_att) = q.has_attachments {
            if has_att {
                qb.push(" AND EXISTS (SELECT 1 FROM draft_attachments a WHERE a.draft_id = draft_entries.draft_id)");
            } else {
                qb.push(" AND NOT EXISTS (SELECT 1 FROM draft_attachments a WHERE a.draft_id = draft_entries.draft_id)");
            }
        }
        if let Some(search) = q.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let escaped = escape_like_pattern(&search.to_lowercase());
            let pat = format!("%{escaped}%");
            qb.push(" AND (LOWER(draft_id) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(COALESCE(title, '')) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(raw_content) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(COALESCE(organized_summary, '')) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(COALESCE(resolution_summary, '')) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(tags_json) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(COALESCE(match_reason, '')) LIKE ")
                .push_bind(pat)
                .push(" ESCAPE '\\')");
        }

        let sort_key = q
            .sort_by
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        match sort_key.as_deref() {
            Some("created_desc") => {
                qb.push(" ORDER BY created_at DESC, draft_id DESC");
            }
            Some("priority_asc") => {
                qb.push(
                    " ORDER BY CASE priority WHEN 'P0' THEN 0 WHEN 'P1' THEN 1 WHEN 'P2' THEN 2 WHEN 'P3' THEN 3 ELSE 4 END ASC, updated_at DESC, draft_id DESC",
                );
            }
            _ => {
                qb.push(" ORDER BY updated_at DESC, created_at DESC, draft_id DESC");
            }
        }

        let exec_filter = q
            .exec_state
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("ALL"))
            .map(|s| s.to_ascii_uppercase());

        let limit = q.limit.unwrap_or(200).clamp(1, 500) as usize;
        let offset = q.offset.unwrap_or(0) as usize;

        if exec_filter.is_none() {
            qb.push(" LIMIT ")
                .push_bind(limit as i64)
                .push(" OFFSET ")
                .push_bind(offset as i64);
        }

        let mut tx = self.begin_read().await?;
        let rows: Vec<DraftEntryRow> = qb
            .build_query_as()
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;
        let ids: Vec<String> = rows.iter().map(|r| r.draft_id.clone()).collect();
        let mut att_map = fetch_attachments_map_conn(&mut tx, &ids).await?;
        let mut entries = Vec::with_capacity(rows.len());
        for r in rows {
            let atts = att_map.remove(&r.draft_id).unwrap_or_default();
            entries.push(r.into_model(atts)?);
        }
        enrich_draft_executions_conn(&mut tx, &mut entries).await?;

        if let Some(ref wanted_exec) = exec_filter {
            entries.retain(|e| {
                if e.status != DraftStatus::Dispatched {
                    return false;
                }
                let Some(ref ex) = e.execution else {
                    return false;
                };
                if wanted_exec == "ATTENTION" {
                    is_attention_summary_state(&ex.summary_state)
                } else {
                    ex.summary_state == *wanted_exec
                }
            });
            if offset >= entries.len() {
                entries.clear();
            } else {
                entries = entries.into_iter().skip(offset).take(limit).collect();
            }
        }

        let catalog_rev = get_workspace_catalog_rev_conn(&mut tx).await?;
        for e in &mut entries {
            mark_match_stale_for_entry(e, catalog_rev);
        }
        let stale_row: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM draft_entries WHERE status IN ('CAPTURED','TRIAGED','KEPT') AND matched_catalog_rev > 0 AND matched_catalog_rev < ?",
        )
        .bind(catalog_rev)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let counts = compute_draft_counts_conn(&mut tx).await?;
        Ok(DraftListResponse {
            entries,
            counts,
            workspace_catalog_rev: catalog_rev,
            stale_match_count: stale_row.0.max(0) as u64,
        })
    }

    pub async fn get_draft(&self, draft_id: &str) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_read().await?;
        get_draft_conn(&mut tx, draft_id).await
    }

    pub async fn find_draft_by_ingest_ref(
        &self,
        source_token_id: &str,
        external_ref: &str,
    ) -> TaskFlowResult<Option<DraftEntry>> {
        let tok = source_token_id.trim();
        let ext = external_ref.trim();
        if tok.is_empty() || ext.is_empty() {
            return Ok(None);
        }
        let mut tx = self.begin_read().await?;
        let row: Option<DraftEntryRow> = sqlx::query_as(&format!(
            "{DRAFT_ENTRY_SELECT} WHERE source_token_id = ? AND external_ref = ? LIMIT 1"
        ))
        .bind(tok)
        .bind(ext)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(r) = row else {
            return Ok(None);
        };
        let mut att_map =
            fetch_attachments_map_conn(&mut tx, std::slice::from_ref(&r.draft_id)).await?;
        let atts = att_map.remove(&r.draft_id).unwrap_or_default();
        Ok(Some(r.into_model(atts)?))
    }

    pub async fn create_draft(&self, input: CreateDraftRecord) -> TaskFlowResult<DraftEntry> {
        let prepared = prepare_create_draft_values(input)?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        insert_draft_tx(&mut tx, &prepared, &now)
            .await
            .map_err(|e| {
                if is_sqlite_unique_violation(&e) {
                    TaskFlowError::Conflict(format!(
                        "draft '{}' or idempotency ref conflicts",
                        prepared.draft_id
                    ))
                } else {
                    db_err(e)
                }
            })?;
        let created = get_draft_conn(&mut tx, &prepared.draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(created)
    }

    /// Atomically insert an ingest draft or return the existing deduplicated draft on
    /// `(source_token_id, external_ref)` conflict without failing concurrent retries.
    pub async fn create_or_get_draft_by_ingest_ref(
        &self,
        input: CreateDraftRecord,
    ) -> TaskFlowResult<(DraftEntry, bool)> {
        let prepared = prepare_create_draft_values(input)?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        if let (Some(tok), Some(ext)) = (
            prepared.source_token_id.as_deref(),
            prepared.external_ref.as_deref(),
        ) {
            let existing: Option<DraftEntryRow> = sqlx::query_as(&format!(
                "{DRAFT_ENTRY_SELECT} WHERE source_token_id = ? AND external_ref = ? LIMIT 1"
            ))
            .bind(tok)
            .bind(ext)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if let Some(r) = existing {
                let mut att_map =
                    fetch_attachments_map_conn(&mut tx, std::slice::from_ref(&r.draft_id)).await?;
                let atts = att_map.remove(&r.draft_id).unwrap_or_default();
                let entry = r.into_model(atts)?;
                return Ok((entry, true));
            }
        }

        match insert_draft_tx(&mut tx, &prepared, &now).await {
            Ok(()) => {
                let created = get_draft_conn(&mut tx, &prepared.draft_id).await?;
                tx.commit().await.map_err(db_err)?;
                Ok((created, false))
            }
            Err(e) if is_sqlite_unique_violation(&e) => {
                drop(tx);
                if let (Some(tok), Some(ext)) = (
                    prepared.source_token_id.as_deref(),
                    prepared.external_ref.as_deref(),
                ) && let Some(existing) = self.find_draft_by_ingest_ref(tok, ext).await?
                {
                    return Ok((existing, true));
                }
                Err(TaskFlowError::Conflict(format!(
                    "draft '{}' already exists",
                    prepared.draft_id
                )))
            }
            Err(e) => Err(db_err(e)),
        }
    }

    pub async fn patch_draft(
        &self,
        draft_id: &str,
        req: PatchDraftRequest,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let existing =
            sqlx::query_as::<_, DraftEntryRow>(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| TaskFlowError::NotFound(format!("draft '{draft_id}' not found")))?
                .into_model(Vec::new())?;

        let has_metadata_edits = req.raw_content.is_some()
            || req.title.is_some()
            || req.organized_summary.is_some()
            || req.action_items.is_some()
            || req.domain.is_some()
            || req.kind.is_some()
            || req.tags.is_some()
            || req.priority.is_some()
            || req.matched_workspace_id.is_some();

        if existing.status == DraftStatus::Merged {
            if has_metadata_edits
                || req.action_items_done.is_some()
                || req.resolution_summary.is_some()
            {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{}' is MERGED and cannot be edited",
                    draft_id
                )));
            }
            if let Some(next_st) = req.status
                && next_st != existing.status
                && next_st != DraftStatus::Archived
            {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot transition draft '{}' from MERGED to {}",
                    draft_id,
                    next_st.as_str()
                )));
            }
        }

        if existing.status == DraftStatus::Dispatched {
            if has_metadata_edits {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{}' is DISPATCHED and cannot be edited",
                    draft_id
                )));
            }
            if let Some(next_st) = req.status
                && next_st != existing.status
            {
                if !matches!(next_st, DraftStatus::Archived | DraftStatus::Completed) {
                    return Err(TaskFlowError::Conflict(format!(
                        "cannot transition draft '{}' from DISPATCHED to {}",
                        draft_id,
                        next_st.as_str()
                    )));
                }
                let mut enriched = vec![existing.clone()];
                enrich_draft_executions_conn(&mut tx, &mut enriched).await?;
                let summary_st = enriched
                    .first()
                    .and_then(|d| d.execution.as_ref())
                    .map(|e| e.summary_state.as_str());
                if next_st == DraftStatus::Archived
                    && matches!(
                        summary_st,
                        Some(
                            "RUNNING" | "AWAITING_INPUT" | "QUEUED" | "PAUSED" | "AWAITING_REVIEW"
                        )
                    )
                {
                    return Err(TaskFlowError::Conflict(format!(
                        "draft '{}' is DISPATCHED ({}) and cannot be archived directly; complete or reopen it first",
                        draft_id,
                        summary_st.unwrap_or("ACTIVE")
                    )));
                }
                if next_st == DraftStatus::Completed
                    && matches!(summary_st, Some("RUNNING" | "AWAITING_INPUT"))
                {
                    return Err(TaskFlowError::Conflict(format!(
                        "draft '{}' is currently {} and cannot be marked COMPLETED",
                        draft_id,
                        summary_st.unwrap_or("ACTIVE")
                    )));
                }
            }
        }

        if existing.status == DraftStatus::Completed {
            if has_metadata_edits {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{}' is COMPLETED and cannot edit metadata; reopen it first",
                    draft_id
                )));
            }
            if let Some(next_st) = req.status
                && next_st != existing.status
                && next_st != DraftStatus::Archived
            {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot transition draft '{}' from COMPLETED to {}; use reopen instead",
                    draft_id,
                    next_st.as_str()
                )));
            }
        }

        if let Some(next_st) = req.status
            && matches!(next_st, DraftStatus::Dispatched | DraftStatus::Merged)
            && next_st != existing.status
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "cannot directly set draft status to {} via PATCH",
                next_st.as_str()
            )));
        }

        let lock_edits = req.lock_edited_fields.unwrap_or(true);
        let mut locked: HashSet<String> = existing.user_locked_fields.into_iter().collect();

        let raw_content = match req.raw_content {
            Some(rc) => {
                if rc.trim().is_empty() {
                    return Err(TaskFlowError::InvalidRequest(
                        "raw_content cannot be empty".into(),
                    ));
                }
                if rc.len() > MAX_DRAFT_RAW_CONTENT_BYTES {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "raw_content exceeds maximum size of {} bytes",
                        MAX_DRAFT_RAW_CONTENT_BYTES
                    )));
                }
                rc
            }
            None => existing.raw_content,
        };

        let title = match req.title {
            Some(t) => {
                let next = normalize_opt_str(Some(t));
                if next != existing.title {
                    if next.is_none() {
                        locked.remove("title");
                    } else if lock_edits {
                        locked.insert("title".to_string());
                    }
                }
                next
            }
            None => existing.title,
        };
        let organized_summary = match req.organized_summary {
            Some(s) => {
                let next = normalize_opt_str(Some(s));
                if next != existing.organized_summary {
                    if next.is_none() {
                        locked.remove("organized_summary");
                    } else if lock_edits {
                        locked.insert("organized_summary".to_string());
                    }
                }
                next
            }
            None => existing.organized_summary,
        };
        let action_items = match req.action_items {
            Some(items) => {
                let next = normalize_string_list(items);
                if next != existing.action_items {
                    if next.is_empty() {
                        locked.remove("action_items");
                    } else if lock_edits {
                        locked.insert("action_items".to_string());
                    }
                }
                next
            }
            None => existing.action_items.clone(),
        };
        let action_items_done = align_action_items_done(
            &existing.action_items,
            &existing.action_items_done,
            &action_items,
            req.action_items_done,
        );
        let domain = match req.domain {
            Some(d) => {
                let next = Some(d);
                if next != existing.domain && lock_edits {
                    locked.insert("domain".to_string());
                }
                next
            }
            None => existing.domain,
        };
        let kind = match req.kind {
            Some(k) => {
                let next = Some(k);
                if next != existing.kind && lock_edits {
                    locked.insert("kind".to_string());
                }
                next
            }
            None => existing.kind,
        };
        let tags = match req.tags {
            Some(t) => {
                let mut next = normalize_string_list(t);
                if next.len() > MAX_DRAFT_TAGS_COUNT {
                    next.truncate(MAX_DRAFT_TAGS_COUNT);
                }
                if next != existing.tags {
                    if next.is_empty() {
                        locked.remove("tags");
                    } else if lock_edits {
                        locked.insert("tags".to_string());
                    }
                }
                next
            }
            None => existing.tags,
        };
        let priority = match req.priority {
            Some(p) => {
                let next = Some(p);
                if next != existing.priority && lock_edits {
                    locked.insert("priority".to_string());
                }
                next
            }
            None => existing.priority,
        };

        let mut match_confidence = existing.match_confidence;
        let mut match_reason = existing.match_reason;
        let matched_workspace_id = match req.matched_workspace_id {
            Some(ws) => {
                let next = normalize_opt_str(Some(ws));
                if next != existing.matched_workspace_id {
                    match_confidence = None;
                    match_reason = None;
                    if next.is_none() {
                        locked.remove("matched_workspace_id");
                    } else if lock_edits {
                        locked.insert("matched_workspace_id".to_string());
                    }
                }
                next
            }
            None => existing.matched_workspace_id,
        };
        let status = req.status.unwrap_or(existing.status);
        let mut resolution_summary = match req.resolution_summary {
            Some(s) => normalize_opt_str(Some(s)).map(|v| truncate_chars(&v, 2000)),
            None => existing.resolution_summary,
        };
        if status == DraftStatus::Completed
            && existing.status != DraftStatus::Completed
            && resolution_summary.is_none()
            && let Some(ref iid) = existing.dispatched_item_id
            && !iid.trim().is_empty()
        {
            let outcome_row: Option<(Option<String>,)> =
                sqlx::query_as("SELECT structured_outcome_json FROM task_items WHERE item_id = ?")
                    .bind(iid)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if let Some((Some(outcome_json),)) = outcome_row {
                resolution_summary = extract_outcome_preview(Some(&outcome_json), 600);
            }
        }

        let mut locked_vec: Vec<String> = locked.into_iter().collect();
        locked_vec.sort();
        let now = now_utc_str();
        let (completed_at, completed_by) =
            if status == DraftStatus::Completed && existing.status != DraftStatus::Completed {
                (
                    existing.completed_at.or_else(|| Some(now.clone())),
                    existing.completed_by.or_else(|| {
                        Some(if existing.status == DraftStatus::Dispatched {
                            "MANUAL_REVIEW".to_string()
                        } else {
                            "MANUAL".to_string()
                        })
                    }),
                )
            } else {
                (existing.completed_at, existing.completed_by)
            };

        sqlx::query(
            r#"
            UPDATE draft_entries
            SET raw_content = ?, title = ?, organized_summary = ?, action_items_json = ?, action_items_done_json = ?,
                domain = ?, kind = ?, tags_json = ?, priority = ?,
                matched_workspace_id = ?, match_confidence = ?, match_reason = ?,
                status = ?, completed_at = ?, completed_by = ?, resolution_summary = ?,
                delivery_md_pending = CASE WHEN ? = 'ARCHIVED' THEN 0 ELSE delivery_md_pending END,
                user_locked_fields_json = ?, updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(&raw_content)
        .bind(&title)
        .bind(&organized_summary)
        .bind(serde_json::to_string(&action_items).unwrap_or_else(|_| "[]".into()))
        .bind(serde_json::to_string(&action_items_done).unwrap_or_else(|_| "[]".into()))
        .bind(domain.map(|d| d.as_str().to_string()))
        .bind(kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&tags).unwrap_or_else(|_| "[]".into()))
        .bind(priority.map(|p| p.as_str().to_string()))
        .bind(&matched_workspace_id)
        .bind(match_confidence.map(|c| c as f64))
        .bind(&match_reason)
        .bind(status.as_str())
        .bind(&completed_at)
        .bind(&completed_by)
        .bind(&resolution_summary)
        .bind(status.as_str())
        .bind(serde_json::to_string(&locked_vec).unwrap_or_else(|_| "[]".into()))
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        if status != existing.status
            && let Some(ref ws_id) = existing.dispatched_workspace_id
        {
            invalidate_workspace_harvest_audit_tx(&mut tx, ws_id).await?;
        }

        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn set_draft_triage_running(&self, draft_id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM draft_entries WHERE draft_id = ?")
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((status_raw,)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{draft_id}' not found"
            )));
        };
        let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{status_raw}' on '{draft_id}'"
            ))
        })?;
        if matches!(
            status,
            DraftStatus::Dispatched | DraftStatus::Merged | DraftStatus::Completed
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is already {} and cannot be re-triaged",
                draft_id,
                status.as_str()
            )));
        }
        let now = now_utc_str();
        sqlx::query(
            "UPDATE draft_entries SET triage_status = 'RUNNING', triage_error = NULL, updated_at = ? WHERE draft_id = ?",
        )
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn set_draft_triage_failed(
        &self,
        draft_id: &str,
        error_msg: &str,
    ) -> TaskFlowResult<()> {
        let truncated: String = error_msg.chars().take(512).collect();
        let now = now_utc_str();
        sqlx::query(
            "UPDATE draft_entries SET triage_status = 'FAILED', triage_error = ?, updated_at = ? WHERE draft_id = ? AND status NOT IN ('DISPATCHED', 'MERGED', 'COMPLETED')",
        )
        .bind(&truncated)
        .bind(&now)
        .bind(draft_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn reset_stale_running_draft_triages(&self) -> TaskFlowResult<u64> {
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE draft_entries SET triage_status = 'FAILED', triage_error = COALESCE(triage_error, 'interrupted by control restart'), updated_at = ? WHERE triage_status = 'RUNNING'",
        )
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn set_draft_triage_pending(&self, draft_id: &str) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM draft_entries WHERE draft_id = ?")
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((status_raw,)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{draft_id}' not found"
            )));
        };
        let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{status_raw}' on '{draft_id}'"
            ))
        })?;
        if matches!(
            status,
            DraftStatus::Dispatched | DraftStatus::Merged | DraftStatus::Completed
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is already {} and cannot be re-triaged",
                draft_id,
                status.as_str()
            )));
        }
        let now = now_utc_str();
        sqlx::query(
            "UPDATE draft_entries SET triage_status = 'PENDING', triage_error = NULL, updated_at = ? WHERE draft_id = ?",
        )
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn mark_draft_triage_idle(&self, draft_id: &str) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        sqlx::query(
            "UPDATE draft_entries SET triage_status = 'DONE', triage_error = NULL, updated_at = ? WHERE draft_id = ? AND status = 'CAPTURED' AND triage_status = 'PENDING'",
        )
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn list_recoverable_triage_draft_ids(&self) -> TaskFlowResult<Vec<String>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT draft_id FROM draft_entries WHERE triage_status IN ('PENDING', 'RUNNING') AND status IN ('CAPTURED', 'TRIAGED', 'KEPT') ORDER BY created_at ASC",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    pub async fn get_workspace_catalog_rev(&self) -> TaskFlowResult<i64> {
        let mut tx = self.begin_read().await?;
        get_workspace_catalog_rev_conn(&mut tx).await
    }

    pub async fn bump_workspace_catalog_rev(&self) -> TaskFlowResult<i64> {
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "UPDATE draft_triage_settings SET workspace_catalog_rev = workspace_catalog_rev + 1 WHERE singleton_id = 1",
        )
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let rev = get_workspace_catalog_rev_conn(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(rev)
    }

    pub async fn list_undispatched_draft_ids(
        &self,
        only_stale_below_rev: Option<i64>,
    ) -> TaskFlowResult<Vec<String>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<(String,)> = if let Some(rev) = only_stale_below_rev {
            sqlx::query_as(
                "SELECT draft_id FROM draft_entries WHERE status IN ('CAPTURED', 'TRIAGED', 'KEPT') AND matched_catalog_rev < ? ORDER BY updated_at DESC",
            )
            .bind(rev)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query_as(
                "SELECT draft_id FROM draft_entries WHERE status IN ('CAPTURED', 'TRIAGED', 'KEPT') ORDER BY updated_at DESC",
            )
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?
        };
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    pub async fn apply_l1_rematch_only(
        &self,
        draft_id: &str,
        upd: DraftTriageUpdate,
        catalog_rev: i64,
        update_catalog_rev: bool,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let Some(row) =
            sqlx::query_as::<_, DraftEntryRow>(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
        else {
            return Ok(false);
        };
        let existing = row.into_model(Vec::new())?;
        if !matches!(
            existing.status,
            DraftStatus::Captured | DraftStatus::Triaged | DraftStatus::Kept
        ) {
            return Ok(false);
        }
        let locked: HashSet<String> = existing.user_locked_fields.iter().cloned().collect();
        let locked_ws =
            locked.contains("matched_workspace_id") && existing.matched_workspace_id.is_some();
        let (matched_workspace_id, match_confidence, match_reason) = if locked_ws {
            (
                existing.matched_workspace_id.clone(),
                existing.match_confidence,
                existing.match_reason.clone(),
            )
        } else {
            (
                upd.matched_workspace_id.clone(),
                upd.match_confidence.map(sanitize_triage_confidence),
                upd.match_reason.clone(),
            )
        };
        let clean_candidates = if let Some(ref lid) = existing.matched_workspace_id
            && locked_ws
        {
            merge_locked_match_candidates(lid, &existing.match_candidates, upd.match_candidates)
        } else {
            sanitize_match_candidates(upd.match_candidates)
        };
        let changed = matched_workspace_id != existing.matched_workspace_id
            || clean_candidates.first().map(|c| c.workspace_id.as_str())
                != existing
                    .match_candidates
                    .first()
                    .map(|c| c.workspace_id.as_str());
        let now = now_utc_str();
        let next_catalog_rev = if update_catalog_rev {
            catalog_rev
        } else {
            existing.matched_catalog_rev
        };
        sqlx::query(
            r#"
            UPDATE draft_entries
            SET matched_workspace_id = ?, match_confidence = ?, match_reason = ?,
                match_candidates_json = ?, matched_catalog_rev = ?, updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(&matched_workspace_id)
        .bind(match_confidence.map(|c| c as f64))
        .bind(&match_reason)
        .bind(serde_json::to_string(&clean_candidates).unwrap_or_else(|_| "[]".into()))
        .bind(next_catalog_rev)
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(changed)
    }

    pub async fn prepare_draft_for_reroute(
        &self,
        draft_id: &str,
        audit: DraftDispatchAudit,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let existing =
            sqlx::query_as::<_, DraftEntryRow>(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| TaskFlowError::NotFound(format!("draft '{draft_id}' not found")))?
                .into_model(Vec::new())?;
        if existing.status != DraftStatus::Dispatched {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is {} and can only be rerouted from DISPATCHED",
                draft_id,
                existing.status.as_str()
            )));
        }
        let mut history = existing.dispatch_history;
        let to_ws = audit.to_workspace_id.clone();
        history.push(audit);
        let now = now_utc_str();
        sqlx::query(
            r#"
            UPDATE draft_entries
            SET status = 'TRIAGED',
                matched_workspace_id = ?,
                dispatched_mode = NULL,
                dispatched_workspace_id = NULL,
                dispatched_task_id = NULL,
                dispatched_item_id = NULL,
                dispatched_session_key = NULL,
                dispatched_commit_sha = NULL,
                dispatched_data_repo_head_sha = NULL,
                dispatched_data_repo_heads_json = NULL,
                dispatched_at = NULL,
                dispatch_history_json = ?,
                subsession_reclaim_status = NULL,
                subsession_reclaimed_at = NULL,
                subsession_destroyed_at = NULL,
                main_review_item_id = NULL,
                main_review_turn_id = NULL,
                main_review_summary = NULL,
                delivered_commit_sha = NULL,
                delivered_commits_json = NULL,
                delivered_release_tag = NULL,
                delivery_md_pending = 0,
                delivery_sync_note = NULL,
                reopen_count = reopen_count + 1,
                updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(&to_ws)
        .bind(serde_json::to_string(&history).unwrap_or_else(|_| "[]".into()))
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some(ref old_ws) = existing.dispatched_workspace_id {
            invalidate_workspace_harvest_audit_tx(&mut tx, old_ws).await?;
        }
        if existing.dispatched_workspace_id.as_deref() != Some(to_ws.as_str()) {
            invalidate_workspace_harvest_audit_tx(&mut tx, &to_ws).await?;
        }
        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn apply_draft_triage_result(
        &self,
        draft_id: &str,
        upd: DraftTriageUpdate,
        force_overwrite: bool,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let existing =
            sqlx::query_as::<_, DraftEntryRow>(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| TaskFlowError::NotFound(format!("draft '{draft_id}' not found")))?
                .into_model(Vec::new())?;

        if matches!(
            existing.status,
            DraftStatus::Dispatched | DraftStatus::Merged | DraftStatus::Completed
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is already {} and cannot apply triage output",
                draft_id,
                existing.status.as_str()
            )));
        }

        // Only overwrite & clear user locks on explicit force_overwrite when L2 did NOT fail/fallback.
        let effective_force = force_overwrite && upd.triage_error.is_none();
        let locked: HashSet<String> = if effective_force {
            HashSet::new()
        } else {
            existing.user_locked_fields.iter().cloned().collect()
        };
        let locked_out: Vec<String> = if effective_force {
            Vec::new()
        } else {
            existing.user_locked_fields
        };

        let title = if locked.contains("title") {
            existing.title
        } else {
            normalize_opt_str(upd.title).or(existing.title)
        };
        let organized_summary = if locked.contains("organized_summary") {
            existing.organized_summary
        } else {
            normalize_opt_str(upd.organized_summary).or(existing.organized_summary)
        };
        let action_items = if locked.contains("action_items") {
            existing.action_items.clone()
        } else {
            normalize_string_list(upd.action_items)
        };
        let action_items_done = align_action_items_done(
            &existing.action_items,
            &existing.action_items_done,
            &action_items,
            None,
        );
        let domain = if locked.contains("domain") {
            existing.domain
        } else {
            upd.domain.or(existing.domain)
        };
        let kind = if locked.contains("kind") {
            existing.kind
        } else {
            upd.kind.or(existing.kind)
        };
        let tags = if locked.contains("tags") {
            existing.tags
        } else {
            let mut next = normalize_string_list(upd.tags);
            if next.len() > MAX_DRAFT_TAGS_COUNT {
                next.truncate(MAX_DRAFT_TAGS_COUNT);
            }
            next
        };
        let priority = if locked.contains("priority") {
            existing.priority
        } else {
            upd.priority.or(existing.priority)
        };
        let locked_ws =
            locked.contains("matched_workspace_id") && existing.matched_workspace_id.is_some();
        let (matched_workspace_id, match_confidence, match_reason) = if locked_ws {
            (
                existing.matched_workspace_id,
                existing.match_confidence,
                existing.match_reason,
            )
        } else {
            (
                upd.matched_workspace_id,
                upd.match_confidence.map(sanitize_triage_confidence),
                upd.match_reason,
            )
        };
        let clean_candidates = if let Some(ref lid) = matched_workspace_id
            && locked_ws
        {
            merge_locked_match_candidates(lid, &existing.match_candidates, upd.match_candidates)
        } else {
            sanitize_match_candidates(upd.match_candidates)
        };

        let next_status = if existing.status == DraftStatus::Captured
            && matches!(
                upd.triage_status,
                DraftTriageStatus::Done | DraftTriageStatus::Failed
            ) {
            DraftStatus::Triaged
        } else {
            existing.status
        };
        let now = now_utc_str();
        let triaged_at = if upd.triage_status == DraftTriageStatus::Done {
            Some(now.clone())
        } else {
            existing.triaged_at
        };
        let catalog_rev = match upd.matched_catalog_rev {
            Some(r) => r,
            None => get_workspace_catalog_rev_conn(&mut tx).await?,
        };

        sqlx::query(
            r#"
            UPDATE draft_entries
            SET status = ?, title = ?, organized_summary = ?, action_items_json = ?,
                action_items_done_json = ?,
                domain = ?, kind = ?, tags_json = ?, priority = ?,
                user_locked_fields_json = ?, triage_status = ?, triage_provider = ?,
                triage_error = ?, triaged_at = ?, matched_workspace_id = ?,
                match_confidence = ?, match_reason = ?, match_candidates_json = ?,
                suggested_dispatch_mode = ?, matched_catalog_rev = ?, updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(next_status.as_str())
        .bind(&title)
        .bind(&organized_summary)
        .bind(serde_json::to_string(&action_items).unwrap_or_else(|_| "[]".into()))
        .bind(serde_json::to_string(&action_items_done).unwrap_or_else(|_| "[]".into()))
        .bind(domain.map(|d| d.as_str().to_string()))
        .bind(kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&tags).unwrap_or_else(|_| "[]".into()))
        .bind(priority.map(|p| p.as_str().to_string()))
        .bind(serde_json::to_string(&locked_out).unwrap_or_else(|_| "[]".into()))
        .bind(upd.triage_status.as_str())
        .bind(upd.triage_provider.as_str())
        .bind(&upd.triage_error)
        .bind(&triaged_at)
        .bind(&matched_workspace_id)
        .bind(match_confidence.map(|c| c as f64))
        .bind(&match_reason)
        .bind(serde_json::to_string(&clean_candidates).unwrap_or_else(|_| "[]".into()))
        .bind(upd.suggested_dispatch_mode.map(|m| m.as_str().to_string()))
        .bind(catalog_rev)
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    /// Delete a draft and return relative paths of `CONTROL_LOCAL` / `RETAINED_FALLBACK`
    /// attachments whose physical files can be removed from Control disk storage.
    pub async fn delete_draft(&self, draft_id: &str) -> TaskFlowResult<Vec<String>> {
        let mut tx = self.begin_write().await?;
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT status, dispatched_workspace_id FROM draft_entries WHERE draft_id = ?",
        )
        .bind(draft_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((status_raw, dispatched_workspace_id)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{draft_id}' not found"
            )));
        };
        if DraftStatus::parse(&status_raw) == Some(DraftStatus::Dispatched) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{draft_id}' is DISPATCHED and cannot be deleted; complete or reopen it first"
            )));
        }
        let paths: Vec<(Option<String>,)> = sqlx::query_as(
            "SELECT storage_rel_path FROM draft_attachments WHERE draft_id = ? AND handover_status != 'HANDED_OVER'",
        )
        .bind(draft_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "UPDATE draft_entries SET merged_into_draft_id = NULL WHERE merged_into_draft_id = ?",
        )
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query("DELETE FROM draft_entries WHERE draft_id = ?")
            .bind(draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        if let Some(ref ws_id) = dispatched_workspace_id {
            invalidate_workspace_harvest_audit_tx(&mut tx, ws_id).await?;
        }
        tx.commit().await.map_err(db_err)?;

        Ok(paths.into_iter().filter_map(|(p,)| p).collect())
    }

    pub async fn add_draft_attachment(
        &self,
        input: NewDraftAttachmentRecord,
    ) -> TaskFlowResult<DraftAttachment> {
        let att_id = input
            .attachment_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| gen_short_id("ATT"));
        let size_i64 = i64::try_from(input.size_bytes).map_err(|_| {
            TaskFlowError::InvalidRequest("attachment size exceeds supported range".into())
        })?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        let row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM draft_entries WHERE draft_id = ?")
                .bind(&input.draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((status_raw,)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{}' not found",
                input.draft_id
            )));
        };
        let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{}' on '{}'",
                status_raw, input.draft_id
            ))
        })?;
        if matches!(
            status,
            DraftStatus::Dispatched | DraftStatus::Merged | DraftStatus::Completed
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is {} and cannot accept new attachments",
                input.draft_id,
                status.as_str()
            )));
        }

        let (cur_count, cur_total): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM draft_attachments WHERE draft_id = ?",
        )
        .bind(&input.draft_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        if cur_count.max(0) as usize >= MAX_DRAFT_ATTACHMENTS_COUNT {
            return Err(TaskFlowError::InvalidRequest(format!(
                "draft exceeds maximum {MAX_DRAFT_ATTACHMENTS_COUNT} attachments"
            )));
        }
        let new_total = (cur_total.max(0) as u64).saturating_add(input.size_bytes);
        if new_total > MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 {
            return Err(TaskFlowError::InvalidRequest(format!(
                "draft total attachments exceed {} MiB limit",
                MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 / (1024 * 1024)
            )));
        }

        sqlx::query(
            r#"
            INSERT INTO draft_attachments (
                attachment_id, draft_id, original_filename, mime_type, size_bytes,
                sha256, storage_rel_path, handover_status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'CONTROL_LOCAL', ?)
            "#,
        )
        .bind(&att_id)
        .bind(&input.draft_id)
        .bind(&input.original_filename)
        .bind(&input.mime_type)
        .bind(size_i64)
        .bind(&input.sha256)
        .bind(&input.storage_rel_path)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query("UPDATE draft_entries SET updated_at = ? WHERE draft_id = ?")
            .bind(&now)
            .bind(&input.draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        let att_row: DraftAttachmentRow = sqlx::query_as(&format!(
            "{DRAFT_ATTACHMENT_SELECT} WHERE draft_id = ? AND attachment_id = ?"
        ))
        .bind(&input.draft_id)
        .bind(&att_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let (att, _) = att_row.into_model()?;
        tx.commit().await.map_err(db_err)?;
        Ok(att)
    }

    pub async fn get_draft_attachment_with_path(
        &self,
        draft_id: &str,
        attachment_id: &str,
    ) -> TaskFlowResult<(DraftAttachment, Option<String>)> {
        let mut tx = self.begin_read().await?;
        let row: Option<DraftAttachmentRow> = sqlx::query_as(&format!(
            "{DRAFT_ATTACHMENT_SELECT} WHERE draft_id = ? AND attachment_id = ?"
        ))
        .bind(draft_id)
        .bind(attachment_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let row = row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "attachment '{attachment_id}' not found on draft '{draft_id}'"
            ))
        })?;
        row.into_model()
    }

    pub async fn delete_draft_attachment(
        &self,
        draft_id: &str,
        attachment_id: &str,
    ) -> TaskFlowResult<Option<String>> {
        let mut tx = self.begin_write().await?;
        let row: Option<DraftAttachmentRow> = sqlx::query_as(&format!(
            "{DRAFT_ATTACHMENT_SELECT} WHERE draft_id = ? AND attachment_id = ?"
        ))
        .bind(draft_id)
        .bind(attachment_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let row = row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "attachment '{attachment_id}' not found on draft '{draft_id}'"
            ))
        })?;
        let (att, rel_path) = row.into_model()?;
        if att.handover_status == AttachmentHandoverStatus::HandedOver {
            return Err(TaskFlowError::InvalidRequest(
                "attachment already handed over to workspace; manage it via workspace files".into(),
            ));
        }
        sqlx::query("DELETE FROM draft_attachments WHERE draft_id = ? AND attachment_id = ?")
            .bind(draft_id)
            .bind(attachment_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("UPDATE draft_entries SET updated_at = ? WHERE draft_id = ?")
            .bind(now_utc_str())
            .bind(draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(rel_path)
    }

    /// Build a validated merge & attachment-copy plan before staging disk files or committing DB.
    pub async fn prepare_merge_drafts(
        &self,
        req: &MergeDraftsRequest,
    ) -> TaskFlowResult<PreparedMergePlan> {
        let unique_ids = normalize_string_list(req.draft_ids.clone());
        if unique_ids.len() < 2 {
            return Err(TaskFlowError::InvalidRequest(
                "at least 2 distinct drafts are required to merge".into(),
            ));
        }
        let new_draft_id = gen_draft_id();
        let mut tx = self.begin_read().await?;
        let mut attachments = Vec::new();
        let mut copy_pairs = Vec::new();
        let mut seen_sha = HashSet::new();
        let mut total_bytes = 0u64;

        for id in &unique_ids {
            let row: Option<DraftEntryRow> =
                sqlx::query_as(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            let r =
                row.ok_or_else(|| TaskFlowError::NotFound(format!("draft '{id}' not found")))?;
            let status = DraftStatus::parse(&r.status).ok_or_else(|| {
                TaskFlowError::Internal(format!("invalid draft status '{}' on '{}'", r.status, id))
            })?;
            if matches!(
                status,
                DraftStatus::Merged | DraftStatus::Dispatched | DraftStatus::Completed
            ) {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{id}' has status {} and cannot be merged",
                    status.as_str()
                )));
            }
            let _ = r.into_model(Vec::new())?;

            let att_rows: Vec<DraftAttachmentRow> = sqlx::query_as(&format!(
                "{DRAFT_ATTACHMENT_SELECT} WHERE draft_id = ? ORDER BY created_at ASC"
            ))
            .bind(id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;

            for att_row in att_rows {
                let (att, maybe_rel) = att_row.into_model()?;
                let Some(old_rel) = maybe_rel
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                if !seen_sha.insert(format!("{}:{}", att.sha256, att.original_filename)) {
                    continue;
                }
                if attachments.len() >= MAX_DRAFT_ATTACHMENTS_COUNT {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "merged draft exceeds maximum {MAX_DRAFT_ATTACHMENTS_COUNT} attachments"
                    )));
                }
                total_bytes = total_bytes.saturating_add(att.size_bytes);
                if total_bytes > MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "merged draft total attachments exceed {} MiB limit",
                        MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 / (1024 * 1024)
                    )));
                }
                let new_att_id = gen_short_id("ATT");
                let dst_rel = format!("{new_draft_id}/{new_att_id}");
                copy_pairs.push((old_rel.clone(), dst_rel.clone()));
                attachments.push(PlannedMergedAttachment {
                    new_attachment_id: new_att_id,
                    src_rel_path: old_rel,
                    dst_rel_path: dst_rel,
                    original_filename: att.original_filename,
                    mime_type: att.mime_type,
                    size_bytes: att.size_bytes,
                    sha256: att.sha256,
                });
            }
        }

        Ok(PreparedMergePlan {
            new_draft_id,
            unique_source_ids: unique_ids,
            attachments,
            copy_pairs,
        })
    }

    /// Commit a prepared merge inside a write transaction after disk files have been staged.
    pub async fn commit_merge_drafts(
        &self,
        req: &MergeDraftsRequest,
        plan: &PreparedMergePlan,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let mut sources = Vec::with_capacity(plan.unique_source_ids.len());
        for id in &plan.unique_source_ids {
            let row: Option<DraftEntryRow> =
                sqlx::query_as(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            let r =
                row.ok_or_else(|| TaskFlowError::NotFound(format!("draft '{id}' not found")))?;
            let model = r.into_model(Vec::new())?;
            if matches!(
                model.status,
                DraftStatus::Merged | DraftStatus::Dispatched | DraftStatus::Completed
            ) {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{id}' has status {} and cannot be merged",
                    model.status.as_str()
                )));
            }
            sources.push(model);
        }

        let now = now_utc_str();
        let combined_raw = req
            .raw_content_override
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| {
                sources
                    .iter()
                    .enumerate()
                    .map(|(idx, s)| {
                        format!(
                            "--- 来源 {}: {} ({} · {}) ---\n{}",
                            idx + 1,
                            s.draft_id,
                            s.source.as_str(),
                            s.created_at,
                            s.raw_content
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n\n")
            });
        if combined_raw.len() > MAX_DRAFT_RAW_CONTENT_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "merged draft raw_content exceeds {} KiB limit",
                MAX_DRAFT_RAW_CONTENT_BYTES / 1024
            )));
        }

        let mut merged_tags = Vec::new();
        let mut best_prio: Option<TaskPriority> = None;
        for s in &sources {
            merged_tags.extend(s.tags.iter().cloned());
            if priority_rank(s.priority) < priority_rank(best_prio) {
                best_prio = s.priority;
            }
        }
        let mut merged_tags = normalize_string_list(merged_tags);
        if merged_tags.len() > MAX_DRAFT_TAGS_COUNT {
            merged_tags.truncate(MAX_DRAFT_TAGS_COUNT);
        }
        let title = normalize_opt_str(req.title.clone());
        let mut locked = Vec::new();
        if title.is_some() {
            locked.push("title".to_string());
        }

        let domain = sources.first().and_then(|s| s.domain);
        let kind = sources.first().and_then(|s| s.kind);

        sqlx::query(
            r#"
            INSERT INTO draft_entries (
                draft_id, raw_content, source, status,
                title, domain, kind, tags_json, priority, user_locked_fields_json,
                triage_status, merged_from_ids_json, created_at, updated_at
            ) VALUES (?, ?, 'MERGE', 'CAPTURED', ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?, ?)
            "#,
        )
        .bind(&plan.new_draft_id)
        .bind(&combined_raw)
        .bind(&title)
        .bind(domain.map(|d| d.as_str().to_string()))
        .bind(kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&merged_tags).unwrap_or_else(|_| "[]".into()))
        .bind(best_prio.map(|p| p.as_str().to_string()))
        .bind(serde_json::to_string(&locked).unwrap_or_else(|_| "[]".into()))
        .bind(serde_json::to_string(&plan.unique_source_ids).unwrap_or_else(|_| "[]".into()))
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        for att in &plan.attachments {
            let size_i64 = i64::try_from(att.size_bytes).map_err(|_| {
                TaskFlowError::InvalidRequest("attachment size exceeds supported range".into())
            })?;
            sqlx::query(
                r#"
                INSERT INTO draft_attachments (
                    attachment_id, draft_id, original_filename, mime_type, size_bytes,
                    sha256, storage_rel_path, handover_status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'CONTROL_LOCAL', ?)
                "#,
            )
            .bind(&att.new_attachment_id)
            .bind(&plan.new_draft_id)
            .bind(&att.original_filename)
            .bind(&att.mime_type)
            .bind(size_i64)
            .bind(&att.sha256)
            .bind(&att.dst_rel_path)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        for src in &sources {
            let res = sqlx::query(
                "UPDATE draft_entries SET status = 'MERGED', merged_into_draft_id = ?, updated_at = ? WHERE draft_id = ? AND status NOT IN ('MERGED', 'DISPATCHED', 'COMPLETED')",
            )
            .bind(&plan.new_draft_id)
            .bind(&now)
            .bind(&src.draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if res.rows_affected() != 1 {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{}' changed status concurrently during merge",
                    src.draft_id
                )));
            }
        }

        let merged = get_draft_conn(&mut tx, &plan.new_draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(merged)
    }

    /// Merge >= 2 drafts atomically into a new `MERGE` draft, marking source drafts `MERGED`.
    /// Returns `(merged_draft, vec_of_(source_rel_path, dest_rel_path)_for_disk_copy)`.
    pub async fn merge_drafts(
        &self,
        req: &MergeDraftsRequest,
    ) -> TaskFlowResult<(DraftEntry, Vec<(String, String)>)> {
        let plan = self.prepare_merge_drafts(req).await?;
        let merged = self.commit_merge_drafts(req, &plan).await?;
        Ok((merged, plan.copy_pairs))
    }

    /// Record formal dispatch and attachment handover transitions.
    /// Returns `(updated_draft, rel_paths_to_cleanup_from_control_disk)`.
    pub async fn mark_draft_dispatched(
        &self,
        input: DraftDispatchRecord,
    ) -> TaskFlowResult<(DraftEntry, Vec<String>)> {
        let mut tx = self.begin_write().await?;
        let res = apply_mark_draft_dispatched_tx(&mut tx, input).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(res)
    }

    /// Atomically create the target `WorkTask` (if not appending) + `TaskItem`, mark the draft
    /// `DISPATCHED`, update attachment handover rows, and recompute workspace rollups in a single
    /// SQLite write transaction.
    pub async fn dispatch_draft_work_task_atomic(
        &self,
        input: AtomicWorkTaskDraftDispatch,
    ) -> TaskFlowResult<AtomicDraftDispatchResult> {
        let mut tx = self.begin_write().await?;
        ensure_draft_dispatchable_tx(&mut tx, &input.draft_id).await?;

        let ws_before = Self::get_workspace_tx(&mut tx, &input.workspace_id).await?;
        if ws_before.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is currently migrating; dispatch rejected",
                ws_before.workspace_id
            )));
        }

        let task = if let Some(ref existing_tid) = input
            .existing_task_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let wt = Self::get_work_task_tx(&mut tx, existing_tid).await?;
            if wt.workspace_id != ws_before.workspace_id {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "existing_task_id '{existing_tid}' does not belong to workspace '{}'",
                    ws_before.workspace_id
                )));
            }
            wt
        } else {
            let task_req = input.create_task_req.ok_or_else(|| {
                TaskFlowError::Internal(
                    "create_task_req is required when existing_task_id is omitted".into(),
                )
            })?;
            self.create_work_task_tx(&mut tx, &input.workspace_id, task_req)
                .await?
        };

        let created_item = self
            .create_task_item_tx(
                &mut tx,
                &input.workspace_id,
                &task.task_id,
                input.create_item_req,
            )
            .await?;

        let (_, cleanup_paths) = apply_mark_draft_dispatched_tx(
            &mut tx,
            DraftDispatchRecord {
                draft_id: input.draft_id.clone(),
                dispatched_mode: input.dispatched_mode,
                workspace_id: input.workspace_id.clone(),
                task_id: Some(task.task_id.clone()),
                item_id: Some(created_item.item_id.clone()),
                session_key: input.session_key,
                commit_sha: input.commit_sha,
                attachment_updates: input.attachment_updates,
            },
        )
        .await?;

        self.recompute_rollup_tx(&mut tx, &input.workspace_id)
            .await?;

        let workspace = Self::get_workspace_tx(&mut tx, &input.workspace_id).await?;
        let task = Self::get_work_task_tx(&mut tx, &task.task_id).await?;
        let item = Self::get_item_tx(&mut tx, &created_item.item_id).await?;
        let draft = get_draft_conn(&mut tx, &input.draft_id).await?;
        tx.commit().await.map_err(db_err)?;

        Ok(AtomicDraftDispatchResult {
            draft,
            workspace,
            task,
            item,
            cleanup_paths,
        })
    }

    /// Atomically prepare/reuse the ACP session `TaskItem`, apply driver config & `system_context`
    /// patches, mark the draft `DISPATCHED`, update attachment handover rows, and recompute rollups
    /// in a single SQLite write transaction BEFORE any remote Agent RPC runs.
    pub async fn dispatch_draft_acp_turn_atomic(
        &self,
        input: AtomicAcpTurnDraftDispatch,
    ) -> TaskFlowResult<AtomicAcpTurnDispatchResult> {
        let mut tx = self.begin_write().await?;
        ensure_draft_dispatchable_tx(&mut tx, &input.draft_id).await?;

        let ws_before = Self::get_workspace_tx(&mut tx, &input.workspace_id).await?;
        if ws_before.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is currently migrating; dispatch rejected",
                ws_before.workspace_id
            )));
        }

        let (ws_after_ensure, task, mut item, reused_idle) = self
            .ensure_session_turn_item_tx(
                &mut tx,
                &input.workspace_id,
                &input.session_key,
                &input.agent_profile,
                input.permission_mode,
                &input.prompt,
                input.model.as_deref(),
                input.thought_level.as_deref(),
                &input.attachments,
                input.main_system_context.as_deref(),
                None,
            )
            .await?;

        let needs_start_or_resume = ws_after_ensure.status == WorkspaceStatus::Unbound
            || ws_after_ensure.assigned_node_id.is_none()
            || matches!(
                ws_after_ensure.status,
                WorkspaceStatus::Paused | WorkspaceStatus::Blocked
            );

        let prompt_trimmed = input.prompt.trim().to_string();
        if reused_idle {
            let mut cfg = item.acp_driver_config().unwrap_or_default();
            cfg.agent_profile = input.agent_profile.clone();
            cfg.session_key = Some(input.session_key.clone());
            cfg.permission_mode = input.permission_mode;
            cfg.prompt = prompt_trimmed.clone();
            cfg.attachments = input.attachments.clone();
            cfg.system_context = input.main_system_context.clone();
            cfg.turn_id = None;
            cfg.guard_auto_fix = None;
            cfg.review_auto_fix = None;
            if let Some(ref m) = input.model {
                cfg.model = Some(m.clone());
                if m.to_ascii_lowercase().contains("orchestrator") && input.thought_level.is_none()
                {
                    cfg.thought_level = None;
                }
            }
            if let Some(ref tl) = input.thought_level {
                cfg.thought_level = Some(tl.clone());
            }
            item = self
                .patch_task_item_tx(
                    &mut tx,
                    &item.item_id,
                    PatchTaskItemRequest {
                        driver_config: serde_json::to_value(&cfg).ok(),
                        exec_command: Some(prompt_trimmed),
                        ..Default::default()
                    },
                )
                .await?;
            if needs_start_or_resume && item.status == TaskItemStatus::SessionIdle {
                let _ = self
                    .apply_task_item_action_tx(&mut tx, &item.item_id, TaskItemAction::Pause, None)
                    .await;
                if let Ok(resumed) = self
                    .apply_task_item_action_tx(&mut tx, &item.item_id, TaskItemAction::Resume, None)
                    .await
                {
                    item = resumed;
                }
            }
        }

        let (_, cleanup_paths) = apply_mark_draft_dispatched_tx(
            &mut tx,
            DraftDispatchRecord {
                draft_id: input.draft_id.clone(),
                dispatched_mode: DraftDispatchMode::AcpTurn,
                workspace_id: input.workspace_id.clone(),
                task_id: Some(task.task_id.clone()),
                item_id: Some(item.item_id.clone()),
                session_key: Some(input.session_key.clone()),
                commit_sha: input.commit_sha,
                attachment_updates: input.attachment_updates,
            },
        )
        .await?;

        self.recompute_rollup_tx(&mut tx, &input.workspace_id)
            .await?;

        let workspace = Self::get_workspace_tx(&mut tx, &input.workspace_id).await?;
        let task = Self::get_work_task_tx(&mut tx, &task.task_id).await?;
        let item = Self::get_item_tx(&mut tx, &item.item_id).await?;
        let draft = get_draft_conn(&mut tx, &input.draft_id).await?;
        tx.commit().await.map_err(db_err)?;

        Ok(AtomicAcpTurnDispatchResult {
            draft,
            workspace,
            task,
            item,
            reused_idle,
            needs_start_or_resume,
            cleanup_paths,
        })
    }

    /// Atomically create a follow-up `TaskItem` (and optional `WorkTask`), switch the draft's
    /// linked item with optimistic CAS, optionally skip a superseded `FAILED` item, and recompute
    /// workspace rollups in a single SQLite write transaction.
    pub async fn create_draft_followup_atomic(
        &self,
        input: AtomicDraftFollowupInput,
    ) -> TaskFlowResult<AtomicDraftFollowupResult> {
        let mut tx = self.begin_write().await?;

        let task_id = if let Some(tid) = input
            .existing_task_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && let Ok(wt) = Self::get_work_task_tx(&mut tx, tid).await
            && wt.workspace_id == input.workspace_id
        {
            wt.task_id
        } else {
            let task_req = input.create_task_req.ok_or_else(|| {
                TaskFlowError::Internal(
                    "create_task_req is required when existing_task_id is missing".into(),
                )
            })?;
            self.create_work_task_tx(&mut tx, &input.workspace_id, task_req)
                .await?
                .task_id
        };

        let created_item = self
            .create_task_item_tx(
                &mut tx,
                &input.workspace_id,
                &task_id,
                input.create_item_req,
            )
            .await?;

        record_draft_followup_tx(
            &mut tx,
            &input.draft_id,
            input.expected_item_id.as_deref(),
            &task_id,
            &created_item.item_id,
            &input.session_key,
            input.review_status.as_deref(),
            input.review_note.as_deref(),
        )
        .await?;

        let mut skipped_prev_id: Option<String> = None;
        if let Some(ref prev_id) = input.supersede_failed_item_id
            && let Ok(pi) = Self::get_item_tx(&mut tx, prev_id).await
            && pi.status == TaskItemStatus::Failed
        {
            match self
                .apply_task_item_action_tx(
                    &mut tx,
                    prev_id,
                    TaskItemAction::Skip,
                    Some("superseded by draft follow-up"),
                )
                .await
            {
                Ok(_) => {
                    skipped_prev_id = Some(prev_id.clone());
                }
                Err(err) => {
                    tracing::warn!(
                        draft_id = %input.draft_id,
                        superseded_item_id = %prev_id,
                        error = %err,
                        "failed to auto-skip superseded FAILED item during atomic draft follow-up"
                    );
                }
            }
        }

        self.recompute_rollup_tx(&mut tx, &input.workspace_id)
            .await?;
        let item = Self::get_item_tx(&mut tx, &created_item.item_id).await?;
        let draft = get_draft_conn(&mut tx, &input.draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        if let Some(ref prev_id) = skipped_prev_id {
            self.clear_pre_checkpoint_settlement_if_matching(
                &input.workspace_id,
                Some(prev_id),
                None,
            );
        }

        Ok(AtomicDraftFollowupResult {
            draft,
            task_id,
            item,
        })
    }

    pub async fn update_draft_dispatched_session_key(
        &self,
        draft_id: &str,
        session_key: &str,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET dispatched_session_key = ?, updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(session_key)
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{draft_id}' not found"
            )));
        }
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn list_dispatched_drafts_by_item(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<std::collections::BTreeMap<String, String>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<(String, String)> = sqlx::query_as(
            r#"
            SELECT dispatched_item_id, draft_id
            FROM draft_entries
            WHERE dispatched_workspace_id = ?
              AND status = 'DISPATCHED'
              AND dispatched_item_id IS NOT NULL
              AND TRIM(dispatched_item_id) != ''
            ORDER BY updated_at ASC, draft_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().collect())
    }

    pub async fn list_workspace_linked_drafts(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<taskflow_proto::WorkspaceLinkedDraftSummary>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<DraftEntryRow> = sqlx::query_as(&format!(
            "{DRAFT_ENTRY_SELECT} WHERE dispatched_workspace_id = ? AND status IN ('DISPATCHED', 'COMPLETED') ORDER BY updated_at DESC, draft_id DESC LIMIT 60"
        ))
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut entries: Vec<DraftEntry> = rows
            .into_iter()
            .filter_map(|r| r.into_model(Vec::new()).ok())
            .collect();
        enrich_draft_executions_conn(&mut tx, &mut entries).await?;
        Ok(entries
            .into_iter()
            .map(|d| {
                let item_status = d.execution.as_ref().and_then(|ex| ex.item_status);
                let outcome_preview = d
                    .execution
                    .as_ref()
                    .and_then(|ex| ex.outcome_preview.clone());
                taskflow_proto::WorkspaceLinkedDraftSummary {
                    draft_id: d.draft_id,
                    title: d.title.or_else(|| {
                        let s = d.raw_content.trim();
                        (!s.is_empty()).then(|| truncate_chars(s, 80))
                    }),
                    status: d.status,
                    dispatched_item_id: d.dispatched_item_id,
                    dispatched_session_key: d.dispatched_session_key,
                    outcome_preview,
                    subsession_reclaim_status: d.subsession_reclaim_status,
                    subsession_reclaimed_at: d.subsession_reclaimed_at,
                    subsession_destroyed_at: d.subsession_destroyed_at,
                    main_review_summary: d.main_review_summary,
                    item_status,
                    last_review_status: d.last_review_status,
                    last_review_note: d.last_review_note,
                    updated_at: d.updated_at,
                }
            })
            .collect())
    }

    pub async fn find_dispatched_draft_by_item(
        &self,
        workspace_id: &str,
        item_id: &str,
    ) -> TaskFlowResult<Option<DraftEntry>> {
        let mut tx = self.begin_read().await?;
        let row: Option<DraftEntryRow> = sqlx::query_as(&format!(
            "{DRAFT_ENTRY_SELECT} WHERE status = 'DISPATCHED' AND dispatched_workspace_id = ? AND dispatched_item_id = ? LIMIT 1"
        ))
        .bind(workspace_id)
        .bind(item_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(r) = row else {
            return Ok(None);
        };
        let mut att_map =
            fetch_attachments_map_conn(&mut tx, std::slice::from_ref(&r.draft_id)).await?;
        let atts = att_map.remove(&r.draft_id).unwrap_or_default();
        let mut entry = r.into_model(atts)?;
        enrich_draft_executions_conn(&mut tx, std::slice::from_mut(&mut entry)).await?;
        Ok(Some(entry))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_draft_followup(
        &self,
        draft_id: &str,
        expected_item_id: Option<&str>,
        task_id: &str,
        new_item_id: &str,
        new_session_key: &str,
        review_status: Option<&str>,
        review_note: Option<&str>,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let updated = record_draft_followup_tx(
            &mut tx,
            draft_id,
            expected_item_id,
            task_id,
            new_item_id,
            new_session_key,
            review_status,
            review_note,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn record_draft_review_result(
        &self,
        draft_id: &str,
        expected_item_id: &str,
        review_status: &str,
        review_note: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let clean_note = review_note
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_chars(s, 1000));
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET last_review_status = ?,
                last_review_note = ?,
                last_reviewed_at = ?,
                updated_at = ?
            WHERE draft_id = ? AND status = 'DISPATCHED' AND dispatched_item_id = ?
            "#,
        )
        .bind(review_status.trim())
        .bind(&clean_note)
        .bind(&now)
        .bind(&now)
        .bind(draft_id)
        .bind(expected_item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 1
            && let Some((Some(ws_id),)) = sqlx::query_as::<_, (Option<String>,)>(
                "SELECT dispatched_workspace_id FROM draft_entries WHERE draft_id = ?",
            )
            .bind(draft_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?
        {
            invalidate_workspace_harvest_audit_tx(&mut tx, &ws_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn count_workspace_handoff_drafts_since(
        &self,
        origin_workspace_id: &str,
        since_utc: &str,
    ) -> TaskFlowResult<u64> {
        let wid = origin_workspace_id.trim();
        if wid.is_empty() {
            return Ok(0);
        }
        let mut tx = self.begin_read().await?;
        let (cnt,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(1)
            FROM draft_entries
            WHERE source = 'WORKSPACE_HANDOFF'
              AND origin_workspace_id = ?
              AND created_at >= ?
            "#,
        )
        .bind(wid)
        .bind(since_utc.trim())
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(cnt.max(0) as u64)
    }

    pub async fn resolve_task_handoff_depth(
        &self,
        origin_workspace_id: &str,
        task_id: Option<&str>,
        item_id: Option<&str>,
    ) -> TaskFlowResult<u32> {
        let wid = origin_workspace_id.trim();
        let tid = task_id.map(str::trim).filter(|s| !s.is_empty());
        let iid = item_id.map(str::trim).filter(|s| !s.is_empty());
        if wid.is_empty() || (tid.is_none() && iid.is_none()) {
            return Ok(0);
        }
        let mut tx = self.begin_read().await?;
        let (max_depth,): (i64,) = sqlx::query_as(
            r#"
            SELECT COALESCE(MAX(handoff_depth), 0)
            FROM draft_entries
            WHERE dispatched_workspace_id = ?
              AND status = 'DISPATCHED'
              AND (
                (? IS NOT NULL AND dispatched_task_id = ?)
                OR (? IS NOT NULL AND dispatched_item_id = ?)
              )
            "#,
        )
        .bind(wid)
        .bind(tid)
        .bind(tid)
        .bind(iid)
        .bind(iid)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(max_depth.max(0) as u32)
    }

    pub async fn get_draft_triage_settings(&self) -> TaskFlowResult<DraftTriageSettings> {
        let mut tx = self.begin_read().await?;
        let row: Option<DraftTriageSettingsRow> = sqlx::query_as(
            r#"
            SELECT mode, llm_endpoint_resource_id, llm_model_override, llm_timeout_secs,
                   enable_vision_for_images, acp_agent_profile, acp_preferred_node_id,
                   auto_review_enabled, auto_review_max_followups,
                   auto_handoff_drafts_enabled, updated_at
            FROM draft_triage_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        match row {
            Some(r) => r.into_model(),
            None => Ok(DraftTriageSettings {
                mode: DraftTriageMode::RulesOnly,
                llm_endpoint_resource_id: None,
                llm_model_override: None,
                llm_timeout_secs: 25,
                enable_vision_for_images: false,
                acp_agent_profile: None,
                acp_preferred_node_id: None,
                auto_review_enabled: false,
                auto_review_max_followups: 1,
                auto_handoff_drafts_enabled: true,
                updated_at: now_utc_str(),
            }),
        }
    }

    pub async fn update_draft_triage_settings(
        &self,
        req: UpdateDraftTriageSettingsRequest,
    ) -> TaskFlowResult<DraftTriageSettings> {
        if !req.mode.is_configurable_engine() {
            return Err(TaskFlowError::InvalidRequest(
                "SELF_INSPECTION cannot be configured as draft triage engine mode".into(),
            ));
        }
        let mut tx = self.begin_write().await?;
        let cur_row: Option<DraftTriageSettingsRow> = sqlx::query_as(
            r#"
            SELECT mode, llm_endpoint_resource_id, llm_model_override, llm_timeout_secs,
                   enable_vision_for_images, acp_agent_profile, acp_preferred_node_id,
                   auto_review_enabled, auto_review_max_followups,
                   auto_handoff_drafts_enabled, updated_at
            FROM draft_triage_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let (cur_timeout, cur_vision, cur_auto_review, cur_max_followups, cur_auto_handoff) =
            match cur_row {
                Some(r) => {
                    let m = r.into_model()?;
                    (
                        m.llm_timeout_secs,
                        m.enable_vision_for_images,
                        m.auto_review_enabled,
                        m.auto_review_max_followups,
                        m.auto_handoff_drafts_enabled,
                    )
                }
                None => (25, false, false, 1, true),
            };
        let now = now_utc_str();
        let timeout = req.llm_timeout_secs.unwrap_or(cur_timeout).clamp(5, 180) as i64;
        let vision = req.enable_vision_for_images.unwrap_or(cur_vision);
        let auto_review = req.auto_review_enabled.unwrap_or(cur_auto_review);
        let max_followups = req
            .auto_review_max_followups
            .unwrap_or(cur_max_followups)
            .clamp(1, 3) as i64;
        let auto_handoff = req.auto_handoff_drafts_enabled.unwrap_or(cur_auto_handoff);

        sqlx::query(
            r#"
            INSERT INTO draft_triage_settings (
                singleton_id, mode, llm_endpoint_resource_id, llm_model_override,
                llm_timeout_secs, enable_vision_for_images, acp_agent_profile,
                acp_preferred_node_id, auto_review_enabled, auto_review_max_followups,
                auto_handoff_drafts_enabled, updated_at
            ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(singleton_id) DO UPDATE SET
                mode = excluded.mode,
                llm_endpoint_resource_id = excluded.llm_endpoint_resource_id,
                llm_model_override = excluded.llm_model_override,
                llm_timeout_secs = excluded.llm_timeout_secs,
                enable_vision_for_images = excluded.enable_vision_for_images,
                acp_agent_profile = excluded.acp_agent_profile,
                acp_preferred_node_id = excluded.acp_preferred_node_id,
                auto_review_enabled = excluded.auto_review_enabled,
                auto_review_max_followups = excluded.auto_review_max_followups,
                auto_handoff_drafts_enabled = excluded.auto_handoff_drafts_enabled,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(req.mode.as_str())
        .bind(normalize_opt_str(req.llm_endpoint_resource_id))
        .bind(normalize_opt_str(req.llm_model_override))
        .bind(timeout)
        .bind(if vision { 1 } else { 0 })
        .bind(normalize_opt_str(req.acp_agent_profile))
        .bind(normalize_opt_str(req.acp_preferred_node_id))
        .bind(if auto_review { 1 } else { 0 })
        .bind(max_followups)
        .bind(if auto_handoff { 1 } else { 0 })
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let saved: DraftTriageSettingsRow = sqlx::query_as(
            r#"
            SELECT mode, llm_endpoint_resource_id, llm_model_override, llm_timeout_secs,
                   enable_vision_for_images, acp_agent_profile, acp_preferred_node_id,
                   auto_review_enabled, auto_review_max_followups,
                   auto_handoff_drafts_enabled, updated_at
            FROM draft_triage_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let out = saved.into_model()?;
        tx.commit().await.map_err(db_err)?;
        Ok(out)
    }

    pub async fn list_draft_ingest_tokens(&self) -> TaskFlowResult<Vec<DraftIngestTokenSummary>> {
        let rows: Vec<DraftIngestTokenRow> =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} ORDER BY created_at DESC"))
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;
        rows.into_iter()
            .map(DraftIngestTokenRow::into_summary)
            .collect()
    }

    pub async fn create_draft_ingest_token(
        &self,
        req: CreateDraftIngestTokenRequest,
    ) -> TaskFlowResult<CreateDraftIngestTokenResponse> {
        let name = req.name.trim().to_string();
        if name.is_empty() || name.chars().count() > 100 {
            return Err(TaskFlowError::InvalidRequest(
                "ingest token name must be 1..=100 characters".into(),
            ));
        }
        let token_id = gen_short_id("TOK");
        let (plaintext, hash, masked) = generate_ingest_token_material()?;
        let default_source = req.default_source.unwrap_or(DraftSource::Webhook);
        let mut default_tags = normalize_string_list(req.default_tags.unwrap_or_default());
        if default_tags.len() > MAX_DRAFT_TAGS_COUNT {
            default_tags.truncate(MAX_DRAFT_TAGS_COUNT);
        }
        let hint = normalize_opt_str(req.default_workspace_hint);
        let allow_direct_dispatch = req.allow_direct_dispatch.unwrap_or(false);
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        sqlx::query(
            r#"
            INSERT INTO draft_ingest_tokens (
                token_id, name, token_hash, masked_prefix, enabled,
                default_source, default_domain, default_kind, default_tags_json,
                default_workspace_hint, allow_direct_dispatch, created_at
            ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&token_id)
        .bind(&name)
        .bind(&hash)
        .bind(&masked)
        .bind(default_source.as_str())
        .bind(req.default_domain.map(|d| d.as_str().to_string()))
        .bind(req.default_kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&default_tags).unwrap_or_else(|_| "[]".into()))
        .bind(&hint)
        .bind(if allow_direct_dispatch { 1 } else { 0 })
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let row: DraftIngestTokenRow =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} WHERE token_id = ?"))
                .bind(&token_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        let summary = row.into_summary()?;
        tx.commit().await.map_err(db_err)?;

        Ok(CreateDraftIngestTokenResponse {
            token: summary,
            plaintext_token: plaintext,
        })
    }

    pub async fn verify_draft_ingest_token(
        &self,
        plaintext: &str,
    ) -> TaskFlowResult<Option<DraftIngestTokenSummary>> {
        let trimmed = plaintext.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let hash = sha256_hex(trimmed.as_bytes());
        let row: Option<DraftIngestTokenRow> = sqlx::query_as(&format!(
            "{INGEST_TOKEN_SELECT} WHERE token_hash = ? AND enabled = 1 LIMIT 1"
        ))
        .bind(&hash)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        let Some(r) = row else {
            return Ok(None);
        };
        let mut summary = r.into_summary()?;
        let now = now_utc_str();
        match sqlx::query("UPDATE draft_ingest_tokens SET last_used_at = ? WHERE token_id = ?")
            .bind(&now)
            .bind(&summary.token_id)
            .execute(&self.pool)
            .await
        {
            Ok(_) => summary.last_used_at = Some(now),
            Err(e) => {
                tracing::warn!(token_id = %summary.token_id, error = %e, "update ingest token last_used_at failed")
            }
        }
        Ok(Some(summary))
    }

    pub async fn patch_draft_ingest_token(
        &self,
        token_id: &str,
        req: PatchDraftIngestTokenRequest,
    ) -> TaskFlowResult<DraftIngestTokenSummary> {
        let mut tx = self.begin_write().await?;
        let row: Option<DraftIngestTokenRow> =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} WHERE token_id = ?"))
                .bind(token_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let cur = row
            .ok_or_else(|| TaskFlowError::NotFound(format!("ingest token '{token_id}' not found")))?
            .into_summary()?;

        let name = match req.name {
            Some(n) => {
                let t = n.trim().to_string();
                if t.is_empty() || t.chars().count() > 100 {
                    return Err(TaskFlowError::InvalidRequest(
                        "ingest token name must be 1..=100 characters".into(),
                    ));
                }
                t
            }
            None => cur.name,
        };
        let enabled = req.enabled.unwrap_or(cur.enabled);
        let default_source = req.default_source.unwrap_or(cur.default_source);
        let default_domain = if req.clear_default_domain.unwrap_or(false) {
            None
        } else {
            req.default_domain.or(cur.default_domain)
        };
        let default_kind = if req.clear_default_kind.unwrap_or(false) {
            None
        } else {
            req.default_kind.or(cur.default_kind)
        };
        let mut default_tags = req
            .default_tags
            .map(normalize_string_list)
            .unwrap_or(cur.default_tags);
        if default_tags.len() > MAX_DRAFT_TAGS_COUNT {
            default_tags.truncate(MAX_DRAFT_TAGS_COUNT);
        }
        let hint = match req.default_workspace_hint {
            Some(s) => normalize_opt_str(Some(s)),
            None => cur.default_workspace_hint,
        };
        let allow_direct_dispatch = req
            .allow_direct_dispatch
            .unwrap_or(cur.allow_direct_dispatch);

        let res = sqlx::query(
            r#"
            UPDATE draft_ingest_tokens
            SET name = ?, enabled = ?, default_source = ?, default_domain = ?,
                default_kind = ?, default_tags_json = ?, default_workspace_hint = ?,
                allow_direct_dispatch = ?
            WHERE token_id = ?
            "#,
        )
        .bind(&name)
        .bind(if enabled { 1 } else { 0 })
        .bind(default_source.as_str())
        .bind(default_domain.map(|d| d.as_str().to_string()))
        .bind(default_kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&default_tags).unwrap_or_else(|_| "[]".into()))
        .bind(&hint)
        .bind(if allow_direct_dispatch { 1 } else { 0 })
        .bind(token_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "ingest token '{token_id}' not found"
            )));
        }

        let updated: DraftIngestTokenRow =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} WHERE token_id = ?"))
                .bind(token_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| {
                    TaskFlowError::NotFound(format!("ingest token '{token_id}' not found"))
                })?;
        let summary = updated.into_summary()?;
        tx.commit().await.map_err(db_err)?;
        Ok(summary)
    }

    pub async fn rotate_draft_ingest_token(
        &self,
        token_id: &str,
    ) -> TaskFlowResult<CreateDraftIngestTokenResponse> {
        let (plaintext, hash, masked) = generate_ingest_token_material()?;
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            "UPDATE draft_ingest_tokens SET token_hash = ?, masked_prefix = ? WHERE token_id = ?",
        )
        .bind(&hash)
        .bind(&masked)
        .bind(token_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "ingest token '{token_id}' not found"
            )));
        }
        let updated: DraftIngestTokenRow =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} WHERE token_id = ?"))
                .bind(token_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| {
                    TaskFlowError::NotFound(format!("ingest token '{token_id}' not found"))
                })?;
        let summary = updated.into_summary()?;
        tx.commit().await.map_err(db_err)?;
        Ok(CreateDraftIngestTokenResponse {
            token: summary,
            plaintext_token: plaintext,
        })
    }

    pub async fn delete_draft_ingest_token(&self, token_id: &str) -> TaskFlowResult<()> {
        let res = sqlx::query("DELETE FROM draft_ingest_tokens WHERE token_id = ?")
            .bind(token_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "ingest token '{token_id}' not found"
            )));
        }
        Ok(())
    }

    pub async fn complete_draft(
        &self,
        draft_id: &str,
        resolution_summary: Option<String>,
        completed_by: &str,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let row: Option<CompleteDraftLookupRow> = sqlx::query_as(
            "SELECT status, completed_at, completed_by, resolution_summary, dispatched_item_id, dispatched_workspace_id FROM draft_entries WHERE draft_id = ?",
        )
        .bind(draft_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(CompleteDraftLookupRow {
            status: status_raw,
            completed_at: cur_completed_at,
            completed_by: cur_completed_by,
            resolution_summary: cur_summary,
            dispatched_item_id,
            dispatched_workspace_id,
        }) = row
        else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{draft_id}' not found"
            )));
        };
        let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{status_raw}' on '{draft_id}'"
            ))
        })?;
        if status == DraftStatus::Merged {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{draft_id}' is MERGED and cannot be marked COMPLETED"
            )));
        }
        let now = now_utc_str();
        let mut next_summary = normalize_opt_str(resolution_summary)
            .map(|s| truncate_chars(&s, 2000))
            .or(cur_summary);
        if next_summary.is_none()
            && let Some(ref iid) = dispatched_item_id
            && !iid.trim().is_empty()
        {
            let outcome_row: Option<(Option<String>,)> =
                sqlx::query_as("SELECT structured_outcome_json FROM task_items WHERE item_id = ?")
                    .bind(iid)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if let Some((Some(outcome_json),)) = outcome_row {
                next_summary = extract_outcome_preview(Some(&outcome_json), 600);
            }
        }
        let next_completed_at = cur_completed_at.unwrap_or_else(|| now.clone());
        let next_completed_by = cur_completed_by.unwrap_or_else(|| {
            let trimmed = completed_by.trim();
            if status == DraftStatus::Dispatched && (trimmed.is_empty() || trimmed == "MANUAL") {
                "MANUAL_REVIEW".to_string()
            } else if trimmed.is_empty() {
                "MANUAL".to_string()
            } else {
                trimmed.to_string()
            }
        });

        sqlx::query(
            r#"
            UPDATE draft_entries
            SET status = 'COMPLETED',
                completed_at = ?,
                completed_by = ?,
                resolution_summary = ?,
                updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(&next_completed_at)
        .bind(&next_completed_by)
        .bind(&next_summary)
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some(ref ws_id) = dispatched_workspace_id {
            invalidate_workspace_harvest_audit_tx(&mut tx, ws_id).await?;
        }

        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn reopen_draft(&self, draft_id: &str) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT status, dispatched_workspace_id FROM draft_entries WHERE draft_id = ?",
        )
        .bind(draft_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((status_raw, dispatched_workspace_id)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{draft_id}' not found"
            )));
        };
        let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{status_raw}' on '{draft_id}'"
            ))
        })?;
        if status == DraftStatus::Merged {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{draft_id}' is MERGED and cannot be reopened"
            )));
        }
        let now = now_utc_str();
        let bump_reopen = if matches!(
            status,
            DraftStatus::Dispatched
                | DraftStatus::Completed
                | DraftStatus::Kept
                | DraftStatus::Archived
        ) {
            1
        } else {
            0
        };
        sqlx::query(
            r#"
            UPDATE draft_entries
            SET status = 'TRIAGED',
                completed_at = NULL,
                completed_by = NULL,
                subsession_reclaim_status = CASE
                    WHEN subsession_reclaim_status = 'DESTROYED' THEN 'DESTROYED'
                    ELSE NULL
                END,
                main_review_item_id = NULL,
                main_review_turn_id = NULL,
                delivered_commit_sha = NULL,
                delivered_commits_json = NULL,
                delivered_release_tag = NULL,
                delivery_md_pending = 0,
                delivery_sync_note = NULL,
                dispatched_data_repo_head_sha = NULL,
                dispatched_data_repo_heads_json = NULL,
                reopen_count = reopen_count + ?,
                updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(bump_reopen)
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some(ref ws_id) = dispatched_workspace_id {
            invalidate_workspace_harvest_audit_tx(&mut tx, ws_id).await?;
        }

        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn preview_cleanup_drafts(
        &self,
        req: &DraftCleanupRequest,
    ) -> TaskFlowResult<DraftCleanupPreviewResponse> {
        let mut tx = self.begin_read().await?;
        let plan = plan_cleanup_candidates_conn(&mut tx, req).await?;
        Ok(DraftCleanupPreviewResponse {
            matched_count: plan.selected_ids.len() as u64,
            by_status: plan.by_status,
            skipped_non_terminal_count: plan.skipped_non_terminal_count,
            skipped_protected_attachment_count: plan.skipped_protected_attachment_count,
            local_attachments_count: plan.local_attachments_count,
            estimated_freed_bytes: plan.estimated_freed_bytes,
            sample_entries: plan.sample_entries,
        })
    }

    /// Atomically delete matching terminal drafts and return
    /// `(cleanup_response, control_local_rel_paths_to_delete)`.
    pub async fn execute_cleanup_drafts(
        &self,
        req: &DraftCleanupRequest,
    ) -> TaskFlowResult<(DraftCleanupResponse, Vec<String>)> {
        let mut tx = self.begin_write().await?;
        let plan = plan_cleanup_candidates_conn(&mut tx, req).await?;

        if !plan.selected_ids.is_empty() {
            let mut affected_ws_ids: Vec<String> = Vec::new();
            for chunk in plan.selected_ids.chunks(200) {
                let mut ws_qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
                    "SELECT DISTINCT dispatched_workspace_id FROM draft_entries WHERE dispatched_workspace_id IS NOT NULL AND draft_id IN (",
                );
                {
                    let mut sep = ws_qb.separated(", ");
                    for id in chunk {
                        sep.push_bind(id);
                    }
                }
                ws_qb.push(")");
                let rows: Vec<(String,)> = ws_qb
                    .build_query_as()
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(db_err)?;
                for (ws_id,) in rows {
                    if !affected_ws_ids.contains(&ws_id) {
                        affected_ws_ids.push(ws_id);
                    }
                }

                let mut clear_qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
                    "UPDATE draft_entries SET merged_into_draft_id = NULL WHERE merged_into_draft_id IN (",
                );
                {
                    let mut sep = clear_qb.separated(", ");
                    for id in chunk {
                        sep.push_bind(id);
                    }
                }
                clear_qb.push(")");
                clear_qb.build().execute(&mut *tx).await.map_err(db_err)?;

                let mut del_qb: QueryBuilder<'_, Sqlite> =
                    QueryBuilder::new("DELETE FROM draft_entries WHERE draft_id IN (");
                {
                    let mut sep = del_qb.separated(", ");
                    for id in chunk {
                        sep.push_bind(id);
                    }
                }
                del_qb.push(")");
                del_qb.build().execute(&mut *tx).await.map_err(db_err)?;
            }
            for ws_id in &affected_ws_ids {
                invalidate_workspace_harvest_audit_tx(&mut tx, ws_id).await?;
            }
        }

        tx.commit().await.map_err(db_err)?;
        let resp = DraftCleanupResponse {
            deleted_count: plan.selected_ids.len() as u64,
            deleted_ids: plan.selected_ids,
            skipped_non_terminal_count: plan.skipped_non_terminal_count,
            skipped_protected_attachment_count: plan.skipped_protected_attachment_count,
            freed_attachments: plan.local_attachments_count,
            freed_bytes: plan.estimated_freed_bytes,
            by_status: plan.by_status,
        };
        Ok((resp, plan.physical_paths_to_delete))
    }

    pub async fn get_draft_cleanup_settings(&self) -> TaskFlowResult<DraftCleanupSettings> {
        let mut tx = self.begin_read().await?;
        let row: Option<DraftCleanupSettingsRow> = sqlx::query_as(
            r#"
            SELECT enabled, statuses_json, retention_days, preserve_retained_fallback_attachments,
                   last_run_at, last_deleted_count, last_freed_bytes, updated_at
            FROM draft_cleanup_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        match row {
            Some(r) => r.into_model(),
            None => Ok(DraftCleanupSettings {
                enabled: false,
                statuses: vec![
                    DraftStatus::Completed,
                    DraftStatus::Merged,
                    DraftStatus::Archived,
                ],
                retention_days: 30,
                preserve_retained_fallback_attachments: true,
                last_run_at: None,
                last_deleted_count: 0,
                last_freed_bytes: 0,
                updated_at: now_utc_str(),
            }),
        }
    }

    pub async fn update_draft_cleanup_settings(
        &self,
        req: UpdateDraftCleanupSettingsRequest,
    ) -> TaskFlowResult<DraftCleanupSettings> {
        let statuses = validate_cleanup_statuses(&req.statuses)?;
        let status_strs: Vec<&str> = statuses.iter().map(DraftStatus::as_str).collect();
        let statuses_json = serde_json::to_string(&status_strs)
            .unwrap_or_else(|_| "[\"COMPLETED\",\"MERGED\",\"ARCHIVED\"]".into());

        let mut tx = self.begin_write().await?;
        let cur_row: Option<DraftCleanupSettingsRow> = sqlx::query_as(
            r#"
            SELECT enabled, statuses_json, retention_days, preserve_retained_fallback_attachments,
                   last_run_at, last_deleted_count, last_freed_bytes, updated_at
            FROM draft_cleanup_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let (cur_days, cur_preserve) = match cur_row {
            Some(r) => {
                let m = r.into_model()?;
                (m.retention_days, m.preserve_retained_fallback_attachments)
            }
            None => (30, true),
        };
        let retention_days = req.retention_days.unwrap_or(cur_days).min(3650) as i64;
        let preserve = req
            .preserve_retained_fallback_attachments
            .unwrap_or(cur_preserve);
        let now = now_utc_str();

        sqlx::query(
            r#"
            INSERT INTO draft_cleanup_settings (
                singleton_id, enabled, statuses_json, retention_days,
                preserve_retained_fallback_attachments, updated_at
            ) VALUES (1, ?, ?, ?, ?, ?)
            ON CONFLICT(singleton_id) DO UPDATE SET
                enabled = excluded.enabled,
                statuses_json = excluded.statuses_json,
                retention_days = excluded.retention_days,
                preserve_retained_fallback_attachments = excluded.preserve_retained_fallback_attachments,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(if req.enabled { 1 } else { 0 })
        .bind(&statuses_json)
        .bind(retention_days)
        .bind(if preserve { 1 } else { 0 })
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let saved: DraftCleanupSettingsRow = sqlx::query_as(
            r#"
            SELECT enabled, statuses_json, retention_days, preserve_retained_fallback_attachments,
                   last_run_at, last_deleted_count, last_freed_bytes, updated_at
            FROM draft_cleanup_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let out = saved.into_model()?;
        tx.commit().await.map_err(db_err)?;
        Ok(out)
    }

    pub async fn record_draft_cleanup_run(
        &self,
        deleted_count: u64,
        freed_bytes: u64,
    ) -> TaskFlowResult<DraftCleanupSettings> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        sqlx::query(
            r#"
            INSERT INTO draft_cleanup_settings (
                singleton_id, enabled, last_run_at, last_deleted_count, last_freed_bytes, updated_at
            ) VALUES (1, 0, ?, ?, ?, ?)
            ON CONFLICT(singleton_id) DO UPDATE SET
                last_run_at = excluded.last_run_at,
                last_deleted_count = excluded.last_deleted_count,
                last_freed_bytes = excluded.last_freed_bytes,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(&now)
        .bind(deleted_count as i64)
        .bind(freed_bytes as i64)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let saved: DraftCleanupSettingsRow = sqlx::query_as(
            r#"
            SELECT enabled, statuses_json, retention_days, preserve_retained_fallback_attachments,
                   last_run_at, last_deleted_count, last_freed_bytes, updated_at
            FROM draft_cleanup_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let out = saved.into_model()?;
        tx.commit().await.map_err(db_err)?;
        Ok(out)
    }

    pub async fn mark_draft_subsession_pending_reclaim(
        &self,
        draft_id: &str,
        expected_item_id: &str,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET subsession_reclaim_status = 'PENDING_MAIN_RECLAIM',
                updated_at = ?
            WHERE draft_id = ?
              AND status = 'DISPATCHED'
              AND dispatched_item_id = ?
              AND LOWER(TRIM(COALESCE(dispatched_session_key, ''))) LIKE 'draft-%'
              AND (subsession_reclaim_status IS NULL OR subsession_reclaim_status IN ('ACTIVE', 'RECLAIM_FAILED'))
            "#,
        )
            .bind(&now)
            .bind(draft_id)
            .bind(expected_item_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 1
            && let Some((Some(ws_id),)) = sqlx::query_as::<_, (Option<String>,)>(
                "SELECT dispatched_workspace_id FROM draft_entries WHERE draft_id = ?",
            )
            .bind(draft_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?
        {
            invalidate_workspace_harvest_audit_tx(&mut tx, &ws_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn mark_dispatched_drafts_pending_reclaim_by_session_key(
        &self,
        workspace_id: &str,
        session_key: &str,
    ) -> TaskFlowResult<Vec<String>> {
        let clean_sk = session_key.trim().to_ascii_lowercase();
        if !is_ephemeral_draft_session_key(&clean_sk) {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_write().await?;
        let rows: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT draft_id
            FROM draft_entries
            WHERE dispatched_workspace_id = ?
              AND status = 'DISPATCHED'
              AND LOWER(TRIM(COALESCE(dispatched_session_key, ''))) = ?
              AND (subsession_reclaim_status IS NULL OR subsession_reclaim_status IN ('ACTIVE', 'RECLAIM_FAILED'))
            "#,
        )
        .bind(workspace_id)
        .bind(&clean_sk)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let now = now_utc_str();
        let mut ids = Vec::with_capacity(rows.len());
        for (draft_id,) in rows {
            let res = sqlx::query(
                r#"
                UPDATE draft_entries
                SET subsession_reclaim_status = 'PENDING_MAIN_RECLAIM',
                    updated_at = ?
                WHERE draft_id = ?
                  AND status = 'DISPATCHED'
                  AND (subsession_reclaim_status IS NULL OR subsession_reclaim_status IN ('ACTIVE', 'RECLAIM_FAILED'))
                "#,
            )
            .bind(&now)
            .bind(&draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if res.rows_affected() == 1 {
                ids.push(draft_id);
            }
        }
        if !ids.is_empty() {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(ids)
    }

    pub async fn list_workspace_subsessions_for_reclaim(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<DraftEntryRow> = sqlx::query_as(&format!(
            "{DRAFT_ENTRY_SELECT} WHERE dispatched_workspace_id = ? AND status = 'DISPATCHED' AND subsession_reclaim_status = 'PENDING_MAIN_RECLAIM' AND LOWER(TRIM(COALESCE(dispatched_session_key, ''))) LIKE 'draft-%' ORDER BY updated_at ASC, draft_id ASC"
        ))
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<String> = rows.iter().map(|r| r.draft_id.clone()).collect();
        let mut att_map = fetch_attachments_map_conn(&mut tx, &ids).await?;
        let mut entries = Vec::with_capacity(rows.len());
        for r in rows {
            let atts = att_map.remove(&r.draft_id).unwrap_or_default();
            entries.push(r.into_model(atts)?);
        }
        enrich_draft_executions_conn(&mut tx, &mut entries).await?;
        Ok(entries)
    }

    pub async fn claim_pending_main_reclaim_drafts(
        &self,
        workspace_id: &str,
        draft_ids: Option<&[String]>,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let mut tx = self.begin_write().await?;
        let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
            "SELECT draft_id FROM draft_entries WHERE dispatched_workspace_id = ",
        );
        qb.push_bind(workspace_id);
        qb.push(" AND status = 'DISPATCHED' AND subsession_reclaim_status = 'PENDING_MAIN_RECLAIM' AND LOWER(TRIM(COALESCE(dispatched_session_key, ''))) LIKE 'draft-%'");
        if let Some(ids) = draft_ids {
            let clean_ids = normalize_string_list(ids.to_vec());
            if clean_ids.is_empty() {
                return Ok(Vec::new());
            }
            qb.push(" AND draft_id IN (");
            {
                let mut sep = qb.separated(", ");
                for id in clean_ids {
                    sep.push_bind(id);
                }
            }
            qb.push(")");
        }
        qb.push(" ORDER BY updated_at ASC, draft_id ASC");
        let candidate_rows: Vec<(String,)> = qb
            .build_query_as()
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;
        if candidate_rows.is_empty() {
            return Ok(Vec::new());
        }

        let now = now_utc_str();
        let mut claimed_ids = Vec::new();
        for (draft_id,) in candidate_rows {
            let res = sqlx::query(
                r#"
                UPDATE draft_entries
                SET subsession_reclaim_status = 'MAIN_RECLAIMING',
                    updated_at = ?
                WHERE draft_id = ?
                  AND dispatched_workspace_id = ?
                  AND status = 'DISPATCHED'
                  AND subsession_reclaim_status = 'PENDING_MAIN_RECLAIM'
                "#,
            )
            .bind(&now)
            .bind(&draft_id)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if res.rows_affected() == 1 {
                claimed_ids.push(draft_id);
            }
        }
        if claimed_ids.is_empty() {
            return Ok(Vec::new());
        }

        if !claimed_ids.is_empty() {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        let mut entries = Vec::with_capacity(claimed_ids.len());
        for did in &claimed_ids {
            entries.push(get_draft_conn(&mut tx, did).await?);
        }
        tx.commit().await.map_err(db_err)?;
        Ok(entries)
    }

    pub async fn set_drafts_main_review_item_id(
        &self,
        draft_ids: &[String],
        main_item_id: &str,
        main_review_turn_id: Option<&str>,
    ) -> TaskFlowResult<()> {
        if draft_ids.is_empty() {
            return Ok(());
        }
        let clean_turn_id = main_review_turn_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        for chunk in draft_ids.chunks(200) {
            let mut qb: QueryBuilder<'_, Sqlite> =
                QueryBuilder::new("UPDATE draft_entries SET main_review_item_id = ");
            qb.push_bind(main_item_id);
            qb.push(", main_review_turn_id = ");
            qb.push_bind(&clean_turn_id);
            qb.push(", updated_at = ");
            qb.push_bind(&now);
            qb.push(" WHERE subsession_reclaim_status = 'MAIN_RECLAIMING' AND draft_id IN (");
            {
                let mut sep = qb.separated(", ");
                for id in chunk {
                    sep.push_bind(id);
                }
            }
            qb.push(")");
            qb.build().execute(&mut *tx).await.map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn rollback_main_reclaim_to_pending(
        &self,
        draft_ids: &[String],
    ) -> TaskFlowResult<()> {
        if draft_ids.is_empty() {
            return Ok(());
        }
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let mut invalidated_ws: HashSet<String> = HashSet::new();
        for chunk in draft_ids.chunks(200) {
            let mut ws_qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
                "SELECT DISTINCT dispatched_workspace_id FROM draft_entries WHERE subsession_reclaim_status = 'MAIN_RECLAIMING' AND dispatched_workspace_id IS NOT NULL AND draft_id IN (",
            );
            {
                let mut sep = ws_qb.separated(", ");
                for id in chunk {
                    sep.push_bind(id);
                }
            }
            ws_qb.push(")");
            let ws_rows: Vec<(String,)> = ws_qb
                .build_query_as()
                .fetch_all(&mut *tx)
                .await
                .map_err(db_err)?;
            for (ws_id,) in ws_rows {
                invalidated_ws.insert(ws_id);
            }

            let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
                "UPDATE draft_entries SET subsession_reclaim_status = 'PENDING_MAIN_RECLAIM', main_review_item_id = NULL, main_review_turn_id = NULL, updated_at = ",
            );
            qb.push_bind(&now);
            qb.push(" WHERE subsession_reclaim_status = 'MAIN_RECLAIMING' AND draft_id IN (");
            {
                let mut sep = qb.separated(", ");
                for id in chunk {
                    sep.push_bind(id);
                }
            }
            qb.push(")");
            qb.build().execute(&mut *tx).await.map_err(db_err)?;
        }
        for ws_id in invalidated_ws {
            invalidate_workspace_harvest_audit_tx(&mut tx, &ws_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn recover_stale_main_reclaiming_drafts(
        &self,
        workspace_id: &str,
        stale_after_secs: i64,
    ) -> TaskFlowResult<u64> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let cutoff = (Utc::now() - chrono::Duration::seconds(stale_after_secs.max(1)))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET subsession_reclaim_status = 'PENDING_MAIN_RECLAIM',
                main_review_item_id = NULL,
                main_review_turn_id = NULL,
                updated_at = ?
            WHERE dispatched_workspace_id = ?
              AND status = 'DISPATCHED'
              AND subsession_reclaim_status = 'MAIN_RECLAIMING'
              AND updated_at <= ?
            "#,
        )
        .bind(&now)
        .bind(workspace_id)
        .bind(&cutoff)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn complete_main_subsession_reclaim(
        &self,
        workspace_id: &str,
        main_item_id: &str,
        expected_turn_id: Option<&str>,
        summary: Option<&str>,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let clean_turn_id = expected_turn_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let mut tx = self.begin_write().await?;
        let rows: Vec<(String,)> = if let Some(ref tid) = clean_turn_id {
            sqlx::query_as(
                r#"
                SELECT draft_id
                FROM draft_entries
                WHERE dispatched_workspace_id = ?
                  AND subsession_reclaim_status = 'MAIN_RECLAIMING'
                  AND main_review_item_id = ?
                  AND main_review_turn_id = ?
                ORDER BY updated_at ASC, draft_id ASC
                "#,
            )
            .bind(workspace_id)
            .bind(main_item_id)
            .bind(tid)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query_as(
                r#"
                SELECT draft_id
                FROM draft_entries
                WHERE dispatched_workspace_id = ?
                  AND subsession_reclaim_status = 'MAIN_RECLAIMING'
                  AND main_review_item_id = ?
                  AND main_review_turn_id IS NULL
                ORDER BY updated_at ASC, draft_id ASC
                "#,
            )
            .bind(workspace_id)
            .bind(main_item_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?
        };
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let now = now_utc_str();
        let clean_summary = summary
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_chars(s, 1500));
        let mut updated_ids = Vec::with_capacity(rows.len());
        for (draft_id,) in rows {
            let res = if let Some(ref tid) = clean_turn_id {
                sqlx::query(
                    r#"
                    UPDATE draft_entries
                    SET subsession_reclaim_status = 'RECLAIMED',
                        subsession_reclaimed_at = ?,
                        main_review_turn_id = NULL,
                        main_review_summary = ?,
                        last_review_status = COALESCE(NULLIF(TRIM(last_review_status), ''), 'MAIN_REVIEWED'),
                        last_review_note = COALESCE(NULLIF(TRIM(last_review_note), ''), ?),
                        last_reviewed_at = COALESCE(last_reviewed_at, ?),
                        updated_at = ?
                    WHERE draft_id = ?
                      AND dispatched_workspace_id = ?
                      AND subsession_reclaim_status = 'MAIN_RECLAIMING'
                      AND main_review_item_id = ?
                      AND main_review_turn_id = ?
                    "#,
                )
                .bind(&now)
                .bind(&clean_summary)
                .bind(&clean_summary)
                .bind(&now)
                .bind(&now)
                .bind(&draft_id)
                .bind(workspace_id)
                .bind(main_item_id)
                .bind(tid)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?
            } else {
                sqlx::query(
                    r#"
                    UPDATE draft_entries
                    SET subsession_reclaim_status = 'RECLAIMED',
                        subsession_reclaimed_at = ?,
                        main_review_turn_id = NULL,
                        main_review_summary = ?,
                        last_review_status = COALESCE(NULLIF(TRIM(last_review_status), ''), 'MAIN_REVIEWED'),
                        last_review_note = COALESCE(NULLIF(TRIM(last_review_note), ''), ?),
                        last_reviewed_at = COALESCE(last_reviewed_at, ?),
                        updated_at = ?
                    WHERE draft_id = ?
                      AND dispatched_workspace_id = ?
                      AND subsession_reclaim_status = 'MAIN_RECLAIMING'
                      AND main_review_item_id = ?
                      AND main_review_turn_id IS NULL
                    "#,
                )
                .bind(&now)
                .bind(&clean_summary)
                .bind(&clean_summary)
                .bind(&now)
                .bind(&now)
                .bind(&draft_id)
                .bind(workspace_id)
                .bind(main_item_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?
            };
            if res.rows_affected() == 1 {
                updated_ids.push(draft_id);
            }
        }
        if !updated_ids.is_empty() {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        let mut out = Vec::with_capacity(updated_ids.len());
        for did in &updated_ids {
            out.push(get_draft_conn(&mut tx, did).await?);
        }
        tx.commit().await.map_err(db_err)?;
        Ok(out)
    }

    pub async fn complete_main_subsession_reclaim_for_draft_ids(
        &self,
        workspace_id: &str,
        main_item_id: &str,
        draft_ids: &[String],
        summary: Option<&str>,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let clean_ids = normalize_string_list(draft_ids.to_vec());
        if clean_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let clean_summary = summary
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_chars(s, 1500));
        let mut updated_ids = Vec::with_capacity(clean_ids.len());
        for draft_id in clean_ids {
            let res = sqlx::query(
                r#"
                UPDATE draft_entries
                SET subsession_reclaim_status = 'RECLAIMED',
                    subsession_reclaimed_at = ?,
                    main_review_turn_id = NULL,
                    main_review_summary = ?,
                    last_review_status = COALESCE(NULLIF(TRIM(last_review_status), ''), 'MAIN_REVIEWED'),
                    last_review_note = COALESCE(NULLIF(TRIM(last_review_note), ''), ?),
                    last_reviewed_at = COALESCE(last_reviewed_at, ?),
                    updated_at = ?
                WHERE draft_id = ?
                  AND dispatched_workspace_id = ?
                  AND subsession_reclaim_status = 'MAIN_RECLAIMING'
                  AND main_review_item_id = ?
                "#,
            )
            .bind(&now)
            .bind(&clean_summary)
            .bind(&clean_summary)
            .bind(&now)
            .bind(&now)
            .bind(&draft_id)
            .bind(workspace_id)
            .bind(main_item_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if res.rows_affected() == 1 {
                updated_ids.push(draft_id);
            }
        }
        if updated_ids.is_empty() {
            return Ok(Vec::new());
        }
        invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        let mut out = Vec::with_capacity(updated_ids.len());
        for did in &updated_ids {
            out.push(get_draft_conn(&mut tx, did).await?);
        }
        tx.commit().await.map_err(db_err)?;
        Ok(out)
    }

    pub async fn fail_main_subsession_reclaim(
        &self,
        workspace_id: &str,
        main_item_id: &str,
        err_note: &str,
    ) -> TaskFlowResult<u64> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let clean_err = truncate_chars(err_note.trim(), 1000);
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET subsession_reclaim_status = 'RECLAIM_FAILED',
                main_review_turn_id = NULL,
                main_review_summary = ?,
                updated_at = ?
            WHERE dispatched_workspace_id = ?
              AND subsession_reclaim_status = 'MAIN_RECLAIMING'
              AND main_review_item_id = ?
            "#,
        )
        .bind(&clean_err)
        .bind(&now)
        .bind(workspace_id)
        .bind(main_item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn list_workspace_drafts_for_delivery_sync(
        &self,
        workspace_id: &str,
        draft_ids: Option<&[String]>,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let mut conn = self.begin_read().await?;
        let mut rows: Vec<DraftEntryRow> = if let Some(ids) = draft_ids {
            let clean_ids = normalize_string_list(ids.to_vec());
            if clean_ids.is_empty() {
                return Ok(Vec::new());
            }
            let mut collected = Vec::new();
            for chunk in clean_ids.chunks(200) {
                let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(format!(
                    "{DRAFT_ENTRY_SELECT} WHERE dispatched_workspace_id = "
                ));
                qb.push_bind(workspace_id);
                qb.push(" AND status IN ('DISPATCHED', 'COMPLETED') AND draft_id IN (");
                {
                    let mut sep = qb.separated(", ");
                    for id in chunk {
                        sep.push_bind(id);
                    }
                }
                qb.push(")");
                let mut batch: Vec<DraftEntryRow> = qb
                    .build_query_as()
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(db_err)?;
                collected.append(&mut batch);
            }
            collected.sort_by(|a, b| {
                a.updated_at
                    .cmp(&b.updated_at)
                    .then_with(|| a.draft_id.cmp(&b.draft_id))
            });
            collected
        } else {
            sqlx::query_as(&format!(
                "{DRAFT_ENTRY_SELECT} WHERE dispatched_workspace_id = ? AND status IN ('DISPATCHED', 'COMPLETED') ORDER BY updated_at ASC, draft_id ASC"
            ))
            .bind(workspace_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
        };
        let ids: Vec<String> = rows.iter().map(|r| r.draft_id.clone()).collect();
        let mut att_map = fetch_attachments_map_conn(&mut conn, &ids).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows.drain(..) {
            let att = att_map.remove(&row.draft_id).unwrap_or_default();
            out.push(row.into_model(att)?);
        }
        Ok(out)
    }

    pub async fn list_workspace_drafts_pending_delivery_md_flush(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let mut conn = self.begin_read().await?;
        let rows: Vec<DraftEntryRow> = sqlx::query_as(&format!(
            "{DRAFT_ENTRY_SELECT} WHERE dispatched_workspace_id = ? AND status IN ('DISPATCHED', 'COMPLETED') AND delivery_md_pending = 1 ORDER BY updated_at ASC, draft_id ASC"
        ))
        .bind(workspace_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<String> = rows.iter().map(|r| r.draft_id.clone()).collect();
        let mut att_map = fetch_attachments_map_conn(&mut conn, &ids).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let att = att_map.remove(&row.draft_id).unwrap_or_default();
            out.push(row.into_model(att)?);
        }
        Ok(out)
    }

    pub async fn record_drafts_delivery_state(
        &self,
        workspace_id: &str,
        draft_ids: &[String],
        commit_sha: Option<&str>,
        release_tag: Option<&str>,
        note: Option<&str>,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        self.record_drafts_delivery_state_ex(
            workspace_id,
            draft_ids,
            commit_sha,
            None,
            release_tag,
            note,
        )
        .await
    }

    pub async fn record_drafts_delivery_state_ex(
        &self,
        workspace_id: &str,
        draft_ids: &[String],
        commit_sha: Option<&str>,
        commit_shas: Option<&BTreeMap<String, String>>,
        release_tag: Option<&str>,
        note: Option<&str>,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        self.record_drafts_delivery_state_with_cas(
            workspace_id,
            draft_ids,
            commit_sha,
            commit_shas,
            release_tag,
            note,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_drafts_delivery_state_with_cas(
        &self,
        workspace_id: &str,
        draft_ids: &[String],
        commit_sha: Option<&str>,
        commit_shas: Option<&BTreeMap<String, String>>,
        release_tag: Option<&str>,
        note: Option<&str>,
        cas_guard: Option<&DeliveryStateCasGuard>,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let clean_sha = commit_sha.map(str::trim).filter(|s| !s.is_empty());
        let clean_shas_map: BTreeMap<String, String> = commit_shas
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| {
                        let k = k.trim();
                        let v = v.trim();
                        (!k.is_empty() && !v.is_empty()).then(|| (k.to_string(), v.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let clean_shas_json = (!clean_shas_map.is_empty())
            .then(|| serde_json::to_string(&clean_shas_map).ok())
            .flatten();
        let clean_tag = release_tag.map(str::trim).filter(|s| !s.is_empty());
        let clean_note = note
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_chars(s, 500));
        let clean_ids = normalize_string_list(draft_ids.to_vec());
        if clean_ids.is_empty()
            || (clean_sha.is_none() && clean_shas_json.is_none() && clean_tag.is_none())
        {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let mut updated = Vec::new();
        for draft_id in clean_ids {
            let merged_shas_json = if clean_shas_map.is_empty() {
                None
            } else {
                let existing_row: Option<(Option<String>,)> = sqlx::query_as(
                    "SELECT delivered_commits_json FROM draft_entries WHERE draft_id = ? AND dispatched_workspace_id = ? AND status IN ('DISPATCHED', 'COMPLETED')",
                )
                .bind(&draft_id)
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                let mut merged = existing_row
                    .and_then(|(raw,)| raw)
                    .and_then(|raw| serde_json::from_str::<BTreeMap<String, String>>(&raw).ok())
                    .unwrap_or_default();
                for (k, v) in &clean_shas_map {
                    merged.insert(k.clone(), v.clone());
                }
                serde_json::to_string(&merged).ok()
            };
            let mut qb: QueryBuilder<'_, Sqlite> =
                QueryBuilder::new("UPDATE draft_entries SET delivered_commit_sha = COALESCE(");
            qb.push_bind(clean_sha);
            qb.push(", delivered_commit_sha), delivered_commits_json = COALESCE(");
            qb.push_bind(&merged_shas_json);
            qb.push(", delivered_commits_json), delivered_release_tag = COALESCE(");
            qb.push_bind(clean_tag);
            qb.push(", delivered_release_tag), delivery_sync_note = COALESCE(");
            qb.push_bind(&clean_note);
            qb.push(", delivery_sync_note), delivery_md_pending = 1, updated_at = ");
            qb.push_bind(&now);
            qb.push(" WHERE draft_id = ");
            qb.push_bind(&draft_id);
            qb.push(" AND dispatched_workspace_id = ");
            qb.push_bind(workspace_id);
            if let Some(guard) = cas_guard {
                if guard.only_if_unbound {
                    qb.push(
                        " AND status = 'DISPATCHED' \
                          AND (delivered_commit_sha IS NULL OR TRIM(delivered_commit_sha) = '') \
                          AND (delivered_commits_json IS NULL OR TRIM(delivered_commits_json) IN ('', '{}')) \
                          AND (delivered_release_tag IS NULL OR TRIM(delivered_release_tag) = '')",
                    );
                } else {
                    qb.push(" AND status IN ('DISPATCHED', 'COMPLETED')");
                }
                if let Some(expected_item_id) = guard
                    .expected_item_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    qb.push(" AND dispatched_item_id = ");
                    qb.push_bind(expected_item_id);
                }
                if let Some(expected_followup) = guard.expected_followup_count {
                    qb.push(" AND followup_count = ");
                    qb.push_bind(i64::from(expected_followup));
                }
                if let Some(expected_reopen) = guard.expected_reopen_count {
                    qb.push(" AND reopen_count = ");
                    qb.push_bind(i64::from(expected_reopen));
                }
            } else {
                qb.push(" AND status IN ('DISPATCHED', 'COMPLETED')");
            }
            let res = qb.build().execute(&mut *tx).await.map_err(db_err)?;
            if res.rows_affected() == 1 {
                updated.push(get_draft_conn(&mut tx, &draft_id).await?);
            }
        }
        if !updated.is_empty() {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn clear_drafts_delivery_md_pending(
        &self,
        workspace_id: &str,
        draft_ids: &[String],
    ) -> TaskFlowResult<u64> {
        let clean_ids = normalize_string_list(draft_ids.to_vec());
        if clean_ids.is_empty() {
            return Ok(0);
        }
        let mut tx = self.begin_write().await?;
        let mut affected = 0u64;
        for chunk in clean_ids.chunks(200) {
            let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
                "UPDATE draft_entries SET delivery_md_pending = 0 WHERE dispatched_workspace_id = ",
            );
            qb.push_bind(workspace_id);
            qb.push(" AND delivery_md_pending = 1 AND draft_id IN (");
            {
                let mut sep = qb.separated(", ");
                for id in chunk {
                    sep.push_bind(id);
                }
            }
            qb.push(")");
            let res = qb.build().execute(&mut *tx).await.map_err(db_err)?;
            affected = affected.saturating_add(res.rows_affected());
        }
        if affected > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(affected)
    }

    pub async fn clear_drafts_delivery_md_pending_cas(
        &self,
        workspace_id: &str,
        targets: &[DeliveryMdClearTarget],
    ) -> TaskFlowResult<u64> {
        if targets.is_empty() {
            return Ok(0);
        }
        let mut tx = self.begin_write().await?;
        let mut affected = 0u64;
        for target in targets {
            let id = target.draft_id.trim();
            if id.is_empty() {
                continue;
            }
            let res = sqlx::query(
                r#"
                UPDATE draft_entries
                SET delivery_md_pending = 0
                WHERE dispatched_workspace_id = ?
                  AND draft_id = ?
                  AND delivery_md_pending = 1
                  AND delivered_commit_sha IS ?
                  AND delivered_release_tag IS ?
                  AND delivery_sync_note IS ?
                "#,
            )
            .bind(workspace_id)
            .bind(id)
            .bind(&target.delivered_commit_sha)
            .bind(&target.delivered_release_tag)
            .bind(&target.delivery_sync_note)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            affected = affected.saturating_add(res.rows_affected());
        }
        if affected > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(affected)
    }

    pub async fn clear_drafts_delivery_md_pending_cas_ex(
        &self,
        workspace_id: &str,
        targets: &[DeliveryMdClearTargetEx],
    ) -> TaskFlowResult<u64> {
        if targets.is_empty() {
            return Ok(0);
        }
        let mut tx = self.begin_write().await?;
        let mut affected = 0u64;
        for target in targets {
            let id = target.base.draft_id.trim();
            if id.is_empty() {
                continue;
            }
            let res = sqlx::query(
                r#"
                UPDATE draft_entries
                SET delivery_md_pending = 0
                WHERE dispatched_workspace_id = ?
                  AND draft_id = ?
                  AND delivery_md_pending = 1
                  AND delivered_commit_sha IS ?
                  AND delivered_commits_json IS ?
                  AND delivered_release_tag IS ?
                  AND delivery_sync_note IS ?
                "#,
            )
            .bind(workspace_id)
            .bind(id)
            .bind(&target.base.delivered_commit_sha)
            .bind(&target.delivered_commits_json)
            .bind(&target.base.delivered_release_tag)
            .bind(&target.base.delivery_sync_note)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            affected = affected.saturating_add(res.rows_affected());
        }
        if affected > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(affected)
    }

    pub async fn list_workspaces_with_pending_delivery_md_flush(
        &self,
    ) -> TaskFlowResult<Vec<String>> {
        let mut conn = self.begin_read().await?;
        let rows: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT DISTINCT d.dispatched_workspace_id
            FROM draft_entries d
            JOIN workspaces w ON w.workspace_id = d.dispatched_workspace_id
            WHERE d.status IN ('DISPATCHED', 'COMPLETED')
              AND d.delivery_md_pending = 1
              AND w.status NOT IN ('ACTIVE', 'AWAITING_INPUT', 'MIGRATING')
            ORDER BY d.dispatched_workspace_id ASC
            "#,
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    pub async fn mark_draft_subsession_destroyed(
        &self,
        draft_id: &str,
        expected_session_key: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let clean_expected = expected_session_key
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET subsession_reclaim_status = 'DESTROYED',
                subsession_destroyed_at = COALESCE(subsession_destroyed_at, ?),
                updated_at = ?
            WHERE draft_id = ?
              AND (? IS NULL OR LOWER(TRIM(COALESCE(dispatched_session_key, ''))) = ?)
            "#,
        )
        .bind(&now)
        .bind(&now)
        .bind(draft_id)
        .bind(&clean_expected)
        .bind(&clean_expected)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 1
            && let Some((Some(ws_id),)) = sqlx::query_as::<_, (Option<String>,)>(
                "SELECT dispatched_workspace_id FROM draft_entries WHERE draft_id = ?",
            )
            .bind(draft_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?
        {
            invalidate_workspace_harvest_audit_tx(&mut tx, &ws_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn mark_draft_subsession_destroyed_by_session_key(
        &self,
        workspace_id: &str,
        session_key: &str,
    ) -> TaskFlowResult<u64> {
        let clean_sk = session_key.trim().to_ascii_lowercase();
        if !is_ephemeral_draft_session_key(&clean_sk) {
            return Ok(0);
        }
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET subsession_reclaim_status = 'DESTROYED',
                subsession_destroyed_at = COALESCE(subsession_destroyed_at, ?),
                updated_at = ?
            WHERE dispatched_workspace_id = ?
              AND LOWER(TRIM(COALESCE(dispatched_session_key, ''))) = ?
              AND (subsession_reclaim_status IS NULL OR subsession_reclaim_status != 'DESTROYED')
            "#,
        )
        .bind(&now)
        .bind(&now)
        .bind(workspace_id)
        .bind(&clean_sk)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn list_drafts_needing_subsession_destroy(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<DraftEntryRow> = sqlx::query_as(&format!(
            "{DRAFT_ENTRY_SELECT} WHERE dispatched_workspace_id = ? AND LOWER(TRIM(COALESCE(dispatched_session_key, ''))) LIKE 'draft-%' AND ((status = 'DISPATCHED' AND subsession_reclaim_status = 'RECLAIMED') OR (status IN ('COMPLETED', 'ARCHIVED', 'MERGED', 'TRIAGED') AND (subsession_reclaim_status IS NULL OR subsession_reclaim_status != 'DESTROYED'))) ORDER BY updated_at ASC, draft_id ASC"
        ))
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<String> = rows.iter().map(|r| r.draft_id.clone()).collect();
        let mut att_map = fetch_attachments_map_conn(&mut tx, &ids).await?;
        let mut entries = Vec::with_capacity(rows.len());
        for r in rows {
            let atts = att_map.remove(&r.draft_id).unwrap_or_default();
            entries.push(r.into_model(atts)?);
        }
        enrich_draft_executions_conn(&mut tx, &mut entries).await?;
        Ok(entries)
    }

    pub async fn list_workspace_active_subsession_drafts(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<DraftEntry>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<DraftEntryRow> = sqlx::query_as(&format!(
            "{DRAFT_ENTRY_SELECT} WHERE dispatched_workspace_id = ? AND status = 'DISPATCHED' AND LOWER(TRIM(COALESCE(dispatched_session_key, ''))) LIKE 'draft-%' AND (subsession_reclaim_status IS NULL OR subsession_reclaim_status != 'DESTROYED') ORDER BY updated_at DESC, draft_id DESC"
        ))
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<String> = rows.iter().map(|r| r.draft_id.clone()).collect();
        let mut att_map = fetch_attachments_map_conn(&mut tx, &ids).await?;
        let mut entries = Vec::with_capacity(rows.len());
        for r in rows {
            let atts = att_map.remove(&r.draft_id).unwrap_or_default();
            entries.push(r.into_model(atts)?);
        }
        enrich_draft_executions_conn(&mut tx, &mut entries).await?;
        Ok(entries)
    }

    pub async fn list_workspaces_with_pending_subsession_work(
        &self,
    ) -> TaskFlowResult<Vec<String>> {
        let mut tx = self.begin_read().await?;
        let failed_cutoff = (Utc::now() - chrono::Duration::seconds(10))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();
        let rows: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT workspace_id FROM (
                SELECT dispatched_workspace_id AS workspace_id
                FROM draft_entries
                WHERE dispatched_workspace_id IS NOT NULL
                  AND TRIM(dispatched_workspace_id) != ''
                  AND LOWER(TRIM(COALESCE(dispatched_session_key, ''))) LIKE 'draft-%'
                  AND (
                        (
                            status = 'DISPATCHED'
                            AND subsession_reclaim_status IN ('PENDING_MAIN_RECLAIM', 'MAIN_RECLAIMING', 'RECLAIMED')
                        )
                        OR (
                            status IN ('COMPLETED', 'ARCHIVED', 'MERGED', 'TRIAGED')
                            AND (subsession_reclaim_status IS NULL OR subsession_reclaim_status != 'DESTROYED')
                        )
                      )
                UNION
                SELECT workspace_id
                FROM workspace_managed_subsessions
                WHERE status IN ('PENDING_MAIN_REVIEW', 'REVIEWING', 'ACCEPTED', 'CANCELLED')
                UNION
                SELECT m.workspace_id
                FROM workspace_managed_subsessions m
                JOIN task_items ti ON ti.item_id = m.item_id
                WHERE m.status IN ('PENDING', 'RUNNING', 'REWORK_REQUESTED')
                  AND (
                        ti.status IN ('COMPLETED', 'SKIPPED')
                        OR (ti.status = 'FAILED' AND m.updated_at <= ?)
                      )
            )
            ORDER BY workspace_id ASC
            "#,
        )
        .bind(&failed_cutoff)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(|(w,)| w).collect())
    }

    /// Scan for orphaned draft dispatches where a draft remains in `CAPTURED` or `TRIAGED` with
    /// `dispatched_item_id IS NULL` even though a workspace `WorkTask` / `TaskItem` has already
    /// been created (and possibly spawned/executed) for that draft.
    ///
    /// When `repair` is `true`, safely advances verified orphaned drafts into `DISPATCHED` in an
    /// atomic write transaction and marks any already-completed ephemeral `draft-*` sub-session
    /// items as `PENDING_MAIN_RECLAIM`.
    pub async fn audit_and_reconcile_orphaned_draft_dispatches(
        &self,
        repair: bool,
    ) -> TaskFlowResult<DraftDispatchConsistencyReport> {
        let mut rtx = self.begin_read().await?;
        let (checked_count, candidates) = scan_orphaned_draft_dispatches_conn(&mut rtx).await?;
        drop(rtx);

        if candidates.is_empty() {
            return Ok(DraftDispatchConsistencyReport {
                checked_undispatched_drafts: checked_count,
                anomalies_found: 0,
                anomalies_repaired: 0,
                anomalies: Vec::new(),
            });
        }

        if !repair {
            let anomalies: Vec<OrphanedDraftDispatchAnomaly> = candidates
                .into_iter()
                .map(|c| c.into_anomaly(false))
                .collect();
            return Ok(DraftDispatchConsistencyReport {
                checked_undispatched_drafts: checked_count,
                anomalies_found: anomalies.len() as u64,
                anomalies_repaired: 0,
                anomalies,
            });
        }

        let mut wtx = self.begin_write().await?;
        let (checked_write, verified_candidates) =
            scan_orphaned_draft_dispatches_conn(&mut wtx).await?;
        let mut repaired_count = 0u64;
        let mut anomalies = Vec::with_capacity(verified_candidates.len());
        let now = now_utc_str();

        for cand in verified_candidates {
            let mark_res = apply_mark_draft_dispatched_tx(
                &mut wtx,
                DraftDispatchRecord {
                    draft_id: cand.draft_id.clone(),
                    dispatched_mode: cand.inferred_mode,
                    workspace_id: cand.workspace_id.clone(),
                    task_id: Some(cand.task_id.clone()),
                    item_id: Some(cand.item_id.clone()),
                    session_key: cand.session_key.clone(),
                    commit_sha: None,
                    attachment_updates: Vec::new(),
                },
            )
            .await;

            match mark_res {
                Ok(_) => {
                    if cand.inferred_mode == DraftDispatchMode::WorkTask
                        && cand.item_status == TaskItemStatus::Completed
                        && cand
                            .session_key
                            .as_deref()
                            .is_some_and(is_ephemeral_draft_session_key)
                    {
                        let _ = sqlx::query(
                            r#"
                            UPDATE draft_entries
                            SET subsession_reclaim_status = 'PENDING_MAIN_RECLAIM',
                                updated_at = ?
                            WHERE draft_id = ?
                              AND status = 'DISPATCHED'
                              AND (subsession_reclaim_status IS NULL OR subsession_reclaim_status = 'ACTIVE')
                            "#,
                        )
                        .bind(&now)
                        .bind(&cand.draft_id)
                        .execute(&mut *wtx)
                        .await;
                    }
                    repaired_count += 1;
                    anomalies.push(cand.into_anomaly(true));
                }
                Err(err) => {
                    tracing::warn!(
                        draft_id = %cand.draft_id,
                        item_id = %cand.item_id,
                        error = %err,
                        "skipping orphaned draft dispatch repair due to concurrent modification"
                    );
                    anomalies.push(cand.into_anomaly(false));
                }
            }
        }

        wtx.commit().await.map_err(db_err)?;

        Ok(DraftDispatchConsistencyReport {
            checked_undispatched_drafts: checked_write,
            anomalies_found: anomalies.len() as u64,
            anomalies_repaired: repaired_count,
            anomalies,
        })
    }
}

async fn ensure_draft_dispatchable_tx(
    conn: &mut SqliteConnection,
    draft_id: &str,
) -> TaskFlowResult<()> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT status FROM draft_entries WHERE draft_id = ?")
            .bind(draft_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    let Some((status_raw,)) = row else {
        return Err(TaskFlowError::NotFound(format!(
            "draft '{draft_id}' not found"
        )));
    };
    let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
        TaskFlowError::Internal(format!(
            "invalid draft status '{status_raw}' on '{draft_id}'"
        ))
    })?;
    if matches!(
        status,
        DraftStatus::Dispatched | DraftStatus::Merged | DraftStatus::Completed
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' is already {}",
            status.as_str()
        )));
    }
    Ok(())
}

impl TaskFlowRepo {
    pub async fn backfill_draft_dispatched_data_sha_if_missing(
        &self,
        workspace_id: &str,
        item_id: &str,
        data_sha: &str,
    ) -> TaskFlowResult<u64> {
        let Some(clean_sha) = normalize_git_commit_sha_opt(Some(data_sha)) else {
            return Ok(0);
        };
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET dispatched_data_repo_head_sha = ?
            WHERE dispatched_workspace_id = ?
              AND dispatched_item_id = ?
              AND status = 'DISPATCHED'
              AND (dispatched_data_repo_head_sha IS NULL OR TRIM(dispatched_data_repo_head_sha) = '')
            "#,
        )
        .bind(&clean_sha)
        .bind(workspace_id)
        .bind(item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn sync_draft_dispatched_data_sha_on_first_start(
        &self,
        workspace_id: &str,
        item_id: &str,
        data_sha: &str,
    ) -> TaskFlowResult<u64> {
        let Some(clean_sha) = normalize_git_commit_sha_opt(Some(data_sha)) else {
            return Ok(0);
        };
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET dispatched_data_repo_head_sha = ?
            WHERE dispatched_workspace_id = ?
              AND dispatched_item_id = ?
              AND status = 'DISPATCHED'
              AND (
                (dispatched_data_repo_head_sha IS NULL OR TRIM(dispatched_data_repo_head_sha) = '')
                OR (
                  followup_count = 0
                  AND EXISTS (
                    SELECT 1 FROM task_items ti
                    WHERE ti.item_id = draft_entries.dispatched_item_id
                      AND ti.workspace_id = draft_entries.dispatched_workspace_id
                      AND ti.started_at IS NULL
                  )
                )
              )
            "#,
        )
        .bind(&clean_sha)
        .bind(workspace_id)
        .bind(item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn backfill_draft_dispatched_data_heads_if_missing(
        &self,
        workspace_id: &str,
        item_id: &str,
        primary_sha: Option<&str>,
        data_heads: &BTreeMap<String, String>,
    ) -> TaskFlowResult<u64> {
        let clean_map = normalize_data_repo_heads_map(data_heads);
        let clean_scalar = normalize_git_commit_sha_opt(primary_sha)
            .or_else(|| clean_map.values().next().cloned());
        let heads_json = (!clean_map.is_empty())
            .then(|| serde_json::to_string(&clean_map).ok())
            .flatten();
        if clean_scalar.is_none() && heads_json.is_none() {
            return Ok(0);
        }
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET dispatched_data_repo_head_sha = COALESCE(NULLIF(TRIM(dispatched_data_repo_head_sha), ''), ?),
                dispatched_data_repo_heads_json = COALESCE(NULLIF(TRIM(dispatched_data_repo_heads_json), ''), ?)
            WHERE dispatched_workspace_id = ?
              AND dispatched_item_id = ?
              AND status = 'DISPATCHED'
              AND (
                (dispatched_data_repo_head_sha IS NULL OR TRIM(dispatched_data_repo_head_sha) = '')
                OR (dispatched_data_repo_heads_json IS NULL OR TRIM(dispatched_data_repo_heads_json) = '')
              )
            "#,
        )
        .bind(&clean_scalar)
        .bind(&heads_json)
        .bind(workspace_id)
        .bind(item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn sync_draft_dispatched_data_heads_on_first_start(
        &self,
        workspace_id: &str,
        item_id: &str,
        primary_sha: Option<&str>,
        data_heads: &BTreeMap<String, String>,
    ) -> TaskFlowResult<u64> {
        let clean_map = normalize_data_repo_heads_map(data_heads);
        let clean_scalar = normalize_git_commit_sha_opt(primary_sha)
            .or_else(|| clean_map.values().next().cloned());
        let heads_json = (!clean_map.is_empty())
            .then(|| serde_json::to_string(&clean_map).ok())
            .flatten();
        if clean_scalar.is_none() && heads_json.is_none() {
            return Ok(0);
        }
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET dispatched_data_repo_head_sha = COALESCE(?, dispatched_data_repo_head_sha),
                dispatched_data_repo_heads_json = COALESCE(?, dispatched_data_repo_heads_json)
            WHERE dispatched_workspace_id = ?
              AND dispatched_item_id = ?
              AND status = 'DISPATCHED'
              AND (
                (dispatched_data_repo_head_sha IS NULL OR TRIM(dispatched_data_repo_head_sha) = '')
                OR (dispatched_data_repo_heads_json IS NULL OR TRIM(dispatched_data_repo_heads_json) = '')
                OR (
                  followup_count = 0
                  AND EXISTS (
                    SELECT 1 FROM task_items ti
                    WHERE ti.item_id = draft_entries.dispatched_item_id
                      AND ti.workspace_id = draft_entries.dispatched_workspace_id
                      AND ti.started_at IS NULL
                  )
                )
              )
            "#,
        )
        .bind(&clean_scalar)
        .bind(&heads_json)
        .bind(workspace_id)
        .bind(item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }
}

fn normalize_git_commit_sha_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| (7..=40).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(|s| s.to_ascii_lowercase())
}

fn normalize_data_repo_heads_map(raw: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    raw.iter()
        .filter_map(|(repo_id, sha)| {
            let rid = repo_id.trim();
            let clean = normalize_git_commit_sha_opt(Some(sha))?;
            (!rid.is_empty()).then(|| (rid.to_string(), clean))
        })
        .collect()
}

async fn apply_mark_draft_dispatched_tx(
    conn: &mut SqliteConnection,
    input: DraftDispatchRecord,
) -> TaskFlowResult<(DraftEntry, Vec<String>)> {
    ensure_draft_dispatchable_tx(conn, &input.draft_id).await?;

    let ws_row: Option<(Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT data_repo_head_sha, process_data_store_json, data_repos_state_json FROM workspaces WHERE workspace_id = ?",
    )
    .bind(&input.workspace_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let (mut dispatched_data_sha, dispatched_data_heads_json) =
        if let Some((scalar, pds_json, states_json)) = ws_row {
            let pds = pds_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<ProcessDataStoreConfig>(s).ok());
            let states: Vec<DataRepoRuntimeState> = states_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            let mut heads_map = BTreeMap::new();
            if let Some(cfg) = pds.as_ref().filter(|c| c.enabled && c.is_multi_repo()) {
                for r in cfg.effective_repos() {
                    if r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                        continue;
                    }
                    if let Some(st) = states
                        .iter()
                        .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id))
                        && let Some(clean) = normalize_git_commit_sha_opt(st.head_sha.as_deref())
                    {
                        heads_map.insert(r.repo_id.clone(), clean);
                    }
                }
            }
            let scalar_clean = normalize_git_commit_sha_opt(scalar.as_deref())
                .or_else(|| heads_map.values().next().cloned());
            let json = (!heads_map.is_empty())
                .then(|| serde_json::to_string(&heads_map).ok())
                .flatten();
            (scalar_clean, json)
        } else {
            (None, None)
        };
    let _ = &mut dispatched_data_sha;

    let now = now_utc_str();
    let initial_reclaim_status = input
        .session_key
        .as_deref()
        .filter(|sk| is_ephemeral_draft_session_key(sk))
        .map(|_| SubsessionReclaimStatus::Active.as_str().to_string());
    let upd_res = sqlx::query(
        r#"
        UPDATE draft_entries
        SET status = 'DISPATCHED',
            dispatched_mode = ?,
            dispatched_workspace_id = ?,
            dispatched_task_id = ?,
            dispatched_item_id = ?,
            dispatched_session_key = ?,
            dispatched_commit_sha = ?,
            dispatched_data_repo_head_sha = ?,
            dispatched_data_repo_heads_json = ?,
            dispatched_at = ?,
            completed_at = NULL,
            completed_by = NULL,
            resolution_summary = NULL,
            followup_count = 0,
            last_review_status = NULL,
            last_review_note = NULL,
            last_reviewed_at = NULL,
            subsession_reclaim_status = ?,
            subsession_reclaimed_at = NULL,
            subsession_destroyed_at = NULL,
            main_review_item_id = NULL,
            main_review_turn_id = NULL,
            main_review_summary = NULL,
            delivered_commit_sha = NULL,
            delivered_commits_json = NULL,
            delivered_release_tag = NULL,
            delivery_md_pending = 0,
            delivery_sync_note = NULL,
            updated_at = ?
        WHERE draft_id = ? AND status NOT IN ('DISPATCHED', 'MERGED', 'COMPLETED')
        "#,
    )
    .bind(input.dispatched_mode.as_str())
    .bind(&input.workspace_id)
    .bind(&input.task_id)
    .bind(&input.item_id)
    .bind(&input.session_key)
    .bind(&input.commit_sha)
    .bind(&dispatched_data_sha)
    .bind(&dispatched_data_heads_json)
    .bind(&now)
    .bind(&initial_reclaim_status)
    .bind(&now)
    .bind(&input.draft_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    if upd_res.rows_affected() != 1 {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{}' status changed concurrently during dispatch",
            input.draft_id
        )));
    }

    let mut cleanup_paths = Vec::new();
    for upd in input.attachment_updates {
        let row: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT storage_rel_path FROM draft_attachments WHERE draft_id = ? AND attachment_id = ?",
        )
        .bind(&input.draft_id)
        .bind(&upd.attachment_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        let Some((maybe_rel,)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "attachment '{}' missing on draft '{}' during handover",
                upd.attachment_id, input.draft_id
            )));
        };
        let clear_local = upd.handover_status == AttachmentHandoverStatus::HandedOver;
        if clear_local && let Some(rel) = maybe_rel {
            cleanup_paths.push(rel);
        }
        let att_res = sqlx::query(
            r#"
            UPDATE draft_attachments
            SET handover_status = ?,
                handover_workspace_id = ?,
                handover_rel_path = ?,
                handover_commit_sha = ?,
                storage_rel_path = CASE WHEN ? THEN NULL ELSE storage_rel_path END
            WHERE draft_id = ? AND attachment_id = ?
            "#,
        )
        .bind(upd.handover_status.as_str())
        .bind(&upd.handover_workspace_id)
        .bind(&upd.handover_rel_path)
        .bind(&upd.handover_commit_sha)
        .bind(clear_local)
        .bind(&input.draft_id)
        .bind(&upd.attachment_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if att_res.rows_affected() != 1 {
            return Err(TaskFlowError::NotFound(format!(
                "attachment '{}' on draft '{}' missing during handover update",
                upd.attachment_id, input.draft_id
            )));
        }
    }

    invalidate_workspace_harvest_audit_tx(conn, &input.workspace_id).await?;
    let draft = get_draft_conn(conn, &input.draft_id).await?;
    Ok((draft, cleanup_paths))
}

#[allow(clippy::too_many_arguments)]
async fn record_draft_followup_tx(
    conn: &mut SqliteConnection,
    draft_id: &str,
    expected_item_id: Option<&str>,
    task_id: &str,
    new_item_id: &str,
    new_session_key: &str,
    review_status: Option<&str>,
    review_note: Option<&str>,
) -> TaskFlowResult<DraftEntry> {
    let now = now_utc_str();
    let clean_note = review_note
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| truncate_chars(s, 1000));
    let clean_status = review_status.map(str::trim).filter(|s| !s.is_empty());
    let expected = expected_item_id.map(str::trim).filter(|s| !s.is_empty());
    let initial_reclaim_status = is_ephemeral_draft_session_key(new_session_key)
        .then(|| SubsessionReclaimStatus::Active.as_str().to_string());

    let res = if let Some(status_val) = clean_status {
        sqlx::query(
            r#"
            UPDATE draft_entries
            SET dispatched_task_id = ?,
                dispatched_item_id = ?,
                dispatched_session_key = ?,
                followup_count = followup_count + 1,
                last_review_status = ?,
                last_review_note = ?,
                last_reviewed_at = ?,
                subsession_reclaim_status = ?,
                subsession_reclaimed_at = NULL,
                subsession_destroyed_at = NULL,
                main_review_item_id = NULL,
                main_review_turn_id = NULL,
                main_review_summary = NULL,
                delivered_commit_sha = NULL,
                delivered_commits_json = NULL,
                delivered_release_tag = NULL,
                delivery_md_pending = 0,
                delivery_sync_note = NULL,
                updated_at = ?
            WHERE draft_id = ?
              AND status = 'DISPATCHED'
              AND (? IS NULL OR dispatched_item_id = ?)
            "#,
        )
        .bind(task_id)
        .bind(new_item_id)
        .bind(new_session_key)
        .bind(status_val)
        .bind(&clean_note)
        .bind(&now)
        .bind(&initial_reclaim_status)
        .bind(&now)
        .bind(draft_id)
        .bind(expected)
        .bind(expected)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
    } else {
        sqlx::query(
            r#"
            UPDATE draft_entries
            SET dispatched_task_id = ?,
                dispatched_item_id = ?,
                dispatched_session_key = ?,
                followup_count = followup_count + 1,
                subsession_reclaim_status = ?,
                subsession_reclaimed_at = NULL,
                subsession_destroyed_at = NULL,
                main_review_item_id = NULL,
                main_review_turn_id = NULL,
                main_review_summary = NULL,
                delivered_commit_sha = NULL,
                delivered_commits_json = NULL,
                delivered_release_tag = NULL,
                delivery_md_pending = 0,
                delivery_sync_note = NULL,
                updated_at = ?
            WHERE draft_id = ?
              AND status = 'DISPATCHED'
              AND (? IS NULL OR dispatched_item_id = ?)
            "#,
        )
        .bind(task_id)
        .bind(new_item_id)
        .bind(new_session_key)
        .bind(&initial_reclaim_status)
        .bind(&now)
        .bind(draft_id)
        .bind(expected)
        .bind(expected)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
    };
    if res.rows_affected() == 0 {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' changed status or linked item concurrently during follow-up"
        )));
    }
    let draft = get_draft_conn(conn, draft_id).await?;
    if let Some(ref ws_id) = draft.dispatched_workspace_id {
        invalidate_workspace_harvest_audit_tx(conn, ws_id).await?;
    }
    Ok(draft)
}

pub(crate) async fn invalidate_workspace_harvest_audit_tx(
    conn: &mut SqliteConnection,
    workspace_id: &str,
) -> TaskFlowResult<()> {
    let trimmed = workspace_id.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    sqlx::query(
        r#"
        UPDATE workspaces
        SET last_harvest_audit_json = NULL,
            last_harvest_audited_at = NULL
        WHERE workspace_id = ?
        "#,
    )
    .bind(trimmed)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

#[derive(FromRow)]
struct UndispatchedDraftAuditRow {
    draft_id: String,
    status: String,
    dispatch_history_json: String,
    reopen_count: i64,
    created_at: String,
    updated_at: String,
}

#[derive(FromRow)]
struct CandidateOrphanItemRow {
    item_id: String,
    task_id: String,
    workspace_id: String,
    item_status: String,
    driver_config_json: Option<String>,
    exec_command: String,
    item_updated_at: String,
    task_name: String,
    task_params_json: String,
}

struct OrphanedDraftDispatchCandidate {
    draft_id: String,
    draft_status: DraftStatus,
    workspace_id: String,
    task_id: String,
    item_id: String,
    item_status: TaskItemStatus,
    session_key: Option<String>,
    inferred_mode: DraftDispatchMode,
    reason: String,
}

impl OrphanedDraftDispatchCandidate {
    fn into_anomaly(self, repaired: bool) -> OrphanedDraftDispatchAnomaly {
        OrphanedDraftDispatchAnomaly {
            draft_id: self.draft_id,
            draft_status: self.draft_status,
            workspace_id: self.workspace_id,
            task_id: self.task_id,
            item_id: self.item_id,
            item_status: self.item_status,
            session_key: self.session_key,
            inferred_mode: self.inferred_mode,
            reason: self.reason,
            repaired,
        }
    }
}

fn item_status_priority_rank(status: TaskItemStatus) -> u8 {
    match status {
        TaskItemStatus::Running | TaskItemStatus::AwaitingInput => 6,
        TaskItemStatus::SessionIdle => 5,
        TaskItemStatus::Completed => 4,
        TaskItemStatus::Ready => 3,
        TaskItemStatus::Pending => 2,
        TaskItemStatus::Paused | TaskItemStatus::Failed => 1,
        TaskItemStatus::Skipped => 0,
    }
}

fn contains_draft_dispatch_marker(text: &str, draft_id: &str) -> bool {
    let marker = format!("【来自 L0 临时草案 {draft_id} 的正式分派】");
    text.contains(&marker)
}

async fn scan_orphaned_draft_dispatches_conn(
    conn: &mut SqliteConnection,
) -> TaskFlowResult<(u64, Vec<OrphanedDraftDispatchCandidate>)> {
    let drafts: Vec<UndispatchedDraftAuditRow> = sqlx::query_as(
        r#"
        SELECT draft_id, status, dispatch_history_json, reopen_count, created_at, updated_at
        FROM draft_entries
        WHERE status IN ('CAPTURED', 'TRIAGED')
          AND (dispatched_item_id IS NULL OR TRIM(dispatched_item_id) = '')
        ORDER BY updated_at DESC, draft_id DESC
        "#,
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let checked_count = drafts.len() as u64;
    if drafts.is_empty() {
        return Ok((0, Vec::new()));
    }
    let min_created_at = drafts
        .iter()
        .filter_map(|d| parse_utc(&d.created_at))
        .min()
        .map(|dt| {
            (dt - chrono::Duration::minutes(5))
                .format("%Y-%m-%dT%H:%M:%SZ")
                .to_string()
        })
        .unwrap_or_else(|| {
            drafts
                .iter()
                .map(|d| d.created_at.as_str())
                .min()
                .unwrap_or("")
                .replace(' ', "T")
        });

    let items: Vec<CandidateOrphanItemRow> = sqlx::query_as(
        r#"
        SELECT i.item_id, i.task_id, i.workspace_id, i.status AS item_status,
               i.driver_config_json, i.exec_command, i.updated_at AS item_updated_at,
               t.name AS task_name, t.task_params_json
        FROM task_items i
        JOIN work_tasks t ON t.task_id = i.task_id
        WHERE i.status != 'SKIPPED'
          AND REPLACE(i.updated_at, ' ', 'T') >= ?
          AND NOT EXISTS (
              SELECT 1 FROM draft_entries d2
              WHERE d2.dispatched_item_id = i.item_id
                AND d2.status = 'DISPATCHED'
          )
          AND (
              t.task_params_json LIKE '%source_draft_id%'
              OR i.driver_config_json LIKE '%来自 L0 临时草案%'
              OR i.exec_command LIKE '%来自 L0 临时草案%'
          )
        ORDER BY i.updated_at DESC, i.item_id DESC
        "#,
    )
    .bind(min_created_at)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    if items.is_empty() {
        return Ok((checked_count, Vec::new()));
    }

    struct ParsedItem<'a> {
        row: &'a CandidateOrphanItemRow,
        status: TaskItemStatus,
        source_draft_id: Option<String>,
        acp_cfg: Option<AcpDriverConfig>,
    }

    let parsed_items: Vec<ParsedItem<'_>> = items
        .iter()
        .filter_map(|row| {
            let status = TaskItemStatus::parse(&row.item_status)?;
            let source_draft_id = serde_json::from_str::<Value>(&row.task_params_json)
                .ok()
                .and_then(|v| {
                    v.get("source_draft_id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                });
            let acp_cfg = row
                .driver_config_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<AcpDriverConfig>(s).ok());
            Some(ParsedItem {
                row,
                status,
                source_draft_id,
                acp_cfg,
            })
        })
        .collect();

    let mut out = Vec::new();
    for d in drafts {
        let Some(draft_status) = DraftStatus::parse(&d.status) else {
            continue;
        };
        let history_items: HashSet<String> =
            serde_json::from_str::<Vec<DraftDispatchAudit>>(&d.dispatch_history_json)
                .unwrap_or_default()
                .into_iter()
                .filter_map(|h| h.from_item_id)
                .collect();

        let mut best_match: Option<(u8, &str, &ParsedItem<'_>, &'static str)> = None;
        for cand in &parsed_items {
            if history_items.contains(&cand.row.item_id) {
                continue;
            }
            if d.reopen_count > 0
                && !matches!(
                    cand.status,
                    TaskItemStatus::Running | TaskItemStatus::AwaitingInput
                )
                && cand.row.item_updated_at.as_str() < d.updated_at.as_str()
            {
                continue;
            }

            let matched_by_prompt = cand
                .acp_cfg
                .as_ref()
                .is_some_and(|cfg| contains_draft_dispatch_marker(&cfg.prompt, &d.draft_id))
                || contains_draft_dispatch_marker(&cand.row.exec_command, &d.draft_id);
            let matched_by_task_param =
                cand.source_draft_id.as_deref() == Some(d.draft_id.as_str());
            if !matched_by_prompt && !matched_by_task_param {
                continue;
            }

            let reason = if matched_by_prompt && matched_by_task_param {
                "matched task_params.source_draft_id and item dispatch prompt marker"
            } else if matched_by_prompt {
                "matched item dispatch prompt marker"
            } else {
                "matched work_tasks.task_params.source_draft_id"
            };
            let rank = item_status_priority_rank(cand.status);
            let replace = match best_match {
                None => true,
                Some((cur_rank, cur_ts, _, _)) => {
                    rank > cur_rank
                        || (rank == cur_rank && cand.row.item_updated_at.as_str() > cur_ts)
                }
            };
            if replace {
                best_match = Some((rank, cand.row.item_updated_at.as_str(), cand, reason));
            }
        }

        if let Some((_, _, cand, reason)) = best_match {
            let is_multi_turn_session = cand
                .acp_cfg
                .as_ref()
                .is_some_and(|cfg| cfg.session_mode == SessionMode::MultiTurn)
                || cand.row.task_name == "ACP 常会话任务";
            let inferred_mode = if is_multi_turn_session {
                DraftDispatchMode::AcpTurn
            } else {
                DraftDispatchMode::WorkTask
            };
            let session_key = cand
                .acp_cfg
                .as_ref()
                .and_then(|cfg| cfg.session_key.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            out.push(OrphanedDraftDispatchCandidate {
                draft_id: d.draft_id,
                draft_status,
                workspace_id: cand.row.workspace_id.clone(),
                task_id: cand.row.task_id.clone(),
                item_id: cand.row.item_id.clone(),
                item_status: cand.status,
                session_key,
                inferred_mode,
                reason: reason.to_string(),
            });
        }
    }

    Ok((checked_count, out))
}

struct DraftCleanupPlan {
    selected_ids: Vec<String>,
    by_status: DraftCleanupStatusBreakdown,
    skipped_non_terminal_count: u64,
    skipped_protected_attachment_count: u64,
    local_attachments_count: u64,
    estimated_freed_bytes: u64,
    sample_entries: Vec<DraftCleanupSample>,
    physical_paths_to_delete: Vec<String>,
}

fn validate_cleanup_statuses(statuses: &[DraftStatus]) -> TaskFlowResult<Vec<DraftStatus>> {
    if statuses.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "cleanup requires at least one terminal status (COMPLETED, MERGED, ARCHIVED)".into(),
        ));
    }
    let mut out = Vec::new();
    for s in statuses {
        if !s.is_terminal() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "cleanup only supports terminal statuses (COMPLETED, MERGED, ARCHIVED); got {}",
                s.as_str()
            )));
        }
        if !out.contains(s) {
            out.push(*s);
        }
    }
    Ok(out)
}

async fn plan_cleanup_candidates_conn(
    conn: &mut SqliteConnection,
    req: &DraftCleanupRequest,
) -> TaskFlowResult<DraftCleanupPlan> {
    let allowed_statuses = validate_cleanup_statuses(&req.statuses)?;
    let preserve_retained = req.preserve_retained_fallback_attachments.unwrap_or(true);
    let cutoff: Option<String> = req.older_than_days.filter(|d| *d > 0).map(|days| {
        (Utc::now() - chrono::Duration::days(days as i64))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    });

    let mut skipped_non_terminal_count = 0u64;
    let raw_rows: Vec<CleanupCandidateRow> = if let Some(ref ids_raw) = req.draft_ids {
        let ids = normalize_string_list(ids_raw.clone());
        if ids.is_empty() {
            Vec::new()
        } else {
            let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
                "SELECT draft_id, status, title, domain, completed_at, updated_at FROM draft_entries WHERE draft_id IN (",
            );
            {
                let mut sep = qb.separated(", ");
                for id in &ids {
                    sep.push_bind(id);
                }
            }
            qb.push(") ORDER BY COALESCE(completed_at, updated_at) ASC, draft_id ASC");
            qb.build_query_as()
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?
        }
    } else {
        let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
            "SELECT draft_id, status, title, domain, completed_at, updated_at FROM draft_entries WHERE status IN (",
        );
        {
            let mut sep = qb.separated(", ");
            for st in &allowed_statuses {
                sep.push_bind(st.as_str());
            }
        }
        qb.push(") ORDER BY COALESCE(completed_at, updated_at) ASC, draft_id ASC");
        qb.build_query_as()
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
    };

    struct FilteredRow {
        draft_id: String,
        status: DraftStatus,
        title: Option<String>,
        domain: Option<DraftDomain>,
        terminal_at: String,
    }

    let mut filtered = Vec::new();
    for r in raw_rows {
        let Some(status) = DraftStatus::parse(&r.status) else {
            continue;
        };
        if !status.is_terminal() {
            skipped_non_terminal_count += 1;
            continue;
        }
        if !allowed_statuses.contains(&status) {
            continue;
        }
        let domain = r.domain.as_deref().and_then(DraftDomain::parse);
        if let Some(wanted_dom) = req.domain
            && domain != Some(wanted_dom)
        {
            continue;
        }
        let terminal_at = r
            .completed_at
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&r.updated_at)
            .to_string();
        if let Some(ref cutoff_ts) = cutoff
            && terminal_at.as_str() > cutoff_ts.as_str()
        {
            continue;
        }
        filtered.push(FilteredRow {
            draft_id: r.draft_id,
            status,
            title: r.title,
            domain,
            terminal_at,
        });
    }

    let mut att_by_draft: HashMap<String, Vec<(String, i64, Option<String>)>> = HashMap::new();
    if !filtered.is_empty() {
        for chunk in filtered.chunks(200) {
            let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
                "SELECT draft_id, handover_status, size_bytes, storage_rel_path FROM draft_attachments WHERE draft_id IN (",
            );
            {
                let mut sep = qb.separated(", ");
                for r in chunk {
                    sep.push_bind(&r.draft_id);
                }
            }
            qb.push(")");
            let rows: Vec<(String, String, i64, Option<String>)> = qb
                .build_query_as()
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?;
            for (did, h_status, size_bytes, rel_path) in rows {
                att_by_draft
                    .entry(did)
                    .or_default()
                    .push((h_status, size_bytes, rel_path));
            }
        }
    }

    let mut selected_ids = Vec::new();
    let mut by_status = DraftCleanupStatusBreakdown::default();
    let mut skipped_protected_attachment_count = 0u64;
    let mut local_attachments_count = 0u64;
    let mut estimated_freed_bytes = 0u64;
    let mut sample_entries = Vec::new();
    let mut physical_paths_to_delete = Vec::new();

    for r in filtered {
        let atts = att_by_draft.remove(&r.draft_id).unwrap_or_default();
        let has_retained_fallback = atts
            .iter()
            .any(|(h, _, _)| h.eq_ignore_ascii_case("RETAINED_FALLBACK"));
        if preserve_retained && has_retained_fallback {
            skipped_protected_attachment_count += 1;
            continue;
        }

        let mut draft_local_count = 0u64;
        let mut draft_local_bytes = 0u64;
        for (h_status, size_bytes, rel_path) in atts {
            if !h_status.eq_ignore_ascii_case("HANDED_OVER") {
                draft_local_count += 1;
                draft_local_bytes = draft_local_bytes.saturating_add(size_bytes.max(0) as u64);
                if let Some(p) = rel_path
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                {
                    physical_paths_to_delete.push(p);
                }
            }
        }

        match r.status {
            DraftStatus::Completed => by_status.completed += 1,
            DraftStatus::Merged => by_status.merged += 1,
            DraftStatus::Archived => by_status.archived += 1,
            _ => {}
        }
        local_attachments_count += draft_local_count;
        estimated_freed_bytes = estimated_freed_bytes.saturating_add(draft_local_bytes);

        if sample_entries.len() < 20 {
            sample_entries.push(DraftCleanupSample {
                draft_id: r.draft_id.clone(),
                status: r.status,
                title: r.title,
                domain: r.domain,
                terminal_at: r.terminal_at,
                local_attachments_count: draft_local_count,
                local_attachments_bytes: draft_local_bytes,
            });
        }
        selected_ids.push(r.draft_id);
    }

    Ok(DraftCleanupPlan {
        selected_ids,
        by_status,
        skipped_non_terminal_count,
        skipped_protected_attachment_count,
        local_attachments_count,
        estimated_freed_bytes,
        sample_entries,
        physical_paths_to_delete,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use taskflow_proto::{
        CreateWorkspaceRequest, ExecutionDriverMode, GitRepoSource, InteractionTimeoutPolicy,
        WorkspaceRetentionPolicy,
    };

    #[tokio::test]
    async fn audit_orphaned_draft_dispatches_handles_space_separated_sqlite_timestamps() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("WS-ORPHAN-TS".into()),
                    name: "Orphan TS".into(),
                    owner_group: "default".into(),
                    common_goal: "test".into(),
                    retention_policy: WorkspaceRetentionPolicy::default(),
                    git_source: GitRepoSource::default(),
                    default_input_timeout: InteractionTimeoutPolicy::default(),
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P2,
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
                Some("work-orphan-ts"),
            )
            .await
            .unwrap();

        let d_space_orphan = repo
            .create_draft(CreateDraftRecord {
                draft_id: Some("DRF-ORPHAN-SPACE-TS".into()),
                raw_content: "space timestamp orphan".into(),
                source: DraftSource::WebQuick,
                source_token_id: None,
                external_ref: None,
                title: Some("Space TS Orphan".into()),
                domain: Some(DraftDomain::Work),
                kind: Some(DraftKind::Todo),
                tags: vec![],
                priority: Some(TaskPriority::P2),
                initial_locked_fields: None,
                ..Default::default()
            })
            .await
            .unwrap();
        let wt_space = repo
            .create_work_task(
                &ws.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: None,
                    name: "Space TS Task".into(),
                    goal_description: "test".into(),
                    priority: TaskPriority::P2,
                    task_params: json!({ "source_draft_id": d_space_orphan.draft_id }),
                },
            )
            .await
            .unwrap();
        let it_space = repo
            .create_task_item(
                &ws.workspace_id,
                &wt_space.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: None,
                    name: "Space TS Item".into(),
                    depends_on: vec![],
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({
                        "agent_profile": "agy",
                        "session_key": "draft-spacets",
                        "session_mode": "SINGLE_TURN",
                        "prompt": format!("【来自 L0 临时草案 {} 的正式分派】", d_space_orphan.draft_id),
                    })),
                    exec_command: String::new(),
                    quiesce_hook_cmd: None,
                    env_overrides: Default::default(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();

        let space_item_ts = d_space_orphan
            .created_at
            .replace('T', " ")
            .trim_end_matches('Z')
            .to_string();
        sqlx::query("UPDATE task_items SET updated_at = ? WHERE item_id = ?")
            .bind(&space_item_ts)
            .bind(&it_space.item_id)
            .execute(&repo.pool)
            .await
            .unwrap();

        let repaired = repo
            .audit_and_reconcile_orphaned_draft_dispatches(true)
            .await
            .unwrap();
        assert_eq!(repaired.anomalies_found, 1);
        assert_eq!(repaired.anomalies_repaired, 1);
        assert_eq!(
            repo.get_draft(&d_space_orphan.draft_id)
                .await
                .unwrap()
                .status,
            DraftStatus::Dispatched
        );
    }

    #[tokio::test]
    async fn v222_handoff_draft_storage_origin_filter_quota_depth_and_toggle() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let make_ws = |id: &str, name: &str| CreateWorkspaceRequest {
            workspace_id: Some(id.into()),
            name: name.into(),
            owner_group: "default".into(),
            common_goal: "test".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: InteractionTimeoutPolicy::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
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
        };
        let (ws_a, _) = repo
            .create_workspace(make_ws("WS-V222-A", "Alpha"), Some("v222-a"))
            .await
            .unwrap();
        let (ws_b, _) = repo
            .create_workspace(make_ws("WS-V222-B", "Beta"), Some("v222-b"))
            .await
            .unwrap();

        let cfg0 = repo.get_draft_triage_settings().await.unwrap();
        assert!(cfg0.auto_handoff_drafts_enabled);
        let cfg1 = repo
            .update_draft_triage_settings(taskflow_proto::UpdateDraftTriageSettingsRequest {
                mode: cfg0.mode,
                auto_handoff_drafts_enabled: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!cfg1.auto_handoff_drafts_enabled);
        let cfg2 = repo
            .update_draft_triage_settings(taskflow_proto::UpdateDraftTriageSettingsRequest {
                mode: cfg0.mode,
                auto_handoff_drafts_enabled: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(cfg2.auto_handoff_drafts_enabled);

        let origin = taskflow_proto::DraftOriginMetadata {
            origin_workspace_id: ws_a.workspace_id.clone(),
            origin_workspace_name: Some(ws_a.name.clone()),
            origin_task_id: Some("TSK-SRC".into()),
            origin_item_id: Some("ITM-SRC".into()),
            origin_session_key: Some("main".into()),
            origin_turn_index: Some(4),
            reason_outside_workspace: "Owned by Beta".into(),
            target_workspace_hint: Some(ws_b.workspace_id.clone()),
            handoff_depth: 1,
            source_channel: Some("TURN_HARVEST".into()),
        };
        let handoff = repo
            .create_draft(CreateDraftRecord {
                draft_id: Some("DRF-V222-HANDOFF".into()),
                raw_content: "handoff body".into(),
                source: DraftSource::WorkspaceHandoff,
                source_token_id: Some(format!("ws-handoff:{}", ws_a.workspace_id)),
                external_ref: Some("ref-1".into()),
                title: Some("Beta follow-up".into()),
                domain: Some(DraftDomain::Work),
                kind: Some(DraftKind::Issue),
                tags: vec!["handoff".into()],
                priority: Some(TaskPriority::P2),
                origin: Some(origin.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        let _normal = repo
            .create_draft(CreateDraftRecord {
                draft_id: Some("DRF-V222-NORMAL".into()),
                raw_content: "normal draft".into(),
                source: DraftSource::WebQuick,
                title: Some("Normal".into()),
                domain: Some(DraftDomain::Work),
                kind: Some(DraftKind::Note),
                priority: Some(TaskPriority::P2),
                ..Default::default()
            })
            .await
            .unwrap();

        let fetched = repo.get_draft(&handoff.draft_id).await.unwrap();
        assert_eq!(fetched.source, DraftSource::WorkspaceHandoff);
        assert_eq!(fetched.origin, Some(origin));

        let list_a = repo
            .list_drafts(&DraftListQuery {
                status: Some("ALL".into()),
                origin_workspace_id: Some(ws_a.workspace_id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(list_a.entries.len(), 1);
        assert_eq!(list_a.entries[0].draft_id, handoff.draft_id);

        let list_b = repo
            .list_drafts(&DraftListQuery {
                status: Some("ALL".into()),
                origin_workspace_id: Some(ws_b.workspace_id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(list_b.entries.is_empty());

        let since_24h = (chrono::Utc::now() - chrono::Duration::hours(24))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        assert_eq!(
            repo.count_workspace_handoff_drafts_since(&ws_a.workspace_id, &since_24h)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            repo.count_workspace_handoff_drafts_since(&ws_b.workspace_id, &since_24h)
                .await
                .unwrap(),
            0
        );

        let ordinary_task = repo
            .create_work_task(
                &ws_b.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: None,
                    name: "Ordinary".into(),
                    goal_description: "test".into(),
                    priority: TaskPriority::P2,
                    task_params: json!({}),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            repo.resolve_task_handoff_depth(
                &ws_b.workspace_id,
                Some(&ordinary_task.task_id),
                None,
            )
            .await
            .unwrap(),
            0
        );

        let dispatched_task = repo
            .create_work_task(
                &ws_b.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: None,
                    name: "Dispatched Handoff".into(),
                    goal_description: "test".into(),
                    priority: TaskPriority::P2,
                    task_params: json!({ "source_draft_id": handoff.draft_id }),
                },
            )
            .await
            .unwrap();
        repo.mark_draft_dispatched(DraftDispatchRecord {
            draft_id: handoff.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws_b.workspace_id.clone(),
            task_id: Some(dispatched_task.task_id.clone()),
            item_id: None,
            session_key: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
        assert_eq!(
            repo.resolve_task_handoff_depth(
                &ws_b.workspace_id,
                Some(&dispatched_task.task_id),
                None,
            )
            .await
            .unwrap(),
            1
        );

        // [F-02] depth=2 ACP_TURN draft blocks while DISPATCHED and clears after complete_draft.
        let main_task = repo
            .create_work_task(
                &ws_b.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: None,
                    name: "ACP 常会话任务".into(),
                    goal_description: "persistent main".into(),
                    priority: TaskPriority::P2,
                    task_params: json!({}),
                },
            )
            .await
            .unwrap();
        let main_item = repo
            .create_task_item(
                &ws_b.workspace_id,
                &main_task.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "Main ACP".into(),
                    exec_type: "ACP_AGENT".into(),
                    driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({
                        "session_key": "main",
                        "session_mode": "MULTI_TURN",
                    })),
                    exec_command: "run acp turn".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: Default::default(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let d2 = repo
            .create_draft(CreateDraftRecord {
                draft_id: Some("DRF-V222-DEPTH2-ACP".into()),
                raw_content: "depth 2 acp turn".into(),
                source: DraftSource::WorkspaceHandoff,
                source_token_id: Some(format!("ws-handoff:{}", ws_a.workspace_id)),
                external_ref: Some("ref-d2-acp".into()),
                title: Some("Depth 2 ACP".into()),
                domain: Some(DraftDomain::Work),
                kind: Some(DraftKind::Issue),
                tags: vec!["handoff".into()],
                priority: Some(TaskPriority::P2),
                origin: Some(taskflow_proto::DraftOriginMetadata {
                    origin_workspace_id: ws_a.workspace_id.clone(),
                    reason_outside_workspace: "Owned by Beta".into(),
                    handoff_depth: 2,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        repo.mark_draft_dispatched(DraftDispatchRecord {
            draft_id: d2.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::AcpTurn,
            workspace_id: ws_b.workspace_id.clone(),
            task_id: Some(main_task.task_id.clone()),
            item_id: Some(main_item.item_id.clone()),
            session_key: Some("main".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
        assert_eq!(
            repo.resolve_task_handoff_depth(
                &ws_b.workspace_id,
                Some(&main_task.task_id),
                Some(&main_item.item_id),
            )
            .await
            .unwrap(),
            2
        );
        repo.complete_draft(&d2.draft_id, Some("verified".into()), "MANUAL")
            .await
            .unwrap();
        assert_eq!(
            repo.resolve_task_handoff_depth(
                &ws_b.workspace_id,
                Some(&main_task.task_id),
                Some(&main_item.item_id),
            )
            .await
            .unwrap(),
            0
        );
    }
}
