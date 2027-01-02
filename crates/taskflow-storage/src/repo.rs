use crate::crypto::MasterKey;
use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{
    FromRow, QueryBuilder, Sqlite, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    str::FromStr,
    sync::Arc,
};
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, AgentProfileInfo, ArtifactDownloadSource,
    AuthoritativeWorkspaceState, CommitReason, CommitWorkspaceStateRequest, CreateNodeRequest,
    CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceRequest, DataRepoAnchor,
    DataRepoRole, DataRepoRuntimeState, ExecutionDriverMode, GitRepoSource, HostInfo, HostingMode,
    InteractionTimeoutPolicy, MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES, MAX_QUEUED_TURN_PROMPT_BYTES,
    MigrateWorkspaceRequest, MigratedOutMeta, MigrationActionType, MigrationMode, MigrationOrder,
    MigrationPhase, ModorchRuntimeSummary, NodeAdminStatus, NodeConnectionMode, NodeHealthStatus,
    NodeHeartbeatRequest, NodeHeartbeatResponse, OverviewAlertWorkspace, OverviewResponse,
    PatchNodeRequest, PatchTaskItemRequest, PatchWorkTaskRequest, PatchWorkspaceRequest,
    PendingInteraction, PortabilityPendingCredential, ProcessDataStoreConfig, ProposedTaskItem,
    ReleaseManifest, ReportWorkspaceStatusRequest, ReviewAutoFixMeta, RolloutStrategy,
    SealedDataRepoRef, SessionMode, SkippedNodeUpdate, SubmitWorkspaceTurnResponse, TaskFlowError,
    TaskFlowResult, TaskItem, TaskItemAction, TaskItemStatus, TaskPriority, TaskStatus,
    TurnAttachmentRef, TurnHarvestRecord, UpdateJob, UpdateJobMode, UpdateJobStatus, UpdateRole,
    UpdateRollout, UpdateRolloutStatus, WorkTask, WorkerNode, WorkerNodeView, Workspace,
    WorkspaceAction, WorkspaceAutoReviewOverride, WorkspaceContextManifest,
    WorkspaceHarvestAuditReport, WorkspaceListQuery, WorkspaceQueuedTurn,
    WorkspaceQueuedTurnStatus, WorkspaceRetentionPolicy, WorkspaceReviewCycle, WorkspaceStatus,
    compare_semver_str, normalize_and_validate_repo_mount_path, normalize_and_validate_work_dir,
    normalize_version_str, sanitize_git_url_for_display, sanitize_session_key,
    validate_process_data_store_config, validate_repo_id, validate_seed_files_batch,
    validate_turn_attachments,
};
use tokio::sync::{Mutex, broadcast, watch};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct CompletedMigrationGc {
    pub order_id: String,
    pub workspace_id: String,
    pub source_node_id: Option<String>,
    pub from_epoch: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatestWorkspaceStateCommit {
    pub commit_reason: CommitReason,
    pub epoch: i64,
    pub committed_at: String,
}

#[derive(Debug, Clone)]
pub struct HeartbeatOutcome {
    pub response: NodeHeartbeatResponse,
    pub gc_targets: Vec<CompletedMigrationGc>,
    pub resource_drift_workspace_ids: Vec<String>,
    pub shared_context_drift_workspace_ids: Vec<String>,
    pub metadata_drift_workspace_ids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct HealthTransition {
    pub node_id: String,
    pub old_health: NodeHealthStatus,
    pub new_health: NodeHealthStatus,
}

#[derive(Debug, Clone)]
pub struct TaskItemRollbackSnapshot {
    pub item_id: String,
    pub status: TaskItemStatus,
    pub last_error: Option<String>,
    pub completed_at: Option<String>,
}

/// Pre-dispatch snapshot captured atomically when transitioning a `SESSION_IDLE` ACP item
/// into a `RUNNING` guard auto-fix turn, enabling lossless rollback on transport/HTTP failure.
#[derive(Debug, Clone)]
pub struct SessionIdleAutofixPrepareSnapshot {
    pub marked_runtime_seq: u64,
    pub prev_driver_config_json: Option<String>,
    pub prev_exec_command: String,
    pub prev_structured_outcome_json: Option<String>,
    pub prev_turn_harvest_json: Option<String>,
    pub prev_guard_runs_json: Option<String>,
    pub prev_active_task_id: Option<String>,
    pub prev_active_item_id: Option<String>,
}

pub const MAX_QUEUED_TURNS_PER_WORKSPACE: usize = 50;

/// Event broadcast by storage after committing any `workspace_review_cycles` change so Control
/// SSE proxy streams can multiplex real-time review barrier transitions (`state_changed`).
#[derive(Debug, Clone)]
pub struct ReviewCycleChangeNotice {
    pub workspace_id: String,
    pub epoch: i64,
    pub workspace_status: WorkspaceStatus,
    pub active_task_id: Option<String>,
    pub active_item_id: Option<String>,
    pub item_status: Option<TaskItemStatus>,
    pub progress_pct: u8,
    pub cycle: WorkspaceReviewCycle,
    pub pending_transition: Option<taskflow_proto::WorkspacePendingTransition>,
    pub timestamp: String,
}

/// Lightweight broadcast emitted when a workspace's non-persisted `pending_transition` changes
/// (e.g., entering pre-checkpoint evaluation, switching to a queued item, or clearing to true IDLE).
#[derive(Debug, Clone)]
pub struct WorkspaceTransitionNotice {
    pub workspace_id: String,
    pub epoch: i64,
    pub workspace_status: WorkspaceStatus,
    pub pending_transition: Option<taskflow_proto::WorkspacePendingTransition>,
    pub transition_updated: bool,
    pub subsessions_updated: bool,
    pub timestamp: String,
}

type PostCommitTransitionEntry = (u64, taskflow_proto::WorkspacePendingTransition);
type PostCommitTransitionMap =
    Arc<std::sync::Mutex<HashMap<String, Vec<PostCommitTransitionEntry>>>>;
type PreCheckpointTransitionMap = Arc<
    std::sync::Mutex<
        HashMap<
            String,
            (
                taskflow_proto::WorkspacePendingTransition,
                std::time::Instant,
            ),
        >,
    >,
>;
#[derive(Debug, Clone)]
struct PreCheckpointSettlementEntry {
    item_id: Option<String>,
    epoch: i64,
    runtime_seq: u64,
    expires_at: std::time::Instant,
}
type PreCheckpointSettlementMap =
    Arc<std::sync::Mutex<HashMap<String, PreCheckpointSettlementEntry>>>;

/// RAII guard tracking an in-flight post-commit evaluation or next-task dispatch transition.
/// Read-only for status hydration and never waited on by `submit_input` (zero AB-BA risk).
pub struct WorkspaceTransitionGuard {
    map: PostCommitTransitionMap,
    workspace_id: String,
    token: u64,
}

impl WorkspaceTransitionGuard {
    pub fn set_kind(&self, kind: taskflow_proto::WorkspacePendingTransition) {
        let mut g = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entries) = g.get_mut(&self.workspace_id)
            && let Some(entry) = entries.iter_mut().find(|(tok, _)| *tok == self.token)
        {
            entry.1 = kind;
        }
    }
}

impl Drop for WorkspaceTransitionGuard {
    fn drop(&mut self) {
        let mut g = self.map.lock().unwrap_or_else(|e| e.into_inner());
        let remove_key = if let Some(entries) = g.get_mut(&self.workspace_id) {
            entries.retain(|(tok, _)| *tok != self.token);
            entries.is_empty()
        } else {
            false
        };
        if remove_key {
            g.remove(&self.workspace_id);
        }
    }
}

static NEXT_TRANSITION_TOKEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn transition_priority_rank(kind: taskflow_proto::WorkspacePendingTransition) -> u8 {
    use taskflow_proto::WorkspacePendingTransition as T;
    match kind {
        T::AwaitingReviewDecision => 6,
        T::Remediating => 5,
        T::Reviewing => 4,
        T::PendingReview => 3,
        T::EvaluatingReview => 2,
        T::SwitchingTask => 1,
    }
}

fn pick_highest_transition_priority(
    entries: &[PostCommitTransitionEntry],
) -> Option<taskflow_proto::WorkspacePendingTransition> {
    let mut best: Option<taskflow_proto::WorkspacePendingTransition> = None;
    for &(_, kind) in entries {
        best = match best {
            None => Some(kind),
            Some(cur) if transition_priority_rank(kind) > transition_priority_rank(cur) => {
                Some(kind)
            }
            Some(cur) => Some(cur),
        };
    }
    best
}

pub(crate) fn select_next_auto_dispatchable_item_exec_type(
    items: &[TaskItem],
    settling_item_id: Option<&str>,
    assume_satisfied: bool,
) -> Option<String> {
    let blocked_or_active = items.iter().any(|it| {
        settling_item_id != Some(it.item_id.as_str()) && it.is_blocking_serial_dispatch()
    });
    if blocked_or_active {
        return None;
    }

    let mut satisfied: HashSet<&str> = items
        .iter()
        .filter(|it| it.status.is_satisfied_dependency())
        .map(|it| it.item_id.as_str())
        .collect();
    if assume_satisfied && let Some(sid) = settling_item_id {
        satisfied.insert(sid);
    }

    for item in items {
        if settling_item_id == Some(item.item_id.as_str()) {
            continue;
        }
        if matches!(item.status, TaskItemStatus::Pending | TaskItemStatus::Ready)
            && item.is_auto_dispatch_enabled()
            && item
                .depends_on
                .iter()
                .all(|dep| satisfied.contains(dep.as_str()))
        {
            return Some(item.exec_type.clone());
        }
    }
    None
}

type ReviewEvalGateMap = Arc<std::sync::Mutex<HashMap<String, Arc<watch::Sender<usize>>>>>;

/// RAII gate held while Control performs async review-trigger evaluation before creating
/// a blocking `WorkspaceReviewCycle` row, preventing concurrent dispatch from cutting ahead.
pub struct ReviewEvalGateGuard {
    workspace_id: String,
    sender: Arc<watch::Sender<usize>>,
}

impl ReviewEvalGateGuard {
    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }
}

impl Drop for ReviewEvalGateGuard {
    fn drop(&mut self) {
        self.sender.send_modify(|cnt| *cnt = cnt.saturating_sub(1));
    }
}

/// RAII guard for generic post-commit closure work (e.g., draft delivery bindings and
/// Stage 1.5 legacy follow-up check) that blocks next-turn dispatch without reporting
/// `WorkspacePendingTransition::EvaluatingReview`.
pub struct PostCommitClosureGateGuard {
    workspace_id: String,
    sender: Arc<watch::Sender<usize>>,
}

impl PostCommitClosureGateGuard {
    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }
}

impl Drop for PostCommitClosureGateGuard {
    fn drop(&mut self) {
        self.sender.send_modify(|cnt| *cnt = cnt.saturating_sub(1));
    }
}

/// Monotonic CAS guard for rolling back `governance_policy_revision` alongside a failed PDS toggle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GovernanceRevRollbackGuard {
    pub pds_enabled_changed: bool,
    pub expected_bumped_rev: i64,
    pub prev_rev: i64,
    pub allow_revert_to_prev: bool,
}

pub(crate) enum AutofixItemConfigMode<'a> {
    RawJson(&'a str),
    ReviewRemediation {
        meta: ReviewAutoFixMeta,
        prompt: &'a str,
    },
}

/// Only restore `worker_nodes.admin_status` when the upgrade job actually reached a
/// drain/switchover phase and explicitly recorded a non-`DRAINING` pre-upgrade target state.
fn should_restore_node_admin(
    status: UpdateJobStatus,
    restore_admin_status: Option<&str>,
) -> Option<NodeAdminStatus> {
    if !matches!(
        status,
        UpdateJobStatus::Draining | UpdateJobStatus::Applying | UpdateJobStatus::Restarting
    ) {
        return None;
    }
    restore_admin_status
        .and_then(NodeAdminStatus::parse)
        .filter(|target| *target != NodeAdminStatus::Draining)
}

#[derive(Debug, Clone)]
pub struct EnqueueWorkspaceQueuedTurnInput {
    pub session_key: String,
    pub agent_profile: String,
    pub permission_mode: AcpPermissionMode,
    pub prompt: String,
    pub model: Option<String>,
    pub thought_level: Option<String>,
    pub target_node_id: Option<String>,
    pub attachments: Vec<TurnAttachmentRef>,
    pub idempotency_key: Option<String>,
    pub urgent: bool,
}

#[derive(Debug, Clone)]
pub struct QueuedTurnItemPrevState {
    pub status: TaskItemStatus,
    pub driver_config: Option<serde_json::Value>,
    pub exec_command: String,
    pub last_error: Option<String>,
    pub completed_at: Option<String>,
    pub turn_harvest_json: Option<String>,
    pub guard_runs_json: String,
    pub ws_last_error: Option<String>,
}

const RECENT_TURN_IDEM_TTL_SECS: u64 = 300;
const RECENT_TURN_IDEM_MAX_ENTRIES: usize = 1024;

type WorkspaceMutexMap = Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>;
type RecentTurnIdemMap = Arc<
    std::sync::Mutex<HashMap<(String, String), (SubmitWorkspaceTurnResponse, std::time::Instant)>>,
>;
type ControlActivatingMap = Arc<std::sync::Mutex<HashMap<String, usize>>>;
type ControlPauseQuiescingByNodeMap =
    Arc<std::sync::Mutex<HashMap<String, HashMap<String, usize>>>>;
type HeartbeatActivatingByNodeMap = Arc<std::sync::Mutex<HashMap<String, HashSet<String>>>>;
type HeartbeatPauseQuiescingByNodeMap = Arc<std::sync::Mutex<HashMap<String, HashSet<String>>>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusyWorkspaceSummary {
    pub workspace_id: String,
    pub name: String,
    pub status: WorkspaceStatus,
    pub activating: bool,
    pub pause_quiescing: bool,
}

pub struct ControlActivatingGuard {
    map: ControlActivatingMap,
    workspace_id: String,
}

impl Drop for ControlActivatingGuard {
    fn drop(&mut self) {
        let mut g = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = g.get_mut(&self.workspace_id) {
            if *count <= 1 {
                g.remove(&self.workspace_id);
            } else {
                *count -= 1;
            }
        }
    }
}

pub struct ControlPauseQuiescingGuard {
    map: ControlPauseQuiescingByNodeMap,
    node_id: String,
    workspace_id: String,
}

impl Drop for ControlPauseQuiescingGuard {
    fn drop(&mut self) {
        let mut g = self.map.lock().unwrap_or_else(|e| e.into_inner());
        let remove_node = if let Some(inner) = g.get_mut(&self.node_id) {
            if let Some(count) = inner.get_mut(&self.workspace_id) {
                if *count <= 1 {
                    inner.remove(&self.workspace_id);
                } else {
                    *count -= 1;
                }
            }
            inner.is_empty()
        } else {
            false
        };
        if remove_node {
            g.remove(&self.node_id);
        }
    }
}

#[derive(Clone)]
pub struct TaskFlowRepo {
    pub(crate) pool: SqlitePool,
    slot_alloc_lock: Arc<Mutex<()>>,
    workspace_dispatch_locks: WorkspaceMutexMap,
    workspace_turn_submit_locks: WorkspaceMutexMap,
    recent_dispatched_turn_idem: RecentTurnIdemMap,
    review_eval_gates: ReviewEvalGateMap,
    post_commit_closure_gates: ReviewEvalGateMap,
    control_activating_workspaces: ControlActivatingMap,
    control_pause_quiescing_by_node: ControlPauseQuiescingByNodeMap,
    heartbeat_activating_by_node: HeartbeatActivatingByNodeMap,
    heartbeat_pause_quiescing_by_node: HeartbeatPauseQuiescingByNodeMap,
    post_commit_transitions: PostCommitTransitionMap,
    pre_checkpoint_transitions: PreCheckpointTransitionMap,
    pre_checkpoint_settlements: PreCheckpointSettlementMap,
    pre_checkpoint_settlement_seq: Arc<watch::Sender<u64>>,
    cold_recompute_pending: Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>,
    pub(crate) review_cycle_events: broadcast::Sender<ReviewCycleChangeNotice>,
    pub(crate) workspace_transition_events: broadcast::Sender<WorkspaceTransitionNotice>,
    pub(crate) master_key: Arc<MasterKey>,
}

async fn acquire_per_workspace_mutex(
    map: &WorkspaceMutexMap,
    workspace_id: &str,
) -> tokio::sync::OwnedMutexGuard<()> {
    let lock = {
        let mut guard = map.lock().await;
        if guard.len() > 2048 {
            guard.retain(|_, v| Arc::strong_count(v) > 1);
        }
        guard
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    };
    lock.lock_owned().await
}

async fn try_acquire_per_workspace_mutex(
    map: &WorkspaceMutexMap,
    workspace_id: &str,
) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    let lock = {
        let mut guard = map.lock().await;
        if guard.len() > 2048 {
            guard.retain(|_, v| Arc::strong_count(v) > 1);
        }
        guard
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    };
    lock.try_lock_owned().ok()
}

#[derive(FromRow)]
struct NodeRow {
    node_id: String,
    name: String,
    endpoint: String,
    zone: String,
    capability_tags_json: String,
    max_slots: i32,
    cpu_usage_pct: f64,
    mem_usage_pct: f64,
    disk_total_mb: i64,
    disk_used_mb: i64,
    admin_status: String,
    health_status: String,
    last_report_seq: i64,
    last_heartbeat_at: Option<String>,
    created_at: String,
    host_info_json: String,
    data_roots_json: String,
}

#[derive(FromRow)]
struct WorkspaceRow {
    workspace_id: String,
    name: String,
    work_dir: String,
    owner_group: String,
    common_goal: String,
    retention_policy_json: String,
    git_source_json: String,
    default_input_timeout_json: String,
    allow_auto_plan_mutation: i64,
    priority: String,
    required_slots: i32,
    disk_quota_mb: i64,
    affinity_tags_json: String,
    routing_keywords_json: String,
    status: String,
    assigned_node_id: Option<String>,
    current_epoch: i64,
    instance_token: Option<String>,
    context_revision: i64,
    head_state_id: Option<String>,
    head_commit_sha: Option<String>,
    context_digest_sha256: Option<String>,
    process_data_store_json: Option<String>,
    active_data_dir: Option<String>,
    data_repo_branch: Option<String>,
    data_repo_head_sha: Option<String>,
    data_repo_dirty_count: i64,
    data_disk_used_mb: i64,
    data_repos_state_json: Option<String>,
    node_synced_commit_sha: Option<String>,
    resource_bundle_digest: Option<String>,
    node_synced_resource_digest: Option<String>,
    shared_context_digest: Option<String>,
    node_synced_shared_context_digest: Option<String>,
    default_acp_profile: Option<String>,
    acp_llm_endpoint_resource_id: Option<String>,
    acp_llm_extra_endpoint_resource_ids_json: Option<String>,
    default_acp_model: Option<String>,
    default_acp_thought_level: Option<String>,
    active_task_id: Option<String>,
    active_item_id: Option<String>,
    pending_interaction_json: Option<String>,
    last_error: Option<String>,
    runtime_seq: i64,
    metadata_version: i64,
    context_manifest_json: Option<String>,
    governance_policy_revision: i64,
    last_harvest_audit_json: Option<String>,
    last_harvest_audited_at: Option<String>,
    last_reviewed_commits_json: Option<String>,
    auto_review_override_json: Option<String>,
    migrated_out_meta_json: Option<String>,
    portability_pending_creds_json: Option<String>,
    version: i64,
    created_at: String,
    updated_at: String,
}

#[derive(FromRow)]
struct WorkTaskRow {
    task_id: String,
    workspace_id: String,
    seq_order: i32,
    name: String,
    goal_description: String,
    priority: String,
    status: String,
    progress_pct: i32,
    task_params_json: String,
    created_at: String,
    updated_at: String,
    completed_at: Option<String>,
}

#[derive(FromRow)]
struct TaskItemRow {
    item_id: String,
    task_id: String,
    workspace_id: String,
    step_index: i32,
    depends_on_json: String,
    name: String,
    exec_type: String,
    driver_mode: String,
    driver_config_json: Option<String>,
    exec_command: String,
    quiesce_hook_cmd: Option<String>,
    env_overrides_json: String,
    resumable: i64,
    cross_platform: i64,
    status: String,
    progress_pct: i32,
    structured_outcome_json: Option<String>,
    turn_harvest_json: Option<String>,
    guard_runs_json: String,
    outcome_acknowledged_at: Option<String>,
    superseded_by_item_id: Option<String>,
    outcome_ack_note: Option<String>,
    last_error: Option<String>,
    started_at: Option<String>,
    updated_at: String,
    completed_at: Option<String>,
}

#[derive(FromRow)]
struct StateRow {
    state_id: String,
    workspace_id: String,
    parent_state_id: Option<String>,
    epoch: i64,
    context_revision: i64,
    git_branch: String,
    git_commit_sha: String,
    context_digest_sha256: String,
    trigger_task_id: Option<String>,
    trigger_item_id: Option<String>,
    active_item_cursor_json: String,
    purged_ephemeral_count: i64,
    purged_ephemeral_paths_json: Option<String>,
    committed_by_node: Option<String>,
    commit_reason: String,
    data_repo_branch: Option<String>,
    data_repo_commit_sha: Option<String>,
    data_repos_snapshot_json: Option<String>,
    committed_at: String,
}

#[derive(FromRow)]
struct MigrationRow {
    order_id: String,
    workspace_id: String,
    action_type: String,
    migration_mode: String,
    source_node_id: Option<String>,
    target_node_id: Option<String>,
    from_epoch: i64,
    to_epoch: i64,
    base_context_revision: i64,
    sealed_context_revision: Option<i64>,
    sealed_commit_sha: Option<String>,
    sealed_context_digest: Option<String>,
    sealed_data_branch: Option<String>,
    sealed_data_commit_sha: Option<String>,
    sealed_data_repos_json: Option<String>,
    phase: String,
    operator: String,
    reason: String,
    error_detail: Option<String>,
    started_at: String,
    finished_at: Option<String>,
}

#[derive(FromRow)]
struct UpdateJobRow {
    job_id: String,
    role: String,
    target_id: String,
    from_version: String,
    to_version: String,
    platform: String,
    hosting_mode: String,
    status: String,
    package_sha256: String,
    backup_path: Option<String>,
    restore_admin_status: Option<String>,
    error_detail: Option<String>,
    started_at: String,
    finished_at: Option<String>,
    rollout_id: Option<String>,
    progress_pct: Option<i64>,
    downloaded_bytes: Option<i64>,
    total_bytes: Option<i64>,
    updated_at: Option<String>,
    job_mode: String,
    artifact_source: Option<String>,
}

#[derive(FromRow)]
struct UpdateRolloutRow {
    rollout_id: String,
    target_version: String,
    strategy: String,
    max_concurrency: i64,
    status: String,
    total_nodes: i64,
    succeeded_nodes: i64,
    failed_nodes: i64,
    skipped_nodes: i64,
    in_progress_nodes: i64,
    platform_summary_json: String,
    skipped_json: String,
    error_detail: Option<String>,
    created_at: String,
    updated_at: String,
    finished_at: Option<String>,
}

#[derive(FromRow)]
struct WorkspaceQueuedTurnRow {
    queue_id: String,
    workspace_id: String,
    session_key: String,
    agent_profile: String,
    permission_mode: String,
    prompt: String,
    model: Option<String>,
    thought_level: Option<String>,
    target_node_id: Option<String>,
    attachments_json: String,
    idempotency_key: Option<String>,
    urgent: i64,
    sort_order: i64,
    status: String,
    last_error: Option<String>,
    created_at: String,
    updated_at: String,
}

impl WorkspaceQueuedTurnRow {
    fn into_model(self) -> TaskFlowResult<WorkspaceQueuedTurn> {
        let attachments: Vec<TurnAttachmentRef> = if self.attachments_json.trim().is_empty() {
            Vec::new()
        } else {
            serde_json::from_str(&self.attachments_json).map_err(|e| {
                TaskFlowError::Internal(format!("corrupt queued_turn attachments_json: {e}"))
            })?
        };
        Ok(WorkspaceQueuedTurn {
            queue_id: self.queue_id,
            workspace_id: self.workspace_id,
            session_key: self.session_key,
            agent_profile: self.agent_profile,
            permission_mode: AcpPermissionMode::parse(&self.permission_mode).ok_or_else(|| {
                TaskFlowError::Internal(format!(
                    "corrupt queued_turn permission_mode '{}'",
                    self.permission_mode
                ))
            })?,
            prompt: self.prompt,
            model: self.model,
            thought_level: self.thought_level,
            target_node_id: self.target_node_id,
            attachments,
            idempotency_key: self.idempotency_key,
            urgent: self.urgent != 0,
            sort_order: self.sort_order,
            status: WorkspaceQueuedTurnStatus::parse(&self.status).ok_or_else(|| {
                TaskFlowError::Internal(format!("corrupt queued_turn status '{}'", self.status))
            })?,
            last_error: self.last_error,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

impl UpdateJobRow {
    fn into_model(self) -> TaskFlowResult<UpdateJob> {
        let role = UpdateRole::parse(&self.role)
            .ok_or_else(|| TaskFlowError::Internal(format!("bad update role {}", self.role)))?;
        let hosting_mode = HostingMode::parse(&self.hosting_mode).unwrap_or(HostingMode::Manual);
        let status = UpdateJobStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad update job status {}", self.status))
        })?;
        Ok(UpdateJob {
            job_id: self.job_id,
            role,
            target_id: self.target_id,
            from_version: self.from_version,
            to_version: self.to_version,
            platform: self.platform,
            hosting_mode,
            status,
            package_sha256: self.package_sha256,
            backup_path: self.backup_path,
            restore_admin_status: self.restore_admin_status,
            error_detail: self.error_detail,
            started_at: self.started_at,
            finished_at: self.finished_at,
            rollout_id: self.rollout_id,
            progress_pct: self.progress_pct.map(|v| v.clamp(0, 100) as u8),
            downloaded_bytes: self.downloaded_bytes.and_then(|v| u64::try_from(v).ok()),
            total_bytes: self.total_bytes.and_then(|v| u64::try_from(v).ok()),
            updated_at: self.updated_at,
            job_mode: UpdateJobMode::parse(&self.job_mode).unwrap_or(UpdateJobMode::Upgrade),
            artifact_source: self
                .artifact_source
                .as_deref()
                .and_then(ArtifactDownloadSource::parse),
        })
    }
}

impl UpdateRolloutRow {
    fn into_model(self) -> TaskFlowResult<UpdateRollout> {
        let strategy =
            RolloutStrategy::parse(&self.strategy).unwrap_or(RolloutStrategy::CanaryThenParallel);
        let status = UpdateRolloutStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad rollout status {}", self.status))
        })?;
        let platform_summary: BTreeMap<String, u32> =
            serde_json::from_str(&self.platform_summary_json).unwrap_or_default();
        let skipped: Vec<SkippedNodeUpdate> =
            serde_json::from_str(&self.skipped_json).unwrap_or_default();
        Ok(UpdateRollout {
            rollout_id: self.rollout_id,
            target_version: self.target_version,
            strategy,
            max_concurrency: u32::try_from(self.max_concurrency.max(1)).unwrap_or(3),
            status,
            total_nodes: u32::try_from(self.total_nodes.max(0)).unwrap_or(0),
            succeeded_nodes: u32::try_from(self.succeeded_nodes.max(0)).unwrap_or(0),
            failed_nodes: u32::try_from(self.failed_nodes.max(0)).unwrap_or(0),
            skipped_nodes: u32::try_from(self.skipped_nodes.max(0)).unwrap_or(0),
            in_progress_nodes: u32::try_from(self.in_progress_nodes.max(0)).unwrap_or(0),
            platform_summary,
            skipped,
            error_detail: self.error_detail,
            created_at: self.created_at,
            updated_at: self.updated_at,
            finished_at: self.finished_at,
        })
    }
}

pub(crate) fn now_utc_str() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

pub(crate) fn now_utc_ms_str() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

pub(crate) fn parse_utc(ts: &str) -> Option<DateTime<Utc>> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(ts) {
        return Some(dt.with_timezone(&Utc));
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(ts, "%Y-%m-%d %H:%M:%S") {
        return Some(ndt.and_utc());
    }
    None
}

pub(crate) fn db_err(e: sqlx::Error) -> TaskFlowError {
    TaskFlowError::Internal(format!("database error: {e}"))
}

fn normalize_process_data_store(
    raw: Option<ProcessDataStoreConfig>,
) -> TaskFlowResult<Option<ProcessDataStoreConfig>> {
    let Some(mut ds) = raw else {
        return Ok(None);
    };
    if !ds.enabled {
        return Ok(Some(ds));
    }
    ds.layout_locked = true;
    ds.normalize_and_derive_roles();
    if !ds.is_multi_repo() && ds.git_repo_url.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "process_data_store.git_repo_url is required when enabled".into(),
        ));
    }
    validate_process_data_store_config(&ds)?;
    if ds.is_multi_repo() {
        for (idx, r) in ds.repos.iter_mut().enumerate() {
            let raw_mount = if r.mount_path.trim().is_empty() {
                r.repo_id.as_str()
            } else {
                r.mount_path.as_str()
            };
            r.mount_path = normalize_and_validate_repo_mount_path(
                raw_mount,
                &format!("process_data_store.repos[{idx}]"),
            )?;
            if !r.git_repo_url.is_empty() {
                r.git_repo_url = sanitize_git_url_for_display(&r.git_repo_url);
            }
        }
    } else {
        ds.git_repo_url = sanitize_git_url_for_display(&ds.git_repo_url);
    }
    Ok(Some(ds))
}

/// Checks whether a worker node satisfies a workspace's `process_data_store` disk and storage-tag constraints.
pub fn node_satisfies_process_data_store(
    node_view: &WorkerNodeView,
    pds: Option<&ProcessDataStoreConfig>,
) -> TaskFlowResult<()> {
    let Some(cfg) = pds.filter(|c| c.enabled) else {
        return Ok(());
    };
    let node = &node_view.node;
    if node.host_info.data_roots.is_empty() {
        if !cfg.storage_tags.is_empty() {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {} has no configured data_roots matching required storage_tags {:?}",
                node.node_id, cfg.storage_tags
            )));
        }
        if (node_view.disk_free_mb as u64) < cfg.required_disk_mb {
            return Err(TaskFlowError::InsufficientDisk(format!(
                "node {} has {} MB free disk, process_data_store requires {} MB",
                node.node_id, node_view.disk_free_mb, cfg.required_disk_mb
            )));
        }
        return Ok(());
    }

    let matched = node.host_info.data_roots.iter().any(|root| {
        if !root.writable {
            return false;
        }
        if cfg.required_disk_mb > 0
            && (root.total_mb == 0 || (root.available_mb as u64) < cfg.required_disk_mb)
        {
            return false;
        }
        cfg.storage_tags.iter().all(|req_tag| {
            let clean = req_tag.trim();
            clean.is_empty() || root.tags.iter().any(|t| t.eq_ignore_ascii_case(clean))
        })
    });
    if !matched {
        return Err(TaskFlowError::InsufficientDisk(format!(
            "node {} has no writable data_root matching required_disk_mb={} and storage_tags={:?}",
            node.node_id, cfg.required_disk_mb, cfg.storage_tags
        )));
    }
    Ok(())
}

impl NodeRow {
    fn into_model(self) -> TaskFlowResult<WorkerNode> {
        let capability_tags: Vec<String> =
            serde_json::from_str(&self.capability_tags_json).unwrap_or_default();
        let admin_status = NodeAdminStatus::parse(&self.admin_status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad admin_status {}", self.admin_status))
        })?;
        let health_status = NodeHealthStatus::parse(&self.health_status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad health_status {}", self.health_status))
        })?;
        let mut host_info: HostInfo =
            serde_json::from_str(&self.host_info_json).unwrap_or_default();
        if host_info.data_roots.is_empty() {
            host_info.data_roots = serde_json::from_str(&self.data_roots_json).unwrap_or_default();
        }
        Ok(WorkerNode {
            node_id: self.node_id,
            name: self.name,
            endpoint: self.endpoint,
            zone: self.zone,
            capability_tags,
            max_slots: self.max_slots,
            cpu_usage_pct: self.cpu_usage_pct,
            mem_usage_pct: self.mem_usage_pct,
            disk_total_mb: self.disk_total_mb,
            disk_used_mb: self.disk_used_mb,
            admin_status,
            health_status,
            last_report_seq: self.last_report_seq,
            last_heartbeat_at: self.last_heartbeat_at,
            created_at: self.created_at,
            host_info,
        })
    }
}

impl WorkspaceRow {
    fn into_model(self) -> TaskFlowResult<Workspace> {
        let retention_policy: WorkspaceRetentionPolicy =
            serde_json::from_str(&self.retention_policy_json).unwrap_or_default();
        let git_source: GitRepoSource =
            serde_json::from_str(&self.git_source_json).unwrap_or_default();
        let default_input_timeout: InteractionTimeoutPolicy =
            serde_json::from_str(&self.default_input_timeout_json).unwrap_or_default();
        let priority = TaskPriority::parse(&self.priority).unwrap_or(TaskPriority::P2);
        let affinity_tags: Vec<String> =
            serde_json::from_str(&self.affinity_tags_json).unwrap_or_default();
        let routing_keywords: Vec<String> =
            serde_json::from_str(&self.routing_keywords_json).unwrap_or_default();
        let status = WorkspaceStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad workspace status {}", self.status))
        })?;
        let pending_interaction: Option<PendingInteraction> = self
            .pending_interaction_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let work_dir = if self.work_dir.trim().is_empty() {
            self.workspace_id.clone()
        } else {
            self.work_dir
        };
        let mut process_data_store: Option<ProcessDataStoreConfig> = self
            .process_data_store_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        if let Some(ref mut pds) = process_data_store {
            let has_repos_state = self
                .data_repos_state_json
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty() && s.trim() != "[]");
            if pds.enabled
                || self.active_data_dir.is_some()
                || self.data_repo_head_sha.is_some()
                || has_repos_state
                || (self.assigned_node_id.is_some() && status != WorkspaceStatus::Unbound)
            {
                pds.layout_locked = true;
            }
        }
        let data_repos_state: Vec<DataRepoRuntimeState> = self
            .data_repos_state_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
        let context_manifest: Option<WorkspaceContextManifest> = self
            .context_manifest_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let last_harvest_audit: Option<WorkspaceHarvestAuditReport> = self
            .last_harvest_audit_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let last_reviewed_commits: BTreeMap<String, String> = self
            .last_reviewed_commits_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
        let auto_review_override: Option<WorkspaceAutoReviewOverride> = self
            .auto_review_override_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let migrated_out_meta = self
            .migrated_out_meta_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<MigratedOutMeta>(s).ok());
        let portability_pending_creds = self
            .portability_pending_creds_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<Vec<PortabilityPendingCredential>>(s).ok())
            .unwrap_or_default();
        Ok(Workspace {
            workspace_id: self.workspace_id,
            name: self.name,
            work_dir,
            owner_group: self.owner_group,
            common_goal: self.common_goal,
            retention_policy,
            git_source,
            default_input_timeout,
            allow_auto_plan_mutation: self.allow_auto_plan_mutation != 0,
            priority,
            required_slots: self.required_slots.max(1) as u32,
            disk_quota_mb: self.disk_quota_mb.max(128) as u64,
            affinity_tags,
            routing_keywords,
            status,
            assigned_node_id: self.assigned_node_id,
            current_epoch: self.current_epoch,
            instance_token: self.instance_token,
            context_revision: self.context_revision,
            head_state_id: self.head_state_id,
            head_commit_sha: self.head_commit_sha,
            context_digest_sha256: self.context_digest_sha256,
            process_data_store,
            active_data_dir: self.active_data_dir,
            data_repo_branch: self.data_repo_branch,
            data_repo_head_sha: self.data_repo_head_sha,
            data_repo_dirty_count: self.data_repo_dirty_count.max(0) as u32,
            data_disk_used_mb: self.data_disk_used_mb.max(0) as u64,
            data_repos_state,
            node_synced_commit_sha: self.node_synced_commit_sha,
            resource_bundle_digest: self.resource_bundle_digest,
            node_synced_resource_digest: self.node_synced_resource_digest,
            shared_context_digest: self.shared_context_digest,
            node_synced_shared_context_digest: self.node_synced_shared_context_digest,
            default_acp_profile: self.default_acp_profile,
            acp_llm_endpoint_resource_id: self.acp_llm_endpoint_resource_id,
            acp_llm_extra_endpoint_resource_ids: self
                .acp_llm_extra_endpoint_resource_ids_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
                .unwrap_or_default(),
            default_acp_model: self.default_acp_model,
            default_acp_thought_level: self.default_acp_thought_level,
            active_task_id: self.active_task_id,
            active_item_id: self.active_item_id,
            pending_interaction,
            last_error: self.last_error,
            runtime_seq: self.runtime_seq.max(0) as u64,
            metadata_version: self.metadata_version.max(1),
            context_manifest,
            governance_policy_revision: self.governance_policy_revision.max(0),
            last_harvest_audit,
            last_harvest_audited_at: self.last_harvest_audited_at,
            last_reviewed_commits,
            auto_review_override,
            migrated_out_meta,
            portability_pending_creds,
            activating: false,
            pending_transition: None,
            version: self.version,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

impl WorkTaskRow {
    fn into_model(self) -> TaskFlowResult<WorkTask> {
        let priority = TaskPriority::parse(&self.priority).unwrap_or(TaskPriority::P2);
        let status = TaskStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad work_task status {}", self.status))
        })?;
        let task_params = serde_json::from_str(&self.task_params_json).unwrap_or_default();
        Ok(WorkTask {
            task_id: self.task_id,
            workspace_id: self.workspace_id,
            seq_order: self.seq_order.max(0) as u32,
            name: self.name,
            goal_description: self.goal_description,
            priority,
            status,
            progress_pct: self.progress_pct.clamp(0, 100) as u8,
            task_params,
            created_at: self.created_at,
            updated_at: self.updated_at,
            completed_at: self.completed_at,
        })
    }
}

impl TaskItemRow {
    fn into_model(self) -> TaskFlowResult<TaskItem> {
        let depends_on: Vec<String> =
            serde_json::from_str(&self.depends_on_json).unwrap_or_default();
        let driver_mode = ExecutionDriverMode::parse(&self.driver_mode)
            .unwrap_or(ExecutionDriverMode::PtyConsole);
        let driver_config = self
            .driver_config_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let env_overrides: BTreeMap<String, String> =
            serde_json::from_str(&self.env_overrides_json).unwrap_or_default();
        let status = TaskItemStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad task_item status {}", self.status))
        })?;
        let structured_outcome: Option<serde_json::Value> = self
            .structured_outcome_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let turn_harvest: Option<TurnHarvestRecord> = self
            .turn_harvest_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .or_else(|| {
                structured_outcome
                    .as_ref()
                    .and_then(|v| v.get("turn_harvest"))
                    .and_then(|v| serde_json::from_value::<TurnHarvestRecord>(v.clone()).ok())
            });
        let guard_runs: Vec<taskflow_proto::GuardRunEvidence> = serde_json::from_str::<
            Vec<taskflow_proto::GuardRunEvidence>,
        >(&self.guard_runs_json)
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| {
            structured_outcome
                .as_ref()
                .and_then(|v| v.get("guard_runs"))
                .and_then(|v| {
                    serde_json::from_value::<Vec<taskflow_proto::GuardRunEvidence>>(v.clone()).ok()
                })
        })
        .unwrap_or_default();
        Ok(TaskItem {
            item_id: self.item_id,
            task_id: self.task_id,
            workspace_id: self.workspace_id,
            step_index: self.step_index.max(0) as u32,
            depends_on,
            name: self.name,
            exec_type: self.exec_type,
            driver_mode,
            driver_config,
            exec_command: self.exec_command,
            quiesce_hook_cmd: self.quiesce_hook_cmd,
            env_overrides,
            resumable: self.resumable != 0,
            cross_platform: self.cross_platform != 0,
            status,
            progress_pct: self.progress_pct.clamp(0, 100) as u8,
            structured_outcome,
            turn_harvest,
            guard_runs,
            outcome_acknowledged_at: self.outcome_acknowledged_at,
            superseded_by_item_id: self.superseded_by_item_id,
            outcome_ack_note: self.outcome_ack_note,
            last_error: self.last_error,
            started_at: self.started_at,
            updated_at: self.updated_at,
            completed_at: self.completed_at,
        })
    }
}

impl StateRow {
    fn into_model(self) -> AuthoritativeWorkspaceState {
        AuthoritativeWorkspaceState {
            state_id: self.state_id,
            workspace_id: self.workspace_id,
            parent_state_id: self.parent_state_id,
            epoch: self.epoch,
            context_revision: self.context_revision,
            git_branch: self.git_branch,
            git_commit_sha: self.git_commit_sha,
            context_digest_sha256: self.context_digest_sha256,
            trigger_task_id: self.trigger_task_id,
            trigger_item_id: self.trigger_item_id,
            active_item_cursor: serde_json::from_str(&self.active_item_cursor_json)
                .unwrap_or_default(),
            purged_ephemeral_count: self.purged_ephemeral_count,
            purged_ephemeral_paths: self
                .purged_ephemeral_paths_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
                .unwrap_or_default(),
            committed_by_node: self.committed_by_node,
            commit_reason: self.commit_reason,
            data_repo_branch: self.data_repo_branch,
            data_repo_commit_sha: self.data_repo_commit_sha,
            data_repos_snapshot: self
                .data_repos_snapshot_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default(),
            committed_at: self.committed_at,
        }
    }
}

impl MigrationRow {
    fn into_model(self) -> TaskFlowResult<MigrationOrder> {
        let action_type = MigrationActionType::parse(&self.action_type).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad action_type {}", self.action_type))
        })?;
        let migration_mode = MigrationMode::parse(&self.migration_mode).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad migration_mode {}", self.migration_mode))
        })?;
        let phase = MigrationPhase::parse(&self.phase)
            .ok_or_else(|| TaskFlowError::Internal(format!("bad phase {}", self.phase)))?;
        Ok(MigrationOrder {
            order_id: self.order_id,
            workspace_id: self.workspace_id,
            action_type,
            migration_mode,
            source_node_id: self.source_node_id,
            target_node_id: self.target_node_id,
            from_epoch: self.from_epoch,
            to_epoch: self.to_epoch,
            base_context_revision: self.base_context_revision,
            sealed_context_revision: self.sealed_context_revision,
            sealed_commit_sha: self.sealed_commit_sha,
            sealed_context_digest: self.sealed_context_digest,
            sealed_data_branch: self.sealed_data_branch,
            sealed_data_commit_sha: self.sealed_data_commit_sha,
            sealed_data_repos: self
                .sealed_data_repos_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default(),
            phase,
            operator: self.operator,
            reason: self.reason,
            error_detail: self.error_detail,
            started_at: self.started_at,
            finished_at: self.finished_at,
        })
    }
}

const WORKSPACE_SELECT: &str = r#"
    SELECT workspace_id, name, work_dir, owner_group, common_goal, retention_policy_json,
           git_source_json, default_input_timeout_json, allow_auto_plan_mutation,
           priority, required_slots, disk_quota_mb, affinity_tags_json, routing_keywords_json, status,
           assigned_node_id, current_epoch, instance_token, context_revision,
           head_state_id, head_commit_sha, context_digest_sha256,
           process_data_store_json, active_data_dir, data_repo_branch, data_repo_head_sha,
           data_repo_dirty_count, data_disk_used_mb, data_repos_state_json, node_synced_commit_sha,
           resource_bundle_digest, node_synced_resource_digest,
           shared_context_digest, node_synced_shared_context_digest,
           default_acp_profile, acp_llm_endpoint_resource_id,
           acp_llm_extra_endpoint_resource_ids_json,
           default_acp_model, default_acp_thought_level,
           active_task_id, active_item_id, pending_interaction_json,
           last_error, runtime_seq, metadata_version, context_manifest_json,
           governance_policy_revision,
           last_harvest_audit_json, last_harvest_audited_at,
           last_reviewed_commits_json, auto_review_override_json,
           migrated_out_meta_json, portability_pending_creds_json,
           version, created_at, updated_at
    FROM workspaces
"#;

const NODE_SELECT: &str = r#"
    SELECT node_id, name, endpoint, zone, capability_tags_json, max_slots,
           cpu_usage_pct, mem_usage_pct, disk_total_mb, disk_used_mb,
           admin_status, health_status, last_report_seq, last_heartbeat_at, created_at,
           host_info_json, data_roots_json
    FROM worker_nodes
"#;

const BUSY_WORKSPACES_SELECT_SQL: &str = r#"
    SELECT w.workspace_id, w.name, w.status
    FROM workspaces w
    WHERE w.assigned_node_id = ?
      AND w.status NOT IN ('UNBOUND', 'COMPLETED', 'PAUSED')
      AND (
        w.status IN ('ACTIVE', 'AWAITING_INPUT', 'MIGRATING')
        OR EXISTS (
          SELECT 1 FROM task_items ti
          WHERE ti.workspace_id = w.workspace_id
            AND ti.status IN ('RUNNING', 'AWAITING_INPUT')
        )
      )
    ORDER BY w.updated_at DESC, w.workspace_id ASC
"#;

const RESERVED_SLOTS_SQL: &str = r#"
    SELECT COALESCE(SUM(w.required_slots), 0)
    FROM migration_orders m
    JOIN workspaces w ON m.workspace_id = w.workspace_id
    WHERE m.target_node_id = ?
      AND m.phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
      AND (w.assigned_node_id IS NULL OR w.assigned_node_id != ?)
"#;

fn build_worker_node_view(
    node: WorkerNode,
    used_slots: i64,
    reserved_slots: i64,
    hosted_count: i64,
    busy_count: i64,
) -> WorkerNodeView {
    let used_i32 = used_slots as i32;
    let reserved_i32 = reserved_slots as i32;
    let available_slots = (node.max_slots - used_i32 - reserved_i32).max(0);
    let disk_free_mb = (node.disk_total_mb - node.disk_used_mb).max(0);
    let connection_mode = if taskflow_proto::is_sim_endpoint(&node.endpoint) {
        NodeConnectionMode::Sim
    } else {
        NodeConnectionMode::TunnelOffline
    };
    WorkerNodeView {
        node,
        used_slots: used_i32,
        reserved_slots: reserved_i32,
        available_slots,
        disk_free_mb,
        hosted_workspace_count: hosted_count,
        busy_workspace_count: busy_count,
        connection_mode,
        tunnel_connected: false,
        tunnel_connected_at: None,
    }
}

fn parse_rfc3339_utc(ts: Option<&str>) -> Option<chrono::DateTime<chrono::Utc>> {
    ts.map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&chrono::Utc))
}

fn is_incoming_profiles_stale(
    existing_updated_at: Option<&str>,
    incoming_updated_at: Option<&str>,
) -> bool {
    match (
        parse_rfc3339_utc(existing_updated_at),
        parse_rfc3339_utc(incoming_updated_at),
    ) {
        (Some(existing), Some(incoming)) => incoming < existing,
        _ => false,
    }
}

pub fn reconcile_acp_capability_tags(
    existing: &[String],
    profiles: &[AgentProfileInfo],
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for tag in existing {
        let t = tag.trim();
        if t.is_empty() || t.starts_with("acp:") {
            continue;
        }
        if seen.insert(t.to_string()) {
            out.push(t.to_string());
        }
    }
    for p in profiles {
        if !p.available {
            continue;
        }
        let pid = p.id.trim();
        if pid.is_empty() {
            continue;
        }
        let tag = format!("acp:{pid}");
        if seen.insert(tag.clone()) {
            out.push(tag);
        }
    }
    out
}

impl TaskFlowRepo {
    pub async fn connect(database_url: &str) -> TaskFlowResult<Self> {
        let master_key = MasterKey::load_for_database_url(database_url)?;
        Self::connect_with_key_inner(database_url, master_key).await
    }

    pub async fn connect_with_master_key(
        database_url: &str,
        key: [u8; crate::crypto::MASTER_KEY_LEN],
    ) -> TaskFlowResult<Self> {
        Self::connect_with_key_inner(database_url, MasterKey::from_bytes(key)).await
    }

    async fn connect_with_key_inner(
        database_url: &str,
        master_key: MasterKey,
    ) -> TaskFlowResult<Self> {
        let is_memory = database_url == "sqlite::memory:" || database_url.contains(":memory:");
        if !is_memory {
            let path_part = database_url.trim_start_matches("sqlite://");
            if let Some(parent) = std::path::Path::new(path_part).parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        TaskFlowError::Internal(format!("failed creating db dir: {e}"))
                    })?;
                }
            }
        }
        let mut opts = SqliteConnectOptions::from_str(database_url)
            .map_err(db_err)?
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_secs(10));
        if !is_memory {
            opts = opts
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Normal);
        }
        let pool = SqlitePoolOptions::new()
            .max_connections(if is_memory { 1 } else { 16 })
            .connect_with(opts)
            .await
            .map_err(db_err)?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("migration failed: {e}")))?;

        let (review_cycle_events, _) = broadcast::channel(256);
        let (workspace_transition_events, _) = broadcast::channel(256);
        let repo = Self {
            pool,
            slot_alloc_lock: Arc::new(Mutex::new(())),
            workspace_dispatch_locks: Arc::new(Mutex::new(HashMap::new())),
            workspace_turn_submit_locks: Arc::new(Mutex::new(HashMap::new())),
            recent_dispatched_turn_idem: Arc::new(std::sync::Mutex::new(HashMap::new())),
            review_eval_gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
            post_commit_closure_gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
            control_activating_workspaces: Arc::new(std::sync::Mutex::new(HashMap::new())),
            control_pause_quiescing_by_node: Arc::new(std::sync::Mutex::new(HashMap::new())),
            heartbeat_activating_by_node: Arc::new(std::sync::Mutex::new(HashMap::new())),
            heartbeat_pause_quiescing_by_node: Arc::new(std::sync::Mutex::new(HashMap::new())),
            post_commit_transitions: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pre_checkpoint_transitions: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pre_checkpoint_settlements: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pre_checkpoint_settlement_seq: Arc::new(watch::Sender::new(0)),
            cold_recompute_pending: Arc::new(std::sync::Mutex::new(
                std::collections::BTreeSet::new(),
            )),
            review_cycle_events,
            workspace_transition_events,
            master_key: Arc::new(master_key),
        };
        repo.seed_builtin_governance_profiles().await?;
        Ok(repo)
    }

    pub fn enter_workspace_activating(&self, workspace_id: &str) -> ControlActivatingGuard {
        let mut g = self
            .control_activating_workspaces
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *g.entry(workspace_id.to_string()).or_insert(0) += 1;
        ControlActivatingGuard {
            map: self.control_activating_workspaces.clone(),
            workspace_id: workspace_id.to_string(),
        }
    }

    pub fn enter_workspace_pause_quiescing(
        &self,
        node_id: &str,
        workspace_id: &str,
    ) -> ControlPauseQuiescingGuard {
        let mut g = self
            .control_pause_quiescing_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *g.entry(node_id.to_string())
            .or_default()
            .entry(workspace_id.to_string())
            .or_insert(0) += 1;
        ControlPauseQuiescingGuard {
            map: self.control_pause_quiescing_by_node.clone(),
            node_id: node_id.to_string(),
            workspace_id: workspace_id.to_string(),
        }
    }

    pub fn is_workspace_pause_quiescing_on_node(&self, node_id: &str, workspace_id: &str) -> bool {
        self.control_pause_quiescing_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(node_id)
            .and_then(|inner| inner.get(workspace_id))
            .copied()
            .unwrap_or(0)
            > 0
    }

    pub fn is_workspace_pause_quiescing_any(&self, node_id: &str, workspace_id: &str) -> bool {
        self.is_workspace_pause_quiescing_on_node(node_id, workspace_id)
            || self
                .heartbeat_pause_quiescing_by_node
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(node_id)
                .is_some_and(|set| set.contains(workspace_id))
    }

    fn pause_quiescing_ids_for_node(&self, node_id: &str) -> HashSet<String> {
        self.control_pause_quiescing_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(node_id)
            .map(|inner| inner.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn heartbeat_activating_ids_for_node(&self, node_id: &str) -> HashSet<String> {
        self.heartbeat_activating_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(node_id)
            .cloned()
            .unwrap_or_default()
    }

    fn heartbeat_pause_quiescing_ids_for_node(&self, node_id: &str) -> HashSet<String> {
        self.heartbeat_pause_quiescing_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(node_id)
            .cloned()
            .unwrap_or_default()
    }

    fn control_activating_ids(&self) -> HashSet<String> {
        self.control_activating_workspaces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    pub async fn list_busy_workspaces_for_node(
        &self,
        node_id: &str,
    ) -> TaskFlowResult<Vec<BusyWorkspaceSummary>> {
        let mut conn = self.pool.acquire().await.map_err(db_err)?;
        self.list_busy_workspaces_conn(&mut conn, node_id).await
    }

    async fn list_busy_workspaces_conn(
        &self,
        conn: &mut sqlx::SqliteConnection,
        node_id: &str,
    ) -> TaskFlowResult<Vec<BusyWorkspaceSummary>> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(BUSY_WORKSPACES_SELECT_SQL)
            .bind(node_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;

        let mut out: Vec<BusyWorkspaceSummary> = Vec::with_capacity(rows.len());
        let mut index_by_id: HashMap<String, usize> = HashMap::with_capacity(rows.len());
        for (ws_id, name, status_str) in rows {
            let status = WorkspaceStatus::parse(&status_str).unwrap_or(WorkspaceStatus::Active);
            let idx = out.len();
            index_by_id.insert(ws_id.clone(), idx);
            out.push(BusyWorkspaceSummary {
                workspace_id: ws_id,
                name,
                status,
                activating: false,
                pause_quiescing: false,
            });
        }

        let mut pq_ids = self.pause_quiescing_ids_for_node(node_id);
        pq_ids.extend(self.heartbeat_pause_quiescing_ids_for_node(node_id));
        let hb_act_ids = self.heartbeat_activating_ids_for_node(node_id);
        let ctrl_act_ids = self.control_activating_ids();
        if pq_ids.is_empty() && hb_act_ids.is_empty() && ctrl_act_ids.is_empty() {
            return Ok(out);
        }

        for entry in &mut out {
            entry.activating = hb_act_ids.contains(&entry.workspace_id)
                || ctrl_act_ids.contains(&entry.workspace_id);
            entry.pause_quiescing = pq_ids.contains(&entry.workspace_id);
        }

        let node_rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT workspace_id, name, status FROM workspaces WHERE assigned_node_id = ? ORDER BY updated_at DESC, workspace_id ASC",
        )
        .bind(node_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut seen_on_node: HashSet<String> = HashSet::with_capacity(node_rows.len());
        for (ws_id, name, status_str) in node_rows {
            seen_on_node.insert(ws_id.clone());
            let Some(status) = WorkspaceStatus::parse(&status_str) else {
                continue;
            };
            let is_pq = pq_ids.contains(&ws_id);
            let is_act = hb_act_ids.contains(&ws_id) || ctrl_act_ids.contains(&ws_id);
            if !is_pq
                && !is_act
                && matches!(
                    status,
                    WorkspaceStatus::Unbound | WorkspaceStatus::Completed
                )
            {
                continue;
            }
            if (is_pq || is_act) && !index_by_id.contains_key(&ws_id) {
                let idx = out.len();
                index_by_id.insert(ws_id.clone(), idx);
                out.push(BusyWorkspaceSummary {
                    workspace_id: ws_id,
                    name,
                    status,
                    activating: is_act,
                    pause_quiescing: is_pq,
                });
            }
        }

        let mut extra_ids: Vec<String> = hb_act_ids
            .iter()
            .chain(pq_ids.iter())
            .filter(|id| !seen_on_node.contains(*id) && !index_by_id.contains_key(*id))
            .cloned()
            .collect();
        extra_ids.sort();
        extra_ids.dedup();
        for ws_id in extra_ids {
            let row: Option<(String, String)> =
                sqlx::query_as("SELECT name, status FROM workspaces WHERE workspace_id = ?")
                    .bind(&ws_id)
                    .fetch_optional(&mut *conn)
                    .await
                    .map_err(db_err)?;
            let is_act = hb_act_ids.contains(&ws_id) || ctrl_act_ids.contains(&ws_id);
            let is_pq = pq_ids.contains(&ws_id);
            if let Some((name, status_str)) = row {
                let status = WorkspaceStatus::parse(&status_str).unwrap_or(if is_pq && !is_act {
                    WorkspaceStatus::Paused
                } else {
                    WorkspaceStatus::Active
                });
                if !is_act
                    && !is_pq
                    && matches!(
                        status,
                        WorkspaceStatus::Unbound | WorkspaceStatus::Completed
                    )
                {
                    continue;
                }
                if is_act || is_pq {
                    index_by_id.insert(ws_id.clone(), out.len());
                    out.push(BusyWorkspaceSummary {
                        workspace_id: ws_id,
                        name,
                        status,
                        activating: is_act,
                        pause_quiescing: is_pq,
                    });
                }
            } else if is_act || is_pq {
                index_by_id.insert(ws_id.clone(), out.len());
                out.push(BusyWorkspaceSummary {
                    workspace_id: ws_id.clone(),
                    name: ws_id,
                    status: if is_pq && !is_act {
                        WorkspaceStatus::Paused
                    } else {
                        WorkspaceStatus::Active
                    },
                    activating: is_act,
                    pause_quiescing: is_pq,
                });
            }
        }

        Ok(out)
    }

    pub(crate) async fn pause_active_items_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        now: &str,
    ) -> TaskFlowResult<u64> {
        let res = sqlx::query(
            r#"
            UPDATE task_items
            SET status = 'PAUSED', updated_at = ?
            WHERE workspace_id = ?
              AND status IN ('RUNNING', 'AWAITING_INPUT')
            "#,
        )
        .bind(now)
        .bind(workspace_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            self.recompute_rollup_tx_full(tx, workspace_id, false, false, false)
                .await?;
        }
        Ok(res.rows_affected())
    }

    pub fn is_workspace_control_activating(&self, workspace_id: &str) -> bool {
        self.control_activating_workspaces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(workspace_id)
            .copied()
            .unwrap_or(0)
            > 0
    }

    pub fn is_workspace_activating_on_node(
        &self,
        workspace_id: &str,
        assigned_node_id: Option<&str>,
    ) -> bool {
        if self.is_workspace_control_activating(workspace_id) {
            return true;
        }
        let Some(node_id) = assigned_node_id.map(str::trim).filter(|s| !s.is_empty()) else {
            return false;
        };
        self.heartbeat_activating_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(node_id)
            .is_some_and(|set| set.contains(workspace_id))
    }

    pub async fn has_inflight_migration(&self, workspace_id: &str) -> TaskFlowResult<bool> {
        let row: Option<(i64,)> = sqlx::query_as(
            r#"
            SELECT 1 FROM migration_orders
            WHERE workspace_id = ?
              AND phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.is_some())
    }

    fn hydrate_workspace_activating(&self, ws: &mut Workspace) {
        ws.activating = ws.assigned_node_id.is_some()
            && matches!(
                ws.status,
                WorkspaceStatus::Active
                    | WorkspaceStatus::AwaitingInput
                    | WorkspaceStatus::Idle
                    | WorkspaceStatus::Migrating
            )
            && self
                .is_workspace_activating_on_node(&ws.workspace_id, ws.assigned_node_id.as_deref());
    }

    pub async fn acquire_workspace_dispatch_lock(
        &self,
        workspace_id: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        acquire_per_workspace_mutex(&self.workspace_dispatch_locks, workspace_id).await
    }

    pub async fn acquire_workspace_turn_submit_lock(
        &self,
        workspace_id: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        acquire_per_workspace_mutex(&self.workspace_turn_submit_locks, workspace_id).await
    }

    pub async fn try_acquire_workspace_dispatch_lock(
        &self,
        workspace_id: &str,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        try_acquire_per_workspace_mutex(&self.workspace_dispatch_locks, workspace_id).await
    }

    pub async fn try_acquire_workspace_turn_submit_lock(
        &self,
        workspace_id: &str,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        try_acquire_per_workspace_mutex(&self.workspace_turn_submit_locks, workspace_id).await
    }

    pub fn acquire_review_eval_gate(&self, workspace_id: &str) -> ReviewEvalGateGuard {
        let mut map = self
            .review_eval_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() > 2048 {
            map.retain(|_, tx| Arc::strong_count(tx) > 1 || *tx.borrow() > 0);
        }
        let sender = map
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(watch::Sender::new(0)))
            .clone();
        sender.send_modify(|cnt| *cnt = cnt.saturating_add(1));
        ReviewEvalGateGuard {
            workspace_id: workspace_id.to_string(),
            sender,
        }
    }

    /// Atomically acquires the workspace review evaluation gate only when no evaluation is in flight.
    pub fn try_acquire_review_eval_gate_if_idle(
        &self,
        workspace_id: &str,
    ) -> Option<ReviewEvalGateGuard> {
        let mut map = self
            .review_eval_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() > 2048 {
            map.retain(|_, tx| Arc::strong_count(tx) > 1 || *tx.borrow() > 0);
        }
        let sender = map
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(watch::Sender::new(0)))
            .clone();
        if *sender.borrow() > 0 {
            return None;
        }
        sender.send_modify(|cnt| *cnt = cnt.saturating_add(1));
        Some(ReviewEvalGateGuard {
            workspace_id: workspace_id.to_string(),
            sender,
        })
    }

    pub fn is_review_eval_in_flight(&self, workspace_id: &str) -> bool {
        let map = self
            .review_eval_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.get(workspace_id).is_some_and(|tx| *tx.borrow() > 0)
    }

    pub async fn wait_review_eval_clear(
        &self,
        workspace_id: &str,
        timeout: std::time::Duration,
    ) -> bool {
        let mut rx = {
            let map = self
                .review_eval_gates
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(tx) = map.get(workspace_id) else {
                return true;
            };
            if *tx.borrow() == 0 {
                return true;
            }
            tx.subscribe()
        };
        if *rx.borrow_and_update() == 0 {
            return true;
        }
        tokio::time::timeout(timeout, rx.wait_for(|cnt| *cnt == 0))
            .await
            .is_ok_and(|res| res.is_ok())
    }

    pub fn acquire_post_commit_closure_gate(
        &self,
        workspace_id: &str,
    ) -> PostCommitClosureGateGuard {
        let mut map = self
            .post_commit_closure_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() > 2048 {
            map.retain(|_, tx| Arc::strong_count(tx) > 1 || *tx.borrow() > 0);
        }
        let sender = map
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(watch::Sender::new(0)))
            .clone();
        sender.send_modify(|cnt| *cnt = cnt.saturating_add(1));
        PostCommitClosureGateGuard {
            workspace_id: workspace_id.to_string(),
            sender,
        }
    }

    pub fn is_post_commit_closure_in_flight(&self, workspace_id: &str) -> bool {
        let map = self
            .post_commit_closure_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.get(workspace_id).is_some_and(|tx| *tx.borrow() > 0)
    }

    pub async fn wait_post_commit_closure_clear(
        &self,
        workspace_id: &str,
        timeout: std::time::Duration,
    ) -> bool {
        let mut rx = {
            let map = self
                .post_commit_closure_gates
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(tx) = map.get(workspace_id) else {
                return true;
            };
            if *tx.borrow() == 0 {
                return true;
            }
            tx.subscribe()
        };
        if *rx.borrow_and_update() == 0 {
            return true;
        }
        tokio::time::timeout(timeout, rx.wait_for(|cnt| *cnt == 0))
            .await
            .is_ok_and(|res| res.is_ok())
    }

    /// Waits for any in-flight review barrier evaluation to complete and acquires
    /// `workspace_dispatch_lock` without holding `dispatch_lock` while waiting on
    /// `review_eval_gates` (preventing AB-BA lock inversion with `review_orchestrator`).
    ///
    /// Returns `(dispatch_guard, review_eval_still_in_flight)`.
    pub async fn acquire_workspace_dispatch_lock_after_review_eval(
        &self,
        workspace_id: &str,
        timeout: std::time::Duration,
    ) -> (tokio::sync::OwnedMutexGuard<()>, bool) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if !rem.is_zero() {
                let _ = self.wait_review_eval_clear(workspace_id, rem).await;
            }
            let guard = self.acquire_workspace_dispatch_lock(workspace_id).await;
            if !self.is_review_eval_in_flight(workspace_id) {
                return (guard, false);
            }
            let rem_after = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem_after.is_zero() {
                return (guard, true);
            }
            drop(guard);
            let _ = self.wait_review_eval_clear(workspace_id, rem_after).await;
        }
    }

    pub fn subscribe_review_cycle_changes(&self) -> broadcast::Receiver<ReviewCycleChangeNotice> {
        self.review_cycle_events.subscribe()
    }

    pub fn subscribe_workspace_transition_changes(
        &self,
    ) -> broadcast::Receiver<WorkspaceTransitionNotice> {
        self.workspace_transition_events.subscribe()
    }

    pub fn acquire_workspace_transition_guard(
        &self,
        workspace_id: &str,
        kind: taskflow_proto::WorkspacePendingTransition,
    ) -> WorkspaceTransitionGuard {
        let token = NEXT_TRANSITION_TOKEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut g = self
            .post_commit_transitions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        g.entry(workspace_id.to_string())
            .or_default()
            .push((token, kind));
        WorkspaceTransitionGuard {
            map: self.post_commit_transitions.clone(),
            workspace_id: workspace_id.to_string(),
            token,
        }
    }

    pub fn mark_pre_checkpoint_transition(
        &self,
        workspace_id: &str,
        kind: taskflow_proto::WorkspacePendingTransition,
        ttl: std::time::Duration,
    ) {
        let mut g = self
            .pre_checkpoint_transitions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        if g.len() > 2048 {
            g.retain(|_, (_, exp)| *exp > now);
        }
        g.insert(workspace_id.to_string(), (kind, now + ttl));
    }

    pub fn clear_pre_checkpoint_transition(&self, workspace_id: &str) -> bool {
        let mut g = self
            .pre_checkpoint_transitions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        g.remove(workspace_id).is_some()
    }

    pub fn mark_pre_checkpoint_settlement(
        &self,
        workspace_id: &str,
        item_id: Option<&str>,
        epoch: i64,
        runtime_seq: u64,
        ttl: std::time::Duration,
    ) -> bool {
        let mut g = self
            .pre_checkpoint_settlements
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        if g.len() > 2048 {
            g.retain(|_, entry| entry.expires_at > now);
        }
        if let Some(prev) = g.get(workspace_id)
            && prev.expires_at > now
        {
            if (prev.epoch > 0 && epoch <= 0) || (epoch > 0 && prev.epoch > epoch) {
                return false;
            }
            if prev.epoch == epoch && runtime_seq > 0 && prev.runtime_seq > runtime_seq {
                return false;
            }
        }
        g.insert(
            workspace_id.to_string(),
            PreCheckpointSettlementEntry {
                item_id: item_id.map(str::to_string),
                epoch,
                runtime_seq,
                expires_at: now + ttl,
            },
        );
        true
    }

    pub fn clear_pre_checkpoint_settlement(&self, workspace_id: &str) -> bool {
        let removed = {
            let mut g = self
                .pre_checkpoint_settlements
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            g.remove(workspace_id).is_some()
        };
        if removed {
            self.pre_checkpoint_settlement_seq
                .send_modify(|seq| *seq = seq.wrapping_add(1));
        }
        removed
    }

    pub fn clear_pre_checkpoint_settlement_if_matching(
        &self,
        workspace_id: &str,
        item_id: Option<&str>,
        runtime_seq: Option<u64>,
    ) -> bool {
        let removed = {
            let mut g = self
                .pre_checkpoint_settlements
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let now = std::time::Instant::now();
            match g.get(workspace_id) {
                Some(entry) if entry.expires_at <= now => {
                    g.remove(workspace_id);
                    false
                }
                Some(entry)
                    if entry.item_id.as_deref() == item_id
                        && runtime_seq.is_none_or(|seq| entry.runtime_seq == seq) =>
                {
                    g.remove(workspace_id);
                    true
                }
                _ => false,
            }
        };
        if removed {
            self.pre_checkpoint_settlement_seq
                .send_modify(|seq| *seq = seq.wrapping_add(1));
        }
        removed
    }

    pub fn clear_pre_checkpoint_settlement_for_report(
        &self,
        workspace_id: &str,
        item_id: Option<&str>,
        has_ws_status: bool,
        epoch: i64,
        runtime_seq: u64,
    ) -> bool {
        let removed = {
            let mut g = self
                .pre_checkpoint_settlements
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let now = std::time::Instant::now();
            match g.get(workspace_id) {
                Some(entry) if entry.expires_at <= now => {
                    g.remove(workspace_id);
                    false
                }
                Some(entry) => {
                    if epoch > 0 && entry.epoch > epoch {
                        false
                    } else if epoch > 0 && epoch > entry.epoch {
                        g.remove(workspace_id);
                        true
                    } else if (entry.item_id.is_some()
                        && ((item_id.is_some() && entry.item_id.as_deref() != item_id)
                            || (item_id.is_none() && !has_ws_status)))
                        || (entry.runtime_seq > 0
                            && (runtime_seq == 0 || runtime_seq <= entry.runtime_seq))
                    {
                        false
                    } else {
                        g.remove(workspace_id);
                        true
                    }
                }
                None => false,
            }
        };
        if removed {
            self.pre_checkpoint_settlement_seq
                .send_modify(|seq| *seq = seq.wrapping_add(1));
        }
        removed
    }

    pub fn clear_pre_checkpoint_settlement_for_state_commit(
        &self,
        workspace_id: &str,
        trigger_item_id: Option<&str>,
        epoch: i64,
        runtime_seq: u64,
    ) -> bool {
        let removed = {
            let mut g = self
                .pre_checkpoint_settlements
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let now = std::time::Instant::now();
            match g.get(workspace_id) {
                Some(entry) if entry.expires_at <= now => {
                    g.remove(workspace_id);
                    false
                }
                Some(entry) => {
                    if epoch > 0 && entry.epoch > epoch {
                        false
                    } else if epoch > 0 && epoch > entry.epoch {
                        g.remove(workspace_id);
                        true
                    } else if (entry.item_id.is_some()
                        && entry.item_id.as_deref() != trigger_item_id)
                        || (entry.runtime_seq > 0
                            && runtime_seq > 0
                            && runtime_seq < entry.runtime_seq)
                    {
                        false
                    } else {
                        g.remove(workspace_id);
                        true
                    }
                }
                None => false,
            }
        };
        if removed {
            self.pre_checkpoint_settlement_seq
                .send_modify(|seq| *seq = seq.wrapping_add(1));
        }
        removed
    }

    pub fn is_pre_checkpoint_settlement_in_flight(&self, workspace_id: &str) -> bool {
        let mut g = self
            .pre_checkpoint_settlements
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        match g.get(workspace_id) {
            Some(entry) if entry.expires_at > now => true,
            Some(_) => {
                g.remove(workspace_id);
                false
            }
            None => false,
        }
    }

    pub fn is_workspace_post_turn_closure_in_flight(&self, workspace_id: &str) -> bool {
        self.is_review_eval_in_flight(workspace_id)
            || self.is_post_commit_closure_in_flight(workspace_id)
            || self.is_pre_checkpoint_settlement_in_flight(workspace_id)
    }

    pub async fn wait_pre_checkpoint_settlement_clear(
        &self,
        workspace_id: &str,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut rx = self.pre_checkpoint_settlement_seq.subscribe();
        loop {
            let _ = rx.borrow_and_update();
            let rem_ttl = {
                let mut g = self
                    .pre_checkpoint_settlements
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let now = std::time::Instant::now();
                match g.get(workspace_id) {
                    Some(entry) if entry.expires_at > now => entry.expires_at - now,
                    Some(_) => {
                        g.remove(workspace_id);
                        return true;
                    }
                    None => return true,
                }
            };
            let rem_wait = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem_wait.is_zero() {
                return false;
            }
            let sleep_for = rem_wait.min(rem_ttl);
            match tokio::time::timeout(sleep_for, rx.changed()).await {
                Ok(Ok(())) | Err(_) => continue,
                Ok(Err(_)) => return !self.is_pre_checkpoint_settlement_in_flight(workspace_id),
            }
        }
    }

    pub async fn wait_workspace_post_turn_closure_clear(
        &self,
        workspace_id: &str,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if !self.is_workspace_post_turn_closure_in_flight(workspace_id) {
                return true;
            }
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return false;
            }
            if self.is_pre_checkpoint_settlement_in_flight(workspace_id)
                && !self
                    .wait_pre_checkpoint_settlement_clear(workspace_id, rem)
                    .await
            {
                return false;
            }
            let rem2 = deadline.saturating_duration_since(tokio::time::Instant::now());
            if self.is_review_eval_in_flight(workspace_id)
                && (rem2.is_zero() || !self.wait_review_eval_clear(workspace_id, rem2).await)
            {
                return false;
            }
            let rem3 = deadline.saturating_duration_since(tokio::time::Instant::now());
            if self.is_post_commit_closure_in_flight(workspace_id)
                && (rem3.is_zero()
                    || !self
                        .wait_post_commit_closure_clear(workspace_id, rem3)
                        .await)
            {
                return false;
            }
        }
    }

    pub async fn acquire_workspace_dispatch_lock_after_post_turn_closure(
        &self,
        workspace_id: &str,
        timeout: std::time::Duration,
    ) -> (tokio::sync::OwnedMutexGuard<()>, bool) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if !rem.is_zero() {
                let _ = self
                    .wait_workspace_post_turn_closure_clear(workspace_id, rem)
                    .await;
            }
            let guard = self.acquire_workspace_dispatch_lock(workspace_id).await;
            if !self.is_workspace_post_turn_closure_in_flight(workspace_id) {
                return (guard, false);
            }
            let rem_after = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem_after.is_zero() {
                return (guard, true);
            }
            drop(guard);
            let _ = self
                .wait_workspace_post_turn_closure_clear(workspace_id, rem_after)
                .await;
        }
    }

    fn active_post_commit_transition(
        &self,
        workspace_id: &str,
    ) -> Option<taskflow_proto::WorkspacePendingTransition> {
        let g = self
            .post_commit_transitions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        g.get(workspace_id)
            .and_then(|entries| pick_highest_transition_priority(entries))
    }

    fn active_pre_checkpoint_transition(
        &self,
        workspace_id: &str,
    ) -> Option<taskflow_proto::WorkspacePendingTransition> {
        let mut g = self
            .pre_checkpoint_transitions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        match g.get(workspace_id).copied() {
            Some((kind, exp)) if exp > now => Some(kind),
            Some(_) => {
                g.remove(workspace_id);
                None
            }
            None => None,
        }
    }

    pub async fn compute_workspace_pending_transition(
        &self,
        ws: &Workspace,
    ) -> Option<taskflow_proto::WorkspacePendingTransition> {
        use taskflow_proto::WorkspacePendingTransition as T;
        if ws.status != WorkspaceStatus::Idle {
            return None;
        }
        // 1. Persisted blocking review cycle (most specific).
        if let Ok(Some(cycle)) = self.get_blocking_review_cycle(&ws.workspace_id).await
            && let Some(t) = T::from_blocking_review_cycle(&cycle)
        {
            return Some(t);
        }
        // 2. Active post-commit or pre-checkpoint transition markers (PendingReview > EvaluatingReview > SwitchingTask).
        let post_tr = self.active_post_commit_transition(&ws.workspace_id);
        let pre_tr = self.active_pre_checkpoint_transition(&ws.workspace_id);
        if post_tr == Some(T::PendingReview) || pre_tr == Some(T::PendingReview) {
            return Some(T::PendingReview);
        }
        if self.is_review_eval_in_flight(&ws.workspace_id)
            || post_tr == Some(T::EvaluatingReview)
            || pre_tr == Some(T::EvaluatingReview)
        {
            return Some(T::EvaluatingReview);
        }
        // 3. Active Stage 2 dispatch or pre-checkpoint task-switch grace window.
        if post_tr == Some(T::SwitchingTask) || pre_tr == Some(T::SwitchingTask) {
            return Some(T::SwitchingTask);
        }
        // 4. Persisted queued ACP turns waiting to drain.
        if self
            .has_workspace_queued_turns(&ws.workspace_id, false, true)
            .await
            .unwrap_or(false)
        {
            return Some(T::SwitchingTask);
        }
        // 5. Dependency-satisfied auto-dispatchable task item (auto_dispatch=true).
        if let Ok(Some(exec_type)) = self
            .next_auto_dispatchable_item_exec_type(&ws.workspace_id)
            .await
        {
            if exec_type == "ACP_REVIEW" {
                return Some(T::PendingReview);
            }
            return Some(T::SwitchingTask);
        }
        None
    }

    pub async fn hydrate_workspaces_pending_transitions(&self, workspaces: &mut [Workspace]) {
        use taskflow_proto::WorkspacePendingTransition as T;
        let idle_indices: Vec<usize> = workspaces
            .iter()
            .enumerate()
            .filter_map(|(idx, ws)| (ws.status == WorkspaceStatus::Idle).then_some(idx))
            .collect();
        if idle_indices.is_empty() {
            return;
        }
        let idle_ids: Vec<String> = idle_indices
            .iter()
            .map(|&idx| workspaces[idx].workspace_id.clone())
            .collect();

        // Batch-fetch blocking review cycles, queued turn workspace IDs, and workspaces with PENDING/READY items.
        let mut blocking_by_ws: HashMap<String, T> = HashMap::new();
        {
            let mut qb: sqlx::QueryBuilder<Sqlite> = sqlx::QueryBuilder::new(
                "SELECT workspace_id, status, barrier_released FROM workspace_review_cycles WHERE (status IN ('PENDING_REVIEW', 'REVIEWING', 'PENDING_REMEDIATE', 'REMEDIATING', 'REVERIFYING') OR (status = 'AWAITING_HUMAN' AND barrier_released = 0)) AND workspace_id IN (",
            );
            let mut sep = qb.separated(", ");
            for id in &idle_ids {
                sep.push_bind(id);
            }
            sep.push_unseparated(")");
            if let Ok(rows) = qb
                .build_query_as::<(String, String, i64)>()
                .fetch_all(&self.pool)
                .await
            {
                for (ws_id, status_raw, barrier_rel) in rows {
                    if let Some(st) = taskflow_proto::WorkspaceReviewCycleStatus::parse(&status_raw)
                        && st.is_blocking_queue(barrier_rel != 0)
                    {
                        let mapped = match st {
                            taskflow_proto::WorkspaceReviewCycleStatus::PendingReview => {
                                Some(T::PendingReview)
                            }
                            taskflow_proto::WorkspaceReviewCycleStatus::Reviewing
                            | taskflow_proto::WorkspaceReviewCycleStatus::Reverifying => {
                                Some(T::Reviewing)
                            }
                            taskflow_proto::WorkspaceReviewCycleStatus::PendingRemediate
                            | taskflow_proto::WorkspaceReviewCycleStatus::Remediating => {
                                Some(T::Remediating)
                            }
                            taskflow_proto::WorkspaceReviewCycleStatus::AwaitingHuman => {
                                Some(T::AwaitingReviewDecision)
                            }
                            taskflow_proto::WorkspaceReviewCycleStatus::Passed
                            | taskflow_proto::WorkspaceReviewCycleStatus::CancelledByUser
                            | taskflow_proto::WorkspaceReviewCycleStatus::Failed => None,
                        };
                        if let Some(t) = mapped {
                            blocking_by_ws.insert(ws_id, t);
                        }
                    }
                }
            }
        }

        let mut queued_ws_ids: HashSet<String> = HashSet::new();
        {
            let mut qb: sqlx::QueryBuilder<Sqlite> = sqlx::QueryBuilder::new(
                "SELECT DISTINCT workspace_id FROM workspace_queued_turns WHERE status IN ('QUEUED', 'DISPATCHING') AND workspace_id IN (",
            );
            let mut sep = qb.separated(", ");
            for id in &idle_ids {
                sep.push_bind(id);
            }
            sep.push_unseparated(")");
            if let Ok(rows) = qb.build_query_as::<(String,)>().fetch_all(&self.pool).await {
                for (ws_id,) in rows {
                    queued_ws_ids.insert(ws_id);
                }
            }
        }

        let mut candidate_item_ws_ids: HashSet<String> = HashSet::new();
        {
            let mut qb: sqlx::QueryBuilder<Sqlite> = sqlx::QueryBuilder::new(
                "SELECT DISTINCT workspace_id FROM task_items WHERE status IN ('PENDING', 'READY') AND workspace_id IN (",
            );
            let mut sep = qb.separated(", ");
            for id in &idle_ids {
                sep.push_bind(id);
            }
            sep.push_unseparated(")");
            if let Ok(rows) = qb.build_query_as::<(String,)>().fetch_all(&self.pool).await {
                for (ws_id,) in rows {
                    candidate_item_ws_ids.insert(ws_id);
                }
            }
        }

        for idx in idle_indices {
            let ws_id = workspaces[idx].workspace_id.clone();
            if let Some(t) = blocking_by_ws.get(&ws_id).copied() {
                workspaces[idx].pending_transition = Some(t);
                continue;
            }
            let post_tr = self.active_post_commit_transition(&ws_id);
            let pre_tr = self.active_pre_checkpoint_transition(&ws_id);
            if post_tr == Some(T::PendingReview) || pre_tr == Some(T::PendingReview) {
                workspaces[idx].pending_transition = Some(T::PendingReview);
                continue;
            }
            if self.is_review_eval_in_flight(&ws_id)
                || post_tr == Some(T::EvaluatingReview)
                || pre_tr == Some(T::EvaluatingReview)
            {
                workspaces[idx].pending_transition = Some(T::EvaluatingReview);
                continue;
            }
            if post_tr == Some(T::SwitchingTask) || pre_tr == Some(T::SwitchingTask) {
                workspaces[idx].pending_transition = Some(T::SwitchingTask);
                continue;
            }
            if queued_ws_ids.contains(&ws_id) {
                workspaces[idx].pending_transition = Some(T::SwitchingTask);
                continue;
            }
            if candidate_item_ws_ids.contains(&ws_id)
                && let Ok(Some(exec_type)) =
                    self.next_auto_dispatchable_item_exec_type(&ws_id).await
            {
                workspaces[idx].pending_transition = Some(if exec_type == "ACP_REVIEW" {
                    T::PendingReview
                } else {
                    T::SwitchingTask
                });
                continue;
            }
            workspaces[idx].pending_transition = None;
        }
    }

    pub async fn emit_workspace_transition_snapshot(&self, workspace_id: &str) {
        if let Ok(ws) = self.get_workspace(workspace_id).await {
            let _ = self
                .workspace_transition_events
                .send(WorkspaceTransitionNotice {
                    workspace_id: ws.workspace_id,
                    epoch: ws.current_epoch,
                    workspace_status: ws.status,
                    pending_transition: ws.pending_transition,
                    transition_updated: true,
                    subsessions_updated: false,
                    timestamp: now_utc_str(),
                });
        }
    }

    pub async fn emit_workspace_subsessions_updated(&self, workspace_id: &str) {
        if let Ok(ws) = self.get_workspace(workspace_id).await {
            let _ = self
                .workspace_transition_events
                .send(WorkspaceTransitionNotice {
                    workspace_id: ws.workspace_id,
                    epoch: ws.current_epoch,
                    workspace_status: ws.status,
                    pending_transition: ws.pending_transition,
                    transition_updated: false,
                    subsessions_updated: true,
                    timestamp: now_utc_str(),
                });
        }
    }

    pub fn lookup_recent_dispatched_turn_idem(
        &self,
        workspace_id: &str,
        idempotency_key: &str,
    ) -> Option<SubmitWorkspaceTurnResponse> {
        let key = (workspace_id.to_string(), idempotency_key.to_string());
        let Ok(mut guard) = self.recent_dispatched_turn_idem.lock() else {
            return None;
        };
        let now = std::time::Instant::now();
        if let Some((resp, recorded_at)) = guard.get(&key) {
            if now.duration_since(*recorded_at).as_secs() <= RECENT_TURN_IDEM_TTL_SECS {
                return Some(resp.clone());
            }
            guard.remove(&key);
        }
        None
    }

    pub fn record_recent_dispatched_turn_idem(
        &self,
        workspace_id: &str,
        idempotency_key: &str,
        resp: &SubmitWorkspaceTurnResponse,
    ) {
        let Ok(mut guard) = self.recent_dispatched_turn_idem.lock() else {
            return;
        };
        let now = std::time::Instant::now();
        guard.retain(|_, (_, ts)| now.duration_since(*ts).as_secs() <= RECENT_TURN_IDEM_TTL_SECS);
        if guard.len() >= RECENT_TURN_IDEM_MAX_ENTRIES
            && let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(k, _)| k.clone())
        {
            guard.remove(&oldest_key);
        }
        guard.insert(
            (workspace_id.to_string(), idempotency_key.to_string()),
            (resp.clone(), now),
        );
    }

    pub fn evict_recent_dispatched_turn_idem(&self, workspace_id: &str, idempotency_key: &str) {
        if let Ok(mut guard) = self.recent_dispatched_turn_idem.lock() {
            guard.remove(&(workspace_id.to_string(), idempotency_key.to_string()));
        }
    }

    pub async fn recover_dispatching_workspace_queued_turns(&self) -> TaskFlowResult<u64> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            "UPDATE workspace_queued_turns SET status = 'QUEUED', updated_at = ? WHERE status = 'DISPATCHING'",
        )
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn recover_stale_dispatching_workspace_queued_turns(
        &self,
        stale_after_secs: i64,
    ) -> TaskFlowResult<u64> {
        let secs = stale_after_secs.max(1);
        let cutoff = (Utc::now() - chrono::Duration::seconds(secs))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            "UPDATE workspace_queued_turns SET status = 'QUEUED', updated_at = ? WHERE status = 'DISPATCHING' AND updated_at <= ?",
        )
        .bind(&now)
        .bind(&cutoff)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub(crate) async fn begin_read(&self) -> TaskFlowResult<sqlx::Transaction<'_, Sqlite>> {
        self.pool.begin().await.map_err(db_err)
    }

    pub(crate) async fn begin_write(&self) -> TaskFlowResult<sqlx::Transaction<'_, Sqlite>> {
        self.pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Derives a workspace-scoped orchestrator token so `"main"` sessions can manage
    /// controlled sub-sessions inside their own workspace without cluster admin credentials.
    pub fn derive_orchestrator_token(&self, workspace_id: &str) -> String {
        self.master_key.derive_orchestrator_token(workspace_id)
    }

    /// Verifies a workspace-scoped orchestrator token in constant time.
    pub fn verify_orchestrator_token(&self, workspace_id: &str, candidate: &str) -> bool {
        self.master_key
            .verify_orchestrator_token(workspace_id, candidate)
    }

    // -------------------------------------------------------------------------
    // Worker Nodes & Heartbeat
    // -------------------------------------------------------------------------

    pub async fn list_nodes(&self) -> TaskFlowResult<Vec<WorkerNodeView>> {
        let rows: Vec<NodeRow> = sqlx::query_as(&format!(
            "{NODE_SELECT} ORDER BY created_at ASC, node_id ASC"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        let mut views = Vec::with_capacity(rows.len());
        for row in rows {
            let node = row.into_model()?;
            views.push(self.enrich_node_view(node).await?);
        }
        Ok(views)
    }

    pub async fn get_node(&self, node_id: &str) -> TaskFlowResult<WorkerNodeView> {
        let row: Option<NodeRow> = sqlx::query_as(&format!("{NODE_SELECT} WHERE node_id = ?"))
            .bind(node_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        let node = row
            .ok_or_else(|| TaskFlowError::NotFound(format!("node {node_id} not found")))?
            .into_model()?;
        self.enrich_node_view(node).await
    }

    async fn enrich_node_view(&self, node: WorkerNode) -> TaskFlowResult<WorkerNodeView> {
        let (used_slots, hosted_count): (i64, i64) = sqlx::query_as(
            r#"
            SELECT COALESCE(SUM(required_slots), 0), COUNT(*)
            FROM workspaces
            WHERE assigned_node_id = ? AND status NOT IN ('UNBOUND', 'COMPLETED', 'PAUSED')
            "#,
        )
        .bind(&node.node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;

        let busy_count = self
            .list_busy_workspaces_for_node(&node.node_id)
            .await?
            .len() as i64;

        let reserved_slots: i64 = sqlx::query_as::<_, (i64,)>(RESERVED_SLOTS_SQL)
            .bind(&node.node_id)
            .bind(&node.node_id)
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)?
            .0;

        Ok(build_worker_node_view(
            node,
            used_slots,
            reserved_slots,
            hosted_count,
            busy_count,
        ))
    }

    async fn enrich_node_view_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        node: WorkerNode,
    ) -> TaskFlowResult<WorkerNodeView> {
        let (used_slots, hosted_count): (i64, i64) = sqlx::query_as(
            r#"
            SELECT COALESCE(SUM(required_slots), 0), COUNT(*)
            FROM workspaces
            WHERE assigned_node_id = ? AND status NOT IN ('UNBOUND', 'COMPLETED', 'PAUSED')
            "#,
        )
        .bind(&node.node_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;

        let busy_count = self
            .list_busy_workspaces_conn(tx, &node.node_id)
            .await?
            .len() as i64;

        let reserved_slots: i64 = sqlx::query_as::<_, (i64,)>(RESERVED_SLOTS_SQL)
            .bind(&node.node_id)
            .bind(&node.node_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(db_err)?
            .0;

        Ok(build_worker_node_view(
            node,
            used_slots,
            reserved_slots,
            hosted_count,
            busy_count,
        ))
    }

    pub async fn upsert_node(&self, req: CreateNodeRequest) -> TaskFlowResult<WorkerNodeView> {
        let name = req.name.trim().to_string();
        let endpoint = req.endpoint.trim().to_string();
        if name.is_empty() || endpoint.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "node name and endpoint are required".into(),
            ));
        }
        if req.max_slots < 1 {
            return Err(TaskFlowError::InvalidRequest(
                "max_slots must be >= 1".into(),
            ));
        }

        let node_id = req
            .node_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("node-{}", &Uuid::new_v4().simple().to_string()[..8]));
        let tags_json =
            serde_json::to_string(&req.capability_tags).unwrap_or_else(|_| "[]".to_string());
        let now = now_utc_str();

        let conflict: Option<(String,)> =
            sqlx::query_as("SELECT node_id FROM worker_nodes WHERE endpoint = ? AND node_id != ?")
                .bind(&endpoint)
                .bind(&node_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        if let Some((other_id,)) = conflict {
            return Err(TaskFlowError::Conflict(format!(
                "endpoint {endpoint} already registered by {other_id}"
            )));
        }

        let existing: Option<(String,)> =
            sqlx::query_as("SELECT node_id FROM worker_nodes WHERE node_id = ?")
                .bind(&node_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;

        let host_info_opt_json = req
            .host_info
            .as_ref()
            .and_then(|info| serde_json::to_string(info).ok());
        let data_roots_opt_json = req
            .host_info
            .as_ref()
            .and_then(|info| serde_json::to_string(&info.data_roots).ok());

        if existing.is_some() {
            if let Some(ref host_json) = host_info_opt_json {
                let data_roots_json = data_roots_opt_json.as_deref().unwrap_or("[]");
                sqlx::query(
                    r#"
                    UPDATE worker_nodes
                    SET name = ?, endpoint = ?, zone = ?, capability_tags_json = ?,
                        max_slots = ?, disk_total_mb = ?, disk_used_mb = ?,
                        admin_status = CASE WHEN admin_status = 'OFFLINE' THEN 'ONLINE' ELSE admin_status END,
                        health_status = 'HEALTHY', last_report_seq = 0, last_heartbeat_at = ?, host_info_json = ?, data_roots_json = ?
                    WHERE node_id = ?
                    "#,
                )
                .bind(&name)
                .bind(&endpoint)
                .bind(&req.zone)
                .bind(&tags_json)
                .bind(req.max_slots)
                .bind(req.disk_total_mb)
                .bind(req.disk_used_mb)
                .bind(&now)
                .bind(host_json)
                .bind(data_roots_json)
                .bind(&node_id)
                .execute(&self.pool)
                .await
                .map_err(db_err)?;
            } else {
                sqlx::query(
                    r#"
                    UPDATE worker_nodes
                    SET name = ?, endpoint = ?, zone = ?, capability_tags_json = ?,
                        max_slots = ?, disk_total_mb = ?, disk_used_mb = ?,
                        admin_status = CASE WHEN admin_status = 'OFFLINE' THEN 'ONLINE' ELSE admin_status END,
                        health_status = 'HEALTHY', last_report_seq = 0, last_heartbeat_at = ?
                    WHERE node_id = ?
                    "#,
                )
                .bind(&name)
                .bind(&endpoint)
                .bind(&req.zone)
                .bind(&tags_json)
                .bind(req.max_slots)
                .bind(req.disk_total_mb)
                .bind(req.disk_used_mb)
                .bind(&now)
                .bind(&node_id)
                .execute(&self.pool)
                .await
                .map_err(db_err)?;
            }
        } else {
            let insert_host_json = host_info_opt_json.unwrap_or_else(|| "{}".to_string());
            let insert_roots_json = data_roots_opt_json.unwrap_or_else(|| "[]".to_string());
            sqlx::query(
                r#"
                INSERT INTO worker_nodes (
                    node_id, name, endpoint, zone, capability_tags_json, max_slots,
                    disk_total_mb, disk_used_mb, admin_status, health_status, last_heartbeat_at, created_at,
                    host_info_json, data_roots_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ONLINE', 'HEALTHY', ?, ?, ?, ?)
                "#,
            )
            .bind(&node_id)
            .bind(&name)
            .bind(&endpoint)
            .bind(&req.zone)
            .bind(&tags_json)
            .bind(req.max_slots)
            .bind(req.disk_total_mb)
            .bind(req.disk_used_mb)
            .bind(&now)
            .bind(&now)
            .bind(&insert_host_json)
            .bind(&insert_roots_json)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        }

        self.get_node(&node_id).await
    }

    pub async fn patch_node(
        &self,
        node_id: &str,
        req: PatchNodeRequest,
    ) -> TaskFlowResult<WorkerNodeView> {
        let (view, active_workspaces) = self
            .patch_node_returning_active_workspaces(node_id, req)
            .await?;
        if view.node.admin_status == NodeAdminStatus::Offline && !active_workspaces.is_empty() {
            let now = now_utc_str();
            let mut tx = self.begin_write().await?;
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = 'PAUSED', pending_interaction_json = NULL, node_synced_resource_digest = NULL, updated_at = ?, version = version + 1
                WHERE assigned_node_id = ? AND status IN ('ACTIVE', 'AWAITING_INPUT', 'IDLE')
                "#,
            )
            .bind(&now)
            .bind(node_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            for ws in &active_workspaces {
                self.pause_active_items_tx(&mut tx, &ws.workspace_id, &now)
                    .await?;
            }
            tx.commit().await.map_err(db_err)?;
            return self.get_node(node_id).await;
        }
        Ok(view)
    }

    pub async fn patch_node_returning_active_workspaces(
        &self,
        node_id: &str,
        req: PatchNodeRequest,
    ) -> TaskFlowResult<(WorkerNodeView, Vec<Workspace>)> {
        let _slot_guard = self.slot_alloc_lock.lock().await;
        let view = self.get_node(node_id).await?;
        if let Some(new_max) = req.max_slots {
            if new_max < 1 {
                return Err(TaskFlowError::InvalidRequest(
                    "max_slots must be >= 1".into(),
                ));
            }
            if new_max < view.used_slots + view.reserved_slots {
                return Err(TaskFlowError::InsufficientSlots(format!(
                    "cannot lower max_slots ({new_max}) below currently used/reserved slots ({})",
                    view.used_slots + view.reserved_slots
                )));
            }
        }

        let name = req.name.unwrap_or(view.node.name);
        let zone = req.zone.unwrap_or(view.node.zone);
        let tags_json =
            serde_json::to_string(&req.capability_tags.unwrap_or(view.node.capability_tags))
                .unwrap_or_else(|_| "[]".to_string());
        let max_slots = req.max_slots.unwrap_or(view.node.max_slots);
        let admin_status = req.admin_status.unwrap_or(view.node.admin_status);

        sqlx::query(
            r#"
            UPDATE worker_nodes
            SET name = ?, zone = ?, capability_tags_json = ?, max_slots = ?, admin_status = ?
            WHERE node_id = ?
            "#,
        )
        .bind(&name)
        .bind(&zone)
        .bind(&tags_json)
        .bind(max_slots)
        .bind(admin_status.as_str())
        .bind(node_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        let active_workspaces = if admin_status == NodeAdminStatus::Offline {
            let rows: Vec<WorkspaceRow> = sqlx::query_as(&format!(
                "{WORKSPACE_SELECT} WHERE assigned_node_id = ? AND status IN ('ACTIVE', 'AWAITING_INPUT', 'IDLE')"
            ))
            .bind(node_id)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
            let mut active_workspaces = rows
                .into_iter()
                .map(|row| {
                    let mut ws = row.into_model()?;
                    self.hydrate_workspace_activating(&mut ws);
                    Ok(ws)
                })
                .collect::<TaskFlowResult<Vec<_>>>()?;
            self.hydrate_workspaces_pending_transitions(&mut active_workspaces)
                .await;
            active_workspaces
        } else {
            Vec::new()
        };

        let updated_view = self.get_node(node_id).await?;
        Ok((updated_view, active_workspaces))
    }

    pub async fn delete_node(&self, node_id: &str) -> TaskFlowResult<()> {
        let view = self.get_node(node_id).await?;
        if view.hosted_workspace_count > 0 {
            return Err(TaskFlowError::Conflict(format!(
                "node {node_id} still hosts {} active workspaces; migrate or unbind them first",
                view.hosted_workspace_count
            )));
        }
        sqlx::query("DELETE FROM worker_nodes WHERE node_id = ?")
            .bind(node_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        self.heartbeat_activating_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(node_id);
        self.control_pause_quiescing_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(node_id);
        self.heartbeat_pause_quiescing_by_node
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(node_id);
        Ok(())
    }

    pub async fn sync_node_agent_profiles(
        &self,
        node_id: &str,
        profiles: &[AgentProfileInfo],
        updated_at: Option<&str>,
    ) -> TaskFlowResult<WorkerNodeView> {
        let mut tx = self.begin_write().await?;
        let node_row: Option<NodeRow> = sqlx::query_as(&format!("{NODE_SELECT} WHERE node_id = ?"))
            .bind(node_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
        let mut node = node_row
            .ok_or_else(|| TaskFlowError::NotFound(format!("node {node_id} not found")))?
            .into_model()?;
        if is_incoming_profiles_stale(
            node.host_info.agent_profiles_updated_at.as_deref(),
            updated_at,
        ) {
            tx.commit().await.map_err(db_err)?;
            return self.get_node(node_id).await;
        }
        node.host_info.agent_profiles = profiles.to_vec();
        node.host_info.agent_profiles_authoritative = true;
        if let Some(ts) = updated_at.map(str::trim).filter(|s| !s.is_empty()) {
            node.host_info.agent_profiles_updated_at = Some(ts.to_string());
        }
        let reconciled_tags = reconcile_acp_capability_tags(&node.capability_tags, profiles);
        let tags_json =
            serde_json::to_string(&reconciled_tags).unwrap_or_else(|_| "[]".to_string());
        let host_json = serde_json::to_string(&node.host_info).unwrap_or_else(|_| "{}".to_string());
        sqlx::query(
            "UPDATE worker_nodes SET host_info_json = ?, capability_tags_json = ? WHERE node_id = ?",
        )
        .bind(&host_json)
        .bind(&tags_json)
        .bind(node_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        self.get_node(node_id).await
    }

    pub async fn record_heartbeat(
        &self,
        node_id: &str,
        req: NodeHeartbeatRequest,
    ) -> TaskFlowResult<HeartbeatOutcome> {
        let mut tx = self.begin_write().await?;

        let node_row: Option<NodeRow> = sqlx::query_as(&format!("{NODE_SELECT} WHERE node_id = ?"))
            .bind(node_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let node = node_row
            .ok_or_else(|| TaskFlowError::NotFound(format!("node {node_id} not found")))?
            .into_model()?;

        if req.report_seq < node.last_report_seq {
            tx.commit().await.map_err(db_err)?;
            return Ok(HeartbeatOutcome {
                response: NodeHeartbeatResponse {
                    accepted: false,
                    ignored_stale: true,
                    fenced_workspace_ids: vec![],
                    completed_migrations: vec![],
                },
                gc_targets: vec![],
                resource_drift_workspace_ids: vec![],
                shared_context_drift_workspace_ids: vec![],
                metadata_drift_workspace_ids: vec![],
            });
        }

        let now = now_utc_str();
        if let Some(ref info) = req.host_info {
            let mut merged_info = info.clone();
            let is_non_auth_empty =
                !merged_info.agent_profiles_authoritative && merged_info.agent_profiles.is_empty();
            let is_unversioned_non_auth_against_auth = !merged_info.agent_profiles_authoritative
                && merged_info.agent_profiles_updated_at.is_none()
                && node.host_info.agent_profiles_authoritative;
            let is_stale_profiles = is_incoming_profiles_stale(
                node.host_info.agent_profiles_updated_at.as_deref(),
                merged_info.agent_profiles_updated_at.as_deref(),
            );
            let preserve_existing_profiles =
                is_non_auth_empty || is_unversioned_non_auth_against_auth || is_stale_profiles;
            if preserve_existing_profiles {
                merged_info.agent_profiles = node.host_info.agent_profiles.clone();
                merged_info.agent_profiles_authoritative =
                    node.host_info.agent_profiles_authoritative;
                merged_info.agent_profiles_updated_at =
                    node.host_info.agent_profiles_updated_at.clone();
            }
            let host_json =
                serde_json::to_string(&merged_info).unwrap_or_else(|_| "{}".to_string());
            let data_roots_json =
                serde_json::to_string(&merged_info.data_roots).unwrap_or_else(|_| "[]".to_string());
            let should_reconcile_tags = !preserve_existing_profiles
                && (merged_info.agent_profiles_authoritative
                    || !merged_info.agent_profiles.is_empty());
            if should_reconcile_tags {
                let reconciled_tags = reconcile_acp_capability_tags(
                    &node.capability_tags,
                    &merged_info.agent_profiles,
                );
                let tags_json =
                    serde_json::to_string(&reconciled_tags).unwrap_or_else(|_| "[]".to_string());
                sqlx::query(
                    r#"
                    UPDATE worker_nodes
                    SET cpu_usage_pct = ?, mem_usage_pct = ?, disk_total_mb = ?, disk_used_mb = ?,
                        health_status = 'HEALTHY', last_report_seq = ?, last_heartbeat_at = ?,
                        host_info_json = ?, data_roots_json = ?, capability_tags_json = ?
                    WHERE node_id = ?
                    "#,
                )
                .bind(req.cpu_usage_pct)
                .bind(req.mem_usage_pct)
                .bind(req.disk_total_mb)
                .bind(req.disk_used_mb)
                .bind(req.report_seq)
                .bind(&now)
                .bind(&host_json)
                .bind(&data_roots_json)
                .bind(&tags_json)
                .bind(node_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            } else {
                sqlx::query(
                    r#"
                    UPDATE worker_nodes
                    SET cpu_usage_pct = ?, mem_usage_pct = ?, disk_total_mb = ?, disk_used_mb = ?,
                        health_status = 'HEALTHY', last_report_seq = ?, last_heartbeat_at = ?,
                        host_info_json = ?, data_roots_json = ?
                    WHERE node_id = ?
                    "#,
                )
                .bind(req.cpu_usage_pct)
                .bind(req.mem_usage_pct)
                .bind(req.disk_total_mb)
                .bind(req.disk_used_mb)
                .bind(req.report_seq)
                .bind(&now)
                .bind(&host_json)
                .bind(&data_roots_json)
                .bind(node_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
        } else {
            sqlx::query(
                r#"
                UPDATE worker_nodes
                SET cpu_usage_pct = ?, mem_usage_pct = ?, disk_total_mb = ?, disk_used_mb = ?,
                    health_status = 'HEALTHY', last_report_seq = ?, last_heartbeat_at = ?
                WHERE node_id = ?
                "#,
            )
            .bind(req.cpu_usage_pct)
            .bind(req.mem_usage_pct)
            .bind(req.disk_total_mb)
            .bind(req.disk_used_mb)
            .bind(req.report_seq)
            .bind(&now)
            .bind(node_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        let mut fenced_workspace_ids = Vec::new();
        let mut completed_migrations = Vec::new();
        let mut gc_targets = Vec::new();
        let mut resource_drift_workspace_ids = Vec::new();
        let mut shared_context_drift_workspace_ids = Vec::new();
        let mut metadata_drift_workspace_ids = Vec::new();
        let mut hb_pause_quiescing_ids: HashSet<String> = HashSet::new();

        if let Some(ref ids) = req.activating_workspace_ids {
            let mut g = self
                .heartbeat_activating_by_node
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let set: HashSet<String> = ids
                .iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            if set.is_empty() {
                g.remove(node_id);
            } else {
                g.insert(node_id.to_string(), set);
            }
        }

        for report in &req.hosted_workspaces {
            type WsHeartbeatRow = (
                Option<String>,
                i64,
                Option<String>,
                String,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                String,
                i64,
                i64,
                i64,
                i64,
            );
            let ws_info: Option<WsHeartbeatRow> = sqlx::query_as(
                "SELECT assigned_node_id, current_epoch, instance_token, status, resource_bundle_digest, node_synced_resource_digest, shared_context_digest, node_synced_shared_context_digest, updated_at, runtime_seq, metadata_version, governance_policy_revision, node_synced_governance_revision FROM workspaces WHERE workspace_id = ?",
            )
            .bind(&report.workspace_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

            let Some((
                assigned_node,
                current_epoch,
                instance_token,
                status,
                db_resource_bundle_digest,
                db_node_synced_resource_digest,
                db_shared_context_digest,
                db_node_synced_shared_context_digest,
                ws_updated_at,
                raw_runtime_seq,
                db_metadata_version,
                db_governance_policy_revision,
                db_node_synced_governance_revision,
            )) = ws_info
            else {
                fenced_workspace_ids.push(report.workspace_id.clone());
                continue;
            };
            let db_runtime_seq = raw_runtime_seq.max(0) as u64;
            let stale_runtime_seq = report.runtime_seq > 0 && report.runtime_seq < db_runtime_seq;

            let owner_match = assigned_node.as_deref() == Some(node_id)
                && current_epoch == report.epoch
                && instance_token.as_deref() == Some(report.instance_token.as_str());

            let mut just_completed_migration = false;
            if owner_match {
                let active_order: Option<(String, Option<String>, i64)> = sqlx::query_as(
                    r#"
                    SELECT order_id, source_node_id, from_epoch
                    FROM migration_orders
                    WHERE workspace_id = ? AND target_node_id = ? AND to_epoch = ? AND phase = 'ACTIVATING_TARGET'
                    "#,
                )
                .bind(&report.workspace_id)
                .bind(node_id)
                .bind(report.epoch)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;

                if let Some((order_id, source_node_id, from_epoch)) = active_order {
                    just_completed_migration = true;
                    sqlx::query(
                        "UPDATE migration_orders SET phase = 'SUCCEEDED', finished_at = ? WHERE order_id = ?",
                    )
                    .bind(&now)
                    .bind(&order_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;

                    completed_migrations.push(order_id.clone());
                    gc_targets.push(CompletedMigrationGc {
                        order_id,
                        workspace_id: report.workspace_id.clone(),
                        source_node_id,
                        from_epoch,
                    });
                }
            }

            // A delayed pre-completion heartbeat (runtime_seq < db_runtime_seq) arriving after
            // fast completion/state-commit must be ignored cleanly rather than fencing the owner.
            if owner_match
                && status == "COMPLETED"
                && !just_completed_migration
                && stale_runtime_seq
            {
                continue;
            }

            // Allow the active owner a 95s grace window (aligned with Pause RPC timeout) or active
            // Control pause-quiescing guard to finish graceful stop + NodeQuiesce checkpoint before
            // heartbeat fencing evicts it. Once Agent reports status == Paused, evict immediately.
            const PAUSE_QUIESCE_HEARTBEAT_GRACE_SECS: i64 = 95;
            let recent_pause_quiesce_grace = owner_match
                && status == "PAUSED"
                && report.status != WorkspaceStatus::Paused
                && (self.is_workspace_pause_quiescing_on_node(node_id, &report.workspace_id)
                    || chrono::DateTime::parse_from_rfc3339(&ws_updated_at)
                        .ok()
                        .zip(chrono::DateTime::parse_from_rfc3339(&now).ok())
                        .is_some_and(|(updated, cur)| {
                            let age_secs = (cur - updated).num_seconds();
                            (0..=PAUSE_QUIESCE_HEARTBEAT_GRACE_SECS).contains(&age_secs)
                        }));
            if recent_pause_quiesce_grace {
                if report.has_active_execution
                    || matches!(
                        report.status,
                        WorkspaceStatus::Active
                            | WorkspaceStatus::AwaitingInput
                            | WorkspaceStatus::Migrating
                    )
                {
                    hb_pause_quiescing_ids.insert(report.workspace_id.clone());
                }
                continue;
            }

            // Do not require `!report.has_active_execution` here: while `OutcomeCommitGuard`
            // drops after committing a fast task transition to `COMPLETED`, `report()` emits
            // `status = Idle` with `has_active_execution = is_busy_for_upgrade() = true`.
            // Runaway `WorkspaceStatus::Active` reports on `COMPLETED` workspaces are still fenced.
            let completed_idle_owner = owner_match
                && status == "COMPLETED"
                && !just_completed_migration
                && report.status == WorkspaceStatus::Idle;
            let valid_owner = owner_match
                && (!matches!(status.as_str(), "UNBOUND" | "PAUSED" | "COMPLETED")
                    || completed_idle_owner);
            if !valid_owner {
                fenced_workspace_ids.push(report.workspace_id.clone());
                continue;
            }
            if stale_runtime_seq {
                continue;
            }

            let db_bundle = &db_resource_bundle_digest;
            let db_synced = &db_node_synced_resource_digest;
            let reported = &report.local_resource_digest;
            let recent_sync_grace = chrono::DateTime::parse_from_rfc3339(&ws_updated_at)
                .ok()
                .zip(chrono::DateTime::parse_from_rfc3339(&now).ok())
                .is_some_and(|(updated, cur)| (cur - updated).num_seconds().abs() <= 2);
            let (effective_synced_digest, has_resource_drift) = if reported == db_bundle {
                (reported.clone(), false)
            } else if db_synced == db_bundle && recent_sync_grace {
                (db_synced.clone(), false)
            } else if reported.is_none() && db_bundle.is_some() {
                (None, true)
            } else {
                (reported.clone(), true)
            };

            let db_sc_bundle = &db_shared_context_digest;
            let db_sc_synced = &db_node_synced_shared_context_digest;
            let reported_sc = &report.local_shared_context_digest;
            let (effective_synced_sc_digest, has_shared_context_drift) =
                if reported_sc == db_sc_bundle {
                    (reported_sc.clone(), false)
                } else if db_sc_synced == db_sc_bundle && recent_sync_grace {
                    (db_sc_synced.clone(), false)
                } else if reported_sc.is_none() && db_sc_bundle.is_some() {
                    (None, true)
                } else {
                    (reported_sc.clone(), true)
                };

            let reported_gov_rev = report.governance_policy_revision;
            let gov_synced_changed =
                reported_gov_rev.is_some_and(|r| r != db_node_synced_governance_revision);
            if report.active_data_dir.is_some()
                || report.data_repo_head_sha.is_some()
                || report.data_repo_branch.is_some()
                || !report.data_repos_state.is_empty()
                || report.synced_commit_sha.is_some()
                || &effective_synced_digest != db_synced
                || &effective_synced_sc_digest != db_sc_synced
                || report.runtime_seq > db_runtime_seq
                || gov_synced_changed
            {
                let report_seq_i64 = report.runtime_seq.min(i64::MAX as u64) as i64;
                let report_repos_json = (!report.data_repos_state.is_empty())
                    .then(|| serde_json::to_string(&report.data_repos_state).ok())
                    .flatten();
                sqlx::query(
                    r#"
                    UPDATE workspaces
                    SET last_harvest_audit_json = CASE
                            WHEN COALESCE(?, data_repo_branch) IS NOT data_repo_branch
                              OR COALESCE(?, data_repo_head_sha) IS NOT data_repo_head_sha
                              OR ? IS NOT data_repo_dirty_count
                              OR (? IS NOT NULL AND ? IS NOT data_repos_state_json)
                              OR (? IS NOT NULL AND ? != node_synced_governance_revision)
                            THEN NULL ELSE last_harvest_audit_json END,
                        last_harvest_audited_at = CASE
                            WHEN COALESCE(?, data_repo_branch) IS NOT data_repo_branch
                              OR COALESCE(?, data_repo_head_sha) IS NOT data_repo_head_sha
                              OR ? IS NOT data_repo_dirty_count
                              OR (? IS NOT NULL AND ? IS NOT data_repos_state_json)
                              OR (? IS NOT NULL AND ? != node_synced_governance_revision)
                            THEN NULL ELSE last_harvest_audited_at END,
                        active_data_dir = COALESCE(?, active_data_dir),
                        data_repo_branch = COALESCE(?, data_repo_branch),
                        data_repo_head_sha = COALESCE(?, data_repo_head_sha),
                        data_repo_dirty_count = ?,
                        data_disk_used_mb = ?,
                        data_repos_state_json = COALESCE(?, data_repos_state_json),
                        node_synced_commit_sha = COALESCE(?, node_synced_commit_sha),
                        node_synced_resource_digest = ?,
                        node_synced_shared_context_digest = ?,
                        runtime_seq = CASE WHEN ? > runtime_seq THEN ? ELSE runtime_seq END,
                        node_synced_governance_revision = COALESCE(?, node_synced_governance_revision)
                    WHERE workspace_id = ?
                    "#,
                )
                .bind(&report.data_repo_branch)
                .bind(&report.data_repo_head_sha)
                .bind(report.data_repo_dirty_count as i64)
                .bind(&report_repos_json)
                .bind(&report_repos_json)
                .bind(reported_gov_rev)
                .bind(reported_gov_rev)
                .bind(&report.data_repo_branch)
                .bind(&report.data_repo_head_sha)
                .bind(report.data_repo_dirty_count as i64)
                .bind(&report_repos_json)
                .bind(&report_repos_json)
                .bind(reported_gov_rev)
                .bind(reported_gov_rev)
                .bind(&report.active_data_dir)
                .bind(&report.data_repo_branch)
                .bind(&report.data_repo_head_sha)
                .bind(report.data_repo_dirty_count as i64)
                .bind(report.data_disk_used_mb as i64)
                .bind(&report_repos_json)
                .bind(&report.synced_commit_sha)
                .bind(&effective_synced_digest)
                .bind(&effective_synced_sc_digest)
                .bind(report_seq_i64)
                .bind(report_seq_i64)
                .bind(reported_gov_rev)
                .bind(&report.workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }

            if matches!(status.as_str(), "IDLE" | "BLOCKED") && has_resource_drift {
                resource_drift_workspace_ids.push(report.workspace_id.clone());
            }
            if matches!(status.as_str(), "IDLE" | "BLOCKED") && has_shared_context_drift {
                shared_context_drift_workspace_ids.push(report.workspace_id.clone());
            }

            let has_governance_drift = db_governance_policy_revision > 0
                && report
                    .governance_policy_revision
                    .is_none_or(|reported_gov| reported_gov < db_governance_policy_revision);
            let has_metadata_drift = report
                .metadata_version
                .is_some_and(|reported_mv| reported_mv < db_metadata_version)
                || has_governance_drift;
            if !matches!(status.as_str(), "UNBOUND" | "PAUSED" | "MIGRATING") && has_metadata_drift
            {
                metadata_drift_workspace_ids.push(report.workspace_id.clone());
            }

            // Heartbeat never forces `IDLE -> ACTIVE`; when the runtime reports no active execution
            // while DB still shows ACTIVE, heal rollup. When a non-stale Idle heartbeat confirms
            // `!has_active_execution` (no active turn, OutcomeCommitGuard, or pending archive),
            // also settle orphaned single-turn `SESSION_IDLE` items even if `updated_at` drifted
            // or the `TASK_OUTCOME` row was lost.
            if matches!(status.as_str(), "IDLE" | "ACTIVE")
                && matches!(
                    report.status,
                    WorkspaceStatus::Blocked | WorkspaceStatus::Idle
                )
                && !report.has_active_execution
                && (status == "ACTIVE" || report.status == WorkspaceStatus::Idle)
            {
                let has_inflight_migration: Option<(i64,)> = sqlx::query_as(
                    r#"
                    SELECT 1 FROM migration_orders
                    WHERE workspace_id = ?
                      AND phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
                    LIMIT 1
                    "#,
                )
                .bind(&report.workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                if has_inflight_migration.is_none() {
                    let healed_single_turn = if report.status == WorkspaceStatus::Idle
                        && !self.is_workspace_control_activating(&report.workspace_id)
                    {
                        self.heal_idle_confirmed_single_turn_session_idle_items_tx(
                            &mut tx,
                            &report.workspace_id,
                            current_epoch,
                            &now,
                        )
                        .await?
                    } else {
                        0
                    };
                    if status == "ACTIVE" || healed_single_turn > 0 {
                        self.recompute_rollup_tx_full(
                            &mut tx,
                            &report.workspace_id,
                            false,
                            true,
                            true,
                        )
                        .await?;
                    }
                    if healed_single_turn > 0 {
                        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(
                            &mut tx,
                            &report.workspace_id,
                        )
                        .await?;
                    }
                }
            }
        }

        // Heal orphaned phantom ACTIVE workspaces assigned to this node that are absent from
        // hosted_workspaces and not actively initializing on either Agent or Control.
        {
            let hosted_ids: HashSet<&str> = req
                .hosted_workspaces
                .iter()
                .map(|r| r.workspace_id.as_str())
                .collect();
            let activating_ids: HashSet<&str> = req
                .activating_workspace_ids
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .collect();
            let orphan_grace_secs: i64 = if req.activating_workspace_ids.is_some() {
                15
            } else {
                1245
            };
            let active_rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT workspace_id, updated_at FROM workspaces WHERE assigned_node_id = ? AND status = 'ACTIVE'",
            )
            .bind(node_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;
            let now_dt = chrono::DateTime::parse_from_rfc3339(&now).ok();
            for (ws_id, ws_updated_at) in active_rows {
                if hosted_ids.contains(ws_id.as_str())
                    || activating_ids.contains(ws_id.as_str())
                    || self.is_workspace_control_activating(&ws_id)
                {
                    continue;
                }
                let past_grace = chrono::DateTime::parse_from_rfc3339(&ws_updated_at)
                    .ok()
                    .zip(now_dt)
                    .is_some_and(|(updated, cur)| {
                        (cur - updated).num_seconds() >= orphan_grace_secs
                    });
                if !past_grace {
                    continue;
                }
                let has_inflight_migration: Option<(i64,)> = sqlx::query_as(
                    r#"
                    SELECT 1 FROM migration_orders
                    WHERE workspace_id = ?
                      AND phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
                    LIMIT 1
                    "#,
                )
                .bind(&ws_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                if has_inflight_migration.is_none() {
                    self.recompute_rollup_tx_full(&mut tx, &ws_id, false, true, true)
                        .await?;
                }
            }
        }

        tx.commit().await.map_err(db_err)?;
        {
            let mut g = self
                .heartbeat_pause_quiescing_by_node
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if hb_pause_quiescing_ids.is_empty() {
                g.remove(node_id);
            } else {
                g.insert(node_id.to_string(), hb_pause_quiescing_ids);
            }
        }
        Ok(HeartbeatOutcome {
            response: NodeHeartbeatResponse {
                accepted: true,
                ignored_stale: false,
                fenced_workspace_ids,
                completed_migrations,
            },
            gc_targets,
            resource_drift_workspace_ids,
            shared_context_drift_workspace_ids,
            metadata_drift_workspace_ids,
        })
    }

    pub async fn sweep_node_health(
        &self,
        suspect_after_secs: i64,
        unreachable_after_secs: i64,
    ) -> TaskFlowResult<Vec<HealthTransition>> {
        let rows: Vec<(String, String, Option<String>)> =
            sqlx::query_as("SELECT node_id, health_status, last_heartbeat_at FROM worker_nodes")
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;

        let now = Utc::now();
        let mut transitions = Vec::new();
        for (node_id, health_str, last_hb) in rows {
            let Some(old_health) = NodeHealthStatus::parse(&health_str) else {
                continue;
            };
            let Some(hb_ts) = last_hb.as_deref().and_then(parse_utc) else {
                continue;
            };
            let age_secs = (now - hb_ts).num_seconds();
            let new_health = if age_secs >= unreachable_after_secs {
                NodeHealthStatus::Unreachable
            } else if age_secs >= suspect_after_secs {
                NodeHealthStatus::Suspect
            } else {
                NodeHealthStatus::Healthy
            };
            if new_health != old_health {
                if new_health == NodeHealthStatus::Unreachable {
                    self.heartbeat_activating_by_node
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&node_id);
                    self.heartbeat_pause_quiescing_by_node
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&node_id);
                }
                sqlx::query("UPDATE worker_nodes SET health_status = ? WHERE node_id = ?")
                    .bind(new_health.as_str())
                    .bind(&node_id)
                    .execute(&self.pool)
                    .await
                    .map_err(db_err)?;
                transitions.push(HealthTransition {
                    node_id,
                    old_health,
                    new_health,
                });
            }
        }
        Ok(transitions)
    }

    // -------------------------------------------------------------------------
    // L1: Workspaces
    // -------------------------------------------------------------------------

    pub async fn list_workspaces(
        &self,
        query: &WorkspaceListQuery,
    ) -> TaskFlowResult<Vec<Workspace>> {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new(format!("{WORKSPACE_SELECT} WHERE 1=1"));
        if let Some(status) = query
            .status
            .as_deref()
            .filter(|s| !s.is_empty() && *s != "all")
        {
            qb.push(" AND status = ").push_bind(status.to_uppercase());
        }
        if let Some(priority) = query
            .priority
            .as_deref()
            .filter(|s| !s.is_empty() && *s != "all")
        {
            qb.push(" AND priority = ")
                .push_bind(priority.to_uppercase());
        }
        if let Some(node_id) = query
            .node_id
            .as_deref()
            .filter(|s| !s.is_empty() && *s != "all")
        {
            if node_id == "__POOL__" {
                qb.push(" AND assigned_node_id IS NULL");
            } else {
                qb.push(" AND assigned_node_id = ").push_bind(node_id);
            }
        }
        if let Some(q) = query.q.as_deref().filter(|s| !s.trim().is_empty()) {
            let pattern = format!("%{}%", q.trim());
            qb.push(" AND (workspace_id LIKE ")
                .push_bind(pattern.clone())
                .push(" OR name LIKE ")
                .push_bind(pattern.clone())
                .push(" OR common_goal LIKE ")
                .push_bind(pattern)
                .push(")");
        }
        qb.push(" ORDER BY created_at DESC, workspace_id DESC");

        let rows: Vec<WorkspaceRow> = qb
            .build_query_as()
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        let mut workspaces = rows
            .into_iter()
            .map(|row| {
                let mut ws = row.into_model()?;
                self.hydrate_workspace_activating(&mut ws);
                Ok(ws)
            })
            .collect::<TaskFlowResult<Vec<_>>>()?;
        self.hydrate_workspaces_pending_transitions(&mut workspaces)
            .await;
        Ok(workspaces)
    }

    pub async fn get_workspace(&self, workspace_id: &str) -> TaskFlowResult<Workspace> {
        let row: Option<WorkspaceRow> =
            sqlx::query_as(&format!("{WORKSPACE_SELECT} WHERE workspace_id = ?"))
                .bind(workspace_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        let mut ws = row
            .ok_or_else(|| TaskFlowError::NotFound(format!("workspace {workspace_id} not found")))?
            .into_model()?;
        self.hydrate_workspace_activating(&mut ws);
        ws.pending_transition = self.compute_workspace_pending_transition(&ws).await;
        Ok(ws)
    }

    pub(crate) async fn get_workspace_tx(
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<Workspace> {
        let row: Option<WorkspaceRow> =
            sqlx::query_as(&format!("{WORKSPACE_SELECT} WHERE workspace_id = ?"))
                .bind(workspace_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(db_err)?;
        row.ok_or_else(|| TaskFlowError::NotFound(format!("workspace {workspace_id} not found")))?
            .into_model()
    }

    fn normalize_workspace_acp_profile(raw: Option<String>) -> TaskFlowResult<Option<String>> {
        let Some(s) = raw else {
            return Ok(None);
        };
        let t = s.trim();
        if t.is_empty() {
            return Ok(None);
        }
        if t.chars().count() > 64 || t.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(TaskFlowError::InvalidRequest(
                "default_acp_profile must be <= 64 chars without whitespace or control characters"
                    .into(),
            ));
        }
        Ok(Some(t.to_string()))
    }

    fn normalize_optional_endpoint_id(raw: Option<String>) -> Option<String> {
        raw.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    }

    fn normalize_workspace_acp_defaults(
        model: Option<String>,
        thought_level: Option<String>,
    ) -> (Option<String>, Option<String>) {
        let norm_model = model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let mut norm_tl = thought_level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if norm_model
            .as_deref()
            .is_some_and(|m| m.to_ascii_lowercase().contains("orchestrator"))
        {
            norm_tl = None;
        }
        (norm_model, norm_tl)
    }

    fn normalize_extra_endpoint_ids(
        raw_ids: Vec<String>,
        primary_id: Option<&str>,
    ) -> TaskFlowResult<Vec<String>> {
        let mut out = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for raw in raw_ids {
            let clean = raw.trim();
            if clean.is_empty() || primary_id == Some(clean) {
                continue;
            }
            if seen.insert(clean.to_string()) {
                out.push(clean.to_string());
            }
        }
        if out.len() > 16 {
            return Err(TaskFlowError::InvalidRequest(
                "acp_llm_extra_endpoint_resource_ids supports at most 16 endpoints".into(),
            ));
        }
        Ok(out)
    }

    pub async fn create_workspace(
        &self,
        req: CreateWorkspaceRequest,
        idempotency_key: Option<&str>,
    ) -> TaskFlowResult<(Workspace, bool)> {
        if req.name.trim().is_empty() || req.common_goal.trim().is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "workspace name and common_goal are required".into(),
            ));
        }
        if req.required_slots < 1 || req.disk_quota_mb < 128 {
            return Err(TaskFlowError::InvalidRequest(
                "required_slots >= 1 and disk_quota_mb >= 128 required".into(),
            ));
        }
        if let GitRepoSource::External { ref repo_url, .. } = req.git_source {
            if repo_url.trim().is_empty() {
                return Err(TaskFlowError::InvalidRequest(
                    "external git repo_url cannot be empty".into(),
                ));
            }
            if !req.seed_files.is_empty() {
                return Err(TaskFlowError::InvalidRequest(
                    "seed_files are only supported for BUILTIN_MANAGED workspaces".into(),
                ));
            }
        }
        if !req.seed_files.is_empty() {
            validate_seed_files_batch(&req.seed_files)?;
        }
        validate_retention_policy(&req.retention_policy)?;
        if let Some(ref manifest) = req.context_manifest {
            validate_context_manifest(manifest)?;
        }
        let normalized_auto_review_override = match req.auto_review_override {
            Some(ov) => {
                ov.validate().map_err(TaskFlowError::InvalidRequest)?;
                let norm = ov.normalized();
                if norm.is_empty() { None } else { Some(norm) }
            }
            None => None,
        };
        let auto_review_override_json = normalized_auto_review_override
            .as_ref()
            .and_then(|ov| serde_json::to_string(ov).ok());

        if let Some(key) = idempotency_key {
            let existing: Option<(String,)> =
                sqlx::query_as("SELECT workspace_id FROM idempotency_keys WHERE request_id = ?")
                    .bind(key)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(db_err)?;
            if let Some((ws_id,)) = existing {
                let ws = self.get_workspace(&ws_id).await?;
                return Ok((ws, false));
            }
        }

        if let Some(ref target_id) = req.assigned_node_id {
            let node_view = self.get_node(target_id).await?;
            Self::check_node_capacity(
                &node_view,
                req.required_slots as i32,
                req.disk_quota_mb as i64,
            )?;
            node_satisfies_process_data_store(&node_view, req.process_data_store.as_ref())?;
        }

        let workspace_id = req.workspace_id.unwrap_or_else(|| {
            format!(
                "WS-{}-{}",
                Utc::now().format("%Y%m%d"),
                Uuid::new_v4().simple().to_string()[..6].to_uppercase()
            )
        });
        let work_dir = match req
            .work_dir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => normalize_and_validate_work_dir(raw)?,
            None => workspace_id.clone(),
        };
        let retention_json = serde_json::to_string(&req.retention_policy)
            .map_err(|e| TaskFlowError::Internal(format!("serialize retention policy: {e}")))?;
        let git_source_json = serde_json::to_string(&req.git_source)
            .map_err(|e| TaskFlowError::Internal(format!("serialize git_source: {e}")))?;
        let timeout_json = serde_json::to_string(&req.default_input_timeout)
            .map_err(|e| TaskFlowError::Internal(format!("serialize timeout policy: {e}")))?;
        let tags_json = serde_json::to_string(&req.affinity_tags).unwrap_or_else(|_| "[]".into());
        let clean_keywords = crate::drafts_repo::normalize_string_list(req.routing_keywords);
        let keywords_json = serde_json::to_string(&clean_keywords).unwrap_or_else(|_| "[]".into());
        let normalized_data_store = normalize_process_data_store(req.process_data_store)?;
        let data_store_json = normalized_data_store
            .as_ref()
            .and_then(|d| serde_json::to_string(d).ok());
        let initial_data_branch = normalized_data_store
            .as_ref()
            .and_then(ProcessDataStoreConfig::effective_branch);
        let context_manifest_json = req
            .context_manifest
            .as_ref()
            .and_then(|m| serde_json::to_string(m).ok());
        let default_acp_profile = Self::normalize_workspace_acp_profile(req.default_acp_profile)?;
        let acp_llm_endpoint_resource_id =
            Self::normalize_optional_endpoint_id(req.acp_llm_endpoint_resource_id);
        let acp_llm_extra_endpoint_resource_ids = Self::normalize_extra_endpoint_ids(
            req.acp_llm_extra_endpoint_resource_ids,
            acp_llm_endpoint_resource_id.as_deref(),
        )?;
        let acp_llm_extra_endpoint_resource_ids_json = (!acp_llm_extra_endpoint_resource_ids
            .is_empty())
        .then(|| serde_json::to_string(&acp_llm_extra_endpoint_resource_ids).ok())
        .flatten();
        let (default_acp_model, default_acp_thought_level) = Self::normalize_workspace_acp_defaults(
            req.default_acp_model,
            req.default_acp_thought_level,
        );
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        if let Some(ref ep_id) = acp_llm_endpoint_resource_id {
            Self::validate_endpoint_resource_exists_tx(
                &mut tx,
                ep_id,
                "acp_llm_endpoint_resource_id",
            )
            .await?;
        }
        for ep_id in &acp_llm_extra_endpoint_resource_ids {
            Self::validate_endpoint_resource_exists_tx(
                &mut tx,
                ep_id,
                "acp_llm_extra_endpoint_resource_ids",
            )
            .await?;
        }
        if let Some(ref ov) = normalized_auto_review_override
            && let Some(ref rev_ep_id) = ov.review_llm_endpoint_resource_id
        {
            Self::validate_endpoint_resource_exists_tx(
                &mut tx,
                rev_ep_id,
                "auto_review_override.review_llm_endpoint_resource_id",
            )
            .await?;
        }
        if let Some(key) = idempotency_key {
            let existing: Option<(String,)> =
                sqlx::query_as("SELECT workspace_id FROM idempotency_keys WHERE request_id = ?")
                    .bind(key)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if let Some((existing_ws_id,)) = existing {
                drop(tx);
                let ws = self.get_workspace(&existing_ws_id).await?;
                return Ok((ws, false));
            }
        }
        let conflict_ws: Option<(String,)> = sqlx::query_as(
            "SELECT workspace_id FROM workspaces WHERE LOWER(work_dir) = LOWER(?) LIMIT 1",
        )
        .bind(&work_dir)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some((other_ws,)) = conflict_ws {
            return Err(TaskFlowError::Conflict(format!(
                "work_dir '{work_dir}' is already used by workspace {other_ws}"
            )));
        }

        sqlx::query(
            r#"
            INSERT INTO workspaces (
                workspace_id, name, work_dir, owner_group, common_goal, retention_policy_json,
                git_source_json, default_input_timeout_json, allow_auto_plan_mutation,
                priority, required_slots, disk_quota_mb, affinity_tags_json, routing_keywords_json,
                process_data_store_json, data_repo_branch,
                default_acp_profile, acp_llm_endpoint_resource_id,
                acp_llm_extra_endpoint_resource_ids_json,
                default_acp_model, default_acp_thought_level,
                context_manifest_json, auto_review_override_json, metadata_version,
                status, assigned_node_id, current_epoch, context_revision,
                version, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 'UNBOUND', NULL, 0, 0, 1, ?, ?)
            "#,
        )
        .bind(&workspace_id)
        .bind(&req.name)
        .bind(&work_dir)
        .bind(&req.owner_group)
        .bind(&req.common_goal)
        .bind(&retention_json)
        .bind(&git_source_json)
        .bind(&timeout_json)
        .bind(if req.allow_auto_plan_mutation { 1 } else { 0 })
        .bind(req.priority.as_str())
        .bind(req.required_slots as i32)
        .bind(req.disk_quota_mb as i64)
        .bind(&tags_json)
        .bind(&keywords_json)
        .bind(&data_store_json)
        .bind(&initial_data_branch)
        .bind(&default_acp_profile)
        .bind(&acp_llm_endpoint_resource_id)
        .bind(&acp_llm_extra_endpoint_resource_ids_json)
        .bind(&default_acp_model)
        .bind(&default_acp_thought_level)
        .bind(&context_manifest_json)
        .bind(&auto_review_override_json)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        if !req.resource_bindings.is_empty() {
            self.put_workspace_resources_in_tx(&mut tx, &workspace_id, req.resource_bindings)
                .await?;
        }
        if !req.governance_bindings.is_empty() {
            self.put_workspace_governance_bindings_in_tx(
                &mut tx,
                &workspace_id,
                &req.governance_bindings,
                &now,
            )
            .await?;
        }
        if acp_llm_endpoint_resource_id.is_some()
            || !acp_llm_extra_endpoint_resource_ids.is_empty()
            || normalized_auto_review_override
                .as_ref()
                .and_then(|ov| ov.review_llm_endpoint_resource_id.as_ref())
                .is_some()
            || !req.governance_bindings.is_empty()
        {
            self.recompute_workspace_digest_tx(&mut tx, &workspace_id)
                .await?;
        }

        if let Some(key) = idempotency_key {
            sqlx::query(
                "INSERT OR IGNORE INTO idempotency_keys (request_id, workspace_id, created_at) VALUES (?, ?, ?)",
            )
            .bind(key)
            .bind(&workspace_id)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;

        let ws = self.get_workspace(&workspace_id).await?;
        Ok((ws, true))
    }

    pub async fn patch_workspace(
        &self,
        workspace_id: &str,
        req: PatchWorkspaceRequest,
    ) -> TaskFlowResult<Workspace> {
        self.patch_workspace_with_expected_metadata_version(workspace_id, None, req)
            .await
    }

    pub async fn patch_workspace_with_expected_metadata_version(
        &self,
        workspace_id: &str,
        expected_metadata_version: Option<i64>,
        req: PatchWorkspaceRequest,
    ) -> TaskFlowResult<Workspace> {
        if let Some(ref pol) = req.retention_policy {
            validate_retention_policy(pol)?;
        }
        if let Some(ref manifest) = req.context_manifest {
            validate_context_manifest(manifest)?;
        }
        let mut next_review_llm_ep_override_to_validate: Option<String> = None;
        let next_auto_review_override_opt: Option<Option<String>> = match req.auto_review_override {
            Some(ov) => {
                ov.validate().map_err(TaskFlowError::InvalidRequest)?;
                let norm = ov.normalized();
                next_review_llm_ep_override_to_validate =
                    norm.review_llm_endpoint_resource_id.clone();
                if norm.is_empty() {
                    Some(None)
                } else {
                    Some(serde_json::to_string(&norm).ok())
                }
            }
            None => None,
        };
        let mut tx = self.begin_write().await?;
        let ws = sqlx::query_as::<_, WorkspaceRow>(&format!(
            "{WORKSPACE_SELECT} WHERE workspace_id = ?"
        ))
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        .ok_or_else(|| TaskFlowError::NotFound(format!("workspace {workspace_id} not found")))?
        .into_model()?;
        if let Some(exp_ver) = expected_metadata_version
            && ws.metadata_version != exp_ver
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' metadata_version changed concurrently (expected v{exp_ver}, current v{})",
                ws.metadata_version
            )));
        }

        let work_dir = match req
            .work_dir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => {
                let normalized = normalize_and_validate_work_dir(raw)?;
                if normalized != ws.work_dir {
                    if ws.assigned_node_id.is_some() || ws.status == WorkspaceStatus::Migrating {
                        return Err(TaskFlowError::Conflict(format!(
                            "cannot change work_dir of hosted or migrating workspace {workspace_id}"
                        )));
                    }
                    let active_order: Option<(String,)> = sqlx::query_as(
                        r#"
                        SELECT order_id FROM migration_orders
                        WHERE workspace_id = ? AND phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
                        LIMIT 1
                        "#,
                    )
                    .bind(workspace_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    if let Some((order_id,)) = active_order {
                        return Err(TaskFlowError::Conflict(format!(
                            "cannot change work_dir during active migration {order_id}"
                        )));
                    }
                    let conflict_ws: Option<(String,)> = sqlx::query_as(
                        "SELECT workspace_id FROM workspaces WHERE LOWER(work_dir) = LOWER(?) AND workspace_id != ? LIMIT 1",
                    )
                    .bind(&normalized)
                    .bind(workspace_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    if let Some((other_ws,)) = conflict_ws {
                        return Err(TaskFlowError::Conflict(format!(
                            "work_dir '{normalized}' is already used by workspace {other_ws}"
                        )));
                    }
                }
                normalized
            }
            None => ws.work_dir,
        };

        let metadata_bumped = req.name.is_some()
            || req.common_goal.is_some()
            || req.retention_policy.is_some()
            || req.context_manifest.is_some();
        let prev_auto_review_override_json = ws.auto_review_override.as_ref().and_then(|ov| {
            let norm = ov.normalized();
            (!norm.is_empty())
                .then(|| serde_json::to_string(&norm).ok())
                .flatten()
        });
        let next_auto_review_override_json = match next_auto_review_override_opt {
            Some(v) => v,
            None => prev_auto_review_override_json.clone(),
        };
        let auto_review_override_changed =
            next_auto_review_override_json != prev_auto_review_override_json;
        let next_metadata_version = if metadata_bumped {
            ws.metadata_version.max(1).saturating_add(1)
        } else {
            ws.metadata_version.max(1)
        };
        let pds_patched = req.process_data_store.is_some();
        let name = req.name.unwrap_or(ws.name);
        let common_goal = req.common_goal.unwrap_or(ws.common_goal);
        let retention_policy = req.retention_policy.unwrap_or(ws.retention_policy);
        let context_manifest = req.context_manifest.or(ws.context_manifest);
        let context_manifest_json = context_manifest
            .as_ref()
            .and_then(|m| serde_json::to_string(m).ok());
        let default_input_timeout = req
            .default_input_timeout
            .unwrap_or(ws.default_input_timeout);
        let allow_auto_plan_mutation = req
            .allow_auto_plan_mutation
            .unwrap_or(ws.allow_auto_plan_mutation);
        let priority = req.priority.unwrap_or(ws.priority);
        let affinity_tags = req.affinity_tags.unwrap_or(ws.affinity_tags);
        let routing_keywords = req
            .routing_keywords
            .map(crate::drafts_repo::normalize_string_list)
            .unwrap_or(ws.routing_keywords);
        let prev_pds = ws.process_data_store.clone();
        let prev_repos_state = ws.data_repos_state.clone();
        let is_hosted = ws.assigned_node_id.is_some() && ws.status != WorkspaceStatus::Unbound;
        let process_data_store = if req.process_data_store.is_some() {
            let mut next_pds = normalize_process_data_store(req.process_data_store)?;
            if let Some(prev) = prev_pds.as_ref()
                && let Some(next) = next_pds.as_mut()
            {
                let was_locked_mode = prev.layout_locked
                    || prev.enabled
                    || ws.active_data_dir.is_some()
                    || !prev_repos_state.is_empty()
                    || ws.data_repo_head_sha.is_some()
                    || is_hosted;
                if was_locked_mode && prev.layout_mode != next.layout_mode {
                    return Err(TaskFlowError::Conflict(format!(
                        "LAYOUT_MODE_IMMUTABLE: cannot switch process_data_store layout_mode ({:?} -> {:?}) on workspace {workspace_id}",
                        prev.layout_mode, next.layout_mode
                    )));
                }
                if was_locked_mode || next.enabled {
                    next.layout_locked = true;
                }
            }

            if ws.status == WorkspaceStatus::Migrating && prev_pds != next_pds {
                return Err(TaskFlowError::Conflict(format!(
                    "TOPOLOGY_LOCKED_WHILE_ACTIVE: cannot modify process_data_store while workspace {workspace_id} is Migrating"
                )));
            }

            let prev_en = prev_pds.as_ref().is_some_and(|c| c.enabled);
            let next_en = next_pds.as_ref().is_some_and(|c| c.enabled);
            let is_multi_mode = next_pds
                .as_ref()
                .is_some_and(ProcessDataStoreConfig::is_multi_repo)
                || prev_pds
                    .as_ref()
                    .is_some_and(ProcessDataStoreConfig::is_multi_repo);

            if !is_multi_mode {
                let mut repo_structural_change = false;
                let mut branch_changed = false;
                if prev_pds != next_pds {
                    if prev_en != next_en {
                        repo_structural_change = true;
                    } else if prev_en && next_en {
                        let p = prev_pds.as_ref().unwrap();
                        let n = next_pds.as_ref().unwrap();
                        if p.git_repo_url != n.git_repo_url {
                            repo_structural_change = true;
                        }
                        if p.effective_branch() != n.effective_branch() {
                            branch_changed = true;
                        }
                    }
                }
                if repo_structural_change && (ws.status == WorkspaceStatus::Migrating || is_hosted)
                {
                    return Err(TaskFlowError::Conflict(format!(
                        "cannot change process_data_store repo/enabled on hosted or migrating workspace {workspace_id}"
                    )));
                }
                if branch_changed
                    && matches!(
                        ws.status,
                        WorkspaceStatus::Active
                            | WorkspaceStatus::AwaitingInput
                            | WorkspaceStatus::Migrating
                    )
                {
                    return Err(TaskFlowError::Conflict(format!(
                        "cannot change process_data_store branch while workspace {workspace_id} is active or migrating"
                    )));
                }
            } else if prev_en != next_en && (ws.status == WorkspaceStatus::Migrating || is_hosted) {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot toggle process_data_store enabled on hosted or migrating workspace {workspace_id}"
                )));
            } else if prev_en && next_en {
                let p = prev_pds.as_ref().unwrap();
                let n = next_pds.as_ref().unwrap();
                let p_map: HashMap<String, _> = p
                    .repos
                    .iter()
                    .filter(|r| r.enabled)
                    .map(|r| (r.repo_id.to_ascii_lowercase(), r))
                    .collect();
                let n_map: HashMap<String, _> = n
                    .repos
                    .iter()
                    .filter(|r| r.enabled)
                    .map(|r| (r.repo_id.to_ascii_lowercase(), r))
                    .collect();

                let mut added_count = 0usize;
                let mut removed_ids: Vec<String> = Vec::new();
                let mut branch_changed_ids: Vec<String> = Vec::new();
                for (id_low, nr) in &n_map {
                    if let Some(pr) = p_map.get(id_low) {
                        if (pr.git_repo_url != nr.git_repo_url
                            || pr.effective_mount_path() != nr.effective_mount_path())
                            && (ws.status == WorkspaceStatus::Migrating || is_hosted)
                        {
                            return Err(TaskFlowError::Conflict(format!(
                                "TOPOLOGY_LOCKED: cannot modify git_repo_url or mount_path of existing sub-repo '{}' on hosted workspace {workspace_id}; remove and re-add instead",
                                nr.repo_id
                            )));
                        }
                        if pr.effective_branch() != nr.effective_branch() {
                            branch_changed_ids.push(nr.repo_id.clone());
                        }
                    } else {
                        added_count += 1;
                    }
                }
                for (id_low, pr) in &p_map {
                    if !n_map.contains_key(id_low) {
                        removed_ids.push(pr.repo_id.clone());
                    }
                }

                if (added_count > 0 || !removed_ids.is_empty() || !branch_changed_ids.is_empty())
                    && matches!(
                        ws.status,
                        WorkspaceStatus::Active
                            | WorkspaceStatus::AwaitingInput
                            | WorkspaceStatus::Migrating
                    )
                {
                    return Err(TaskFlowError::Conflict(format!(
                        "TOPOLOGY_LOCKED_WHILE_ACTIVE: cannot add/remove sub-repos or change branches while workspace {workspace_id} is {:?}",
                        ws.status
                    )));
                }
                if !branch_changed_ids.is_empty() && is_hosted {
                    for br_id in &branch_changed_ids {
                        if let Some(st) = prev_repos_state
                            .iter()
                            .find(|s| s.repo_id.eq_ignore_ascii_case(br_id))
                            && st.dirty_count > 0
                        {
                            return Err(TaskFlowError::Conflict(format!(
                                "DIRTY_REPO_BRANCH_CHANGE_GUARD: repository '{}' has {} uncommitted changes; commit or clean before switching base_ref",
                                st.repo_id, st.dirty_count
                            )));
                        }
                    }
                }
                if !removed_ids.is_empty() && is_hosted && !req.force_remove_dirty {
                    for rm_id in &removed_ids {
                        if let Some(st) = prev_repos_state
                            .iter()
                            .find(|s| s.repo_id.eq_ignore_ascii_case(rm_id))
                            && st.dirty_count > 0
                        {
                            return Err(TaskFlowError::Conflict(format!(
                                "DIRTY_REPO_REMOVAL_GUARD: repository '{}' has {} uncommitted changes; pass force_remove_dirty=true to confirm removal",
                                st.repo_id, st.dirty_count
                            )));
                        }
                    }
                }
            }
            next_pds
        } else {
            ws.process_data_store
        };
        let data_store_json = process_data_store
            .as_ref()
            .and_then(|d| serde_json::to_string(d).ok());
        let repo_changed = prev_pds.as_ref().map(|c| c.git_repo_url.as_str())
            != process_data_store.as_ref().map(|c| c.git_repo_url.as_str());
        let effective_branch_changed = prev_pds
            .as_ref()
            .and_then(ProcessDataStoreConfig::effective_branch)
            != process_data_store
                .as_ref()
                .and_then(ProcessDataStoreConfig::effective_branch);
        let (
            active_data_dir,
            data_repo_branch,
            data_repo_head_sha,
            data_repo_dirty_count,
            data_disk_used_mb,
            next_repos_state_json,
        ) = match &process_data_store {
            Some(ds) if ds.enabled && ds.is_multi_repo() => {
                let mut next_states: Vec<DataRepoRuntimeState> = Vec::new();
                for repo in ds.effective_repos() {
                    let prev_repo_branch = prev_pds
                        .as_ref()
                        .and_then(|p| {
                            p.repos
                                .iter()
                                .find(|r| r.repo_id.eq_ignore_ascii_case(&repo.repo_id))
                        })
                        .and_then(|r| r.effective_branch());
                    let cur_branch = repo.effective_branch();
                    let br_changed = prev_repo_branch != cur_branch;
                    let existing = prev_repos_state
                        .iter()
                        .find(|s| s.repo_id.eq_ignore_ascii_case(&repo.repo_id));
                    if let Some(ex) = existing {
                        let mut st = ex.clone();
                        st.mount_path = repo.mount_path.clone();
                        if br_changed || st.branch.is_none() {
                            st.branch = cur_branch.clone();
                        }
                        if br_changed {
                            st.head_sha = None;
                        }
                        next_states.push(st);
                    } else {
                        next_states.push(DataRepoRuntimeState {
                            repo_id: repo.repo_id.clone(),
                            mount_path: repo.mount_path.clone(),
                            branch: cur_branch,
                            head_sha: None,
                            dirty_count: 0,
                            disk_used_mb: 0,
                            archive_warning: None,
                        });
                    }
                }
                let sum_dirty: u32 = next_states.iter().map(|s| s.dirty_count).sum();
                let next_branch = ds
                    .effective_branch()
                    .or_else(|| ws.data_repo_branch.clone());
                let primary_id = ds
                    .effective_repos()
                    .into_iter()
                    .find(|r| r.role == DataRepoRole::Primary)
                    .map(|r| r.repo_id);
                let next_head = primary_id
                    .as_deref()
                    .and_then(|pid| {
                        next_states
                            .iter()
                            .find(|s| s.repo_id.eq_ignore_ascii_case(pid))
                            .and_then(|s| s.head_sha.clone())
                    })
                    .or_else(|| next_states.first().and_then(|s| s.head_sha.clone()));
                (
                    ws.active_data_dir.clone(),
                    next_branch,
                    next_head,
                    sum_dirty as i64,
                    ws.data_disk_used_mb as i64,
                    serde_json::to_string(&next_states).ok(),
                )
            }
            Some(ds) if ds.enabled => {
                let next_branch =
                    if repo_changed || effective_branch_changed || ws.data_repo_branch.is_none() {
                        ds.effective_branch()
                    } else {
                        ws.data_repo_branch.clone()
                    };
                let next_head = if repo_changed || effective_branch_changed {
                    None
                } else {
                    ws.data_repo_head_sha.clone()
                };
                (
                    ws.active_data_dir.clone(),
                    next_branch,
                    next_head,
                    ws.data_repo_dirty_count as i64,
                    ws.data_disk_used_mb as i64,
                    None,
                )
            }
            _ => (None, None, None, 0, 0, None),
        };
        let patch_profile_val = match req.default_acp_profile {
            Some(raw) => Some(Self::normalize_workspace_acp_profile(Some(raw))?),
            None => None,
        };
        let patch_acp_ep_val = req
            .acp_llm_endpoint_resource_id
            .map(|raw| Self::normalize_optional_endpoint_id(Some(raw)));
        let patch_model_requested = req.default_acp_model.is_some();
        let patch_tl_requested = req.default_acp_thought_level.is_some();
        let req_tl_explicit_nonempty = req
            .default_acp_thought_level
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let default_acp_model = match req.default_acp_model {
            Some(raw) => {
                let t = raw.trim();
                if t.is_empty() {
                    None
                } else {
                    Some(t.to_string())
                }
            }
            None => ws.default_acp_model,
        };
        let mut default_acp_thought_level = match req.default_acp_thought_level {
            Some(raw) => {
                let t = raw.trim();
                if t.is_empty() {
                    None
                } else {
                    Some(t.to_string())
                }
            }
            None => ws.default_acp_thought_level,
        };
        if default_acp_model
            .as_deref()
            .is_some_and(|m| m.to_ascii_lowercase().contains("orchestrator"))
            && !req_tl_explicit_nonempty
        {
            default_acp_thought_level = None;
        }
        let default_acp_profile = match patch_profile_val {
            Some(v) => v,
            None => ws.default_acp_profile.clone(),
        };
        let acp_llm_endpoint_resource_id = match patch_acp_ep_val {
            Some(ref v) => {
                if let Some(ep_id) = v.as_deref() {
                    Self::validate_endpoint_resource_exists_tx(
                        &mut tx,
                        ep_id,
                        "acp_llm_endpoint_resource_id",
                    )
                    .await?;
                }
                v.clone()
            }
            None => ws.acp_llm_endpoint_resource_id.clone(),
        };
        let acp_llm_extra_endpoint_resource_ids = match req.acp_llm_extra_endpoint_resource_ids {
            Some(raw_ids) => {
                let norm = Self::normalize_extra_endpoint_ids(
                    raw_ids,
                    acp_llm_endpoint_resource_id.as_deref(),
                )?;
                for ep_id in &norm {
                    Self::validate_endpoint_resource_exists_tx(
                        &mut tx,
                        ep_id,
                        "acp_llm_extra_endpoint_resource_ids",
                    )
                    .await?;
                }
                norm
            }
            None => Self::normalize_extra_endpoint_ids(
                ws.acp_llm_extra_endpoint_resource_ids.clone(),
                acp_llm_endpoint_resource_id.as_deref(),
            )?,
        };
        let acp_llm_extra_endpoint_resource_ids_json = (!acp_llm_extra_endpoint_resource_ids
            .is_empty())
        .then(|| serde_json::to_string(&acp_llm_extra_endpoint_resource_ids).ok())
        .flatten();
        if let Some(ref rev_ep_id) = next_review_llm_ep_override_to_validate {
            Self::validate_endpoint_resource_exists_tx(
                &mut tx,
                rev_ep_id,
                "auto_review_override.review_llm_endpoint_resource_id",
            )
            .await?;
        }
        let acp_llm_ep_changed = acp_llm_endpoint_resource_id != ws.acp_llm_endpoint_resource_id
            || acp_llm_extra_endpoint_resource_ids != ws.acp_llm_extra_endpoint_resource_ids;
        let review_llm_ep_changed = auto_review_override_changed
            && (ws
                .auto_review_override
                .as_ref()
                .and_then(|ov| ov.review_llm_endpoint_resource_id.clone())
                != next_auto_review_override_json
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<WorkspaceAutoReviewOverride>(s).ok())
                    .and_then(|ov| ov.review_llm_endpoint_resource_id));
        let pds_enabled_changed = prev_pds.as_ref().is_some_and(|c| c.enabled)
            != process_data_store.as_ref().is_some_and(|c| c.enabled);
        let next_governance_policy_revision = if auto_review_override_changed || pds_enabled_changed
        {
            let (active_gov_count,): (i64,) = sqlx::query_as(
                r#"
                SELECT COUNT(1)
                FROM workspace_governance_bindings b
                JOIN governance_profiles p ON p.profile_id = b.profile_id
                WHERE b.workspace_id = ? AND b.enabled != 0 AND p.enabled != 0
                "#,
            )
            .bind(workspace_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
            if active_gov_count > 0 {
                ws.governance_policy_revision.max(0).saturating_add(1)
            } else {
                ws.governance_policy_revision
            }
        } else {
            ws.governance_policy_revision
        };
        let mut next_git_source = ws.git_source.clone();
        if let Some(raw_cred) = req.git_source_credential_ref.as_deref()
            && let GitRepoSource::External {
                ref mut credential_ref,
                ..
            } = next_git_source
        {
            let trimmed = raw_cred.trim();
            if trimmed.is_empty() {
                *credential_ref = None;
            } else {
                let clean_cid = taskflow_proto::parse_credential_ref_id(trimmed).unwrap_or(trimmed);
                let found: Option<(i64,)> =
                    sqlx::query_as("SELECT 1 FROM credentials WHERE credential_id = ?")
                        .bind(clean_cid)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(db_err)?;
                if found.is_none() {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "credential '{clean_cid}' not found for git_source_credential_ref"
                    )));
                }
                *credential_ref = Some(format!("cred:{clean_cid}"));
            }
        }
        let next_git_source_json = serde_json::to_string(&next_git_source)
            .map_err(|e| TaskFlowError::Internal(format!("serialize git_source: {e}")))?;
        let next_pending_creds = crate::portability_repo::prune_resolved_pending_creds(
            &ws.portability_pending_creds,
            &next_git_source,
            process_data_store.as_ref(),
        );
        let pending_creds_changed = next_pending_creds.len() != ws.portability_pending_creds.len();
        let next_pending_creds_json = if next_pending_creds.is_empty() {
            None
        } else {
            serde_json::to_string(&next_pending_creds).ok()
        };
        let clear_missing_cred_err = pending_creds_changed
            && next_pending_creds.is_empty()
            && ws
                .last_error
                .as_deref()
                .is_some_and(|e| e.contains("缺少必填凭据绑定"));
        let now = now_utc_str();

        let upd_res = sqlx::query(
            r#"
            UPDATE workspaces
            SET name = ?, work_dir = ?, common_goal = ?, retention_policy_json = ?,
                default_input_timeout_json = ?, allow_auto_plan_mutation = ?,
                priority = ?, affinity_tags_json = ?, routing_keywords_json = ?, process_data_store_json = ?,
                active_data_dir = ?, data_repo_branch = ?, data_repo_head_sha = ?,
                data_repo_dirty_count = ?, data_disk_used_mb = ?, data_repos_state_json = ?,
                default_acp_profile = ?, acp_llm_endpoint_resource_id = ?,
                acp_llm_extra_endpoint_resource_ids_json = ?,
                default_acp_model = ?, default_acp_thought_level = ?,
                metadata_version = ?, context_manifest_json = ?,
                auto_review_override_json = ?,
                git_source_json = ?,
                portability_pending_creds_json = ?,
                last_error = CASE WHEN ? THEN NULL ELSE last_error END,
                governance_policy_revision = ?,
                last_harvest_audit_json = CASE WHEN ? THEN NULL ELSE last_harvest_audit_json END,
                last_harvest_audited_at = CASE WHEN ? THEN NULL ELSE last_harvest_audited_at END,
                updated_at = ?, version = version + 1
            WHERE workspace_id = ?
              AND (? IS NULL OR metadata_version = ?)
            "#,
        )
        .bind(&name)
        .bind(&work_dir)
        .bind(&common_goal)
        .bind(serde_json::to_string(&retention_policy).unwrap_or_default())
        .bind(serde_json::to_string(&default_input_timeout).unwrap_or_default())
        .bind(if allow_auto_plan_mutation { 1 } else { 0 })
        .bind(priority.as_str())
        .bind(serde_json::to_string(&affinity_tags).unwrap_or_else(|_| "[]".into()))
        .bind(serde_json::to_string(&routing_keywords).unwrap_or_else(|_| "[]".into()))
        .bind(&data_store_json)
        .bind(&active_data_dir)
        .bind(&data_repo_branch)
        .bind(&data_repo_head_sha)
        .bind(data_repo_dirty_count)
        .bind(data_disk_used_mb)
        .bind(&next_repos_state_json)
        .bind(&default_acp_profile)
        .bind(&acp_llm_endpoint_resource_id)
        .bind(&acp_llm_extra_endpoint_resource_ids_json)
        .bind(&default_acp_model)
        .bind(&default_acp_thought_level)
        .bind(next_metadata_version)
        .bind(&context_manifest_json)
        .bind(&next_auto_review_override_json)
        .bind(&next_git_source_json)
        .bind(&next_pending_creds_json)
        .bind(clear_missing_cred_err)
        .bind(next_governance_policy_revision)
        .bind(metadata_bumped || pds_patched || auto_review_override_changed)
        .bind(metadata_bumped || pds_patched || auto_review_override_changed)
        .bind(&now)
        .bind(workspace_id)
        .bind(expected_metadata_version)
        .bind(expected_metadata_version)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some(exp_ver) = expected_metadata_version
            && upd_res.rows_affected() == 0
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' metadata_version changed concurrently (expected v{exp_ver})"
            )));
        }

        if patch_model_requested || patch_tl_requested {
            let acp_rows: Vec<TaskItemRow> = sqlx::query_as(
                r#"
                SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                       name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                       env_overrides_json, resumable, cross_platform, status, progress_pct,
                       structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
                FROM task_items
                WHERE workspace_id = ?
                  AND driver_mode = 'ACP_AGENT'
                  AND status IN ('PENDING', 'READY', 'SESSION_IDLE')
                "#,
            )
            .bind(workspace_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;

            for row in acp_rows {
                if let Ok(item) = row.into_model() {
                    if item.status == TaskItemStatus::SessionIdle && !item.is_multiturn_acp() {
                        continue;
                    }
                    let mut cfg = item.acp_driver_config().unwrap_or_default();
                    let it_key = cfg
                        .session_key
                        .as_deref()
                        .map(sanitize_session_key)
                        .unwrap_or_else(|| "main".to_string());
                    if it_key != "main" {
                        continue;
                    }
                    if patch_model_requested {
                        cfg.model = default_acp_model.clone();
                        if default_acp_model.is_none()
                            || (default_acp_model
                                .as_deref()
                                .is_some_and(|m| m.to_ascii_lowercase().contains("orchestrator"))
                                && !req_tl_explicit_nonempty)
                        {
                            cfg.thought_level = None;
                        }
                    }
                    if patch_tl_requested {
                        cfg.thought_level = default_acp_thought_level.clone();
                    }
                    if let Ok(cfg_json) = serde_json::to_string(&cfg) {
                        sqlx::query(
                            "UPDATE task_items SET driver_config_json = ?, updated_at = ? WHERE item_id = ?",
                        )
                        .bind(&cfg_json)
                        .bind(&now)
                        .bind(&item.item_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(db_err)?;
                    }
                }
            }
        }

        if acp_llm_ep_changed || review_llm_ep_changed {
            self.recompute_workspace_digest_tx(&mut tx, workspace_id)
                .await?;
        }

        tx.commit().await.map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    pub async fn restore_workspace_process_data_store(
        &self,
        workspace_id: &str,
        pds: Option<&ProcessDataStoreConfig>,
        gov_rollback: Option<GovernanceRevRollbackGuard>,
    ) -> TaskFlowResult<()> {
        let data_store_json = pds.and_then(|d| serde_json::to_string(d).ok());
        let now = now_utc_str();
        let (pds_changed, safe_allow_revert, expected_rev, prev_rev) = match gov_rollback {
            Some(g) if g.pds_enabled_changed => (
                1_i64,
                i64::from(
                    g.allow_revert_to_prev
                        && g.expected_bumped_rev > 0
                        && g.prev_rev >= 0
                        && g.prev_rev < g.expected_bumped_rev,
                ),
                g.expected_bumped_rev,
                g.prev_rev,
            ),
            _ => (0_i64, 0_i64, 0_i64, 0_i64),
        };
        let mut tx = self.begin_write().await?;
        let has_active_gov: i64 = if pds_changed != 0 {
            let (cnt,): (i64,) = sqlx::query_as(
                r#"
                SELECT COUNT(1)
                FROM workspace_governance_bindings b
                JOIN governance_profiles p ON p.profile_id = b.profile_id
                WHERE b.workspace_id = ? AND b.enabled != 0 AND p.enabled != 0
                "#,
            )
            .bind(workspace_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
            i64::from(cnt > 0)
        } else {
            0
        };
        sqlx::query(
            r#"
            UPDATE workspaces
            SET process_data_store_json = ?,
                governance_policy_revision = CASE
                    WHEN ? != 0
                         AND governance_policy_revision = ?
                         AND node_synced_governance_revision < ?
                         AND node_synced_governance_revision <= ?
                    THEN ?
                    WHEN ? != 0
                         AND ? != 0
                         AND governance_policy_revision > 0
                         AND node_synced_governance_revision >= governance_policy_revision
                    THEN node_synced_governance_revision + 1
                    ELSE governance_policy_revision
                END,
                last_harvest_audit_json = NULL,
                last_harvest_audited_at = NULL,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(&data_store_json)
        .bind(safe_allow_revert)
        .bind(expected_rev)
        .bind(expected_rev)
        .bind(prev_rev)
        .bind(prev_rev)
        .bind(pds_changed)
        .bind(has_active_gov)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn bump_workspace_metadata_version(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Workspace> {
        self.bump_workspace_metadata_version_cas(workspace_id, None)
            .await
    }

    pub async fn bump_workspace_metadata_version_cas(
        &self,
        workspace_id: &str,
        expected_metadata_version: Option<i64>,
    ) -> TaskFlowResult<Workspace> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspaces
            SET metadata_version = MAX(metadata_version, 1) + 1,
                last_harvest_audit_json = NULL,
                last_harvest_audited_at = NULL,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
              AND (? IS NULL OR metadata_version = ?)
            "#,
        )
        .bind(&now)
        .bind(workspace_id)
        .bind(expected_metadata_version)
        .bind(expected_metadata_version)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            if let Some(exp_ver) = expected_metadata_version {
                let exists: Option<(i64,)> = sqlx::query_as(
                    "SELECT metadata_version FROM workspaces WHERE workspace_id = ?",
                )
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                if let Some((cur_ver,)) = exists {
                    return Err(TaskFlowError::Conflict(format!(
                        "workspace '{workspace_id}' metadata_version changed concurrently (expected v{exp_ver}, current v{cur_ver})"
                    )));
                }
            }
            return Err(TaskFlowError::NotFound(format!(
                "workspace {workspace_id} not found"
            )));
        }
        tx.commit().await.map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    pub async fn delete_workspace(&self, workspace_id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let ws_row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM workspaces WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let (status_raw,) = ws_row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
        })?;
        let status = WorkspaceStatus::parse(&status_raw).unwrap_or(WorkspaceStatus::Unbound);
        if status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "workspace {workspace_id} is currently migrating"
            )));
        }

        let active_order: Option<(String,)> = sqlx::query_as(
            r#"
            SELECT order_id FROM migration_orders
            WHERE workspace_id = ? AND phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some((order_id,)) = active_order {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "workspace {workspace_id} has active migration order {order_id}"
            )));
        }

        sqlx::query("DELETE FROM workspace_managed_subsessions WHERE workspace_id = ?")
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        sqlx::query("DELETE FROM workspace_review_cycles WHERE workspace_id = ?")
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        sqlx::query("DELETE FROM workspace_file_shares WHERE workspace_id = ?")
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        sqlx::query("DELETE FROM workspaces WHERE workspace_id = ?")
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn apply_workspace_action(
        &self,
        workspace_id: &str,
        action: WorkspaceAction,
        expected_version: Option<i64>,
        error_msg: Option<&str>,
    ) -> TaskFlowResult<Workspace> {
        let mut tx = self.begin_write().await?;
        let row: Option<WorkspaceRow> =
            sqlx::query_as(&format!("{WORKSPACE_SELECT} WHERE workspace_id = ?"))
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let ws = row
            .ok_or_else(|| TaskFlowError::NotFound(format!("workspace {workspace_id} not found")))?
            .into_model()?;
        if let Some(v) = expected_version {
            if ws.version != v {
                return Err(TaskFlowError::Conflict(format!(
                    "optimistic lock mismatch for {workspace_id}: expected {v}, actual {}",
                    ws.version
                )));
            }
        }

        let target_status = match (ws.status, action) {
            (
                WorkspaceStatus::Idle | WorkspaceStatus::Paused | WorkspaceStatus::Blocked,
                WorkspaceAction::Start | WorkspaceAction::Resume,
            ) => {
                if ws.assigned_node_id.is_none() {
                    return Err(TaskFlowError::InvalidRequest(
                        "workspace is unbound; migrate/dispatch it to a node first".into(),
                    ));
                }
                WorkspaceStatus::Active
            }
            (
                WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::AwaitingInput,
                WorkspaceAction::Pause,
            ) => WorkspaceStatus::Paused,
            (from, _) => {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot apply workspace action {action:?} in status {:?}",
                    from
                )));
            }
        };

        let now = now_utc_str();
        let mut final_target_status = target_status;
        if target_status == WorkspaceStatus::Active {
            let item_rows: Vec<(String, String, Option<String>, String)> = sqlx::query_as(
                "SELECT status, driver_mode, driver_config_json, name FROM task_items WHERE workspace_id = ?",
            )
            .bind(workspace_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;

            let has_active_queued_turns: bool = sqlx::query_scalar::<_, i64>(
                "SELECT EXISTS(SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status IN ('QUEUED', 'DISPATCHING'))",
            )
            .bind(workspace_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?
                != 0;

            let has_only_finished_items = !has_active_queued_turns
                && !item_rows.is_empty()
                && item_rows
                    .iter()
                    .all(|(s, _, _, _)| matches!(s.as_str(), "COMPLETED" | "SKIPPED"));
            let only_on_demand_pty_items = !item_rows.is_empty()
                && item_rows
                    .iter()
                    .all(|(_, dm, cfg, name)| Self::is_on_demand_pty_raw(dm, cfg.as_deref(), name));
            let has_any_on_demand_pty = item_rows
                .iter()
                .any(|(_, dm, cfg, name)| Self::is_on_demand_pty_raw(dm, cfg.as_deref(), name));
            let keep_hosted_idle_for_on_demand_pty = ws.assigned_node_id.is_some()
                && (only_on_demand_pty_items
                    || (has_any_on_demand_pty
                        && matches!(ws.status, WorkspaceStatus::Idle | WorkspaceStatus::Paused)));

            if has_only_finished_items && !keep_hosted_idle_for_on_demand_pty {
                final_target_status = WorkspaceStatus::Completed;
            } else {
                if has_only_finished_items && keep_hosted_idle_for_on_demand_pty {
                    final_target_status = WorkspaceStatus::Idle;
                }
                if let Some(ref node_id) = ws.assigned_node_id {
                    let node_row: Option<(String, String)> = sqlx::query_as(
                        "SELECT admin_status, health_status FROM worker_nodes WHERE node_id = ?",
                    )
                    .bind(node_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    let (admin_str, health_str) = node_row.ok_or_else(|| {
                        TaskFlowError::NotFound(format!("node {node_id} not found"))
                    })?;
                    let admin =
                        NodeAdminStatus::parse(&admin_str).unwrap_or(NodeAdminStatus::Offline);
                    let health = NodeHealthStatus::parse(&health_str)
                        .unwrap_or(NodeHealthStatus::Unreachable);
                    if admin != NodeAdminStatus::Online || health != NodeHealthStatus::Healthy {
                        return Err(TaskFlowError::NodeNotSchedulable(format!(
                            "node {node_id} is {:?}/{:?}",
                            admin, health
                        )));
                    }
                }
                if ws.status == WorkspaceStatus::Paused {
                    sqlx::query(
                        r#"
                        UPDATE task_items
                        SET status = 'READY', updated_at = ?
                        WHERE workspace_id = ?
                          AND (status IN ('PAUSED', 'RUNNING', 'AWAITING_INPUT')
                               OR (status = 'SESSION_IDLE' AND driver_mode != 'ACP_AGENT'))
                        "#,
                    )
                    .bind(&now)
                    .bind(workspace_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                } else {
                    sqlx::query(
                        r#"
                        UPDATE task_items
                        SET status = 'READY', updated_at = ?
                        WHERE workspace_id = ?
                          AND (status IN ('RUNNING', 'AWAITING_INPUT')
                               OR (status = 'SESSION_IDLE' AND driver_mode != 'ACP_AGENT'))
                        "#,
                    )
                    .bind(&now)
                    .bind(workspace_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }

                if ws.status == WorkspaceStatus::Blocked {
                    let idle_rows: Vec<(String, Option<String>)> = sqlx::query_as(
                        "SELECT item_id, driver_config_json FROM task_items WHERE workspace_id = ? AND status = 'SESSION_IDLE' AND driver_mode = 'ACP_AGENT' ORDER BY updated_at DESC, step_index DESC, item_id DESC",
                    )
                    .bind(workspace_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(db_err)?;

                    let mut existing_idle_by_key: HashMap<String, Vec<String>> = HashMap::new();
                    for (iid, cfg_json) in idle_rows {
                        let sk = cfg_json
                            .as_deref()
                            .and_then(|raw| serde_json::from_str::<AcpDriverConfig>(raw).ok())
                            .and_then(|cfg| cfg.session_key)
                            .map(|k| sanitize_session_key(&k))
                            .unwrap_or_else(|| "main".to_string());
                        existing_idle_by_key.entry(sk).or_default().push(iid);
                    }

                    let failed_rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
                        "SELECT item_id, driver_mode, driver_config_json FROM task_items WHERE workspace_id = ? AND status = 'FAILED' ORDER BY updated_at DESC, step_index DESC, item_id DESC",
                    )
                    .bind(workspace_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(db_err)?;

                    let mut failed_multiturn_by_key: HashMap<String, Vec<String>> = HashMap::new();
                    let mut failed_non_multiturn: Vec<String> = Vec::new();
                    for (item_id, driver_mode, driver_cfg_json) in failed_rows {
                        let multiturn_sk = if driver_mode == ExecutionDriverMode::AcpAgent.as_str()
                        {
                            driver_cfg_json
                                .as_deref()
                                .and_then(|raw| serde_json::from_str::<AcpDriverConfig>(raw).ok())
                                .filter(|cfg| cfg.session_mode == SessionMode::MultiTurn)
                                .map(|cfg| {
                                    cfg.session_key
                                        .as_deref()
                                        .map(sanitize_session_key)
                                        .unwrap_or_else(|| "main".to_string())
                                })
                        } else {
                            None
                        };
                        if let Some(sk) = multiturn_sk {
                            failed_multiturn_by_key.entry(sk).or_default().push(item_id);
                        } else {
                            failed_non_multiturn.push(item_id);
                        }
                    }

                    let retry_target_id: Option<&str> = ws
                        .active_item_id
                        .as_deref()
                        .and_then(|aid| failed_non_multiturn.iter().find(|id| id.as_str() == aid))
                        .map(String::as_str)
                        .or_else(|| {
                            if failed_multiturn_by_key.is_empty() {
                                failed_non_multiturn.first().map(String::as_str)
                            } else {
                                None
                            }
                        });
                    for item_id in &failed_non_multiturn {
                        if Some(item_id.as_str()) == retry_target_id {
                            sqlx::query(
                                "UPDATE task_items SET status = ?, last_error = NULL, completed_at = NULL, updated_at = ? WHERE item_id = ?",
                            )
                            .bind(TaskItemStatus::Ready.as_str())
                            .bind(&now)
                            .bind(item_id)
                            .execute(&mut *tx)
                            .await
                            .map_err(db_err)?;
                        } else {
                            // Quarantine unrelated historical failed items to PAUSED instead of
                            // resurrecting them for automatic re-execution on BLOCKED -> START.
                            sqlx::query(
                                "UPDATE task_items SET status = ?, updated_at = ? WHERE item_id = ?",
                            )
                            .bind(TaskItemStatus::Paused.as_str())
                            .bind(&now)
                            .bind(item_id)
                            .execute(&mut *tx)
                            .await
                            .map_err(db_err)?;
                        }
                    }

                    let active_item_ref = ws.active_item_id.as_deref();
                    for (sk, failed_ids) in failed_multiturn_by_key {
                        let existing_idle = existing_idle_by_key.remove(&sk).unwrap_or_default();
                        let active_in_failed = active_item_ref
                            .and_then(|aid| failed_ids.iter().find(|id| id.as_str() == aid))
                            .cloned();

                        let (winner_id, winner_was_existing) = if let Some(aid) = active_in_failed {
                            (aid, false)
                        } else if !existing_idle.is_empty() {
                            let keep = active_item_ref
                                .and_then(|aid| existing_idle.iter().find(|id| id.as_str() == aid))
                                .cloned()
                                .unwrap_or_else(|| existing_idle[0].clone());
                            (keep, true)
                        } else {
                            (failed_ids[0].clone(), false)
                        };

                        for dup_idle_id in existing_idle {
                            if dup_idle_id != winner_id {
                                sqlx::query(
                                    "UPDATE task_items SET status = 'COMPLETED', completed_at = ?, updated_at = ? WHERE item_id = ?",
                                )
                                .bind(&now)
                                .bind(&now)
                                .bind(&dup_idle_id)
                                .execute(&mut *tx)
                                .await
                                .map_err(db_err)?;
                            }
                        }

                        for fid in failed_ids {
                            if !winner_was_existing && fid == winner_id {
                                sqlx::query(
                                    "UPDATE task_items SET status = ?, last_error = NULL, completed_at = NULL, updated_at = ? WHERE item_id = ?",
                                )
                                .bind(TaskItemStatus::SessionIdle.as_str())
                                .bind(&now)
                                .bind(&fid)
                                .execute(&mut *tx)
                                .await
                                .map_err(db_err)?;
                            } else {
                                sqlx::query(
                                    "UPDATE task_items SET status = 'COMPLETED', last_error = NULL, completed_at = ?, updated_at = ? WHERE item_id = ?",
                                )
                                .bind(&now)
                                .bind(&now)
                                .bind(&fid)
                                .execute(&mut *tx)
                                .await
                                .map_err(db_err)?;
                            }
                        }
                    }
                }
            }
        }

        let res = if matches!(action, WorkspaceAction::Start | WorkspaceAction::Resume) {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, last_error = ?, pending_interaction_json = NULL, updated_at = ?, version = version + 1
                WHERE workspace_id = ? AND version = ?
                "#,
            )
            .bind(final_target_status.as_str())
            .bind(error_msg)
            .bind(&now)
            .bind(workspace_id)
            .bind(ws.version)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?
        } else if final_target_status == WorkspaceStatus::Paused {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, last_error = ?, pending_interaction_json = NULL, node_synced_resource_digest = NULL, node_synced_shared_context_digest = NULL, updated_at = ?, version = version + 1
                WHERE workspace_id = ? AND version = ?
                "#,
            )
            .bind(final_target_status.as_str())
            .bind(error_msg)
            .bind(&now)
            .bind(workspace_id)
            .bind(ws.version)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, last_error = ?, updated_at = ?, version = version + 1
                WHERE workspace_id = ? AND version = ?
                "#,
            )
            .bind(final_target_status.as_str())
            .bind(error_msg)
            .bind(&now)
            .bind(workspace_id)
            .bind(ws.version)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?
        };

        if res.rows_affected() == 0 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent modification on workspace {workspace_id}"
            )));
        }

        if final_target_status == WorkspaceStatus::Paused {
            self.pause_active_items_tx(&mut tx, workspace_id, &now)
                .await?;
        } else if final_target_status == WorkspaceStatus::Active
            && matches!(action, WorkspaceAction::Start | WorkspaceAction::Resume)
        {
            let healed_st = self
                .heal_single_turn_session_idle_on_workspace_start_or_resume_tx(
                    &mut tx,
                    workspace_id,
                    ws.current_epoch,
                    ws.status,
                    &now,
                )
                .await?;
            if ws.status == WorkspaceStatus::Blocked {
                self.recompute_rollup_tx_full(&mut tx, workspace_id, true, false, false)
                    .await?;
            } else if healed_st > 0 {
                self.recompute_rollup_tx_full(&mut tx, workspace_id, false, false, false)
                    .await?;
            }
        } else if final_target_status == WorkspaceStatus::Completed {
            crate::drafts_repo::sync_dispatched_drafts_tx(&mut tx, workspace_id, &now, true)
                .await?;
        }
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;

        tx.commit().await.map_err(db_err)?;
        if matches!(
            final_target_status,
            WorkspaceStatus::Paused
                | WorkspaceStatus::Completed
                | WorkspaceStatus::Migrating
                | WorkspaceStatus::Unbound
        ) {
            self.clear_pre_checkpoint_settlement(workspace_id);
            self.clear_pre_checkpoint_transition(workspace_id);
        }
        self.get_workspace(workspace_id).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn rollback_workspace_start_action(
        &self,
        workspace_id: &str,
        restore_status: WorkspaceStatus,
        expected_node_id: Option<&str>,
        expected_epoch: Option<i64>,
        expected_instance_token: Option<&str>,
        err_msg: &str,
        restore_items: &[TaskItemRollbackSnapshot],
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let cur_ws = Self::get_workspace_tx(&mut tx, workspace_id).await?;
        if !matches!(
            cur_ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Blocked
        ) || expected_node_id.is_some_and(|n| cur_ws.assigned_node_id.as_deref() != Some(n))
            || expected_epoch.is_some_and(|e| cur_ws.current_epoch != e)
            || expected_instance_token.is_some_and(|t| cur_ws.instance_token.as_deref() != Some(t))
        {
            return Ok(());
        }

        for snap in restore_items {
            sqlx::query(
                r#"
                UPDATE task_items
                SET status = ?, last_error = ?, completed_at = ?, updated_at = ?
                WHERE workspace_id = ? AND item_id = ?
                "#,
            )
            .bind(snap.status.as_str())
            .bind(&snap.last_error)
            .bind(&snap.completed_at)
            .bind(&now)
            .bind(workspace_id)
            .bind(&snap.item_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        let clear_synced_digest = matches!(
            restore_status,
            WorkspaceStatus::Paused | WorkspaceStatus::Unbound | WorkspaceStatus::Completed
        );
        if clear_synced_digest {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, last_error = ?, node_synced_resource_digest = NULL, node_synced_shared_context_digest = NULL, updated_at = ?, version = version + 1
                WHERE workspace_id = ?
                "#,
            )
            .bind(restore_status.as_str())
            .bind(err_msg)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        } else {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, last_error = ?, updated_at = ?, version = version + 1
                WHERE workspace_id = ?
                "#,
            )
            .bind(restore_status.as_str())
            .bind(err_msg)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        if !restore_items.is_empty() {
            self.recompute_rollup_tx_full(&mut tx, workspace_id, true, false, false)
                .await?;
        }
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        if matches!(
            restore_status,
            WorkspaceStatus::Paused
                | WorkspaceStatus::Completed
                | WorkspaceStatus::Migrating
                | WorkspaceStatus::Unbound
        ) {
            self.clear_pre_checkpoint_settlement(workspace_id);
            self.clear_pre_checkpoint_transition(workspace_id);
        }
        Ok(())
    }

    pub async fn reconcile_idle_if_no_active_items(
        &self,
        workspace_id: &str,
        expected_node_id: &str,
        expected_epoch: i64,
        expected_instance_token: Option<&str>,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let ws = Self::get_workspace_tx(&mut tx, workspace_id).await?;
        if ws.status == WorkspaceStatus::Active
            && ws.assigned_node_id.as_deref() == Some(expected_node_id)
            && ws.current_epoch == expected_epoch
            && expected_instance_token.is_none_or(|t| ws.instance_token.as_deref() == Some(t))
        {
            self.recompute_rollup_tx_full(&mut tx, workspace_id, false, true, true)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn set_workspace_status(
        &self,
        workspace_id: &str,
        status: WorkspaceStatus,
        last_error: Option<&str>,
    ) -> TaskFlowResult<Workspace> {
        let now = now_utc_str();
        let reset_synced_digest = matches!(
            status,
            WorkspaceStatus::Paused | WorkspaceStatus::Unbound | WorkspaceStatus::Completed
        );
        let mut tx = self.begin_write().await?;
        let res = if status == WorkspaceStatus::Paused {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, last_error = ?, pending_interaction_json = NULL, node_synced_resource_digest = NULL, node_synced_shared_context_digest = NULL, updated_at = ?, version = version + 1
                WHERE workspace_id = ?
                "#,
            )
            .bind(status.as_str())
            .bind(last_error)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?
        } else if reset_synced_digest {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, last_error = ?, node_synced_resource_digest = NULL, node_synced_shared_context_digest = NULL, updated_at = ?, version = version + 1
                WHERE workspace_id = ?
                "#,
            )
            .bind(status.as_str())
            .bind(last_error)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, last_error = ?, updated_at = ?, version = version + 1
                WHERE workspace_id = ?
                "#,
            )
            .bind(status.as_str())
            .bind(last_error)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?
        };

        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "workspace {workspace_id} not found"
            )));
        }
        if status == WorkspaceStatus::Paused {
            self.pause_active_items_tx(&mut tx, workspace_id, &now)
                .await?;
        } else if status == WorkspaceStatus::Completed {
            crate::drafts_repo::sync_dispatched_drafts_tx(&mut tx, workspace_id, &now, true)
                .await?;
        }
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        if matches!(
            status,
            WorkspaceStatus::Paused
                | WorkspaceStatus::Completed
                | WorkspaceStatus::Migrating
                | WorkspaceStatus::Unbound
        ) {
            self.clear_pre_checkpoint_settlement(workspace_id);
            self.clear_pre_checkpoint_transition(workspace_id);
        }
        self.get_workspace(workspace_id).await
    }

    pub async fn report_workspace_status(
        &self,
        workspace_id: &str,
        req: ReportWorkspaceStatusRequest,
    ) -> TaskFlowResult<Workspace> {
        self.report_workspace_status_inner(workspace_id, req)
            .await
            .map(|(ws, _)| ws)
    }

    pub async fn report_workspace_status_checked(
        &self,
        workspace_id: &str,
        req: ReportWorkspaceStatusRequest,
    ) -> TaskFlowResult<(Workspace, bool)> {
        self.report_workspace_status_inner(workspace_id, req).await
    }

    async fn report_workspace_status_inner(
        &self,
        workspace_id: &str,
        req: ReportWorkspaceStatusRequest,
    ) -> TaskFlowResult<(Workspace, bool)> {
        let mut tx = self.begin_write().await?;
        type ReportWorkspaceRow = (
            i64,
            Option<String>,
            String,
            Option<String>,
            Option<String>,
            i64,
        );
        let row: Option<ReportWorkspaceRow> = sqlx::query_as(
            "SELECT current_epoch, instance_token, status, pending_interaction_json, last_error, runtime_seq FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let (
            current_epoch,
            instance_token,
            status_str,
            cur_pending_json,
            cur_last_error,
            raw_runtime_seq,
        ) = row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
        })?;

        if req.epoch != current_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} is at epoch {current_epoch}, received stale epoch {}",
                req.epoch
            )));
        }
        if instance_token.as_deref() != Some(req.instance_token.as_str()) {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} instance_token mismatch at epoch {current_epoch}"
            )));
        }

        let db_runtime_seq = raw_runtime_seq.max(0) as u64;
        let is_background_item_terminal_report =
            req.status.is_none() && req.item_status.is_some_and(|s| s.is_terminal());
        if !is_background_item_terminal_report
            && req.runtime_seq > 0
            && req.runtime_seq < db_runtime_seq
        {
            tx.commit().await.map_err(db_err)?;
            return Ok((self.get_workspace(workspace_id).await?, false));
        }

        let protected_control_status = matches!(
            status_str.as_str(),
            "COMPLETED" | "PAUSED" | "MIGRATING" | "UNBOUND"
        );
        if protected_control_status
            && (req.status.is_some_and(|s| s.as_str() != status_str)
                || matches!(
                    req.item_status,
                    Some(TaskItemStatus::Running | TaskItemStatus::AwaitingInput)
                ))
        {
            tx.commit().await.map_err(db_err)?;
            return Ok((self.get_workspace(workspace_id).await?, false));
        }

        let next_status = req
            .status
            .map(|s| s.as_str().to_string())
            .unwrap_or_else(|| status_str.clone());
        let err_msg = if req.disk_quota_exceeded && req.last_error.is_none() {
            Some("workspace disk quota exceeded".to_string())
        } else {
            req.last_error
        };
        let now = now_utc_str();

        if let Some(ref item_id) = req.active_item_id {
            if let Some(item_status) = req.item_status {
                // During pre_checkpoint fast reporting, keep a completing item in SESSION_IDLE
                // (never COMPLETED) so work_tasks/workspaces do not enter a half-completed state
                // before STATE_COMMIT and so checkpoint_push failures can still transition to FAILED.
                let effective_item_status =
                    if req.pre_checkpoint && item_status == TaskItemStatus::Completed {
                        TaskItemStatus::SessionIdle
                    } else {
                        item_status
                    };
                let effective_progress_pct =
                    if req.pre_checkpoint && item_status == TaskItemStatus::Completed {
                        req.item_progress_pct.map(|p| p.min(99))
                    } else {
                        req.item_progress_pct
                    };
                let started_at_opt = if effective_item_status == TaskItemStatus::Running
                    || effective_item_status.is_terminal()
                {
                    Some(now.clone())
                } else {
                    None
                };
                let completed_at = if effective_item_status.is_terminal() {
                    Some(now.clone())
                } else {
                    None
                };
                let cur_item_st: Option<(String,)> = sqlx::query_as(
                    "SELECT status FROM task_items WHERE item_id = ? AND workspace_id = ?",
                )
                .bind(item_id)
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                let mut skip_item_status_overwrite = false;
                if let Some((st_str,)) = cur_item_st
                    && let Some(cur_st) = TaskItemStatus::parse(&st_str)
                    && !crate::fsm::can_transition_task_item_status(
                        cur_st,
                        effective_item_status,
                        crate::fsm::ItemTransitionSource::RuntimeReport,
                    )
                {
                    if cur_st.is_terminal() && effective_item_status == TaskItemStatus::Running {
                        sqlx::query(
                            "UPDATE task_items SET started_at = COALESCE(started_at, ?) WHERE item_id = ? AND workspace_id = ?",
                        )
                        .bind(&started_at_opt)
                        .bind(item_id)
                        .bind(workspace_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(db_err)?;
                        tx.commit().await.map_err(db_err)?;
                        return Ok((self.get_workspace(workspace_id).await?, false));
                    }
                    if cur_st.is_terminal() || cur_st == TaskItemStatus::Paused {
                        tx.commit().await.map_err(db_err)?;
                        return Ok((self.get_workspace(workspace_id).await?, false));
                    }
                    skip_item_status_overwrite = true;
                }
                if !skip_item_status_overwrite {
                    sqlx::query(
                        r#"
                        UPDATE task_items
                        SET status = ?,
                            progress_pct = COALESCE(?, progress_pct),
                            started_at = COALESCE(started_at, ?),
                            completed_at = COALESCE(?, completed_at),
                            updated_at = ?
                        WHERE item_id = ? AND workspace_id = ?
                        "#,
                    )
                    .bind(effective_item_status.as_str())
                    .bind(effective_progress_pct.map(|p| p.min(100) as i32))
                    .bind(&started_at_opt)
                    .bind(&completed_at)
                    .bind(&now)
                    .bind(item_id)
                    .bind(workspace_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
            } else if let Some(pct) = req.item_progress_pct {
                let cur_item_st: Option<(String,)> = sqlx::query_as(
                    "SELECT status FROM task_items WHERE item_id = ? AND workspace_id = ?",
                )
                .bind(item_id)
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                if let Some((st_str,)) = cur_item_st
                    && let Some(cur_st) = TaskItemStatus::parse(&st_str)
                    && (cur_st.is_terminal() || cur_st == TaskItemStatus::Paused)
                {
                    tx.commit().await.map_err(db_err)?;
                    return Ok((self.get_workspace(workspace_id).await?, false));
                }
                sqlx::query(
                    "UPDATE task_items SET progress_pct = ?, updated_at = ? WHERE item_id = ? AND workspace_id = ?",
                )
                .bind(pct.min(100) as i32)
                .bind(&now)
                .bind(item_id)
                .bind(workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
        }

        let pending_json_update: Option<Option<String>> = if req.clear_pending_interaction {
            Some(None)
        } else {
            req.pending_interaction
                .as_ref()
                .map(|pi| serde_json::to_string(pi).ok())
        };

        let ws_active_task_bind = if is_background_item_terminal_report {
            None
        } else {
            req.active_task_id.as_deref()
        };
        let ws_active_item_bind = if is_background_item_terminal_report {
            None
        } else {
            req.active_item_id.as_deref()
        };
        let report_seq_bind = if is_background_item_terminal_report {
            0i64
        } else {
            req.runtime_seq.min(i64::MAX as u64) as i64
        };

        let next_pending_json = match &pending_json_update {
            Some(v) => v.clone(),
            None => cur_pending_json.clone(),
        };
        let next_last_error = err_msg.clone().or_else(|| cur_last_error.clone());
        let version_delta: i64 = if next_status != status_str
            || next_pending_json != cur_pending_json
            || next_last_error != cur_last_error
        {
            1
        } else {
            0
        };

        let report_invalidates_audit = version_delta > 0
            || (!req.pre_checkpoint
                && req
                    .item_status
                    .is_some_and(|s| s.is_terminal() || s == TaskItemStatus::SessionIdle));
        if let Some(pi_opt) = pending_json_update {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?,
                    active_task_id = COALESCE(?, active_task_id),
                    active_item_id = COALESCE(?, active_item_id),
                    pending_interaction_json = ?,
                    last_error = COALESCE(?, last_error),
                    runtime_seq = CASE WHEN ? > runtime_seq THEN ? ELSE runtime_seq END,
                    last_harvest_audit_json = CASE WHEN ? THEN NULL ELSE last_harvest_audit_json END,
                    last_harvest_audited_at = CASE WHEN ? THEN NULL ELSE last_harvest_audited_at END,
                    updated_at = ?,
                    version = version + ?
                WHERE workspace_id = ?
                "#,
            )
            .bind(&next_status)
            .bind(ws_active_task_bind)
            .bind(ws_active_item_bind)
            .bind(pi_opt)
            .bind(&err_msg)
            .bind(report_seq_bind)
            .bind(report_seq_bind)
            .bind(report_invalidates_audit)
            .bind(report_invalidates_audit)
            .bind(&now)
            .bind(version_delta)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        } else {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?,
                    active_task_id = COALESCE(?, active_task_id),
                    active_item_id = COALESCE(?, active_item_id),
                    last_error = COALESCE(?, last_error),
                    runtime_seq = CASE WHEN ? > runtime_seq THEN ? ELSE runtime_seq END,
                    last_harvest_audit_json = CASE WHEN ? THEN NULL ELSE last_harvest_audit_json END,
                    last_harvest_audited_at = CASE WHEN ? THEN NULL ELSE last_harvest_audited_at END,
                    updated_at = ?,
                    version = version + ?
                WHERE workspace_id = ?
                "#,
            )
            .bind(&next_status)
            .bind(ws_active_task_bind)
            .bind(ws_active_item_bind)
            .bind(&err_msg)
            .bind(report_seq_bind)
            .bind(report_seq_bind)
            .bind(report_invalidates_audit)
            .bind(report_invalidates_audit)
            .bind(&now)
            .bind(version_delta)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        let triggered_on_demand_pty = if let Some(ref item_id) = req.active_item_id {
            Self::is_item_on_demand_pty_tx(&mut tx, workspace_id, item_id).await?
        } else {
            false
        };
        let allow_ws_completed = !req.pre_checkpoint
            && req.item_status.is_some_and(|s| s.is_satisfied_dependency())
            && !triggered_on_demand_pty;
        self.recompute_rollup_tx_with_options(&mut tx, workspace_id, allow_ws_completed)
            .await?;
        tx.commit().await.map_err(db_err)?;
        let updated_ws = self.get_workspace(workspace_id).await?;
        if matches!(
            updated_ws.status,
            WorkspaceStatus::Active
                | WorkspaceStatus::AwaitingInput
                | WorkspaceStatus::Paused
                | WorkspaceStatus::Migrating
                | WorkspaceStatus::Completed
                | WorkspaceStatus::Unbound
        ) {
            self.clear_pre_checkpoint_settlement(workspace_id);
        } else if !req.pre_checkpoint && !is_background_item_terminal_report {
            self.clear_pre_checkpoint_settlement_for_report(
                workspace_id,
                req.active_item_id.as_deref(),
                req.status.is_some(),
                req.epoch,
                req.runtime_seq,
            );
        }
        if updated_ws.status != WorkspaceStatus::Idle {
            self.clear_pre_checkpoint_transition(workspace_id);
        }
        Ok((updated_ws, true))
    }

    pub async fn submit_proposals(
        &self,
        workspace_id: &str,
        epoch: i64,
        instance_token: &str,
        interaction: &PendingInteraction,
    ) -> TaskFlowResult<Workspace> {
        let mut tx = self.begin_write().await?;
        let row: Option<(i64, Option<String>, String)> = sqlx::query_as(
            "SELECT current_epoch, instance_token, status FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let (cur_epoch, cur_token, cur_ws_status) = row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
        })?;
        if cur_epoch != epoch || cur_token.as_deref() != Some(instance_token) {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} stale epoch/token on submit_proposals"
            )));
        }
        if matches!(
            cur_ws_status.as_str(),
            "PAUSED" | "COMPLETED" | "MIGRATING" | "UNBOUND"
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is {cur_ws_status}; cannot accept proposals"
            )));
        }
        let item_row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM task_items WHERE item_id = ? AND workspace_id = ?")
                .bind(&interaction.item_id)
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let (item_status_str,) = item_row.ok_or_else(|| {
            TaskFlowError::Conflict(format!(
                "proposal item {} not found in workspace {workspace_id}",
                interaction.item_id
            ))
        })?;
        let item_status = TaskItemStatus::parse(&item_status_str).ok_or_else(|| {
            TaskFlowError::Conflict(format!(
                "proposal item {} has unknown status {item_status_str}",
                interaction.item_id
            ))
        })?;
        if item_status == TaskItemStatus::Paused || item_status.is_terminal() {
            return Err(TaskFlowError::Conflict(format!(
                "proposal item {} is {:?}; cannot accept proposals",
                interaction.item_id, item_status
            )));
        }

        let now = now_utc_str();
        let pi_json = serde_json::to_string(interaction).unwrap_or_default();
        sqlx::query(
            r#"
            UPDATE workspaces
            SET status = 'AWAITING_INPUT',
                pending_interaction_json = ?,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(&pi_json)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "UPDATE task_items SET status = 'AWAITING_INPUT', updated_at = ? WHERE item_id = ? AND workspace_id = ?",
        )
        .bind(&now)
        .bind(&interaction.item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        self.recompute_rollup_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    // -------------------------------------------------------------------------
    // L2: WorkTasks & L3: TaskItems (+ DAG validation & 3-tier Rollup)
    // -------------------------------------------------------------------------

    pub async fn list_work_tasks(&self, workspace_id: &str) -> TaskFlowResult<Vec<WorkTask>> {
        let _ = self.get_workspace(workspace_id).await?;
        let rows: Vec<WorkTaskRow> = sqlx::query_as(
            r#"
            SELECT task_id, workspace_id, seq_order, name, goal_description,
                   priority, status, progress_pct, task_params_json,
                   created_at, updated_at, completed_at
            FROM work_tasks
            WHERE workspace_id = ?
            ORDER BY seq_order ASC, created_at ASC, task_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(WorkTaskRow::into_model).collect()
    }

    pub async fn get_work_task(&self, task_id: &str) -> TaskFlowResult<WorkTask> {
        let row: Option<WorkTaskRow> = sqlx::query_as(
            r#"
            SELECT task_id, workspace_id, seq_order, name, goal_description,
                   priority, status, progress_pct, task_params_json,
                   created_at, updated_at, completed_at
            FROM work_tasks
            WHERE task_id = ?
            "#,
        )
        .bind(task_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| TaskFlowError::NotFound(format!("work_task {task_id} not found")))?
            .into_model()
    }

    pub(crate) async fn get_work_task_tx(
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        task_id: &str,
    ) -> TaskFlowResult<WorkTask> {
        let row: Option<WorkTaskRow> = sqlx::query_as(
            r#"
            SELECT task_id, workspace_id, seq_order, name, goal_description,
                   priority, status, progress_pct, task_params_json,
                   created_at, updated_at, completed_at
            FROM work_tasks
            WHERE task_id = ?
            "#,
        )
        .bind(task_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| TaskFlowError::NotFound(format!("work_task {task_id} not found")))?
            .into_model()
    }

    pub(crate) async fn create_work_task_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        req: CreateWorkTaskRequest,
    ) -> TaskFlowResult<WorkTask> {
        if req.name.trim().is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "work_task name is required".into(),
            ));
        }
        let _ = Self::get_workspace_tx(tx, workspace_id).await?;
        let max_seq: (i64,) = sqlx::query_as(
            "SELECT COALESCE(MAX(seq_order), 0) FROM work_tasks WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;
        let seq_order = req.seq_order.unwrap_or((max_seq.0 + 1) as u32);
        let task_id = req.task_id.unwrap_or_else(|| {
            format!(
                "TSK-{}",
                Uuid::new_v4().simple().to_string()[..8].to_uppercase()
            )
        });
        let params_json = serde_json::to_string(&req.task_params).unwrap_or_else(|_| "{}".into());
        let now = now_utc_str();

        sqlx::query(
            r#"
            INSERT INTO work_tasks (
                task_id, workspace_id, seq_order, name, goal_description,
                priority, status, progress_pct, task_params_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, ?, ?)
            "#,
        )
        .bind(&task_id)
        .bind(workspace_id)
        .bind(seq_order as i32)
        .bind(&req.name)
        .bind(&req.goal_description)
        .bind(req.priority.as_str())
        .bind(&params_json)
        .bind(&now)
        .bind(&now)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;

        Self::get_work_task_tx(tx, &task_id).await
    }

    pub async fn create_work_task(
        &self,
        workspace_id: &str,
        req: CreateWorkTaskRequest,
    ) -> TaskFlowResult<WorkTask> {
        let mut tx = self.begin_write().await?;
        let task = self.create_work_task_tx(&mut tx, workspace_id, req).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(task)
    }

    pub async fn patch_work_task(
        &self,
        task_id: &str,
        req: PatchWorkTaskRequest,
    ) -> TaskFlowResult<WorkTask> {
        let task = self.get_work_task(task_id).await?;
        let seq_order = req.seq_order.unwrap_or(task.seq_order);
        let name = req.name.unwrap_or(task.name);
        let goal_description = req.goal_description.unwrap_or(task.goal_description);
        let priority = req.priority.unwrap_or(task.priority);
        let task_params = req.task_params.unwrap_or(task.task_params);
        let now = now_utc_str();

        sqlx::query(
            r#"
            UPDATE work_tasks
            SET seq_order = ?, name = ?, goal_description = ?, priority = ?,
                task_params_json = ?, updated_at = ?
            WHERE task_id = ?
            "#,
        )
        .bind(seq_order as i32)
        .bind(&name)
        .bind(&goal_description)
        .bind(priority.as_str())
        .bind(serde_json::to_string(&task_params).unwrap_or_else(|_| "{}".into()))
        .bind(&now)
        .bind(task_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        self.get_work_task(task_id).await
    }

    pub async fn delete_work_task(&self, task_id: &str) -> TaskFlowResult<()> {
        let task = self.get_work_task(task_id).await?;
        if task.status == TaskStatus::InProgress || task.status == TaskStatus::AwaitingInput {
            return Err(TaskFlowError::Conflict(format!(
                "work_task {task_id} has active execution; pause or complete it first"
            )));
        }
        let mut tx = self.begin_write().await?;
        sqlx::query("DELETE FROM work_tasks WHERE task_id = ?")
            .bind(task_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        self.recompute_rollup_tx(&mut tx, &task.workspace_id)
            .await?;
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, &task.workspace_id)
            .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub(crate) async fn list_workspace_items_raw_tx(
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<TaskItem>> {
        let rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT i.item_id, i.task_id, i.workspace_id, i.step_index, i.depends_on_json,
                   i.name, i.exec_type, i.driver_mode, i.driver_config_json, i.exec_command, i.quiesce_hook_cmd,
                   i.env_overrides_json, i.resumable, i.cross_platform, i.status, i.progress_pct,
                   i.structured_outcome_json, i.turn_harvest_json, i.guard_runs_json, i.outcome_acknowledged_at, i.superseded_by_item_id, i.outcome_ack_note, i.last_error, i.started_at, i.updated_at, i.completed_at
            FROM task_items i
            JOIN work_tasks t ON i.task_id = t.task_id
            WHERE i.workspace_id = ?
            ORDER BY t.seq_order ASC, i.step_index ASC, i.item_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(TaskItemRow::into_model).collect()
    }

    pub(crate) async fn next_auto_dispatchable_item_exec_type_tx(
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<String>> {
        let items = Self::list_workspace_items_raw_tx(tx, workspace_id).await?;
        Ok(select_next_auto_dispatchable_item_exec_type(
            &items, None, false,
        ))
    }

    async fn list_workspace_items_raw(&self, workspace_id: &str) -> TaskFlowResult<Vec<TaskItem>> {
        let rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT i.item_id, i.task_id, i.workspace_id, i.step_index, i.depends_on_json,
                   i.name, i.exec_type, i.driver_mode, i.driver_config_json, i.exec_command, i.quiesce_hook_cmd,
                   i.env_overrides_json, i.resumable, i.cross_platform, i.status, i.progress_pct,
                   i.structured_outcome_json, i.turn_harvest_json, i.guard_runs_json, i.outcome_acknowledged_at, i.superseded_by_item_id, i.outcome_ack_note, i.last_error, i.started_at, i.updated_at, i.completed_at
            FROM task_items i
            JOIN work_tasks t ON i.task_id = t.task_id
            WHERE i.workspace_id = ?
            ORDER BY t.seq_order ASC, i.step_index ASC, i.item_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(TaskItemRow::into_model).collect()
    }

    pub async fn list_workspace_items(&self, workspace_id: &str) -> TaskFlowResult<Vec<TaskItem>> {
        let exists: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM workspaces WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        if exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "workspace {workspace_id} not found"
            )));
        }
        self.list_workspace_items_raw(workspace_id).await
    }

    pub async fn list_task_items(&self, task_id: &str) -> TaskFlowResult<Vec<TaskItem>> {
        let _ = self.get_work_task(task_id).await?;
        let rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE task_id = ?
            ORDER BY step_index ASC, item_id ASC
            "#,
        )
        .bind(task_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(TaskItemRow::into_model).collect()
    }

    pub async fn get_task_item(&self, item_id: &str) -> TaskFlowResult<TaskItem> {
        let row: Option<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE item_id = ?
            "#,
        )
        .bind(item_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| TaskFlowError::NotFound(format!("task_item {item_id} not found")))?
            .into_model()
    }

    pub async fn acknowledge_task_item_outcome(
        &self,
        workspace_id: &str,
        item_id: &str,
        superseded_by_item_id: Option<&str>,
        note: Option<&str>,
    ) -> TaskFlowResult<TaskItem> {
        let _ = self.get_workspace(workspace_id).await?;
        let mut tx = self.begin_write().await?;
        let item = Self::get_item_tx(&mut tx, item_id).await?;
        if item.workspace_id != workspace_id {
            return Err(TaskFlowError::NotFound(format!(
                "task_item {item_id} not found in workspace {workspace_id}"
            )));
        }
        if !matches!(
            item.status,
            TaskItemStatus::Completed
                | TaskItemStatus::SessionIdle
                | TaskItemStatus::Failed
                | TaskItemStatus::Skipped
        ) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "task_item '{item_id}' in status {} cannot be acknowledged while active or pending",
                item.status.as_str()
            )));
        }
        let clean_superseded = superseded_by_item_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let Some(ref sup_id) = clean_superseded {
            if sup_id == item_id {
                return Err(TaskFlowError::InvalidRequest(
                    "superseded_by_item_id cannot reference the same task_item".into(),
                ));
            }
            let sup_item = Self::get_item_tx(&mut tx, sup_id).await?;
            if sup_item.workspace_id != workspace_id {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "superseded_by_item_id '{sup_id}' does not belong to workspace '{workspace_id}'"
                )));
            }
            if !matches!(
                sup_item.status,
                TaskItemStatus::Completed | TaskItemStatus::SessionIdle
            ) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "superseded_by_item_id '{sup_id}' must be COMPLETED or SESSION_IDLE"
                )));
            }
            let Some(ref th) = sup_item.turn_harvest else {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "superseded_by_item_id '{sup_id}' lacks turn_harvest record"
                )));
            };
            let ga = taskflow_proto::reconcile_harvest_goal_alignment(
                th.goal_alignment.as_deref(),
                th.review_verdict.as_deref(),
                th.severity_counts,
            )
            .unwrap_or_default();
            let sev_bad = th.severity_counts.is_some_and(|c| c.p0 > 0 || c.p1 > 0);
            if !matches!(ga.as_str(), "PASS" | "INTENTIONAL_CHANGE") || sev_bad {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "superseded_by_item_id '{sup_id}' must have clean PASS/INTENTIONAL_CHANGE harvest (got '{ga}')"
                )));
            }
            if sup_item.guard_runs.iter().any(|g| {
                g.enforcement == taskflow_proto::GuardEnforcementMode::Required
                    && g.status.is_failure()
            }) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "superseded_by_item_id '{sup_id}' has failed REQUIRED guard_runs"
                )));
            }
            let remaining_open = taskflow_proto::filter_harvest_open_items(
                th.open_items
                    .iter()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect(),
                true,
                Some(ga.as_str()),
                th.review_verdict.as_deref(),
                th.severity_counts,
            );
            if !remaining_open.is_empty() {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "superseded_by_item_id '{sup_id}' still has actionable open_items"
                )));
            }
        }
        let clean_note = note
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(500).collect::<String>());
        let now = now_utc_str();
        sqlx::query(
            r#"
            UPDATE task_items
            SET outcome_acknowledged_at = ?,
                superseded_by_item_id = ?,
                outcome_ack_note = ?
            WHERE item_id = ? AND workspace_id = ?
            "#,
        )
        .bind(&now)
        .bind(&clean_superseded)
        .bind(&clean_note)
        .bind(item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "UPDATE workspaces SET last_harvest_audit_json = NULL, last_harvest_audited_at = NULL WHERE workspace_id = ?",
        )
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        let updated = Self::get_item_tx(&mut tx, item_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub(crate) async fn create_task_item_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        task_id: &str,
        req: CreateTaskItemRequest,
    ) -> TaskFlowResult<TaskItem> {
        let has_acp_prompt = req.driver_mode == ExecutionDriverMode::AcpAgent
            && req
                .driver_config
                .as_ref()
                .and_then(|v| v.get("prompt").and_then(|p| p.as_str()))
                .is_some_and(|p| !p.trim().is_empty());
        if req.name.trim().is_empty() || (req.exec_command.trim().is_empty() && !has_acp_prompt) {
            return Err(TaskFlowError::InvalidRequest(
                "task_item name and exec_command (or ACP prompt) are required".into(),
            ));
        }

        let task_ws: Option<(String,)> =
            sqlx::query_as("SELECT workspace_id FROM work_tasks WHERE task_id = ?")
                .bind(task_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(db_err)?;
        let (owner_ws,) = task_ws
            .ok_or_else(|| TaskFlowError::NotFound(format!("work_task {task_id} not found")))?;
        if owner_ws != workspace_id {
            return Err(TaskFlowError::InvalidRequest(format!(
                "work_task {task_id} belongs to workspace {owner_ws}, not {workspace_id}"
            )));
        }

        let max_step: (i64,) =
            sqlx::query_as("SELECT COALESCE(MAX(step_index), 0) FROM task_items WHERE task_id = ?")
                .bind(task_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(db_err)?;
        let step_index = req.step_index.unwrap_or((max_step.0 + 1) as u32);
        let item_id = req.item_id.unwrap_or_else(|| {
            format!(
                "ITM-{}",
                Uuid::new_v4().simple().to_string()[..8].to_uppercase()
            )
        });

        Self::validate_item_dependencies_tx(tx, workspace_id, &item_id, &req.depends_on).await?;

        let deps_json = serde_json::to_string(&req.depends_on).unwrap_or_else(|_| "[]".into());
        let env_json = serde_json::to_string(&req.env_overrides).unwrap_or_else(|_| "{}".into());
        let driver_config_json = req
            .driver_config
            .as_ref()
            .and_then(|v| serde_json::to_string(v).ok());
        let now = now_utc_str();

        sqlx::query(
            r#"
            INSERT INTO task_items (
                item_id, task_id, workspace_id, step_index, depends_on_json,
                name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                env_overrides_json, resumable, cross_platform, status, progress_pct, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?)
            "#,
        )
        .bind(&item_id)
        .bind(task_id)
        .bind(workspace_id)
        .bind(step_index as i32)
        .bind(&deps_json)
        .bind(&req.name)
        .bind(&req.exec_type)
        .bind(req.driver_mode.as_str())
        .bind(&driver_config_json)
        .bind(&req.exec_command)
        .bind(&req.quiesce_hook_cmd)
        .bind(&env_json)
        .bind(if req.resumable { 1 } else { 0 })
        .bind(if req.cross_platform { 1 } else { 0 })
        .bind(&now)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;

        Self::get_item_tx(tx, &item_id).await
    }

    pub async fn create_task_item(
        &self,
        workspace_id: &str,
        task_id: &str,
        req: CreateTaskItemRequest,
    ) -> TaskFlowResult<TaskItem> {
        let mut tx = self.begin_write().await?;
        let item = self
            .create_task_item_tx(&mut tx, workspace_id, task_id, req)
            .await?;
        self.recompute_rollup_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        self.get_task_item(&item.item_id).await
    }

    pub(crate) async fn patch_task_item_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        item_id: &str,
        req: PatchTaskItemRequest,
    ) -> TaskFlowResult<TaskItem> {
        let item = Self::get_item_tx(tx, item_id).await?;
        if matches!(
            item.status,
            TaskItemStatus::Running | TaskItemStatus::AwaitingInput
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "cannot modify active task_item {item_id}"
            )));
        }

        let depends_on = req.depends_on.unwrap_or(item.depends_on);
        Self::validate_item_dependencies_tx(tx, &item.workspace_id, item_id, &depends_on).await?;

        let step_index = req.step_index.unwrap_or(item.step_index);
        let name = req.name.unwrap_or(item.name);
        let driver_mode = req.driver_mode.unwrap_or(item.driver_mode);
        let driver_config = req.driver_config.or(item.driver_config);
        let driver_config_json = driver_config
            .as_ref()
            .and_then(|v| serde_json::to_string(v).ok());
        let exec_command = req.exec_command.unwrap_or(item.exec_command);
        let quiesce_hook_cmd = req.quiesce_hook_cmd.or(item.quiesce_hook_cmd);
        let env_overrides = req.env_overrides.unwrap_or(item.env_overrides);
        let resumable = req.resumable.unwrap_or(item.resumable);
        let cross_platform = req.cross_platform.unwrap_or(item.cross_platform);
        let now = now_utc_str();

        sqlx::query(
            r#"
            UPDATE task_items
            SET step_index = ?, depends_on_json = ?, name = ?, driver_mode = ?,
                driver_config_json = ?, exec_command = ?, quiesce_hook_cmd = ?, env_overrides_json = ?,
                resumable = ?, cross_platform = ?, updated_at = ?
            WHERE item_id = ?
            "#,
        )
        .bind(step_index as i32)
        .bind(serde_json::to_string(&depends_on).unwrap_or_else(|_| "[]".into()))
        .bind(&name)
        .bind(driver_mode.as_str())
        .bind(&driver_config_json)
        .bind(&exec_command)
        .bind(&quiesce_hook_cmd)
        .bind(serde_json::to_string(&env_overrides).unwrap_or_else(|_| "{}".into()))
        .bind(if resumable { 1 } else { 0 })
        .bind(if cross_platform { 1 } else { 0 })
        .bind(&now)
        .bind(item_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;

        Self::get_item_tx(tx, item_id).await
    }

    pub async fn patch_task_item(
        &self,
        item_id: &str,
        req: PatchTaskItemRequest,
    ) -> TaskFlowResult<TaskItem> {
        let mut tx = self.begin_write().await?;
        let item = self.patch_task_item_tx(&mut tx, item_id, req).await?;
        self.recompute_rollup_tx_with_options(&mut tx, &item.workspace_id, false)
            .await?;
        tx.commit().await.map_err(db_err)?;
        self.get_task_item(item_id).await
    }

    pub async fn delete_task_item(&self, item_id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let item = Self::get_item_tx(&mut tx, item_id).await?;
        if matches!(
            item.status,
            TaskItemStatus::Running | TaskItemStatus::AwaitingInput
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "cannot delete active task_item {item_id}"
            )));
        }
        sqlx::query("DELETE FROM task_items WHERE item_id = ?")
            .bind(item_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        self.recompute_rollup_tx_with_options(&mut tx, &item.workspace_id, false)
            .await?;
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, &item.workspace_id)
            .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub(crate) async fn apply_task_item_action_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        item_id: &str,
        action: TaskItemAction,
        reason: Option<&str>,
    ) -> TaskFlowResult<TaskItem> {
        let item = Self::get_item_tx(tx, item_id).await?;
        let ws_status_row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM workspaces WHERE workspace_id = ?")
                .bind(&item.workspace_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(db_err)?;
        if ws_status_row
            .as_ref()
            .is_some_and(|(s,)| s == WorkspaceStatus::Migrating.as_str())
        {
            return Err(TaskFlowError::Conflict(format!(
                "cannot apply item action {action:?} while workspace {} is MIGRATING",
                item.workspace_id
            )));
        }
        let was_blocking = item.is_blocking_serial_dispatch();
        let was_awaiting_input = item.status == TaskItemStatus::AwaitingInput;

        let target_status = match (item.status, action) {
            (
                TaskItemStatus::Pending | TaskItemStatus::Ready | TaskItemStatus::Paused,
                TaskItemAction::Start | TaskItemAction::Resume,
            ) => TaskItemStatus::Ready,
            (TaskItemStatus::Failed, TaskItemAction::Retry) => TaskItemStatus::Ready,
            (
                TaskItemStatus::Running
                | TaskItemStatus::AwaitingInput
                | TaskItemStatus::SessionIdle
                | TaskItemStatus::Ready,
                TaskItemAction::Pause,
            ) => TaskItemStatus::Paused,
            (
                TaskItemStatus::Pending
                | TaskItemStatus::Ready
                | TaskItemStatus::Running
                | TaskItemStatus::AwaitingInput
                | TaskItemStatus::SessionIdle
                | TaskItemStatus::Paused
                | TaskItemStatus::Failed,
                TaskItemAction::Skip,
            ) => TaskItemStatus::Skipped,
            (from, _) => {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot apply item action {action:?} in status {:?}",
                    from
                )));
            }
        };

        let now = now_utc_str();
        let completed_at = if target_status == TaskItemStatus::Skipped {
            Some(now.clone())
        } else {
            None
        };
        let progress_pct = if target_status == TaskItemStatus::Skipped {
            100
        } else if action == TaskItemAction::Retry {
            0
        } else {
            item.progress_pct as i32
        };

        let updated_driver_cfg = if matches!(
            action,
            TaskItemAction::Start | TaskItemAction::Resume | TaskItemAction::Retry
        ) && !item.is_auto_dispatch_enabled()
        {
            item.driver_config.as_ref().map(|cfg| {
                let mut cloned = cfg.clone();
                if let Some(map) = cloned.as_object_mut() {
                    map.remove("auto_dispatch");
                }
                serde_json::to_string(&cloned).unwrap_or_else(|_| "{}".to_string())
            })
        } else {
            None
        };

        if let Some(cfg_json) = updated_driver_cfg {
            sqlx::query(
                r#"
                UPDATE task_items
                SET status = ?,
                    progress_pct = ?,
                    last_error = ?,
                    completed_at = COALESCE(?, completed_at),
                    driver_config_json = ?,
                    updated_at = ?
                WHERE item_id = ?
                "#,
            )
            .bind(target_status.as_str())
            .bind(progress_pct)
            .bind(reason)
            .bind(&completed_at)
            .bind(&cfg_json)
            .bind(&now)
            .bind(item_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
        } else {
            sqlx::query(
                r#"
                UPDATE task_items
                SET status = ?,
                    progress_pct = ?,
                    last_error = ?,
                    completed_at = COALESCE(?, completed_at),
                    updated_at = ?
                WHERE item_id = ?
                "#,
            )
            .bind(target_status.as_str())
            .bind(progress_pct)
            .bind(reason)
            .bind(&completed_at)
            .bind(&now)
            .bind(item_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
        }

        if action == TaskItemAction::Retry {
            sqlx::query(
                r#"
                UPDATE workspace_managed_subsessions
                SET status = 'PENDING',
                    review_item_id = NULL,
                    review_note = NULL,
                    updated_at = ?
                WHERE workspace_id = ?
                  AND item_id = ?
                  AND status IN ('PENDING_MAIN_REVIEW', 'REVIEWING', 'FAILED')
                "#,
            )
            .bind(&now)
            .bind(&item.workspace_id)
            .bind(item_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
        }

        if matches!(action, TaskItemAction::Pause | TaskItemAction::Skip) {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET active_item_id = NULL,
                    pending_interaction_json = CASE WHEN ? THEN NULL ELSE pending_interaction_json END,
                    updated_at = ?,
                    version = version + 1
                WHERE workspace_id = ? AND active_item_id = ?
                "#,
            )
            .bind(was_awaiting_input)
            .bind(&now)
            .bind(&item.workspace_id)
            .bind(item_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;

            if was_awaiting_input {
                sqlx::query(
                    r#"
                    UPDATE workspaces
                    SET pending_interaction_json = NULL,
                        updated_at = ?,
                        version = version + 1
                    WHERE workspace_id = ? AND pending_interaction_json IS NOT NULL
                    "#,
                )
                .bind(&now)
                .bind(&item.workspace_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
            }
        }

        let allow_ws_completed = !(item.is_on_demand_pty() && action == TaskItemAction::Skip);
        self.recompute_rollup_tx_with_options(tx, &item.workspace_id, allow_ws_completed)
            .await?;
        if was_blocking && matches!(action, TaskItemAction::Pause | TaskItemAction::Skip) {
            let remaining_blocking: (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM task_items WHERE workspace_id = ? AND status IN ('RUNNING', 'AWAITING_INPUT')",
            )
            .bind(&item.workspace_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(db_err)?;
            if remaining_blocking.0 == 0 {
                sqlx::query(
                    r#"
                    UPDATE workspaces
                    SET status = 'IDLE', updated_at = ?, version = version + 1
                    WHERE workspace_id = ?
                      AND assigned_node_id IS NOT NULL
                      AND status IN ('ACTIVE', 'AWAITING_INPUT')
                    "#,
                )
                .bind(&now)
                .bind(&item.workspace_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
            }
        }
        if target_status != item.status {
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(tx, &item.workspace_id)
                .await?;
        }
        Self::get_item_tx(tx, item_id).await
    }

    pub async fn apply_task_item_action(
        &self,
        item_id: &str,
        action: TaskItemAction,
        reason: Option<&str>,
    ) -> TaskFlowResult<TaskItem> {
        let mut tx = self.begin_write().await?;
        let item = self
            .apply_task_item_action_tx(&mut tx, item_id, action, reason)
            .await?;
        tx.commit().await.map_err(db_err)?;
        if matches!(action, TaskItemAction::Pause | TaskItemAction::Skip) {
            self.clear_pre_checkpoint_settlement_if_matching(
                &item.workspace_id,
                Some(&item.item_id),
                None,
            );
            if let Ok(ws) = self.get_workspace(&item.workspace_id).await
                && ws.status != WorkspaceStatus::Idle
            {
                self.clear_pre_checkpoint_transition(&item.workspace_id);
            }
        }
        Ok(item)
    }

    pub async fn accept_proposed_items(
        &self,
        workspace_id: &str,
        fallback_task_id: &str,
        proposals: &[ProposedTaskItem],
        approved_keys: &[String],
    ) -> TaskFlowResult<Vec<TaskItem>> {
        let (items, _) = self
            .accept_proposed_items_idempotent(
                workspace_id,
                fallback_task_id,
                None,
                proposals,
                approved_keys,
            )
            .await?;
        Ok(items)
    }

    pub async fn lookup_proposed_items_idempotency(
        &self,
        workspace_id: &str,
        idempotency_key: &str,
    ) -> TaskFlowResult<Option<Vec<String>>> {
        let key = idempotency_key.trim();
        if key.is_empty() {
            return Ok(None);
        }
        let scoped_key = format!("prop:{workspace_id}:{key}");
        let existing: Option<(Option<String>,)> =
            sqlx::query_as("SELECT result_json FROM idempotency_keys WHERE request_id = ?")
                .bind(&scoped_key)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        let Some((result_json,)) = existing else {
            return Ok(None);
        };
        let cached_ids: Vec<String> = result_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
        Ok(Some(cached_ids))
    }

    pub async fn accept_proposed_items_idempotent(
        &self,
        workspace_id: &str,
        fallback_task_id: &str,
        idempotency_key: Option<&str>,
        proposals: &[ProposedTaskItem],
        approved_keys: &[String],
    ) -> TaskFlowResult<(Vec<TaskItem>, bool)> {
        let scoped_key = idempotency_key
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(|k| format!("prop:{workspace_id}:{k}"));

        let approved_set: HashSet<&str> = approved_keys.iter().map(String::as_str).collect();
        let mut tx = self.begin_write().await?;

        if let Some(ref req_id) = scoped_key {
            let existing: Option<(Option<String>,)> =
                sqlx::query_as("SELECT result_json FROM idempotency_keys WHERE request_id = ?")
                    .bind(req_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if let Some((result_json,)) = existing {
                let cached_ids: Vec<String> = result_json
                    .as_deref()
                    .and_then(|s| serde_json::from_str(s).ok())
                    .unwrap_or_default();
                tx.commit().await.map_err(db_err)?;
                let mut items = Vec::with_capacity(cached_ids.len());
                for id in cached_ids {
                    if let Ok(item) = self.get_task_item(&id).await {
                        items.push(item);
                    }
                }
                return Ok((items, true));
            }
        }

        let mut created_ids = Vec::new();
        let now = now_utc_str();

        for proposal in proposals {
            if !approved_set.contains(proposal.proposal_key.as_str()) {
                continue;
            }
            let target_task_id = proposal
                .target_task_id
                .as_deref()
                .unwrap_or(fallback_task_id);
            let task_ws: Option<(String,)> =
                sqlx::query_as("SELECT workspace_id FROM work_tasks WHERE task_id = ?")
                    .bind(target_task_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            let Some((owner_ws,)) = task_ws else {
                return Err(TaskFlowError::NotFound(format!(
                    "proposal target work_task {target_task_id} not found"
                )));
            };
            if owner_ws != workspace_id {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "proposal target work_task {target_task_id} belongs to another workspace"
                )));
            }

            let max_step: (i64,) = sqlx::query_as(
                "SELECT COALESCE(MAX(step_index), 0) FROM task_items WHERE task_id = ?",
            )
            .bind(target_task_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
            let item_id = format!(
                "ITM-{}",
                Uuid::new_v4().simple().to_string()[..8].to_uppercase()
            );

            Self::validate_item_dependencies_tx(
                &mut tx,
                workspace_id,
                &item_id,
                &proposal.depends_on,
            )
            .await?;

            let prop_driver_cfg = proposal
                .driver_config
                .as_ref()
                .and_then(|v| serde_json::to_string(v).ok());
            sqlx::query(
                r#"
                INSERT INTO task_items (
                    item_id, task_id, workspace_id, step_index, depends_on_json,
                    name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                    env_overrides_json, resumable, cross_platform, status, progress_pct, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'PROCESS', ?, ?, ?, NULL, '{}', ?, ?, 'PENDING', 0, ?)
                "#,
            )
            .bind(&item_id)
            .bind(target_task_id)
            .bind(workspace_id)
            .bind((max_step.0 + 1) as i32)
            .bind(serde_json::to_string(&proposal.depends_on).unwrap_or_else(|_| "[]".into()))
            .bind(&proposal.name)
            .bind(proposal.driver_mode.as_str())
            .bind(&prop_driver_cfg)
            .bind(&proposal.exec_command)
            .bind(if proposal.resumable { 1 } else { 0 })
            .bind(if proposal.cross_platform { 1 } else { 0 })
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            created_ids.push(item_id);
        }

        sqlx::query(
            r#"
            UPDATE task_items
            SET status = 'RUNNING', updated_at = ?
            WHERE workspace_id = ? AND status = 'AWAITING_INPUT'
            "#,
        )
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            r#"
            UPDATE workspaces
            SET pending_interaction_json = NULL,
                status = CASE WHEN status = 'AWAITING_INPUT' THEN 'ACTIVE' ELSE status END,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        if let Some(ref req_id) = scoped_key {
            let result_json = serde_json::to_string(&created_ids).unwrap_or_else(|_| "[]".into());
            sqlx::query(
                "INSERT INTO idempotency_keys (request_id, workspace_id, result_json, created_at) VALUES (?, ?, ?, ?)",
            )
            .bind(req_id)
            .bind(workspace_id)
            .bind(&result_json)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        self.recompute_rollup_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;

        let mut items = Vec::with_capacity(created_ids.len());
        for id in created_ids {
            items.push(self.get_task_item(&id).await?);
        }
        Ok((items, false))
    }

    pub async fn compensate_proposed_items(
        &self,
        workspace_id: &str,
        idempotency_key: Option<&str>,
        created_item_ids: &[String],
        restore_interaction: &PendingInteraction,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();

        for item_id in created_item_ids {
            sqlx::query("DELETE FROM task_items WHERE item_id = ? AND workspace_id = ?")
                .bind(item_id)
                .bind(workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }

        if let Some(key) = idempotency_key.map(str::trim).filter(|k| !k.is_empty()) {
            let scoped = format!("prop:{workspace_id}:{key}");
            sqlx::query("DELETE FROM idempotency_keys WHERE request_id = ?")
                .bind(scoped)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }

        sqlx::query(
            "UPDATE task_items SET status = 'AWAITING_INPUT', updated_at = ? WHERE item_id = ? AND workspace_id = ?",
        )
        .bind(&now)
        .bind(&restore_interaction.item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let pending_json = serde_json::to_string(restore_interaction).ok();
        sqlx::query(
            r#"
            UPDATE workspaces
            SET pending_interaction_json = ?,
                status = 'AWAITING_INPUT',
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(pending_json)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        self.recompute_rollup_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn enable_task_item_auto_dispatch(&self, item_id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let item = Self::get_item_tx(&mut tx, item_id).await?;
        if item.is_auto_dispatch_enabled() {
            return Ok(());
        }
        let Some(mut cfg) = item.driver_config else {
            return Ok(());
        };
        if let Some(map) = cfg.as_object_mut() {
            map.remove("auto_dispatch");
        }
        let now = now_utc_str();
        let cfg_json = serde_json::to_string(&cfg).unwrap_or_else(|_| "{}".to_string());
        sqlx::query(
            "UPDATE task_items SET driver_config_json = ?, updated_at = ? WHERE item_id = ?",
        )
        .bind(&cfg_json)
        .bind(&now)
        .bind(item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn next_auto_dispatchable_item_exec_type_assuming_settled(
        &self,
        workspace_id: &str,
        settling_item_id: Option<&str>,
        assume_satisfied: bool,
    ) -> TaskFlowResult<Option<String>> {
        let items = self.list_workspace_items_raw(workspace_id).await?;
        Ok(select_next_auto_dispatchable_item_exec_type(
            &items,
            settling_item_id,
            assume_satisfied,
        ))
    }

    async fn next_auto_dispatchable_item_exec_type(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<String>> {
        self.next_auto_dispatchable_item_exec_type_assuming_settled(workspace_id, None, false)
            .await
    }

    pub async fn next_auto_dispatchable_item(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<(WorkTask, TaskItem)>> {
        let items = self.list_workspace_items(workspace_id).await?;
        let blocked_or_active = items.iter().any(|it| it.is_blocking_serial_dispatch());
        if blocked_or_active {
            return Ok(None);
        }

        let satisfied: HashSet<&str> = items
            .iter()
            .filter(|it| it.status.is_satisfied_dependency())
            .map(|it| it.item_id.as_str())
            .collect();

        for item in &items {
            if matches!(item.status, TaskItemStatus::Pending | TaskItemStatus::Ready)
                && item.is_auto_dispatch_enabled()
                && item
                    .depends_on
                    .iter()
                    .all(|dep| satisfied.contains(dep.as_str()))
            {
                let task = self.get_work_task(&item.task_id).await?;
                return Ok(Some((task, item.clone())));
            }
        }
        Ok(None)
    }

    pub async fn next_runnable_item(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<(WorkTask, TaskItem)>> {
        self.next_runnable_item_preferring(workspace_id, None).await
    }

    pub async fn next_runnable_item_preferring(
        &self,
        workspace_id: &str,
        preferred_item_id: Option<&str>,
    ) -> TaskFlowResult<Option<(WorkTask, TaskItem)>> {
        let items = self.list_workspace_items(workspace_id).await?;
        // `SessionIdle` on a multi-turn ACP session means it is parked between turns (no active
        // execution on the Agent), so it must not block independent READY items (such as
        // WorkTasks or isolated draft-* sessions) from being scheduled. In contrast, `SessionIdle`
        // on a non-`MultiTurn` item represents an in-flight `pre_checkpoint` commit that still
        // blocks serial dispatch until `STATE_COMMIT` lands. Items that explicitly `depends_on`
        // any `SessionIdle` item remain blocked below because `SessionIdle.is_satisfied_dependency()`
        // is false.
        let active_exists = items.iter().any(|it| it.is_blocking_serial_dispatch());
        if active_exists {
            return Ok(None);
        }

        let satisfied: HashSet<&str> = items
            .iter()
            .filter(|it| it.status.is_satisfied_dependency())
            .map(|it| it.item_id.as_str())
            .collect();

        if let Some(pref_id) = preferred_item_id {
            if let Some(item) = items.iter().find(|it| it.item_id == pref_id) {
                if matches!(item.status, TaskItemStatus::Pending | TaskItemStatus::Ready)
                    && item
                        .depends_on
                        .iter()
                        .all(|dep| satisfied.contains(dep.as_str()))
                {
                    let task = self.get_work_task(&item.task_id).await?;
                    return Ok(Some((task, item.clone())));
                }
            }
        }

        for item in &items {
            if matches!(item.status, TaskItemStatus::Pending | TaskItemStatus::Ready)
                && item
                    .depends_on
                    .iter()
                    .all(|dep| satisfied.contains(dep.as_str()))
            {
                let task = self.get_work_task(&item.task_id).await?;
                return Ok(Some((task, item.clone())));
            }
        }
        Ok(None)
    }

    /// Find an existing `SESSION_IDLE` ACP item for `(workspace_id, session_key)` or create a
    /// new `MULTI_TURN` `ACP_AGENT` `TaskItem` under `"ACP 常会话任务"`.
    pub async fn ensure_session_turn_item(
        &self,
        workspace_id: &str,
        session_key: &str,
        agent_profile: &str,
        permission_mode: AcpPermissionMode,
        prompt: &str,
    ) -> TaskFlowResult<(WorkTask, TaskItem, bool)> {
        self.ensure_session_turn_item_with_options(
            workspace_id,
            session_key,
            agent_profile,
            permission_mode,
            prompt,
            None,
            None,
            &[],
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn ensure_session_turn_item_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        session_key: &str,
        agent_profile: &str,
        permission_mode: AcpPermissionMode,
        prompt: &str,
        model: Option<&str>,
        thought_level: Option<&str>,
        attachments: &[taskflow_proto::TurnAttachmentRef],
        system_context: Option<&str>,
        turn_id: Option<&str>,
    ) -> TaskFlowResult<(Workspace, WorkTask, TaskItem, bool)> {
        let (ws, task, item, reused_idle, _, _) = self
            .ensure_session_turn_item_internal_tx(
                tx,
                workspace_id,
                session_key,
                agent_profile,
                permission_mode,
                prompt,
                model,
                thought_level,
                attachments,
                system_context,
                turn_id,
            )
            .await?;
        Ok((ws, task, item, reused_idle))
    }

    pub async fn heal_orphaned_single_turn_session_idle_items(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<u64> {
        let mut tx = self.begin_write().await?;
        let healed = self
            .heal_orphaned_single_turn_session_idle_items_tx(&mut tx, workspace_id)
            .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(healed)
    }

    pub(crate) async fn heal_orphaned_single_turn_session_idle_items_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<u64> {
        let ws = Self::get_workspace_tx(tx, workspace_id).await?;
        if !matches!(ws.status, WorkspaceStatus::Idle | WorkspaceStatus::Active) {
            return Ok(0);
        }
        let idle_rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE workspace_id = ? AND status = 'SESSION_IDLE'
            ORDER BY step_index ASC, item_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        let now = now_utc_str();
        let mut healed = 0u64;
        for row in idle_rows {
            let it = row.into_model()?;
            if it.is_multiturn_acp() {
                continue;
            }
            let latest_outcome: Option<(String,)> = sqlx::query_as(
                r#"
                SELECT committed_at
                FROM authoritative_workspace_states
                WHERE workspace_id = ?
                  AND epoch <= ?
                  AND trigger_item_id = ?
                  AND commit_reason = 'TASK_OUTCOME'
                ORDER BY epoch DESC, context_revision DESC
                LIMIT 1
                "#,
            )
            .bind(workspace_id)
            .bind(ws.current_epoch)
            .bind(&it.item_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_err)?;
            let Some((committed_at,)) = latest_outcome else {
                continue;
            };
            let is_stale_outcome = match (parse_utc(&committed_at), parse_utc(&it.updated_at)) {
                (Some(c), Some(u)) => c < u,
                _ => committed_at.as_str() < it.updated_at.as_str(),
            };
            if is_stale_outcome {
                continue;
            }
            let res = sqlx::query(
                r#"
                UPDATE task_items
                SET status = 'COMPLETED',
                    progress_pct = 100,
                    completed_at = COALESCE(completed_at, ?),
                    updated_at = ?
                WHERE item_id = ? AND workspace_id = ? AND status = 'SESSION_IDLE'
                "#,
            )
            .bind(&committed_at)
            .bind(&now)
            .bind(&it.item_id)
            .bind(workspace_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
            if res.rows_affected() > 0 {
                sqlx::query(
                    r#"
                    UPDATE workspaces
                    SET active_item_id = NULL, updated_at = ?, version = version + 1
                    WHERE workspace_id = ? AND active_item_id = ?
                    "#,
                )
                .bind(&now)
                .bind(workspace_id)
                .bind(&it.item_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
                healed += res.rows_affected();
            }
        }
        if healed > 0 {
            self.recompute_rollup_tx_full(tx, workspace_id, false, true, false)
                .await?;
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(tx, workspace_id).await?;
        }
        Ok(healed)
    }

    async fn heal_idle_confirmed_single_turn_session_idle_items_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        current_epoch: i64,
        now: &str,
    ) -> TaskFlowResult<u64> {
        const MISSING_OUTCOME_ERR: &str = "单轮任务在状态提交确认前节点已进入空闲且未找到 TASK_OUTCOME 权威提交记录，已自动标记失败以解除串行阻塞";
        let idle_rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE workspace_id = ? AND status = 'SESSION_IDLE'
            ORDER BY step_index ASC, item_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        let mut healed = 0u64;
        for row in idle_rows {
            let it = row.into_model()?;
            if it.is_multiturn_acp() {
                continue;
            }
            let latest_outcome: Option<(String,)> = sqlx::query_as(
                r#"
                SELECT committed_at
                FROM authoritative_workspace_states
                WHERE workspace_id = ?
                  AND epoch <= ?
                  AND trigger_item_id = ?
                  AND commit_reason = 'TASK_OUTCOME'
                ORDER BY epoch DESC, context_revision DESC
                LIMIT 1
                "#,
            )
            .bind(workspace_id)
            .bind(current_epoch)
            .bind(&it.item_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_err)?;
            if let Some((committed_at,)) = latest_outcome {
                let res = sqlx::query(
                    r#"
                    UPDATE task_items
                    SET status = 'COMPLETED',
                        progress_pct = 100,
                        completed_at = COALESCE(completed_at, ?),
                        updated_at = ?
                    WHERE item_id = ? AND workspace_id = ? AND status = 'SESSION_IDLE'
                    "#,
                )
                .bind(&committed_at)
                .bind(now)
                .bind(&it.item_id)
                .bind(workspace_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
                if res.rows_affected() > 0 {
                    sqlx::query(
                        r#"
                        UPDATE workspaces
                        SET active_item_id = NULL, updated_at = ?, version = version + 1
                        WHERE workspace_id = ? AND active_item_id = ?
                        "#,
                    )
                    .bind(now)
                    .bind(workspace_id)
                    .bind(&it.item_id)
                    .execute(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    healed += res.rows_affected();
                }
            } else {
                const MISSING_OUTCOME_HEARTBEAT_GRACE_SECS: i64 = 30;
                let missing_outcome_grace_elapsed = parse_utc(now)
                    .zip(parse_utc(&it.updated_at))
                    .is_some_and(|(cur, updated)| {
                        (cur - updated).num_seconds() >= MISSING_OUTCOME_HEARTBEAT_GRACE_SECS
                    });
                if !missing_outcome_grace_elapsed {
                    continue;
                }
                let res = sqlx::query(
                    r#"
                    UPDATE task_items
                    SET status = 'FAILED',
                        last_error = COALESCE(NULLIF(TRIM(last_error), ''), ?),
                        updated_at = ?
                    WHERE item_id = ? AND workspace_id = ? AND status = 'SESSION_IDLE'
                    "#,
                )
                .bind(MISSING_OUTCOME_ERR)
                .bind(now)
                .bind(&it.item_id)
                .bind(workspace_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
                if res.rows_affected() > 0 {
                    sqlx::query(
                        r#"
                        UPDATE workspaces
                        SET last_error = COALESCE(NULLIF(TRIM(last_error), ''), ?),
                            updated_at = ?,
                            version = version + 1
                        WHERE workspace_id = ?
                        "#,
                    )
                    .bind(MISSING_OUTCOME_ERR)
                    .bind(now)
                    .bind(workspace_id)
                    .execute(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    healed += res.rows_affected();
                }
            }
        }
        Ok(healed)
    }

    async fn heal_single_turn_session_idle_on_workspace_start_or_resume_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        current_epoch: i64,
        prev_ws_status: WorkspaceStatus,
        now: &str,
    ) -> TaskFlowResult<u64> {
        let idle_rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE workspace_id = ? AND status = 'SESSION_IDLE' AND driver_mode = 'ACP_AGENT'
            ORDER BY step_index ASC, item_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        let mut healed = 0u64;
        for row in idle_rows {
            let it = row.into_model()?;
            if it.is_multiturn_acp() {
                continue;
            }
            let latest_outcome: Option<(String,)> = sqlx::query_as(
                r#"
                SELECT committed_at
                FROM authoritative_workspace_states
                WHERE workspace_id = ?
                  AND epoch <= ?
                  AND trigger_item_id = ?
                  AND commit_reason = 'TASK_OUTCOME'
                ORDER BY epoch DESC, context_revision DESC
                LIMIT 1
                "#,
            )
            .bind(workspace_id)
            .bind(current_epoch)
            .bind(&it.item_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_err)?;
            if matches!(
                prev_ws_status,
                WorkspaceStatus::Paused | WorkspaceStatus::Blocked
            ) {
                if let Some((committed_at,)) = latest_outcome {
                    let res = sqlx::query(
                        r#"
                        UPDATE task_items
                        SET status = 'COMPLETED',
                            progress_pct = 100,
                            completed_at = COALESCE(completed_at, ?),
                            updated_at = ?
                        WHERE item_id = ? AND workspace_id = ? AND status = 'SESSION_IDLE'
                        "#,
                    )
                    .bind(&committed_at)
                    .bind(now)
                    .bind(&it.item_id)
                    .bind(workspace_id)
                    .execute(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    if res.rows_affected() > 0 {
                        sqlx::query(
                            r#"
                            UPDATE workspaces
                            SET active_item_id = NULL, updated_at = ?
                            WHERE workspace_id = ? AND active_item_id = ?
                            "#,
                        )
                        .bind(now)
                        .bind(workspace_id)
                        .bind(&it.item_id)
                        .execute(&mut **tx)
                        .await
                        .map_err(db_err)?;
                        healed += res.rows_affected();
                    }
                } else {
                    let res = sqlx::query(
                        r#"
                        UPDATE task_items
                        SET status = 'READY', updated_at = ?
                        WHERE item_id = ? AND workspace_id = ? AND status = 'SESSION_IDLE'
                        "#,
                    )
                    .bind(now)
                    .bind(&it.item_id)
                    .bind(workspace_id)
                    .execute(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    healed += res.rows_affected();
                }
            } else if prev_ws_status == WorkspaceStatus::Idle
                && let Some((committed_at,)) = latest_outcome
            {
                let is_stale_outcome = match (parse_utc(&committed_at), parse_utc(&it.updated_at)) {
                    (Some(c), Some(u)) => c < u,
                    _ => committed_at.as_str() < it.updated_at.as_str(),
                };
                if !is_stale_outcome {
                    let res = sqlx::query(
                        r#"
                        UPDATE task_items
                        SET status = 'COMPLETED',
                            progress_pct = 100,
                            completed_at = COALESCE(completed_at, ?),
                            updated_at = ?
                        WHERE item_id = ? AND workspace_id = ? AND status = 'SESSION_IDLE'
                        "#,
                    )
                    .bind(&committed_at)
                    .bind(now)
                    .bind(&it.item_id)
                    .bind(workspace_id)
                    .execute(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    if res.rows_affected() > 0 {
                        sqlx::query(
                            r#"
                            UPDATE workspaces
                            SET active_item_id = NULL, updated_at = ?
                            WHERE workspace_id = ? AND active_item_id = ?
                            "#,
                        )
                        .bind(now)
                        .bind(workspace_id)
                        .bind(&it.item_id)
                        .execute(&mut **tx)
                        .await
                        .map_err(db_err)?;
                        healed += res.rows_affected();
                    }
                }
            }
        }
        Ok(healed)
    }

    #[allow(clippy::too_many_arguments)]
    async fn ensure_session_turn_item_internal_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        session_key: &str,
        agent_profile: &str,
        permission_mode: AcpPermissionMode,
        prompt: &str,
        model: Option<&str>,
        thought_level: Option<&str>,
        attachments: &[taskflow_proto::TurnAttachmentRef],
        system_context: Option<&str>,
        turn_id: Option<&str>,
    ) -> TaskFlowResult<(
        Workspace,
        WorkTask,
        TaskItem,
        bool,
        bool,
        Option<QueuedTurnItemPrevState>,
    )> {
        let prompt_trimmed = prompt.trim();
        if prompt_trimmed.is_empty() && attachments.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "turn prompt or attachments cannot both be empty".into(),
            ));
        }
        let clean_key = sanitize_session_key(session_key);
        let mut ws = Self::get_workspace_tx(tx, workspace_id).await?;
        let clean_profile = if agent_profile.trim().is_empty() {
            ws.default_acp_profile
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("agy")
                .to_string()
        } else {
            agent_profile.trim().to_string()
        };

        let item_rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE workspace_id = ?
            ORDER BY step_index ASC, item_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        let mut existing_items: Vec<TaskItem> = item_rows
            .into_iter()
            .map(TaskItemRow::into_model)
            .collect::<TaskFlowResult<Vec<_>>>()?;

        // Locate the workspace's default persistent-session WorkTask upfront so we only reuse
        // queued `MultiTurn` items created under `"ACP 常会话任务"`, never user DAG items.
        let existing_task: Option<WorkTaskRow> = sqlx::query_as(
            r#"
            SELECT task_id, workspace_id, seq_order, name, goal_description,
                   priority, status, progress_pct, task_params_json,
                   created_at, updated_at, completed_at
            FROM work_tasks
            WHERE workspace_id = ? AND name = 'ACP 常会话任务'
            ORDER BY seq_order ASC
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let existing_session_task_id = existing_task.as_ref().map(|r| r.task_id.as_str());

        if ws.status != WorkspaceStatus::Paused
            && existing_items
                .iter()
                .any(|it| it.status == TaskItemStatus::SessionIdle && !it.is_multiturn_acp())
            && self
                .heal_orphaned_single_turn_session_idle_items_tx(tx, workspace_id)
                .await?
                > 0
        {
            ws = Self::get_workspace_tx(tx, workspace_id).await?;
            let refreshed_rows: Vec<TaskItemRow> = sqlx::query_as(
                r#"
                SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                       name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                       env_overrides_json, resumable, cross_platform, status, progress_pct,
                       structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
                FROM task_items
                WHERE workspace_id = ?
                ORDER BY step_index ASC, item_id ASC
                "#,
            )
            .bind(workspace_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(db_err)?;
            existing_items = refreshed_rows
                .into_iter()
                .map(TaskItemRow::into_model)
                .collect::<TaskFlowResult<Vec<_>>>()?;
        }

        let active_item_ref = ws.active_item_id.as_deref();
        let mut session_idle_match: Option<&TaskItem> = None;
        let mut pending_ready_match: Option<&TaskItem> = None;
        for it in &existing_items {
            // `WorkspaceAction::Pause` now converges interrupted items to `PAUSED`, while
            // keeping the `ws.status != WorkspaceStatus::Paused` guard defensively for legacy rows.
            if ws.status != WorkspaceStatus::Paused && it.is_blocking_serial_dispatch() {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace {workspace_id} already has active item {} in {:?}",
                    it.item_id, it.status
                )));
            }
            if it.driver_mode == ExecutionDriverMode::AcpAgent {
                let acp_cfg = it.acp_driver_config();
                let it_key = acp_cfg
                    .as_ref()
                    .and_then(|c| c.session_key.as_deref())
                    .map(sanitize_session_key)
                    .unwrap_or_else(|| "main".to_string());
                if it_key == clean_key {
                    if it.status == TaskItemStatus::SessionIdle {
                        let better = session_idle_match.is_none_or(|cur| {
                            let it_active = active_item_ref == Some(it.item_id.as_str());
                            let cur_active = active_item_ref == Some(cur.item_id.as_str());
                            (
                                it_active,
                                it.updated_at.as_str(),
                                it.step_index,
                                it.item_id.as_str(),
                            ) > (
                                cur_active,
                                cur.updated_at.as_str(),
                                cur.step_index,
                                cur.item_id.as_str(),
                            )
                        });
                        if better {
                            session_idle_match = Some(it);
                        }
                    } else if matches!(
                        it.status,
                        TaskItemStatus::Pending | TaskItemStatus::Ready | TaskItemStatus::Failed
                    ) && it.depends_on.is_empty()
                        && (it.status == TaskItemStatus::Failed
                            || existing_session_task_id == Some(it.task_id.as_str()))
                        && acp_cfg
                            .as_ref()
                            .is_some_and(|c| c.session_mode == SessionMode::MultiTurn)
                    {
                        let better = pending_ready_match.is_none_or(|cur| {
                            let it_active = active_item_ref == Some(it.item_id.as_str());
                            let cur_active = active_item_ref == Some(cur.item_id.as_str());
                            let it_non_failed = it.status != TaskItemStatus::Failed;
                            let cur_non_failed = cur.status != TaskItemStatus::Failed;
                            let it_in_session_task =
                                existing_session_task_id == Some(it.task_id.as_str());
                            let cur_in_session_task =
                                existing_session_task_id == Some(cur.task_id.as_str());
                            (
                                it_active,
                                it_non_failed,
                                it_in_session_task,
                                it.updated_at.as_str(),
                                it.step_index,
                                it.item_id.as_str(),
                            ) > (
                                cur_active,
                                cur_non_failed,
                                cur_in_session_task,
                                cur.updated_at.as_str(),
                                cur.step_index,
                                cur.item_id.as_str(),
                            )
                        });
                        if better {
                            pending_ready_match = Some(it);
                        }
                    }
                }
            }
        }

        if let Some(it) = session_idle_match {
            let task = Self::get_work_task_tx(tx, &it.task_id).await?;
            return Ok((ws, task, it.clone(), true, false, None));
        }

        let now = now_utc_str();
        if let Some(it) = pending_ready_match {
            let prev_state = QueuedTurnItemPrevState {
                status: it.status,
                driver_config: it.driver_config.clone(),
                exec_command: it.exec_command.clone(),
                last_error: it.last_error.clone(),
                completed_at: it.completed_at.clone(),
                turn_harvest_json: it
                    .turn_harvest
                    .as_ref()
                    .and_then(|th| serde_json::to_string(th).ok()),
                guard_runs_json: serde_json::to_string(&it.guard_runs)
                    .unwrap_or_else(|_| "[]".to_string()),
                ws_last_error: ws.last_error.clone(),
            };
            let mut cfg = it.acp_driver_config().unwrap_or_default();
            cfg.agent_profile = clean_profile;
            cfg.session_key = Some(clean_key);
            cfg.permission_mode = permission_mode;
            cfg.prompt = prompt_trimmed.to_string();
            cfg.attachments = attachments.to_vec();
            cfg.system_context = system_context.map(str::to_string);
            cfg.turn_id = turn_id.map(str::to_string);
            cfg.guard_auto_fix = None;
            cfg.review_auto_fix = None;
            if let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) {
                cfg.model = Some(m.to_string());
                if m.to_ascii_lowercase().contains("orchestrator")
                    && thought_level
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .is_none()
                {
                    cfg.thought_level = None;
                }
            }
            if let Some(tl) = thought_level.map(str::trim).filter(|s| !s.is_empty()) {
                cfg.thought_level = Some(tl.to_string());
            }
            let cfg_json = serde_json::to_string(&cfg).map_err(|e| {
                TaskFlowError::Internal(format!("serialize ACP driver_config failed: {e}"))
            })?;
            if it.status == TaskItemStatus::Failed {
                Self::preserve_workspace_latest_guard_runs_if_newer_tx(
                    tx,
                    workspace_id,
                    Some(&prev_state.guard_runs_json),
                    Some(prev_state.completed_at.as_deref().unwrap_or(&it.updated_at)),
                    false,
                )
                .await?;
            }
            sqlx::query(
                r#"
                UPDATE task_items
                SET status = CASE WHEN status = 'FAILED' THEN 'READY' ELSE status END,
                    last_error = CASE WHEN status = 'FAILED' THEN NULL ELSE last_error END,
                    completed_at = CASE WHEN status = 'FAILED' THEN NULL ELSE completed_at END,
                    turn_harvest_json = CASE WHEN status = 'FAILED' THEN NULL ELSE turn_harvest_json END,
                    guard_runs_json = CASE WHEN status = 'FAILED' THEN '[]' ELSE guard_runs_json END,
                    outcome_acknowledged_at = CASE WHEN status = 'FAILED' THEN NULL ELSE outcome_acknowledged_at END,
                    superseded_by_item_id = CASE WHEN status = 'FAILED' THEN NULL ELSE superseded_by_item_id END,
                    outcome_ack_note = CASE WHEN status = 'FAILED' THEN NULL ELSE outcome_ack_note END,
                    driver_config_json = ?,
                    exec_command = ?,
                    updated_at = ?
                WHERE item_id = ?
                "#,
            )
            .bind(&cfg_json)
            .bind(prompt_trimmed)
            .bind(&now)
            .bind(&it.item_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
            if it.status == TaskItemStatus::Failed && ws.status == WorkspaceStatus::Blocked {
                sqlx::query(
                    "UPDATE workspaces SET last_error = NULL, updated_at = ? WHERE workspace_id = ?",
                )
                .bind(&now)
                .bind(workspace_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
            }
            self.recompute_rollup_tx(tx, workspace_id).await?;

            let ws_latest = Self::get_workspace_tx(tx, workspace_id).await?;
            let task = Self::get_work_task_tx(tx, &it.task_id).await?;
            let updated_item = Self::get_item_tx(tx, &it.item_id).await?;
            return Ok((
                ws_latest,
                task,
                updated_item,
                false,
                false,
                Some(prev_state),
            ));
        }

        let task_id = if let Some(row) = existing_task {
            row.task_id
        } else {
            let max_seq: (i64,) = sqlx::query_as(
                "SELECT COALESCE(MAX(seq_order), 0) FROM work_tasks WHERE workspace_id = ?",
            )
            .bind(workspace_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(db_err)?;
            let tid = format!(
                "TSK-{}",
                Uuid::new_v4().simple().to_string()[..8].to_uppercase()
            );
            sqlx::query(
                r#"
                INSERT INTO work_tasks (
                    task_id, workspace_id, seq_order, name, goal_description,
                    priority, status, progress_pct, task_params_json, created_at, updated_at
                ) VALUES (?, ?, ?, 'ACP 常会话任务', '通过 ACP 常会话持续多轮交互执行工作区任务', 'P2', 'PENDING', 0, '{}', ?, ?)
                "#,
            )
            .bind(&tid)
            .bind(workspace_id)
            .bind((max_seq.0 + 1) as i32)
            .bind(&now)
            .bind(&now)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
            tid
        };

        let max_step: (i64,) =
            sqlx::query_as("SELECT COALESCE(MAX(step_index), 0) FROM task_items WHERE task_id = ?")
                .bind(&task_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(db_err)?;
        let item_id = format!(
            "ITM-{}",
            Uuid::new_v4().simple().to_string()[..8].to_uppercase()
        );
        let cfg = AcpDriverConfig {
            agent_profile: clean_profile,
            session_key: Some(clean_key.clone()),
            session_mode: SessionMode::MultiTurn,
            permission_mode,
            prompt: prompt_trimmed.to_string(),
            extra_args: Vec::new(),
            model: model
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            thought_level: thought_level
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            agent_name: None,
            attachments: attachments.to_vec(),
            system_context: system_context.map(str::to_string),
            turn_id: turn_id.map(str::to_string),
            guard_auto_fix: None,
            review_auto_fix: None,
            review_format_repair: false,
        };
        let cfg_json = serde_json::to_string(&cfg).map_err(|e| {
            TaskFlowError::Internal(format!("serialize ACP driver_config failed: {e}"))
        })?;
        let item_name = format!("ACP 会话 ({clean_key})");

        sqlx::query(
            r#"
            INSERT INTO task_items (
                item_id, task_id, workspace_id, step_index, depends_on_json,
                name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                env_overrides_json, resumable, cross_platform, status, progress_pct, updated_at
            ) VALUES (?, ?, ?, ?, '[]', ?, 'PROCESS', ?, ?, ?, NULL, '{}', 1, 1, 'PENDING', 0, ?)
            "#,
        )
        .bind(&item_id)
        .bind(&task_id)
        .bind(workspace_id)
        .bind((max_step.0 + 1) as i32)
        .bind(&item_name)
        .bind(ExecutionDriverMode::AcpAgent.as_str())
        .bind(&cfg_json)
        .bind(prompt_trimmed)
        .bind(&now)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;

        self.recompute_rollup_tx(tx, workspace_id).await?;

        let ws_latest = Self::get_workspace_tx(tx, workspace_id).await?;
        let task = Self::get_work_task_tx(tx, &task_id).await?;
        let item = Self::get_item_tx(tx, &item_id).await?;
        Ok((ws_latest, task, item, false, true, None))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn ensure_session_turn_item_with_options(
        &self,
        workspace_id: &str,
        session_key: &str,
        agent_profile: &str,
        permission_mode: AcpPermissionMode,
        prompt: &str,
        model: Option<&str>,
        thought_level: Option<&str>,
        attachments: &[taskflow_proto::TurnAttachmentRef],
    ) -> TaskFlowResult<(WorkTask, TaskItem, bool)> {
        self.ensure_session_turn_item_with_context(
            workspace_id,
            session_key,
            agent_profile,
            permission_mode,
            prompt,
            model,
            thought_level,
            attachments,
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn ensure_session_turn_item_with_context(
        &self,
        workspace_id: &str,
        session_key: &str,
        agent_profile: &str,
        permission_mode: AcpPermissionMode,
        prompt: &str,
        model: Option<&str>,
        thought_level: Option<&str>,
        attachments: &[taskflow_proto::TurnAttachmentRef],
        system_context: Option<&str>,
        turn_id: Option<&str>,
    ) -> TaskFlowResult<(WorkTask, TaskItem, bool)> {
        let mut tx = self.begin_write().await?;
        let (_, task, item, reused_idle) = self
            .ensure_session_turn_item_tx(
                &mut tx,
                workspace_id,
                session_key,
                agent_profile,
                permission_mode,
                prompt,
                model,
                thought_level,
                attachments,
                system_context,
                turn_id,
            )
            .await?;
        tx.commit().await.map_err(db_err)?;
        Ok((task, item, reused_idle))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn ensure_session_turn_item_for_queued_turn(
        &self,
        workspace_id: &str,
        session_key: &str,
        agent_profile: &str,
        permission_mode: AcpPermissionMode,
        prompt: &str,
        model: Option<&str>,
        thought_level: Option<&str>,
        attachments: &[taskflow_proto::TurnAttachmentRef],
        system_context: Option<&str>,
        turn_id: Option<&str>,
    ) -> TaskFlowResult<(
        WorkTask,
        TaskItem,
        bool,
        bool,
        Option<QueuedTurnItemPrevState>,
    )> {
        let mut tx = self.begin_write().await?;
        let (_, task, item, reused_idle, created_new, prev_state) = self
            .ensure_session_turn_item_internal_tx(
                &mut tx,
                workspace_id,
                session_key,
                agent_profile,
                permission_mode,
                prompt,
                model,
                thought_level,
                attachments,
                system_context,
                turn_id,
            )
            .await?;
        tx.commit().await.map_err(db_err)?;
        Ok((task, item, reused_idle, created_new, prev_state))
    }

    /// Reverts task item creation/modification performed while preparing a queued turn whose
    /// dispatch failed before Agent accepted execution, preventing orphan `READY`/`PENDING` items.
    pub async fn rollback_queued_turn_item_prep(
        &self,
        workspace_id: &str,
        item_id: &str,
        created_new: bool,
        prev_state: Option<QueuedTurnItemPrevState>,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let cur_row: Option<(String, String)> = sqlx::query_as(
            "SELECT status, task_id FROM task_items WHERE item_id = ? AND workspace_id = ?",
        )
        .bind(item_id)
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((st_str, task_id)) = cur_row else {
            return Ok(());
        };
        if !matches!(st_str.as_str(), "PENDING" | "READY") {
            return Ok(());
        }
        let now = now_utc_str();
        if created_new {
            let del_res = sqlx::query(
                "DELETE FROM task_items WHERE item_id = ? AND workspace_id = ? AND status IN ('PENDING', 'READY')",
            )
            .bind(item_id)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if del_res.rows_affected() > 0 {
                let (remaining,): (i64,) =
                    sqlx::query_as("SELECT COUNT(*) FROM task_items WHERE task_id = ?")
                        .bind(&task_id)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(db_err)?;
                if remaining == 0 {
                    sqlx::query(
                        "DELETE FROM work_tasks WHERE task_id = ? AND workspace_id = ? AND name = 'ACP 常会话任务'",
                    )
                    .bind(&task_id)
                    .bind(workspace_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
            }
        } else if let Some(prev) = prev_state {
            let cfg_json = prev
                .driver_config
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| {
                    TaskFlowError::Internal(format!("serialize prev driver_config failed: {e}"))
                })?;
            sqlx::query(
                r#"
                UPDATE task_items
                SET status = ?,
                    last_error = ?,
                    completed_at = ?,
                    turn_harvest_json = ?,
                    guard_runs_json = ?,
                    driver_config_json = ?,
                    exec_command = ?,
                    updated_at = ?
                WHERE item_id = ? AND workspace_id = ? AND status IN ('PENDING', 'READY')
                "#,
            )
            .bind(prev.status.as_str())
            .bind(&prev.last_error)
            .bind(&prev.completed_at)
            .bind(&prev.turn_harvest_json)
            .bind(&prev.guard_runs_json)
            .bind(&cfg_json)
            .bind(&prev.exec_command)
            .bind(&now)
            .bind(item_id)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if prev.ws_last_error.is_some() {
                sqlx::query(
                    "UPDATE workspaces SET last_error = COALESCE(last_error, ?), updated_at = ? WHERE workspace_id = ?",
                )
                .bind(&prev.ws_last_error)
                .bind(&now)
                .bind(workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
        }
        self.recompute_rollup_tx_with_options(&mut tx, workspace_id, false)
            .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    /// Restores a reused `SESSION_IDLE` ACP item after Pause+Resume reactivation failed before execution,
    /// resetting status back to `SESSION_IDLE` alongside previous config/exec_command so old turns never re-run.
    pub async fn restore_session_idle_item_after_failed_turn(
        &self,
        workspace_id: &str,
        item_id: &str,
        prev_cfg: Option<serde_json::Value>,
        prev_exec: String,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let cfg_json = prev_cfg
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| {
                TaskFlowError::Internal(format!("serialize prev driver_config failed: {e}"))
            })?;
        sqlx::query(
            r#"
            UPDATE task_items
            SET status = 'SESSION_IDLE',
                driver_config_json = COALESCE(?, driver_config_json),
                exec_command = ?,
                updated_at = ?
            WHERE item_id = ? AND workspace_id = ?
              AND status IN ('READY', 'PENDING', 'PAUSED', 'SESSION_IDLE')
            "#,
        )
        .bind(&cfg_json)
        .bind(&prev_exec)
        .bind(&now)
        .bind(item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        self.recompute_rollup_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    /// Transitions a `READY`/`PENDING` item to `RUNNING` immediately upon successful dispatch
    /// so workspace status converges to `ACTIVE` without waiting for the Agent's fast status report.
    pub async fn mark_item_dispatched_running(
        &self,
        workspace_id: &str,
        item_id: &str,
        expected_epoch: i64,
    ) -> TaskFlowResult<bool> {
        self.mark_item_dispatched_running_with_options(workspace_id, item_id, expected_epoch, false)
            .await
    }

    pub async fn mark_item_dispatched_running_with_options(
        &self,
        workspace_id: &str,
        item_id: &str,
        expected_epoch: i64,
        allow_blocked: bool,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let ws_row: Option<(i64, String)> =
            sqlx::query_as("SELECT current_epoch, status FROM workspaces WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((cur_epoch, ws_status)) = ws_row else {
            return Ok(false);
        };
        let ws_status_allowed = matches!(ws_status.as_str(), "IDLE" | "ACTIVE")
            || (allow_blocked && ws_status == "BLOCKED");
        if cur_epoch != expected_epoch || !ws_status_allowed {
            return Ok(false);
        }
        let cur_item_row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM task_items WHERE item_id = ? AND workspace_id = ?")
                .bind(item_id)
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((cur_item_status,)) = cur_item_row else {
            return Ok(false);
        };
        if !TaskItemStatus::parse(&cur_item_status).is_some_and(|st| {
            crate::fsm::can_transition_task_item_status(
                st,
                TaskItemStatus::Running,
                crate::fsm::ItemTransitionSource::ControlDispatch,
            )
        }) {
            return Ok(false);
        }
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE task_items
            SET status = 'RUNNING',
                last_error = NULL,
                started_at = COALESCE(started_at, ?),
                updated_at = ?
            WHERE item_id = ?
              AND workspace_id = ?
              AND status IN ('READY', 'PENDING')
            "#,
        )
        .bind(&now)
        .bind(&now)
        .bind(item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let changed = res.rows_affected() == 1;
        if changed {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET active_task_id = COALESCE((SELECT task_id FROM task_items WHERE item_id = ?), active_task_id),
                    active_item_id = ?
                WHERE workspace_id = ?
                "#,
            )
            .bind(item_id)
            .bind(item_id)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            self.recompute_rollup_tx(&mut tx, workspace_id).await?;
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(changed)
    }

    pub async fn mark_item_dispatch_failed(
        &self,
        workspace_id: &str,
        item_id: &str,
        expected_epoch: i64,
        error_message: &str,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let ws_row: Option<(i64, String)> =
            sqlx::query_as("SELECT current_epoch, status FROM workspaces WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((cur_epoch, ws_status)) = ws_row else {
            return Ok(false);
        };
        if cur_epoch != expected_epoch
            || !matches!(ws_status.as_str(), "IDLE" | "ACTIVE" | "BLOCKED")
        {
            return Ok(false);
        }
        let cur_item_row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM task_items WHERE item_id = ? AND workspace_id = ?")
                .bind(item_id)
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((cur_item_status,)) = cur_item_row else {
            return Ok(false);
        };
        if !TaskItemStatus::parse(&cur_item_status).is_some_and(|st| {
            crate::fsm::can_transition_task_item_status(
                st,
                TaskItemStatus::Failed,
                crate::fsm::ItemTransitionSource::ControlDispatch,
            )
        }) {
            return Ok(false);
        }
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE task_items
            SET status = 'FAILED',
                last_error = ?,
                completed_at = COALESCE(completed_at, ?),
                updated_at = ?
            WHERE item_id = ?
              AND workspace_id = ?
              AND status IN ('READY', 'PENDING')
            "#,
        )
        .bind(error_message)
        .bind(&now)
        .bind(&now)
        .bind(item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let changed = res.rows_affected() == 1;
        if changed {
            self.recompute_rollup_tx(&mut tx, workspace_id).await?;
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(changed)
    }

    pub async fn set_task_item_dispatch_warning(
        &self,
        workspace_id: &str,
        item_id: &str,
        warning: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE task_items
            SET last_error = ?,
                updated_at = ?
            WHERE item_id = ?
              AND workspace_id = ?
              AND status IN ('READY', 'PENDING')
            "#,
        )
        .bind(warning)
        .bind(&now)
        .bind(item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let changed = res.rows_affected() == 1;
        tx.commit().await.map_err(db_err)?;
        Ok(changed)
    }

    pub async fn normalize_legacy_data_repo_branch(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<(Workspace, bool)> {
        self.normalize_legacy_data_repo_branch_for_repo(workspace_id, None)
            .await
    }

    /// Clears legacy per-workspace `work_branch = taskflow/<workspace_id>` for single-repo or
    /// selected/all multi-repo entries so `process_data_store` converges on configured `base_ref`.
    pub async fn normalize_legacy_data_repo_branch_for_repo(
        &self,
        workspace_id: &str,
        repo_id: Option<&str>,
    ) -> TaskFlowResult<(Workspace, bool)> {
        let mut tx = self.begin_write().await?;
        let row: WorkspaceRow =
            sqlx::query_as(&format!("{WORKSPACE_SELECT} WHERE workspace_id = ?"))
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| {
                    TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
                })?;
        let ws = row.into_model()?;
        let Some(mut pds) = ws.process_data_store.clone() else {
            return Ok((ws, false));
        };
        if !pds.enabled {
            return Ok((ws, false));
        }

        let mut changed = false;
        let mut cleared_repo_ids = HashSet::new();
        if pds.is_multi_repo() {
            let target_id = repo_id.map(str::trim).filter(|s| !s.is_empty());
            for r in &mut pds.repos {
                if let Some(tid) = target_id
                    && !r.repo_id.eq_ignore_ascii_case(tid)
                {
                    continue;
                }
                let wb = r.work_branch.as_deref().map(str::trim).unwrap_or("");
                if wb.starts_with("taskflow/") {
                    r.work_branch = None;
                    if r.base_ref.trim().is_empty() {
                        r.base_ref = "main".to_string();
                    }
                    cleared_repo_ids.insert(r.repo_id.to_ascii_lowercase());
                    changed = true;
                }
            }
        } else {
            let work_br = pds.work_branch.as_deref().map(str::trim).unwrap_or("");
            if work_br.starts_with("taskflow/") {
                pds.work_branch = None;
                if pds.base_ref.trim().is_empty() {
                    pds.base_ref = "main".to_string();
                }
                changed = true;
            }
        }
        if !changed {
            return Ok((ws, false));
        }
        if matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput | WorkspaceStatus::Migrating
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "cannot normalize legacy work_branch while workspace {workspace_id} is {:?}",
                ws.status
            )));
        }

        let next_branch = pds.effective_branch();
        let mut next_states = ws.data_repos_state.clone();
        let next_head_sha: Option<String> = if pds.is_multi_repo() {
            for st in &mut next_states {
                if cleared_repo_ids.contains(&st.repo_id.to_ascii_lowercase()) {
                    st.head_sha = None;
                    st.branch = pds
                        .repos
                        .iter()
                        .find(|r| r.repo_id.eq_ignore_ascii_case(&st.repo_id))
                        .and_then(|r| r.effective_branch());
                }
            }
            let primary_id = pds
                .effective_repos()
                .into_iter()
                .find(|r| r.role == DataRepoRole::Primary)
                .map(|r| r.repo_id);
            match primary_id.as_deref() {
                Some(pid) => next_states
                    .iter()
                    .find(|s| s.repo_id.eq_ignore_ascii_case(pid))
                    .and_then(|s| s.head_sha.clone()),
                None => next_states.first().and_then(|s| s.head_sha.clone()),
            }
        } else {
            None
        };
        let next_states_json = (!next_states.is_empty())
            .then(|| serde_json::to_string(&next_states).ok())
            .flatten();
        let data_store_json = serde_json::to_string(&pds).ok();
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspaces
            SET process_data_store_json = ?,
                data_repo_branch = COALESCE(?, data_repo_branch),
                data_repo_head_sha = ?,
                data_repos_state_json = COALESCE(?, data_repos_state_json),
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(&data_store_json)
        .bind(&next_branch)
        .bind(&next_head_sha)
        .bind(&next_states_json)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok((self.get_workspace(workspace_id).await?, true))
    }

    /// Transitions a reused `SESSION_IDLE` ACP item to `RUNNING` before dispatching a new turn
    /// so concurrent reconcilers do not mistake the previous turn's `SESSION_IDLE` for completion.
    pub async fn mark_session_idle_item_running(
        &self,
        workspace_id: &str,
        item_id: &str,
    ) -> TaskFlowResult<bool> {
        Ok(self
            .mark_session_idle_item_running_seq(workspace_id, item_id)
            .await?
            .is_some())
    }

    pub async fn mark_session_idle_item_running_seq(
        &self,
        workspace_id: &str,
        item_id: &str,
    ) -> TaskFlowResult<Option<u64>> {
        self.mark_session_idle_item_running_seq_with_options(workspace_id, item_id, false)
            .await
    }

    /// Transitions a reused `SESSION_IDLE` ACP item to `RUNNING` and returns the workspace's
    /// updated `runtime_seq` reservation (or `None` if the item/workspace is not eligible).
    /// When `allow_blocked` is true, permits waking a `main` `SESSION_IDLE` item on a `BLOCKED`
    /// workspace (e.g., to review a failed managed subsession without clearing its `FAILED` state).
    pub async fn mark_session_idle_item_running_seq_with_options(
        &self,
        workspace_id: &str,
        item_id: &str,
        allow_blocked: bool,
    ) -> TaskFlowResult<Option<u64>> {
        let mut tx = self.begin_write().await?;
        let ws_row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM workspaces WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((ws_status,)) = ws_row else {
            return Ok(None);
        };
        let ws_status_allowed = matches!(ws_status.as_str(), "IDLE" | "ACTIVE" | "COMPLETED")
            || (allow_blocked && ws_status == "BLOCKED");
        if !ws_status_allowed {
            return Ok(None);
        }
        let cur_item_row: Option<(String, String, Option<String>, Option<String>)> =
            sqlx::query_as(
                "SELECT status, task_id, guard_runs_json, COALESCE(completed_at, updated_at) FROM task_items WHERE item_id = ? AND workspace_id = ?",
            )
            .bind(item_id)
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
        let Some((status_raw, task_id, prev_guard_runs_json, prev_guard_ts)) = cur_item_row else {
            return Ok(None);
        };
        if !TaskItemStatus::parse(&status_raw).is_some_and(|st| {
            st == TaskItemStatus::SessionIdle
                && crate::fsm::can_transition_task_item_status(
                    st,
                    TaskItemStatus::Running,
                    crate::fsm::ItemTransitionSource::ControlDispatch,
                )
        }) {
            return Ok(None);
        }
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE task_items
            SET status = 'RUNNING',
                structured_outcome_json = NULL,
                turn_harvest_json = NULL,
                guard_runs_json = '[]',
                outcome_acknowledged_at = NULL,
                superseded_by_item_id = NULL,
                outcome_ack_note = NULL,
                updated_at = ?
            WHERE item_id = ?
              AND workspace_id = ?
              AND status = 'SESSION_IDLE'
            "#,
        )
        .bind(&now)
        .bind(item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let changed = res.rows_affected() == 1;
        let next_seq = if changed {
            Self::preserve_workspace_latest_guard_runs_if_newer_tx(
                &mut tx,
                workspace_id,
                prev_guard_runs_json.as_deref(),
                prev_guard_ts.as_deref(),
                false,
            )
            .await?;
            sqlx::query(
                r#"
                UPDATE workspaces
                SET active_task_id = ?,
                    active_item_id = ?,
                    runtime_seq = CASE WHEN runtime_seq > 0 THEN runtime_seq + 1 ELSE 0 END,
                    updated_at = ?
                WHERE workspace_id = ?
                "#,
            )
            .bind(&task_id)
            .bind(item_id)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            let (seq,): (i64,) =
                sqlx::query_as("SELECT runtime_seq FROM workspaces WHERE workspace_id = ?")
                    .bind(workspace_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(db_err)?;
            self.recompute_rollup_tx(&mut tx, workspace_id).await?;
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
            Some(seq.max(0) as u64)
        } else {
            None
        };
        tx.commit().await.map_err(db_err)?;
        Ok(next_seq)
    }

    /// Atomically verifies workspace `(epoch, context_revision, runtime_seq, status)` and
    /// `SESSION_IDLE` item eligibility, snapshots evidence + config columns, and transitions the
    /// Atomically promotes a `SESSION_IDLE` ACP item into `RUNNING` for a `REQUIRED` guard
    /// auto-fix turn or review remediation turn inside one write transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_session_idle_item_for_guard_autofix(
        &self,
        workspace_id: &str,
        item_id: &str,
        expected_epoch: i64,
        expected_context_revision: i64,
        expected_min_runtime_seq: u64,
        next_cfg_json: &str,
        next_exec_command: &str,
    ) -> TaskFlowResult<Option<SessionIdleAutofixPrepareSnapshot>> {
        self.prepare_session_idle_item_for_autofix_inner(
            workspace_id,
            item_id,
            expected_epoch,
            expected_context_revision,
            expected_min_runtime_seq,
            AutofixItemConfigMode::RawJson(next_cfg_json),
            next_exec_command,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_session_idle_item_for_autofix_inner(
        &self,
        workspace_id: &str,
        item_id: &str,
        expected_epoch: i64,
        expected_context_revision: i64,
        expected_min_runtime_seq: u64,
        mode: AutofixItemConfigMode<'_>,
        next_exec_command: &str,
    ) -> TaskFlowResult<Option<SessionIdleAutofixPrepareSnapshot>> {
        #[derive(FromRow)]
        struct WsAutofixGuardRow {
            current_epoch: i64,
            context_revision: i64,
            status: String,
            runtime_seq: i64,
            active_task_id: Option<String>,
            active_item_id: Option<String>,
        }
        #[derive(FromRow)]
        struct ItemAutofixSnapshotRow {
            status: String,
            task_id: String,
            driver_config_json: Option<String>,
            exec_command: String,
            structured_outcome_json: Option<String>,
            turn_harvest_json: Option<String>,
            guard_runs_json: Option<String>,
            prev_guard_ts: Option<String>,
        }

        let mut tx = self.begin_write().await?;
        let Some(ws_row) = sqlx::query_as::<_, WsAutofixGuardRow>(
            r#"
            SELECT current_epoch, context_revision, status, runtime_seq, active_task_id, active_item_id
            FROM workspaces
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        else {
            return Ok(None);
        };
        if ws_row.current_epoch != expected_epoch
            || ws_row.context_revision != expected_context_revision
            || !matches!(ws_row.status.as_str(), "IDLE" | "ACTIVE")
            || (expected_min_runtime_seq > 0
                && expected_min_runtime_seq < (ws_row.runtime_seq.max(0) as u64))
        {
            return Ok(None);
        }

        let Some(cur_item_row) = sqlx::query_as::<_, ItemAutofixSnapshotRow>(
            r#"
            SELECT status, task_id, driver_config_json, exec_command,
                   structured_outcome_json, turn_harvest_json, guard_runs_json,
                   COALESCE(completed_at, updated_at) AS prev_guard_ts
            FROM task_items
            WHERE item_id = ? AND workspace_id = ?
            "#,
        )
        .bind(item_id)
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        else {
            return Ok(None);
        };
        let prev_active_task_id = ws_row.active_task_id;
        let prev_active_item_id = ws_row.active_item_id;
        let task_id = cur_item_row.task_id;
        let prev_driver_config_json = cur_item_row.driver_config_json;
        let prev_exec_command = cur_item_row.exec_command;
        let prev_structured_outcome_json = cur_item_row.structured_outcome_json;
        let prev_turn_harvest_json = cur_item_row.turn_harvest_json;
        let prev_guard_runs_json = cur_item_row.guard_runs_json;
        if !TaskItemStatus::parse(&cur_item_row.status).is_some_and(|st| {
            st == TaskItemStatus::SessionIdle
                && crate::fsm::can_transition_task_item_status(
                    st,
                    TaskItemStatus::Running,
                    crate::fsm::ItemTransitionSource::ControlDispatch,
                )
        }) {
            return Ok(None);
        }

        let next_cfg_json = match mode {
            AutofixItemConfigMode::RawJson(raw) => raw.to_string(),
            AutofixItemConfigMode::ReviewRemediation { meta, prompt } => {
                let mut cfg = prev_driver_config_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<AcpDriverConfig>(raw).ok())
                    .unwrap_or_default();
                cfg.session_mode = taskflow_proto::SessionMode::MultiTurn;
                cfg.guard_auto_fix = None;
                cfg.review_auto_fix = Some(meta);
                cfg.prompt = prompt.to_string();
                cfg.attachments.clear();
                cfg.system_context = None;
                cfg.turn_id = None;
                serde_json::to_string(&cfg).map_err(|e| {
                    TaskFlowError::Internal(format!(
                        "serialize review remediation driver_config: {e}"
                    ))
                })?
            }
        };

        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE task_items
            SET status = 'RUNNING',
                driver_config_json = ?,
                exec_command = ?,
                structured_outcome_json = NULL,
                turn_harvest_json = NULL,
                guard_runs_json = '[]',
                outcome_acknowledged_at = NULL,
                superseded_by_item_id = NULL,
                outcome_ack_note = NULL,
                updated_at = ?
            WHERE item_id = ?
              AND workspace_id = ?
              AND status = 'SESSION_IDLE'
            "#,
        )
        .bind(&next_cfg_json)
        .bind(next_exec_command)
        .bind(&now)
        .bind(item_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() != 1 {
            return Ok(None);
        }
        Self::preserve_workspace_latest_guard_runs_if_newer_tx(
            &mut tx,
            workspace_id,
            prev_guard_runs_json.as_deref(),
            cur_item_row.prev_guard_ts.as_deref(),
            false,
        )
        .await?;

        sqlx::query(
            r#"
            UPDATE workspaces
            SET active_task_id = ?,
                active_item_id = ?,
                runtime_seq = CASE WHEN runtime_seq > 0 THEN runtime_seq + 1 ELSE 0 END,
                updated_at = ?
            WHERE workspace_id = ?
            "#,
        )
        .bind(&task_id)
        .bind(item_id)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let (next_seq,): (i64,) =
            sqlx::query_as("SELECT runtime_seq FROM workspaces WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        self.recompute_rollup_tx(&mut tx, workspace_id).await?;
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;

        Ok(Some(SessionIdleAutofixPrepareSnapshot {
            marked_runtime_seq: next_seq.max(0) as u64,
            prev_driver_config_json,
            prev_exec_command,
            prev_structured_outcome_json,
            prev_turn_harvest_json,
            prev_guard_runs_json,
            prev_active_task_id,
            prev_active_item_id,
        }))
    }

    /// Atomically reverts a guard auto-fix `SendTurn` failure back to `SESSION_IDLE`, restoring
    /// evidence columns (`structured_outcome_json`, `turn_harvest_json`, `guard_runs_json`),
    /// prior `driver_config_json`/`exec_command`, `runtime_seq`, and `active_task_id`/`active_item_id`.
    pub async fn revert_guard_autofix_item_to_session_idle(
        &self,
        workspace_id: &str,
        item_id: &str,
        snapshot: &SessionIdleAutofixPrepareSnapshot,
    ) -> TaskFlowResult<bool> {
        self.revert_autofix_item_to_session_idle_inner(workspace_id, item_id, snapshot, false)
            .await
    }

    /// Reverts a prepared auto-fix/remediation item back to `SESSION_IDLE` when an interim
    /// `Pause`/`Resume` reactivation fallback attempt left it in `PAUSED` or `READY`.
    /// Never reverts `RUNNING`, because a newly `RUNNING` item means Agent already launched a live turn.
    pub async fn revert_autofix_item_after_reactivate_failure(
        &self,
        workspace_id: &str,
        item_id: &str,
        snapshot: &SessionIdleAutofixPrepareSnapshot,
    ) -> TaskFlowResult<bool> {
        self.revert_autofix_item_to_session_idle_inner(workspace_id, item_id, snapshot, true)
            .await
    }

    /// Clears a transient `BLOCKED` status and `last_error` written by reactivation rollback when
    /// the target item concurrently reached live `RUNNING`, `AWAITING_INPUT`, or `SESSION_IDLE`
    /// without any remaining `FAILED` items in the workspace.
    pub async fn heal_blocked_workspace_after_live_reactivate(
        &self,
        workspace_id: &str,
        item_id: &str,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let ws = Self::get_workspace_tx(&mut tx, workspace_id).await?;
        if ws.status != WorkspaceStatus::Blocked {
            return Ok(false);
        }
        let item_st_row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM task_items WHERE item_id = ? AND workspace_id = ?")
                .bind(item_id)
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let item_live_or_idle = item_st_row
            .as_ref()
            .and_then(|(s,)| TaskItemStatus::parse(s))
            .is_some_and(|st| {
                matches!(
                    st,
                    TaskItemStatus::Running
                        | TaskItemStatus::AwaitingInput
                        | TaskItemStatus::SessionIdle
                )
            });
        if !item_live_or_idle {
            return Ok(false);
        }
        let has_failed: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM task_items WHERE workspace_id = ? AND status = 'FAILED')",
        )
        .bind(workspace_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        if has_failed != 0 {
            return Ok(false);
        }
        let now = now_utc_str();
        sqlx::query(
            "UPDATE workspaces SET last_error = NULL, updated_at = ? WHERE workspace_id = ? AND status = 'BLOCKED'",
        )
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        self.recompute_rollup_tx(&mut tx, workspace_id).await?;
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(true)
    }

    async fn revert_autofix_item_to_session_idle_inner(
        &self,
        workspace_id: &str,
        item_id: &str,
        snapshot: &SessionIdleAutofixPrepareSnapshot,
        allow_paused_or_ready: bool,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let cur_item_row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM task_items WHERE item_id = ? AND workspace_id = ?")
                .bind(item_id)
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((status_raw,)) = cur_item_row else {
            return Ok(false);
        };
        let status_ok = TaskItemStatus::parse(&status_raw).is_some_and(|st| {
            if allow_paused_or_ready {
                matches!(st, TaskItemStatus::Paused | TaskItemStatus::Ready)
            } else {
                st == TaskItemStatus::Running
                    && crate::fsm::can_transition_task_item_status(
                        st,
                        TaskItemStatus::SessionIdle,
                        crate::fsm::ItemTransitionSource::ControlDispatch,
                    )
            }
        });
        if !status_ok {
            return Ok(false);
        }

        let now = now_utc_str();
        let update_sql = if allow_paused_or_ready {
            r#"
            UPDATE task_items
            SET status = 'SESSION_IDLE',
                driver_config_json = ?,
                exec_command = ?,
                structured_outcome_json = ?,
                turn_harvest_json = ?,
                guard_runs_json = COALESCE(?, '[]'),
                updated_at = ?
            WHERE item_id = ?
              AND workspace_id = ?
              AND status IN ('PAUSED', 'READY')
            "#
        } else {
            r#"
            UPDATE task_items
            SET status = 'SESSION_IDLE',
                driver_config_json = ?,
                exec_command = ?,
                structured_outcome_json = ?,
                turn_harvest_json = ?,
                guard_runs_json = COALESCE(?, '[]'),
                updated_at = ?
            WHERE item_id = ?
              AND workspace_id = ?
              AND status = 'RUNNING'
            "#
        };
        let res = sqlx::query(update_sql)
            .bind(&snapshot.prev_driver_config_json)
            .bind(&snapshot.prev_exec_command)
            .bind(&snapshot.prev_structured_outcome_json)
            .bind(&snapshot.prev_turn_harvest_json)
            .bind(&snapshot.prev_guard_runs_json)
            .bind(&now)
            .bind(item_id)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        let changed = res.rows_affected() == 1;
        if changed {
            if snapshot.marked_runtime_seq > 1
                && let Ok(exp_i64) = i64::try_from(snapshot.marked_runtime_seq)
            {
                sqlx::query(
                    "UPDATE workspaces SET runtime_seq = runtime_seq - 1 WHERE workspace_id = ? AND runtime_seq = ?",
                )
                .bind(workspace_id)
                .bind(exp_i64)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            let ws_update_sql = if allow_paused_or_ready {
                r#"
                UPDATE workspaces
                SET active_task_id = ?,
                    active_item_id = ?,
                    last_error = NULL,
                    updated_at = ?
                WHERE workspace_id = ?
                  AND (active_item_id = ? OR active_item_id IS NULL)
                "#
            } else {
                r#"
                UPDATE workspaces
                SET active_task_id = ?,
                    active_item_id = ?,
                    updated_at = ?
                WHERE workspace_id = ?
                  AND active_item_id = ?
                "#
            };
            sqlx::query(ws_update_sql)
                .bind(&snapshot.prev_active_task_id)
                .bind(&snapshot.prev_active_item_id)
                .bind(&now)
                .bind(workspace_id)
                .bind(item_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            self.recompute_rollup_tx(&mut tx, workspace_id).await?;
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(changed)
    }

    /// Clears persisted `guard_auto_fix` metadata on matching `ACP_AGENT` item(s) when a normal
    /// user or direct `SendTurn` (`guard_auto_fix: None`) is accepted by Agent.
    pub async fn clear_session_item_guard_auto_fix(
        &self,
        workspace_id: &str,
        item_id: Option<&str>,
        session_key: &str,
    ) -> TaskFlowResult<u64> {
        self.clear_session_item_autofix_flags_inner(workspace_id, item_id, session_key, true, false)
            .await
    }

    /// Clears persisted `review_auto_fix` metadata on matching `ACP_AGENT` item(s) when a normal
    /// user or direct `SendTurn` (`review_auto_fix: None`) is accepted by Agent.
    pub async fn clear_session_item_review_auto_fix(
        &self,
        workspace_id: &str,
        item_id: Option<&str>,
        session_key: &str,
    ) -> TaskFlowResult<u64> {
        self.clear_session_item_autofix_flags_inner(workspace_id, item_id, session_key, false, true)
            .await
    }

    async fn clear_session_item_autofix_flags_inner(
        &self,
        workspace_id: &str,
        item_id: Option<&str>,
        session_key: &str,
        clear_guard: bool,
        clear_review: bool,
    ) -> TaskFlowResult<u64> {
        let clean_sk = sanitize_session_key(session_key);
        let mut tx = self.begin_write().await?;
        let rows: Vec<(String, String, Option<String>)> = if let Some(iid) = item_id {
            sqlx::query_as(
                r#"
                SELECT item_id, status, driver_config_json
                FROM task_items
                WHERE item_id = ?
                  AND workspace_id = ?
                  AND driver_mode = 'ACP_AGENT'
                "#,
            )
            .bind(iid)
            .bind(workspace_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query_as(
                r#"
                SELECT item_id, status, driver_config_json
                FROM task_items
                WHERE workspace_id = ?
                  AND driver_mode = 'ACP_AGENT'
                  AND status IN ('RUNNING', 'SESSION_IDLE')
                "#,
            )
            .bind(workspace_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?
        };
        let now = now_utc_str();
        let mut updated_count = 0u64;
        for (row_item_id, row_status, cfg_raw) in rows {
            let Some(raw) = cfg_raw else {
                continue;
            };
            let Ok(mut cfg) = serde_json::from_str::<AcpDriverConfig>(&raw) else {
                continue;
            };
            if item_id.is_none()
                && row_status == TaskItemStatus::SessionIdle.as_str()
                && cfg.session_mode != SessionMode::MultiTurn
            {
                continue;
            }
            let row_sk = sanitize_session_key(cfg.session_key.as_deref().unwrap_or("main"));
            if item_id.is_none() && row_sk != clean_sk {
                continue;
            }
            let cleared_guard = clear_guard && cfg.guard_auto_fix.take().is_some();
            let cleared_review = clear_review && cfg.review_auto_fix.take().is_some();
            if (cleared_guard || cleared_review)
                && let Ok(next_json) = serde_json::to_string(&cfg)
            {
                let res = sqlx::query(
                    "UPDATE task_items SET driver_config_json = ?, updated_at = ? WHERE item_id = ? AND workspace_id = ?",
                )
                .bind(next_json)
                .bind(&now)
                .bind(&row_item_id)
                .bind(workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                updated_count += res.rows_affected();
            }
        }
        tx.commit().await.map_err(db_err)?;
        Ok(updated_count)
    }

    /// Reverts a `RUNNING` ACP item back to `SESSION_IDLE` when pre-marked turn dispatch fails
    /// before reaching the worker node.
    pub async fn revert_running_item_to_session_idle(
        &self,
        workspace_id: &str,
        item_id: &str,
    ) -> TaskFlowResult<bool> {
        self.revert_running_item_to_session_idle_with_seq(workspace_id, item_id, None)
            .await
    }

    /// Reverts a `RUNNING` ACP item back to `SESSION_IDLE`, rolling back `runtime_seq` by 1 only
    /// when `workspaces.runtime_seq` still matches `expected_runtime_seq` to preserve monotonicity.
    pub async fn revert_running_item_to_session_idle_with_seq(
        &self,
        workspace_id: &str,
        item_id: &str,
        expected_runtime_seq: Option<u64>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let cur_item_row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT status, driver_config_json FROM task_items WHERE item_id = ? AND workspace_id = ?",
        )
        .bind(item_id)
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((status_raw, driver_cfg_raw)) = cur_item_row else {
            return Ok(false);
        };
        if !TaskItemStatus::parse(&status_raw).is_some_and(|st| {
            st == TaskItemStatus::Running
                && crate::fsm::can_transition_task_item_status(
                    st,
                    TaskItemStatus::SessionIdle,
                    crate::fsm::ItemTransitionSource::ControlDispatch,
                )
        }) {
            return Ok(false);
        }
        let cleaned_cfg_json = driver_cfg_raw.as_deref().and_then(|raw| {
            let mut cfg = serde_json::from_str::<taskflow_proto::AcpDriverConfig>(raw).ok()?;
            if cfg.turn_id.take().is_some() {
                serde_json::to_string(&cfg).ok()
            } else {
                None
            }
        });
        let now = now_utc_str();
        let res = if let Some(ref next_cfg_json) = cleaned_cfg_json {
            sqlx::query(
                r#"
                UPDATE task_items
                SET status = 'SESSION_IDLE',
                    driver_config_json = ?,
                    updated_at = ?
                WHERE item_id = ?
                  AND workspace_id = ?
                  AND status = 'RUNNING'
                "#,
            )
            .bind(next_cfg_json)
            .bind(&now)
            .bind(item_id)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query(
                r#"
                UPDATE task_items
                SET status = 'SESSION_IDLE',
                    updated_at = ?
                WHERE item_id = ?
                  AND workspace_id = ?
                  AND status = 'RUNNING'
                "#,
            )
            .bind(&now)
            .bind(item_id)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?
        };
        let changed = res.rows_affected() == 1;
        if changed {
            if let Some(exp_seq) = expected_runtime_seq.filter(|&s| s > 1)
                && let Ok(exp_i64) = i64::try_from(exp_seq)
            {
                sqlx::query(
                    "UPDATE workspaces SET runtime_seq = runtime_seq - 1 WHERE workspace_id = ? AND runtime_seq = ?",
                )
                .bind(workspace_id)
                .bind(exp_i64)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            self.recompute_rollup_tx(&mut tx, workspace_id).await?;
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(changed)
    }

    /// Marks any `SESSION_IDLE` ACP items belonging to `(workspace_id, session_key)` as `COMPLETED`
    /// after the underlying session has been explicitly closed/reclaimed.
    pub async fn complete_session_idle_items_for_session(
        &self,
        workspace_id: &str,
        session_key: &str,
    ) -> TaskFlowResult<u64> {
        let clean_key = sanitize_session_key(session_key);
        let mut tx = self.begin_write().await?;
        let rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE workspace_id = ? AND status = 'SESSION_IDLE' AND driver_mode = 'ACP_AGENT'
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;

        let mut matched_ids = Vec::new();
        for row in rows {
            if let Ok(item) = row.into_model() {
                let it_key = item
                    .acp_driver_config()
                    .and_then(|c| c.session_key)
                    .map(|k| sanitize_session_key(&k))
                    .unwrap_or_else(|| "main".to_string());
                if it_key == clean_key {
                    matched_ids.push(item.item_id);
                }
            }
        }
        if matched_ids.is_empty() {
            return Ok(0);
        }
        let now = now_utc_str();
        let mut updated: u64 = 0;
        for iid in &matched_ids {
            let res = sqlx::query(
                r#"
                UPDATE task_items
                SET status = 'COMPLETED',
                    progress_pct = 100,
                    completed_at = COALESCE(completed_at, ?),
                    updated_at = ?
                WHERE item_id = ? AND status = 'SESSION_IDLE'
                "#,
            )
            .bind(&now)
            .bind(&now)
            .bind(iid)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            updated += res.rows_affected();
        }
        if updated > 0 {
            for iid in &matched_ids {
                sqlx::query(
                    r#"
                    UPDATE workspaces
                    SET active_item_id = NULL, updated_at = ?, version = version + 1
                    WHERE workspace_id = ? AND active_item_id = ?
                    "#,
                )
                .bind(&now)
                .bind(workspace_id)
                .bind(iid)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            self.recompute_rollup_tx(&mut tx, workspace_id).await?;
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    /// Persists a runtime ACP config option change (`model`, `thought_level`, or `provider`) onto any
    /// `SESSION_IDLE` ACP item for `(workspace_id, session_key)` so subsequent turns do not
    /// revert the session back to an older `driver_config` value.
    pub async fn update_session_idle_item_config_option(
        &self,
        workspace_id: &str,
        session_key: &str,
        config_id: &str,
        value: &str,
    ) -> TaskFlowResult<u64> {
        let clean_key = sanitize_session_key(session_key);
        let clean_cfg = config_id.trim();
        let clean_val = value.trim();
        if !matches!(
            clean_cfg,
            "model" | "thought_level" | "reasoning_effort" | "effort" | "provider"
        ) || clean_val.is_empty()
        {
            return Ok(0);
        }
        let mut tx = self.begin_write().await?;
        let rows: Vec<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE workspace_id = ? AND status IN ('SESSION_IDLE', 'RUNNING', 'AWAITING_INPUT') AND driver_mode = 'ACP_AGENT'
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;

        let now = now_utc_str();
        let mut updated: u64 = 0;
        for row in rows {
            if let Ok(item) = row.into_model() {
                if !item.is_multiturn_acp() {
                    continue;
                }
                let mut cfg = item.acp_driver_config().unwrap_or_default();
                let it_key = cfg
                    .session_key
                    .as_deref()
                    .map(sanitize_session_key)
                    .unwrap_or_else(|| "main".to_string());
                if it_key != clean_key {
                    continue;
                }
                if clean_cfg == "model" {
                    cfg.model = Some(clean_val.to_string());
                    if clean_val.to_ascii_lowercase().contains("orchestrator") {
                        cfg.thought_level = None;
                    }
                } else if matches!(clean_cfg, "thought_level" | "reasoning_effort" | "effort") {
                    cfg.thought_level = Some(clean_val.to_string());
                } else if clean_cfg == "provider" {
                    cfg.model = None;
                    cfg.thought_level = None;
                }
                if let Ok(cfg_json) = serde_json::to_string(&cfg) {
                    let res = sqlx::query(
                        "UPDATE task_items SET driver_config_json = ?, updated_at = ? WHERE item_id = ?",
                    )
                    .bind(&cfg_json)
                    .bind(&now)
                    .bind(&item.item_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    updated += res.rows_affected();
                }
            }
        }
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn has_runnable_item_for_handover(&self, workspace_id: &str) -> TaskFlowResult<bool> {
        let items = self.list_workspace_items(workspace_id).await?;
        let satisfied: HashSet<&str> = items
            .iter()
            .filter(|it| it.status.is_satisfied_dependency())
            .map(|it| it.item_id.as_str())
            .collect();

        Ok(items.iter().any(|item| {
            let runnable_status =
                (matches!(item.status, TaskItemStatus::Pending | TaskItemStatus::Ready)
                    && item.is_auto_dispatch_enabled())
                    || matches!(
                        item.status,
                        TaskItemStatus::Running | TaskItemStatus::AwaitingInput
                    )
                    || (item.status == TaskItemStatus::SessionIdle
                        && item.driver_mode != ExecutionDriverMode::AcpAgent);
            runnable_status
                && item
                    .depends_on
                    .iter()
                    .all(|dep| satisfied.contains(dep.as_str()))
        }))
    }

    pub(crate) async fn get_item_tx(
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        item_id: &str,
    ) -> TaskFlowResult<TaskItem> {
        let row: Option<TaskItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, workspace_id, step_index, depends_on_json,
                   name, exec_type, driver_mode, driver_config_json, exec_command, quiesce_hook_cmd,
                   env_overrides_json, resumable, cross_platform, status, progress_pct,
                   structured_outcome_json, turn_harvest_json, guard_runs_json, outcome_acknowledged_at, superseded_by_item_id, outcome_ack_note, last_error, started_at, updated_at, completed_at
            FROM task_items
            WHERE item_id = ?
            "#,
        )
        .bind(item_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| TaskFlowError::NotFound(format!("task_item {item_id} not found")))?
            .into_model()
    }

    pub(crate) async fn validate_item_dependencies_tx(
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        item_id: &str,
        depends_on: &[String],
    ) -> TaskFlowResult<()> {
        if depends_on.iter().any(|d| d == item_id) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "task_item {item_id} cannot depend on itself"
            )));
        }
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT item_id, depends_on_json FROM task_items WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        let mut graph: HashMap<String, Vec<String>> = HashMap::with_capacity(rows.len() + 1);
        for (id, deps_json) in rows {
            let deps: Vec<String> = serde_json::from_str(&deps_json).unwrap_or_default();
            graph.insert(id, deps);
        }

        for dep in depends_on {
            if !graph.contains_key(dep) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "dependency item {dep} does not exist in workspace {workspace_id}"
                )));
            }
        }
        graph.insert(item_id.to_string(), depends_on.to_vec());

        // DFS 3-color cycle detection.
        let mut color: HashMap<&str, u8> = HashMap::with_capacity(graph.len());
        fn has_cycle<'a>(
            node: &'a str,
            graph: &'a HashMap<String, Vec<String>>,
            color: &mut HashMap<&'a str, u8>,
        ) -> bool {
            match color.get(node).copied() {
                Some(1) => return true,
                Some(2) => return false,
                _ => {}
            }
            color.insert(node, 1);
            if let Some(deps) = graph.get(node) {
                for d in deps {
                    if has_cycle(d.as_str(), graph, color) {
                        return true;
                    }
                }
            }
            color.insert(node, 2);
            false
        }

        if has_cycle(item_id, &graph, &mut color) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "dependency cycle detected involving task_item {item_id}"
            )));
        }
        Ok(())
    }

    pub(crate) async fn recompute_rollup_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<()> {
        self.recompute_rollup_tx_with_options(tx, workspace_id, true)
            .await
    }

    pub(crate) async fn recompute_rollup_tx_with_options(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        allow_workspace_completed: bool,
    ) -> TaskFlowResult<()> {
        self.recompute_rollup_tx_full(tx, workspace_id, allow_workspace_completed, false, true)
            .await
    }

    fn is_on_demand_pty_raw(dm_raw: &str, cfg_raw: Option<&str>, name: &str) -> bool {
        let dm = ExecutionDriverMode::parse(dm_raw).unwrap_or_default();
        let cfg = cfg_raw.and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok());
        taskflow_proto::is_on_demand_pty_fields(dm, cfg.as_ref(), name)
    }

    async fn is_item_on_demand_pty_tx(
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        item_id: &str,
    ) -> TaskFlowResult<bool> {
        let row: Option<(String, Option<String>, String)> = sqlx::query_as(
            "SELECT driver_mode, driver_config_json, name FROM task_items WHERE item_id = ? AND workspace_id = ?",
        )
        .bind(item_id)
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(row.is_some_and(|(dm_raw, cfg_raw, name)| {
            Self::is_on_demand_pty_raw(&dm_raw, cfg_raw.as_deref(), &name)
        }))
    }

    pub(crate) async fn recompute_rollup_tx_full(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        workspace_id: &str,
        allow_workspace_completed: bool,
        heal_idle_active: bool,
        bump_version: bool,
    ) -> TaskFlowResult<()> {
        #[derive(FromRow)]
        struct RollupTaskRow {
            task_id: String,
            status: String,
            progress_pct: i32,
            completed_at: Option<String>,
        }

        #[derive(FromRow)]
        struct RollupItemRow {
            item_id: String,
            task_id: String,
            depends_on_json: String,
            status: String,
            progress_pct: i32,
            driver_mode: String,
            driver_config_json: Option<String>,
            name: String,
        }

        struct RollupItem {
            item_id: String,
            task_id: String,
            depends_on: Vec<String>,
            status: TaskItemStatus,
            progress_pct: u8,
            is_on_demand_pty: bool,
        }

        let task_rows: Vec<RollupTaskRow> = sqlx::query_as(
            r#"
            SELECT task_id, status, progress_pct, completed_at
            FROM work_tasks
            WHERE workspace_id = ?
            ORDER BY seq_order ASC, task_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        let item_rows: Vec<RollupItemRow> = sqlx::query_as(
            r#"
            SELECT item_id, task_id, depends_on_json, status, progress_pct, driver_mode, driver_config_json, name
            FROM task_items
            WHERE workspace_id = ?
            ORDER BY step_index ASC, item_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        let mut items: Vec<RollupItem> = Vec::with_capacity(item_rows.len());
        for r in item_rows {
            let status = TaskItemStatus::parse(&r.status).ok_or_else(|| {
                TaskFlowError::Internal(format!("bad task_item status {}", r.status))
            })?;
            let depends_on: Vec<String> =
                serde_json::from_str(&r.depends_on_json).unwrap_or_default();
            let driver_mode = ExecutionDriverMode::parse(&r.driver_mode).unwrap_or_default();
            let driver_config = r
                .driver_config_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok());
            let is_on_demand_pty = taskflow_proto::is_on_demand_pty_fields(
                driver_mode,
                driver_config.as_ref(),
                &r.name,
            );
            items.push(RollupItem {
                item_id: r.item_id,
                task_id: r.task_id,
                depends_on,
                status,
                progress_pct: r.progress_pct.clamp(0, 100) as u8,
                is_on_demand_pty,
            });
        }

        let satisfied: HashSet<String> = items
            .iter()
            .filter(|i| i.status.is_satisfied_dependency())
            .map(|i| i.item_id.clone())
            .collect();

        let now = now_utc_str();
        for item in &mut items {
            if item.status == TaskItemStatus::Pending
                && item.depends_on.iter().all(|d| satisfied.contains(d))
            {
                item.status = TaskItemStatus::Ready;
                sqlx::query(
                    "UPDATE task_items SET status = 'READY', updated_at = ? WHERE item_id = ?",
                )
                .bind(&now)
                .bind(&item.item_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
            }
        }

        let mut task_statuses = Vec::with_capacity(task_rows.len());
        for t_row in task_rows {
            let cur_status = TaskStatus::parse(&t_row.status).ok_or_else(|| {
                TaskFlowError::Internal(format!("bad work_task status {}", t_row.status))
            })?;
            let cur_progress = t_row.progress_pct.clamp(0, 100) as u8;
            let t_items: Vec<&RollupItem> = items
                .iter()
                .filter(|i| i.task_id == t_row.task_id)
                .collect();
            let (new_status, progress_pct) = if t_items.is_empty() {
                (TaskStatus::Pending, 0u8)
            } else {
                let sum_pct: u32 = t_items
                    .iter()
                    .map(|i| {
                        if i.status.is_satisfied_dependency() {
                            100
                        } else {
                            i.progress_pct as u32
                        }
                    })
                    .sum();
                let avg_pct = (sum_pct / t_items.len() as u32).min(100) as u8;
                let st = if t_items
                    .iter()
                    .any(|i| i.status == TaskItemStatus::AwaitingInput)
                {
                    TaskStatus::AwaitingInput
                } else if t_items.iter().any(|i| {
                    matches!(
                        i.status,
                        TaskItemStatus::Running | TaskItemStatus::SessionIdle
                    )
                }) {
                    TaskStatus::InProgress
                } else if t_items.iter().any(|i| i.status == TaskItemStatus::Failed) {
                    TaskStatus::Failed
                } else if t_items.iter().all(|i| i.status.is_satisfied_dependency()) {
                    TaskStatus::Completed
                } else if t_items.iter().any(|i| i.status == TaskItemStatus::Paused) {
                    TaskStatus::Paused
                } else if t_items.iter().any(|i| i.status.is_satisfied_dependency()) {
                    TaskStatus::InProgress
                } else {
                    TaskStatus::Pending
                };
                (st, avg_pct)
            };

            let needs_update = cur_status != new_status
                || cur_progress != progress_pct
                || (new_status == TaskStatus::Completed && t_row.completed_at.is_none());
            if needs_update {
                let completed_at = if new_status == TaskStatus::Completed {
                    Some(now.clone())
                } else {
                    None
                };
                sqlx::query(
                    r#"
                    UPDATE work_tasks
                    SET status = ?, progress_pct = ?, completed_at = COALESCE(?, completed_at), updated_at = ?
                    WHERE task_id = ?
                    "#,
                )
                .bind(new_status.as_str())
                .bind(progress_pct as i32)
                .bind(&completed_at)
                .bind(&now)
                .bind(&t_row.task_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
            }

            task_statuses.push(new_status);
        }

        let ws_status_row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT status, assigned_node_id FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;

        if let Some((cur_ws_status, assigned_node_id)) = ws_status_row {
            let cur = WorkspaceStatus::parse(&cur_ws_status).unwrap_or(WorkspaceStatus::Unbound);
            let has_active_queued_turns: bool = sqlx::query_scalar::<_, i64>(
                "SELECT EXISTS(SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status IN ('QUEUED', 'DISPATCHING'))",
            )
            .bind(workspace_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(db_err)?
                != 0;

            if !matches!(
                cur,
                WorkspaceStatus::Unbound | WorkspaceStatus::Migrating | WorkspaceStatus::Paused
            ) {
                let only_on_demand_pty_items =
                    !items.is_empty() && items.iter().all(|i| i.is_on_demand_pty);
                let effective_allow_completed = allow_workspace_completed
                    && !(only_on_demand_pty_items && assigned_node_id.is_some());

                let next_ws = if !task_statuses.is_empty()
                    && task_statuses.iter().all(|s| *s == TaskStatus::Completed)
                {
                    if has_active_queued_turns {
                        if assigned_node_id.is_some() {
                            WorkspaceStatus::Idle
                        } else {
                            WorkspaceStatus::Unbound
                        }
                    } else if only_on_demand_pty_items && assigned_node_id.is_some() {
                        WorkspaceStatus::Idle
                    } else if effective_allow_completed
                        || assigned_node_id.is_none()
                        || cur == WorkspaceStatus::Completed
                    {
                        WorkspaceStatus::Completed
                    } else {
                        WorkspaceStatus::Idle
                    }
                } else if items
                    .iter()
                    .any(|i| i.status == TaskItemStatus::AwaitingInput)
                {
                    WorkspaceStatus::AwaitingInput
                } else if items.iter().any(|i| i.status == TaskItemStatus::Running) {
                    WorkspaceStatus::Active
                } else if items.iter().any(|i| i.status == TaskItemStatus::Failed) {
                    WorkspaceStatus::Blocked
                } else if assigned_node_id.is_some()
                    && (items.is_empty()
                        || items
                            .iter()
                            .any(|i| i.status == TaskItemStatus::SessionIdle))
                {
                    WorkspaceStatus::Idle
                } else if assigned_node_id.is_some()
                    && items.iter().all(|i| i.status.is_satisfied_dependency())
                {
                    if task_statuses.is_empty()
                        || has_active_queued_turns
                        || (only_on_demand_pty_items && assigned_node_id.is_some())
                        || (!effective_allow_completed && cur != WorkspaceStatus::Completed)
                    {
                        WorkspaceStatus::Idle
                    } else {
                        WorkspaceStatus::Completed
                    }
                } else if assigned_node_id.is_some() {
                    if matches!(cur, WorkspaceStatus::Completed | WorkspaceStatus::Blocked)
                        || (heal_idle_active && cur == WorkspaceStatus::Active)
                    {
                        WorkspaceStatus::Idle
                    } else {
                        cur
                    }
                } else {
                    WorkspaceStatus::Unbound
                };

                if next_ws != cur {
                    if bump_version {
                        sqlx::query(
                            "UPDATE workspaces SET status = ?, updated_at = ?, version = version + 1 WHERE workspace_id = ?",
                        )
                        .bind(next_ws.as_str())
                        .bind(&now)
                        .bind(workspace_id)
                        .execute(&mut **tx)
                        .await
                        .map_err(db_err)?;
                    } else {
                        sqlx::query(
                            "UPDATE workspaces SET status = ?, updated_at = ? WHERE workspace_id = ?",
                        )
                        .bind(next_ws.as_str())
                        .bind(&now)
                        .bind(workspace_id)
                        .execute(&mut **tx)
                        .await
                        .map_err(db_err)?;
                    }
                }
            }
        }

        crate::drafts_repo::sync_dispatched_drafts_tx(&mut *tx, workspace_id, &now, false).await?;

        Ok(())
    }

    // -------------------------------------------------------------------------
    // Authoritative Workspace States & Migrations
    // -------------------------------------------------------------------------

    pub async fn list_workspace_states(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<AuthoritativeWorkspaceState>> {
        let _ = self.get_workspace(workspace_id).await?;
        let rows: Vec<StateRow> = sqlx::query_as(
            r#"
            SELECT state_id, workspace_id, parent_state_id, epoch, context_revision,
                   git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
                   trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
                   purged_ephemeral_paths_json, committed_by_node, commit_reason,
                   data_repo_branch, data_repo_commit_sha,
                   data_repos_snapshot_json, committed_at
            FROM authoritative_workspace_states
            WHERE workspace_id = ?
            ORDER BY epoch DESC, context_revision DESC, committed_at DESC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(StateRow::into_model).collect())
    }

    pub async fn get_latest_workspace_state_commit_meta(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<LatestWorkspaceStateCommit>> {
        let row: Option<(String, i64, String)> = sqlx::query_as(
            r#"
            SELECT commit_reason, epoch, committed_at
            FROM authoritative_workspace_states
            WHERE workspace_id = ?
            ORDER BY epoch DESC, context_revision DESC, committed_at DESC
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        match row {
            Some((raw, epoch, committed_at)) => {
                let commit_reason = CommitReason::parse(&raw).ok_or_else(|| {
                    TaskFlowError::Internal(format!(
                        "corrupt authoritative_workspace_states commit_reason '{raw}' for {workspace_id}"
                    ))
                })?;
                Ok(Some(LatestWorkspaceStateCommit {
                    commit_reason,
                    epoch,
                    committed_at,
                }))
            }
            None => Ok(None),
        }
    }

    pub async fn get_state(&self, state_id: &str) -> TaskFlowResult<AuthoritativeWorkspaceState> {
        let row: Option<StateRow> = sqlx::query_as(
            r#"
            SELECT state_id, workspace_id, parent_state_id, epoch, context_revision,
                   git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
                   trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
                   purged_ephemeral_paths_json, committed_by_node, commit_reason,
                   data_repo_branch, data_repo_commit_sha,
                   data_repos_snapshot_json, committed_at
            FROM authoritative_workspace_states
            WHERE state_id = ?
            "#,
        )
        .bind(state_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row
            .ok_or_else(|| TaskFlowError::NotFound(format!("state {state_id} not found")))?
            .into_model())
    }

    pub async fn commit_authoritative_state(
        &self,
        workspace_id: &str,
        req: CommitWorkspaceStateRequest,
    ) -> TaskFlowResult<AuthoritativeWorkspaceState> {
        let (state, _) = self
            .commit_authoritative_state_with_item_applied(workspace_id, req)
            .await?;
        Ok(state)
    }

    pub async fn commit_authoritative_state_with_item_applied(
        &self,
        workspace_id: &str,
        req: CommitWorkspaceStateRequest,
    ) -> TaskFlowResult<(AuthoritativeWorkspaceState, bool)> {
        if req.git_commit_sha.len() != 40 {
            return Err(TaskFlowError::InvalidRequest(
                "git_commit_sha must be a 40-char hex hash".into(),
            ));
        }
        if req.context_digest_sha256.len() != 64 {
            return Err(TaskFlowError::InvalidRequest(
                "context_digest_sha256 must be a 64-char hex hash".into(),
            ));
        }

        let mut tx = self.begin_write().await?;
        let mut cold_state_flipped = false;
        type WsGuardRow = (
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            i64,
        );
        let ws_row: Option<WsGuardRow> = sqlx::query_as(
            r#"
            SELECT current_epoch, instance_token, head_state_id, assigned_node_id, context_revision,
                   data_repo_branch, data_repo_head_sha, process_data_store_json, data_repos_state_json,
                   active_item_id, runtime_seq
            FROM workspaces
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let (
            current_epoch,
            instance_token,
            head_state_id,
            assigned_node_id,
            current_rev,
            data_repo_branch,
            data_repo_head_sha,
            process_data_store_json,
            data_repos_state_json,
            ws_active_item_id,
            raw_runtime_seq,
        ) = ws_row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
        })?;
        let db_runtime_seq = raw_runtime_seq.max(0) as u64;
        let stale_runtime_seq = req.runtime_seq > 0 && req.runtime_seq < db_runtime_seq;

        if req.epoch != current_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} is at epoch {current_epoch}, received stale epoch {}",
                req.epoch
            )));
        }
        if instance_token.as_deref() != Some(req.instance_token.as_str()) {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} instance_token mismatch at epoch {current_epoch}"
            )));
        }
        let existing_reconciled_state_id: Option<String> = sqlx::query_scalar(
            r#"
            SELECT state_id
            FROM authoritative_workspace_states
            WHERE workspace_id = ?
              AND epoch = ?
              AND context_revision = ?
              AND committed_by_node = 'control-reconcile'
              AND LOWER(git_commit_sha) = LOWER(?)
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .bind(req.epoch)
        .bind(req.context_revision)
        .bind(&req.git_commit_sha)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        if existing_reconciled_state_id.is_none() && req.context_revision < current_rev {
            return Err(TaskFlowError::Conflict(format!(
                "context_revision {} regresses behind current revision {}",
                req.context_revision, current_rev
            )));
        }

        let state_id = existing_reconciled_state_id
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let now = now_utc_str();
        let cursor_json =
            serde_json::to_string(&req.active_item_cursor).unwrap_or_else(|_| "{}".into());
        let committed_by = req.committed_by_node.or(assigned_node_id);

        let eff_data_branch = req
            .data_repo_branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or(data_repo_branch);
        let eff_data_sha = req
            .data_repo_commit_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or(data_repo_head_sha);

        let cur_data_states: Vec<DataRepoRuntimeState> = data_repos_state_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
        let eff_snapshot_vec: Vec<DataRepoAnchor> = if !req.data_repos_snapshot.is_empty() {
            req.data_repos_snapshot.clone()
        } else {
            let pds_cfg: Option<ProcessDataStoreConfig> = process_data_store_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok());
            cur_data_states
                .iter()
                .map(|st| {
                    let url = pds_cfg
                        .as_ref()
                        .and_then(|p| {
                            p.repos
                                .iter()
                                .find(|r| r.repo_id.eq_ignore_ascii_case(&st.repo_id))
                                .map(|r| sanitize_git_url_for_display(&r.git_repo_url))
                        })
                        .unwrap_or_default();
                    DataRepoAnchor {
                        repo_id: st.repo_id.clone(),
                        mount_path: st.mount_path.clone(),
                        git_repo_url: url,
                        branch: st.branch.clone().unwrap_or_else(|| "main".to_string()),
                        head_sha: st.head_sha.clone(),
                    }
                })
                .collect()
        };
        let next_data_repos_state_json: Option<String> = if !req.data_repos_state.is_empty() {
            let merged: Vec<DataRepoRuntimeState> = req
                .data_repos_state
                .iter()
                .map(|incoming| {
                    let prev = cur_data_states
                        .iter()
                        .find(|st| st.repo_id.eq_ignore_ascii_case(&incoming.repo_id));
                    let clean_branch = incoming
                        .branch
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string);
                    let clean_sha = incoming
                        .head_sha
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string);
                    let clean_mount = incoming.mount_path.trim();
                    DataRepoRuntimeState {
                        repo_id: incoming.repo_id.clone(),
                        mount_path: if clean_mount.is_empty() {
                            prev.map(|s| s.mount_path.clone()).unwrap_or_default()
                        } else {
                            clean_mount.to_string()
                        },
                        branch: clean_branch.or_else(|| prev.and_then(|s| s.branch.clone())),
                        head_sha: clean_sha.or_else(|| prev.and_then(|s| s.head_sha.clone())),
                        dirty_count: incoming.dirty_count,
                        disk_used_mb: if incoming.disk_used_mb > 0 {
                            incoming.disk_used_mb
                        } else {
                            prev.map(|s| s.disk_used_mb).unwrap_or(0)
                        },
                        archive_warning: incoming.archive_warning.clone(),
                    }
                })
                .collect();
            serde_json::to_string(&merged).ok()
        } else if !req.data_repos_snapshot.is_empty() {
            let merged: Vec<DataRepoRuntimeState> = req
                .data_repos_snapshot
                .iter()
                .map(|anchor| {
                    let prev = cur_data_states
                        .iter()
                        .find(|st| st.repo_id.eq_ignore_ascii_case(&anchor.repo_id));
                    let clean_branch = anchor.branch.trim();
                    let clean_sha = anchor
                        .head_sha
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string);
                    DataRepoRuntimeState {
                        repo_id: anchor.repo_id.clone(),
                        mount_path: anchor.mount_path.clone(),
                        branch: if clean_branch.is_empty() {
                            prev.and_then(|s| s.branch.clone())
                        } else {
                            Some(clean_branch.to_string())
                        },
                        head_sha: clean_sha.or_else(|| prev.and_then(|s| s.head_sha.clone())),
                        dirty_count: prev.map(|s| s.dirty_count).unwrap_or(0),
                        disk_used_mb: prev.map(|s| s.disk_used_mb).unwrap_or(0),
                        archive_warning: prev.and_then(|s| s.archive_warning.clone()),
                    }
                })
                .collect();
            serde_json::to_string(&merged).ok()
        } else {
            None
        };
        let next_data_repo_dirty_count: Option<i64> =
            req.data_repo_dirty_count.map(|c| c as i64).or_else(|| {
                (!req.data_repos_state.is_empty()).then(|| {
                    req.data_repos_state
                        .iter()
                        .fold(0u32, |acc, s| acc.saturating_add(s.dirty_count))
                        as i64
                })
            });
        let eff_snapshot_json = (!eff_snapshot_vec.is_empty())
            .then(|| serde_json::to_string(&eff_snapshot_vec).ok())
            .flatten();
        let purged_paths_normalized = normalize_purged_ephemeral_paths(&req.purged_ephemeral_paths);
        let purged_paths_json = (!purged_paths_normalized.is_empty())
            .then(|| serde_json::to_string(&purged_paths_normalized).ok())
            .flatten();

        if existing_reconciled_state_id.is_some() {
            let upgraded_committed_by = committed_by
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != "control-reconcile")
                .unwrap_or("agent");
            sqlx::query(
                r#"
                UPDATE authoritative_workspace_states
                SET trigger_task_id = ?,
                    trigger_item_id = ?,
                    active_item_cursor_json = ?,
                    purged_ephemeral_count = ?,
                    purged_ephemeral_paths_json = ?,
                    committed_by_node = ?,
                    commit_reason = ?,
                    data_repo_branch = COALESCE(?, data_repo_branch),
                    data_repo_commit_sha = COALESCE(?, data_repo_commit_sha),
                    data_repos_snapshot_json = COALESCE(?, data_repos_snapshot_json)
                WHERE state_id = ?
                "#,
            )
            .bind(&req.trigger_task_id)
            .bind(&req.trigger_item_id)
            .bind(&cursor_json)
            .bind(req.purged_ephemeral_count)
            .bind(&purged_paths_json)
            .bind(upgraded_committed_by)
            .bind(req.commit_reason.as_str())
            .bind(&eff_data_branch)
            .bind(&eff_data_sha)
            .bind(&eff_snapshot_json)
            .bind(&state_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        } else {
            let insert_res = sqlx::query(
                r#"
                INSERT INTO authoritative_workspace_states (
                    state_id, workspace_id, parent_state_id, epoch, context_revision,
                    git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
                    trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
                    purged_ephemeral_paths_json, committed_by_node, commit_reason,
                    data_repo_branch, data_repo_commit_sha,
                    data_repos_snapshot_json, committed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                "#,
            )
            .bind(&state_id)
            .bind(workspace_id)
            .bind(&head_state_id)
            .bind(req.epoch)
            .bind(req.context_revision)
            .bind(&req.git_branch)
            .bind(&req.git_commit_sha)
            .bind(&req.context_digest_sha256)
            .bind(&req.trigger_task_id)
            .bind(&req.trigger_item_id)
            .bind(&cursor_json)
            .bind(req.purged_ephemeral_count)
            .bind(&purged_paths_json)
            .bind(&committed_by)
            .bind(req.commit_reason.as_str())
            .bind(&eff_data_branch)
            .bind(&eff_data_sha)
            .bind(&eff_snapshot_json)
            .bind(&now)
            .execute(&mut *tx)
            .await;

            if let Err(e) = insert_res {
                return Err(TaskFlowError::Conflict(format!(
                    "duplicate or invalid state commit for ({workspace_id}, epoch={}, rev={}): {e}",
                    req.epoch, req.context_revision
                )));
            }
        }

        let mut trigger_item_cur_status: Option<TaskItemStatus> = None;
        let mut trigger_item_allow_status_update = true;
        let mut trigger_item_update_applied = false;
        if let Some(ref item_id) = req.trigger_item_id {
            let cur_item = Self::get_item_tx(&mut tx, item_id)
                .await
                .ok()
                .filter(|it| it.workspace_id == workspace_id);
            let cur_item_st = cur_item.as_ref().map(|it| it.status);
            let cur_item_is_multiturn_acp =
                cur_item.as_ref().is_some_and(TaskItem::is_multiturn_acp);
            trigger_item_cur_status = cur_item_st;
            if req.item_status.is_some()
                || req.item_progress_pct.is_some()
                || req.structured_outcome.is_some()
                || req.item_error.is_some()
                || !req.guard_runs.is_empty()
            {
                let late_terminal_outcome = stale_runtime_seq
                    && req.commit_reason == CommitReason::TaskOutcome
                    && req.item_status.is_some_and(|s| s.is_terminal())
                    && ((cur_item_st == Some(TaskItemStatus::SessionIdle)
                        && !cur_item_is_multiturn_acp)
                        || (ws_active_item_id.as_deref() != Some(item_id.as_str())
                            && matches!(
                                cur_item_st,
                                Some(
                                    TaskItemStatus::Running
                                        | TaskItemStatus::SessionIdle
                                        | TaskItemStatus::AwaitingInput
                                )
                            )));
                let distinct_item_late_idle_outcome = stale_runtime_seq
                    && req.commit_reason == CommitReason::IdleSuspend
                    && req.item_status == Some(TaskItemStatus::SessionIdle)
                    && ws_active_item_id.as_deref() != Some(item_id.as_str())
                    && cur_item_st == Some(TaskItemStatus::SessionIdle);
                let pre_reported_session_idle_over_running = req.item_status
                    == Some(TaskItemStatus::SessionIdle)
                    && cur_item_st == Some(TaskItemStatus::Running)
                    && (req.item_status_already_reported
                        || (req.runtime_seq > 0 && req.runtime_seq == db_runtime_seq));
                let causal_item_update_allowed = (!stale_runtime_seq
                    && !pre_reported_session_idle_over_running)
                    || late_terminal_outcome
                    || distinct_item_late_idle_outcome;
                let allow_status_update = causal_item_update_allowed
                    && match (cur_item_st, req.item_status) {
                        (Some(cur_st), Some(next_st)) => {
                            crate::fsm::can_transition_task_item_status(
                                cur_st,
                                next_st,
                                crate::fsm::ItemTransitionSource::StateCommit,
                            )
                        }
                        _ => true,
                    };
                trigger_item_allow_status_update = allow_status_update;
                let allow_meta_enrichment = cur_item_st != Some(TaskItemStatus::Skipped)
                    && causal_item_update_allowed
                    && (allow_status_update || req.item_status.is_none());
                let item_status_bind = if allow_status_update {
                    req.item_status.map(|s| s.as_str().to_string())
                } else {
                    None
                };
                let pct_bind = if allow_status_update && allow_meta_enrichment {
                    req.item_progress_pct.map(|p| p.min(100) as i32)
                } else {
                    None
                };
                let mut sanitized_outcome: Option<serde_json::Value> = if allow_meta_enrichment {
                    req.structured_outcome.clone().map(|mut val| {
                        if let Some(obj) = val.as_object_mut()
                            && (!req.turn_changed_files.is_empty()
                                || obj.contains_key("turn_changed_files"))
                        {
                            let mut merged: Vec<String> = Vec::new();
                            let mut seen = HashSet::new();
                            let mut push_clean = |raw: &str| {
                                if merged.len() >= 128 {
                                    return;
                                }
                                let clean = raw.trim().replace('\\', "/");
                                let norm = clean.trim_end_matches('/');
                                if !norm.is_empty()
                                    && validate_safe_rel_path_or_dir(norm, "turn_changed_files")
                                        .is_ok()
                                    && seen.insert(norm.to_ascii_lowercase())
                                {
                                    merged.push(norm.to_string());
                                }
                            };
                            for raw in &req.turn_changed_files {
                                push_clean(raw);
                            }
                            if let Some(existing) =
                                obj.get("turn_changed_files").and_then(|v| v.as_array())
                            {
                                for item in existing {
                                    if let Some(raw) = item.as_str() {
                                        push_clean(raw);
                                    }
                                }
                            }
                            if !merged.is_empty() {
                                obj.insert(
                                    "turn_changed_files".to_string(),
                                    serde_json::Value::Array(
                                        merged.into_iter().map(serde_json::Value::String).collect(),
                                    ),
                                );
                            } else {
                                obj.remove("turn_changed_files");
                            }
                        }
                        val
                    })
                } else {
                    None
                };
                let is_synthetic_session_close = sanitized_outcome
                    .as_ref()
                    .and_then(|v| v.as_object())
                    .is_some_and(|obj| {
                        obj.get("status").and_then(|v| v.as_str()).is_some_and(|s| {
                            matches!(
                                s,
                                "closed_session"
                                    | "completed_session"
                                    | "destroyed_session"
                                    | "reclaimed_session"
                            )
                        }) && !obj.contains_key("turn_harvest")
                            && req.turn_changed_files.is_empty()
                    });
                if is_synthetic_session_close
                    && let Some(obj) = sanitized_outcome.as_mut().and_then(|v| v.as_object_mut())
                    && let Ok(Some(prev_raw)) = sqlx::query_scalar::<_, Option<String>>(
                        "SELECT structured_outcome_json FROM task_items WHERE item_id = ? AND workspace_id = ?",
                    )
                    .bind(item_id)
                    .bind(workspace_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map(|opt| opt.flatten())
                    && let Ok(prev_val) = serde_json::from_str::<serde_json::Value>(&prev_raw)
                    && let Some(prev_arr) =
                        prev_val.get("turn_changed_files").and_then(|v| v.as_array())
                {
                    let mut carried = Vec::new();
                    let mut seen = HashSet::new();
                    for item in prev_arr {
                        if carried.len() >= 128 {
                            break;
                        }
                        if let Some(raw) = item.as_str() {
                            let clean = raw.trim().replace('\\', "/");
                            let norm = clean.trim_end_matches('/');
                            if !norm.is_empty()
                                && validate_safe_rel_path_or_dir(norm, "turn_changed_files")
                                    .is_ok()
                                && seen.insert(norm.to_ascii_lowercase())
                            {
                                carried.push(serde_json::Value::String(norm.to_string()));
                            }
                        }
                    }
                    if !carried.is_empty() && !obj.contains_key("turn_changed_files") {
                        obj.insert(
                            "turn_changed_files".to_string(),
                            serde_json::Value::Array(carried),
                        );
                    }
                }
                let outcome_json = sanitized_outcome
                    .as_ref()
                    .and_then(|v| serde_json::to_string(v).ok());
                let turn_harvest_json = sanitized_outcome
                    .as_ref()
                    .and_then(|v| v.get("turn_harvest"))
                    .and_then(|hv| serde_json::from_value::<TurnHarvestRecord>(hv.clone()).ok())
                    .and_then(|r| serde_json::to_string(&r).ok());
                let guard_runs_json: Option<String> = if allow_meta_enrichment {
                    if !req.guard_runs.is_empty() {
                        serde_json::to_string(&req.guard_runs).ok()
                    } else if let Some(gv) = req
                        .structured_outcome
                        .as_ref()
                        .and_then(|v| v.get("guard_runs"))
                    {
                        serde_json::from_value::<Vec<taskflow_proto::GuardRunEvidence>>(gv.clone())
                            .ok()
                            .and_then(|v| serde_json::to_string(&v).ok())
                    } else if outcome_json.is_some() {
                        Some("[]".to_string())
                    } else {
                        None
                    }
                } else {
                    None
                };
                let err_bind = if allow_meta_enrichment {
                    req.item_error.clone()
                } else {
                    None
                };
                let started_at_opt = if allow_status_update
                    && req
                        .item_status
                        .is_some_and(|s| s == TaskItemStatus::Running || s.is_terminal())
                {
                    Some(now.clone())
                } else {
                    None
                };
                let completed_at =
                    if allow_status_update && req.item_status.is_some_and(|s| s.is_terminal()) {
                        Some(now.clone())
                    } else {
                        None
                    };
                let clear_outcome_ack = outcome_json.is_some() && !is_synthetic_session_close;
                let item_res = sqlx::query(
                    r#"
                    UPDATE task_items
                    SET status = COALESCE(?, status),
                        progress_pct = COALESCE(?, progress_pct),
                        structured_outcome_json = COALESCE(?, structured_outcome_json),
                        turn_harvest_json = CASE WHEN ? THEN ? ELSE turn_harvest_json END,
                        guard_runs_json = CASE WHEN ? THEN ? ELSE guard_runs_json END,
                        outcome_acknowledged_at = CASE WHEN ? THEN NULL ELSE outcome_acknowledged_at END,
                        superseded_by_item_id = CASE WHEN ? THEN NULL ELSE superseded_by_item_id END,
                        outcome_ack_note = CASE WHEN ? THEN NULL ELSE outcome_ack_note END,
                        last_error = COALESCE(?, last_error),
                        started_at = COALESCE(started_at, ?),
                        completed_at = COALESCE(?, completed_at),
                        updated_at = ?
                    WHERE item_id = ? AND workspace_id = ?
                    "#,
                )
                .bind(&item_status_bind)
                .bind(pct_bind)
                .bind(&outcome_json)
                .bind(clear_outcome_ack)
                .bind(&turn_harvest_json)
                .bind(guard_runs_json.is_some() && !is_synthetic_session_close)
                .bind(guard_runs_json.as_deref().unwrap_or("[]"))
                .bind(clear_outcome_ack)
                .bind(clear_outcome_ack)
                .bind(clear_outcome_ack)
                .bind(&err_bind)
                .bind(&started_at_opt)
                .bind(&completed_at)
                .bind(&now)
                .bind(item_id)
                .bind(workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                trigger_item_update_applied = item_res.rows_affected() == 1
                    && (allow_status_update
                        || (req.item_status.is_none() && allow_meta_enrichment));
                if allow_meta_enrichment
                    && (!stale_runtime_seq || late_terminal_outcome)
                    && !is_synthetic_session_close
                {
                    Self::preserve_workspace_latest_guard_runs_if_newer_tx(
                        &mut tx,
                        workspace_id,
                        guard_runs_json.as_deref(),
                        Some(&now),
                        true,
                    )
                    .await?;
                    if let Some(ref cur_it) = cur_item
                        && let Some(next_st) = req.item_status.filter(|s| {
                            matches!(
                                s,
                                TaskItemStatus::Completed
                                    | TaskItemStatus::SessionIdle
                                    | TaskItemStatus::Failed
                            )
                        })
                    {
                        cold_state_flipped |= Self::append_turn_telemetry_event_tx(
                            &mut tx,
                            workspace_id,
                            cur_it,
                            next_st,
                            sanitized_outcome.as_ref(),
                            turn_harvest_json.as_deref(),
                            &req.active_item_cursor,
                            req.item_error.as_deref(),
                            &req.guard_runs,
                            req.turn_telemetry.as_ref(),
                        )
                        .await?;
                    }
                }
            }
        }
        if let Some(ref diag_snap) = req.diagnostic_snapshot {
            Self::merge_workspace_diagnostic_snapshot_tx(&mut tx, workspace_id, diag_snap).await?;
        }

        let commit_seq_bind = req.runtime_seq.min(i64::MAX as u64) as i64;
        let req_is_active_item_status = matches!(
            req.item_status,
            Some(TaskItemStatus::Running | TaskItemStatus::AwaitingInput)
        );
        let distinct_active_item_protected = req.trigger_item_id.as_deref().is_some_and(|tid| {
            ws_active_item_id.as_deref().is_some_and(|aid| aid != tid) && !req_is_active_item_status
        });
        let already_settled_idle_resurrection = req.trigger_item_id.as_deref().is_some_and(|tid| {
            ws_active_item_id.as_deref() != Some(tid)
                && ((req.item_status == Some(TaskItemStatus::SessionIdle)
                    && (req.item_status_already_reported
                        || trigger_item_cur_status == Some(TaskItemStatus::SessionIdle)))
                    || (req.item_status.is_none()
                        && req.commit_reason == CommitReason::IdleSuspend))
        });
        let blocked_by_rejected_or_paused_item = req.trigger_item_id.is_some()
            && ((!trigger_item_allow_status_update && req.item_status.is_some())
                || matches!(
                    trigger_item_cur_status,
                    Some(TaskItemStatus::Skipped | TaskItemStatus::Paused)
                ));
        let update_active_pointer = !stale_runtime_seq
            && !distinct_active_item_protected
            && !already_settled_idle_resurrection
            && !blocked_by_rejected_or_paused_item;
        let active_task_bind = if update_active_pointer {
            req.trigger_task_id.as_ref()
        } else {
            None
        };
        let active_item_bind = if update_active_pointer {
            req.trigger_item_id.as_ref()
        } else {
            None
        };
        let invalidate_audit = req.context_revision > current_rev
            || req
                .item_status
                .is_some_and(|s| s.is_terminal() || s == TaskItemStatus::SessionIdle);
        if req.context_revision >= current_rev {
            sqlx::query(
                r#"
                UPDATE workspaces
                SET head_state_id = ?,
                    head_commit_sha = ?,
                    node_synced_commit_sha = ?,
                    context_digest_sha256 = ?,
                    context_revision = ?,
                    data_repo_branch = COALESCE(?, data_repo_branch),
                    data_repo_head_sha = COALESCE(?, data_repo_head_sha),
                    data_repo_dirty_count = COALESCE(?, data_repo_dirty_count),
                    data_repos_state_json = COALESCE(?, data_repos_state_json),
                    active_task_id = COALESCE(?, active_task_id),
                    active_item_id = COALESCE(?, active_item_id),
                    runtime_seq = CASE WHEN ? > runtime_seq THEN ? ELSE runtime_seq END,
                    last_harvest_audit_json = CASE WHEN ? THEN NULL ELSE last_harvest_audit_json END,
                    last_harvest_audited_at = CASE WHEN ? THEN NULL ELSE last_harvest_audited_at END,
                    updated_at = ?,
                    version = version + 1
                WHERE workspace_id = ?
                "#,
            )
            .bind(&state_id)
            .bind(&req.git_commit_sha)
            .bind(&req.git_commit_sha)
            .bind(&req.context_digest_sha256)
            .bind(req.context_revision)
            .bind(&req.data_repo_branch)
            .bind(&req.data_repo_commit_sha)
            .bind(next_data_repo_dirty_count)
            .bind(&next_data_repos_state_json)
            .bind(active_task_bind)
            .bind(active_item_bind)
            .bind(commit_seq_bind)
            .bind(commit_seq_bind)
            .bind(invalidate_audit)
            .bind(invalidate_audit)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        } else {
            // Upgrading a `control-reconcile` placeholder row after a newer Control commit landed:
            // keep head pointers at the newer revision while still persisting telemetry/settlement.
            sqlx::query(
                r#"
                UPDATE workspaces
                SET data_repo_branch = COALESCE(?, data_repo_branch),
                    data_repo_head_sha = COALESCE(?, data_repo_head_sha),
                    data_repo_dirty_count = COALESCE(?, data_repo_dirty_count),
                    data_repos_state_json = COALESCE(?, data_repos_state_json),
                    active_task_id = COALESCE(?, active_task_id),
                    active_item_id = COALESCE(?, active_item_id),
                    runtime_seq = CASE WHEN ? > runtime_seq THEN ? ELSE runtime_seq END,
                    last_harvest_audit_json = CASE WHEN ? THEN NULL ELSE last_harvest_audit_json END,
                    last_harvest_audited_at = CASE WHEN ? THEN NULL ELSE last_harvest_audited_at END,
                    updated_at = ?,
                    version = version + 1
                WHERE workspace_id = ?
                "#,
            )
            .bind(&req.data_repo_branch)
            .bind(&req.data_repo_commit_sha)
            .bind(next_data_repo_dirty_count)
            .bind(&next_data_repos_state_json)
            .bind(active_task_bind)
            .bind(active_item_bind)
            .bind(commit_seq_bind)
            .bind(commit_seq_bind)
            .bind(invalidate_audit)
            .bind(invalidate_audit)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        let triggered_on_demand_pty = if let Some(ref item_id) = req.trigger_item_id {
            Self::is_item_on_demand_pty_tx(&mut tx, workspace_id, item_id).await?
        } else {
            false
        };
        let allow_ws_completed = req.item_status.is_some_and(|s| s.is_satisfied_dependency())
            && !triggered_on_demand_pty;
        self.recompute_rollup_tx_with_options(&mut tx, workspace_id, allow_ws_completed)
            .await?;
        tx.commit().await.map_err(db_err)?;
        if cold_state_flipped {
            let mut g = self
                .cold_recompute_pending
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            g.insert(workspace_id.to_string());
        }
        let state = self.get_state(&state_id).await?;
        Ok((state, trigger_item_update_applied))
    }

    /// Consumes and clears any pending cold/hot binding flip recompute flag for `workspace_id`.
    pub fn take_shared_binding_cold_recompute(&self, workspace_id: &str) -> bool {
        let mut g = self
            .cold_recompute_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        g.remove(workspace_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_control_context_commit(
        &self,
        workspace_id: &str,
        expected_epoch: i64,
        new_rev: i64,
        git_branch: &str,
        git_commit_sha: &str,
        context_digest_sha256: &str,
        commit_reason: CommitReason,
    ) -> TaskFlowResult<Workspace> {
        if git_commit_sha.len() != 40 {
            return Err(TaskFlowError::InvalidRequest(
                "git_commit_sha must be a 40-char hex hash".into(),
            ));
        }
        if context_digest_sha256.len() != 64 {
            return Err(TaskFlowError::InvalidRequest(
                "context_digest_sha256 must be a 64-char hex hash".into(),
            ));
        }

        let mut tx = self.begin_write().await?;
        type WsGuardRow = (String, Option<String>, i64, Option<String>, i64);
        let ws_row: Option<WsGuardRow> = sqlx::query_as(
            r#"
            SELECT status, assigned_node_id, current_epoch, head_state_id, context_revision
            FROM workspaces
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let (status, assigned_node_id, current_epoch, head_state_id, current_rev) = ws_row
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
            })?;

        if assigned_node_id.is_some() || status == WorkspaceStatus::Migrating.as_str() {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is bound or migrating; unbind before editing supplemental context files"
            )));
        }
        if current_epoch != expected_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} is at epoch {current_epoch}, expected {expected_epoch}"
            )));
        }
        if new_rev <= current_rev {
            return Err(TaskFlowError::Conflict(format!(
                "context_revision {new_rev} must exceed current revision {current_rev}"
            )));
        }

        let state_id = Uuid::new_v4().to_string();
        let now = now_utc_str();

        sqlx::query(
            r#"
            INSERT INTO authoritative_workspace_states (
                state_id, workspace_id, parent_state_id, epoch, context_revision,
                git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
                trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
                committed_by_node, commit_reason, committed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, '{}', 0, 'control', ?, ?)
            "#,
        )
        .bind(&state_id)
        .bind(workspace_id)
        .bind(&head_state_id)
        .bind(expected_epoch)
        .bind(new_rev)
        .bind(git_branch)
        .bind(git_commit_sha)
        .bind(context_digest_sha256)
        .bind(commit_reason.as_str())
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            r#"
            UPDATE workspaces
            SET head_state_id = ?,
                head_commit_sha = ?,
                context_digest_sha256 = ?,
                context_revision = ?,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(&state_id)
        .bind(git_commit_sha)
        .bind(context_digest_sha256)
        .bind(new_rev)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    /// Commits a Control-authoritative online file edit regardless of whether the workspace is
    /// unbound or currently hosted on a node (leaving `node_synced_commit_sha` untouched until
    /// dispatched to the node). Rejects only while `MIGRATING`.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_workspace_file_commit(
        &self,
        workspace_id: &str,
        expected_epoch: i64,
        expected_head_commit_sha: Option<&str>,
        new_rev: i64,
        git_branch: &str,
        git_commit_sha: &str,
        context_digest_sha256: &str,
        commit_reason: CommitReason,
    ) -> TaskFlowResult<Workspace> {
        if git_commit_sha.len() != 40 {
            return Err(TaskFlowError::InvalidRequest(
                "git_commit_sha must be a 40-char hex hash".into(),
            ));
        }
        if context_digest_sha256.len() != 64 {
            return Err(TaskFlowError::InvalidRequest(
                "context_digest_sha256 must be a 64-char hex hash".into(),
            ));
        }

        let mut tx = self.begin_write().await?;
        type WsGuardRow = (
            String,
            i64,
            Option<String>,
            Option<String>,
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let ws_row: Option<WsGuardRow> = sqlx::query_as(
            r#"
            SELECT status, current_epoch, head_state_id, head_commit_sha, context_revision,
                   data_repo_branch, data_repo_head_sha, process_data_store_json, data_repos_state_json
            FROM workspaces
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let (
            status,
            current_epoch,
            head_state_id,
            head_commit_sha,
            current_rev,
            data_repo_branch,
            data_repo_head_sha,
            process_data_store_json,
            data_repos_state_json,
        ) = ws_row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
        })?;

        if let Some(expected_head) = expected_head_commit_sha
            && head_commit_sha.as_deref() != Some(expected_head)
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} head_commit_sha changed (expected {expected_head}, got {:?})",
                head_commit_sha
            )));
        }

        if status == WorkspaceStatus::Migrating.as_str() {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "workspace {workspace_id} is migrating; edits are locked until migration completes"
            )));
        }
        if current_epoch != expected_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} is at epoch {current_epoch}, expected {expected_epoch}"
            )));
        }
        if new_rev <= current_rev {
            return Err(TaskFlowError::Conflict(format!(
                "context_revision {new_rev} must exceed current revision {current_rev}"
            )));
        }

        let state_id = Uuid::new_v4().to_string();
        let now = now_utc_str();
        let snapshot_vec: Vec<DataRepoAnchor> = {
            let pds_cfg: Option<ProcessDataStoreConfig> = process_data_store_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok());
            let cur_states: Vec<DataRepoRuntimeState> = data_repos_state_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            cur_states
                .into_iter()
                .map(|st| {
                    let url = pds_cfg
                        .as_ref()
                        .and_then(|p| {
                            p.repos
                                .iter()
                                .find(|r| r.repo_id.eq_ignore_ascii_case(&st.repo_id))
                                .map(|r| sanitize_git_url_for_display(&r.git_repo_url))
                        })
                        .unwrap_or_default();
                    DataRepoAnchor {
                        repo_id: st.repo_id,
                        mount_path: st.mount_path,
                        git_repo_url: url,
                        branch: st.branch.unwrap_or_else(|| "main".to_string()),
                        head_sha: st.head_sha,
                    }
                })
                .collect()
        };
        let snapshot_json = (!snapshot_vec.is_empty())
            .then(|| serde_json::to_string(&snapshot_vec).ok())
            .flatten();

        sqlx::query(
            r#"
            INSERT INTO authoritative_workspace_states (
                state_id, workspace_id, parent_state_id, epoch, context_revision,
                git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
                trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
                committed_by_node, commit_reason, data_repo_branch, data_repo_commit_sha,
                data_repos_snapshot_json, committed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, '{}', 0, 'control', ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&state_id)
        .bind(workspace_id)
        .bind(&head_state_id)
        .bind(expected_epoch)
        .bind(new_rev)
        .bind(git_branch)
        .bind(git_commit_sha)
        .bind(context_digest_sha256)
        .bind(commit_reason.as_str())
        .bind(&data_repo_branch)
        .bind(&data_repo_head_sha)
        .bind(&snapshot_json)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            r#"
            UPDATE workspaces
            SET head_state_id = ?,
                head_commit_sha = ?,
                context_digest_sha256 = ?,
                context_revision = ?,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(&state_id)
        .bind(git_commit_sha)
        .bind(context_digest_sha256)
        .bind(new_rev)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    /// Atomically reconciles an orphaned BuiltinGit branch head (e.g. a pushed `NODE_QUIESCE`
    /// commit whose `POST /states` was lost during Agent restart) into `authoritative_workspace_states`
    /// and `workspaces` under strict CAS without touching `node_synced_commit_sha` or `metadata_version`.
    #[allow(clippy::too_many_arguments)]
    pub async fn reconcile_orphan_builtin_git_head(
        &self,
        workspace_id: &str,
        expected_epoch: i64,
        expected_head_commit_sha: Option<&str>,
        new_rev: i64,
        git_branch: &str,
        git_commit_sha: &str,
        context_digest_sha256: &str,
        commit_reason: CommitReason,
    ) -> TaskFlowResult<Workspace> {
        self.reconcile_orphan_builtin_git_head_inner(
            workspace_id,
            expected_epoch,
            expected_head_commit_sha,
            new_rev,
            git_branch,
            git_commit_sha,
            context_digest_sha256,
            commit_reason,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn reconcile_orphan_builtin_git_head_during_migration(
        &self,
        workspace_id: &str,
        expected_epoch: i64,
        expected_head_commit_sha: Option<&str>,
        new_rev: i64,
        git_branch: &str,
        git_commit_sha: &str,
        context_digest_sha256: &str,
        commit_reason: CommitReason,
    ) -> TaskFlowResult<Workspace> {
        self.reconcile_orphan_builtin_git_head_inner(
            workspace_id,
            expected_epoch,
            expected_head_commit_sha,
            new_rev,
            git_branch,
            git_commit_sha,
            context_digest_sha256,
            commit_reason,
            true,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn reconcile_orphan_builtin_git_head_inner(
        &self,
        workspace_id: &str,
        expected_epoch: i64,
        expected_head_commit_sha: Option<&str>,
        new_rev: i64,
        git_branch: &str,
        git_commit_sha: &str,
        context_digest_sha256: &str,
        commit_reason: CommitReason,
        allow_migrating: bool,
    ) -> TaskFlowResult<Workspace> {
        if git_commit_sha.len() != 40 {
            return Err(TaskFlowError::InvalidRequest(
                "git_commit_sha must be a 40-char hex hash".into(),
            ));
        }
        if context_digest_sha256.len() != 64 {
            return Err(TaskFlowError::InvalidRequest(
                "context_digest_sha256 must be a 64-char hex hash".into(),
            ));
        }

        let mut tx = self.begin_write().await?;
        type WsGuardRow = (
            String,
            i64,
            Option<String>,
            Option<String>,
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let ws_row: Option<WsGuardRow> = sqlx::query_as(
            r#"
            SELECT status, current_epoch, head_state_id, head_commit_sha, context_revision,
                   data_repo_branch, data_repo_head_sha, process_data_store_json, data_repos_state_json
            FROM workspaces
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let (
            status,
            current_epoch,
            head_state_id,
            head_commit_sha,
            current_rev,
            data_repo_branch,
            data_repo_head_sha,
            process_data_store_json,
            data_repos_state_json,
        ) = ws_row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
        })?;

        if !allow_migrating && status == WorkspaceStatus::Migrating.as_str() {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "workspace {workspace_id} is migrating; orphan git head reconcile deferred"
            )));
        }
        if allow_migrating && status != WorkspaceStatus::Migrating.as_str() {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is not MIGRATING (status={status}); migration-scoped orphan reconcile rejected"
            )));
        }
        if current_epoch != expected_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} is at epoch {current_epoch}, expected {expected_epoch}"
            )));
        }

        if head_commit_sha
            .as_deref()
            .is_some_and(|h| h.eq_ignore_ascii_case(git_commit_sha))
            && current_rev >= new_rev
        {
            drop(tx);
            return self.get_workspace(workspace_id).await;
        }

        let expected_norm = expected_head_commit_sha
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let actual_norm = head_commit_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if actual_norm != expected_norm {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} head_commit_sha changed concurrently (expected {expected_norm:?}, got {actual_norm:?})"
            )));
        }
        if new_rev <= current_rev {
            return Err(TaskFlowError::Conflict(format!(
                "reconciled context_revision {new_rev} must exceed current revision {current_rev}"
            )));
        }

        let state_id = Uuid::new_v4().to_string();
        let now = now_utc_str();
        let snapshot_vec: Vec<DataRepoAnchor> = {
            let pds_cfg: Option<ProcessDataStoreConfig> = process_data_store_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok());
            let cur_states: Vec<DataRepoRuntimeState> = data_repos_state_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            cur_states
                .into_iter()
                .map(|st| {
                    let url = pds_cfg
                        .as_ref()
                        .and_then(|p| {
                            p.repos
                                .iter()
                                .find(|r| r.repo_id.eq_ignore_ascii_case(&st.repo_id))
                                .map(|r| sanitize_git_url_for_display(&r.git_repo_url))
                        })
                        .unwrap_or_default();
                    DataRepoAnchor {
                        repo_id: st.repo_id,
                        mount_path: st.mount_path,
                        git_repo_url: url,
                        branch: st.branch.unwrap_or_else(|| "main".to_string()),
                        head_sha: st.head_sha,
                    }
                })
                .collect()
        };
        let snapshot_json = (!snapshot_vec.is_empty())
            .then(|| serde_json::to_string(&snapshot_vec).ok())
            .flatten();

        sqlx::query(
            r#"
            INSERT INTO authoritative_workspace_states (
                state_id, workspace_id, parent_state_id, epoch, context_revision,
                git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
                trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
                committed_by_node, commit_reason, data_repo_branch, data_repo_commit_sha,
                data_repos_snapshot_json, committed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, '{}', 0, 'control-reconcile', ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&state_id)
        .bind(workspace_id)
        .bind(&head_state_id)
        .bind(expected_epoch)
        .bind(new_rev)
        .bind(git_branch)
        .bind(git_commit_sha)
        .bind(context_digest_sha256)
        .bind(commit_reason.as_str())
        .bind(&data_repo_branch)
        .bind(&data_repo_head_sha)
        .bind(&snapshot_json)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            r#"
            UPDATE workspaces
            SET head_state_id = ?,
                head_commit_sha = ?,
                context_digest_sha256 = ?,
                context_revision = ?,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(&state_id)
        .bind(git_commit_sha)
        .bind(context_digest_sha256)
        .bind(new_rev)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_workspace_file_commit_and_patch_metadata(
        &self,
        workspace_id: &str,
        expected_epoch: i64,
        expected_head_commit_sha: Option<&str>,
        new_rev: i64,
        git_branch: &str,
        git_commit_sha: &str,
        context_digest_sha256: &str,
        commit_reason: CommitReason,
        expected_metadata_version: Option<i64>,
        common_goal: Option<String>,
        context_manifest: Option<WorkspaceContextManifest>,
    ) -> TaskFlowResult<Workspace> {
        if git_commit_sha.len() != 40 {
            return Err(TaskFlowError::InvalidRequest(
                "git_commit_sha must be a 40-char hex hash".into(),
            ));
        }
        if context_digest_sha256.len() != 64 {
            return Err(TaskFlowError::InvalidRequest(
                "context_digest_sha256 must be a 64-char hex hash".into(),
            ));
        }
        if let Some(ref g) = common_goal
            && g.trim().is_empty()
        {
            return Err(TaskFlowError::InvalidRequest(
                "common_goal cannot be empty".into(),
            ));
        }
        let context_manifest_json = match context_manifest {
            Some(ref m) => {
                validate_context_manifest(m)?;
                Some(serde_json::to_string(m).map_err(|e| {
                    TaskFlowError::Internal(format!("serialize context_manifest: {e}"))
                })?)
            }
            None => None,
        };

        let mut tx = self.begin_write().await?;
        type WsGuardRow = (
            String,
            i64,
            Option<String>,
            Option<String>,
            i64,
            i64,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let ws_row: Option<WsGuardRow> = sqlx::query_as(
            r#"
            SELECT status, current_epoch, head_state_id, head_commit_sha, context_revision,
                   metadata_version, common_goal, data_repo_branch, data_repo_head_sha,
                   process_data_store_json, data_repos_state_json
            FROM workspaces
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let (
            status,
            current_epoch,
            head_state_id,
            head_commit_sha,
            current_rev,
            current_meta_ver,
            current_goal,
            data_repo_branch,
            data_repo_head_sha,
            process_data_store_json,
            data_repos_state_json,
        ) = ws_row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
        })?;

        if let Some(exp_ver) = expected_metadata_version
            && current_meta_ver != exp_ver
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' metadata_version changed concurrently (expected v{exp_ver}, current v{current_meta_ver})"
            )));
        }
        if let Some(expected_head) = expected_head_commit_sha
            && head_commit_sha.as_deref() != Some(expected_head)
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} head_commit_sha changed (expected {expected_head}, got {:?})",
                head_commit_sha
            )));
        }
        if status == WorkspaceStatus::Migrating.as_str() {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "workspace {workspace_id} is migrating; edits are locked until migration completes"
            )));
        }
        if current_epoch != expected_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} is at epoch {current_epoch}, expected {expected_epoch}"
            )));
        }
        if new_rev <= current_rev {
            return Err(TaskFlowError::Conflict(format!(
                "context_revision {new_rev} must exceed current revision {current_rev}"
            )));
        }

        let state_id = Uuid::new_v4().to_string();
        let now = now_utc_str();
        let next_goal = common_goal.unwrap_or(current_goal);
        let next_meta_ver = current_meta_ver.saturating_add(1);
        let snapshot_vec: Vec<DataRepoAnchor> = {
            let pds_cfg: Option<ProcessDataStoreConfig> = process_data_store_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok());
            let cur_states: Vec<DataRepoRuntimeState> = data_repos_state_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            cur_states
                .into_iter()
                .map(|st| {
                    let url = pds_cfg
                        .as_ref()
                        .and_then(|p| {
                            p.repos
                                .iter()
                                .find(|r| r.repo_id.eq_ignore_ascii_case(&st.repo_id))
                                .map(|r| sanitize_git_url_for_display(&r.git_repo_url))
                        })
                        .unwrap_or_default();
                    DataRepoAnchor {
                        repo_id: st.repo_id,
                        mount_path: st.mount_path,
                        git_repo_url: url,
                        branch: st.branch.unwrap_or_else(|| "main".to_string()),
                        head_sha: st.head_sha,
                    }
                })
                .collect()
        };
        let snapshot_json = (!snapshot_vec.is_empty())
            .then(|| serde_json::to_string(&snapshot_vec).ok())
            .flatten();

        sqlx::query(
            r#"
            INSERT INTO authoritative_workspace_states (
                state_id, workspace_id, parent_state_id, epoch, context_revision,
                git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
                trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
                committed_by_node, commit_reason, data_repo_branch, data_repo_commit_sha,
                data_repos_snapshot_json, committed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, '{}', 0, 'control', ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&state_id)
        .bind(workspace_id)
        .bind(&head_state_id)
        .bind(expected_epoch)
        .bind(new_rev)
        .bind(git_branch)
        .bind(git_commit_sha)
        .bind(context_digest_sha256)
        .bind(commit_reason.as_str())
        .bind(&data_repo_branch)
        .bind(&data_repo_head_sha)
        .bind(&snapshot_json)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let upd = sqlx::query(
            r#"
            UPDATE workspaces
            SET head_state_id = ?,
                head_commit_sha = ?,
                context_digest_sha256 = ?,
                context_revision = ?,
                common_goal = ?,
                context_manifest_json = COALESCE(?, context_manifest_json),
                metadata_version = ?,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ?
              AND (? IS NULL OR metadata_version = ?)
            "#,
        )
        .bind(&state_id)
        .bind(git_commit_sha)
        .bind(context_digest_sha256)
        .bind(new_rev)
        .bind(&next_goal)
        .bind(&context_manifest_json)
        .bind(next_meta_ver)
        .bind(&now)
        .bind(workspace_id)
        .bind(expected_metadata_version)
        .bind(expected_metadata_version)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some(exp_ver) = expected_metadata_version
            && upd.rows_affected() == 0
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' metadata_version changed concurrently (expected v{exp_ver})"
            )));
        }

        tx.commit().await.map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    pub async fn mark_workspace_node_synced(
        &self,
        workspace_id: &str,
        synced_commit_sha: &str,
    ) -> TaskFlowResult<Workspace> {
        let now = now_utc_str();
        sqlx::query(
            r#"
            UPDATE workspaces
            SET node_synced_commit_sha = ?, updated_at = ?, version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(synced_commit_sha)
        .bind(&now)
        .bind(workspace_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    pub async fn update_workspace_data_repo_state(
        &self,
        workspace_id: &str,
        active_data_dir: Option<&str>,
        data_repo_branch: Option<&str>,
        data_repo_head_sha: Option<&str>,
        data_repo_dirty_count: u32,
        data_disk_used_mb: u64,
    ) -> TaskFlowResult<Workspace> {
        self.update_workspace_data_repos_state(
            workspace_id,
            active_data_dir,
            data_repo_branch,
            data_repo_head_sha,
            data_repo_dirty_count,
            data_disk_used_mb,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn update_workspace_data_repos_state(
        &self,
        workspace_id: &str,
        active_data_dir: Option<&str>,
        data_repo_branch: Option<&str>,
        data_repo_head_sha: Option<&str>,
        data_repo_dirty_count: u32,
        data_disk_used_mb: u64,
        data_repos_state: Option<&[DataRepoRuntimeState]>,
    ) -> TaskFlowResult<Workspace> {
        let now = now_utc_str();
        let repos_json = data_repos_state
            .filter(|s| !s.is_empty())
            .and_then(|s| serde_json::to_string(s).ok());
        sqlx::query(
            r#"
            UPDATE workspaces
            SET last_harvest_audit_json = CASE
                    WHEN COALESCE(?, data_repo_branch) IS NOT data_repo_branch
                      OR COALESCE(?, data_repo_head_sha) IS NOT data_repo_head_sha
                      OR ? != data_repo_dirty_count
                      OR (? IS NOT NULL AND ? IS NOT data_repos_state_json)
                    THEN NULL ELSE last_harvest_audit_json END,
                last_harvest_audited_at = CASE
                    WHEN COALESCE(?, data_repo_branch) IS NOT data_repo_branch
                      OR COALESCE(?, data_repo_head_sha) IS NOT data_repo_head_sha
                      OR ? != data_repo_dirty_count
                      OR (? IS NOT NULL AND ? IS NOT data_repos_state_json)
                    THEN NULL ELSE last_harvest_audited_at END,
                active_data_dir = COALESCE(?, active_data_dir),
                data_repo_branch = COALESCE(?, data_repo_branch),
                data_repo_head_sha = COALESCE(?, data_repo_head_sha),
                data_repo_dirty_count = ?,
                data_disk_used_mb = ?,
                data_repos_state_json = COALESCE(?, data_repos_state_json),
                updated_at = ?
            WHERE workspace_id = ?
            "#,
        )
        .bind(data_repo_branch)
        .bind(data_repo_head_sha)
        .bind(data_repo_dirty_count as i64)
        .bind(&repos_json)
        .bind(&repos_json)
        .bind(data_repo_branch)
        .bind(data_repo_head_sha)
        .bind(data_repo_dirty_count as i64)
        .bind(&repos_json)
        .bind(&repos_json)
        .bind(active_data_dir)
        .bind(data_repo_branch)
        .bind(data_repo_head_sha)
        .bind(data_repo_dirty_count as i64)
        .bind(data_disk_used_mb as i64)
        .bind(&repos_json)
        .bind(&now)
        .bind(workspace_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        self.get_workspace(workspace_id).await
    }

    pub async fn update_migration_data_seal(
        &self,
        order_id: &str,
        sealed_data_branch: Option<&str>,
        sealed_data_commit_sha: Option<&str>,
        reason_suffix: Option<&str>,
    ) -> TaskFlowResult<()> {
        self.update_migration_data_repos_seal(
            order_id,
            None,
            sealed_data_branch,
            sealed_data_commit_sha,
            reason_suffix,
        )
        .await
    }

    pub async fn update_migration_data_repos_seal(
        &self,
        order_id: &str,
        sealed_data_repos: Option<&[SealedDataRepoRef]>,
        sealed_data_branch: Option<&str>,
        sealed_data_commit_sha: Option<&str>,
        reason_suffix: Option<&str>,
    ) -> TaskFlowResult<()> {
        let repos_json = sealed_data_repos
            .filter(|s| !s.is_empty())
            .and_then(|s| serde_json::to_string(s).ok());
        if let Some(suffix) = reason_suffix {
            sqlx::query(
                r#"
                UPDATE migration_orders
                SET sealed_data_branch = COALESCE(?, sealed_data_branch),
                    sealed_data_commit_sha = COALESCE(?, sealed_data_commit_sha),
                    sealed_data_repos_json = COALESCE(?, sealed_data_repos_json),
                    reason = CASE
                        WHEN INSTR(reason, ?) > 0 THEN reason
                        WHEN reason = '' THEN ?
                        ELSE reason || ' · ' || ?
                    END
                WHERE order_id = ?
                "#,
            )
            .bind(sealed_data_branch)
            .bind(sealed_data_commit_sha)
            .bind(&repos_json)
            .bind(suffix)
            .bind(suffix)
            .bind(suffix)
            .bind(order_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        } else {
            sqlx::query(
                r#"
                UPDATE migration_orders
                SET sealed_data_branch = COALESCE(?, sealed_data_branch),
                    sealed_data_commit_sha = COALESCE(?, sealed_data_commit_sha),
                    sealed_data_repos_json = COALESCE(?, sealed_data_repos_json)
                WHERE order_id = ?
                "#,
            )
            .bind(sealed_data_branch)
            .bind(sealed_data_commit_sha)
            .bind(&repos_json)
            .bind(order_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        }
        Ok(())
    }

    fn check_node_capacity(
        node_view: &WorkerNodeView,
        required_slots: i32,
        disk_quota_mb: i64,
    ) -> TaskFlowResult<()> {
        if node_view.node.admin_status != NodeAdminStatus::Online
            || node_view.node.health_status != NodeHealthStatus::Healthy
        {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {} is {:?}/{:?}",
                node_view.node.node_id, node_view.node.admin_status, node_view.node.health_status
            )));
        }
        if node_view.available_slots < required_slots {
            return Err(TaskFlowError::InsufficientSlots(format!(
                "node {} has {} free slots, requires {}",
                node_view.node.node_id, node_view.available_slots, required_slots
            )));
        }
        if node_view.disk_free_mb < disk_quota_mb {
            return Err(TaskFlowError::InsufficientDisk(format!(
                "node {} has {} MB free disk, requires {} MB",
                node_view.node.node_id, node_view.disk_free_mb, disk_quota_mb
            )));
        }
        Ok(())
    }

    pub fn normalize_os_family(host: &HostInfo) -> Option<String> {
        let fam = host.os_family.trim().to_ascii_lowercase();
        if fam.is_empty() {
            let name = host.os_name.trim().to_ascii_lowercase();
            if name.contains("windows") {
                return Some("windows".to_string());
            }
            if name.contains("linux") || name.contains("ubuntu") || name.contains("debian") {
                return Some("linux".to_string());
            }
            return None;
        }
        Some(fam)
    }

    pub async fn create_migration_order(
        &self,
        workspace_id: &str,
        req: &MigrateWorkspaceRequest,
    ) -> TaskFlowResult<MigrationOrder> {
        let _slot_guard = self.slot_alloc_lock.lock().await;
        let mut tx = self.begin_write().await?;

        let ws_row: Option<WorkspaceRow> =
            sqlx::query_as(&format!("{WORKSPACE_SELECT} WHERE workspace_id = ?"))
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let ws = ws_row
            .ok_or_else(|| TaskFlowError::NotFound(format!("workspace {workspace_id} not found")))?
            .into_model()?;

        if ws.status == WorkspaceStatus::Completed {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is already COMPLETED"
            )));
        }
        if ws.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "workspace {workspace_id} is already migrating"
            )));
        }

        let target_node_id = req
            .target_node_id
            .as_deref()
            .filter(|s| !s.trim().is_empty());
        if target_node_id.is_some() && !ws.portability_pending_creds.is_empty() {
            let pending_list = ws
                .portability_pending_creds
                .iter()
                .map(|c| {
                    if c.source_label.is_empty() {
                        format!("{} ({})", c.dep_key, c.usage_site)
                    } else {
                        format!("{} ({})", c.source_label, c.usage_site)
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' has unresolved portability credentials and cannot be migrated/dispatched to a node: {pending_list}"
            )));
        }
        let action_type = match (ws.assigned_node_id.as_deref(), target_node_id) {
            (Some(src), Some(dst))
                if src == dst
                    && !(req.force_takeover || req.mode == MigrationMode::ColdTakeover) =>
            {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "workspace {workspace_id} is already hosted on {dst}"
                )));
            }
            (None, None) => {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "workspace {workspace_id} is already unbound"
                )));
            }
            (None, Some(_)) => MigrationActionType::Dispatch,
            (Some(_), Some(_)) => MigrationActionType::Migrate,
            (Some(_), None) => MigrationActionType::Unbind,
        };

        let active: Option<(String,)> = sqlx::query_as(
            r#"
            SELECT order_id FROM migration_orders
            WHERE workspace_id = ? AND phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some((order_id,)) = active {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "workspace {workspace_id} already has active migration order {order_id}"
            )));
        }

        if let Some(dst) = target_node_id {
            let dst_row: Option<NodeRow> =
                sqlx::query_as(&format!("{NODE_SELECT} WHERE node_id = ?"))
                    .bind(dst)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            let dst_node = dst_row
                .ok_or_else(|| TaskFlowError::NotFound(format!("node {dst} not found")))?
                .into_model()?;
            let dst_view = self.enrich_node_view_tx(&mut tx, dst_node).await?;
            Self::check_node_capacity(
                &dst_view,
                ws.required_slots as i32,
                ws.disk_quota_mb as i64,
            )?;
            node_satisfies_process_data_store(&dst_view, ws.process_data_store.as_ref())?;

            // Enforce cross-OS affinity if source node is known and non-terminal items require same OS.
            if let Some(ref src_id) = ws.assigned_node_id {
                let src_row: Option<NodeRow> =
                    sqlx::query_as(&format!("{NODE_SELECT} WHERE node_id = ?"))
                        .bind(src_id)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(db_err)?;
                if let Some(src_node) = src_row.and_then(|r| r.into_model().ok()) {
                    if let (Some(src_os), Some(dst_os)) = (
                        Self::normalize_os_family(&src_node.host_info),
                        Self::normalize_os_family(&dst_view.node.host_info),
                    ) {
                        if src_os != dst_os {
                            let non_cross_count: (i64,) = sqlx::query_as(
                                r#"
                                SELECT COUNT(*) FROM task_items
                                WHERE workspace_id = ?
                                  AND cross_platform = 0
                                  AND status NOT IN ('COMPLETED', 'SKIPPED')
                                "#,
                            )
                            .bind(workspace_id)
                            .fetch_one(&mut *tx)
                            .await
                            .map_err(db_err)?;
                            if non_cross_count.0 > 0 {
                                return Err(TaskFlowError::CrossOsIncompatible(format!(
                                    "cannot migrate workspace {workspace_id} across OS ({src_os} -> {dst_os}) while {} non-cross-platform items remain",
                                    non_cross_count.0
                                )));
                            }
                        }
                    }
                }
            }
        }

        let order_id = format!(
            "MIG-{}-{}",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4().simple().to_string()[..6].to_uppercase()
        );
        let effective_mode = if req.force_takeover {
            MigrationMode::ColdTakeover
        } else {
            req.mode
        };
        let initial_phase = match action_type {
            MigrationActionType::Dispatch => MigrationPhase::ActivatingTarget,
            MigrationActionType::Migrate => {
                if effective_mode == MigrationMode::ColdTakeover {
                    MigrationPhase::ActivatingTarget
                } else {
                    MigrationPhase::PreFetching
                }
            }
            MigrationActionType::Unbind => MigrationPhase::QuiescingSource,
        };
        let from_epoch = ws.current_epoch;
        let to_epoch = from_epoch + 1;
        let now = now_utc_str();

        let res = sqlx::query(
            r#"
            INSERT INTO migration_orders (
                order_id, workspace_id, action_type, migration_mode,
                source_node_id, target_node_id, from_epoch, to_epoch,
                base_context_revision, phase, operator, reason, started_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&order_id)
        .bind(workspace_id)
        .bind(action_type.as_str())
        .bind(effective_mode.as_str())
        .bind(&ws.assigned_node_id)
        .bind(target_node_id)
        .bind(from_epoch)
        .bind(to_epoch)
        .bind(ws.context_revision)
        .bind(initial_phase.as_str())
        .bind(&req.operator)
        .bind(&req.reason)
        .bind(&now)
        .execute(&mut *tx)
        .await;

        if let Err(e) = res {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "could not insert migration order for {workspace_id}: {e}"
            )));
        }

        tx.commit().await.map_err(db_err)?;
        self.get_migration(&order_id).await
    }

    pub async fn update_migration_phase(
        &self,
        order_id: &str,
        phase: MigrationPhase,
        sealed_context_revision: Option<i64>,
        sealed_commit_sha: Option<&str>,
        sealed_context_digest: Option<&str>,
        error_detail: Option<&str>,
    ) -> TaskFlowResult<MigrationOrder> {
        let finished_at = if !phase.is_active() {
            Some(now_utc_str())
        } else {
            None
        };
        let res = sqlx::query(
            r#"
            UPDATE migration_orders
            SET phase = ?,
                sealed_context_revision = COALESCE(?, sealed_context_revision),
                sealed_commit_sha = COALESCE(?, sealed_commit_sha),
                sealed_context_digest = COALESCE(?, sealed_context_digest),
                error_detail = COALESCE(?, error_detail),
                finished_at = COALESCE(?, finished_at)
            WHERE order_id = ?
            "#,
        )
        .bind(phase.as_str())
        .bind(sealed_context_revision)
        .bind(sealed_commit_sha)
        .bind(sealed_context_digest)
        .bind(error_detail)
        .bind(&finished_at)
        .bind(order_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "migration order {order_id} not found"
            )));
        }
        self.get_migration(order_id).await
    }

    pub async fn atomic_handover_epoch(
        &self,
        workspace_id: &str,
        order_id: &str,
        target_node_id: Option<&str>,
        target_status: WorkspaceStatus,
    ) -> TaskFlowResult<(Workspace, MigrationOrder)> {
        let mut tx = self.begin_write().await?;
        let current: Option<(i64,)> =
            sqlx::query_as("SELECT current_epoch FROM workspaces WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let (from_epoch,) = current.ok_or_else(|| {
            TaskFlowError::NotFound(format!("workspace {workspace_id} not found"))
        })?;
        let new_epoch = from_epoch + 1;
        let new_token = target_node_id.map(|_| format!("tok_{}", Uuid::new_v4().simple()));
        let now = now_utc_str();

        sqlx::query(
            "UPDATE task_items SET status = 'READY', updated_at = ? WHERE workspace_id = ? AND (status IN ('RUNNING', 'AWAITING_INPUT') OR (status = 'SESSION_IDLE' AND driver_mode != 'ACP_AGENT'))",
        )
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            r#"
            UPDATE workspaces
            SET current_epoch = ?, instance_token = ?, assigned_node_id = ?,
                status = ?, last_error = NULL, pending_interaction_json = NULL,
                active_data_dir = NULL,
                node_synced_commit_sha = NULL,
                node_synced_resource_digest = NULL,
                node_synced_shared_context_digest = NULL,
                runtime_seq = 0,
                last_harvest_audit_json = NULL,
                last_harvest_audited_at = NULL,
                updated_at = ?, version = version + 1
            WHERE workspace_id = ?
            "#,
        )
        .bind(new_epoch)
        .bind(&new_token)
        .bind(target_node_id)
        .bind(target_status.as_str())
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "UPDATE migration_orders SET from_epoch = ?, to_epoch = ?, phase = 'ACTIVATING_TARGET' WHERE order_id = ?",
        )
        .bind(from_epoch)
        .bind(new_epoch)
        .bind(order_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        self.clear_pre_checkpoint_settlement(workspace_id);
        self.clear_pre_checkpoint_transition(workspace_id);
        let ws = self.get_workspace(workspace_id).await?;
        let order = self.get_migration(order_id).await?;
        Ok((ws, order))
    }

    pub async fn get_migration(&self, order_id: &str) -> TaskFlowResult<MigrationOrder> {
        let row: Option<MigrationRow> = sqlx::query_as(
            r#"
            SELECT order_id, workspace_id, action_type, migration_mode, source_node_id,
                   target_node_id, from_epoch, to_epoch, base_context_revision,
                   sealed_context_revision, sealed_commit_sha, sealed_context_digest,
                   sealed_data_branch, sealed_data_commit_sha, sealed_data_repos_json,
                   phase, operator, reason, error_detail, started_at, finished_at
            FROM migration_orders
            WHERE order_id = ?
            "#,
        )
        .bind(order_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| TaskFlowError::NotFound(format!("migration {order_id} not found")))?
            .into_model()
    }

    pub async fn list_migrations(&self, limit: i64) -> TaskFlowResult<Vec<MigrationOrder>> {
        let rows: Vec<MigrationRow> = sqlx::query_as(
            r#"
            SELECT order_id, workspace_id, action_type, migration_mode, source_node_id,
                   target_node_id, from_epoch, to_epoch, base_context_revision,
                   sealed_context_revision, sealed_commit_sha, sealed_context_digest,
                   sealed_data_branch, sealed_data_commit_sha, sealed_data_repos_json,
                   phase, operator, reason, error_detail, started_at, finished_at
            FROM migration_orders
            ORDER BY started_at DESC, order_id DESC
            LIMIT ?
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(MigrationRow::into_model).collect()
    }

    pub async fn list_workspace_migrations(
        &self,
        workspace_id: &str,
        limit: i64,
    ) -> TaskFlowResult<Vec<MigrationOrder>> {
        let rows: Vec<MigrationRow> = sqlx::query_as(
            r#"
            SELECT order_id, workspace_id, action_type, migration_mode, source_node_id,
                   target_node_id, from_epoch, to_epoch, base_context_revision,
                   sealed_context_revision, sealed_commit_sha, sealed_context_digest,
                   sealed_data_branch, sealed_data_commit_sha, sealed_data_repos_json,
                   phase, operator, reason, error_detail, started_at, finished_at
            FROM migration_orders
            WHERE workspace_id = ?
            ORDER BY started_at DESC, order_id DESC
            LIMIT ?
            "#,
        )
        .bind(workspace_id)
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(MigrationRow::into_model).collect()
    }

    pub async fn list_non_terminal_migrations(&self) -> TaskFlowResult<Vec<MigrationOrder>> {
        let rows: Vec<MigrationRow> = sqlx::query_as(
            r#"
            SELECT order_id, workspace_id, action_type, migration_mode, source_node_id,
                   target_node_id, from_epoch, to_epoch, base_context_revision,
                   sealed_context_revision, sealed_commit_sha, sealed_context_digest,
                   sealed_data_branch, sealed_data_commit_sha, sealed_data_repos_json,
                   phase, operator, reason, error_detail, started_at, finished_at
            FROM migration_orders
            WHERE phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
            ORDER BY started_at ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(MigrationRow::into_model).collect()
    }

    pub async fn get_overview(
        &self,
        runtime: ModorchRuntimeSummary,
    ) -> TaskFlowResult<OverviewResponse> {
        let workspaces = self.list_workspaces(&WorkspaceListQuery::default()).await?;
        let nodes = self.list_nodes().await?;
        let migrations = self.list_migrations(1000).await?;

        let mut status_breakdown: BTreeMap<String, i64> = BTreeMap::new();
        for status in [
            WorkspaceStatus::Unbound,
            WorkspaceStatus::Active,
            WorkspaceStatus::AwaitingInput,
            WorkspaceStatus::Idle,
            WorkspaceStatus::Migrating,
            WorkspaceStatus::Paused,
            WorkspaceStatus::Blocked,
            WorkspaceStatus::Completed,
        ] {
            status_breakdown.insert(status.as_str().to_string(), 0);
        }

        let draining_ids: HashSet<String> = nodes
            .iter()
            .filter(|n| n.node.admin_status == NodeAdminStatus::Draining)
            .map(|n| n.node.node_id.clone())
            .collect();

        let mut draining_node_workspaces = Vec::new();
        let mut awaiting_input_workspaces = Vec::new();

        for ws in &workspaces {
            *status_breakdown
                .entry(ws.status.as_str().to_string())
                .or_insert(0) += 1;

            if ws.status != WorkspaceStatus::Completed {
                if let Some(ref nid) = ws.assigned_node_id {
                    if draining_ids.contains(nid) {
                        draining_node_workspaces.push(OverviewAlertWorkspace {
                            workspace_id: ws.workspace_id.clone(),
                            name: ws.name.clone(),
                            status: ws.status,
                            assigned_node_id: ws.assigned_node_id.clone(),
                            current_epoch: ws.current_epoch,
                            context_revision: ws.context_revision,
                        });
                    }
                }
            }
            if ws.status == WorkspaceStatus::AwaitingInput {
                awaiting_input_workspaces.push(OverviewAlertWorkspace {
                    workspace_id: ws.workspace_id.clone(),
                    name: ws.name.clone(),
                    status: ws.status,
                    assigned_node_id: ws.assigned_node_id.clone(),
                    current_epoch: ws.current_epoch,
                    context_revision: ws.context_revision,
                });
            }
        }

        let total_nodes = nodes.len() as i64;
        let online_nodes = nodes
            .iter()
            .filter(|n| n.node.admin_status == NodeAdminStatus::Online)
            .count() as i64;
        let healthy_nodes = nodes
            .iter()
            .filter(|n| n.node.health_status == NodeHealthStatus::Healthy)
            .count() as i64;
        let schedulable_nodes = nodes
            .iter()
            .filter(|n| {
                n.node.admin_status == NodeAdminStatus::Online
                    && n.node.health_status == NodeHealthStatus::Healthy
            })
            .count() as i64;
        let draining_nodes = nodes
            .iter()
            .filter(|n| n.node.admin_status == NodeAdminStatus::Draining)
            .count() as i64;
        let offline_nodes = nodes
            .iter()
            .filter(|n| n.node.admin_status == NodeAdminStatus::Offline)
            .count() as i64;

        let total_slots = nodes.iter().map(|n| n.node.max_slots as i64).sum();
        let used_slots = nodes.iter().map(|n| n.used_slots as i64).sum();
        let reserved_slots = nodes.iter().map(|n| n.reserved_slots as i64).sum();
        let total_disk_mb = nodes.iter().map(|n| n.node.disk_total_mb).sum();
        let used_disk_mb = nodes.iter().map(|n| n.node.disk_used_mb).sum();

        let total_migrations = migrations.len() as i64;
        let active_migrations = migrations.iter().filter(|m| m.phase.is_active()).count() as i64;
        let (open_todos_total, open_todos_by_workspace) = self.count_open_todos_summary().await?;

        Ok(OverviewResponse {
            total_workspaces: workspaces.len() as i64,
            status_breakdown,
            total_nodes,
            online_nodes,
            healthy_nodes,
            schedulable_nodes,
            draining_nodes,
            offline_nodes,
            total_slots,
            used_slots,
            reserved_slots,
            total_disk_mb,
            used_disk_mb,
            total_migrations,
            active_migrations,
            draining_node_workspaces,
            awaiting_input_workspaces,
            open_todos_total,
            open_todos_by_workspace,
            runtime,
        })
    }

    pub async fn count_active_migrations(&self) -> TaskFlowResult<i64> {
        let row: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM migration_orders WHERE phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.0)
    }

    // -------------------------------------------------------------------------
    // Release Cache & Update Jobs (v1.3 preserved)
    // -------------------------------------------------------------------------

    pub async fn save_release_cache(&self, manifest: &ReleaseManifest) -> TaskFlowResult<()> {
        let json = serde_json::to_string(manifest)
            .map_err(|e| TaskFlowError::Internal(format!("serialize release manifest: {e}")))?;
        let now = now_utc_str();
        sqlx::query(
            r#"
            INSERT INTO release_cache (version, manifest_json, fetched_at)
            VALUES (?, ?, ?)
            ON CONFLICT(version) DO UPDATE SET
                manifest_json = excluded.manifest_json,
                fetched_at = excluded.fetched_at
            "#,
        )
        .bind(&manifest.version)
        .bind(&json)
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn get_latest_release_cache(
        &self,
    ) -> TaskFlowResult<Option<(ReleaseManifest, String)>> {
        self.get_latest_release_cache_filtered(true).await
    }

    pub async fn get_latest_release_cache_filtered(
        &self,
        include_prereleases: bool,
    ) -> TaskFlowResult<Option<(ReleaseManifest, String)>> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT manifest_json, fetched_at FROM release_cache")
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;
        let mut parsed: Vec<(ReleaseManifest, String)> = Vec::with_capacity(rows.len());
        for (json, fetched_at) in rows {
            if let Ok(manifest) = serde_json::from_str::<ReleaseManifest>(&json) {
                if !include_prereleases && manifest.prerelease {
                    continue;
                }
                parsed.push((manifest, fetched_at));
            }
        }
        parsed.sort_by(|(ma, fa), (mb, fb)| {
            compare_semver_str(&ma.version, &mb.version).then_with(|| fa.cmp(fb))
        });
        Ok(parsed.pop())
    }

    pub async fn get_release_cache(
        &self,
        version: &str,
    ) -> TaskFlowResult<Option<ReleaseManifest>> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT manifest_json FROM release_cache WHERE version = ?")
                .bind(version)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        let Some((json,)) = row else {
            return Ok(None);
        };
        let manifest: ReleaseManifest = serde_json::from_str(&json)
            .map_err(|e| TaskFlowError::Internal(format!("parse release_cache: {e}")))?;
        Ok(Some(manifest))
    }

    pub async fn create_update_job(&self, job: &UpdateJob) -> TaskFlowResult<UpdateJob> {
        let updated_at = job.updated_at.as_deref().unwrap_or(&job.started_at);
        let res = sqlx::query(
            r#"
            INSERT INTO update_jobs (
                job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                status, package_sha256, backup_path, restore_admin_status, error_detail,
                started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                total_bytes, updated_at, job_mode, artifact_source
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&job.job_id)
        .bind(job.role.as_str())
        .bind(&job.target_id)
        .bind(&job.from_version)
        .bind(&job.to_version)
        .bind(&job.platform)
        .bind(job.hosting_mode.as_str())
        .bind(job.status.as_str())
        .bind(&job.package_sha256)
        .bind(&job.backup_path)
        .bind(&job.restore_admin_status)
        .bind(&job.error_detail)
        .bind(&job.started_at)
        .bind(&job.finished_at)
        .bind(&job.rollout_id)
        .bind(job.progress_pct.map(i64::from))
        .bind(job.downloaded_bytes.and_then(|v| i64::try_from(v).ok()))
        .bind(job.total_bytes.and_then(|v| i64::try_from(v).ok()))
        .bind(updated_at)
        .bind(job.job_mode.as_str())
        .bind(job.artifact_source.map(|s| s.as_str()))
        .execute(&self.pool)
        .await;

        if let Err(err) = res {
            if let sqlx::Error::Database(ref db_e) = err
                && (db_e.is_unique_violation()
                    || db_e.message().contains("UNIQUE constraint failed"))
            {
                return Err(TaskFlowError::Conflict(format!(
                    "target {} ({}) already has an active update job",
                    job.target_id,
                    job.role.as_str()
                )));
            }
            return Err(db_err(err));
        }

        self.get_update_job(&job.job_id).await
    }

    pub async fn update_job_status(
        &self,
        job_id: &str,
        status: UpdateJobStatus,
        backup_path: Option<&str>,
        error_detail: Option<&str>,
        finished: bool,
    ) -> TaskFlowResult<()> {
        let _ = self
            .update_job_status_checked(job_id, status, backup_path, error_detail, finished)
            .await?;
        Ok(())
    }

    /// Atomically transitions a non-terminal update job status; returns `false` if already
    /// finished so late RPC replies can never resurrect a closed job.
    pub async fn update_job_status_checked(
        &self,
        job_id: &str,
        status: UpdateJobStatus,
        backup_path: Option<&str>,
        error_detail: Option<&str>,
        _finished: bool,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_str();
        let finished_at = if status.is_terminal() {
            Some(now.clone())
        } else {
            None
        };
        let res = sqlx::query(
            r#"
            UPDATE update_jobs
            SET status = ?,
                backup_path = COALESCE(?, backup_path),
                error_detail = COALESCE(?, error_detail),
                finished_at = COALESCE(?, finished_at),
                updated_at = ?
            WHERE job_id = ?
              AND finished_at IS NULL
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            "#,
        )
        .bind(status.as_str())
        .bind(backup_path)
        .bind(error_detail)
        .bind(finished_at.as_deref())
        .bind(&now)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn update_job_package_sha256(
        &self,
        job_id: &str,
        package_sha256: &str,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        sqlx::query(
            r#"
            UPDATE update_jobs
            SET package_sha256 = ?,
                updated_at = ?
            WHERE job_id = ?
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            "#,
        )
        .bind(package_sha256)
        .bind(&now)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn update_job_artifact_source(
        &self,
        job_id: &str,
        source: ArtifactDownloadSource,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE update_jobs
            SET artifact_source = ?,
                updated_at = ?
            WHERE job_id = ?
              AND finished_at IS NULL
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            "#,
        )
        .bind(source.as_str())
        .bind(&now)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn restore_node_admin_from_draining(
        &self,
        node_id: &str,
        target: NodeAdminStatus,
    ) -> TaskFlowResult<bool> {
        if target == NodeAdminStatus::Draining {
            return Ok(false);
        }
        let res = sqlx::query(
            "UPDATE worker_nodes SET admin_status = ? WHERE node_id = ? AND admin_status = 'DRAINING'",
        )
        .bind(target.as_str())
        .bind(node_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn update_job_progress(
        &self,
        job_id: &str,
        status: Option<UpdateJobStatus>,
        progress_pct: Option<u8>,
        downloaded_bytes: Option<u64>,
        total_bytes: Option<u64>,
        error_detail: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_str();
        let status_str = status.map(|s| s.as_str().to_string());
        let finished_at = status.filter(|s| s.is_terminal()).map(|_| now.clone());
        let res = sqlx::query(
            r#"
            UPDATE update_jobs
            SET status = COALESCE(?, status),
                progress_pct = COALESCE(?, progress_pct),
                downloaded_bytes = COALESCE(?, downloaded_bytes),
                total_bytes = COALESCE(?, total_bytes),
                error_detail = COALESCE(?, error_detail),
                finished_at = COALESCE(?, finished_at),
                updated_at = ?
            WHERE job_id = ?
              AND finished_at IS NULL
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            "#,
        )
        .bind(status_str.as_deref())
        .bind(progress_pct.map(|p| i64::from(p.min(100))))
        .bind(downloaded_bytes.and_then(|v| i64::try_from(v).ok()))
        .bind(total_bytes.and_then(|v| i64::try_from(v).ok()))
        .bind(error_detail)
        .bind(finished_at.as_deref())
        .bind(&now)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn get_update_job(&self, job_id: &str) -> TaskFlowResult<UpdateJob> {
        let row: Option<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs WHERE job_id = ?
            "#,
        )
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;

        row.ok_or_else(|| TaskFlowError::NotFound(format!("update job {job_id} not found")))?
            .into_model()
    }

    pub async fn get_active_update_job(
        &self,
        role: UpdateRole,
        target_id: &str,
    ) -> TaskFlowResult<Option<UpdateJob>> {
        let row: Option<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs
            WHERE role = ? AND target_id = ?
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            ORDER BY started_at DESC
            LIMIT 1
            "#,
        )
        .bind(role.as_str())
        .bind(target_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;

        match row {
            Some(r) => Ok(Some(r.into_model()?)),
            None => Ok(None),
        }
    }

    /// Returns an active non-prestage upgrade job that blocks business workloads on `target_id`.
    pub async fn get_active_blocking_upgrade_job(
        &self,
        role: UpdateRole,
        target_id: &str,
    ) -> TaskFlowResult<Option<UpdateJob>> {
        let row: Option<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs
            WHERE role = ? AND target_id = ?
              AND COALESCE(job_mode, 'UPGRADE') != 'PRESTAGE'
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            ORDER BY started_at DESC
            LIMIT 1
            "#,
        )
        .bind(role.as_str())
        .bind(target_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;

        match row {
            Some(r) => Ok(Some(r.into_model()?)),
            None => Ok(None),
        }
    }

    pub async fn list_active_update_jobs(&self) -> TaskFlowResult<Vec<UpdateJob>> {
        let rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs
            WHERE status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            ORDER BY started_at DESC, job_id DESC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(UpdateJobRow::into_model).collect()
    }

    pub async fn list_latest_terminal_agent_jobs(
        &self,
    ) -> TaskFlowResult<HashMap<String, UpdateJob>> {
        let rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM (
                SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                       status, package_sha256, backup_path, restore_admin_status, error_detail,
                       started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                       total_bytes, updated_at, job_mode, artifact_source,
                       ROW_NUMBER() OVER (
                           PARTITION BY target_id
                           ORDER BY COALESCE(finished_at, updated_at, started_at) DESC, job_id DESC
                       ) AS rn
                FROM update_jobs
                WHERE role = 'AGENT'
                  AND status IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            )
            WHERE rn = 1
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut out = HashMap::new();
        for row in rows {
            let job = row.into_model()?;
            out.entry(job.target_id.clone()).or_insert(job);
        }
        Ok(out)
    }

    pub async fn list_jobs_by_rollout(&self, rollout_id: &str) -> TaskFlowResult<Vec<UpdateJob>> {
        let rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs
            WHERE rollout_id = ?
            ORDER BY started_at ASC, job_id ASC
            "#,
        )
        .bind(rollout_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(UpdateJobRow::into_model).collect()
    }

    pub async fn list_update_jobs(&self, limit: i64) -> TaskFlowResult<Vec<UpdateJob>> {
        let rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs
            ORDER BY started_at DESC, job_id DESC
            LIMIT ?
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        rows.into_iter().map(UpdateJobRow::into_model).collect()
    }

    pub async fn backup_database_vacuum_into(
        &self,
        target_path: &std::path::Path,
    ) -> TaskFlowResult<String> {
        if let Some(parent) = target_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    TaskFlowError::Internal(format!("failed creating backup dir: {e}"))
                })?;
            }
        }
        if target_path.exists() {
            let _ = std::fs::remove_file(target_path);
        }
        let abs = if target_path.is_absolute() {
            target_path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?
                .join(target_path)
        };
        let path_str = abs.to_string_lossy().to_string();
        sqlx::query("VACUUM INTO ?")
            .bind(&path_str)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(path_str)
    }

    pub async fn reconcile_restarted_control_jobs(
        &self,
        current_version: &str,
        rolled_back_from: Option<&str>,
    ) -> TaskFlowResult<usize> {
        let current_norm = normalize_version_str(current_version);
        let rolled_from_norm = rolled_back_from.map(normalize_version_str);
        let rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs
            WHERE role = 'CONTROL'
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        let mut updated = 0;
        let now = now_utc_str();
        for row in rows {
            let job = row.into_model()?;
            let to_norm = normalize_version_str(&job.to_version);
            let from_norm = normalize_version_str(&job.from_version);
            let (new_status, detail): (UpdateJobStatus, Option<String>) = if to_norm == current_norm
            {
                (
                    UpdateJobStatus::Succeeded,
                    Some("control restarted and startup self-check passed".to_string()),
                )
            } else if rolled_from_norm == Some(to_norm)
                || (job.status == UpdateJobStatus::Restarting && from_norm == current_norm)
            {
                (
                    UpdateJobStatus::RolledBack,
                    Some(format!(
                        "control rolled back from {} to {}",
                        job.to_version, current_version
                    )),
                )
            } else {
                (
                    UpdateJobStatus::Failed,
                    Some(format!(
                        "control restarted on version {} before reaching target {}",
                        current_version, job.to_version
                    )),
                )
            };

            let res = sqlx::query(
                "UPDATE update_jobs SET status = ?, error_detail = COALESCE(?, error_detail), finished_at = ?, updated_at = ?, progress_pct = CASE WHEN ? = 'SUCCEEDED' THEN 100 ELSE progress_pct END WHERE job_id = ? AND finished_at IS NULL AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')",
            )
            .bind(new_status.as_str())
            .bind(detail.as_deref())
            .bind(&now)
            .bind(&now)
            .bind(new_status.as_str())
            .bind(&job.job_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
            if res.rows_affected() > 0 {
                updated += 1;
            }
        }

        // Clean up orphaned in-flight agent jobs from the previous Control process; RESTARTING
        // agents may still finish booting into `to_version` and settle via heartbeat reconciliation.
        let mut tx = self.begin_write().await?;
        let orphan_agent_rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs
            WHERE role = 'AGENT'
              AND status IN ('PENDING', 'DOWNLOADING', 'VERIFYING', 'STAGING', 'STAGED', 'DRAINING', 'APPLYING')
            "#,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;

        let mut affected_rollouts = HashSet::new();
        for row in orphan_agent_rows {
            let job = row.into_model()?;
            let res = sqlx::query(
                "UPDATE update_jobs SET status = 'FAILED', error_detail = COALESCE(error_detail, 'control restarted while agent upgrade was in progress; marked failed and restored node status'), finished_at = ?, updated_at = ? WHERE job_id = ? AND status NOT IN ('RESTARTING', 'SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')",
            )
            .bind(&now)
            .bind(&now)
            .bind(&job.job_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if res.rows_affected() == 0 {
                continue;
            }
            if let Some(rid) = job.rollout_id {
                affected_rollouts.insert(rid);
            }

            if let Some(restore) =
                should_restore_node_admin(job.status, job.restore_admin_status.as_deref())
            {
                sqlx::query(
                    "UPDATE worker_nodes SET admin_status = ? WHERE node_id = ? AND admin_status = 'DRAINING'",
                )
                .bind(restore.as_str())
                .bind(&job.target_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            updated += 1;
        }

        // Also settle any in-progress parent rollouts interrupted by Control restart.
        let orphan_rollouts: Vec<UpdateRolloutRow> = sqlx::query_as(
            r#"
            SELECT rollout_id, target_version, strategy, max_concurrency, status,
                   total_nodes, succeeded_nodes, failed_nodes, skipped_nodes, in_progress_nodes,
                   platform_summary_json, skipped_json, error_detail, created_at, updated_at, finished_at
            FROM update_rollouts
            WHERE status NOT IN ('SUCCEEDED', 'PARTIAL_FAILED', 'FAILED', 'CANCELLED')
            "#,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        for rrow in orphan_rollouts {
            let rollout = rrow.into_model()?;
            affected_rollouts.insert(rollout.rollout_id);
        }
        tx.commit().await.map_err(db_err)?;

        for rid in affected_rollouts {
            let _ = self.finalize_orphaned_rollout_after_sweep(&rid).await;
        }
        Ok(updated)
    }

    pub async fn reconcile_restarted_agent_job(
        &self,
        node_id: &str,
        reported_agent_version: &str,
    ) -> TaskFlowResult<bool> {
        let Some(job) = self
            .get_active_update_job(UpdateRole::Agent, node_id)
            .await?
        else {
            return Ok(false);
        };
        let grace = match job.status {
            UpdateJobStatus::Draining | UpdateJobStatus::Applying => 360,
            _ => 180,
        };
        self.reconcile_restarted_agent_job_with_grace(node_id, reported_agent_version, grace)
            .await
    }

    pub async fn reconcile_restarted_agent_job_with_grace(
        &self,
        node_id: &str,
        reported_agent_version: &str,
        rollback_grace_secs: i64,
    ) -> TaskFlowResult<bool> {
        let Some(job) = self
            .get_active_update_job(UpdateRole::Agent, node_id)
            .await?
        else {
            return Ok(false);
        };
        if !matches!(
            job.status,
            UpdateJobStatus::Applying | UpdateJobStatus::Restarting | UpdateJobStatus::Draining
        ) {
            return Ok(false);
        }

        let anchor_ts = job.updated_at.as_deref().unwrap_or(&job.started_at);
        let past_grace = DateTime::parse_from_rfc3339(anchor_ts)
            .map(|dt| (Utc::now() - dt.with_timezone(&Utc)).num_seconds() >= rollback_grace_secs)
            .unwrap_or(false);

        let reported_norm = normalize_version_str(reported_agent_version);
        let to_norm = normalize_version_str(&job.to_version);
        let from_norm = normalize_version_str(&job.from_version);

        let (new_status, detail): (UpdateJobStatus, Option<String>) = if to_norm == reported_norm {
            (UpdateJobStatus::Succeeded, None)
        } else if matches!(
            job.status,
            UpdateJobStatus::Draining | UpdateJobStatus::Applying
        ) {
            if !past_grace {
                return Ok(false);
            }
            (
                UpdateJobStatus::Failed,
                Some(format!(
                    "agent upgrade stayed in {:?} past grace window while node reported version {}; marked failed and restored node status",
                    job.status, reported_agent_version
                )),
            )
        } else if job.status == UpdateJobStatus::Restarting
            && (from_norm == reported_norm || job.from_version == "unknown")
        {
            if !past_grace {
                return Ok(false);
            }
            (
                UpdateJobStatus::RolledBack,
                Some(
                    "agent continued reporting previous version past restart window; marked rolled back"
                        .to_string(),
                ),
            )
        } else {
            return Ok(false);
        };

        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            "UPDATE update_jobs SET status = ?, error_detail = COALESCE(?, error_detail), finished_at = ?, updated_at = ?, progress_pct = CASE WHEN ? = 'SUCCEEDED' THEN 100 ELSE progress_pct END WHERE job_id = ? AND finished_at IS NULL AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')",
        )
        .bind(new_status.as_str())
        .bind(detail.as_deref())
        .bind(&now)
        .bind(&now)
        .bind(new_status.as_str())
        .bind(&job.job_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Ok(false);
        }

        if let Some(restore) =
            should_restore_node_admin(job.status, job.restore_admin_status.as_deref())
        {
            sqlx::query(
                "UPDATE worker_nodes SET admin_status = ? WHERE node_id = ? AND admin_status = 'DRAINING'",
            )
            .bind(restore.as_str())
            .bind(node_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;

        if let Some(ref rid) = job.rollout_id {
            let _ = self.refresh_rollout_counters(rid).await;
        }
        Ok(true)
    }

    pub async fn sweep_stale_update_jobs(
        &self,
        restart_timeout_secs: i64,
        stage_timeout_secs: i64,
        active_rollout_ids: &HashSet<String>,
    ) -> TaskFlowResult<usize> {
        let rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs
            WHERE role = 'AGENT'
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        let now_dt = Utc::now();
        let now_str = now_utc_str();
        let mut expired = 0usize;
        let mut affected_rollouts = HashSet::new();
        for row in rows {
            let job = row.into_model()?;
            if matches!(
                job.status,
                UpdateJobStatus::Pending | UpdateJobStatus::Staged
            ) && job
                .rollout_id
                .as_ref()
                .is_some_and(|rid| active_rollout_ids.contains(rid))
            {
                continue;
            }
            let anchor_ts = job.updated_at.as_deref().unwrap_or(&job.started_at);
            let limit = match job.status {
                UpdateJobStatus::Restarting
                | UpdateJobStatus::Draining
                | UpdateJobStatus::Applying => restart_timeout_secs,
                _ => stage_timeout_secs,
            };
            let is_stale = DateTime::parse_from_rfc3339(anchor_ts)
                .map(|dt| (now_dt - dt.with_timezone(&Utc)).num_seconds() >= limit)
                .unwrap_or(false);
            if !is_stale {
                continue;
            }
            let detail = format!(
                "update job timed out in {} phase after {}s without completion",
                job.status.as_str(),
                limit
            );
            let mut tx = self.begin_write().await?;
            let res = sqlx::query(
                "UPDATE update_jobs SET status = 'FAILED', error_detail = COALESCE(error_detail, ?), finished_at = ?, updated_at = ? WHERE job_id = ? AND status = ? AND COALESCE(updated_at, started_at) = ? AND finished_at IS NULL AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')",
            )
            .bind(&detail)
            .bind(&now_str)
            .bind(&now_str)
            .bind(&job.job_id)
            .bind(job.status.as_str())
            .bind(anchor_ts)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if res.rows_affected() > 0 {
                if let Some(restore) =
                    should_restore_node_admin(job.status, job.restore_admin_status.as_deref())
                {
                    sqlx::query(
                        "UPDATE worker_nodes SET admin_status = ? WHERE node_id = ? AND admin_status = 'DRAINING'",
                    )
                    .bind(restore.as_str())
                    .bind(&job.target_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
                tx.commit().await.map_err(db_err)?;
                expired += 1;
                if let Some(rid) = job.rollout_id {
                    affected_rollouts.insert(rid);
                }
            }
        }

        // Also settle any orphaned non-terminal rollouts not tracked in-memory whose jobs all terminated.
        let orphan_rollout_rows: Vec<(String,)> = sqlx::query_as(
            "SELECT rollout_id FROM update_rollouts WHERE status NOT IN ('SUCCEEDED', 'PARTIAL_FAILED', 'FAILED', 'CANCELLED')",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        for (rid,) in orphan_rollout_rows {
            if !active_rollout_ids.contains(&rid) {
                affected_rollouts.insert(rid);
            }
        }

        for rid in affected_rollouts {
            let _ = self.finalize_orphaned_rollout_after_sweep(&rid).await;
        }
        Ok(expired)
    }

    pub async fn cancel_update_job(
        &self,
        job_id: &str,
        reason: &str,
    ) -> TaskFlowResult<(UpdateJob, Option<String>)> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let row: Option<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at, rollout_id, progress_pct, downloaded_bytes,
                   total_bytes, updated_at, job_mode, artifact_source
            FROM update_jobs WHERE job_id = ?
            "#,
        )
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let existing = row
            .ok_or_else(|| TaskFlowError::NotFound(format!("update job {job_id} not found")))?
            .into_model()?;
        if existing.status.is_terminal() {
            return Err(TaskFlowError::Conflict(format!(
                "update job {job_id} is already in terminal status {:?}",
                existing.status
            )));
        }
        if existing.role == UpdateRole::Control && existing.status == UpdateJobStatus::Restarting {
            return Err(TaskFlowError::Conflict(format!(
                "control update job {job_id} is already restarting and cannot be cancelled"
            )));
        }
        let res = sqlx::query(
            "UPDATE update_jobs SET status = 'CANCELLED', error_detail = ?, finished_at = ?, updated_at = ? WHERE job_id = ? AND finished_at IS NULL AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')",
        )
        .bind(reason)
        .bind(&now)
        .bind(&now)
        .bind(job_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::Conflict(format!(
                "update job {job_id} completed concurrently before cancellation"
            )));
        }
        let mut restored = None;
        if existing.role == UpdateRole::Agent
            && let Some(restore) =
                should_restore_node_admin(existing.status, existing.restore_admin_status.as_deref())
        {
            let node_res = sqlx::query(
                "UPDATE worker_nodes SET admin_status = ? WHERE node_id = ? AND admin_status = 'DRAINING'",
            )
            .bind(restore.as_str())
            .bind(&existing.target_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if node_res.rows_affected() > 0 {
                restored = Some(restore.as_str().to_string());
            }
        }
        tx.commit().await.map_err(db_err)?;
        if let Some(ref rid) = existing.rollout_id {
            let _ = self.refresh_rollout_counters(rid).await;
        }
        let updated = self.get_update_job(job_id).await?;
        Ok((updated, restored))
    }

    pub async fn create_update_rollout(
        &self,
        rollout: &UpdateRollout,
    ) -> TaskFlowResult<UpdateRollout> {
        let platform_summary_json = serde_json::to_string(&rollout.platform_summary)
            .map_err(|e| TaskFlowError::Internal(format!("serialize platform summary: {e}")))?;
        let skipped_json = serde_json::to_string(&rollout.skipped)
            .map_err(|e| TaskFlowError::Internal(format!("serialize skipped nodes: {e}")))?;
        let res = sqlx::query(
            r#"
            INSERT INTO update_rollouts (
                rollout_id, target_version, strategy, max_concurrency, status,
                total_nodes, succeeded_nodes, failed_nodes, skipped_nodes, in_progress_nodes,
                platform_summary_json, skipped_json, error_detail, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&rollout.rollout_id)
        .bind(&rollout.target_version)
        .bind(rollout.strategy.as_str())
        .bind(i64::from(rollout.max_concurrency))
        .bind(rollout.status.as_str())
        .bind(i64::from(rollout.total_nodes))
        .bind(i64::from(rollout.succeeded_nodes))
        .bind(i64::from(rollout.failed_nodes))
        .bind(i64::from(rollout.skipped_nodes))
        .bind(i64::from(rollout.in_progress_nodes))
        .bind(&platform_summary_json)
        .bind(&skipped_json)
        .bind(&rollout.error_detail)
        .bind(&rollout.created_at)
        .bind(&rollout.updated_at)
        .bind(&rollout.finished_at)
        .execute(&self.pool)
        .await;

        if let Err(err) = res {
            if let sqlx::Error::Database(ref db_e) = err
                && (db_e.is_unique_violation()
                    || db_e.message().contains("UNIQUE constraint failed"))
            {
                return Err(TaskFlowError::Conflict(
                    "another batch update rollout is already active".to_string(),
                ));
            }
            return Err(db_err(err));
        }
        self.get_update_rollout(&rollout.rollout_id).await
    }

    pub async fn sync_rollout_plan_after_creation(
        &self,
        rollout_id: &str,
        total_nodes: u32,
        skipped: &[SkippedNodeUpdate],
        platform_summary: &BTreeMap<String, u32>,
    ) -> TaskFlowResult<UpdateRollout> {
        let now = now_utc_str();
        let skipped_json = serde_json::to_string(skipped)
            .map_err(|e| TaskFlowError::Internal(format!("serialize skipped nodes: {e}")))?;
        let platform_summary_json = serde_json::to_string(platform_summary)
            .map_err(|e| TaskFlowError::Internal(format!("serialize platform summary: {e}")))?;
        sqlx::query(
            r#"
            UPDATE update_rollouts
            SET total_nodes = ?,
                skipped_nodes = ?,
                skipped_json = ?,
                platform_summary_json = ?,
                updated_at = ?
            WHERE rollout_id = ?
              AND status NOT IN ('SUCCEEDED', 'PARTIAL_FAILED', 'FAILED', 'CANCELLED')
            "#,
        )
        .bind(i64::from(total_nodes))
        .bind(i64::try_from(skipped.len()).unwrap_or(i64::MAX))
        .bind(&skipped_json)
        .bind(&platform_summary_json)
        .bind(&now)
        .bind(rollout_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        self.refresh_rollout_counters(rollout_id).await
    }

    /// Atomically updates a non-terminal rollout; returns `Ok(None)` when the rollout has already
    /// reached a terminal state so delayed background phases cannot resurrect cancelled rollouts.
    pub async fn update_update_rollout_checked(
        &self,
        rollout_id: &str,
        status: UpdateRolloutStatus,
        error_detail: Option<&str>,
    ) -> TaskFlowResult<Option<UpdateRollout>> {
        let now = now_utc_str();
        let finished_at = status.is_terminal().then_some(now.clone());
        let res = sqlx::query(
            r#"
            UPDATE update_rollouts
            SET status = ?,
                error_detail = COALESCE(?, error_detail),
                updated_at = ?,
                finished_at = COALESCE(?, finished_at)
            WHERE rollout_id = ?
              AND finished_at IS NULL
              AND status NOT IN ('SUCCEEDED', 'PARTIAL_FAILED', 'FAILED', 'CANCELLED')
            "#,
        )
        .bind(status.as_str())
        .bind(error_detail)
        .bind(&now)
        .bind(finished_at.as_deref())
        .bind(rollout_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Ok(None);
        }
        Ok(Some(self.refresh_rollout_counters(rollout_id).await?))
    }

    pub async fn update_update_rollout(
        &self,
        rollout_id: &str,
        status: UpdateRolloutStatus,
        error_detail: Option<&str>,
    ) -> TaskFlowResult<UpdateRollout> {
        match self
            .update_update_rollout_checked(rollout_id, status, error_detail)
            .await?
        {
            Some(updated) => Ok(updated),
            None => self.get_update_rollout(rollout_id).await,
        }
    }

    pub async fn get_update_rollout(&self, rollout_id: &str) -> TaskFlowResult<UpdateRollout> {
        let row: Option<UpdateRolloutRow> = sqlx::query_as(
            r#"
            SELECT rollout_id, target_version, strategy, max_concurrency, status,
                   total_nodes, succeeded_nodes, failed_nodes, skipped_nodes, in_progress_nodes,
                   platform_summary_json, skipped_json, error_detail, created_at, updated_at, finished_at
            FROM update_rollouts
            WHERE rollout_id = ?
            "#,
        )
        .bind(rollout_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("update rollout {rollout_id} not found"))
        })?
        .into_model()
    }

    pub async fn get_active_update_rollout(&self) -> TaskFlowResult<Option<UpdateRollout>> {
        let row: Option<UpdateRolloutRow> = sqlx::query_as(
            r#"
            SELECT rollout_id, target_version, strategy, max_concurrency, status,
                   total_nodes, succeeded_nodes, failed_nodes, skipped_nodes, in_progress_nodes,
                   platform_summary_json, skipped_json, error_detail, created_at, updated_at, finished_at
            FROM update_rollouts
            WHERE status NOT IN ('SUCCEEDED', 'PARTIAL_FAILED', 'FAILED', 'CANCELLED')
            ORDER BY created_at DESC, rollout_id DESC
            LIMIT 1
            "#,
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        match row {
            Some(r) => Ok(Some(r.into_model()?)),
            None => Ok(None),
        }
    }

    pub async fn list_update_rollouts(&self, limit: i64) -> TaskFlowResult<Vec<UpdateRollout>> {
        let rows: Vec<UpdateRolloutRow> = sqlx::query_as(
            r#"
            SELECT rollout_id, target_version, strategy, max_concurrency, status,
                   total_nodes, succeeded_nodes, failed_nodes, skipped_nodes, in_progress_nodes,
                   platform_summary_json, skipped_json, error_detail, created_at, updated_at, finished_at
            FROM update_rollouts
            ORDER BY created_at DESC, rollout_id DESC
            LIMIT ?
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(UpdateRolloutRow::into_model).collect()
    }

    pub async fn refresh_rollout_counters(
        &self,
        rollout_id: &str,
    ) -> TaskFlowResult<UpdateRollout> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let (succeeded, failed, in_progress): (i64, i64, i64) = sqlx::query_as(
            r#"
            SELECT
                COALESCE(SUM(CASE WHEN status = 'SUCCEEDED' THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN status IN ('FAILED', 'ROLLED_BACK') THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED') THEN 1 ELSE 0 END), 0)
            FROM update_jobs
            WHERE rollout_id = ?
            "#,
        )
        .bind(rollout_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query(
            r#"
            UPDATE update_rollouts
            SET succeeded_nodes = ?,
                failed_nodes = ?,
                in_progress_nodes = ?,
                updated_at = ?
            WHERE rollout_id = ?
            "#,
        )
        .bind(succeeded)
        .bind(failed)
        .bind(in_progress)
        .bind(&now)
        .bind(rollout_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        self.get_update_rollout(rollout_id).await
    }

    async fn finalize_orphaned_rollout_after_sweep(&self, rollout_id: &str) -> TaskFlowResult<()> {
        let updated = self.refresh_rollout_counters(rollout_id).await?;
        if !updated.status.is_terminal() && updated.in_progress_nodes == 0 {
            let jobs = self.list_jobs_by_rollout(rollout_id).await?;
            let cancelled = jobs
                .iter()
                .filter(|j| j.status == UpdateJobStatus::Cancelled)
                .count();
            let final_status =
                if updated.succeeded_nodes > 0 && (updated.failed_nodes > 0 || cancelled > 0) {
                    UpdateRolloutStatus::PartialFailed
                } else if updated.succeeded_nodes > 0 {
                    UpdateRolloutStatus::Succeeded
                } else if updated.failed_nodes > 0 {
                    UpdateRolloutStatus::Failed
                } else {
                    UpdateRolloutStatus::Cancelled
                };
            let _ = self
                .update_update_rollout_checked(
                    rollout_id,
                    final_status,
                    Some("rollout settled after job sweep or control restart"),
                )
                .await?;
        }
        Ok(())
    }

    pub async fn update_workspace_harvest_audit(
        &self,
        workspace_id: &str,
        report: Option<&WorkspaceHarvestAuditReport>,
    ) -> TaskFlowResult<()> {
        let (json_val, audited_at) = match report {
            Some(rep) => {
                let raw = serde_json::to_string(rep).map_err(|e| {
                    TaskFlowError::Internal(format!("serialize harvest audit: {e}"))
                })?;
                (Some(raw), Some(rep.audited_at.clone()))
            }
            None => (None, None),
        };
        let mut tx = self.begin_write().await?;
        sqlx::query(
            r#"
            UPDATE workspaces
            SET last_harvest_audit_json = ?,
                last_harvest_audited_at = ?
            WHERE workspace_id = ?
            "#,
        )
        .bind(&json_val)
        .bind(&audited_at)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn list_workspace_queued_turns(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<WorkspaceQueuedTurn>> {
        let rows: Vec<WorkspaceQueuedTurnRow> = sqlx::query_as(
            r#"
            SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                   prompt, model, thought_level, target_node_id, attachments_json,
                   idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            FROM workspace_queued_turns
            WHERE workspace_id = ?
            ORDER BY urgent DESC, sort_order ASC, created_at ASC, queue_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(WorkspaceQueuedTurnRow::into_model)
            .collect()
    }

    pub async fn enqueue_workspace_queued_turn(
        &self,
        workspace_id: &str,
        input: EnqueueWorkspaceQueuedTurnInput,
    ) -> TaskFlowResult<(WorkspaceQueuedTurn, bool)> {
        let prompt_trimmed = input.prompt.trim().to_string();
        if prompt_trimmed.is_empty() && input.attachments.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "queued turn prompt or attachments cannot both be empty".into(),
            ));
        }
        if prompt_trimmed.len() > MAX_QUEUED_TURN_PROMPT_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "queued turn prompt exceeds {MAX_QUEUED_TURN_PROMPT_BYTES} byte limit"
            )));
        }
        validate_turn_attachments(&input.attachments)?;
        let clean_key = sanitize_session_key(&input.session_key);
        let clean_profile = if input.agent_profile.trim().is_empty() {
            let ws_default_profile: Option<Option<String>> = sqlx::query_scalar(
                "SELECT default_acp_profile FROM workspaces WHERE workspace_id = ? LIMIT 1",
            )
            .bind(workspace_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
            ws_default_profile
                .flatten()
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("agy")
                .to_string()
        } else {
            input.agent_profile.trim().to_string()
        };
        let clean_idem = input
            .idempotency_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let Some(ref idem) = clean_idem
            && idem.len() > MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "queued turn idempotency_key exceeds {MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES} byte limit"
            )));
        }
        let clean_model = input
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let clean_tl = input
            .thought_level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let clean_target = input
            .target_node_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let attachments_json = serde_json::to_string(&input.attachments).map_err(|e| {
            TaskFlowError::Internal(format!("serialize queued_turn attachments failed: {e}"))
        })?;

        let mut tx = self.begin_write().await?;
        let ws = Self::get_workspace_tx(&mut tx, workspace_id).await?;
        if matches!(
            ws.status,
            WorkspaceStatus::Migrating | WorkspaceStatus::Completed
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is in {:?} status and cannot accept queued turns",
                ws.status
            )));
        }

        if let Some(ref idem) = clean_idem {
            let existing: Option<WorkspaceQueuedTurnRow> = sqlx::query_as(
                r#"
                SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                       prompt, model, thought_level, target_node_id, attachments_json,
                       idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
                FROM workspace_queued_turns
                WHERE workspace_id = ? AND idempotency_key = ?
                LIMIT 1
                "#,
            )
            .bind(workspace_id)
            .bind(idem)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if let Some(row) = existing {
                let model = row.into_model()?;
                tx.commit().await.map_err(db_err)?;
                return Ok((model, false));
            }
        }

        let (count,): (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM workspace_queued_turns WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        if count as usize >= MAX_QUEUED_TURNS_PER_WORKSPACE {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} queued turns limit ({MAX_QUEUED_TURNS_PER_WORKSPACE}) reached"
            )));
        }

        let sort_order: i64 = if input.urgent {
            let (min_order,): (i64,) = sqlx::query_as(
                "SELECT COALESCE(MIN(sort_order), 0) FROM workspace_queued_turns WHERE workspace_id = ?",
            )
            .bind(workspace_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
            min_order.saturating_sub(10)
        } else {
            let (max_order,): (i64,) = sqlx::query_as(
                "SELECT COALESCE(MAX(sort_order), 0) FROM workspace_queued_turns WHERE workspace_id = ?",
            )
            .bind(workspace_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
            max_order.saturating_add(10)
        };

        let queue_id = format!(
            "QTN-{}",
            Uuid::new_v4().simple().to_string()[..12].to_uppercase()
        );
        let now = now_utc_ms_str();
        sqlx::query(
            r#"
            INSERT INTO workspace_queued_turns (
                queue_id, workspace_id, session_key, agent_profile, permission_mode,
                prompt, model, thought_level, target_node_id, attachments_json,
                idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'QUEUED', NULL, ?, ?)
            "#,
        )
        .bind(&queue_id)
        .bind(workspace_id)
        .bind(&clean_key)
        .bind(&clean_profile)
        .bind(input.permission_mode.as_str())
        .bind(&prompt_trimmed)
        .bind(&clean_model)
        .bind(&clean_tl)
        .bind(&clean_target)
        .bind(&attachments_json)
        .bind(&clean_idem)
        .bind(if input.urgent { 1_i64 } else { 0_i64 })
        .bind(sort_order)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let inserted = WorkspaceQueuedTurn {
            queue_id,
            workspace_id: workspace_id.to_string(),
            session_key: clean_key,
            agent_profile: clean_profile,
            permission_mode: input.permission_mode,
            prompt: prompt_trimmed,
            model: clean_model,
            thought_level: clean_tl,
            target_node_id: clean_target,
            attachments: input.attachments,
            idempotency_key: clean_idem,
            urgent: input.urgent,
            sort_order,
            status: WorkspaceQueuedTurnStatus::Queued,
            last_error: None,
            created_at: now.clone(),
            updated_at: now,
        };
        tx.commit().await.map_err(db_err)?;
        Ok((inserted, true))
    }

    pub async fn delete_workspace_queued_turn(
        &self,
        workspace_id: &str,
        queue_id: &str,
    ) -> TaskFlowResult<WorkspaceQueuedTurn> {
        let mut tx = self.begin_write().await?;
        let row: Option<WorkspaceQueuedTurnRow> = sqlx::query_as(
            r#"
            SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                   prompt, model, thought_level, target_node_id, attachments_json,
                   idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            FROM workspace_queued_turns
            WHERE workspace_id = ? AND queue_id = ?
            "#,
        )
        .bind(workspace_id)
        .bind(queue_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let item = row
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!(
                    "queued turn {queue_id} not found in workspace {workspace_id}"
                ))
            })?
            .into_model()?;
        if item.status == WorkspaceQueuedTurnStatus::Dispatching {
            return Err(TaskFlowError::Conflict(format!(
                "queued turn {queue_id} is currently DISPATCHING and cannot be withdrawn"
            )));
        }
        let res = sqlx::query(
            "DELETE FROM workspace_queued_turns WHERE workspace_id = ? AND queue_id = ? AND status IN ('QUEUED', 'FAILED')",
        )
        .bind(workspace_id)
        .bind(queue_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::Conflict(format!(
                "queued turn {queue_id} cannot be withdrawn in current status"
            )));
        }
        tx.commit().await.map_err(db_err)?;
        Ok(item)
    }

    pub async fn promote_workspace_queued_turn(
        &self,
        workspace_id: &str,
        queue_id: &str,
    ) -> TaskFlowResult<WorkspaceQueuedTurn> {
        let mut tx = self.begin_write().await?;
        let ws = Self::get_workspace_tx(&mut tx, workspace_id).await?;
        if ws.status == WorkspaceStatus::Completed {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is COMPLETED and cannot promote queued turns"
            )));
        }
        let row: Option<WorkspaceQueuedTurnRow> = sqlx::query_as(
            r#"
            SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                   prompt, model, thought_level, target_node_id, attachments_json,
                   idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            FROM workspace_queued_turns
            WHERE workspace_id = ? AND queue_id = ?
            "#,
        )
        .bind(workspace_id)
        .bind(queue_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let existing = row
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!(
                    "queued turn {queue_id} not found in workspace {workspace_id}"
                ))
            })?
            .into_model()?;
        if existing.status == WorkspaceQueuedTurnStatus::Dispatching {
            return Err(TaskFlowError::Conflict(format!(
                "queued turn {queue_id} is already DISPATCHING"
            )));
        }
        let (min_order,): (i64,) = sqlx::query_as(
            "SELECT COALESCE(MIN(sort_order), 0) FROM workspace_queued_turns WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let new_sort = min_order.saturating_sub(10);
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_queued_turns
            SET status = 'QUEUED',
                urgent = 1,
                sort_order = ?,
                last_error = NULL,
                updated_at = ?
            WHERE workspace_id = ? AND queue_id = ? AND status IN ('QUEUED', 'FAILED')
            "#,
        )
        .bind(new_sort)
        .bind(&now)
        .bind(workspace_id)
        .bind(queue_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::Conflict(format!(
                "queued turn {queue_id} cannot be promoted in current status"
            )));
        }

        let updated: WorkspaceQueuedTurnRow = sqlx::query_as(
            r#"
            SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                   prompt, model, thought_level, target_node_id, attachments_json,
                   idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            FROM workspace_queued_turns
            WHERE workspace_id = ? AND queue_id = ?
            "#,
        )
        .bind(workspace_id)
        .bind(queue_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        updated.into_model()
    }

    async fn has_dispatching_queued_turn_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<bool> {
        let already_dispatching: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status = 'DISPATCHING' LIMIT 1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(already_dispatching.is_some())
    }

    async fn claim_queued_turn_row_tx(
        mut tx: sqlx::Transaction<'_, sqlx::Sqlite>,
        row: WorkspaceQueuedTurnRow,
    ) -> TaskFlowResult<Option<WorkspaceQueuedTurn>> {
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE workspace_queued_turns SET status = 'DISPATCHING', updated_at = ? WHERE queue_id = ? AND status = 'QUEUED'",
        )
        .bind(&now)
        .bind(&row.queue_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Ok(None);
        }
        let mut model = row.into_model()?;
        model.status = WorkspaceQueuedTurnStatus::Dispatching;
        model.updated_at = now;
        tx.commit().await.map_err(db_err)?;
        Ok(Some(model))
    }

    pub async fn claim_next_workspace_queued_turn(
        &self,
        workspace_id: &str,
        urgent_only: bool,
    ) -> TaskFlowResult<Option<WorkspaceQueuedTurn>> {
        let mut tx = self.begin_write().await?;
        if Self::has_dispatching_queued_turn_tx(&mut tx, workspace_id).await? {
            return Ok(None);
        }
        let sql = if urgent_only {
            r#"
            SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                   prompt, model, thought_level, target_node_id, attachments_json,
                   idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            FROM workspace_queued_turns
            WHERE workspace_id = ? AND status = 'QUEUED' AND urgent != 0
            ORDER BY urgent DESC, sort_order ASC, created_at ASC, queue_id ASC
            LIMIT 1
            "#
        } else {
            r#"
            SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                   prompt, model, thought_level, target_node_id, attachments_json,
                   idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            FROM workspace_queued_turns
            WHERE workspace_id = ? AND status = 'QUEUED'
            ORDER BY urgent DESC, sort_order ASC, created_at ASC, queue_id ASC
            LIMIT 1
            "#
        };
        let row: Option<WorkspaceQueuedTurnRow> = sqlx::query_as(sql)
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        Self::claim_queued_turn_row_tx(tx, row).await
    }

    /// Atomically claims a specific `QUEUED` turn for dispatch as `DISPATCHING`, returning `None`
    /// if another turn in the workspace is already `DISPATCHING` or the entry is not `QUEUED`.
    pub async fn claim_workspace_queued_turn_by_id(
        &self,
        workspace_id: &str,
        queue_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceQueuedTurn>> {
        let mut tx = self.begin_write().await?;
        if Self::has_dispatching_queued_turn_tx(&mut tx, workspace_id).await? {
            return Ok(None);
        }
        let row: Option<WorkspaceQueuedTurnRow> = sqlx::query_as(
            r#"
            SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                   prompt, model, thought_level, target_node_id, attachments_json,
                   idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            FROM workspace_queued_turns
            WHERE workspace_id = ? AND queue_id = ? AND status = 'QUEUED'
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .bind(queue_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        Self::claim_queued_turn_row_tx(tx, row).await
    }

    pub async fn complete_workspace_queued_turn(&self, queue_id: &str) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            "DELETE FROM workspace_queued_turns WHERE queue_id = ? AND status = 'DISPATCHING'",
        )
        .bind(queue_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn fail_workspace_queued_turn(
        &self,
        queue_id: &str,
        last_error: &str,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_str();
        let clean_err = last_error.trim().chars().take(500).collect::<String>();
        let err_opt = (!clean_err.is_empty()).then_some(clean_err);
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE workspace_queued_turns
            SET status = 'FAILED',
                last_error = COALESCE(?, last_error),
                updated_at = ?
            WHERE queue_id = ? AND status = 'DISPATCHING'
            "#,
        )
        .bind(&err_opt)
        .bind(&now)
        .bind(queue_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn release_workspace_queued_turn(
        &self,
        queue_id: &str,
        last_error: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_str();
        let clean_err = last_error
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(500).collect::<String>());
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE workspace_queued_turns
            SET status = 'QUEUED',
                last_error = COALESCE(?, last_error),
                updated_at = ?
            WHERE queue_id = ? AND status = 'DISPATCHING'
            "#,
        )
        .bind(&clean_err)
        .bind(&now)
        .bind(queue_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn has_dispatching_workspace_queued_turn(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<bool> {
        let row: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status = 'DISPATCHING' LIMIT 1",
        )
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.is_some())
    }

    pub async fn has_workspace_queued_turns(
        &self,
        workspace_id: &str,
        urgent_only: bool,
        include_dispatching: bool,
    ) -> TaskFlowResult<bool> {
        let sql = match (urgent_only, include_dispatching) {
            (true, true) => {
                "SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status IN ('QUEUED', 'DISPATCHING') AND urgent != 0 LIMIT 1"
            }
            (true, false) => {
                "SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status = 'QUEUED' AND urgent != 0 LIMIT 1"
            }
            (false, true) => {
                "SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status IN ('QUEUED', 'DISPATCHING') LIMIT 1"
            }
            (false, false) => {
                "SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status = 'QUEUED' LIMIT 1"
            }
        };
        let row: Option<(i64,)> = sqlx::query_as(sql)
            .bind(workspace_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(row.is_some())
    }

    pub async fn peek_next_workspace_queued_turn(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceQueuedTurn>> {
        let row: Option<WorkspaceQueuedTurnRow> = sqlx::query_as(
            r#"
            SELECT queue_id, workspace_id, session_key, agent_profile, permission_mode,
                   prompt, model, thought_level, target_node_id, attachments_json,
                   idempotency_key, urgent, sort_order, status, last_error, created_at, updated_at
            FROM workspace_queued_turns
            WHERE workspace_id = ? AND status = 'QUEUED'
            ORDER BY urgent DESC, sort_order ASC, created_at ASC, queue_id ASC
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.map(WorkspaceQueuedTurnRow::into_model).transpose()
    }
}

fn validate_safe_rel_path(path: &str, field_name: &str) -> TaskFlowResult<()> {
    if path.chars().count() > 256 || path.chars().any(|c| c.is_control()) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid characters or excessive length in {field_name}"
        )));
    }
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "empty path in {field_name}"
        )));
    }
    let normalized = trimmed.replace('\\', "/");
    if normalized.starts_with('/') || normalized.chars().nth(1) == Some(':') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "unsafe relative path '{path}' in {field_name}"
        )));
    }
    for seg in normalized.split('/') {
        if seg.is_empty()
            || seg != seg.trim()
            || seg == "."
            || seg == ".."
            || seg.eq_ignore_ascii_case(".git")
            || seg.eq_ignore_ascii_case(".taskflow")
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "forbidden path segment '{seg}' in {field_name}"
            )));
        }
    }
    Ok(())
}

fn validate_manifest_string(val: &str, field_name: &str) -> TaskFlowResult<()> {
    if val.chars().count() > 256 || val.chars().any(|c| c.is_control()) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid characters or excessive length in {field_name}"
        )));
    }
    Ok(())
}

fn validate_manifest_notes(notes: &[String], field_name: &str) -> TaskFlowResult<()> {
    const MAX_NOTES: usize = 5;
    const MAX_NOTE_CHARS: usize = 120;
    if notes.len() > MAX_NOTES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_name} exceeds {MAX_NOTES} entries"
        )));
    }
    let mut seen = std::collections::HashSet::new();
    for note in notes {
        if note.chars().count() > MAX_NOTE_CHARS || note.chars().any(|c| c.is_control()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "{field_name} entry contains control characters or exceeds {MAX_NOTE_CHARS} characters"
            )));
        }
        let trimmed = note.trim();
        if trimmed.is_empty() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "{field_name} entry cannot be empty"
            )));
        }
        if !seen.insert(trimmed.to_ascii_lowercase()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "duplicate note in {field_name}"
            )));
        }
    }
    Ok(())
}

fn validate_safe_rel_path_or_dir(path: &str, field_name: &str) -> TaskFlowResult<()> {
    if path.chars().count() > 256 || path.chars().any(|c| c.is_control()) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid characters or excessive length in {field_name}"
        )));
    }
    let stripped = path.trim().trim_end_matches(['/', '\\']);
    if stripped != stripped.trim() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid whitespace before directory separator in {field_name}"
        )));
    }
    validate_safe_rel_path(stripped, field_name)
}

pub fn validate_context_manifest(manifest: &WorkspaceContextManifest) -> TaskFlowResult<()> {
    const MAX_FILES_PER_TIER: usize = 32;
    const MAX_ARCHIVE_OR_LOCKED: usize = 64;
    const MAX_FEATURE_ENTRIES: usize = 64;
    const MAX_FEATURE_ITEMS: usize = 16;
    const MAX_FEATURE_KEYWORDS: usize = 24;

    let tw = manifest.tier_weights;
    if !(80..=100).contains(&tw.t0) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "context_manifest.tier_weights.t0 ({}) must be in 80..=100",
            tw.t0
        )));
    }
    if !(tw.t0 > tw.t1 && tw.t1 > tw.t2 && tw.t2 > tw.t3) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "context_manifest.tier_weights must satisfy t0 ({}) > t1 ({}) > t2 ({}) > t3 ({})",
            tw.t0, tw.t1, tw.t2, tw.t3
        )));
    }

    if manifest.tier0_charter_files.len() > MAX_FILES_PER_TIER {
        return Err(TaskFlowError::InvalidRequest(format!(
            "context_manifest.tier0_charter_files exceeds {MAX_FILES_PER_TIER} entries"
        )));
    }
    if manifest.tier2_index_files.len() > MAX_FILES_PER_TIER {
        return Err(TaskFlowError::InvalidRequest(format!(
            "context_manifest.tier2_index_files exceeds {MAX_FILES_PER_TIER} entries"
        )));
    }
    if manifest.tier3_archive_files.len() > MAX_ARCHIVE_OR_LOCKED {
        return Err(TaskFlowError::InvalidRequest(format!(
            "context_manifest.tier3_archive_files exceeds {MAX_ARCHIVE_OR_LOCKED} entries"
        )));
    }
    if manifest.locked_paths.len() > MAX_ARCHIVE_OR_LOCKED {
        return Err(TaskFlowError::InvalidRequest(format!(
            "context_manifest.locked_paths exceeds {MAX_ARCHIVE_OR_LOCKED} entries"
        )));
    }
    if manifest.feature_context_map.len() > MAX_FEATURE_ENTRIES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "context_manifest.feature_context_map exceeds {MAX_FEATURE_ENTRIES} entries"
        )));
    }
    for p in &manifest.tier0_charter_files {
        validate_safe_rel_path(p, "context_manifest.tier0_charter_files")?;
    }
    for p in &manifest.tier2_index_files {
        validate_safe_rel_path(p, "context_manifest.tier2_index_files")?;
    }
    let mut seen_t3 = std::collections::HashSet::new();
    for p in &manifest.tier3_archive_files {
        validate_safe_rel_path_or_dir(p, "context_manifest.tier3_archive_files")?;
        let norm = p
            .trim()
            .replace('\\', "/")
            .trim_end_matches('/')
            .trim()
            .to_ascii_lowercase();
        if !seen_t3.insert(norm) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "context_manifest.tier3_archive_files duplicate path '{}'",
                p.trim()
            )));
        }
    }
    let mut seen_locked = std::collections::HashSet::new();
    for p in &manifest.locked_paths {
        validate_safe_rel_path_or_dir(p, "context_manifest.locked_paths")?;
        let norm = p
            .trim()
            .replace('\\', "/")
            .trim_end_matches('/')
            .trim()
            .to_ascii_lowercase();
        if !seen_locked.insert(norm) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "context_manifest.locked_paths duplicate path '{}'",
                p.trim()
            )));
        }
    }
    validate_manifest_notes(&manifest.charter_notes, "context_manifest.charter_notes")?;
    validate_manifest_notes(
        &manifest.pinned_t2_notes,
        "context_manifest.pinned_t2_notes",
    )?;
    if let Some(ref at) = manifest.last_refreshed_at {
        let trimmed = at.trim();
        if trimmed.is_empty()
            || at.chars().count() > 64
            || at.chars().any(|c| c.is_control())
            || chrono::DateTime::parse_from_rfc3339(trimmed).is_err()
        {
            return Err(TaskFlowError::InvalidRequest(
                "context_manifest.last_refreshed_at must be valid RFC3339 timestamp".into(),
            ));
        }
    }
    if let Some(ref mode) = manifest.last_refresh_mode {
        let trimmed = mode.trim();
        if mode.chars().count() > 32
            || mode.chars().any(|c| c.is_control())
            || !(trimmed.eq_ignore_ascii_case("RULE")
                || trimmed.eq_ignore_ascii_case("ACP")
                || trimmed.eq_ignore_ascii_case("ACP_AUDIT")
                || trimmed.eq_ignore_ascii_case("LLM")
                || trimmed.eq_ignore_ascii_case("MANUAL")
                || trimmed.eq_ignore_ascii_case("AUTO")
                || trimmed.eq_ignore_ascii_case("REANCHOR_ONLY"))
        {
            return Err(TaskFlowError::InvalidRequest(
                "context_manifest.last_refresh_mode must be RULE, ACP, ACP_AUDIT, LLM, MANUAL, AUTO, or REANCHOR_ONLY"
                    .into(),
            ));
        }
    }
    if let Some(ref at) = manifest.last_auto_calibrated_at {
        let trimmed = at.trim();
        if trimmed.is_empty()
            || at.chars().count() > 64
            || at.chars().any(|c| c.is_control())
            || chrono::DateTime::parse_from_rfc3339(trimmed).is_err()
        {
            return Err(TaskFlowError::InvalidRequest(
                "context_manifest.last_auto_calibrated_at must be valid RFC3339 timestamp".into(),
            ));
        }
    }
    if manifest.drift_hints.len() > 8 {
        return Err(TaskFlowError::InvalidRequest(
            "context_manifest.drift_hints exceeds 8 entries".into(),
        ));
    }
    for hint in &manifest.drift_hints {
        let trimmed = hint.trim();
        if trimmed.is_empty() || hint.chars().count() > 160 || hint.chars().any(|c| c.is_control())
        {
            return Err(TaskFlowError::InvalidRequest(
                "context_manifest.drift_hints entry must be non-empty, <= 160 chars, without control chars"
                    .into(),
            ));
        }
    }
    const MAX_PENDING_PROPOSALS: usize = 6;
    let mut seen_feature_keys = HashSet::new();
    for entry in &manifest.feature_context_map {
        validate_feature_context_entry(
            entry,
            &mut seen_feature_keys,
            MAX_FEATURE_ITEMS,
            MAX_FEATURE_KEYWORDS,
            "context_manifest",
        )?;
    }
    if manifest.pending_feature_proposals.len() > MAX_PENDING_PROPOSALS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "context_manifest.pending_feature_proposals exceeds {MAX_PENDING_PROPOSALS} entries"
        )));
    }
    for proposal in &manifest.pending_feature_proposals {
        validate_feature_context_entry(
            &proposal.entry,
            &mut seen_feature_keys,
            MAX_FEATURE_ITEMS,
            MAX_FEATURE_KEYWORDS,
            "context_manifest.pending_feature_proposals",
        )?;
        validate_manifest_string(
            &proposal.reason,
            "context_manifest.pending_feature_proposals.reason",
        )?;
        if let Some(ref tid) = proposal.source_turn_id {
            validate_manifest_string(
                tid,
                "context_manifest.pending_feature_proposals.source_turn_id",
            )?;
        }
        if proposal.evidence_paths.len() > MAX_FEATURE_ITEMS {
            return Err(TaskFlowError::InvalidRequest(format!(
                "context_manifest.pending_feature_proposals.evidence_paths exceeds {MAX_FEATURE_ITEMS} entries"
            )));
        }
        let mut seen_ev = HashSet::new();
        for p in &proposal.evidence_paths {
            validate_safe_rel_path_or_dir(
                p,
                "context_manifest.pending_feature_proposals.evidence_paths",
            )?;
            let ev_key = p
                .trim()
                .replace('\\', "/")
                .trim_end_matches('/')
                .to_ascii_lowercase();
            if !seen_ev.insert(ev_key) {
                return Err(TaskFlowError::InvalidRequest(
                    "context_manifest.pending_feature_proposals.evidence_paths contains duplicate entry".into(),
                ));
            }
        }
        if !proposal.proposed_at.is_empty() {
            let proposed_at = proposal.proposed_at.trim();
            if proposed_at.is_empty()
                || proposal.proposed_at.chars().count() > 64
                || proposal.proposed_at.chars().any(|c| c.is_control())
                || chrono::DateTime::parse_from_rfc3339(proposed_at).is_err()
            {
                return Err(TaskFlowError::InvalidRequest(
                    "context_manifest.pending_feature_proposals.proposed_at must be valid RFC3339 timestamp".into(),
                ));
            }
        }
    }
    Ok(())
}

fn validate_feature_context_entry(
    entry: &taskflow_proto::FeatureContextEntry,
    seen_feature_keys: &mut HashSet<String>,
    max_feature_items: usize,
    max_feature_keywords: usize,
    field_prefix: &str,
) -> TaskFlowResult<()> {
    if entry.feature_key.trim().is_empty() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix} feature_key cannot be empty"
        )));
    }
    validate_manifest_string(&entry.feature_key, &format!("{field_prefix}.feature_key"))?;
    if !(1..=100).contains(&entry.weight) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix} feature '{}' weight ({}) must be in 1..=100",
            entry.feature_key.trim(),
            entry.weight
        )));
    }
    let norm_key = entry.feature_key.trim().to_ascii_lowercase();
    if !seen_feature_keys.insert(norm_key) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix} duplicate feature_key '{}'",
            entry.feature_key.trim()
        )));
    }
    if entry.match_keywords.len() > max_feature_keywords {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix} match_keywords exceeds {max_feature_keywords} entries"
        )));
    }
    if entry.spec_files.len() > max_feature_items {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix} spec_files exceeds {max_feature_items} entries"
        )));
    }
    if entry.test_commands.len() > max_feature_items {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix} test_commands exceeds {max_feature_items} entries"
        )));
    }
    for kw in &entry.match_keywords {
        validate_manifest_string(kw, &format!("{field_prefix}.match_keywords"))?;
    }
    for p in &entry.spec_files {
        validate_safe_rel_path(p, &format!("{field_prefix}.spec_files"))?;
    }
    for cmd in &entry.test_commands {
        validate_manifest_string(cmd, &format!("{field_prefix}.test_commands"))?;
    }
    if entry.repo_ids.len() > max_feature_items {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix} repo_ids exceeds {max_feature_items} entries"
        )));
    }
    let mut seen_repo_ids = HashSet::new();
    for rid in &entry.repo_ids {
        let clean = validate_repo_id(rid, field_prefix)?;
        if !seen_repo_ids.insert(clean.to_ascii_lowercase()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "{field_prefix} feature '{}' duplicate repo_id '{clean}'",
                entry.feature_key.trim()
            )));
        }
    }
    if entry.path_prefixes.len() > max_feature_items {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix} path_prefixes exceeds {max_feature_items} entries"
        )));
    }
    let mut seen_prefixes = HashSet::new();
    for pref in &entry.path_prefixes {
        validate_safe_rel_path_or_dir(pref, &format!("{field_prefix}.path_prefixes"))?;
        let norm = pref
            .trim()
            .replace('\\', "/")
            .trim_end_matches('/')
            .trim()
            .to_ascii_lowercase();
        if !seen_prefixes.insert(norm) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "{field_prefix} feature '{}' duplicate path_prefix '{}'",
                entry.feature_key.trim(),
                pref.trim()
            )));
        }
    }
    Ok(())
}

const MAX_PURGED_EPHEMERAL_PATHS: usize = 50;
const MAX_PURGED_EPHEMERAL_PATH_CHARS: usize = 512;

fn normalize_purged_ephemeral_paths(paths: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in paths {
        let norm = raw.trim().replace('\\', "/");
        let norm = norm.trim_start_matches('/').trim();
        if norm.is_empty() {
            continue;
        }
        let capped: String = if norm.chars().count() > MAX_PURGED_EPHEMERAL_PATH_CHARS {
            norm.chars().take(MAX_PURGED_EPHEMERAL_PATH_CHARS).collect()
        } else {
            norm.to_string()
        };
        if seen.insert(capped.clone()) {
            out.push(capped);
            if out.len() >= MAX_PURGED_EPHEMERAL_PATHS {
                break;
            }
        }
    }
    out
}

fn validate_retention_policy(policy: &WorkspaceRetentionPolicy) -> TaskFlowResult<()> {
    if let WorkspaceRetentionPolicy::GoalDeclaredFiles {
        allow_globs,
        deny_globs,
        ..
    } = policy
    {
        for g in allow_globs.iter().chain(deny_globs.iter()) {
            let trimmed = g.trim();
            if trimmed.is_empty() {
                return Err(TaskFlowError::InvalidRequest(
                    "glob pattern in retention policy cannot be empty".into(),
                ));
            }
            if trimmed.starts_with('/')
                || trimmed.starts_with('\\')
                || trimmed.contains("..")
                || trimmed.chars().nth(1) == Some(':')
            {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "unsafe retention glob '{g}': absolute paths and '..' are forbidden"
                )));
            }
        }
    }
    Ok(())
}
