use crate::{TaskFlowError, TaskFlowResult, model::*};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ModorchRuntimeSummary {
    pub application_name: String,
    pub application_state: String,
    pub ready: bool,
    pub live: bool,
    pub pending_operations: usize,
    pub active_tasks: usize,
    pub active_timers: usize,
    pub hub_accepted: u64,
    pub hub_rejected: u64,
    pub hub_queued: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverviewAlertWorkspace {
    pub workspace_id: String,
    pub name: String,
    pub status: WorkspaceStatus,
    pub assigned_node_id: Option<String>,
    pub current_epoch: i64,
    pub context_revision: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverviewResponse {
    pub total_workspaces: i64,
    pub status_breakdown: BTreeMap<String, i64>,
    pub total_nodes: i64,
    pub online_nodes: i64,
    pub healthy_nodes: i64,
    #[serde(default)]
    pub schedulable_nodes: i64,
    pub draining_nodes: i64,
    pub offline_nodes: i64,
    pub total_slots: i64,
    pub used_slots: i64,
    pub reserved_slots: i64,
    pub total_disk_mb: i64,
    pub used_disk_mb: i64,
    pub total_migrations: i64,
    pub active_migrations: i64,
    pub draining_node_workspaces: Vec<OverviewAlertWorkspace>,
    pub awaiting_input_workspaces: Vec<OverviewAlertWorkspace>,
    pub runtime: ModorchRuntimeSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateNodeRequest {
    #[serde(default)]
    pub node_id: Option<String>,
    pub name: String,
    pub endpoint: String,
    #[serde(default = "default_zone")]
    pub zone: String,
    #[serde(default)]
    pub capability_tags: Vec<String>,
    #[serde(default = "default_max_slots")]
    pub max_slots: i32,
    #[serde(default = "default_disk_total")]
    pub disk_total_mb: i64,
    #[serde(default)]
    pub disk_used_mb: i64,
    #[serde(default)]
    pub host_info: Option<HostInfo>,
}

fn default_zone() -> String {
    "AZ-Default".to_string()
}

fn default_max_slots() -> i32 {
    8
}

fn default_disk_total() -> i64 {
    102400
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchNodeRequest {
    pub name: Option<String>,
    pub zone: Option<String>,
    pub capability_tags: Option<Vec<String>>,
    pub max_slots: Option<i32>,
    pub admin_status: Option<NodeAdminStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceSeedFile {
    pub path: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertWorkspaceContextFilesRequest {
    pub files: Vec<WorkspaceSeedFile>,
}

pub const MAX_SEED_FILES_PER_REQUEST: usize = 32;
pub const MAX_SEED_FILE_BYTES: usize = 512 * 1024;
pub const MAX_SEED_TOTAL_BYTES: usize = 2 * 1024 * 1024;

/// Normalizes and validates a workspace relative path for supplemental context files.
/// Rejects empty, absolute, traversal (`..` / `.`), backslash/nul/control chars, Windows-illegal chars/device names,
/// and reserved `.git*`/`.taskflow*` paths.
pub fn normalize_and_validate_seed_path(raw: &str) -> TaskFlowResult<String> {
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(TaskFlowError::InvalidRequest(
            "seed file path contains control character".into(),
        ));
    }
    let trimmed = raw.trim().replace('\\', "/");
    if trimmed.starts_with('/') || trimmed.ends_with('/') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid seed file path '{raw}': must be relative and non-directory"
        )));
    }
    let mut stripped = trimmed.as_str();
    while let Some(rest) = stripped.strip_prefix("./") {
        stripped = rest;
    }
    if stripped.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "seed file path cannot be empty".into(),
        ));
    }
    let mut parts = Vec::new();
    for seg in stripped.split('/') {
        if seg.is_empty()
            || seg == "."
            || seg == ".."
            || seg.ends_with(' ')
            || seg.ends_with('.')
            || seg
                .chars()
                .any(|c| matches!(c, ':' | '*' | '?' | '"' | '<' | '>' | '|'))
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid cross-platform path segment '{seg}' in '{raw}'"
            )));
        }
        let stem = seg.split('.').next().unwrap_or(seg).to_ascii_uppercase();
        if matches!(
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
        ) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "reserved device name '{seg}' in seed file path '{raw}'"
            )));
        }
        parts.push(seg);
    }
    let clean = parts.join("/");
    if clean == ".git"
        || clean.starts_with(".git/")
        || clean == ".gitignore"
        || clean == ".taskflow"
        || clean.starts_with(".taskflow/")
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "reserved path '{clean}' cannot be modified via seed files"
        )));
    }
    Ok(clean)
}

pub fn validate_seed_files_batch(
    files: &[WorkspaceSeedFile],
) -> TaskFlowResult<Vec<WorkspaceSeedFile>> {
    if files.len() > MAX_SEED_FILES_PER_REQUEST {
        return Err(TaskFlowError::InvalidRequest(format!(
            "too many supplemental files ({} > max {MAX_SEED_FILES_PER_REQUEST})",
            files.len()
        )));
    }
    let mut total_bytes: usize = 0;
    let mut out = Vec::with_capacity(files.len());
    for f in files {
        let clean = normalize_and_validate_seed_path(&f.path)?;
        let len = f.content.len();
        if len > MAX_SEED_FILE_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "file '{clean}' ({len} bytes) exceeds max {MAX_SEED_FILE_BYTES} bytes"
            )));
        }
        total_bytes = total_bytes.saturating_add(len);
        if total_bytes > MAX_SEED_TOTAL_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "total supplemental files size ({total_bytes} bytes) exceeds max {MAX_SEED_TOTAL_BYTES} bytes"
            )));
        }
        out.push(WorkspaceSeedFile {
            path: clean,
            content: f.content.clone(),
        });
    }
    Ok(out)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkspaceRequest {
    #[serde(default)]
    pub workspace_id: Option<String>,
    pub name: String,
    #[serde(default = "default_owner_group")]
    pub owner_group: String,
    pub common_goal: String,
    #[serde(default)]
    pub retention_policy: WorkspaceRetentionPolicy,
    #[serde(default)]
    pub git_source: GitRepoSource,
    #[serde(default)]
    pub default_input_timeout: InteractionTimeoutPolicy,
    #[serde(default)]
    pub allow_auto_plan_mutation: bool,
    #[serde(default)]
    pub priority: TaskPriority,
    #[serde(default = "default_slots")]
    pub required_slots: u32,
    #[serde(default = "default_disk_quota")]
    pub disk_quota_mb: u64,
    #[serde(default)]
    pub affinity_tags: Vec<String>,
    #[serde(default)]
    pub assigned_node_id: Option<String>,
    #[serde(default)]
    pub seed_files: Vec<WorkspaceSeedFile>,
}

fn default_owner_group() -> String {
    "default".to_string()
}

fn default_slots() -> u32 {
    1
}

fn default_disk_quota() -> u64 {
    10240
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchWorkspaceRequest {
    pub name: Option<String>,
    pub common_goal: Option<String>,
    pub retention_policy: Option<WorkspaceRetentionPolicy>,
    pub default_input_timeout: Option<InteractionTimeoutPolicy>,
    pub allow_auto_plan_mutation: Option<bool>,
    pub priority: Option<TaskPriority>,
    pub affinity_tags: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkspaceListQuery {
    pub status: Option<String>,
    pub priority: Option<String>,
    pub node_id: Option<String>,
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceDetailResponse {
    pub workspace: Workspace,
    pub tasks: Vec<WorkTask>,
    pub items: Vec<TaskItem>,
    pub states: Vec<AuthoritativeWorkspaceState>,
    pub migrations: Vec<MigrationOrder>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceActionRequest {
    pub action: WorkspaceAction,
    #[serde(default)]
    pub expected_version: Option<i64>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrateWorkspaceRequest {
    #[serde(default)]
    pub target_node_id: Option<String>,
    #[serde(default)]
    pub mode: MigrationMode,
    #[serde(default = "default_operator")]
    pub operator: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub force_takeover: bool,
}

fn default_operator() -> String {
    "admin".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkTaskRequest {
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub seq_order: Option<u32>,
    pub name: String,
    #[serde(default)]
    pub goal_description: String,
    #[serde(default)]
    pub priority: TaskPriority,
    #[serde(default = "default_json_obj")]
    pub task_params: Value,
}

fn default_json_obj() -> Value {
    Value::Object(Default::default())
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchWorkTaskRequest {
    pub seq_order: Option<u32>,
    pub name: Option<String>,
    pub goal_description: Option<String>,
    pub priority: Option<TaskPriority>,
    pub task_params: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTaskItemRequest {
    #[serde(default)]
    pub item_id: Option<String>,
    #[serde(default)]
    pub step_index: Option<u32>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    pub name: String,
    #[serde(default = "default_exec_type")]
    pub exec_type: String,
    #[serde(default)]
    pub driver_mode: ExecutionDriverMode,
    pub exec_command: String,
    #[serde(default)]
    pub quiesce_hook_cmd: Option<String>,
    #[serde(default)]
    pub env_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub resumable: bool,
    #[serde(default)]
    pub cross_platform: bool,
}

fn default_exec_type() -> String {
    "PROCESS".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchTaskItemRequest {
    pub step_index: Option<u32>,
    pub depends_on: Option<Vec<String>>,
    pub name: Option<String>,
    pub driver_mode: Option<ExecutionDriverMode>,
    pub exec_command: Option<String>,
    pub quiesce_hook_cmd: Option<String>,
    pub env_overrides: Option<BTreeMap<String, String>>,
    pub resumable: Option<bool>,
    pub cross_platform: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskItemActionRequest {
    pub action: TaskItemAction,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamTicketResponse {
    pub ticket: String,
    pub expires_in_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RuntimeSnapshotQuery {
    #[serde(default = "default_tail_lines")]
    pub tail_lines: usize,
}

fn default_tail_lines() -> usize {
    200
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ContextInspectorQuery {
    pub file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextFileEntry {
    pub path: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextInspectorResponse {
    pub workspace_id: String,
    pub commit_sha: Option<String>,
    pub context_revision: i64,
    pub context_json: Option<WorkspaceContextFile>,
    pub outcomes: BTreeMap<String, Value>,
    pub files: Vec<ContextFileEntry>,
    #[serde(default)]
    pub selected_file: Option<String>,
    #[serde(default)]
    pub selected_file_content: Option<String>,
    pub last_purged_ephemeral_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeatRequest {
    pub report_seq: i64,
    pub cpu_usage_pct: f64,
    pub mem_usage_pct: f64,
    pub disk_total_mb: i64,
    pub disk_used_mb: i64,
    #[serde(default)]
    pub hosted_workspaces: Vec<HostedWorkspaceReport>,
    #[serde(default)]
    pub host_info: Option<HostInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeatResponse {
    pub accepted: bool,
    pub ignored_stale: bool,
    pub fenced_workspace_ids: Vec<String>,
    pub completed_migrations: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitWorkspaceStateRequest {
    pub epoch: i64,
    pub context_revision: i64,
    pub instance_token: String,
    pub git_branch: String,
    pub git_commit_sha: String,
    pub context_digest_sha256: String,
    #[serde(default)]
    pub trigger_task_id: Option<String>,
    #[serde(default)]
    pub trigger_item_id: Option<String>,
    #[serde(default = "default_json_obj")]
    pub active_item_cursor: Value,
    #[serde(default)]
    pub purged_ephemeral_count: i64,
    #[serde(default)]
    pub committed_by_node: Option<String>,
    #[serde(default)]
    pub commit_reason: CommitReason,
    #[serde(default)]
    pub item_status: Option<TaskItemStatus>,
    #[serde(default)]
    pub item_progress_pct: Option<u8>,
    #[serde(default)]
    pub structured_outcome: Option<Value>,
    #[serde(default)]
    pub item_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportWorkspaceStatusRequest {
    pub epoch: i64,
    pub instance_token: String,
    #[serde(default)]
    pub status: Option<WorkspaceStatus>,
    #[serde(default)]
    pub active_task_id: Option<String>,
    #[serde(default)]
    pub active_item_id: Option<String>,
    #[serde(default)]
    pub item_status: Option<TaskItemStatus>,
    #[serde(default)]
    pub item_progress_pct: Option<u8>,
    #[serde(default)]
    pub pending_interaction: Option<PendingInteraction>,
    #[serde(default)]
    pub clear_pending_interaction: bool,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub disk_quota_exceeded: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitProposalsRequest {
    pub epoch: i64,
    pub instance_token: String,
    pub interaction: PendingInteraction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceInputAck {
    pub accepted: bool,
    pub deduplicated: bool,
    pub epoch: i64,
    #[serde(default)]
    pub created_item_ids: Vec<String>,
}
