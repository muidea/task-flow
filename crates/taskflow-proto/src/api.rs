use crate::model::*;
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
pub struct OverviewAlertTask {
    pub task_id: String,
    pub name: String,
    pub status: TaskLifecycleStatus,
    pub assigned_node_id: Option<String>,
    pub current_epoch: i64,
    pub progress_pct: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverviewResponse {
    pub total_tasks: i64,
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
    pub draining_node_tasks: Vec<OverviewAlertTask>,
    pub session_idle_tasks: Vec<OverviewAlertTask>,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTaskRequest {
    #[serde(default)]
    pub task_id: Option<String>,
    pub name: String,
    #[serde(default = "default_owner_group")]
    pub owner_group: String,
    #[serde(default)]
    pub session_mode: SessionMode,
    #[serde(default)]
    pub priority: TaskPriority,
    #[serde(default)]
    pub exec_type: ExecType,
    pub exec_command: String,
    #[serde(default = "default_json_obj")]
    pub env_config: Value,
    pub git_repo_url: String,
    #[serde(default = "default_base_ref")]
    pub git_base_ref: String,
    #[serde(default = "default_slots")]
    pub required_slots: i32,
    #[serde(default = "default_disk_quota")]
    pub disk_quota_mb: i32,
    #[serde(default)]
    pub affinity_tags: Vec<String>,
    #[serde(default)]
    pub assigned_node_id: Option<String>,
}

fn default_owner_group() -> String {
    "default".to_string()
}

fn default_json_obj() -> Value {
    Value::Object(Default::default())
}

fn default_base_ref() -> String {
    "main".to_string()
}

fn default_slots() -> i32 {
    1
}

fn default_disk_quota() -> i32 {
    10240
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TaskListQuery {
    pub status: Option<String>,
    pub priority: Option<String>,
    pub node_id: Option<String>,
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskActionRequest {
    pub action: TaskAction,
    #[serde(default)]
    pub expected_version: Option<i64>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrateTaskRequest {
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
pub struct RunningTaskReport {
    pub task_id: String,
    pub epoch: i64,
    pub instance_token: String,
    pub process_state: TaskLifecycleStatus,
    pub local_head_sha: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeatRequest {
    pub report_seq: i64,
    pub cpu_usage_pct: f64,
    pub mem_usage_pct: f64,
    pub disk_total_mb: i64,
    pub disk_used_mb: i64,
    #[serde(default)]
    pub running_tasks: Vec<RunningTaskReport>,
    #[serde(default)]
    pub host_info: Option<HostInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeatResponse {
    pub accepted: bool,
    pub ignored_stale: bool,
    pub fencing_kill_list: Vec<String>,
    pub completed_migrations: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitTaskStateRequest {
    pub epoch: i64,
    pub state_seq: i64,
    pub instance_token: String,
    pub git_branch: String,
    pub git_commit_sha: String,
    pub stage_name: String,
    pub progress_pct: u8,
    #[serde(default = "default_json_obj")]
    pub session_cursor: Value,
    #[serde(default = "default_json_obj")]
    pub workspace_stats: Value,
    #[serde(default)]
    pub committed_by_node: Option<String>,
    #[serde(default)]
    pub commit_reason: CommitReason,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportTaskStatusRequest {
    pub epoch: i64,
    pub instance_token: String,
    #[serde(default)]
    pub status: Option<TaskLifecycleStatus>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub disk_quota_exceeded: bool,
}
