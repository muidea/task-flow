use crate::model::{MigrationMode, TaskAction, TaskLifecycleStatus};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrefetchRequest {
    pub task_id: String,
    pub git_repo_url: String,
    pub source_branch: String,
    pub target_sha: String,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrefetchResponse {
    pub task_id: String,
    pub fetched_sha: String,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuiesceTaskRequest {
    pub task_id: String,
    pub epoch: i64,
    pub instance_token: String,
    #[serde(default = "default_quiesce_timeout")]
    pub timeout_sec: u64,
    #[serde(default)]
    pub reason: Option<String>,
}

fn default_quiesce_timeout() -> u64 {
    30
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuiesceTaskResponse {
    pub task_id: String,
    pub epoch: i64,
    pub final_commit_sha: String,
    pub final_state_id: Option<String>,
    pub state_seq: i64,
    pub progress_pct: u8,
    pub stage_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRuntimeSpec {
    pub name: String,
    pub exec_type: String,
    pub exec_command: String,
    pub env_config: Value,
    pub git_repo_url: String,
    pub git_base_ref: String,
    pub disk_quota_mb: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivateTaskRequest {
    pub task_id: String,
    pub new_epoch: i64,
    pub instance_token: String,
    pub checkout_sha: Option<String>,
    pub mode: MigrationMode,
    pub runtime_spec: TaskRuntimeSpec,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivateTaskResponse {
    pub task_id: String,
    pub epoch: i64,
    pub git_branch: String,
    pub checked_out_sha: String,
    pub status: TaskLifecycleStatus,
    pub pid: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcWorkspaceRequest {
    pub task_id: String,
    pub obsolete_epoch: i64,
    #[serde(default = "default_retain_secs")]
    pub retain_secs: u64,
}

fn default_retain_secs() -> u64 {
    1800
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcWorkspaceResponse {
    pub scheduled: bool,
    pub task_id: String,
    pub obsolete_epoch: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTaskActionRequest {
    pub task_id: String,
    pub epoch: i64,
    pub instance_token: String,
    pub action: TaskAction,
    #[serde(default)]
    pub head_commit_sha: Option<String>,
    #[serde(default)]
    pub runtime_spec: Option<TaskRuntimeSpec>,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTaskActionResponse {
    pub task_id: String,
    pub status: TaskLifecycleStatus,
    pub commit_sha: Option<String>,
}
