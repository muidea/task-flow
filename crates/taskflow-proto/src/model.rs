use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskLifecycleStatus {
    Pending,
    Running,
    SessionIdle,
    Migrating,
    Paused,
    Completed,
    Failed,
}

impl TaskLifecycleStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Running => "RUNNING",
            Self::SessionIdle => "SESSION_IDLE",
            Self::Migrating => "MIGRATING",
            Self::Paused => "PAUSED",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "PENDING" => Some(Self::Pending),
            "RUNNING" => Some(Self::Running),
            "SESSION_IDLE" => Some(Self::SessionIdle),
            "MIGRATING" => Some(Self::Migrating),
            "PAUSED" => Some(Self::Paused),
            "COMPLETED" => Some(Self::Completed),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SessionMode {
    #[default]
    LongSession,
    ShortBatch,
}

impl SessionMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::LongSession => "LONG_SESSION",
            Self::ShortBatch => "SHORT_BATCH",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "LONG_SESSION" => Some(Self::LongSession),
            "SHORT_BATCH" => Some(Self::ShortBatch),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskPriority {
    P0,
    P1,
    #[default]
    P2,
    P3,
}

impl TaskPriority {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::P0 => "P0",
            Self::P1 => "P1",
            Self::P2 => "P2",
            Self::P3 => "P3",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "P0" => Some(Self::P0),
            "P1" => Some(Self::P1),
            "P2" => Some(Self::P2),
            "P3" => Some(Self::P3),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecType {
    #[default]
    Process,
    Container,
}

impl ExecType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Process => "PROCESS",
            Self::Container => "CONTAINER",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "PROCESS" => Some(Self::Process),
            "CONTAINER" => Some(Self::Container),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NodeAdminStatus {
    #[default]
    Online,
    Draining,
    Offline,
}

impl NodeAdminStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Online => "ONLINE",
            Self::Draining => "DRAINING",
            Self::Offline => "OFFLINE",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "ONLINE" => Some(Self::Online),
            "DRAINING" => Some(Self::Draining),
            "OFFLINE" => Some(Self::Offline),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NodeHealthStatus {
    #[default]
    Healthy,
    Suspect,
    Unreachable,
}

impl NodeHealthStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Healthy => "HEALTHY",
            Self::Suspect => "SUSPECT",
            Self::Unreachable => "UNREACHABLE",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "HEALTHY" => Some(Self::Healthy),
            "SUSPECT" => Some(Self::Suspect),
            "UNREACHABLE" => Some(Self::Unreachable),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MigrationActionType {
    Dispatch,
    Migrate,
    Unbind,
}

impl MigrationActionType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Dispatch => "DISPATCH",
            Self::Migrate => "MIGRATE",
            Self::Unbind => "UNBIND",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "DISPATCH" => Some(Self::Dispatch),
            "MIGRATE" => Some(Self::Migrate),
            "UNBIND" => Some(Self::Unbind),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MigrationMode {
    #[default]
    LiveCheckpoint,
    WarmPause,
    ColdRestart,
}

impl MigrationMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::LiveCheckpoint => "LIVE_CHECKPOINT",
            Self::WarmPause => "WARM_PAUSE",
            Self::ColdRestart => "COLD_RESTART",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "LIVE_CHECKPOINT" => Some(Self::LiveCheckpoint),
            "WARM_PAUSE" => Some(Self::WarmPause),
            "COLD_RESTART" => Some(Self::ColdRestart),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MigrationPhase {
    PreFetching,
    QuiescingSource,
    ActivatingTarget,
    Succeeded,
    RolledBack,
    Failed,
}

impl MigrationPhase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PreFetching => "PRE_FETCHING",
            Self::QuiescingSource => "QUIESCING_SOURCE",
            Self::ActivatingTarget => "ACTIVATING_TARGET",
            Self::Succeeded => "SUCCEEDED",
            Self::RolledBack => "ROLLED_BACK",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "PRE_FETCHING" => Some(Self::PreFetching),
            "QUIESCING_SOURCE" => Some(Self::QuiescingSource),
            "ACTIVATING_TARGET" => Some(Self::ActivatingTarget),
            "SUCCEEDED" => Some(Self::Succeeded),
            "ROLLED_BACK" => Some(Self::RolledBack),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn is_active(&self) -> bool {
        matches!(
            self,
            Self::PreFetching | Self::QuiescingSource | Self::ActivatingTarget
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskAction {
    Start,
    Pause,
    Resume,
    Retry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CommitReason {
    Init,
    #[default]
    PeriodicSafepoint,
    IdleSuspend,
    NodeQuiesce,
    PreMigrateFinal,
    FinalComplete,
}

impl CommitReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Init => "INIT",
            Self::PeriodicSafepoint => "PERIODIC_SAFEPOINT",
            Self::IdleSuspend => "IDLE_SUSPEND",
            Self::NodeQuiesce => "NODE_QUIESCE",
            Self::PreMigrateFinal => "PRE_MIGRATE_FINAL",
            Self::FinalComplete => "FINAL_COMPLETE",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkTask {
    pub task_id: String,
    pub name: String,
    pub owner_group: String,
    pub session_mode: SessionMode,
    pub priority: TaskPriority,
    pub exec_type: ExecType,
    pub exec_command: String,
    pub env_config: Value,
    pub git_repo_url: String,
    pub git_base_ref: String,
    pub required_slots: i32,
    pub disk_quota_mb: i32,
    pub affinity_tags: Vec<String>,
    pub status: TaskLifecycleStatus,
    pub progress_pct: u8,
    pub assigned_node_id: Option<String>,
    pub current_epoch: i64,
    pub instance_token: Option<String>,
    pub head_state_id: Option<String>,
    pub last_error: Option<String>,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    pub completed_at: Option<String>,
    /// Convenience view of latest authoritative commit SHA when available.
    #[serde(default)]
    pub head_commit_sha: Option<String>,
    /// Convenience view of latest stage name when available.
    #[serde(default)]
    pub head_stage_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct DiskPartitionInfo {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub mount_point: String,
    #[serde(default)]
    pub fs_type: String,
    #[serde(default)]
    pub total_mb: i64,
    #[serde(default)]
    pub used_mb: i64,
    #[serde(default)]
    pub is_workspace: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct HostInfo {
    #[serde(default)]
    pub hostname: String,
    #[serde(default)]
    pub os_name: String,
    #[serde(default)]
    pub os_family: String,
    #[serde(default)]
    pub os_version: String,
    #[serde(default)]
    pub arch: String,
    #[serde(default)]
    pub cpu_model: String,
    #[serde(default)]
    pub cpu_cores: u32,
    #[serde(default)]
    pub mem_total_mb: i64,
    #[serde(default)]
    pub ip_addresses: Vec<String>,
    #[serde(default)]
    pub git_version: String,
    #[serde(default)]
    pub agent_version: String,
    #[serde(default)]
    pub boot_uptime_secs: u64,
    #[serde(default)]
    pub hosting_mode: String,
    #[serde(default)]
    pub disks: Vec<DiskPartitionInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerNode {
    pub node_id: String,
    pub name: String,
    pub endpoint: String,
    pub zone: String,
    pub capability_tags: Vec<String>,
    pub max_slots: i32,
    pub cpu_usage_pct: f64,
    pub mem_usage_pct: f64,
    pub disk_total_mb: i64,
    pub disk_used_mb: i64,
    pub admin_status: NodeAdminStatus,
    pub health_status: NodeHealthStatus,
    pub last_report_seq: i64,
    pub last_heartbeat_at: Option<String>,
    pub created_at: String,
    #[serde(default)]
    pub host_info: HostInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerNodeView {
    #[serde(flatten)]
    pub node: WorkerNode,
    pub used_slots: i32,
    pub reserved_slots: i32,
    pub available_slots: i32,
    pub disk_free_mb: i64,
    pub hosted_task_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthoritativeTaskState {
    pub state_id: String,
    pub task_id: String,
    pub parent_state_id: Option<String>,
    pub epoch: i64,
    pub state_seq: i64,
    pub git_branch: String,
    pub git_commit_sha: String,
    pub stage_name: String,
    pub progress_pct: u8,
    pub session_cursor: Value,
    pub workspace_stats: Value,
    pub committed_by_node: Option<String>,
    pub commit_reason: String,
    pub committed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationOrder {
    pub order_id: String,
    pub task_id: String,
    pub action_type: MigrationActionType,
    pub migration_mode: MigrationMode,
    pub source_node_id: Option<String>,
    pub target_node_id: Option<String>,
    pub from_epoch: i64,
    pub to_epoch: i64,
    pub base_state_id: Option<String>,
    pub final_state_id: Option<String>,
    pub phase: MigrationPhase,
    pub operator: String,
    pub reason: String,
    pub error_detail: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
    #[serde(default)]
    pub base_commit_sha: Option<String>,
    #[serde(default)]
    pub final_commit_sha: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchedulingPolicy {
    pub policy_id: String,
    pub name: String,
    pub strategy: String,
    pub enabled: bool,
    pub config: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceStateFile {
    pub schema_version: String,
    pub task_id: String,
    pub epoch: i64,
    pub state_seq: i64,
    pub stage_name: String,
    pub progress_pct: u8,
    pub session_cursor: Value,
    #[serde(default)]
    pub context_variables: Value,
    pub saved_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeLockFile {
    pub task_id: String,
    pub epoch: i64,
    pub instance_token: String,
    pub pid: Option<u32>,
    pub started_at: String,
}
