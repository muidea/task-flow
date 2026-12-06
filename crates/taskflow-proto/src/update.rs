use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum HostingMode {
    Systemd,
    WinService,
    #[default]
    Manual,
}

impl HostingMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Systemd => "systemd",
            Self::WinService => "win-service",
            Self::Manual => "manual",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "systemd" => Some(Self::Systemd),
            "win-service" | "win_service" | "windows-service" | "service" => Some(Self::WinService),
            "manual" => Some(Self::Manual),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UpdateRole {
    Control,
    Agent,
}

impl UpdateRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Control => "CONTROL",
            Self::Agent => "AGENT",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "CONTROL" => Some(Self::Control),
            "AGENT" => Some(Self::Agent),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UpdateJobStatus {
    #[default]
    Pending,
    Downloading,
    Verifying,
    Draining,
    Applying,
    Restarting,
    Succeeded,
    RolledBack,
    Failed,
}

impl UpdateJobStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Downloading => "DOWNLOADING",
            Self::Verifying => "VERIFYING",
            Self::Draining => "DRAINING",
            Self::Applying => "APPLYING",
            Self::Restarting => "RESTARTING",
            Self::Succeeded => "SUCCEEDED",
            Self::RolledBack => "ROLLED_BACK",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "PENDING" => Some(Self::Pending),
            "DOWNLOADING" => Some(Self::Downloading),
            "VERIFYING" => Some(Self::Verifying),
            "DRAINING" => Some(Self::Draining),
            "APPLYING" => Some(Self::Applying),
            "RESTARTING" => Some(Self::Restarting),
            "SUCCEEDED" => Some(Self::Succeeded),
            "ROLLED_BACK" => Some(Self::RolledBack),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::RolledBack | Self::Failed)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactEntry {
    pub filename: String,
    pub url: String,
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct PlatformArtifacts {
    #[serde(default)]
    pub control: Option<ArtifactEntry>,
    #[serde(default)]
    pub agent: Option<ArtifactEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct ReleaseManifest {
    #[serde(default)]
    pub schema_version: String,
    #[serde(default)]
    pub repo: String,
    pub tag: String,
    pub version: String,
    #[serde(default)]
    pub prerelease: bool,
    #[serde(default)]
    pub published_at: String,
    #[serde(default)]
    pub notes_url: String,
    #[serde(default)]
    pub notes_summary: String,
    #[serde(default)]
    pub min_compatible_control_version: String,
    #[serde(default)]
    pub artifacts: BTreeMap<String, PlatformArtifacts>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateJob {
    pub job_id: String,
    pub role: UpdateRole,
    pub target_id: String,
    pub from_version: String,
    pub to_version: String,
    pub platform: String,
    pub hosting_mode: HostingMode,
    pub status: UpdateJobStatus,
    pub package_sha256: String,
    pub backup_path: Option<String>,
    pub restore_admin_status: Option<String>,
    pub error_detail: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateCheckRequest {
    #[serde(default)]
    pub prerelease: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TriggerControlUpdateRequest {
    #[serde(default)]
    pub target_version: Option<String>,
    #[serde(default)]
    pub allow_prerelease: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TriggerNodeUpdateRequest {
    #[serde(default)]
    pub target_version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BatchNodeUpdateRequest {
    #[serde(default)]
    pub node_ids: Vec<String>,
    #[serde(default)]
    pub target_version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkippedNodeUpdate {
    pub node_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchNodeUpdateResponse {
    pub triggered: Vec<UpdateJob>,
    pub skipped: Vec<SkippedNodeUpdate>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeUpdateOverview {
    pub node_id: String,
    pub name: String,
    pub platform: String,
    pub hosting_mode: String,
    pub current_version: String,
    pub update_available: bool,
    pub hosted_task_count: i64,
    #[serde(default)]
    pub busy_task_count: i64,
    pub admin_status: String,
    pub health_status: String,
    pub can_upgrade: bool,
    pub block_reason: Option<String>,
    pub active_job: Option<UpdateJob>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateStatusResponse {
    pub control_version: String,
    pub control_platform: String,
    pub control_hosting_mode: HostingMode,
    pub control_update_available: bool,
    pub control_active_migrations: i64,
    pub control_active_job: Option<UpdateJob>,
    pub github_repo: String,
    pub latest_release: Option<ReleaseManifest>,
    pub last_checked_at: Option<String>,
    pub nodes: Vec<NodeUpdateOverview>,
    pub recent_jobs: Vec<UpdateJob>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentUpgradeRequest {
    pub job_id: String,
    pub target_version: String,
    pub package_url: String,
    pub sha256: String,
    #[serde(default)]
    pub expected_size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentUpgradeResponse {
    pub accepted: bool,
    pub job_id: String,
    pub hosting_mode: HostingMode,
    pub message: String,
}
