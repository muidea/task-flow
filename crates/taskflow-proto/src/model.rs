use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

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
    ColdTakeover,
}

impl MigrationMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::LiveCheckpoint => "LIVE_CHECKPOINT",
            Self::ColdTakeover => "COLD_TAKEOVER",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "LIVE_CHECKPOINT" => Some(Self::LiveCheckpoint),
            "COLD_TAKEOVER" | "COLD_RESTART" => Some(Self::ColdTakeover),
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

/// Goal-driven Workspace file retention policy (never hardcodes keeping source code).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "mode", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceRetentionPolicy {
    /// Context-only mode: only persist `.taskflow/` authoritative context; purge all other files.
    #[default]
    ContextOnly,
    /// Goal-declared whitelist mode: keep only files matching `allow_globs` (excluding `deny_globs`) within quotas.
    GoalDeclaredFiles {
        #[serde(default)]
        allow_globs: Vec<String>,
        #[serde(default)]
        deny_globs: Vec<String>,
        #[serde(default)]
        max_file_size_bytes: Option<u64>,
        #[serde(default)]
        total_max_bytes: Option<u64>,
        #[serde(default)]
        max_file_count: Option<u32>,
    },
}

/// Storage layout mode for Process Data Store (`$TASKFLOW_DATA_DIR`), immutable once enabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DataStoreLayoutMode {
    /// Legacy-compatible single external Git repo directly at `$TASKFLOW_DATA_DIR`.
    #[default]
    SingleRoot,
    /// Polyrepo portfolio container with each repo mounted under `$TASKFLOW_DATA_DIR/<mount_path>/`.
    MultiSubdir,
}

/// Logical role of a repository within a multi-repo Process Data Store container.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DataRepoRole {
    Primary,
    #[default]
    Component,
    Dependency,
}

/// Authoritative Git repository source (Control builtin pure-Rust Git by default, optional external repo).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DataRepoSyncPolicy {
    /// Auto commit + push on quiesce / migration / checkpoint.
    #[default]
    AutoCommitPush,
    /// Require clean working tree; push committed refs or reject migration.
    RequireCleanAndPush,
    /// Never auto-commit/push; target node recovers from latest remote branch HEAD.
    ManualPushOnly,
    /// Read-only reference repository: pull/refresh allowed; commit, push, and migration quiesce-blocking disabled.
    ReadOnlyPull,
}

fn default_true_flag_model() -> bool {
    true
}

/// Single repository configuration inside a `MULTI_SUBDIR` Process Data Store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataRepoConfig {
    pub repo_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default)]
    pub mount_path: String,
    #[serde(default)]
    pub git_repo_url: String,
    #[serde(default = "default_base_ref")]
    pub base_ref: String,
    #[serde(default)]
    pub work_branch: Option<String>,
    #[serde(default)]
    pub credential_ref: Option<String>,
    #[serde(default)]
    pub sync_policy: DataRepoSyncPolicy,
    #[serde(default)]
    pub clone_depth: Option<u32>,
    #[serde(default)]
    pub role: DataRepoRole,
    #[serde(default = "default_true_flag_model")]
    pub enabled: bool,
}

impl Default for DataRepoConfig {
    fn default() -> Self {
        Self {
            repo_id: String::new(),
            display_name: None,
            mount_path: String::new(),
            git_repo_url: String::new(),
            base_ref: default_base_ref(),
            work_branch: None,
            credential_ref: None,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            clone_depth: None,
            role: DataRepoRole::Component,
            enabled: true,
        }
    }
}

impl DataRepoConfig {
    /// Configured Git branch ignoring enabled flag: explicit `work_branch` if non-empty, else `base_ref`.
    pub fn configured_branch(&self) -> Option<&str> {
        self.work_branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                let b = self.base_ref.trim();
                (!b.is_empty()).then_some(b)
            })
    }

    /// Effective Git branch when enabled (`configured_branch()` or `default_base_ref()`).
    pub fn effective_branch(&self) -> Option<String> {
        if !self.enabled {
            return None;
        }
        Some(
            self.configured_branch()
                .map(str::to_string)
                .unwrap_or_else(default_base_ref),
        )
    }

    /// Normalized relative mount directory (`mount_path` if non-empty, else `repo_id`).
    pub fn effective_mount_path(&self) -> String {
        let raw = self.mount_path.trim();
        let chosen = if raw.is_empty() {
            self.repo_id.trim()
        } else {
            raw
        };
        chosen
            .replace('\\', "/")
            .trim_start_matches("./")
            .trim_matches('/')
            .to_string()
    }

    /// Materializes a scoped single-repo `ProcessDataStoreConfig` carrying ONLY this repo's credential & remote config.
    pub fn to_single_root_view(
        &self,
        required_disk_mb: u64,
        storage_tags: &[String],
    ) -> ProcessDataStoreConfig {
        self.to_single_root_view_with_defaults(required_disk_mb, storage_tags, None)
    }

    /// Materializes a scoped single-repo `ProcessDataStoreConfig`, inheriting container `clone_depth` when unset.
    pub fn to_single_root_view_with_defaults(
        &self,
        required_disk_mb: u64,
        storage_tags: &[String],
        container_clone_depth: Option<u32>,
    ) -> ProcessDataStoreConfig {
        ProcessDataStoreConfig {
            enabled: self.enabled,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            git_repo_url: self.git_repo_url.clone(),
            base_ref: if self.base_ref.trim().is_empty() {
                default_base_ref()
            } else {
                self.base_ref.clone()
            },
            work_branch: self.work_branch.clone(),
            credential_ref: self.credential_ref.clone(),
            sync_policy: self.sync_policy,
            clone_depth: self.clone_depth.or(container_clone_depth),
            repos: Vec::new(),
            required_disk_mb,
            storage_tags: storage_tags.to_vec(),
            layout_locked: false,
        }
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessDataStoreConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub layout_mode: DataStoreLayoutMode,
    #[serde(default, skip_serializing_if = "is_false")]
    pub layout_locked: bool,
    #[serde(default)]
    pub git_repo_url: String,
    #[serde(default = "default_base_ref")]
    pub base_ref: String,
    #[serde(default)]
    pub work_branch: Option<String>,
    #[serde(default)]
    pub credential_ref: Option<String>,
    #[serde(default)]
    pub sync_policy: DataRepoSyncPolicy,
    #[serde(default)]
    pub clone_depth: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<DataRepoConfig>,
    #[serde(default)]
    pub required_disk_mb: u64,
    #[serde(default)]
    pub storage_tags: Vec<String>,
}

impl Default for ProcessDataStoreConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            layout_mode: DataStoreLayoutMode::default(),
            layout_locked: false,
            git_repo_url: String::new(),
            base_ref: default_base_ref(),
            work_branch: None,
            credential_ref: None,
            sync_policy: DataRepoSyncPolicy::default(),
            clone_depth: None,
            repos: Vec::new(),
            required_disk_mb: 0,
            storage_tags: Vec::new(),
        }
    }
}

impl ProcessDataStoreConfig {
    pub fn is_multi_repo(&self) -> bool {
        self.layout_mode == DataStoreLayoutMode::MultiSubdir
    }

    /// Configured Git branch ignoring enabled flag: for `SingleRoot` reads top-level fields;
    /// for `MultiSubdir` returns primary or first enabled repo's branch for legacy summary compatibility.
    pub fn configured_branch(&self) -> Option<&str> {
        if self.is_multi_repo() {
            return self
                .repos
                .iter()
                .filter(|r| r.enabled)
                .find(|r| r.role == DataRepoRole::Primary)
                .or_else(|| self.repos.iter().find(|r| r.enabled))
                .or_else(|| self.repos.first())
                .and_then(|r| r.configured_branch());
        }
        self.work_branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                let b = self.base_ref.trim();
                (!b.is_empty()).then_some(b)
            })
    }

    /// Effective Git branch when enabled (`configured_branch()` or `default_base_ref()`).
    pub fn effective_branch(&self) -> Option<String> {
        if !self.enabled {
            return None;
        }
        Some(
            self.configured_branch()
                .map(str::to_string)
                .unwrap_or_else(default_base_ref),
        )
    }

    /// Unified read-only repository list across both `SingleRoot` and `MultiSubdir`.
    pub fn effective_repos(&self) -> Vec<DataRepoConfig> {
        if !self.enabled {
            return Vec::new();
        }
        if !self.is_multi_repo() {
            return vec![DataRepoConfig {
                repo_id: "default".to_string(),
                display_name: None,
                mount_path: ".".to_string(),
                git_repo_url: self.git_repo_url.clone(),
                base_ref: if self.base_ref.trim().is_empty() {
                    default_base_ref()
                } else {
                    self.base_ref.clone()
                },
                work_branch: self.work_branch.clone(),
                credential_ref: self.credential_ref.clone(),
                sync_policy: self.sync_policy,
                clone_depth: self.clone_depth,
                role: if self.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    DataRepoRole::Dependency
                } else {
                    DataRepoRole::Primary
                },
                enabled: true,
            }];
        }
        let mut out: Vec<DataRepoConfig> = self
            .repos
            .iter()
            .filter(|r| r.enabled)
            .cloned()
            .map(|mut r| {
                r.mount_path = r.effective_mount_path();
                r.clone_depth = r.clone_depth.or(self.clone_depth);
                if r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    r.role = DataRepoRole::Dependency;
                }
                r
            })
            .collect();
        if !out.iter().any(|r| r.role == DataRepoRole::Primary)
            && let Some(first_writable) = out
                .iter_mut()
                .find(|r| r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
        {
            first_writable.role = DataRepoRole::Primary;
        }
        out
    }

    /// Clears top-level and all per-repo `credential_ref` fields before writing runtime state files.
    pub fn strip_credentials_for_storage(&mut self) {
        self.credential_ref = None;
        for r in &mut self.repos {
            r.credential_ref = None;
        }
    }

    /// Trims strings, defaults blank `mount_path`/`base_ref`, and derives automatic `role` assignments.
    pub fn normalize_and_derive_roles(&mut self) {
        if !self.is_multi_repo() {
            self.git_repo_url = self.git_repo_url.trim().to_string();
            let b = self.base_ref.trim();
            self.base_ref = if b.is_empty() {
                default_base_ref()
            } else {
                b.to_string()
            };
            self.work_branch = self
                .work_branch
                .take()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            self.credential_ref = self
                .credential_ref
                .take()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            return;
        }
        self.git_repo_url = self.git_repo_url.trim().to_string();
        self.work_branch = None;
        let inherited_cred = self
            .credential_ref
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let has_explicit_primary = self.repos.iter().any(|r| {
            r.enabled
                && r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull
                && r.role == DataRepoRole::Primary
        });
        let mut promoted_primary = false;
        for r in &mut self.repos {
            r.repo_id = r.repo_id.trim().to_string();
            r.display_name = r
                .display_name
                .take()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            r.mount_path = if r.mount_path.trim().is_empty() {
                r.repo_id.clone()
            } else {
                r.mount_path.trim().to_string()
            };
            r.git_repo_url = r.git_repo_url.trim().to_string();
            let b = r.base_ref.trim();
            r.base_ref = if b.is_empty() {
                default_base_ref()
            } else {
                b.to_string()
            };
            r.work_branch = r
                .work_branch
                .take()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            r.credential_ref = r
                .credential_ref
                .take()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| inherited_cred.clone());
            if r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                r.role = DataRepoRole::Dependency;
            } else if r.enabled && !has_explicit_primary && !promoted_primary {
                r.role = DataRepoRole::Primary;
                promoted_primary = true;
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ProcessDataAnchor {
    pub git_repo_url: String,
    pub data_repo_branch: String,
    #[serde(default)]
    pub data_repo_head_sha: Option<String>,
}

/// Multi-repo anchor entry persisted in `.taskflow/context.json` and checkpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DataRepoAnchor {
    pub repo_id: String,
    pub mount_path: String,
    pub git_repo_url: String,
    pub branch: String,
    #[serde(default)]
    pub head_sha: Option<String>,
}

/// Per-repo runtime state persisted on Workspaces and reported by Agent heartbeats.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DataRepoRuntimeState {
    pub repo_id: String,
    pub mount_path: String,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub head_sha: Option<String>,
    #[serde(default)]
    pub dirty_count: u32,
    #[serde(default)]
    pub disk_used_mb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_warning: Option<String>,
}

/// Per-repo sealed commit reference stored on `MigrationOrder` during node migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SealedDataRepoRef {
    pub repo_id: String,
    pub mount_path: String,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub commit_sha: Option<String>,
    #[serde(default)]
    pub sync_policy: DataRepoSyncPolicy,
    #[serde(default)]
    pub auto_committed: bool,
    #[serde(default)]
    pub skipped_read_only: bool,
    #[serde(default)]
    pub dirty_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataRootConfig {
    pub path: String,
    #[serde(default = "default_data_root_priority")]
    pub priority: u32,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default = "default_min_free_mb")]
    pub min_free_mb: u64,
}

fn default_data_root_priority() -> u32 {
    100
}

fn default_min_free_mb() -> u64 {
    2048
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct DataRootInfo {
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub mount_point: String,
    #[serde(default)]
    pub total_mb: i64,
    #[serde(default)]
    pub available_mb: i64,
    #[serde(default)]
    pub writable: bool,
    #[serde(default)]
    pub priority: u32,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub active_workspace_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GitRepoSource {
    BuiltinManaged {
        #[serde(default = "default_base_ref")]
        base_ref: String,
    },
    External {
        repo_url: String,
        #[serde(default = "default_base_ref")]
        base_ref: String,
        #[serde(default)]
        credential_ref: Option<String>,
    },
}

impl Default for GitRepoSource {
    fn default() -> Self {
        Self::BuiltinManaged {
            base_ref: default_base_ref(),
        }
    }
}

fn default_base_ref() -> String {
    "master".to_string()
}

/// Cross-platform execution driver mode (Linux systemd + Windows Session 0 Service compatible).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecutionDriverMode {
    #[default]
    PtyConsole,
    StructuredIpc,
    AcpAgent,
}

impl ExecutionDriverMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PtyConsole => "PTY_CONSOLE",
            Self::StructuredIpc => "STRUCTURED_IPC",
            Self::AcpAgent => "ACP_AGENT",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "PTY_CONSOLE" => Some(Self::PtyConsole),
            "STRUCTURED_IPC" => Some(Self::StructuredIpc),
            "ACP_AGENT" => Some(Self::AcpAgent),
            _ => None,
        }
    }
}

/// Permission governance mode for ACP agent tool calls and filesystem writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AcpPermissionMode {
    #[default]
    AutoInWorkspace,
    ApproveWrites,
    ApproveAll,
    /// Strictly read-only mode used for isolated `review-*` verification subsessions.
    ReadOnly,
}

impl AcpPermissionMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AutoInWorkspace => "AUTO_IN_WORKSPACE",
            Self::ApproveWrites => "APPROVE_WRITES",
            Self::ApproveAll => "APPROVE_ALL",
            Self::ReadOnly => "READ_ONLY",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "AUTO_IN_WORKSPACE" => Some(Self::AutoInWorkspace),
            "APPROVE_WRITES" => Some(Self::ApproveWrites),
            "APPROVE_ALL" => Some(Self::ApproveAll),
            "READ_ONLY" | "READONLY" => Some(Self::ReadOnly),
            _ => None,
        }
    }
}

/// Session lifecycle mode for a TaskItem backed by an ACP persistent session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SessionMode {
    #[default]
    SingleTurn,
    MultiTurn,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnAttachmentRef {
    pub attachment_id: String,
    pub filename: String,
    pub mime_type: String,
    pub size_bytes: u64,
    /// Relative path under workspace temp dir, e.g. `chat-attachments/<upload_id>/<safe_name>` (legacy `tmp/chat-attachments/...` also tolerated on read).
    pub rel_path: String,
    pub sha256: String,
}

/// Metadata attached to a system-initiated guard auto-fix turn in MultiTurn ACP sessions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardAutoFixMeta {
    pub round: u8,
    pub max_rounds: u8,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_rule_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_turn_count: Option<u32>,
}

/// Metadata attached to a system-initiated review auto-remediation turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewAutoFixMeta {
    pub cycle_id: String,
    pub round: u8,
    pub max_rounds: u8,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocking_finding_ids: Vec<String>,
    #[serde(default)]
    pub p0_count: u32,
    #[serde(default)]
    pub p1_count: u32,
    #[serde(default)]
    pub p2_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_turn_count: Option<u32>,
}

/// Source trigger kind for a workspace automatic independent review cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceReviewSourceKind {
    ConsoleMultiturn,
    WorkTask,
}

impl WorkspaceReviewSourceKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ConsoleMultiturn => "CONSOLE_MULTITURN",
            Self::WorkTask => "WORK_TASK",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CONSOLE_MULTITURN" => Some(Self::ConsoleMultiturn),
            "WORK_TASK" => Some(Self::WorkTask),
            _ => None,
        }
    }
}

/// Persistent status machine for `WorkspaceReviewCycle` transaction barriers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceReviewCycleStatus {
    PendingReview,
    Reviewing,
    PendingRemediate,
    Remediating,
    Reverifying,
    Passed,
    AwaitingHuman,
    CancelledByUser,
    Failed,
}

impl WorkspaceReviewCycleStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PendingReview => "PENDING_REVIEW",
            Self::Reviewing => "REVIEWING",
            Self::PendingRemediate => "PENDING_REMEDIATE",
            Self::Remediating => "REMEDIATING",
            Self::Reverifying => "REVERIFYING",
            Self::Passed => "PASSED",
            Self::AwaitingHuman => "AWAITING_HUMAN",
            Self::CancelledByUser => "CANCELLED_BY_USER",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "PENDING_REVIEW" => Some(Self::PendingReview),
            "REVIEWING" => Some(Self::Reviewing),
            "PENDING_REMEDIATE" => Some(Self::PendingRemediate),
            "REMEDIATING" => Some(Self::Remediating),
            "REVERIFYING" => Some(Self::Reverifying),
            "PASSED" => Some(Self::Passed),
            "AWAITING_HUMAN" => Some(Self::AwaitingHuman),
            "CANCELLED_BY_USER" => Some(Self::CancelledByUser),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Passed | Self::CancelledByUser | Self::Failed)
    }

    pub fn is_in_flight(&self) -> bool {
        matches!(
            self,
            Self::PendingReview
                | Self::Reviewing
                | Self::PendingRemediate
                | Self::Remediating
                | Self::Reverifying
        )
    }

    pub fn is_blocking_queue(&self, barrier_released: bool) -> bool {
        self.is_in_flight() || (matches!(self, Self::AwaitingHuman) && !barrier_released)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReviewTriggerTier {
    Tier1,
    Tier2,
}

impl ReviewTriggerTier {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Tier1 => "TIER1",
            Self::Tier2 => "TIER2",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "TIER1" => Some(Self::Tier1),
            "TIER2" => Some(Self::Tier2),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReviewFindingSeverity {
    P0,
    P1,
    P2,
}

impl ReviewFindingSeverity {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::P0 => "P0",
            Self::P1 => "P1",
            Self::P2 => "P2",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "P0" => Some(Self::P0),
            "P1" => Some(Self::P1),
            "P2" => Some(Self::P2),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReviewVerdict {
    Lgtm,
    NeedsFix,
    Blocked,
}

impl ReviewVerdict {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Lgtm => "LGTM",
            Self::NeedsFix => "NEEDS_FIX",
            Self::Blocked => "BLOCKED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "LGTM" => Some(Self::Lgtm),
            "NEEDS_FIX" => Some(Self::NeedsFix),
            "BLOCKED" => Some(Self::Blocked),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewFinding {
    pub id: String,
    pub severity: ReviewFindingSeverity,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub file: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line_start: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line_end: Option<u32>,
    pub title: String,
    #[serde(default)]
    pub evidence: String,
    #[serde(default)]
    pub fix_hint: String,
    #[serde(default)]
    pub needs_human_decision: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks_auto_remediate_reason: Option<String>,
}

pub const MAX_REVIEW_SUPPLEMENTAL_NOTES_PER_CYCLE: usize = 32;
pub const MAX_REVIEW_SUPPLEMENTAL_NOTE_BYTES: usize = 8 * 1024;
pub const MAX_REVIEW_FINDING_DECISIONS_PER_CYCLE: usize = 64;
pub const MAX_REVIEW_FINDING_DECISION_OPINION_BYTES: usize = 4 * 1024;
pub const MAX_REVIEW_FINDING_DECISION_IDEMPOTENCY_KEY_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReviewFindingDecisionAction {
    ConfirmFix,
    Dismiss,
}

impl ReviewFindingDecisionAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ConfirmFix => "CONFIRM_FIX",
            Self::Dismiss => "DISMISS",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CONFIRM_FIX" => Some(Self::ConfirmFix),
            "DISMISS" => Some(Self::Dismiss),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewFindingDecision {
    pub finding_id: String,
    pub action: ReviewFindingDecisionAction,
    #[serde(default)]
    pub opinion: String,
    #[serde(default)]
    pub finding_title: String,
    #[serde(default)]
    pub round: u8,
    pub decided_at: String,
    #[serde(default = "default_review_finding_decision_revision")]
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub superseded: bool,
}

fn default_review_finding_decision_revision() -> u64 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewSupplementalNote {
    pub note_id: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<TurnAttachmentRef>,
    pub created_at: String,
    pub stage: String,
    #[serde(default)]
    pub delivered_live: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_session_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewRoundMetric {
    pub round: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<ReviewVerdict>,
    #[serde(default)]
    pub p0: u32,
    #[serde(default)]
    pub p1: u32,
    #[serde(default)]
    pub p2: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub finding_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceReviewCycle {
    pub cycle_id: String,
    pub workspace_id: String,
    pub source_kind: WorkspaceReviewSourceKind,
    pub source_task_id: String,
    pub source_item_id: String,
    pub source_session_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_draft_id: Option<String>,
    pub status: WorkspaceReviewCycleStatus,
    pub trigger_tier: ReviewTriggerTier,
    #[serde(default)]
    pub trigger_reasons: Vec<String>,
    #[serde(default)]
    pub review_base_commits: BTreeMap<String, String>,
    #[serde(default)]
    pub review_target_commits: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty_fingerprint_before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_review_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_review_session_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_remediate_item_id: Option<String>,
    #[serde(default)]
    pub remediate_round: u8,
    #[serde(default = "default_review_max_remediate_rounds")]
    pub max_remediate_rounds: u8,
    #[serde(default)]
    pub total_auto_rounds_used: u8,
    #[serde(default = "default_review_max_total_auto_rounds")]
    pub max_total_auto_rounds: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_verdict: Option<ReviewVerdict>,
    #[serde(default)]
    pub last_p0_count: u32,
    #[serde(default)]
    pub last_p1_count: u32,
    #[serde(default)]
    pub last_p2_count: u32,
    #[serde(default)]
    pub initial_p0_count: u32,
    #[serde(default)]
    pub initial_p1_count: u32,
    #[serde(default)]
    pub initial_p2_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub round_metrics: Vec<ReviewRoundMetric>,
    #[serde(default)]
    pub findings: Vec<ReviewFinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supplemental_notes: Vec<ReviewSupplementalNote>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub finding_decisions: Vec<ReviewFindingDecision>,
    #[serde(default)]
    pub barrier_released: bool,
    #[serde(default = "default_expected_epoch")]
    pub expected_epoch: i64,
    #[serde(default)]
    pub context_revision: i64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

fn default_review_max_remediate_rounds() -> u8 {
    0
}

fn default_review_max_total_auto_rounds() -> u8 {
    0
}

fn default_expected_epoch() -> i64 {
    1
}

/// Per-TaskItem configuration for `ExecutionDriverMode::AcpAgent`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpDriverConfig {
    #[serde(default = "default_acp_profile_id")]
    pub agent_profile: String,
    #[serde(default)]
    pub session_key: Option<String>,
    #[serde(default)]
    pub session_mode: SessionMode,
    #[serde(default)]
    pub permission_mode: AcpPermissionMode,
    #[serde(default)]
    pub prompt: String,
    #[serde(default)]
    pub extra_args: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub thought_level: Option<String>,
    #[serde(default)]
    pub agent_name: Option<String>,
    #[serde(default)]
    pub attachments: Vec<TurnAttachmentRef>,
    #[serde(default)]
    pub system_context: Option<String>,
    #[serde(default)]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guard_auto_fix: Option<GuardAutoFixMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_auto_fix: Option<ReviewAutoFixMeta>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub review_format_repair: bool,
}

pub fn default_acp_profile_id() -> String {
    "agy".to_string()
}

impl Default for AcpDriverConfig {
    fn default() -> Self {
        Self {
            agent_profile: default_acp_profile_id(),
            session_key: None,
            session_mode: SessionMode::SingleTurn,
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: String::new(),
            extra_args: Vec::new(),
            model: None,
            thought_level: None,
            agent_name: None,
            attachments: Vec::new(),
            system_context: None,
            turn_id: None,
            guard_auto_fix: None,
            review_auto_fix: None,
            review_format_repair: false,
        }
    }
}

fn default_metadata_version() -> i64 {
    1
}

fn default_tier0_charter_files() -> Vec<String> {
    Vec::new()
}

fn default_tier2_index_files() -> Vec<String> {
    vec!["README.md".to_string()]
}

fn default_reanchor_turn_interval() -> u32 {
    10
}

fn default_reanchor_delta_bytes() -> u64 {
    131_072
}

fn default_weight_t0() -> u8 {
    100
}

fn default_weight_t1() -> u8 {
    80
}

fn default_weight_t2() -> u8 {
    50
}

fn default_weight_t3() -> u8 {
    10
}

fn default_feature_weight() -> u8 {
    80
}

/// Configurable global tier weights preserving T0 > T1 > T2 > T3 ordering.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextTierWeights {
    #[serde(default = "default_weight_t0")]
    pub t0: u8,
    #[serde(default = "default_weight_t1")]
    pub t1: u8,
    #[serde(default = "default_weight_t2")]
    pub t2: u8,
    #[serde(default = "default_weight_t3")]
    pub t3: u8,
}

impl Default for ContextTierWeights {
    fn default() -> Self {
        Self {
            t0: default_weight_t0(),
            t1: default_weight_t1(),
            t2: default_weight_t2(),
            t3: default_weight_t3(),
        }
    }
}

/// Per-feature context mapping inside T1 so active tasks pull only relevant specs & test guards.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FeatureContextEntry {
    pub feature_key: String,
    #[serde(default)]
    pub match_keywords: Vec<String>,
    #[serde(default)]
    pub spec_files: Vec<String>,
    #[serde(default)]
    pub test_commands: Vec<String>,
    #[serde(default = "default_feature_weight")]
    pub weight: u8,
    #[serde(default)]
    pub locked: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repo_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub path_prefixes: Vec<String>,
}

impl Default for FeatureContextEntry {
    fn default() -> Self {
        Self {
            feature_key: String::new(),
            match_keywords: Vec::new(),
            spec_files: Vec::new(),
            test_commands: Vec::new(),
            weight: default_feature_weight(),
            locked: false,
            repo_ids: Vec::new(),
            path_prefixes: Vec::new(),
        }
    }
}

/// Normalizes a workspace/data relative path or prefix for boundary-safe prefix matching.
fn normalize_rel_prefix_token(raw: &str) -> String {
    raw.trim()
        .replace('\\', "/")
        .split('/')
        .filter_map(|seg| {
            let t = seg.trim();
            (!t.is_empty() && t != ".").then(|| t.to_ascii_lowercase())
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Checks whether a candidate path matches a configured directory/file `prefix` on a slash boundary.
pub fn path_matches_prefix(path: &str, prefix: &str) -> bool {
    let p = normalize_rel_prefix_token(path);
    let pref = normalize_rel_prefix_token(prefix);
    if p.is_empty() || pref.is_empty() {
        return false;
    }
    p == pref || (p.starts_with(&pref) && p.as_bytes().get(pref.len()) == Some(&b'/'))
}

fn is_path_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')
}

/// Matches a directory/file path prefix inside lowercased text, normalizing Windows backslashes
/// and enforcing path-token boundaries so `crates/taskflow-agent` does not false-match
/// `crates/taskflow-agent-mods/src/lib.rs`.
pub fn path_prefix_matches_text(haystack_lower: &str, prefix: &str) -> bool {
    let pref = normalize_rel_prefix_token(prefix);
    if pref.is_empty() {
        return false;
    }
    let hay = haystack_lower.replace('\\', "/").to_ascii_lowercase();
    let hbytes = hay.as_bytes();
    hay.match_indices(&pref).any(|(start, _)| {
        let left_ok =
            start == 0 || (!is_path_token_byte(hbytes[start - 1]) && hbytes[start - 1] != b'/');
        let end = start + pref.len();
        let right_ok =
            end == hbytes.len() || hbytes[end] == b'/' || !is_path_token_byte(hbytes[end]);
        left_ok && right_ok
    })
}

/// Matches a feature keyword against a lowercased haystack.
/// Any keyword starting or ending with ASCII alphanumeric enforces ASCII alphanumeric boundaries
/// (including mixed CJK+ASCII keywords like `"ui优化"` / `"前端ui"`) so short tokens never false-match
/// inside larger identifiers.
pub fn keyword_matches_text(haystack_lower: &str, keyword: &str) -> bool {
    let k = keyword.trim().to_lowercase();
    if k.is_empty() {
        return false;
    }
    let bytes = k.as_bytes();
    if bytes[0].is_ascii_alphanumeric() || bytes[bytes.len() - 1].is_ascii_alphanumeric() {
        let need_left = bytes[0].is_ascii_alphanumeric();
        let need_right = bytes[bytes.len() - 1].is_ascii_alphanumeric();
        let hbytes = haystack_lower.as_bytes();
        return haystack_lower.match_indices(&k).any(|(start, _)| {
            let left_ok = !need_left || start == 0 || !hbytes[start - 1].is_ascii_alphanumeric();
            let end = start + k.len();
            let right_ok =
                !need_right || end == hbytes.len() || !hbytes[end].is_ascii_alphanumeric();
            left_ok && right_ok
        });
    }
    haystack_lower.contains(&k)
}

/// Strips platform-generated L0 draft dispatch template boilerplate while preserving the
/// user-authored title, tags, summary, and raw body for T1 feature routing.
fn strip_draft_dispatch_boilerplate(raw: &str) -> String {
    let mut out = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim_start();
        let trimmed_all = trimmed.trim_end();
        if let Some(after_head) = trimmed.strip_prefix("【来自 L0 临时草案 ") {
            if let Some(end_idx) = after_head.find('】') {
                let rest = after_head[end_idx + '】'.len_utf8()..].trim();
                if !rest.is_empty() {
                    out.push(rest);
                }
            }
            continue;
        }
        if matches!(
            trimmed_all,
            "已交接工作区文件清单（相对工作区根目录）："
                | "提示：请先查看上述已交接的图片附件，再结合需求与代码上下文执行。"
                | "注意：目标工作区为外部 Git 仓库，以下附件已保留在 Control 控制台供人工按需下载，工作区本地目录中不会自动生成："
        ) {
            continue;
        }
        if let Some(path_rest) = trimmed
            .strip_prefix("草案归档说明文件路径：")
            .or_else(|| trimmed.strip_prefix("- 草案文档路径："))
            && path_rest
                .trim()
                .trim_matches('`')
                .trim()
                .as_bytes()
                .get(..11)
                .is_some_and(|b| b.eq_ignore_ascii_case(b"drafts/drf-"))
        {
            continue;
        }
        if let Some(list_item) = trimmed.strip_prefix("- ")
            && list_item
                .trim_start()
                .as_bytes()
                .get(..11)
                .is_some_and(|b| b.eq_ignore_ascii_case(b"drafts/drf-"))
        {
            continue;
        }
        if let Some(cat_rest) = trimmed.strip_prefix("分类：") {
            if let Some(tag_idx) = cat_rest.find("标签：") {
                let tags = cat_rest[tag_idx + "标签：".len()..].trim();
                if !tags.is_empty() {
                    out.push(tags);
                }
            }
            continue;
        }
        if let Some(orig_rest) = trimmed
            .strip_prefix("原始记录全文：")
            .or_else(|| trimmed.strip_prefix("原始记录（只读留存）："))
            .or_else(|| trimmed.strip_prefix("原始需求全文参考："))
        {
            let rest = orig_rest.trim();
            if !rest.is_empty() {
                out.push(rest);
            }
            continue;
        }
        out.push(line);
    }
    out.join("\n")
}

/// Strips HTTP(S) URLs, platform draft-dispatch boilerplate, and TaskFlow entity ID tokens
/// (`WS-*`, `TSK-*`, `ITM-*`, `DRF-*`, `RCY-*`, `SUB-*`) before keyword matching so URL segments
/// like `/console`, dispatch wrappers like `【来自 L0 临时草案 ...】`, or entity prefixes like
/// `WS-` do not falsely trigger unrelated T1 features.
pub fn sanitize_prompt_for_feature_routing(raw: &str) -> String {
    let raw = strip_draft_dispatch_boilerplate(raw);
    let mut out = String::with_capacity(raw.len());
    let chars: Vec<(usize, char)> = raw.char_indices().collect();
    let mut i = 0usize;
    while i < chars.len() {
        let (byte_pos, ch) = chars[i];
        let rest = &raw[byte_pos..];
        let is_http = rest
            .as_bytes()
            .get(..7)
            .is_some_and(|b| b.eq_ignore_ascii_case(b"http://"))
            || rest
                .as_bytes()
                .get(..8)
                .is_some_and(|b| b.eq_ignore_ascii_case(b"https://"));
        if is_http && (i == 0 || !chars[i - 1].1.is_ascii_alphanumeric()) {
            out.push(' ');
            while i < chars.len() {
                let c = chars[i].1;
                if !c.is_ascii()
                    || c.is_ascii_whitespace()
                    || matches!(
                        c,
                        '"' | '\'' | '<' | '>' | ')' | ']' | '}' | ',' | ';' | '`' | '|'
                    )
                {
                    break;
                }
                i += 1;
            }
            continue;
        }
        let left_ok = i == 0 || !chars[i - 1].1.is_ascii_alphanumeric();
        if left_ok && matches!(ch.to_ascii_lowercase(), 'w' | 't' | 'i' | 'd' | 'r' | 's') {
            let rest_low_prefix_len = ["ws-", "tsk-", "itm-", "drf-", "rcy-", "sub-"]
                .iter()
                .find_map(|pref| {
                    (rest.len() >= pref.len() + 4
                        && rest
                            .as_bytes()
                            .get(..pref.len())
                            .is_some_and(|head| head.eq_ignore_ascii_case(pref.as_bytes())))
                    .then_some(pref.len())
                });
            if let Some(plen) = rest_low_prefix_len {
                let mut j = i + plen;
                let mut suffix_len = 0usize;
                while j < chars.len() {
                    let c = chars[j].1;
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        suffix_len += 1;
                        j += 1;
                    } else {
                        break;
                    }
                }
                let right_ok = j >= chars.len() || !chars[j].1.is_ascii_alphanumeric();
                if suffix_len >= 4 && right_ok {
                    out.push(' ');
                    i = j;
                    continue;
                }
            }
        }
        out.push(ch);
        i += 1;
    }
    out
}

/// Returns true when a token is purely a version marker such as `v1`, `v1.0`, or `V2.12.3`.
pub fn is_version_only_feature_token(raw: &str) -> bool {
    let low = raw.trim().to_ascii_lowercase();
    if let Some(rest) = low.strip_prefix('v') {
        !rest.is_empty()
            && rest.chars().all(|c| c.is_ascii_digit() || c == '.')
            && rest.chars().any(|c| c.is_ascii_digit())
    } else {
        false
    }
}

/// Identifies overly broad single-token, truncated, or version-only feature keywords that cause cross-domain false triggers.
pub fn is_noisy_generic_feature_keyword(kw: &str) -> bool {
    let trimmed = kw.trim();
    if trimmed.contains("...") || trimmed.contains('…') || is_version_only_feature_token(trimmed)
    {
        return true;
    }
    matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "workspace"
            | "ws"
            | "pages"
            | "工作区"
            | "code"
            | "代码"
            | "scope"
            | "范围"
            | "list"
            | "列表"
            | "model"
            | "模型"
            | "test"
            | "测试"
            | "bug"
            | "fix"
            | "修复"
            | "优化"
            | "update"
            | "更新"
            | "file"
            | "文件"
            | "error"
            | "错误"
            | "task"
            | "任务"
            | "item"
            | "check"
            | "检查"
            | "data"
            | "数据"
            | "整理"
            | "清单"
            | "回收"
            | "刷新"
            | "platform"
            | "management"
            | "application"
            | "modules"
            | "module"
            | "service"
            | "services"
            | "system"
            | "common"
            | "config"
            | "setting"
            | "settings"
            | "acp"
            | "平台"
            | "管理"
            | "应用"
            | "模块"
            | "服务"
            | "系统"
    )
}

/// Post-turn automatic context organization mode configured per workspace manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ContextAutoRefreshPolicy {
    Off,
    #[default]
    Deterministic,
    HybridLlm,
}

impl ContextAutoRefreshPolicy {
    pub fn is_default(&self) -> bool {
        matches!(self, Self::Deterministic)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Deterministic => "DETERMINISTIC",
            Self::HybridLlm => "HYBRID_LLM",
        }
    }
}

/// Reviewable new-feature proposal surfaced after a FEATURE turn when no existing feature matched.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingFeatureProposal {
    #[serde(default)]
    pub entry: FeatureContextEntry,
    #[serde(default)]
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence_paths: Vec<String>,
    #[serde(default)]
    pub proposed_at: String,
}

/// Semantic classification of a completed turn's primary work kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TurnChangeKind {
    Feature,
    Bugfix,
    RefactorOps,
    ResearchQa,
}

impl TurnChangeKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Feature => "FEATURE",
            Self::Bugfix => "BUGFIX",
            Self::RefactorOps => "REFACTOR_OPS",
            Self::ResearchQa => "RESEARCH_QA",
        }
    }

    pub fn parse_tolerant(raw: &str) -> Option<Self> {
        let norm: String = raw
            .trim()
            .split(|c: char| c.is_ascii_whitespace() || matches!(c, '-' | '/' | '_'))
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_uppercase())
            .collect::<Vec<_>>()
            .join("_");
        match norm.as_str() {
            "FEATURE" | "FEAT" | "NEW_FEATURE" => Some(Self::Feature),
            "BUGFIX" | "BUG_FIX" | "FIX" | "HOTFIX" => Some(Self::Bugfix),
            "REFACTOR_OPS" | "REFACTOR" | "OPS" | "MAINTENANCE" | "CHORE" | "SYNC" | "DEPLOY" => {
                Some(Self::RefactorOps)
            }
            "RESEARCH_QA" | "RESEARCH" | "QA" | "AUDIT" | "REVIEW" | "QUESTION" => {
                Some(Self::ResearchQa)
            }
            _ => None,
        }
    }
}

/// Deserializes an optional [`TurnChangeKind`] tolerantly so alias strings,
/// unknown/future variants, or non-string placeholders never abort decoding the
/// enclosing [`TurnHarvestRecord`] or preview item.
pub fn deserialize_tolerant_turn_change_kind<'de, D>(
    deserializer: D,
) -> Result<Option<TurnChangeKind>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        Some(serde_json::Value::String(s)) => TurnChangeKind::parse_tolerant(&s),
        _ => None,
    })
}

/// Normalizes ASCII whitespace runs into single spaces and lowercases a shell command string.
pub fn normalize_shell_cmd_whitespace(cmd: &str) -> String {
    cmd.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

/// Splits a shell command string on unquoted `;` and `&&` separators while preserving
/// quoted segments and backslash escapes intact.
pub fn split_shell_subcommands(cmd: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let chars: Vec<char> = cmd.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        if escaped {
            cur.push(ch);
            escaped = false;
            i += 1;
            continue;
        }
        if ch == '\\' && !in_single {
            cur.push(ch);
            escaped = true;
            i += 1;
            continue;
        }
        if ch == '\'' && !in_double {
            in_single = !in_single;
            cur.push(ch);
            i += 1;
            continue;
        }
        if ch == '"' && !in_single {
            in_double = !in_double;
            cur.push(ch);
            i += 1;
            continue;
        }
        if !in_single && !in_double {
            if ch == ';' {
                let norm = normalize_shell_cmd_whitespace(&cur);
                if !norm.is_empty() {
                    parts.push(norm);
                }
                cur.clear();
                i += 1;
                continue;
            }
            if ch == '&' && i + 1 < chars.len() && chars[i + 1] == '&' {
                let norm = normalize_shell_cmd_whitespace(&cur);
                if !norm.is_empty() {
                    parts.push(norm);
                }
                cur.clear();
                i += 2;
                continue;
            }
        }
        cur.push(ch);
        i += 1;
    }
    let norm = normalize_shell_cmd_whitespace(&cur);
    if !norm.is_empty() {
        parts.push(norm);
    }
    parts
}

/// Stratified T0–T3 workspace context manifest & re-anchor cadence configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceContextManifest {
    #[serde(default = "default_tier0_charter_files")]
    pub tier0_charter_files: Vec<String>,
    #[serde(default = "default_tier2_index_files")]
    pub tier2_index_files: Vec<String>,
    #[serde(default)]
    pub feature_context_map: Vec<FeatureContextEntry>,
    #[serde(default = "default_reanchor_turn_interval")]
    pub reanchor_turn_interval: u32,
    #[serde(default = "default_reanchor_delta_bytes")]
    pub reanchor_delta_bytes: u64,
    #[serde(default)]
    pub tier_weights: ContextTierWeights,
    #[serde(default)]
    pub charter_notes: Vec<String>,
    #[serde(default)]
    pub pinned_t2_notes: Vec<String>,
    #[serde(default)]
    pub tier3_archive_files: Vec<String>,
    #[serde(default)]
    pub locked_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_refreshed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_refresh_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_auto_calibrated_at: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub drift_hints: Vec<String>,
    #[serde(default, skip_serializing_if = "ContextAutoRefreshPolicy::is_default")]
    pub auto_refresh_policy: ContextAutoRefreshPolicy,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_feature_proposals: Vec<PendingFeatureProposal>,
}

impl Default for WorkspaceContextManifest {
    fn default() -> Self {
        Self {
            tier0_charter_files: default_tier0_charter_files(),
            tier2_index_files: default_tier2_index_files(),
            feature_context_map: Vec::new(),
            reanchor_turn_interval: default_reanchor_turn_interval(),
            reanchor_delta_bytes: default_reanchor_delta_bytes(),
            tier_weights: ContextTierWeights::default(),
            charter_notes: Vec::new(),
            pinned_t2_notes: Vec::new(),
            tier3_archive_files: Vec::new(),
            locked_paths: Vec::new(),
            last_refreshed_at: None,
            last_refresh_mode: None,
            last_auto_calibrated_at: None,
            drift_hints: Vec::new(),
            auto_refresh_policy: ContextAutoRefreshPolicy::default(),
            pending_feature_proposals: Vec::new(),
        }
    }
}

/// Deterministic composite key used across Control preview and Agent prune/dedup for `shared_facts.recent_deliveries`.
pub fn recent_delivery_composite_key(
    task_id: &str,
    item_id: &str,
    session_key: &str,
    turn_count: u64,
    updated_at: &str,
) -> String {
    format!("{task_id}|{item_id}|{session_key}|{turn_count}|{updated_at}")
}

/// Detects empty summaries or transient network/error placeholder entries recorded without a structured harvest alignment.
pub fn is_error_placeholder_delivery_summary(summary: &str, goal_alignment: Option<&str>) -> bool {
    let trimmed = summary.trim();
    if trimmed.is_empty() {
        return true;
    }
    if goal_alignment
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_some()
    {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.contains("there was a network issue connecting to the server") {
        return true;
    }
    if trimmed.chars().count() < 240 {
        if (trimmed.starts_with("⚠ ") || trimmed.starts_with("⚠"))
            && (lower.contains("network")
                || lower.contains("timeout")
                || lower.contains("try again")
                || lower.contains("connection")
                || lower.contains("failed")
                || lower.contains("error"))
        {
            return true;
        }
        if lower.starts_with("[error]")
            || lower.starts_with("error:")
            || lower.starts_with("request timed out")
        {
            return true;
        }
    }
    false
}

/// Prunes explicitly selected `recent_deliveries` entries and optionally removes empty, error-placeholder, and duplicate `(task_id, summary)` records.
pub fn prune_and_rebuild_recent_deliveries(
    shared_facts: &mut Value,
    prune_keys: &[String],
    dedup_rebuild: bool,
) -> usize {
    let Some(obj) = shared_facts.as_object_mut() else {
        return 0;
    };
    let Some(arr) = obj
        .get("recent_deliveries")
        .and_then(Value::as_array)
        .cloned()
    else {
        return 0;
    };
    let orig_len = arr.len();
    let prune_set: std::collections::HashSet<&str> = prune_keys
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();

    let mut kept = Vec::with_capacity(orig_len);
    for entry in arr {
        let task_id = entry.get("task_id").and_then(Value::as_str).unwrap_or("");
        let item_id = entry.get("item_id").and_then(Value::as_str).unwrap_or("");
        let session_key = entry
            .get("session_key")
            .and_then(Value::as_str)
            .unwrap_or("");
        let turn_count = entry.get("turn_count").and_then(Value::as_u64).unwrap_or(0);
        let updated_at = entry
            .get("updated_at")
            .and_then(Value::as_str)
            .unwrap_or("");
        let composite =
            recent_delivery_composite_key(task_id, item_id, session_key, turn_count, updated_at);
        if prune_set.contains(composite.trim()) {
            continue;
        }
        let summary = entry
            .get("summary")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let goal_alignment = entry.get("goal_alignment").and_then(Value::as_str);
        if dedup_rebuild && is_error_placeholder_delivery_summary(summary, goal_alignment) {
            continue;
        }
        kept.push(entry);
    }

    if dedup_rebuild {
        // Keep the latest entry for any identical (task_id, summary) pair.
        let mut seen = std::collections::HashSet::new();
        let mut dedup_rev = Vec::with_capacity(kept.len());
        for entry in kept.into_iter().rev() {
            let tid = entry
                .get("task_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let sum = entry
                .get("summary")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if seen.insert((tid, sum)) {
                dedup_rev.push(entry);
            }
        }
        dedup_rev.reverse();
        kept = dedup_rev;
    }

    let pruned_count = orig_len.saturating_sub(kept.len());
    obj.insert("recent_deliveries".to_string(), Value::Array(kept));
    pruned_count
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct TurnHarvestDeliverables {
    #[serde(default)]
    pub workspace_docs: Vec<String>,
    #[serde(default)]
    pub data_repo_commit: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub data_repo_commits: BTreeMap<String, String>,
    #[serde(default)]
    pub release_tag: Option<String>,
}

/// Structured cross-workspace leftover handoff draft emitted optionally in `taskflow-harvest`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TurnHandoffDraftItem {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub reason_outside_workspace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_workspace_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub action_items: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<TaskPriority>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<crate::drafts::DraftKind>,
}

/// Structured end-of-turn harvest extracted by Agent from `taskflow-harvest` block or `FINAL_SEGMENT`.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct TurnHarvestRecord {
    #[serde(default)]
    pub scope: Option<String>,
    /// `"PASS"` | `"INTENTIONAL_CHANGE"` | `"PARTIAL"` | `"BLOCKED"`
    #[serde(default)]
    pub goal_alignment: Option<String>,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub deliverables: TurnHarvestDeliverables,
    #[serde(default)]
    pub verification: Vec<String>,
    #[serde(default)]
    pub open_items: Vec<String>,
    /// `"STRUCTURED_BLOCK"` | `"FINAL_SEGMENT"`
    #[serde(default)]
    pub source_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_verdict: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity_counts: Option<crate::governance::ReviewSeverityCounts>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_tolerant_turn_change_kind"
    )]
    pub change_kind: Option<TurnChangeKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_human_action: Option<crate::todos::TurnHumanActionNotice>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handoff_drafts: Vec<TurnHandoffDraftItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegated_subsessions: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HarvestAuditLevel {
    #[default]
    Healthy,
    Attention,
    Drift,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HarvestAuditCheckItem {
    pub key: String,
    pub title: String,
    /// `"OK"` | `"INFO"` | `"WARN"` | `"SKIPPED"`
    pub status: String,
    pub summary: String,
    #[serde(default)]
    pub details: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceHarvestAuditReport {
    pub workspace_id: String,
    pub level: HarvestAuditLevel,
    pub audited_at: String,
    #[serde(default)]
    pub cached: bool,
    #[serde(default)]
    pub node_online: bool,
    #[serde(default)]
    pub pending_dispatched_drafts: u32,
    #[serde(default)]
    pub awaiting_review_drafts: u32,
    #[serde(default)]
    pub tmp_reclaimable_bytes: u64,
    #[serde(default)]
    pub tmp_cache_bytes: u64,
    #[serde(default)]
    pub checks: Vec<HarvestAuditCheckItem>,
}

/// Sanitize a persistent session key into a safe `[A-Za-z0-9_-]{1,48}` filename stem.
pub fn sanitize_session_key(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(48)
        .collect();
    if cleaned.is_empty() {
        "main".to_string()
    } else {
        cleaned
    }
}

/// Advertised ACP agent profile capability reported by a worker node.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct AgentProfileInfo {
    pub id: String,
    pub name: String,
    #[serde(default = "default_acp_driver_label")]
    pub driver: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub available: bool,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub default_permission_mode: AcpPermissionMode,
    #[serde(default)]
    pub load_session: bool,
    #[serde(default)]
    pub resume_session: bool,
    #[serde(default)]
    pub embedded_context: bool,
    #[serde(default)]
    pub steering_supported: bool,
    #[serde(default)]
    pub provider_injection_supported: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_workorch: bool,
}

fn default_acp_driver_label() -> String {
    "ACP_AGENT".to_string()
}

/// Interaction timeout governance policy when a TaskItem awaits input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "policy", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InteractionTimeoutPolicy {
    #[default]
    KeepWaiting,
    AutoSelectDefault {
        after_secs: u64,
    },
    PauseAndUnbind {
        after_secs: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceStatus {
    #[default]
    Unbound,
    Active,
    AwaitingInput,
    Idle,
    Migrating,
    Paused,
    Blocked,
    Completed,
}

impl WorkspaceStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Unbound => "UNBOUND",
            Self::Active => "ACTIVE",
            Self::AwaitingInput => "AWAITING_INPUT",
            Self::Idle => "IDLE",
            Self::Migrating => "MIGRATING",
            Self::Paused => "PAUSED",
            Self::Blocked => "BLOCKED",
            Self::Completed => "COMPLETED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "UNBOUND" => Some(Self::Unbound),
            "ACTIVE" => Some(Self::Active),
            "AWAITING_INPUT" => Some(Self::AwaitingInput),
            "IDLE" => Some(Self::Idle),
            "MIGRATING" => Some(Self::Migrating),
            "PAUSED" => Some(Self::Paused),
            "BLOCKED" => Some(Self::Blocked),
            "COMPLETED" => Some(Self::Completed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskStatus {
    #[default]
    Pending,
    InProgress,
    AwaitingInput,
    Paused,
    Completed,
    Failed,
}

impl TaskStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::InProgress => "IN_PROGRESS",
            Self::AwaitingInput => "AWAITING_INPUT",
            Self::Paused => "PAUSED",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "PENDING" => Some(Self::Pending),
            "IN_PROGRESS" => Some(Self::InProgress),
            "AWAITING_INPUT" => Some(Self::AwaitingInput),
            "PAUSED" => Some(Self::Paused),
            "COMPLETED" => Some(Self::Completed),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskItemStatus {
    #[default]
    Pending,
    Ready,
    Running,
    AwaitingInput,
    SessionIdle,
    Paused,
    Completed,
    Failed,
    Skipped,
}

impl TaskItemStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Ready => "READY",
            Self::Running => "RUNNING",
            Self::AwaitingInput => "AWAITING_INPUT",
            Self::SessionIdle => "SESSION_IDLE",
            Self::Paused => "PAUSED",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Skipped => "SKIPPED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "PENDING" => Some(Self::Pending),
            "READY" => Some(Self::Ready),
            "RUNNING" => Some(Self::Running),
            "AWAITING_INPUT" => Some(Self::AwaitingInput),
            "SESSION_IDLE" => Some(Self::SessionIdle),
            "PAUSED" => Some(Self::Paused),
            "COMPLETED" => Some(Self::Completed),
            "FAILED" => Some(Self::Failed),
            "SKIPPED" => Some(Self::Skipped),
            _ => None,
        }
    }

    pub fn is_satisfied_dependency(&self) -> bool {
        matches!(self, Self::Completed | Self::Skipped)
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Skipped)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceAction {
    Start,
    Pause,
    Resume,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskItemAction {
    Start,
    Pause,
    Resume,
    Retry,
    Skip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CommitReason {
    Init,
    #[default]
    PeriodicSafepoint,
    IdleSuspend,
    InteractionTimeout,
    NodeQuiesce,
    PreMigrateFinal,
    TaskOutcome,
    FinalComplete,
    ManualEdit,
}

impl CommitReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Init => "INIT",
            Self::PeriodicSafepoint => "PERIODIC_SAFEPOINT",
            Self::IdleSuspend => "IDLE_SUSPEND",
            Self::InteractionTimeout => "INTERACTION_TIMEOUT",
            Self::NodeQuiesce => "NODE_QUIESCE",
            Self::PreMigrateFinal => "PRE_MIGRATE_FINAL",
            Self::TaskOutcome => "TASK_OUTCOME",
            Self::FinalComplete => "FINAL_COMPLETE",
            Self::ManualEdit => "MANUAL_EDIT",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "INIT" => Some(Self::Init),
            "PERIODIC_SAFEPOINT" => Some(Self::PeriodicSafepoint),
            "IDLE_SUSPEND" => Some(Self::IdleSuspend),
            "INTERACTION_TIMEOUT" => Some(Self::InteractionTimeout),
            "NODE_QUIESCE" => Some(Self::NodeQuiesce),
            "PRE_MIGRATE_FINAL" => Some(Self::PreMigrateFinal),
            "TASK_OUTCOME" => Some(Self::TaskOutcome),
            "FINAL_COMPLETE" => Some(Self::FinalComplete),
            "MANUAL_EDIT" => Some(Self::ManualEdit),
            _ => None,
        }
    }
}

/// Non-persisted runtime transition state surfaced while a workspace sits at DB `IDLE`
/// between turns, during review evaluation/execution, or while dispatching the next queued task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspacePendingTransition {
    EvaluatingReview,
    PendingReview,
    Reviewing,
    Remediating,
    AwaitingReviewDecision,
    SwitchingTask,
}

impl WorkspacePendingTransition {
    pub fn from_blocking_review_cycle(cycle: &WorkspaceReviewCycle) -> Option<Self> {
        if !cycle.status.is_blocking_queue(cycle.barrier_released) {
            return None;
        }
        match cycle.status {
            WorkspaceReviewCycleStatus::PendingReview => Some(Self::PendingReview),
            WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying => {
                Some(Self::Reviewing)
            }
            WorkspaceReviewCycleStatus::PendingRemediate
            | WorkspaceReviewCycleStatus::Remediating => Some(Self::Remediating),
            WorkspaceReviewCycleStatus::AwaitingHuman => Some(Self::AwaitingReviewDecision),
            WorkspaceReviewCycleStatus::Passed
            | WorkspaceReviewCycleStatus::CancelledByUser
            | WorkspaceReviewCycleStatus::Failed => None,
        }
    }
}

/// L1: Fixed Workspace (exclusive single-node binding & atomic migration unit).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workspace {
    pub workspace_id: String,
    pub name: String,
    #[serde(default)]
    pub work_dir: String,
    pub owner_group: String,
    pub common_goal: String,
    pub retention_policy: WorkspaceRetentionPolicy,
    pub git_source: GitRepoSource,
    pub default_input_timeout: InteractionTimeoutPolicy,
    pub allow_auto_plan_mutation: bool,
    pub priority: TaskPriority,
    pub required_slots: u32,
    pub disk_quota_mb: u64,
    pub affinity_tags: Vec<String>,
    #[serde(default)]
    pub routing_keywords: Vec<String>,
    pub status: WorkspaceStatus,
    pub assigned_node_id: Option<String>,
    pub current_epoch: i64,
    pub instance_token: Option<String>,
    pub context_revision: i64,
    pub head_state_id: Option<String>,
    pub head_commit_sha: Option<String>,
    pub context_digest_sha256: Option<String>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub active_data_dir: Option<String>,
    #[serde(default)]
    pub data_repo_branch: Option<String>,
    #[serde(default)]
    pub data_repo_head_sha: Option<String>,
    #[serde(default)]
    pub data_repo_dirty_count: u32,
    #[serde(default)]
    pub data_disk_used_mb: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repos_state: Vec<DataRepoRuntimeState>,
    #[serde(default)]
    pub node_synced_commit_sha: Option<String>,
    #[serde(default)]
    pub resource_bundle_digest: Option<String>,
    #[serde(default)]
    pub node_synced_resource_digest: Option<String>,
    #[serde(default)]
    pub shared_context_digest: Option<String>,
    #[serde(default)]
    pub node_synced_shared_context_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_acp_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_llm_endpoint_resource_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub acp_llm_extra_endpoint_resource_ids: Vec<String>,
    #[serde(default)]
    pub default_acp_model: Option<String>,
    #[serde(default)]
    pub default_acp_thought_level: Option<String>,
    pub active_task_id: Option<String>,
    pub active_item_id: Option<String>,
    pub pending_interaction: Option<PendingInteraction>,
    pub last_error: Option<String>,
    #[serde(default)]
    pub runtime_seq: u64,
    #[serde(default = "default_metadata_version")]
    pub metadata_version: i64,
    #[serde(default)]
    pub context_manifest: Option<WorkspaceContextManifest>,
    #[serde(default)]
    pub governance_policy_revision: i64,
    #[serde(default)]
    pub last_harvest_audit: Option<WorkspaceHarvestAuditReport>,
    #[serde(default)]
    pub last_harvest_audited_at: Option<String>,
    #[serde(default)]
    pub last_reviewed_commits: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_review_override: Option<crate::governance::WorkspaceAutoReviewOverride>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migrated_out_meta: Option<crate::portability::MigratedOutMeta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub portability_pending_creds: Vec<crate::portability::PortabilityPendingCredential>,
    #[serde(default)]
    pub activating: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_transition: Option<WorkspacePendingTransition>,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

/// L2: Stage Goal Task (belongs to a single Workspace).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkTask {
    pub task_id: String,
    pub workspace_id: String,
    pub seq_order: u32,
    pub name: String,
    pub goal_description: String,
    pub priority: TaskPriority,
    pub status: TaskStatus,
    pub progress_pct: u8,
    pub task_params: Value,
    pub created_at: String,
    pub updated_at: String,
    pub completed_at: Option<String>,
}

/// L3: Concrete Execution Item (strictly serial within a Workspace, evolving shared context).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskItem {
    pub item_id: String,
    pub task_id: String,
    pub workspace_id: String,
    pub step_index: u32,
    pub depends_on: Vec<String>,
    pub name: String,
    pub exec_type: String,
    pub driver_mode: ExecutionDriverMode,
    #[serde(default)]
    pub driver_config: Option<Value>,
    pub exec_command: String,
    pub quiesce_hook_cmd: Option<String>,
    pub env_overrides: BTreeMap<String, String>,
    pub resumable: bool,
    pub cross_platform: bool,
    pub status: TaskItemStatus,
    pub progress_pct: u8,
    pub structured_outcome: Option<Value>,
    #[serde(default)]
    pub turn_harvest: Option<TurnHarvestRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guard_runs: Vec<crate::governance::GuardRunEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_acknowledged_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_ack_note: Option<String>,
    pub last_error: Option<String>,
    pub started_at: Option<String>,
    pub updated_at: String,
    pub completed_at: Option<String>,
}

impl TaskItem {
    /// Whether this item is eligible for automatic background recovery dispatch when its
    /// hosting workspace is `IDLE`. Defaults to `true` unless `driver_config.auto_dispatch`
    /// is explicitly set to `false` (e.g. a draft queued with `trigger_immediately = false`).
    pub fn is_auto_dispatch_enabled(&self) -> bool {
        self.driver_config
            .as_ref()
            .and_then(|v| v.get("auto_dispatch"))
            .and_then(Value::as_bool)
            .unwrap_or(true)
    }

    /// Parse `driver_config` into an `AcpDriverConfig` when `driver_mode == AcpAgent`.
    pub fn acp_driver_config(&self) -> Option<AcpDriverConfig> {
        if self.driver_mode != ExecutionDriverMode::AcpAgent {
            return None;
        }
        let mut cfg = self
            .driver_config
            .as_ref()
            .and_then(|v| serde_json::from_value::<AcpDriverConfig>(v.clone()).ok())
            .unwrap_or_default();
        if cfg.prompt.trim().is_empty() && !self.exec_command.trim().is_empty() {
            cfg.prompt = self.exec_command.clone();
        }
        if cfg.agent_profile.trim().is_empty() {
            cfg.agent_profile = "agy".to_string();
        }
        cfg.session_key = Some(sanitize_session_key(
            cfg.session_key.as_deref().unwrap_or("main"),
        ));
        Some(cfg)
    }

    /// Whether this item is a persistent multi-turn ACP session item that legitimately rests
    /// in `SessionIdle` between user turns.
    pub fn is_multiturn_acp(&self) -> bool {
        self.driver_mode == ExecutionDriverMode::AcpAgent
            && self
                .acp_driver_config()
                .is_some_and(|c| c.session_mode == SessionMode::MultiTurn)
    }

    /// Whether this item is actively executing or finalizing its authoritative pre-checkpoint
    /// state commit (`SessionIdle` on a non-`MultiTurn` item) and must block serial dispatch
    /// of another item on the same workspace.
    pub fn is_blocking_serial_dispatch(&self) -> bool {
        matches!(
            self.status,
            TaskItemStatus::Running | TaskItemStatus::AwaitingInput
        ) || (self.status == TaskItemStatus::SessionIdle && !self.is_multiturn_acp())
    }

    /// Whether this item is an interactive on-demand PTY console shell launched from the UI.
    pub fn is_on_demand_pty(&self) -> bool {
        is_on_demand_pty_fields(self.driver_mode, self.driver_config.as_ref(), &self.name)
    }
}

/// Returns `true` when the item metadata identifies an interactive on-demand PTY shell.
/// Matches frontend `isOnDemandPtyItem`.
pub fn is_on_demand_pty_fields(
    driver_mode: ExecutionDriverMode,
    driver_config: Option<&Value>,
    name: &str,
) -> bool {
    if driver_mode != ExecutionDriverMode::PtyConsole {
        return false;
    }
    if let Some(explicit) = driver_config
        .and_then(|v| v.get("on_demand_pty"))
        .and_then(Value::as_bool)
    {
        return explicit;
    }
    name.trim()
        .trim_start_matches('\u{feff}')
        .starts_with("按需终端:")
}

/// Dynamic follow-up TaskItem proposal (shown & approved in `ApproveProposedItems` UI).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposedTaskItem {
    pub proposal_key: String,
    #[serde(default)]
    pub target_task_id: Option<String>,
    pub name: String,
    pub exec_command: String,
    #[serde(default)]
    pub driver_mode: ExecutionDriverMode,
    #[serde(default)]
    pub driver_config: Option<Value>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub resumable: bool,
    #[serde(default)]
    pub cross_platform: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InteractionPromptKind {
    FreeText {
        #[serde(default)]
        placeholder: Option<String>,
        #[serde(default)]
        secret: bool,
    },
    ConfirmChoice {
        options: Vec<String>,
        #[serde(default)]
        default_option: Option<String>,
    },
    StructuredParams {
        json_schema: Value,
    },
    ApproveProposedItems {
        proposed_items: Vec<ProposedTaskItem>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingInteraction {
    pub interaction_id: String,
    pub workspace_id: String,
    pub task_id: String,
    pub item_id: String,
    pub prompt_message: String,
    pub prompt_kind: InteractionPromptKind,
    #[serde(default)]
    pub timeout_policy: InteractionTimeoutPolicy,
    pub requested_at: String,
    #[serde(default)]
    pub deadline_at: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OutputStreamChannel {
    Stdout,
    Stderr,
    SystemEvent,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputChunk {
    pub seq: u64,
    pub workspace_id: String,
    pub task_id: String,
    pub item_id: String,
    pub channel: OutputStreamChannel,
    pub timestamp: String,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SessionUpdateKind {
    UserPrompt,
    AgentMessageChunk,
    AgentThoughtChunk,
    ToolCall,
    ToolCallUpdate,
    Plan,
    PermissionRequest,
    TurnCompleted,
    SessionClosed,
    ConfigOptionUpdate,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionUpdateRecord {
    pub seq: u64,
    pub workspace_id: String,
    pub task_id: String,
    pub item_id: String,
    pub session_key: String,
    pub turn_index: u32,
    pub kind: SessionUpdateKind,
    pub payload: Value,
    pub timestamp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AcpConfigOptionChoice {
    pub value: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Non-secret provider capability matrix exposed by WorkOrch v0.3+ ACP `_meta`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpProviderCapabilities {
    #[serde(default)]
    pub protocol: String,
    #[serde(default)]
    pub configured: bool,
    #[serde(default)]
    pub streaming: bool,
    #[serde(default)]
    pub tools: bool,
    #[serde(default)]
    pub image_input: bool,
    #[serde(default)]
    pub thinking_stream: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasoning_effort: Vec<String>,
    #[serde(default)]
    pub prompt_cache: bool,
    #[serde(default)]
    pub strict_tools: bool,
    #[serde(default)]
    pub web_search: bool,
    #[serde(default)]
    pub read_url: bool,
    #[serde(default)]
    pub auto_title: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub safety_check: Option<String>,
}

/// Non-secret model metadata exposed by WorkOrch v0.3+ ACP `_meta.providers[].models`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpModelDescriptor {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
}

/// Non-secret provider descriptor exposed by WorkOrch v0.3+ ACP `_meta.providers`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpProviderDescriptor {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<AcpModelDescriptor>,
    #[serde(default)]
    pub capabilities: AcpProviderCapabilities,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct HostedSessionSummary {
    pub session_key: String,
    pub agent_profile: String,
    #[serde(default)]
    pub acp_session_id: Option<String>,
    pub status: String,
    pub turn_count: u32,
    #[serde(default)]
    pub event_count: u64,
    #[serde(default)]
    pub active_item_id: Option<String>,
    pub last_activity_at: String,
    #[serde(default)]
    pub current_model: Option<String>,
    #[serde(default)]
    pub current_model_name: Option<String>,
    #[serde(default)]
    pub current_thought_level: Option<String>,
    #[serde(default)]
    pub current_thought_level_name: Option<String>,
    #[serde(default)]
    pub available_models: Vec<AcpConfigOptionChoice>,
    #[serde(default)]
    pub available_thought_levels: Vec<AcpConfigOptionChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_provider_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_providers: Vec<AcpConfigOptionChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_provider_capabilities: Option<AcpProviderCapabilities>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provider_descriptors: Vec<AcpProviderDescriptor>,
}

/// SSE stream event emitted by Agent `/stream` and proxied by Control `HostingProxyModule`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ConsoleStreamEvent {
    Output {
        chunk: OutputChunk,
    },
    SessionUpdate {
        update: SessionUpdateRecord,
    },
    StateChanged {
        workspace_id: String,
        epoch: i64,
        workspace_status: WorkspaceStatus,
        active_task_id: Option<String>,
        active_item_id: Option<String>,
        item_status: Option<TaskItemStatus>,
        progress_pct: u8,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        active_review_cycle: Option<Box<WorkspaceReviewCycle>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pending_transition: Option<WorkspacePendingTransition>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        transition_updated: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_revision: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head_commit_sha: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        state_committed: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        subsessions_updated: bool,
        timestamp: String,
    },
    AwaitingInput {
        interaction: PendingInteraction,
    },
    ProposedItems {
        workspace_id: String,
        interaction: PendingInteraction,
    },
    SystemEvent {
        seq: u64,
        workspace_id: String,
        message: String,
        timestamp: String,
    },
}

/// Agent-maintained live snapshot for an active hosted Workspace (attach-ready).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostedWorkspaceSnapshot {
    pub workspace_id: String,
    pub node_id: String,
    pub epoch: i64,
    pub workspace_status: WorkspaceStatus,
    pub local_context_revision: i64,
    pub active_task_id: Option<String>,
    pub active_item_id: Option<String>,
    pub active_stage_name: Option<String>,
    pub live_progress_pct: u8,
    pub driver_mode: Option<ExecutionDriverMode>,
    pub child_pid: Option<u32>,
    pub oldest_buffered_seq: u64,
    pub latest_output_seq: u64,
    pub recent_output_tail: Vec<OutputChunk>,
    pub pending_interaction: Option<PendingInteraction>,
    pub items_runtime_summary: BTreeMap<String, (TaskItemStatus, u8)>,
    #[serde(default)]
    pub sessions: Vec<HostedSessionSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_facts_pending: Option<Value>,
    pub last_activity_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceInputCommand {
    pub expected_epoch: i64,
    pub idempotency_key: String,
    pub payload: WorkspaceInputPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceInputPayload {
    RawStdin {
        item_id: String,
        input_text: String,
        #[serde(default = "default_true")]
        append_newline: bool,
        #[serde(default)]
        close_stdin_eof: bool,
    },
    AnswerInteraction {
        item_id: String,
        interaction_id: String,
        response: Value,
    },
    ApproveProposal {
        interaction_id: String,
        approved_proposal_keys: Vec<String>,
    },
    SendTurn {
        session_key: String,
        #[serde(default)]
        item_id: Option<String>,
        prompt: String,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        thought_level: Option<String>,
        #[serde(default)]
        attachments: Vec<TurnAttachmentRef>,
        #[serde(default)]
        system_context: Option<String>,
        #[serde(default)]
        turn_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guard_auto_fix: Option<GuardAutoFixMeta>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        review_auto_fix: Option<ReviewAutoFixMeta>,
    },
    AppendTurn {
        session_key: String,
        #[serde(default)]
        item_id: Option<String>,
        prompt: String,
        #[serde(default)]
        attachments: Vec<TurnAttachmentRef>,
        #[serde(default)]
        turn_id: Option<String>,
        #[serde(default, skip_serializing_if = "is_false")]
        allow_review_context: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        review_cycle_id: Option<String>,
    },
    CompleteSessionTurn {
        session_key: String,
        item_id: String,
    },
    CloseSession {
        session_key: String,
        #[serde(default)]
        purge: bool,
        #[serde(default)]
        reclaim_record: Option<Value>,
    },
    SetSessionConfigOption {
        session_key: String,
        config_id: String,
        value: String,
    },
    ResizePty {
        cols: u16,
        rows: u16,
    },
    Interrupt {
        #[serde(default)]
        item_id: Option<String>,
    },
}

fn default_true() -> bool {
    true
}

/// NDJSON messages sent from child -> agent over Loopback `STRUCTURED_IPC`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IpcInboundMessage {
    Auth {
        token: String,
    },
    Progress {
        pct: u8,
        #[serde(default)]
        stage: Option<String>,
        #[serde(default)]
        cursor: Value,
    },
    OutcomePatch {
        #[serde(default)]
        shared_facts: Value,
        #[serde(default)]
        outcome: Value,
    },
    AskInput {
        interaction_id: String,
        prompt_message: String,
        prompt_kind: InteractionPromptKind,
        #[serde(default)]
        timeout_policy: Option<InteractionTimeoutPolicy>,
    },
    ProposeItems {
        interaction_id: String,
        #[serde(default)]
        prompt_message: String,
        proposed_items: Vec<ProposedTaskItem>,
    },
    IdleCheckpoint {
        #[serde(default)]
        stage: Option<String>,
        #[serde(default)]
        cursor: Value,
    },
}

/// NDJSON messages sent from agent -> child over Loopback `STRUCTURED_IPC`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IpcOutboundMessage {
    InputReply {
        interaction_id: String,
        response: Value,
    },
    ProposalDecision {
        interaction_id: String,
        approved_keys: Vec<String>,
    },
    Quiesce {
        reason: String,
        timeout_sec: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ActiveExecutionContext {
    pub task_id: String,
    pub item_id: String,
    #[serde(default)]
    pub stage_name: String,
    #[serde(default)]
    pub progress_pct: u8,
    #[serde(default)]
    pub session_cursor: Value,
    #[serde(default)]
    pub pending_interaction: Option<PendingInteraction>,
}

/// On-disk `.taskflow/context.json` structure (Section 4.2).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceContextFile {
    pub schema_version: String,
    pub workspace_id: String,
    pub epoch: i64,
    pub context_revision: i64,
    pub common_goal: String,
    pub retention_policy: WorkspaceRetentionPolicy,
    #[serde(default)]
    pub shared_facts: Value,
    #[serde(default)]
    pub completed_task_refs: BTreeMap<String, String>,
    #[serde(default)]
    pub active_execution: Option<ActiveExecutionContext>,
    #[serde(default)]
    pub retained_files_hashes: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_data_anchor: Option<ProcessDataAnchor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub process_data_anchors: Vec<DataRepoAnchor>,
    pub updated_at: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedSessionAnchorCursor {
    #[serde(default)]
    pub last_anchored_item_id: Option<String>,
    #[serde(default)]
    pub last_anchored_turn: u32,
    #[serde(default)]
    pub last_anchored_log_bytes: u64,
    #[serde(default)]
    pub logical_dialog_bytes: u64,
    #[serde(default)]
    pub last_t0_fingerprint: Option<String>,
    #[serde(default)]
    pub last_matched_feature_keys: Vec<String>,
    #[serde(default)]
    pub last_matched_feature_turn: u32,
    #[serde(default)]
    pub recent_failed_guard_paths: Vec<String>,
    #[serde(default)]
    pub recent_failed_guard_ids: Vec<String>,
    #[serde(default)]
    pub last_layout_hint_generation: u64,
    #[serde(default)]
    pub last_shared_context_digest: Option<String>,
    #[serde(default)]
    pub last_shared_alias_versions: BTreeMap<String, String>,
}

/// Gitignored `.taskflow/runtime_state.json` for unexpected crash/reboot recovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceRuntimeStateFile {
    pub schema_version: String,
    pub workspace_id: String,
    pub node_id: String,
    pub epoch: i64,
    pub instance_token: String,
    pub active_task_id: Option<String>,
    pub active_item_id: Option<String>,
    pub driver_mode: Option<ExecutionDriverMode>,
    pub resumable: bool,
    #[serde(default)]
    pub exec_command: Option<String>,
    #[serde(default)]
    pub pid: Option<u32>,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub runtime_seq: u64,
    #[serde(default)]
    pub context_manifest: Option<WorkspaceContextManifest>,
    #[serde(default)]
    pub metadata_version: Option<i64>,
    #[serde(default)]
    pub governance_policy_revision: Option<i64>,
    #[serde(default)]
    pub effective_governance_policy: Option<crate::governance::EffectiveGovernancePolicy>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub session_anchor_cursors: BTreeMap<String, PersistedSessionAnchorCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_shared_context_digest: Option<String>,
    pub status: WorkspaceStatus,
    pub saved_at: String,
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
    #[serde(default)]
    pub data_roots: Vec<DataRootInfo>,
    #[serde(default)]
    pub agent_profiles: Vec<AgentProfileInfo>,
    #[serde(default)]
    pub agent_profiles_authoritative: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profiles_updated_at: Option<String>,
    #[serde(default)]
    pub supports_idle_inplace_upgrade: bool,
    #[serde(default)]
    pub supports_upgrade_prestage: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub staged_artifacts: Vec<crate::StagedArtifactSummary>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NodeConnectionMode {
    Tunnel,
    #[default]
    TunnelOffline,
    Sim,
}

impl NodeConnectionMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Tunnel => "TUNNEL",
            Self::TunnelOffline => "TUNNEL_OFFLINE",
            Self::Sim => "SIM",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerNodeView {
    #[serde(flatten)]
    pub node: WorkerNode,
    pub used_slots: i32,
    pub reserved_slots: i32,
    pub available_slots: i32,
    pub disk_free_mb: i64,
    pub hosted_workspace_count: i64,
    #[serde(default)]
    pub busy_workspace_count: i64,
    #[serde(default)]
    pub connection_mode: NodeConnectionMode,
    #[serde(default)]
    pub tunnel_connected: bool,
    #[serde(default)]
    pub tunnel_connected_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthoritativeWorkspaceState {
    pub state_id: String,
    pub workspace_id: String,
    pub parent_state_id: Option<String>,
    pub epoch: i64,
    pub context_revision: i64,
    pub git_branch: String,
    pub git_commit_sha: String,
    pub context_digest_sha256: String,
    pub trigger_task_id: Option<String>,
    pub trigger_item_id: Option<String>,
    pub active_item_cursor: Value,
    pub purged_ephemeral_count: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub purged_ephemeral_paths: Vec<String>,
    pub committed_by_node: Option<String>,
    pub commit_reason: String,
    #[serde(default)]
    pub data_repo_branch: Option<String>,
    #[serde(default)]
    pub data_repo_commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repos_snapshot: Vec<DataRepoAnchor>,
    pub committed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationOrder {
    pub order_id: String,
    pub workspace_id: String,
    pub action_type: MigrationActionType,
    pub migration_mode: MigrationMode,
    pub source_node_id: Option<String>,
    pub target_node_id: Option<String>,
    pub from_epoch: i64,
    pub to_epoch: i64,
    pub base_context_revision: i64,
    pub sealed_context_revision: Option<i64>,
    pub sealed_commit_sha: Option<String>,
    pub sealed_context_digest: Option<String>,
    #[serde(default)]
    pub sealed_data_branch: Option<String>,
    #[serde(default)]
    pub sealed_data_commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sealed_data_repos: Vec<SealedDataRepoRef>,
    pub phase: MigrationPhase,
    pub operator: String,
    pub reason: String,
    pub error_detail: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HostedWorkspaceReport {
    pub workspace_id: String,
    pub epoch: i64,
    pub instance_token: String,
    pub status: WorkspaceStatus,
    pub active_item_id: Option<String>,
    pub local_context_revision: i64,
    pub local_head_sha: Option<String>,
    #[serde(default)]
    pub has_active_execution: bool,
    #[serde(default)]
    pub active_data_dir: Option<String>,
    #[serde(default)]
    pub data_repo_branch: Option<String>,
    #[serde(default)]
    pub data_repo_head_sha: Option<String>,
    #[serde(default)]
    pub data_repo_dirty_count: u32,
    #[serde(default)]
    pub data_disk_used_mb: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repos_state: Vec<DataRepoRuntimeState>,
    #[serde(default)]
    pub synced_commit_sha: Option<String>,
    #[serde(default)]
    pub local_resource_digest: Option<String>,
    #[serde(default)]
    pub local_shared_context_digest: Option<String>,
    #[serde(default)]
    pub runtime_seq: u64,
    #[serde(default)]
    pub metadata_version: Option<i64>,
    #[serde(default)]
    pub governance_policy_revision: Option<i64>,
    #[serde(default)]
    pub governance_policy_hash: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_branch_names_are_master_for_git_source_and_pds_configs() {
        assert_eq!(
            GitRepoSource::default(),
            GitRepoSource::BuiltinManaged {
                base_ref: "master".to_string(),
            }
        );
        let pds = ProcessDataStoreConfig::default();
        assert_eq!(pds.base_ref, "master");

        let sub = DataRepoConfig::default();
        assert_eq!(sub.base_ref, "master");

        let de_builtin: GitRepoSource =
            serde_json::from_str(r#"{"source":"BUILTIN_MANAGED"}"#).unwrap();
        assert_eq!(
            de_builtin,
            GitRepoSource::BuiltinManaged {
                base_ref: "master".to_string(),
            }
        );

        let de_pds: ProcessDataStoreConfig = serde_json::from_str(r#"{"enabled":true}"#).unwrap();
        assert_eq!(de_pds.base_ref, "master");
        assert_eq!(de_pds.effective_branch().as_deref(), Some("master"));

        let de_sub: DataRepoConfig = serde_json::from_str(r#"{"repo_id":"api"}"#).unwrap();
        assert_eq!(de_sub.base_ref, "master");
        assert_eq!(de_sub.effective_branch().as_deref(), Some("master"));

        // Explicit legacy "main" remains preserved verbatim.
        let legacy: GitRepoSource =
            serde_json::from_str(r#"{"source":"BUILTIN_MANAGED","base_ref":"main"}"#).unwrap();
        assert_eq!(
            legacy,
            GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            }
        );
    }

    #[test]
    fn workspace_input_payload_append_turn_serde_roundtrip() {
        let full = WorkspaceInputPayload::AppendTurn {
            session_key: "main".to_string(),
            item_id: Some("ITM-123".to_string()),
            prompt: "follow up note".to_string(),
            attachments: vec![TurnAttachmentRef {
                attachment_id: "att-1".to_string(),
                rel_path: "chat-attachments/a.png".to_string(),
                filename: "a.png".to_string(),
                mime_type: "image/png".to_string(),
                size_bytes: 42,
                sha256: "deadbeef".to_string(),
            }],
            turn_id: Some("QTN-1".to_string()),
            allow_review_context: false,
            review_cycle_id: None,
        };
        let json = serde_json::to_value(&full).unwrap();
        assert_eq!(json["action"], "APPEND_TURN");
        assert_eq!(json["session_key"], "main");
        assert_eq!(json["item_id"], "ITM-123");
        assert_eq!(json["prompt"], "follow up note");
        assert_eq!(json["turn_id"], "QTN-1");
        assert_eq!(json["attachments"].as_array().unwrap().len(), 1);
        assert!(json.get("allow_review_context").is_none());
        let roundtrip: WorkspaceInputPayload = serde_json::from_value(json).unwrap();
        match roundtrip {
            WorkspaceInputPayload::AppendTurn {
                session_key,
                item_id,
                prompt,
                attachments,
                turn_id,
                allow_review_context,
                review_cycle_id,
            } => {
                assert_eq!(session_key, "main");
                assert_eq!(item_id.as_deref(), Some("ITM-123"));
                assert_eq!(prompt, "follow up note");
                assert_eq!(attachments.len(), 1);
                assert_eq!(turn_id.as_deref(), Some("QTN-1"));
                assert!(!allow_review_context);
                assert!(review_cycle_id.is_none());
            }
            other => panic!("expected AppendTurn, got {other:?}"),
        }

        let review_ctx = WorkspaceInputPayload::AppendTurn {
            session_key: "review-abc".to_string(),
            item_id: Some("ITM-REV".to_string()),
            prompt: "supplemental review note".to_string(),
            attachments: Vec::new(),
            turn_id: Some("RVN-1".to_string()),
            allow_review_context: true,
            review_cycle_id: Some("RCY-123".to_string()),
        };
        let rev_json = serde_json::to_value(&review_ctx).unwrap();
        assert_eq!(rev_json["allow_review_context"], true);
        assert_eq!(rev_json["review_cycle_id"], "RCY-123");
        let rev_rt: WorkspaceInputPayload = serde_json::from_value(rev_json).unwrap();
        assert!(matches!(
            rev_rt,
            WorkspaceInputPayload::AppendTurn {
                allow_review_context: true,
                ref review_cycle_id,
                ..
            } if review_cycle_id.as_deref() == Some("RCY-123")
        ));

        let minimal: WorkspaceInputPayload = serde_json::from_str(
            r#"{"action":"APPEND_TURN","session_key":"main","prompt":"short"}"#,
        )
        .unwrap();
        match minimal {
            WorkspaceInputPayload::AppendTurn {
                session_key,
                item_id,
                prompt,
                attachments,
                turn_id,
                allow_review_context,
                review_cycle_id,
            } => {
                assert_eq!(session_key, "main");
                assert!(item_id.is_none());
                assert_eq!(prompt, "short");
                assert!(attachments.is_empty());
                assert!(turn_id.is_none());
                assert!(!allow_review_context);
                assert!(review_cycle_id.is_none());
            }
            other => panic!("expected AppendTurn, got {other:?}"),
        }

        let note = ReviewSupplementalNote {
            note_id: "RVN-ABCDEF1234".to_string(),
            content: "focus on lock ordering".to_string(),
            attachments: Vec::new(),
            created_at: "2026-12-19T05:00:00Z".to_string(),
            stage: "REVIEWING".to_string(),
            delivered_live: true,
            delivered_session_key: Some("review-123".to_string()),
        };
        let note_json = serde_json::to_value(&note).unwrap();
        assert!(note_json.get("attachments").is_none());
        let note_rt: ReviewSupplementalNote = serde_json::from_value(note_json).unwrap();
        assert_eq!(note_rt, note);

        let dec = ReviewFindingDecision {
            finding_id: "F-01".to_string(),
            action: ReviewFindingDecisionAction::ConfirmFix,
            opinion: "follow option A".to_string(),
            finding_title: "lock ordering bug".to_string(),
            round: 1,
            decided_at: "2026-12-30T06:00:00Z".to_string(),
            revision: 2,
            idempotency_key: Some("idem-f01".to_string()),
            superseded: true,
        };
        let dec_json = serde_json::to_value(&dec).unwrap();
        assert_eq!(dec_json["action"], "CONFIRM_FIX");
        assert_eq!(dec_json["superseded"], true);
        let dec_rt: ReviewFindingDecision = serde_json::from_value(dec_json).unwrap();
        assert_eq!(dec_rt, dec);
        assert_eq!(
            ReviewFindingDecisionAction::parse("dismiss"),
            Some(ReviewFindingDecisionAction::Dismiss)
        );
        assert_eq!(ReviewFindingDecisionAction::parse("defer"), None);
        // Legacy JSON missing optional fields must deserialize with defaults.
        let legacy_dec: ReviewFindingDecision = serde_json::from_value(serde_json::json!({
            "finding_id": "F-02",
            "action": "DISMISS",
            "decided_at": "2026-12-30T06:00:00Z"
        }))
        .unwrap();
        assert_eq!(legacy_dec.revision, 1);
        assert_eq!(legacy_dec.opinion, "");
        assert_eq!(legacy_dec.round, 0);
        assert!(legacy_dec.idempotency_key.is_none());
        assert!(!legacy_dec.superseded);

        let legacy_cycle: WorkspaceReviewCycle = serde_json::from_value(serde_json::json!({
            "cycle_id": "RCY-LEGACY",
            "workspace_id": "WS-1",
            "source_kind": "CONSOLE_MULTITURN",
            "source_task_id": "T-1",
            "source_item_id": "I-1",
            "source_session_key": "main",
            "status": "AWAITING_HUMAN",
            "trigger_tier": "TIER1",
            "created_at": "2026-12-30T06:00:00Z",
            "updated_at": "2026-12-30T06:00:00Z"
        }))
        .unwrap();
        assert!(legacy_cycle.finding_decisions.is_empty());
    }

    #[test]
    fn context_keyword_boundary_and_prefix_matching_work() {
        assert!(!keyword_matches_text(
            "build guide required suite quiesce",
            "ui"
        ));
        assert!(keyword_matches_text("fix web-ui modal", "ui"));
        assert!(keyword_matches_text("前端ui优化", "ui"));
        assert!(keyword_matches_text("前端ui优化", "ui优化"));
        assert!(!keyword_matches_text("build优化", "ui优化"));
        assert!(!keyword_matches_text("前端uid", "前端ui"));
        assert!(!keyword_matches_text("encode base64 payload", "code"));
        assert!(keyword_matches_text("review code block formatting", "code"));
        assert!(keyword_matches_text("update frontend/src/app.js", "app.js"));
        assert!(!keyword_matches_text(
            "update frontend/src/app.json",
            "app.js"
        ));

        assert!(is_noisy_generic_feature_keyword("Workspace"));
        assert!(is_noisy_generic_feature_keyword("ws"));
        assert!(is_noisy_generic_feature_keyword("pages"));
        assert!(is_noisy_generic_feature_keyword("工作区"));
        assert!(is_noisy_generic_feature_keyword("列表"));
        assert!(is_noisy_generic_feature_keyword("整理"));
        assert!(is_noisy_generic_feature_keyword("清单"));
        assert!(is_noisy_generic_feature_keyword("回收"));
        assert!(is_noisy_generic_feature_keyword("ModelT..."));
        assert!(is_noisy_generic_feature_keyword("foo…"));
        assert!(is_noisy_generic_feature_keyword("v1.0"));
        assert!(is_noisy_generic_feature_keyword("V2.12.3"));
        assert!(is_noisy_generic_feature_keyword("platform"));
        assert!(is_noisy_generic_feature_keyword("management"));
        assert!(is_noisy_generic_feature_keyword("application"));
        assert!(is_noisy_generic_feature_keyword("modules"));
        assert!(is_noisy_generic_feature_keyword("平台"));
        assert!(is_noisy_generic_feature_keyword("管理"));
        assert!(is_noisy_generic_feature_keyword("acp"));
        assert!(is_noisy_generic_feature_keyword("ACP"));
        assert!(is_version_only_feature_token("v1"));
        assert!(!is_version_only_feature_token("v1alpha"));
        assert!(!is_noisy_generic_feature_keyword("console-ui"));
        assert!(!is_noisy_generic_feature_keyword("workorch-acp"));
        assert!(!is_noisy_generic_feature_keyword("acp_profiles"));
        assert!(!is_noisy_generic_feature_keyword("草案整理"));
        assert!(!is_noisy_generic_feature_keyword("强制刷新"));
        assert!(!is_noisy_generic_feature_keyword("反向隧道"));
        assert!(!is_noisy_generic_feature_keyword("auth"));
        assert!(!is_noisy_generic_feature_keyword("tunnel"));

        assert!(is_error_placeholder_delivery_summary("", None));
        assert!(is_error_placeholder_delivery_summary(
            "⚠ There was a network issue connecting to the server, please try again.",
            None
        ));
        assert!(is_error_placeholder_delivery_summary(
            "[ERROR] upstream request failed",
            None
        ));
        assert!(is_error_placeholder_delivery_summary(
            "request timed out after 30s",
            None
        ));
        assert!(!is_error_placeholder_delivery_summary(
            "⚠ There was a network issue connecting to the server, please try again.",
            Some("PASS")
        ));
        assert!(!is_error_placeholder_delivery_summary(
            "Fixed network timeout retry handling in auth module",
            None
        ));

        let mut facts = serde_json::json!({
            "recent_deliveries": [
                { "task_id": "TSK-1", "item_id": "ITM-1", "session_key": "main", "turn_count": 1, "summary": "dup summary", "updated_at": "2026-12-20T00:00:00Z", "goal_alignment": "PASS" },
                { "task_id": "TSK-1", "item_id": "ITM-2", "session_key": "main", "turn_count": 2, "summary": "dup summary", "updated_at": "2026-12-20T01:00:00Z", "goal_alignment": "PASS" },
                { "task_id": "TSK-2", "item_id": "ITM-3", "session_key": "main", "turn_count": 3, "summary": "⚠ There was a network issue connecting to the server, please try again.", "updated_at": "2026-12-20T02:00:00Z" },
                { "task_id": "TSK-3", "item_id": "ITM-4", "session_key": "main", "turn_count": 4, "summary": "   ", "updated_at": "2026-12-20T03:00:00Z" },
                { "task_id": "TSK-4", "item_id": "ITM-5", "session_key": "main", "turn_count": 5, "summary": "valid PASS delivery", "updated_at": "2026-12-20T04:00:00Z", "goal_alignment": "PASS" }
            ]
        });
        let pruned = prune_and_rebuild_recent_deliveries(&mut facts, &[], true);
        assert_eq!(pruned, 3);
        let kept = facts["recent_deliveries"].as_array().unwrap();
        assert_eq!(kept.len(), 2);
        assert_eq!(kept[0]["turn_count"], 2);
        assert_eq!(kept[1]["turn_count"], 5);

        let cleaned = sanitize_prompt_for_feature_routing(
            "结合http://127.0.0.1:19080/#/workspaces/WS-20261220-7F7F93/console，WS-20261208-30A0A3核对三层规程与 frontend/src/app.js",
        );
        assert!(!cleaned.contains("console"));
        assert!(!cleaned.contains("127.0.0.1"));
        assert!(!cleaned.to_ascii_lowercase().contains("ws-"));
        assert!(cleaned.contains("核对三层规程"));
        assert!(cleaned.contains("frontend/src/app.js"));

        // F-01: UTF-8 multibyte chars right after ASCII prefixes must never panic.
        assert_eq!(
            sanitize_prompt_for_feature_routing("ws连接超时"),
            "ws连接超时"
        );
        assert_eq!(
            sanitize_prompt_for_feature_routing("ts类型定义"),
            "ts类型定义"
        );
        assert_eq!(
            sanitize_prompt_for_feature_routing("w工作区说明"),
            "w工作区说明"
        );
        assert_eq!(sanitize_prompt_for_feature_routing("rcy评审"), "rcy评审");
        let cleaned_upper_http = sanitize_prompt_for_feature_routing(
            "参考 HTTP://EXAMPLE.COM/console 中文与 WS-20261220-7F7F93",
        );
        assert!(!cleaned_upper_http.to_ascii_lowercase().contains("http://"));
        assert!(
            !cleaned_upper_http
                .to_ascii_lowercase()
                .contains("example.com")
        );
        assert!(!cleaned_upper_http.contains("WS-20261220-7F7F93"));
        assert!(cleaned_upper_http.contains("中文与"));

        // P0-3A: strip L0 draft dispatch boilerplate without removing real draft-domain content.
        let draft_mig = sanitize_prompt_for_feature_routing(
            "【来自 L0 临时草案 DRF-20261223-32DB7D 的正式分派】\n\
             标题：还需要提供workspace导入导出能力，以实现在多套taskflow间迁移\n\
             分类：WORK / TODO · 优先级：P2 · 标签：migration, portability\n\
             已交接工作区文件清单（相对工作区根目录）：\n\
             - drafts/DRF-20261223-32DB7D/DRAFT.md\n\
             - drafts/DRF-20261223-32DB7D/pasted-123.png\n\
             提示：请先查看上述已交接的图片附件，再结合需求与代码上下文执行。\n\
             原始记录全文：\n\
             提供跨集群联邦迁移能力",
        );
        assert!(!draft_mig.contains("草案"));
        assert!(!draft_mig.contains("drafts/"));
        assert!(!draft_mig.contains("附件"));
        assert!(draft_mig.contains("导入导出能力"));
        assert!(draft_mig.contains("migration, portability"));
        assert!(draft_mig.contains("联邦迁移能力"));

        let draft_real = sanitize_prompt_for_feature_routing(
            "【来自 L0 临时草案 DRF-20261223-AAAAAA 的第 1 轮补充执行】\n\
             标题：taskflow草案重复派发问题排查\n\
             分类：WORK / ISSUE · 优先级：P1\n\
             原始记录全文：修复 frontend/src/drafts.js 重复提交逻辑",
        );
        assert!(draft_real.contains("草案重复派发问题排查"));
        assert!(draft_real.contains("frontend/src/drafts.js"));
        assert!(!draft_real.contains("来自 L0 临时草案"));

        // RCY-4DA1FCE385B7 F-03: strip follow-up archive path, reference header, and external-Git notice.
        let followup_mig = sanitize_prompt_for_feature_routing(
            "【来自 L0 临时草案 DRF-20261223-32DB7D 的第 2 轮补充执行】\n\
             标题：workspace导入导出与联邦迁移\n\
             注意：目标工作区为外部 Git 仓库，以下附件已保留在 Control 控制台供人工按需下载，工作区本地目录中不会自动生成：\n\
             - spec.pdf\n\
             草案归档说明文件路径：drafts/DRF-20261223-32DB7D/DRAFT.md\n\
             草案归档说明文件路径：`drafts/drf-20261223-32db7d/DRAFT.md`\n\
             - 草案文档路径：`drafts/DRF-20261223-32DB7D/DRAFT.md`\n\
             原始需求全文参考：\n\
             提供跨集群联邦迁移能力",
        );
        assert!(!followup_mig.contains("草案"));
        assert!(!followup_mig.contains("drafts/"));
        assert!(!followup_mig.contains("附件"));
        assert!(!followup_mig.contains("控制台"));
        assert!(followup_mig.contains("导入导出与联邦迁移"));
        assert!(followup_mig.contains("跨集群联邦迁移能力"));

        assert!(path_matches_prefix("frontend/src/app.js", "frontend/src"));
        assert!(path_matches_prefix(
            "./frontend\\src\\app.js",
            "frontend/src/"
        ));
        assert!(path_matches_prefix("frontend/src", "frontend/src"));
        assert!(path_matches_prefix(
            "/./frontend//src//app.js",
            "frontend/src"
        ));
        assert!(!path_matches_prefix("frontend/src2/app.js", "frontend/src"));

        assert!(path_prefix_matches_text(
            "fix crates/taskflow-agent/src/main.rs",
            "crates/taskflow-agent"
        ));
        assert!(!path_prefix_matches_text(
            "fix crates/taskflow-agent-mods/src/session_supervisor.rs",
            "crates/taskflow-agent"
        ));
        assert!(path_prefix_matches_text(
            "edit frontend\\src\\app.js on windows",
            "frontend/src"
        ));
        assert!(!path_prefix_matches_text(
            "edit my-frontend/src/app.js",
            "frontend/src"
        ));
    }

    #[test]
    fn context_manifest_v210_defaults_and_turn_change_kind_roundtrip() {
        let legacy: WorkspaceContextManifest =
            serde_json::from_str(r#"{"feature_context_map":[]}"#).unwrap();
        assert_eq!(
            legacy.auto_refresh_policy,
            ContextAutoRefreshPolicy::Deterministic
        );
        assert!(legacy.pending_feature_proposals.is_empty());
        let val = serde_json::to_value(&legacy).unwrap();
        assert!(val.get("auto_refresh_policy").is_none());
        assert!(val.get("pending_feature_proposals").is_none());

        assert_eq!(
            TurnChangeKind::parse_tolerant("bug-fix"),
            Some(TurnChangeKind::Bugfix)
        );
        assert_eq!(
            TurnChangeKind::parse_tolerant("refactor_ops"),
            Some(TurnChangeKind::RefactorOps)
        );
        assert_eq!(
            TurnChangeKind::parse_tolerant("research / qa"),
            Some(TurnChangeKind::ResearchQa)
        );
        assert_eq!(
            TurnChangeKind::parse_tolerant("FEATURE"),
            Some(TurnChangeKind::Feature)
        );
        assert_eq!(TurnChangeKind::parse_tolerant("unknown"), None);

        let rec_alias: TurnHarvestRecord =
            serde_json::from_str(r#"{"summary":"fixed","change_kind":"bug-fix"}"#).unwrap();
        assert_eq!(rec_alias.summary, "fixed");
        assert_eq!(rec_alias.change_kind, Some(TurnChangeKind::Bugfix));

        let rec_future: TurnHarvestRecord =
            serde_json::from_str(r#"{"summary":"kept","change_kind":"FUTURE_VARIANT"}"#).unwrap();
        assert_eq!(rec_future.summary, "kept");
        assert_eq!(rec_future.change_kind, None);

        let rec_num: TurnHarvestRecord =
            serde_json::from_str(r#"{"summary":"num","change_kind":123}"#).unwrap();
        assert_eq!(rec_num.summary, "num");
        assert_eq!(rec_num.change_kind, None);

        let rec_null: TurnHarvestRecord =
            serde_json::from_str(r#"{"summary":"nullck","change_kind":null}"#).unwrap();
        assert_eq!(rec_null.summary, "nullck");
        assert_eq!(rec_null.change_kind, None);

        assert_eq!(
            split_shell_subcommands(
                r#"cargo fmt --check && sh -c "echo 'a;b' && cargo test"; node frontend/tests/run.mjs"#
            ),
            vec![
                "cargo fmt --check".to_string(),
                r#"sh -c "echo 'a;b' && cargo test""#.to_string(),
                "node frontend/tests/run.mjs".to_string(),
            ]
        );
    }

    #[test]
    fn is_on_demand_pty_matches_driver_config_or_prefix_only_for_pty_console() {
        assert!(is_on_demand_pty_fields(
            ExecutionDriverMode::PtyConsole,
            Some(&serde_json::json!({ "on_demand_pty": true })),
            "Custom terminal",
        ));
        assert!(is_on_demand_pty_fields(
            ExecutionDriverMode::PtyConsole,
            None,
            "  按需终端: bash -l",
        ));
        assert!(!is_on_demand_pty_fields(
            ExecutionDriverMode::PtyConsole,
            Some(&serde_json::json!({ "on_demand_pty": false })),
            "build-and-test",
        ));
        assert!(
            !is_on_demand_pty_fields(
                ExecutionDriverMode::PtyConsole,
                Some(&serde_json::json!({ "on_demand_pty": false })),
                "按需终端: planned DAG step",
            ),
            "explicit on_demand_pty: false must override display name prefix"
        );
        assert!(
            is_on_demand_pty_fields(
                ExecutionDriverMode::PtyConsole,
                None,
                "\u{feff}按需终端: bash -l",
            ),
            "BOM-prefixed legacy on-demand PTY name must still be recognized"
        );
        assert!(!is_on_demand_pty_fields(
            ExecutionDriverMode::AcpAgent,
            Some(&serde_json::json!({ "on_demand_pty": true })),
            "按需终端: bash -l",
        ));
        assert!(!is_on_demand_pty_fields(
            ExecutionDriverMode::StructuredIpc,
            None,
            "按需终端: bash -l",
        ));

        let item = TaskItem {
            item_id: "ITM-OD".into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-1".into(),
            step_index: 1,
            depends_on: Vec::new(),
            name: "按需终端: bash -l".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "bash -l".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: false,
            status: TaskItemStatus::Ready,
            progress_pct: 0,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: Vec::new(),
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-16T00:00:00Z".into(),
            completed_at: None,
        };
        assert!(item.is_on_demand_pty());
    }

    #[test]
    fn guard_auto_fix_meta_roundtrip_and_legacy_deser() {
        let meta = GuardAutoFixMeta {
            round: 1,
            max_rounds: 2,
            failed_rule_ids: vec!["rust-clippy".to_string(), "rust-fmt".to_string()],
            source_turn_count: Some(7),
        };
        let cfg = AcpDriverConfig {
            agent_profile: "agy".to_string(),
            session_key: Some("main".to_string()),
            session_mode: SessionMode::MultiTurn,
            prompt: "fix clippy".to_string(),
            guard_auto_fix: Some(meta.clone()),
            ..Default::default()
        };
        let cfg_json = serde_json::to_string(&cfg).unwrap();
        let cfg_parsed: AcpDriverConfig = serde_json::from_str(&cfg_json).unwrap();
        assert_eq!(cfg_parsed.guard_auto_fix.as_ref(), Some(&meta));

        let payload = WorkspaceInputPayload::SendTurn {
            session_key: "main".to_string(),
            item_id: Some("ITM-1".to_string()),
            prompt: "fix".to_string(),
            model: None,
            thought_level: None,
            attachments: Vec::new(),
            system_context: None,
            turn_id: None,
            guard_auto_fix: Some(meta.clone()),
            review_auto_fix: None,
        };
        let payload_json = serde_json::to_string(&payload).unwrap();
        let payload_parsed: WorkspaceInputPayload = serde_json::from_str(&payload_json).unwrap();
        match payload_parsed {
            WorkspaceInputPayload::SendTurn { guard_auto_fix, .. } => {
                assert_eq!(guard_auto_fix.as_ref(), Some(&meta));
            }
            other => panic!("unexpected payload variant: {other:?}"),
        }

        // Legacy JSON without `guard_auto_fix` must deserialize cleanly.
        let legacy_cfg: AcpDriverConfig =
            serde_json::from_str(r#"{"agent_profile":"agy","prompt":"hi"}"#).unwrap();
        assert_eq!(legacy_cfg.guard_auto_fix, None);

        let legacy_send_turn: WorkspaceInputPayload =
            serde_json::from_str(r#"{"action":"SEND_TURN","session_key":"main","prompt":"hi"}"#)
                .unwrap();
        match legacy_send_turn {
            WorkspaceInputPayload::SendTurn { guard_auto_fix, .. } => {
                assert_eq!(guard_auto_fix, None);
            }
            other => panic!("unexpected legacy variant: {other:?}"),
        }

        // GuardAutoFixMeta missing optional fields must deserialize with defaults.
        let minimal_meta: GuardAutoFixMeta =
            serde_json::from_str(r#"{"round":1,"max_rounds":1}"#).unwrap();
        assert!(minimal_meta.failed_rule_ids.is_empty());
        assert_eq!(minimal_meta.source_turn_count, None);

        // v2.12 ReviewAutoFixMeta & AcpPermissionMode::ReadOnly & ReviewCycleStatus.
        assert_eq!(
            AcpPermissionMode::parse("read_only"),
            Some(AcpPermissionMode::ReadOnly)
        );
        assert_eq!(AcpPermissionMode::ReadOnly.as_str(), "READ_ONLY");
        assert!(crate::is_review_subsession_key("review-abc-r1"));
        assert!(crate::is_ephemeral_subsession_key("review-abc-r1"));
        assert!(!crate::is_review_subsession_key("draft-abc"));
        assert!(WorkspaceReviewCycleStatus::AwaitingHuman.is_blocking_queue(false));
        assert!(!WorkspaceReviewCycleStatus::AwaitingHuman.is_blocking_queue(true));
        assert!(WorkspaceReviewCycleStatus::Passed.is_terminal());

        // ConsoleStreamEvent::StateChanged backward compatibility & active_review_cycle roundtrip.
        let legacy_state_json = r#"{
            "event": "STATE_CHANGED",
            "workspace_id": "WS-1",
            "epoch": 2,
            "workspace_status": "IDLE",
            "active_task_id": null,
            "active_item_id": null,
            "item_status": null,
            "progress_pct": 0,
            "timestamp": "2026-12-17T00:00:00Z"
        }"#;
        let parsed_legacy: ConsoleStreamEvent = serde_json::from_str(legacy_state_json).unwrap();
        assert!(matches!(
            parsed_legacy,
            ConsoleStreamEvent::StateChanged {
                active_review_cycle: None,
                pending_transition: None,
                transition_updated: false,
                context_revision: None,
                head_commit_sha: None,
                state_committed: false,
                subsessions_updated: false,
                ..
            }
        ));
        let committed_ev = ConsoleStreamEvent::StateChanged {
            workspace_id: "WS-1".to_string(),
            epoch: 2,
            workspace_status: WorkspaceStatus::Idle,
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            progress_pct: 100,
            active_review_cycle: None,
            pending_transition: Some(WorkspacePendingTransition::PendingReview),
            transition_updated: true,
            context_revision: Some(9),
            head_commit_sha: Some("0123456789abcdef0123456789abcdef01234567".to_string()),
            state_committed: true,
            subsessions_updated: false,
            timestamp: "2026-12-22T00:00:00Z".to_string(),
        };
        let committed_json = serde_json::to_string(&committed_ev).unwrap();
        assert!(committed_json.contains("\"state_committed\":true"));
        assert!(committed_json.contains("\"pending_transition\":\"PENDING_REVIEW\""));
        assert!(committed_json.contains("\"transition_updated\":true"));
        let committed_rt: ConsoleStreamEvent = serde_json::from_str(&committed_json).unwrap();
        assert!(matches!(
            committed_rt,
            ConsoleStreamEvent::StateChanged {
                pending_transition: Some(WorkspacePendingTransition::PendingReview),
                transition_updated: true,
                context_revision: Some(9),
                head_commit_sha: Some(ref sha),
                state_committed: true,
                subsessions_updated: false,
                ..
            } if sha == "0123456789abcdef0123456789abcdef01234567"
        ));

        let subs_ev = ConsoleStreamEvent::StateChanged {
            workspace_id: "WS-1".to_string(),
            epoch: 2,
            workspace_status: WorkspaceStatus::Idle,
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            progress_pct: 0,
            active_review_cycle: None,
            pending_transition: None,
            transition_updated: false,
            context_revision: None,
            head_commit_sha: None,
            state_committed: false,
            subsessions_updated: true,
            timestamp: "2027-01-02T00:00:00Z".to_string(),
        };
        let subs_json = serde_json::to_string(&subs_ev).unwrap();
        assert!(subs_json.contains("\"subsessions_updated\":true"));
        assert!(!subs_json.contains("\"transition_updated\":true"));
        let subs_rt: ConsoleStreamEvent = serde_json::from_str(&subs_json).unwrap();
        assert!(matches!(
            subs_rt,
            ConsoleStreamEvent::StateChanged {
                transition_updated: false,
                subsessions_updated: true,
                ..
            }
        ));

        for (variant, expected_json) in [
            (
                WorkspacePendingTransition::EvaluatingReview,
                "\"EVALUATING_REVIEW\"",
            ),
            (
                WorkspacePendingTransition::PendingReview,
                "\"PENDING_REVIEW\"",
            ),
            (WorkspacePendingTransition::Reviewing, "\"REVIEWING\""),
            (WorkspacePendingTransition::Remediating, "\"REMEDIATING\""),
            (
                WorkspacePendingTransition::AwaitingReviewDecision,
                "\"AWAITING_REVIEW_DECISION\"",
            ),
            (
                WorkspacePendingTransition::SwitchingTask,
                "\"SWITCHING_TASK\"",
            ),
        ] {
            let encoded = serde_json::to_string(&variant).unwrap();
            assert_eq!(encoded, expected_json);
            let decoded: WorkspacePendingTransition = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, variant);
        }

        let r_meta = ReviewAutoFixMeta {
            cycle_id: "CYC-1".to_string(),
            round: 1,
            max_rounds: 1,
            blocking_finding_ids: vec!["F-01".to_string()],
            p0_count: 0,
            p1_count: 1,
            p2_count: 2,
            source_turn_count: Some(4),
        };
        let r_cfg = AcpDriverConfig {
            review_auto_fix: Some(r_meta.clone()),
            permission_mode: AcpPermissionMode::ReadOnly,
            ..Default::default()
        };
        let r_cfg_rt: AcpDriverConfig =
            serde_json::from_str(&serde_json::to_string(&r_cfg).unwrap()).unwrap();
        assert_eq!(r_cfg_rt.review_auto_fix.as_ref(), Some(&r_meta));
        assert_eq!(r_cfg_rt.permission_mode, AcpPermissionMode::ReadOnly);
    }

    #[test]
    fn workspace_activating_always_serializes_and_defaults_false() {
        let mut ws = Workspace {
            workspace_id: "WS-ACT".to_string(),
            name: "Activating Test".to_string(),
            work_dir: "WS-ACT".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "goal".to_string(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Idle,
            assigned_node_id: Some("node-a".to_string()),
            current_epoch: 1,
            instance_token: None,
            context_revision: 0,
            head_state_id: None,
            head_commit_sha: None,
            context_digest_sha256: None,
            process_data_store: None,
            active_data_dir: None,
            data_repo_branch: None,
            data_repo_head_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: vec![],
            node_synced_commit_sha: None,
            resource_bundle_digest: None,
            node_synced_resource_digest: None,
            shared_context_digest: None,
            node_synced_shared_context_digest: None,
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            metadata_version: 1,
            context_manifest: None,
            governance_policy_revision: 0,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            last_reviewed_commits: BTreeMap::new(),
            auto_review_override: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            activating: false,
            pending_transition: None,
            version: 1,
            created_at: "2026-12-20T00:00:00Z".to_string(),
            updated_at: "2026-12-20T00:00:00Z".to_string(),
        };

        let val_false = serde_json::to_value(&ws).unwrap();
        assert_eq!(val_false.get("activating"), Some(&serde_json::json!(false)));

        ws.activating = true;
        let val_true = serde_json::to_value(&ws).unwrap();
        assert_eq!(val_true.get("activating"), Some(&serde_json::json!(true)));

        let mut legacy_map = val_true.as_object().unwrap().clone();
        legacy_map.remove("activating");
        let parsed_legacy: Workspace =
            serde_json::from_value(serde_json::Value::Object(legacy_map)).unwrap();
        assert!(!parsed_legacy.activating);
    }
}
