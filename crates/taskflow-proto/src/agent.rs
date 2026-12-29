use crate::model::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrefetchWorkspaceRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub git_repo_url: String,
    pub source_branch: String,
    pub target_sha: String,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub target_data_branch: Option<String>,
    #[serde(default)]
    pub target_data_sha: Option<String>,
    #[serde(default)]
    pub target_data_repos: BTreeMap<String, (String, Option<String>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrefetchWorkspaceResponse {
    pub workspace_id: String,
    pub fetched_sha: String,
    pub duration_ms: u64,
    #[serde(default)]
    pub selected_data_root: Option<String>,
    #[serde(default)]
    pub fetched_data_sha: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fetched_data_shas: BTreeMap<String, Option<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuiesceWorkspaceRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub epoch: i64,
    pub instance_token: String,
    pub retention_policy: WorkspaceRetentionPolicy,
    pub git_repo_url: String,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
    #[serde(default = "default_quiesce_timeout")]
    pub timeout_sec: u64,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
}

fn default_quiesce_timeout() -> u64 {
    30
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuiesceWorkspaceResponse {
    pub workspace_id: String,
    pub epoch: i64,
    pub git_branch: String,
    pub final_commit_sha: String,
    pub context_digest_sha256: String,
    pub final_context_revision: i64,
    pub final_state_id: Option<String>,
    pub purged_ephemeral_count: i64,
    #[serde(default)]
    pub data_repo_branch: Option<String>,
    #[serde(default)]
    pub final_data_commit_sha: Option<String>,
    #[serde(default)]
    pub data_repo_auto_committed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sealed_data_repos: Vec<SealedDataRepoRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceRuntimeSpec {
    pub name: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub common_goal: String,
    pub retention_policy: WorkspaceRetentionPolicy,
    pub git_repo_url: String,
    pub git_base_ref: String,
    pub disk_quota_mb: u64,
    pub default_input_timeout: InteractionTimeoutPolicy,
    pub allow_auto_plan_mutation: bool,
    #[serde(default)]
    pub active_task: Option<WorkTask>,
    #[serde(default)]
    pub active_item: Option<TaskItem>,
    #[serde(default)]
    pub completed_task_refs: BTreeMap<String, String>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub expected_data_branch: Option<String>,
    #[serde(default)]
    pub expected_data_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expected_data_repos: Vec<SealedDataRepoRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_acp_profile: Option<String>,
    #[serde(default)]
    pub default_acp_model: Option<String>,
    #[serde(default)]
    pub default_acp_thought_level: Option<String>,
    #[serde(default)]
    pub orchestrator_api_url: Option<String>,
    #[serde(default)]
    pub orchestrator_token: Option<String>,
    #[serde(default)]
    pub context_manifest: Option<WorkspaceContextManifest>,
    #[serde(default)]
    pub metadata_version: i64,
    #[serde(default)]
    pub governance_policy_revision: i64,
    #[serde(default)]
    pub effective_governance_policy: Option<crate::governance::EffectiveGovernancePolicy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repo_exports: Vec<crate::shared_context::DataRepoExportRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivateWorkspaceRequest {
    pub workspace_id: String,
    pub new_epoch: i64,
    pub instance_token: String,
    pub checkout_sha: Option<String>,
    pub expected_context_revision: Option<i64>,
    pub expected_context_digest: Option<String>,
    pub source_branch: Option<String>,
    pub mode: MigrationMode,
    pub runtime_spec: WorkspaceRuntimeSpec,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
    #[serde(default)]
    pub resolved_resources: Option<crate::resources::ResolvedWorkspaceResourcesPayload>,
    #[serde(default)]
    pub resolved_shared_context: Option<crate::shared_context::ResolvedSharedContextPayload>,
    #[serde(default)]
    pub initial_runtime_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivateWorkspaceResponse {
    pub workspace_id: String,
    pub epoch: i64,
    pub git_branch: String,
    pub checked_out_sha: String,
    pub context_digest_sha256: String,
    pub context_revision: i64,
    pub status: WorkspaceStatus,
    pub pid: Option<u32>,
    #[serde(default)]
    pub active_data_dir: Option<String>,
    #[serde(default)]
    pub data_repo_branch: Option<String>,
    #[serde(default)]
    pub checked_out_data_sha: Option<String>,
    #[serde(default)]
    pub data_repo_dirty_count: u32,
    #[serde(default)]
    pub data_disk_used_mb: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repos_state: Vec<DataRepoRuntimeState>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecuteWorkspaceItemRequest {
    pub epoch: i64,
    pub instance_token: String,
    pub task: WorkTask,
    pub item: TaskItem,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecuteWorkspaceItemResponse {
    pub workspace_id: String,
    pub item_id: String,
    pub status: TaskItemStatus,
    pub pid: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentWorkspaceActionRequest {
    pub epoch: i64,
    pub instance_token: String,
    pub action: WorkspaceAction,
    #[serde(default)]
    pub retention_policy: Option<WorkspaceRetentionPolicy>,
    #[serde(default)]
    pub git_repo_url: Option<String>,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub action_version: Option<i64>,
    #[serde(default)]
    pub keep_workspace_active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_item_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentWorkspaceActionResponse {
    pub workspace_id: String,
    pub status: WorkspaceStatus,
    pub commit_sha: Option<String>,
    pub context_digest_sha256: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcWorkspaceRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub expected_epoch: i64,
    #[serde(default = "default_retain_secs")]
    pub retain_secs: u64,
}

fn default_retain_secs() -> u64 {
    1800
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcWorkspaceResponse {
    pub scheduled: bool,
    pub workspace_id: String,
    pub expected_epoch: i64,
    #[serde(default)]
    pub skipped_newer_epoch: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceRecoveryContextResponse {
    pub workspace_id: String,
    pub assigned_node_id: Option<String>,
    pub current_epoch: i64,
    pub instance_token: Option<String>,
    pub status: WorkspaceStatus,
    pub git_repo_url: String,
    pub git_base_ref: String,
    pub scoped_git_token: Option<String>,
    #[serde(default)]
    pub workspace_name: Option<String>,
    #[serde(default)]
    pub head_commit_sha: Option<String>,
    #[serde(default)]
    pub context_revision: i64,
    #[serde(default)]
    pub active_task: Option<WorkTask>,
    #[serde(default)]
    pub active_item: Option<TaskItem>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub resolved_resources: Option<crate::resources::ResolvedWorkspaceResourcesPayload>,
    #[serde(default)]
    pub resolved_shared_context: Option<crate::shared_context::ResolvedSharedContextPayload>,
    #[serde(default)]
    pub orchestrator_token: Option<String>,
    #[serde(default)]
    pub runtime_seq: u64,
    #[serde(default)]
    pub common_goal: Option<String>,
    #[serde(default)]
    pub retention_policy: Option<WorkspaceRetentionPolicy>,
    #[serde(default)]
    pub context_manifest: Option<WorkspaceContextManifest>,
    #[serde(default)]
    pub metadata_version: i64,
    #[serde(default)]
    pub governance_policy_revision: i64,
    #[serde(default)]
    pub effective_governance_policy: Option<crate::governance::EffectiveGovernancePolicy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repo_exports: Vec<crate::shared_context::DataRepoExportRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConflictFileDetail {
    pub path: String,
    #[serde(default)]
    pub control_content: Option<String>,
    #[serde(default)]
    pub node_content: Option<String>,
    #[serde(default)]
    pub node_sha256: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncWorkspaceFilesRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub epoch: i64,
    pub instance_token: String,
    pub git_repo_url: String,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
    pub target_commit_sha: String,
    pub target_context_revision: i64,
    #[serde(default)]
    pub changed_paths: Vec<String>,
    #[serde(default)]
    pub force_overwrite: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncWorkspaceFilesResponse {
    pub workspace_id: String,
    pub epoch: i64,
    pub synced_commit_sha: String,
    pub context_digest_sha256: String,
    #[serde(default)]
    pub conflict_paths: Vec<String>,
    #[serde(default)]
    pub conflicts: Vec<ConflictFileDetail>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushDataRepoRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub epoch: i64,
    #[serde(default)]
    pub instance_token: String,
    pub process_data_store: ProcessDataStoreConfig,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub enforce_sync_policy: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushDataRepoResponse {
    pub workspace_id: String,
    pub data_repo_branch: String,
    pub head_commit_sha: String,
    pub pushed_changes: bool,
    pub dirty_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub results: Vec<crate::api::DataRepoOpResult>,
    #[serde(default)]
    pub succeeded_count: usize,
    #[serde(default)]
    pub skipped_count: usize,
    #[serde(default)]
    pub failed_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshDataRepoRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub epoch: i64,
    #[serde(default)]
    pub instance_token: String,
    #[serde(default)]
    pub process_data_store: ProcessDataStoreConfig,
    #[serde(default)]
    pub repo_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncDataRepoConfigRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub epoch: i64,
    #[serde(default)]
    pub instance_token: String,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub force_remove_dirty: bool,
    #[serde(default)]
    pub removed_repo_mounts: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncDataRepoConfigResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub data_repo_branch: Option<String>,
    #[serde(default)]
    pub data_repo_head_sha: Option<String>,
    #[serde(default)]
    pub data_repo_dirty_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repos_state: Vec<DataRepoRuntimeState>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncWorkspaceMetadataRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub epoch: i64,
    #[serde(default)]
    pub instance_token: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub common_goal: Option<String>,
    #[serde(default)]
    pub retention_policy: Option<WorkspaceRetentionPolicy>,
    #[serde(default)]
    pub context_manifest: Option<WorkspaceContextManifest>,
    #[serde(default)]
    pub metadata_version: i64,
    #[serde(default)]
    pub force_reanchor: bool,
    #[serde(default)]
    pub rebuild_t2_memory: bool,
    #[serde(default)]
    pub sanitize_context_json: bool,
    #[serde(default)]
    pub prune_recent_delivery_keys: Vec<String>,
    #[serde(default)]
    pub governance_policy_revision: i64,
    #[serde(default)]
    pub effective_governance_policy: Option<crate::governance::EffectiveGovernancePolicy>,
    #[serde(default)]
    pub clear_governance_policy: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_repo_exports: Option<Vec<crate::shared_context::DataRepoExportRule>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunWorkspaceGuardsRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub instance_token: String,
    #[serde(default)]
    pub rule_ids: Vec<String>,
    #[serde(default)]
    pub effective_governance_policy: Option<crate::governance::EffectiveGovernancePolicy>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunWorkspaceGuardsResponse {
    pub workspace_id: String,
    pub policy_revision: i64,
    #[serde(default)]
    pub changed_files: Vec<String>,
    #[serde(default)]
    pub guard_runs: Vec<crate::governance::GuardRunEvidence>,
    #[serde(default)]
    pub total_duration_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncWorkspaceMetadataResponse {
    pub workspace_id: String,
    pub synced: bool,
    pub goal_changed: bool,
    pub checkpoint_triggered: bool,
    #[serde(default)]
    pub reanchor_scheduled: bool,
    #[serde(default)]
    pub pruned_delivery_count: usize,
    pub synced_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshDataRepoResponse {
    pub workspace_id: String,
    pub data_repo_branch: String,
    pub head_commit_sha: String,
    pub updated: bool,
    /// One of: `FAST_FORWARDED`, `ALREADY_UP_TO_DATE`, `DIRTY_SKIPPED`, `DIVERGED_SKIPPED`, `REMOTE_BRANCH_MISSING`.
    pub status: String,
    #[serde(default)]
    pub message: Option<String>,
    pub dirty_count: u32,
    #[serde(default)]
    pub ahead_count: u32,
    #[serde(default)]
    pub behind_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub results: Vec<crate::api::DataRepoOpResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceTmpStatsResponse {
    pub workspace_id: String,
    pub file_count: u64,
    pub dir_count: u64,
    pub total_bytes: u64,
    #[serde(default)]
    pub cache_file_count: u64,
    #[serde(default)]
    pub cache_dir_count: u64,
    #[serde(default)]
    pub cache_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CleanWorkspaceTmpResponse {
    pub workspace_id: String,
    pub removed_files: u64,
    pub removed_dirs: u64,
    pub freed_bytes: u64,
    pub remaining_bytes: u64,
    #[serde(default)]
    pub remaining_cache_bytes: u64,
    #[serde(default)]
    pub cleaned_caches: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentUploadChatAttachmentItem {
    pub filename: String,
    pub mime_type: String,
    pub content_base64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentUploadChatAttachmentsRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub files: Vec<AgentUploadChatAttachmentItem>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AgentWorkspaceGitStatusRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub scope: crate::api::GitStatusScopeFilter,
    #[serde(default)]
    pub refresh_remote: bool,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub workspace_git_repo_url: Option<String>,
    #[serde(default)]
    pub workspace_base_ref: Option<String>,
    #[serde(default)]
    pub workspace_expected_branch: Option<String>,
    #[serde(default)]
    pub workspace_scoped_git_token: Option<String>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub data_expected_branch: Option<String>,
    #[serde(default)]
    pub include_diff_stat: bool,
    #[serde(default)]
    pub include_diff_patch: bool,
    #[serde(default)]
    pub base_sha: Option<String>,
    #[serde(default)]
    pub workspace_base_sha: Option<String>,
    #[serde(default)]
    pub data_base_sha: Option<String>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub data_base_shas: BTreeMap<String, String>,
}

impl std::fmt::Debug for AgentWorkspaceGitStatusRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentWorkspaceGitStatusRequest")
            .field("workspace_id", &self.workspace_id)
            .field("work_dir", &self.work_dir)
            .field("scope", &self.scope)
            .field("refresh_remote", &self.refresh_remote)
            .field("force", &self.force)
            .field(
                "workspace_git_repo_url",
                &self
                    .workspace_git_repo_url
                    .as_deref()
                    .map(crate::api::sanitize_git_url_for_display),
            )
            .field("workspace_base_ref", &self.workspace_base_ref)
            .field("workspace_expected_branch", &self.workspace_expected_branch)
            .field(
                "workspace_scoped_git_token",
                &self
                    .workspace_scoped_git_token
                    .as_ref()
                    .map(|_| "<redacted>"),
            )
            .field(
                "process_data_store_enabled",
                &self.process_data_store.as_ref().map(|p| p.enabled),
            )
            .field(
                "process_data_store_repo_count",
                &self.process_data_store.as_ref().map(|p| p.repos.len()),
            )
            .field("data_expected_branch", &self.data_expected_branch)
            .field("include_diff_stat", &self.include_diff_stat)
            .field("include_diff_patch", &self.include_diff_patch)
            .field("base_sha", &self.base_sha)
            .field("workspace_base_sha", &self.workspace_base_sha)
            .field("data_base_sha", &self.data_base_sha)
            .field("repo_id", &self.repo_id)
            .field("data_base_shas_len", &self.data_base_shas.len())
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AgentWorkspaceGitDiffFilesRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub scope: crate::api::GitRepoScope,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub mode: crate::api::GitDiffCompareMode,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub workspace_base_ref: Option<String>,
    #[serde(default)]
    pub workspace_expected_branch: Option<String>,
    #[serde(default)]
    pub data_expected_branch: Option<String>,
}

impl std::fmt::Debug for AgentWorkspaceGitDiffFilesRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentWorkspaceGitDiffFilesRequest")
            .field("workspace_id", &self.workspace_id)
            .field("work_dir", &self.work_dir)
            .field("scope", &self.scope)
            .field("repo_id", &self.repo_id)
            .field("mode", &self.mode)
            .field(
                "process_data_store_enabled",
                &self.process_data_store.as_ref().map(|p| p.enabled),
            )
            .field("workspace_base_ref", &self.workspace_base_ref)
            .field("workspace_expected_branch", &self.workspace_expected_branch)
            .field("data_expected_branch", &self.data_expected_branch)
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AgentWorkspaceGitDiffFileRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub scope: crate::api::GitRepoScope,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub mode: crate::api::GitDiffCompareMode,
    pub path: String,
    #[serde(default)]
    pub old_path: Option<String>,
    #[serde(default)]
    pub context_lines: Option<u32>,
    #[serde(default)]
    pub max_bytes: Option<u32>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub workspace_base_ref: Option<String>,
    #[serde(default)]
    pub workspace_expected_branch: Option<String>,
    #[serde(default)]
    pub data_expected_branch: Option<String>,
}

impl std::fmt::Debug for AgentWorkspaceGitDiffFileRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentWorkspaceGitDiffFileRequest")
            .field("workspace_id", &self.workspace_id)
            .field("work_dir", &self.work_dir)
            .field("scope", &self.scope)
            .field("repo_id", &self.repo_id)
            .field("mode", &self.mode)
            .field("path", &self.path)
            .field("old_path", &self.old_path)
            .field("context_lines", &self.context_lines)
            .field("max_bytes", &self.max_bytes)
            .field(
                "process_data_store_enabled",
                &self.process_data_store.as_ref().map(|p| p.enabled),
            )
            .field("workspace_base_ref", &self.workspace_base_ref)
            .field("workspace_expected_branch", &self.workspace_expected_branch)
            .field("data_expected_branch", &self.data_expected_branch)
            .finish()
    }
}
