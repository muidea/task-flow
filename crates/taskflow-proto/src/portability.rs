use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const PORTABILITY_BUNDLE_SCHEMA_VERSION: u32 = 1;
pub const PORTABILITY_MAX_BUNDLE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
pub const PORTABILITY_MAX_UNCOMPRESSED_BYTES: u64 = 4 * 1024 * 1024 * 1024;
pub const PORTABILITY_MAX_ENTRIES: usize = 4096;
pub const PORTABILITY_MAX_MANIFEST_BYTES: usize = 64 * 1024;
pub const PORTABILITY_MAX_DEP_MANIFEST_BYTES: usize = 1024 * 1024;
pub const PORTABILITY_MAX_SNAPSHOT_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceExportMode {
    #[default]
    Migrate,
    Clone,
}

impl WorkspaceExportMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Migrate => "MIGRATE",
            Self::Clone => "CLONE",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceGitHistoryMode {
    #[default]
    HeadSnapshot,
    FullHistory,
}

impl WorkspaceGitHistoryMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HeadSnapshot => "HEAD_SNAPSHOT",
            Self::FullHistory => "FULL_HISTORY",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceImportIdStrategy {
    #[default]
    KeepIds,
    RemapIds,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PortabilityDependencyKind {
    Credential,
    SharedResource,
    GovernanceProfile,
    SharedKnowledgePack,
    UpstreamWorkspaceExport,
}

impl PortabilityDependencyKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Credential => "CREDENTIAL",
            Self::SharedResource => "SHARED_RESOURCE",
            Self::GovernanceProfile => "GOVERNANCE_PROFILE",
            Self::SharedKnowledgePack => "SHARED_KNOWLEDGE_PACK",
            Self::UpstreamWorkspaceExport => "UPSTREAM_WORKSPACE_EXPORT",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PortabilityDepAction {
    #[default]
    UnbindSkip,
    Rebind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PortabilityPendingCredential {
    #[serde(default)]
    pub dep_key: String,
    #[serde(default)]
    pub usage_site: String,
    #[serde(default)]
    pub source_label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PortabilitySnapshotCounts {
    #[serde(default)]
    pub tasks: u64,
    #[serde(default)]
    pub items: u64,
    #[serde(default)]
    pub authoritative_states: u64,
    #[serde(default)]
    pub queued_turns: u64,
    #[serde(default)]
    pub review_cycles: u64,
    #[serde(default)]
    pub subsessions: u64,
    #[serde(default)]
    pub drafts: u64,
    #[serde(default)]
    pub draft_attachments: u64,
    #[serde(default)]
    pub open_todos: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PortabilityDependencyItem {
    #[serde(default)]
    pub dep_key: String,
    pub kind: Option<PortabilityDependencyKind>,
    #[serde(default)]
    pub source_ref_id: String,
    #[serde(default)]
    pub source_slug: Option<String>,
    #[serde(default)]
    pub source_label: String,
    #[serde(default)]
    pub usage_sites: Vec<String>,
    #[serde(default)]
    pub required_for_activation: bool,
    #[serde(default)]
    pub pinned_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_meta: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceDependencyManifest {
    #[serde(default)]
    pub items: Vec<PortabilityDependencyItem>,
    #[serde(default)]
    pub source_exports_downstream_note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ExportGitRefs {
    #[serde(default)]
    pub default_branch: String,
    #[serde(default)]
    pub original_head_commit_sha: Option<String>,
    #[serde(default)]
    pub packaged_head_commit_sha: Option<String>,
    #[serde(default)]
    pub branches: BTreeMap<String, String>,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportBundleManifest {
    #[serde(default = "default_bundle_schema_version")]
    pub bundle_schema_version: u32,
    #[serde(default)]
    pub min_taskflow_version: String,
    #[serde(default)]
    pub source_taskflow_version: String,
    #[serde(default)]
    pub exported_at: String,
    #[serde(default)]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
    #[serde(default)]
    pub origin_workspace_id: String,
    #[serde(default)]
    pub origin_workspace_name: String,
    #[serde(default)]
    pub origin_owner_group: String,
    #[serde(default)]
    pub git_source_kind: String,
    #[serde(default)]
    pub pds_layout_mode: Option<String>,
    #[serde(default)]
    pub counts: PortabilitySnapshotCounts,
    #[serde(default)]
    pub redaction_hits: u64,
    #[serde(default)]
    pub bundle_digest_sha256: String,
}

fn default_bundle_schema_version() -> u32 {
    PORTABILITY_BUNDLE_SCHEMA_VERSION
}

impl Default for ExportBundleManifest {
    fn default() -> Self {
        Self {
            bundle_schema_version: PORTABILITY_BUNDLE_SCHEMA_VERSION,
            min_taskflow_version: String::new(),
            source_taskflow_version: String::new(),
            exported_at: String::new(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            origin_workspace_id: String::new(),
            origin_workspace_name: String::new(),
            origin_owner_group: String::new(),
            git_source_kind: String::new(),
            pds_layout_mode: None,
            counts: PortabilitySnapshotCounts::default(),
            redaction_hits: 0,
            bundle_digest_sha256: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceExportPreflightRequest {
    #[serde(default)]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceExportPreflightResponse {
    pub workspace_id: String,
    pub workspace_status: String,
    #[serde(default)]
    pub estimated_bundle_bytes: u64,
    #[serde(default)]
    pub pds_writable_clean: bool,
    #[serde(default)]
    pub pds_check_message: String,
    #[serde(default)]
    pub dependencies: Vec<PortabilityDependencyItem>,
    #[serde(default)]
    pub downstream_consumers_count: u64,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub blockers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceExportRequest {
    #[serde(default)]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
    #[serde(default)]
    pub auto_pause: bool,
    #[serde(default)]
    pub target_cluster_label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceImportDependencyMapping {
    #[serde(default)]
    pub dep_key: String,
    #[serde(default)]
    pub action: PortabilityDepAction,
    #[serde(default)]
    pub target_ref_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceImportInspectResponse {
    pub staging_id: String,
    pub expires_at: String,
    pub manifest: ExportBundleManifest,
    #[serde(default)]
    pub workspace_id_conflict: bool,
    #[serde(default)]
    pub conflicting_ids: Vec<String>,
    #[serde(default)]
    pub dependencies: Vec<PortabilityDependencyItem>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub blockers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceImportApplyRequest {
    #[serde(default)]
    pub id_strategy: WorkspaceImportIdStrategy,
    #[serde(default)]
    pub target_workspace_id: Option<String>,
    #[serde(default)]
    pub target_owner_group: Option<String>,
    #[serde(default)]
    pub dependency_mappings: Vec<WorkspaceImportDependencyMapping>,
    #[serde(default)]
    pub allow_missing_required_creds_unbound: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceImportApplyResponse {
    pub workspace: crate::model::Workspace,
    #[serde(default)]
    pub id_remap: BTreeMap<String, String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub pending_required_credentials: Vec<PortabilityPendingCredential>,
    #[serde(default)]
    pub audit_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct MigratedOutMeta {
    #[serde(default)]
    pub mode: WorkspaceExportMode,
    #[serde(default)]
    pub migrated_at: String,
    #[serde(default)]
    pub target_cluster_label: Option<String>,
    #[serde(default)]
    pub target_workspace_id: Option<String>,
    #[serde(default)]
    pub bundle_digest_sha256: Option<String>,
    #[serde(default)]
    pub transfer_channel: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspacePortabilityAudit {
    #[serde(default)]
    pub audit_id: String,
    #[serde(default)]
    pub direction: String,
    #[serde(default)]
    pub channel: String,
    #[serde(default)]
    pub workspace_id: String,
    #[serde(default)]
    pub origin_workspace_id: String,
    #[serde(default)]
    pub export_mode: String,
    #[serde(default)]
    pub git_history_mode: String,
    #[serde(default)]
    pub bundle_sha256: Option<String>,
    #[serde(default)]
    pub redaction_hits: u64,
    #[serde(default)]
    pub id_remap_json: String,
    #[serde(default)]
    pub dependency_mapping_json: String,
    #[serde(default)]
    pub result_status: String,
    #[serde(default)]
    pub error_message: Option<String>,
    #[serde(default)]
    pub created_at: String,
}
