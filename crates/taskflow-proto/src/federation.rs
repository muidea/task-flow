use crate::{
    CredentialKind, GovernanceProfileCategory, GovernanceProfileSpec, KnowledgeVisibility,
    PortabilityDependencyKind, PortabilityPendingCredential, SharedKnowledgeEntry,
    SharedResourceSpec, WorkspaceExportMode, WorkspaceGitHistoryMode,
    WorkspaceImportDependencyMapping, WorkspaceImportIdStrategy,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const FEDERATION_CHANNEL_AUTH_HEADER: &str = "x-federation-channel-auth";
pub const FEDERATION_TRANSFER_ID_HEADER: &str = "x-federation-transfer-id";
pub const FEDERATION_BUNDLE_SHA256_HEADER: &str = "x-federation-bundle-sha256";
pub const FEDERATION_APPLY_OPTIONS_HEADER: &str = "x-federation-apply-options-b64";
pub const FEDERATION_DEFAULT_CHANNEL_IDLE_SECS: u64 = 900;
pub const FEDERATION_MIN_CHANNEL_IDLE_SECS: u64 = 1;
pub const FEDERATION_MAX_CHANNEL_IDLE_SECS: u64 = 86_400;
pub const FEDERATION_DEFAULT_WS_TRANSFER_TIMEOUT_SECS: u64 = 900;
pub const FEDERATION_MIN_WS_TRANSFER_TIMEOUT_SECS: u64 = 1;
pub const FEDERATION_MAX_WS_TRANSFER_TIMEOUT_SECS: u64 = 86_400;

pub const BUILTIN_GOVERNANCE_PROFILE_IDS: &[&str] = &[
    "gov-core-engineering",
    "gov-frontend-web",
    "gov-rust-workspace",
    "gov-node-web-project",
];

pub fn is_builtin_governance_profile_id(profile_id: &str) -> bool {
    BUILTIN_GOVERNANCE_PROFILE_IDS.contains(&profile_id.trim())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationRole {
    #[default]
    Standalone,
    Hub,
    Member,
}

impl FederationRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "STANDALONE",
            Self::Hub => "HUB",
            Self::Member => "MEMBER",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "STANDALONE" => Some(Self::Standalone),
            "HUB" => Some(Self::Hub),
            "MEMBER" => Some(Self::Member),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationTokenScope {
    #[default]
    CatalogOnly,
    AssetsSync,
    FullMigrate,
}

impl FederationTokenScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CatalogOnly => "CATALOG_ONLY",
            Self::AssetsSync => "ASSETS_SYNC",
            Self::FullMigrate => "FULL_MIGRATE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CATALOG_ONLY" => Some(Self::CatalogOnly),
            "ASSETS_SYNC" => Some(Self::AssetsSync),
            "FULL_MIGRATE" => Some(Self::FullMigrate),
            _ => None,
        }
    }

    pub fn allows_assets(self) -> bool {
        matches!(self, Self::AssetsSync | Self::FullMigrate)
    }

    pub fn allows_workspace_transfer(self) -> bool {
        matches!(self, Self::FullMigrate)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationAssetKind {
    Credential,
    SharedResource,
    GovernanceProfile,
    SharedKnowledgePack,
}

impl FederationAssetKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Credential => "CREDENTIAL",
            Self::SharedResource => "SHARED_RESOURCE",
            Self::GovernanceProfile => "GOVERNANCE_PROFILE",
            Self::SharedKnowledgePack => "SHARED_KNOWLEDGE_PACK",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CREDENTIAL" => Some(Self::Credential),
            "SHARED_RESOURCE" => Some(Self::SharedResource),
            "GOVERNANCE_PROFILE" => Some(Self::GovernanceProfile),
            "SHARED_KNOWLEDGE_PACK" => Some(Self::SharedKnowledgePack),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationOwnershipMode {
    #[default]
    HubManaged,
    DetachedCopy,
    CopyToHub,
}

impl FederationOwnershipMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HubManaged => "HUB_MANAGED",
            Self::DetachedCopy => "DETACHED_COPY",
            Self::CopyToHub => "COPY_TO_HUB",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "HUB_MANAGED" => Some(Self::HubManaged),
            "DETACHED_COPY" => Some(Self::DetachedCopy),
            "COPY_TO_HUB" => Some(Self::CopyToHub),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationAbsorbMode {
    #[default]
    CopyToHub,
    PromoteToHubManaged,
}

impl FederationAbsorbMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CopyToHub => "COPY_TO_HUB",
            Self::PromoteToHubManaged => "PROMOTE_TO_HUB_MANAGED",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationConflictAction {
    #[default]
    Skip,
    Overwrite,
    RemapNewId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationAssetSyncStatus {
    #[default]
    InSync,
    PendingPush,
    Drifted,
    Detached,
}

impl FederationAssetSyncStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InSync => "IN_SYNC",
            Self::PendingPush => "PENDING_PUSH",
            Self::Drifted => "DRIFTED",
            Self::Detached => "DETACHED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "IN_SYNC" => Some(Self::InSync),
            "PENDING_PUSH" => Some(Self::PendingPush),
            "DRIFTED" => Some(Self::Drifted),
            "DETACHED" => Some(Self::Detached),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationChannelStatus {
    #[default]
    Open,
    Closed,
    Expired,
}

impl FederationChannelStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "OPEN",
            Self::Closed => "CLOSED",
            Self::Expired => "EXPIRED",
        }
    }
}

// -----------------------------------------------------------------------------
// Config, Hub Members & Member Tokens
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationLocalConfig {
    pub cluster_id: String,
    pub cluster_name: String,
    #[serde(default)]
    pub role: FederationRole,
    #[serde(default)]
    pub member_enabled: bool,
    #[serde(default = "default_channel_idle_secs")]
    pub default_channel_idle_secs: u64,
    pub updated_at: String,
}

fn default_channel_idle_secs() -> u64 {
    FEDERATION_DEFAULT_CHANNEL_IDLE_SECS
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UpdateFederationConfigRequest {
    #[serde(default)]
    pub cluster_name: Option<String>,
    #[serde(default)]
    pub role: Option<FederationRole>,
    #[serde(default)]
    pub member_enabled: Option<bool>,
    #[serde(default)]
    pub default_channel_idle_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationMemberSummary {
    pub member_id: String,
    #[serde(default)]
    pub remote_cluster_id: Option<String>,
    pub name: String,
    pub endpoint_url: String,
    #[serde(default)]
    pub has_peer_token: bool,
    #[serde(default)]
    pub token_scope_cached: Option<FederationTokenScope>,
    #[serde(default)]
    pub allow_insecure_http: bool,
    #[serde(default)]
    pub allow_insecure_loopback: bool,
    #[serde(default)]
    pub active_channel_session_id: Option<String>,
    #[serde(default)]
    pub channel_open: bool,
    #[serde(default)]
    pub channel_expires_at: Option<String>,
    #[serde(default)]
    pub channel_scope: Option<FederationTokenScope>,
    #[serde(default)]
    pub pending_push_count: u64,
    #[serde(default)]
    pub last_catalog_snapshot: Option<FederationMemberCatalogSnapshot>,
    #[serde(default)]
    pub last_synced_at: Option<String>,
    #[serde(default)]
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateFederationMemberRequest {
    pub name: String,
    pub endpoint_url: String,
    pub peer_token: String,
    #[serde(default)]
    pub allow_insecure_http: bool,
    #[serde(default)]
    pub allow_insecure_loopback: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PatchFederationMemberRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub endpoint_url: Option<String>,
    #[serde(default)]
    pub peer_token: Option<String>,
    #[serde(default)]
    pub allow_insecure_http: Option<bool>,
    #[serde(default)]
    pub allow_insecure_loopback: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationMemberTokenSummary {
    pub token_id: String,
    pub label: String,
    pub scope: FederationTokenScope,
    #[serde(default)]
    pub allowed_cidrs: Vec<String>,
    #[serde(default)]
    pub window_expires_at: Option<String>,
    #[serde(default)]
    pub revoked_at: Option<String>,
    #[serde(default)]
    pub last_used_at: Option<String>,
    #[serde(default)]
    pub active: bool,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateFederationMemberTokenRequest {
    pub label: String,
    #[serde(default)]
    pub scope: FederationTokenScope,
    #[serde(default)]
    pub allowed_cidrs: Vec<String>,
    #[serde(default)]
    pub window_expires_at: Option<String>,
    #[serde(default)]
    pub window_ttl_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateFederationMemberTokenResponse {
    pub token: FederationMemberTokenSummary,
    /// Returned exactly once at issuance time; never persisted or echoed again.
    pub plaintext_token: String,
}

// -----------------------------------------------------------------------------
// Channel Open / Status & Zero-Plaintext Catalog Snapshot
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationChannelOpenWireRequest {
    pub hub_cluster_id: String,
    pub hub_cluster_name: String,
    pub hub_ephemeral_pubkey_b64: String,
    #[serde(default)]
    pub requested_idle_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationChannelOpenWireResponse {
    pub channel_session_id: String,
    pub member_cluster_id: String,
    pub member_cluster_name: String,
    pub member_ephemeral_pubkey_b64: String,
    pub scope: FederationTokenScope,
    pub idle_timeout_secs: u64,
    pub expires_at: String,
    pub catalog: FederationMemberCatalogSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationHubChannelOpenRequest {
    #[serde(default)]
    pub requested_idle_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationHubChannelStatusResponse {
    pub member: FederationMemberSummary,
    #[serde(default)]
    pub channel_session_id: Option<String>,
    #[serde(default)]
    pub channel_open: bool,
    #[serde(default)]
    pub expires_at: Option<String>,
    #[serde(default)]
    pub catalog: Option<FederationMemberCatalogSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationCatalogWorkspaceItem {
    pub workspace_id: String,
    pub name: String,
    pub owner_group: String,
    pub status: String,
    #[serde(default)]
    pub git_source_kind: String,
    #[serde(default)]
    pub has_pds: bool,
    #[serde(default)]
    pub pending_creds_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationCatalogCredentialItem {
    pub credential_id: String,
    pub name: String,
    pub kind: CredentialKind,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub masked_preview: String,
    #[serde(default)]
    pub revision: i64,
    #[serde(default)]
    pub managed_ownership: Option<FederationOwnershipMode>,
    #[serde(default)]
    pub managed_link_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationCatalogResourceItem {
    pub resource_id: String,
    pub name: String,
    pub kind: String,
    pub default_alias: String,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub revision: i64,
    #[serde(default)]
    pub referenced_credential_ids: Vec<String>,
    #[serde(default)]
    pub bastion_resource_id: Option<String>,
    #[serde(default)]
    pub managed_ownership: Option<FederationOwnershipMode>,
    #[serde(default)]
    pub managed_link_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationCatalogGovernanceItem {
    pub profile_id: String,
    pub slug: String,
    pub name: String,
    pub category: String,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub is_builtin: bool,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub revision: i64,
    #[serde(default)]
    pub managed_ownership: Option<FederationOwnershipMode>,
    #[serde(default)]
    pub managed_link_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationCatalogKnowledgePackItem {
    pub pack_id: String,
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub visibility: String,
    #[serde(default)]
    pub revision: i64,
    #[serde(default)]
    pub entry_count: u64,
    #[serde(default)]
    pub managed_ownership: Option<FederationOwnershipMode>,
    #[serde(default)]
    pub managed_link_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationMemberCatalogSnapshot {
    #[serde(default)]
    pub cluster_id: String,
    #[serde(default)]
    pub cluster_name: String,
    #[serde(default)]
    pub snapshot_at: String,
    #[serde(default)]
    pub workspaces: Vec<FederationCatalogWorkspaceItem>,
    #[serde(default)]
    pub credentials: Vec<FederationCatalogCredentialItem>,
    #[serde(default)]
    pub shared_resources: Vec<FederationCatalogResourceItem>,
    #[serde(default)]
    pub governance_profiles: Vec<FederationCatalogGovernanceItem>,
    #[serde(default)]
    pub shared_knowledge_packs: Vec<FederationCatalogKnowledgePackItem>,
}

// -----------------------------------------------------------------------------
// Asset Distribute / Absorb Preview, Execute & Encrypted Wire Transfer
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationAssetSelection {
    pub asset_kind: FederationAssetKind,
    pub asset_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAssetConflictResolution {
    pub asset_kind: Option<FederationAssetKind>,
    #[serde(default)]
    pub source_asset_id: String,
    #[serde(default)]
    pub action: FederationConflictAction,
    #[serde(default)]
    pub override_alias: Option<String>,
    #[serde(default)]
    pub override_slug: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationDistributePreviewRequest {
    #[serde(default)]
    pub selections: Vec<FederationAssetSelection>,
    #[serde(default = "default_true")]
    pub include_referenced_credentials: bool,
    #[serde(default)]
    pub pending_push_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAbsorbPreviewRequest {
    #[serde(default)]
    pub selections: Vec<FederationAssetSelection>,
    #[serde(default = "default_true")]
    pub include_referenced_credentials: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationAssetPreviewItem {
    pub asset_kind: FederationAssetKind,
    pub source_asset_id: String,
    pub source_label: String,
    #[serde(default)]
    pub source_key: Option<String>,
    #[serde(default)]
    pub source_revision: i64,
    #[serde(default)]
    pub accompanied_from_resource_id: Option<String>,
    #[serde(default)]
    pub builtin_aligned: bool,
    #[serde(default)]
    pub existing_link_id: Option<String>,
    #[serde(default)]
    pub existing_target_id: Option<String>,
    #[serde(default)]
    pub conflict_reason: Option<String>,
    #[serde(default)]
    pub conflict_target_id: Option<String>,
    #[serde(default)]
    pub recommended_action: FederationConflictAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAssetPreviewResponse {
    #[serde(default)]
    pub direction: String,
    #[serde(default)]
    pub items: Vec<FederationAssetPreviewItem>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationDistributeExecuteRequest {
    #[serde(default)]
    pub selections: Vec<FederationAssetSelection>,
    #[serde(default = "default_true")]
    pub include_referenced_credentials: bool,
    #[serde(default)]
    pub pending_push_only: bool,
    #[serde(default)]
    pub ownership_mode: FederationOwnershipMode,
    #[serde(default)]
    pub conflict_resolutions: Vec<FederationAssetConflictResolution>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAbsorbExecuteRequest {
    #[serde(default)]
    pub selections: Vec<FederationAssetSelection>,
    #[serde(default = "default_true")]
    pub include_referenced_credentials: bool,
    #[serde(default)]
    pub absorb_mode: FederationAbsorbMode,
    #[serde(default)]
    pub conflict_resolutions: Vec<FederationAssetConflictResolution>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationAssetTransferItemResult {
    pub asset_kind: FederationAssetKind,
    pub source_asset_id: String,
    #[serde(default)]
    pub target_asset_id: Option<String>,
    pub action_taken: String, // CREATED | OVERWRITTEN | REMAPPED | SKIPPED | BUILTIN_ALIGNED
    #[serde(default)]
    pub ownership_mode: Option<FederationOwnershipMode>,
    #[serde(default)]
    pub link_id: Option<String>,
    #[serde(default)]
    pub synced_revision: i64,
    #[serde(default)]
    pub synced_digest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAssetTransferResponse {
    pub transfer_id: String,
    pub direction: String,
    #[serde(default)]
    pub results: Vec<FederationAssetTransferItemResult>,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    #[serde(default)]
    pub promoted_count: u64,
    #[serde(default)]
    pub member: Option<FederationMemberSummary>,
}

/// Encrypted credential envelope sealed with ephemeral channel `FederationSessionKey`
/// (`X25519 + HKDF-SHA256 + CHACHA20_POLY1305`). Never carries plaintext secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationEncryptedCredentialEnvelope {
    pub source_credential_id: String,
    pub name: String,
    pub kind: CredentialKind,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub masked_preview: String,
    #[serde(default)]
    pub header_name: Option<String>,
    #[serde(default)]
    pub scheme: Option<String>,
    pub revision: i64,
    pub nonce_b64: String,
    pub ciphertext_b64: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationResourceTransferItem {
    pub source_resource_id: String,
    pub name: String,
    pub default_alias: String,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    pub spec: SharedResourceSpec,
    pub revision: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationGovernanceTransferItem {
    pub source_profile_id: String,
    pub slug: String,
    pub name: String,
    pub category: GovernanceProfileCategory,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub is_builtin: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub revision: i64,
    pub spec: GovernanceProfileSpec,
}

/// Cross-cluster shared knowledge pack transfer payload.
/// Intentionally omits `allowed_workspace_ids` and `origin_metadata` to enforce I10 isolation
/// and prevent false v2.20 `SHARED_PACK_ORIGIN_DRIFT` alerts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationKnowledgePackTransferItem {
    pub source_pack_id: String,
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub visibility: KnowledgeVisibility,
    pub revision: i64,
    #[serde(default)]
    pub entries: Vec<SharedKnowledgeEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAssetsReceiveWireRequest {
    pub transfer_id: String,
    pub sender_cluster_id: String,
    #[serde(default)]
    pub ownership_mode: FederationOwnershipMode,
    #[serde(default)]
    pub conflict_resolutions: Vec<FederationAssetConflictResolution>,
    #[serde(default)]
    pub credentials: Vec<FederationEncryptedCredentialEnvelope>,
    #[serde(default)]
    pub shared_resources: Vec<FederationResourceTransferItem>,
    #[serde(default)]
    pub governance_profiles: Vec<FederationGovernanceTransferItem>,
    #[serde(default)]
    pub shared_knowledge_packs: Vec<FederationKnowledgePackTransferItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAssetsReceiveWireResponse {
    pub transfer_id: String,
    #[serde(default)]
    pub results: Vec<FederationAssetTransferItemResult>,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    #[serde(default)]
    pub dispatched_sync_count: u64,
    #[serde(default)]
    pub pending_sync_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAssetsExportWireRequest {
    pub transfer_id: String,
    pub requester_cluster_id: String,
    #[serde(default)]
    pub selections: Vec<FederationAssetSelection>,
    #[serde(default = "default_true")]
    pub include_referenced_credentials: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationAssetsExportWireResponse {
    pub transfer_id: String,
    pub exporter_cluster_id: String,
    #[serde(default)]
    pub credentials: Vec<FederationEncryptedCredentialEnvelope>,
    #[serde(default)]
    pub shared_resources: Vec<FederationResourceTransferItem>,
    #[serde(default)]
    pub governance_profiles: Vec<FederationGovernanceTransferItem>,
    #[serde(default)]
    pub shared_knowledge_packs: Vec<FederationKnowledgePackTransferItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationPromoteLinkEntry {
    pub asset_kind: FederationAssetKind,
    pub member_asset_id: String,
    pub hub_asset_id: String,
    #[serde(default)]
    pub synced_revision: i64,
    #[serde(default)]
    pub synced_digest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationPromoteLinksWireRequest {
    pub hub_cluster_id: String,
    #[serde(default)]
    pub entries: Vec<FederationPromoteLinkEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FederationPromoteLinksWireResponse {
    #[serde(default)]
    pub promoted_count: u64,
}

// -----------------------------------------------------------------------------
// Links, Detach & Audits
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationAssetLink {
    pub link_id: String,
    pub side: String,
    #[serde(default)]
    pub peer_member_id: Option<String>,
    pub remote_cluster_id: String,
    pub asset_kind: FederationAssetKind,
    pub hub_asset_id: String,
    pub member_asset_id: String,
    pub ownership_mode: FederationOwnershipMode,
    pub sync_status: FederationAssetSyncStatus,
    pub synced_revision: i64,
    #[serde(default)]
    pub synced_digest: Option<String>,
    pub last_synced_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FederationAssetLinksQuery {
    #[serde(default)]
    pub peer_member_id: Option<String>,
    #[serde(default)]
    pub asset_kind: Option<FederationAssetKind>,
    #[serde(default)]
    pub sync_status: Option<FederationAssetSyncStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationDetachAssetResponse {
    pub link: FederationAssetLink,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationOperationAudit {
    pub audit_id: String,
    #[serde(default)]
    pub channel_session_id: Option<String>,
    pub direction: String,
    #[serde(default)]
    pub remote_cluster_id: Option<String>,
    #[serde(default)]
    pub asset_kind: Option<FederationAssetKind>,
    pub summary: String,
    #[serde(default)]
    pub detail_json: String,
    pub result_status: String,
    #[serde(default)]
    pub error_message: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FederationAuditsQuery {
    #[serde(default)]
    pub limit: Option<u64>,
    #[serde(default)]
    pub direction: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FederationIdMapResponse {
    #[serde(default)]
    pub remapped_ids: BTreeMap<String, String>,
}

// -----------------------------------------------------------------------------
// Phase 3: Hub-Initiated Workspace Distribute & Absorb (migration 0042)
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationWorkspaceTransferDirection {
    #[default]
    Distribute,
    Absorb,
}

impl FederationWorkspaceTransferDirection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Distribute => "DISTRIBUTE",
            Self::Absorb => "ABSORB",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "DISTRIBUTE" => Some(Self::Distribute),
            "ABSORB" => Some(Self::Absorb),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationWorkspaceTransferPhase {
    #[default]
    Preflight,
    Frozen,
    Streaming,
    AppliedPendingAck,
    Committed,
    RolledBack,
    Failed,
}

impl FederationWorkspaceTransferPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preflight => "PREFLIGHT",
            Self::Frozen => "FROZEN",
            Self::Streaming => "STREAMING",
            Self::AppliedPendingAck => "APPLIED_PENDING_ACK",
            Self::Committed => "COMMITTED",
            Self::RolledBack => "ROLLED_BACK",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "PREFLIGHT" => Some(Self::Preflight),
            "FROZEN" => Some(Self::Frozen),
            "STREAMING" => Some(Self::Streaming),
            "APPLIED_PENDING_ACK" => Some(Self::AppliedPendingAck),
            "COMMITTED" => Some(Self::Committed),
            "ROLLED_BACK" => Some(Self::RolledBack),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FederationWorkspaceTransferAckDecision {
    #[default]
    Committed,
    RolledBack,
}

impl FederationWorkspaceTransferAckDecision {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Committed => "COMMITTED",
            Self::RolledBack => "ROLLED_BACK",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceDependencyGap {
    pub dep_key: String,
    #[serde(default)]
    pub kind: Option<PortabilityDependencyKind>,
    pub source_ref_id: String,
    pub source_label: String,
    #[serde(default)]
    pub usage_sites: Vec<String>,
    #[serde(default)]
    pub required_for_activation: bool,
    /// One of: `BUILTIN_ALIGNED` | `ALREADY_LINKED` | `LINKED_PENDING_PUSH` |
    /// `MISSING_CAN_ACCOMPANY` | `MANUAL_REBIND_OR_UNBIND`.
    pub gap_status: String,
    #[serde(default)]
    pub can_accompany_sync: bool,
    #[serde(default)]
    pub suggested_target_ref_id: Option<String>,
    #[serde(default)]
    pub conflict_reason: Option<String>,
    #[serde(default)]
    pub conflict_target_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceTransferPreflightRequest {
    pub workspace_id: String,
    #[serde(default = "default_migrate_export_mode")]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
}

fn default_migrate_export_mode() -> WorkspaceExportMode {
    WorkspaceExportMode::Migrate
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceTransferPreflightResponse {
    pub direction: FederationWorkspaceTransferDirection,
    pub member_id: String,
    pub workspace_id: String,
    pub workspace_status: String,
    pub estimated_bundle_bytes: u64,
    pub pds_writable_clean: bool,
    pub pds_check_message: String,
    pub downstream_consumers_count: u64,
    #[serde(default)]
    pub workspace_id_conflict: bool,
    #[serde(default)]
    pub recommended_id_strategy: WorkspaceImportIdStrategy,
    #[serde(default)]
    pub dependency_gaps: Vec<FederationWorkspaceDependencyGap>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub blockers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceDistributeExecuteRequest {
    pub workspace_id: String,
    #[serde(default = "default_migrate_export_mode")]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
    #[serde(default = "default_true")]
    pub auto_pause: bool,
    #[serde(default = "default_true")]
    pub accompany_missing_assets: bool,
    #[serde(default)]
    pub accompany_ownership_mode: FederationOwnershipMode,
    #[serde(default)]
    pub asset_conflict_resolutions: Vec<FederationAssetConflictResolution>,
    #[serde(default)]
    pub id_strategy: WorkspaceImportIdStrategy,
    #[serde(default)]
    pub target_workspace_id: Option<String>,
    #[serde(default)]
    pub target_owner_group: Option<String>,
    #[serde(default)]
    pub allow_missing_required_creds_unbound: bool,
    #[serde(default)]
    pub dependency_mappings: Vec<WorkspaceImportDependencyMapping>,
    #[serde(default)]
    pub transfer_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceAbsorbExecuteRequest {
    pub workspace_id: String,
    #[serde(default = "default_migrate_export_mode")]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
    #[serde(default = "default_true")]
    pub auto_pause: bool,
    #[serde(default = "default_true")]
    pub accompany_missing_assets: bool,
    #[serde(default)]
    pub accompany_absorb_mode: FederationAbsorbMode,
    #[serde(default)]
    pub asset_conflict_resolutions: Vec<FederationAssetConflictResolution>,
    #[serde(default)]
    pub id_strategy: WorkspaceImportIdStrategy,
    #[serde(default)]
    pub target_workspace_id: Option<String>,
    #[serde(default)]
    pub target_owner_group: Option<String>,
    #[serde(default)]
    pub allow_missing_required_creds_unbound: bool,
    #[serde(default)]
    pub dependency_mappings: Vec<WorkspaceImportDependencyMapping>,
    #[serde(default)]
    pub transfer_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceTransferRecord {
    pub transfer_id: String,
    pub side: String,
    pub channel_session_id: String,
    pub peer_cluster_id: String,
    pub direction: FederationWorkspaceTransferDirection,
    pub source_workspace_id: String,
    #[serde(default)]
    pub target_workspace_id: Option<String>,
    pub export_mode: String,
    pub git_history_mode: String,
    pub phase: FederationWorkspaceTransferPhase,
    #[serde(default)]
    pub prev_workspace_status: Option<String>,
    #[serde(default)]
    pub bundle_sha256: Option<String>,
    #[serde(default)]
    pub staging_id: Option<String>,
    #[serde(default)]
    pub accompanied_assets_json: String,
    #[serde(default)]
    pub dependency_mapping_json: String,
    #[serde(default)]
    pub last_error: Option<String>,
    pub expires_at: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FederationWorkspaceTransfersQuery {
    #[serde(default)]
    pub limit: Option<u64>,
    #[serde(default)]
    pub direction: Option<FederationWorkspaceTransferDirection>,
    #[serde(default)]
    pub phase: Option<FederationWorkspaceTransferPhase>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceTransferExecuteResponse {
    pub transfer: FederationWorkspaceTransferRecord,
    pub target_workspace_id: String,
    pub target_workspace_status: String,
    #[serde(default)]
    pub id_remap: BTreeMap<String, String>,
    #[serde(default)]
    pub accompanied_assets: Vec<FederationAssetTransferItemResult>,
    #[serde(default)]
    pub pending_required_credentials: Vec<PortabilityPendingCredential>,
    #[serde(default)]
    pub ack_delivered: bool,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub member: Option<FederationMemberSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspacePreflightWireRequest {
    pub workspace_id: String,
    #[serde(default = "default_migrate_export_mode")]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceExportWireRequest {
    pub transfer_id: String,
    pub workspace_id: String,
    #[serde(default = "default_migrate_export_mode")]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
    #[serde(default = "default_true")]
    pub auto_pause: bool,
    #[serde(default)]
    pub transfer_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceReceiveOptions {
    #[serde(default)]
    pub id_strategy: WorkspaceImportIdStrategy,
    #[serde(default)]
    pub target_workspace_id: Option<String>,
    #[serde(default)]
    pub target_owner_group: Option<String>,
    #[serde(default)]
    pub allow_missing_required_creds_unbound: bool,
    #[serde(default)]
    pub dependency_mappings: Vec<WorkspaceImportDependencyMapping>,
    pub source_workspace_id: String,
    #[serde(default = "default_migrate_export_mode")]
    pub export_mode: WorkspaceExportMode,
    #[serde(default)]
    pub git_history_mode: WorkspaceGitHistoryMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceReceiveWireResponse {
    pub transfer_id: String,
    pub target_workspace_id: String,
    pub target_workspace_status: String,
    #[serde(default)]
    pub id_remap: BTreeMap<String, String>,
    #[serde(default)]
    pub pending_required_credentials: Vec<PortabilityPendingCredential>,
    #[serde(default)]
    pub warnings: Vec<String>,
    pub bundle_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceTransferAckWireRequest {
    pub decision: FederationWorkspaceTransferAckDecision,
    #[serde(default)]
    pub target_workspace_id: Option<String>,
    #[serde(default)]
    pub target_cluster_label: Option<String>,
    #[serde(default)]
    pub bundle_sha256: Option<String>,
    #[serde(default)]
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederationWorkspaceTransferAckWireResponse {
    pub transfer_id: String,
    pub phase: FederationWorkspaceTransferPhase,
    pub source_workspace_id: String,
    pub source_workspace_status: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn federation_enums_default_and_roundtrip() {
        assert_eq!(FederationRole::default(), FederationRole::Standalone);
        assert_eq!(
            FederationTokenScope::default(),
            FederationTokenScope::CatalogOnly
        );
        assert!(!FederationTokenScope::CatalogOnly.allows_assets());
        assert!(FederationTokenScope::AssetsSync.allows_assets());
        assert!(!FederationTokenScope::AssetsSync.allows_workspace_transfer());
        assert!(FederationTokenScope::FullMigrate.allows_workspace_transfer());
        assert_eq!(
            FederationAbsorbMode::default(),
            FederationAbsorbMode::CopyToHub
        );
        assert_eq!(
            FederationOwnershipMode::default(),
            FederationOwnershipMode::HubManaged
        );
        assert!(is_builtin_governance_profile_id("gov-core-engineering"));
        assert!(!is_builtin_governance_profile_id("gov-custom-abc"));

        let req: FederationDistributeExecuteRequest = serde_json::from_str("{}").unwrap();
        assert!(req.include_referenced_credentials);
        assert_eq!(req.ownership_mode, FederationOwnershipMode::HubManaged);

        let absorb: FederationAbsorbExecuteRequest = serde_json::from_str("{}").unwrap();
        assert!(absorb.include_referenced_credentials);
        assert_eq!(absorb.absorb_mode, FederationAbsorbMode::CopyToHub);

        let raw_kind = serde_json::to_string(&FederationAssetKind::SharedKnowledgePack).unwrap();
        assert_eq!(raw_kind, "\"SHARED_KNOWLEDGE_PACK\"");
    }

    #[test]
    fn federation_phase3_ws_transfer_defaults_and_roundtrip() {
        assert_eq!(
            FederationWorkspaceTransferDirection::default(),
            FederationWorkspaceTransferDirection::Distribute
        );
        assert_eq!(
            FederationWorkspaceTransferPhase::parse("APPLIED_PENDING_ACK"),
            Some(FederationWorkspaceTransferPhase::AppliedPendingAck)
        );
        let dist: FederationWorkspaceDistributeExecuteRequest =
            serde_json::from_str(r#"{"workspace_id":"WS-1"}"#).unwrap();
        assert_eq!(dist.export_mode, WorkspaceExportMode::Migrate);
        assert!(dist.auto_pause);
        assert!(dist.accompany_missing_assets);
        assert_eq!(
            dist.accompany_ownership_mode,
            FederationOwnershipMode::HubManaged
        );
        let abs: FederationWorkspaceAbsorbExecuteRequest =
            serde_json::from_str(r#"{"workspace_id":"WS-2"}"#).unwrap();
        assert_eq!(abs.export_mode, WorkspaceExportMode::Migrate);
        assert!(abs.auto_pause);
        assert!(abs.accompany_missing_assets);
        assert_eq!(abs.accompany_absorb_mode, FederationAbsorbMode::CopyToHub);
        let ack = FederationWorkspaceTransferAckWireRequest {
            decision: FederationWorkspaceTransferAckDecision::RolledBack,
            target_workspace_id: None,
            target_cluster_label: None,
            bundle_sha256: None,
            error_message: Some("apply failed".into()),
        };
        let encoded = serde_json::to_string(&ack).unwrap();
        assert!(encoded.contains("ROLLED_BACK"));
        let decoded: FederationWorkspaceTransferAckWireRequest =
            serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, ack);
    }
}
