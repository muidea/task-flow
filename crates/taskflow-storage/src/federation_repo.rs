use crate::repo::{TaskFlowRepo, db_err, now_utc_str};
use crate::resources_repo::clean_tags;
use crate::shared_context_repo::compute_pack_revision_digest;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, Sqlite, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use taskflow_proto::{
    CreateFederationMemberRequest, CreateFederationMemberTokenRequest,
    CreateFederationMemberTokenResponse, CredentialKind, CredentialSecretPayload,
    FEDERATION_DEFAULT_CHANNEL_IDLE_SECS, FEDERATION_MAX_CHANNEL_IDLE_SECS,
    FEDERATION_MIN_CHANNEL_IDLE_SECS, FederationAssetConflictResolution, FederationAssetKind,
    FederationAssetLink, FederationAssetLinksQuery, FederationAssetSyncStatus,
    FederationAssetTransferItemResult, FederationAuditsQuery, FederationCatalogCredentialItem,
    FederationCatalogGovernanceItem, FederationCatalogKnowledgePackItem,
    FederationCatalogResourceItem, FederationCatalogWorkspaceItem, FederationConflictAction,
    FederationDetachAssetResponse, FederationGovernanceTransferItem,
    FederationKnowledgePackTransferItem, FederationLocalConfig, FederationMemberCatalogSnapshot,
    FederationMemberSummary, FederationMemberTokenSummary, FederationOperationAudit,
    FederationOwnershipMode, FederationPromoteLinkEntry, FederationResourceTransferItem,
    FederationRole, FederationTokenScope, FederationWorkspaceTransferDirection,
    FederationWorkspaceTransferPhase, FederationWorkspaceTransferRecord,
    FederationWorkspaceTransfersQuery, GitRepoSource, GovernanceProfileCategory,
    GovernanceProfileSpec, KnowledgeVisibility, MigratedOutMeta, PatchFederationMemberRequest,
    SharedKnowledgeEntry, SharedResourceSpec, TaskFlowError, TaskFlowResult,
    UpdateFederationConfigRequest, WorkspaceExportMode, WorkspaceGitHistoryMode,
    is_builtin_governance_profile_id, parse_credential_ref_id, validate_resource_alias,
    validate_shared_slug,
};
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(Debug, Clone)]
pub struct LoadedCredentialForTransfer {
    pub source_credential_id: String,
    pub name: String,
    pub kind: CredentialKind,
    pub owner_group: String,
    pub tags: Vec<String>,
    pub description: String,
    pub masked_preview: String,
    pub header_name: Option<String>,
    pub scheme: Option<String>,
    pub revision: i64,
    pub payload: CredentialSecretPayload,
}

#[derive(Debug, Clone, Default)]
pub struct LoadedFederationAssetsBundle {
    pub credentials: Vec<LoadedCredentialForTransfer>,
    pub shared_resources: Vec<FederationResourceTransferItem>,
    pub governance_profiles: Vec<FederationGovernanceTransferItem>,
    pub shared_knowledge_packs: Vec<FederationKnowledgePackTransferItem>,
}

#[derive(Debug, Clone)]
pub struct FederationReceivedAssetsInput {
    pub side: String, // "HUB" | "MEMBER"
    pub peer_member_id: Option<String>,
    pub remote_cluster_id: String,
    pub ownership_mode: FederationOwnershipMode,
    pub conflict_resolutions: Vec<FederationAssetConflictResolution>,
    pub credentials: Vec<LoadedCredentialForTransfer>,
    pub shared_resources: Vec<FederationResourceTransferItem>,
    pub governance_profiles: Vec<FederationGovernanceTransferItem>,
    pub shared_knowledge_packs: Vec<FederationKnowledgePackTransferItem>,
}

#[derive(Debug, Clone, Default)]
pub struct FederationApplyAssetsOutcome {
    pub results: Vec<FederationAssetTransferItemResult>,
    pub affected_resource_ws_ids: Vec<String>,
    pub affected_governance_ws_ids: Vec<String>,
    pub affected_shared_context_ws_ids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct VerifiedMemberToken {
    pub token_id: String,
    pub label: String,
    pub scope: FederationTokenScope,
    pub allowed_cidrs: Vec<String>,
    pub window_expires_at: Option<String>,
}

#[derive(Debug, Clone, FromRow)]
struct FedConfigRow {
    cluster_id: String,
    cluster_name: String,
    role: String,
    member_enabled: i64,
    default_channel_idle_secs: i64,
    updated_at: String,
}

#[derive(Debug, Clone, FromRow)]
struct FedCatalogWsRow {
    workspace_id: String,
    name: String,
    owner_group: String,
    status: String,
    git_source_json: String,
    process_data_store_json: Option<String>,
    portability_pending_creds_json: Option<String>,
}

#[derive(Debug, Clone, FromRow)]
struct FedCatalogCredRow {
    credential_id: String,
    name: String,
    kind: String,
    owner_group: String,
    tags_json: String,
    description: String,
    masked_preview: String,
    revision: i64,
}

#[derive(Debug, Clone, FromRow)]
struct FedCatalogGovRow {
    profile_id: String,
    slug: String,
    name: String,
    category: String,
    owner_group: String,
    is_builtin: i64,
    enabled: i64,
    revision: i64,
}

#[derive(Debug, Clone, FromRow)]
struct FedTransferCredRow {
    credential_id: String,
    name: String,
    kind: String,
    owner_group: String,
    tags_json: String,
    description: String,
    masked_preview: String,
    header_name: Option<String>,
    scheme: Option<String>,
    secret_nonce: Vec<u8>,
    secret_cipher: Vec<u8>,
    revision: i64,
}

#[derive(Debug, Clone, FromRow)]
struct FedTransferGovRow {
    profile_id: String,
    slug: String,
    name: String,
    category: String,
    owner_group: String,
    tags_json: String,
    description: String,
    is_builtin: i64,
    enabled: i64,
    revision: i64,
    spec_json: String,
}

#[derive(Debug, Clone, FromRow)]
struct FedTransferSkpRow {
    pack_id: String,
    slug: String,
    name: String,
    owner_group: String,
    tags_json: String,
    description: String,
    visibility: String,
    revision: i64,
    entries_json: String,
}

#[derive(Debug, Clone, FromRow)]
struct FedWorkspaceTransferRow {
    transfer_id: String,
    side: String,
    channel_session_id: String,
    peer_cluster_id: String,
    direction: String,
    source_workspace_id: String,
    target_workspace_id: Option<String>,
    export_mode: String,
    git_history_mode: String,
    phase: String,
    prev_workspace_status: Option<String>,
    bundle_sha256: Option<String>,
    staging_id: Option<String>,
    accompanied_assets_json: String,
    dependency_mapping_json: String,
    last_error: Option<String>,
    expires_at: String,
    created_at: String,
    updated_at: String,
}

impl FedWorkspaceTransferRow {
    fn into_record(self) -> FederationWorkspaceTransferRecord {
        FederationWorkspaceTransferRecord {
            transfer_id: self.transfer_id,
            side: self.side,
            channel_session_id: self.channel_session_id,
            peer_cluster_id: self.peer_cluster_id,
            direction: FederationWorkspaceTransferDirection::parse(&self.direction)
                .unwrap_or(FederationWorkspaceTransferDirection::Distribute),
            source_workspace_id: self.source_workspace_id,
            target_workspace_id: self.target_workspace_id,
            export_mode: self.export_mode,
            git_history_mode: self.git_history_mode,
            phase: FederationWorkspaceTransferPhase::parse(&self.phase)
                .unwrap_or(FederationWorkspaceTransferPhase::Failed),
            prev_workspace_status: self.prev_workspace_status,
            bundle_sha256: self.bundle_sha256,
            staging_id: self.staging_id,
            accompanied_assets_json: self.accompanied_assets_json,
            dependency_mapping_json: self.dependency_mapping_json,
            last_error: self.last_error,
            expires_at: self.expires_at,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreateWorkspaceTransferInput<'a> {
    pub transfer_id: &'a str,
    pub side: &'a str,
    pub channel_session_id: &'a str,
    pub peer_cluster_id: &'a str,
    pub direction: FederationWorkspaceTransferDirection,
    pub source_workspace_id: &'a str,
    pub target_workspace_id: Option<&'a str>,
    pub export_mode: WorkspaceExportMode,
    pub git_history_mode: WorkspaceGitHistoryMode,
    pub phase: FederationWorkspaceTransferPhase,
    pub staging_id: Option<&'a str>,
    pub accompanied_assets_json: &'a str,
    pub dependency_mapping_json: &'a str,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone)]
pub struct FreezeWorkspaceTransferInput<'a> {
    pub transfer_id: &'a str,
    pub side: &'a str,
    pub channel_session_id: &'a str,
    pub peer_cluster_id: &'a str,
    pub direction: FederationWorkspaceTransferDirection,
    pub source_workspace_id: &'a str,
    pub export_mode: WorkspaceExportMode,
    pub git_history_mode: WorkspaceGitHistoryMode,
    pub rollback_status_override: Option<&'a str>,
    pub accompanied_assets_json: &'a str,
    pub dependency_mapping_json: &'a str,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Default)]
pub struct UpdateWorkspaceTransferProgress<'a> {
    pub phase: Option<FederationWorkspaceTransferPhase>,
    pub bundle_sha256: Option<&'a str>,
    pub staging_id: Option<Option<&'a str>>,
    pub target_workspace_id: Option<&'a str>,
    pub accompanied_assets_json: Option<&'a str>,
    pub dependency_mapping_json: Option<&'a str>,
    pub last_error: Option<Option<&'a str>>,
}

#[derive(Debug, Clone, FromRow)]
struct FedMemberRow {
    member_id: String,
    remote_cluster_id: Option<String>,
    name: String,
    endpoint_url: String,
    peer_token_nonce: Vec<u8>,
    peer_token_cipher: Vec<u8>,
    token_scope_cached: Option<String>,
    allow_insecure_http: i64,
    allow_insecure_loopback: i64,
    active_channel_session_id: Option<String>,
    last_catalog_snapshot_json: Option<String>,
    last_synced_at: Option<String>,
    last_error: Option<String>,
    created_at: String,
    updated_at: String,
}

#[derive(Debug, Clone, FromRow)]
struct FedMemberTokenRow {
    token_id: String,
    label: String,
    scope: String,
    allowed_cidrs_json: String,
    window_expires_at: Option<String>,
    revoked_at: Option<String>,
    last_used_at: Option<String>,
    created_at: String,
}

#[derive(Debug, Clone, FromRow)]
struct FedAssetLinkRow {
    link_id: String,
    side: String,
    peer_member_id: Option<String>,
    remote_cluster_id: String,
    asset_kind: String,
    hub_asset_id: String,
    member_asset_id: String,
    ownership_mode: String,
    sync_status: String,
    synced_revision: i64,
    synced_digest: Option<String>,
    last_synced_at: String,
    updated_at: String,
}

#[derive(Debug, Clone, FromRow)]
struct FedAuditRow {
    audit_id: String,
    channel_session_id: Option<String>,
    direction: String,
    remote_cluster_id: Option<String>,
    asset_kind: Option<String>,
    summary: String,
    detail_json: String,
    result_status: String,
    error_message: Option<String>,
    created_at: String,
}

impl FedAssetLinkRow {
    fn into_model(self) -> TaskFlowResult<FederationAssetLink> {
        let asset_kind = FederationAssetKind::parse(&self.asset_kind).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid federation asset_kind '{}'",
                self.asset_kind
            ))
        })?;
        let ownership_mode =
            FederationOwnershipMode::parse(&self.ownership_mode).ok_or_else(|| {
                TaskFlowError::Internal(format!(
                    "invalid federation ownership_mode '{}'",
                    self.ownership_mode
                ))
            })?;
        let sync_status = FederationAssetSyncStatus::parse(&self.sync_status).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid federation sync_status '{}'",
                self.sync_status
            ))
        })?;
        Ok(FederationAssetLink {
            link_id: self.link_id,
            side: self.side,
            peer_member_id: self.peer_member_id,
            remote_cluster_id: self.remote_cluster_id,
            asset_kind,
            hub_asset_id: self.hub_asset_id,
            member_asset_id: self.member_asset_id,
            ownership_mode,
            sync_status,
            synced_revision: self.synced_revision,
            synced_digest: self.synced_digest,
            last_synced_at: self.last_synced_at,
            updated_at: self.updated_at,
        })
    }
}

impl FedMemberTokenRow {
    fn into_summary(self) -> FederationMemberTokenSummary {
        let scope = FederationTokenScope::parse(&self.scope).unwrap_or_default();
        let allowed_cidrs: Vec<String> =
            serde_json::from_str(&self.allowed_cidrs_json).unwrap_or_default();
        let expired = self
            .window_expires_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .is_some_and(|dt| dt.with_timezone(&Utc) <= Utc::now());
        let active = self.revoked_at.is_none() && !expired;
        FederationMemberTokenSummary {
            token_id: self.token_id,
            label: self.label,
            scope,
            allowed_cidrs,
            window_expires_at: self.window_expires_at,
            revoked_at: self.revoked_at,
            last_used_at: self.last_used_at,
            active,
            created_at: self.created_at,
        }
    }
}

fn short_fed_id(prefix: &str, len: usize) -> String {
    let raw = Uuid::new_v4().simple().to_string();
    format!(
        "{prefix}-{}",
        raw[..len.min(raw.len())].to_ascii_uppercase()
    )
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn member_peer_token_aad(member_id: &str) -> String {
    format!("fed-member-peer-token:v1:{member_id}")
}

fn sanitize_slug_base(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in raw.trim().to_ascii_lowercase().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            prev_dash = false;
        } else if (ch == '-' || ch == '_' || ch == ' ') && !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    let trimmed = out.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "fed-item".to_string()
    } else {
        trimmed.chars().take(48).collect()
    }
}

fn sanitize_alias_base(raw: &str) -> String {
    let mut out = String::new();
    for ch in raw.trim().chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    let cleaned = out.trim_matches(|c| c == '_' || c == '-').to_string();
    let candidate = if cleaned.is_empty() {
        "fed_res".to_string()
    } else if cleaned.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        format!("r_{cleaned}")
    } else {
        cleaned
    };
    candidate.chars().take(44).collect()
}

pub fn collect_resource_referenced_credential_ids(spec: &SharedResourceSpec) -> Vec<String> {
    let mut set = BTreeSet::new();
    for slot in spec.credential_slots() {
        let cid = slot.credential_id.trim();
        if !cid.is_empty() {
            set.insert(cid.to_string());
        }
    }
    if let SharedResourceSpec::KvConfig { entries } = spec {
        for v in entries.values() {
            if let Some(cid) = parse_credential_ref_id(v) {
                set.insert(cid.to_string());
            }
        }
    }
    set.into_iter().collect()
}

fn rewrite_resource_spec_refs(
    spec: &mut SharedResourceSpec,
    cred_id_remap: &BTreeMap<String, String>,
    res_id_remap: &BTreeMap<String, String>,
    existing_resource_ids: &BTreeSet<String>,
) {
    match spec {
        SharedResourceSpec::Server {
            credential_slots,
            bastion_resource_id,
            ..
        } => {
            for slot in credential_slots.iter_mut() {
                if let Some(mapped) = cred_id_remap.get(slot.credential_id.trim()) {
                    slot.credential_id = mapped.clone();
                }
            }
            if let Some(bid) = bastion_resource_id.as_deref().map(str::trim)
                && !bid.is_empty()
            {
                if let Some(mapped) = res_id_remap.get(bid) {
                    *bastion_resource_id = Some(mapped.clone());
                } else if !existing_resource_ids.contains(bid) {
                    *bastion_resource_id = None;
                }
            }
        }
        SharedResourceSpec::Endpoint {
            credential_slots, ..
        } => {
            for slot in credential_slots.iter_mut() {
                if let Some(mapped) = cred_id_remap.get(slot.credential_id.trim()) {
                    slot.credential_id = mapped.clone();
                }
            }
        }
        SharedResourceSpec::KvConfig { entries } => {
            for val in entries.values_mut() {
                if let Some(old_cid) = parse_credential_ref_id(val)
                    && let Some(new_cid) = cred_id_remap.get(old_cid)
                {
                    *val = format!("cred:{new_cid}");
                }
            }
        }
    }
}

fn find_resolution<'a>(
    resolutions: &'a [FederationAssetConflictResolution],
    kind: FederationAssetKind,
    source_id: &str,
) -> Option<&'a FederationAssetConflictResolution> {
    resolutions
        .iter()
        .find(|r| r.asset_kind == Some(kind) && r.source_asset_id == source_id)
}

fn json_digest<T: serde::Serialize>(val: &T) -> String {
    match serde_json::to_vec(val) {
        Ok(bytes) => sha256_hex(&bytes),
        Err(_) => String::new(),
    }
}

fn clamp_idle_secs(v: u64) -> u64 {
    v.clamp(
        FEDERATION_MIN_CHANNEL_IDLE_SECS,
        FEDERATION_MAX_CHANNEL_IDLE_SECS,
    )
}

impl TaskFlowRepo {
    // -------------------------------------------------------------------------
    // Local Federation Config
    // -------------------------------------------------------------------------

    async fn get_or_init_federation_config_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> TaskFlowResult<FederationLocalConfig> {
        let existing: Option<FedConfigRow> = sqlx::query_as(
            "SELECT cluster_id, cluster_name, role, member_enabled, default_channel_idle_secs, updated_at FROM federation_local_config WHERE singleton_id = 1",
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let row = if let Some(row) = existing {
            row
        } else {
            let now = now_utc_str();
            let cluster_id = short_fed_id("CLS", 12);
            let cluster_name = "TaskFlow Cluster".to_string();
            sqlx::query(
                r#"
                INSERT INTO federation_local_config (
                    singleton_id, cluster_id, cluster_name, role,
                    member_enabled, default_channel_idle_secs, updated_at
                ) VALUES (1, ?, ?, 'STANDALONE', 0, ?, ?)
                "#,
            )
            .bind(&cluster_id)
            .bind(&cluster_name)
            .bind(FEDERATION_DEFAULT_CHANNEL_IDLE_SECS as i64)
            .bind(&now)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
            FedConfigRow {
                cluster_id,
                cluster_name,
                role: "STANDALONE".to_string(),
                member_enabled: 0,
                default_channel_idle_secs: FEDERATION_DEFAULT_CHANNEL_IDLE_SECS as i64,
                updated_at: now,
            }
        };
        Ok(FederationLocalConfig {
            cluster_id: row.cluster_id,
            cluster_name: row.cluster_name,
            role: FederationRole::parse(&row.role).unwrap_or_default(),
            member_enabled: row.member_enabled != 0,
            default_channel_idle_secs: clamp_idle_secs(row.default_channel_idle_secs.max(1) as u64),
            updated_at: row.updated_at,
        })
    }

    pub async fn get_or_init_federation_config(&self) -> TaskFlowResult<FederationLocalConfig> {
        let mut tx = self.begin_write().await?;
        let cfg = Self::get_or_init_federation_config_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(cfg)
    }

    pub async fn update_federation_config(
        &self,
        req: UpdateFederationConfigRequest,
    ) -> TaskFlowResult<FederationLocalConfig> {
        let validated_name = match req.cluster_name {
            Some(n) => {
                let t = n.trim().to_string();
                if t.is_empty() || t.chars().count() > 100 || t.chars().any(char::is_control) {
                    return Err(TaskFlowError::InvalidRequest(
                        "cluster_name must be 1..=100 printable chars".into(),
                    ));
                }
                Some(t)
            }
            None => None,
        };

        let mut tx = self.begin_write().await?;
        let cur = Self::get_or_init_federation_config_tx(&mut tx).await?;
        let cluster_name = validated_name.unwrap_or(cur.cluster_name);
        let role = req.role.unwrap_or(cur.role);
        let member_enabled = if role != FederationRole::Member {
            if req.member_enabled == Some(true) && req.role.is_none() {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "cannot enable member_enabled while cluster role is {}; switch role to MEMBER first",
                    role.as_str()
                )));
            }
            false
        } else {
            match req.member_enabled {
                Some(v) => v,
                None if cur.role != FederationRole::Member => true,
                None => cur.member_enabled,
            }
        };
        let default_channel_idle_secs = req
            .default_channel_idle_secs
            .map(clamp_idle_secs)
            .unwrap_or(cur.default_channel_idle_secs);
        let now = now_utc_str();

        sqlx::query(
            r#"
            UPDATE federation_local_config
            SET cluster_name = ?, role = ?, member_enabled = ?,
                default_channel_idle_secs = ?, updated_at = ?
            WHERE singleton_id = 1
            "#,
        )
        .bind(&cluster_name)
        .bind(role.as_str())
        .bind(if member_enabled { 1 } else { 0 })
        .bind(default_channel_idle_secs as i64)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;

        Ok(FederationLocalConfig {
            cluster_id: cur.cluster_id,
            cluster_name,
            role,
            member_enabled,
            default_channel_idle_secs,
            updated_at: now,
        })
    }

    // -------------------------------------------------------------------------
    // Shared Member Read-Only Guard & Hub Pending-Push Dirty Hook
    // -------------------------------------------------------------------------

    pub(crate) async fn ensure_not_hub_managed_tx(
        tx: &mut Transaction<'_, Sqlite>,
        asset_kind: FederationAssetKind,
        local_asset_id: &str,
    ) -> TaskFlowResult<()> {
        let managed: Option<(String, String)> = sqlx::query_as(
            r#"
            SELECT link_id, remote_cluster_id
            FROM federation_asset_links
            WHERE side = 'MEMBER'
              AND asset_kind = ?
              AND member_asset_id = ?
              AND ownership_mode = 'HUB_MANAGED'
              AND sync_status != 'DETACHED'
            LIMIT 1
            "#,
        )
        .bind(asset_kind.as_str())
        .bind(local_asset_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        if let Some((link_id, hub_cluster_id)) = managed {
            return Err(TaskFlowError::Conflict(format!(
                "HUB_MANAGED_READONLY: {} '{}' is managed by federation hub '{}' (link '{}'); detach it before local modification or deletion",
                asset_kind.as_str(),
                local_asset_id,
                hub_cluster_id,
                link_id
            )));
        }
        Ok(())
    }

    pub(crate) async fn cleanup_federation_asset_links_on_delete_tx(
        tx: &mut Transaction<'_, Sqlite>,
        asset_kind: FederationAssetKind,
        local_asset_id: &str,
    ) -> TaskFlowResult<()> {
        sqlx::query(
            r#"
            DELETE FROM federation_asset_links
            WHERE asset_kind = ?
              AND ((side = 'HUB' AND hub_asset_id = ?) OR (side = 'MEMBER' AND member_asset_id = ?))
            "#,
        )
        .bind(asset_kind.as_str())
        .bind(local_asset_id)
        .bind(local_asset_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub(crate) async fn mark_hub_asset_links_pending_push_tx(
        tx: &mut Transaction<'_, Sqlite>,
        asset_kind: FederationAssetKind,
        hub_asset_id: &str,
        now: &str,
    ) -> TaskFlowResult<u64> {
        let res = sqlx::query(
            r#"
            UPDATE federation_asset_links
            SET sync_status = 'PENDING_PUSH', updated_at = ?
            WHERE side = 'HUB'
              AND asset_kind = ?
              AND hub_asset_id = ?
              AND ownership_mode = 'HUB_MANAGED'
              AND sync_status != 'DETACHED'
            "#,
        )
        .bind(now)
        .bind(asset_kind.as_str())
        .bind(hub_asset_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }

    // -------------------------------------------------------------------------
    // Hub-side Member Registry
    // -------------------------------------------------------------------------

    fn row_to_member_summary(
        row: FedMemberRow,
        pending_push_count: u64,
        channel_open: bool,
        channel_expires_at: Option<String>,
        channel_scope: Option<FederationTokenScope>,
    ) -> FederationMemberSummary {
        let last_catalog_snapshot: Option<FederationMemberCatalogSnapshot> = row
            .last_catalog_snapshot_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok());
        let has_peer_token = !row.peer_token_cipher.is_empty();
        FederationMemberSummary {
            member_id: row.member_id,
            remote_cluster_id: row.remote_cluster_id,
            name: row.name,
            endpoint_url: row.endpoint_url,
            has_peer_token,
            token_scope_cached: row
                .token_scope_cached
                .as_deref()
                .and_then(FederationTokenScope::parse),
            allow_insecure_http: row.allow_insecure_http != 0,
            allow_insecure_loopback: row.allow_insecure_loopback != 0,
            active_channel_session_id: row.active_channel_session_id,
            channel_open,
            channel_expires_at,
            channel_scope,
            pending_push_count,
            last_catalog_snapshot,
            last_synced_at: row.last_synced_at,
            last_error: row.last_error,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
    }

    async fn count_pending_push_for_member_tx(
        tx: &mut Transaction<'_, Sqlite>,
        member_id: &str,
    ) -> TaskFlowResult<u64> {
        let (cnt,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM federation_asset_links
            WHERE side = 'HUB' AND peer_member_id = ? AND sync_status = 'PENDING_PUSH'
            "#,
        )
        .bind(member_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(cnt.max(0) as u64)
    }

    pub async fn list_federation_members(&self) -> TaskFlowResult<Vec<FederationMemberSummary>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<FedMemberRow> = sqlx::query_as(
            r#"
            SELECT member_id, remote_cluster_id, name, endpoint_url,
                   peer_token_nonce, peer_token_cipher, token_scope_cached,
                   allow_insecure_http, allow_insecure_loopback, active_channel_session_id,
                   last_catalog_snapshot_json, last_synced_at, last_error,
                   created_at, updated_at
            FROM federation_members
            ORDER BY created_at ASC
            "#,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let pending = Self::count_pending_push_for_member_tx(&mut tx, &row.member_id).await?;
            out.push(Self::row_to_member_summary(row, pending, false, None, None));
        }
        Ok(out)
    }

    pub async fn get_federation_member(
        &self,
        member_id: &str,
    ) -> TaskFlowResult<FederationMemberSummary> {
        let mut tx = self.begin_read().await?;
        let row: FedMemberRow = sqlx::query_as(
            r#"
            SELECT member_id, remote_cluster_id, name, endpoint_url,
                   peer_token_nonce, peer_token_cipher, token_scope_cached,
                   allow_insecure_http, allow_insecure_loopback, active_channel_session_id,
                   last_catalog_snapshot_json, last_synced_at, last_error,
                   created_at, updated_at
            FROM federation_members
            WHERE member_id = ?
            "#,
        )
        .bind(member_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!("federation member '{member_id}' not found"))
        })?;
        let pending = Self::count_pending_push_for_member_tx(&mut tx, &row.member_id).await?;
        Ok(Self::row_to_member_summary(row, pending, false, None, None))
    }

    pub async fn get_federation_member_peer_token(
        &self,
        member_id: &str,
    ) -> TaskFlowResult<Zeroizing<String>> {
        let mut tx = self.begin_read().await?;
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT peer_token_nonce, peer_token_cipher FROM federation_members WHERE member_id = ?",
        )
        .bind(member_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let (nonce, cipher) = row.ok_or_else(|| {
            TaskFlowError::NotFound(format!("federation member '{member_id}' not found"))
        })?;
        let aad = member_peer_token_aad(member_id);
        let plain = self.master_key.decrypt_raw_secret(&aad, &nonce, &cipher)?;
        let token = String::from_utf8(plain.to_vec())
            .map_err(|_| TaskFlowError::Internal("stored peer token is not valid utf-8".into()))?;
        Ok(Zeroizing::new(token))
    }

    pub async fn create_federation_member(
        &self,
        req: CreateFederationMemberRequest,
    ) -> TaskFlowResult<FederationMemberSummary> {
        let name = req.name.trim().to_string();
        if name.is_empty() || name.chars().count() > 100 || name.chars().any(char::is_control) {
            return Err(TaskFlowError::InvalidRequest(
                "member name must be 1..=100 printable chars".into(),
            ));
        }
        let endpoint_url = req.endpoint_url.trim().trim_end_matches('/').to_string();
        let token = Zeroizing::new(req.peer_token.trim().to_string());
        if token.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "peer_token is required".into(),
            ));
        }
        let member_id = short_fed_id("FM", 10);
        let aad = member_peer_token_aad(&member_id);
        let (nonce, cipher) = self.master_key.encrypt_raw_secret(&aad, token.as_bytes())?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        sqlx::query(
            r#"
            INSERT INTO federation_members (
                member_id, name, endpoint_url, peer_token_nonce, peer_token_cipher,
                master_key_id, allow_insecure_http, allow_insecure_loopback, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, 'v1', ?, ?, ?, ?)
            "#,
        )
        .bind(&member_id)
        .bind(&name)
        .bind(&endpoint_url)
        .bind(&nonce)
        .bind(&cipher)
        .bind(if req.allow_insecure_http { 1 } else { 0 })
        .bind(if req.allow_insecure_loopback { 1 } else { 0 })
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        self.get_federation_member(&member_id).await
    }

    pub async fn patch_federation_member(
        &self,
        member_id: &str,
        req: PatchFederationMemberRequest,
    ) -> TaskFlowResult<FederationMemberSummary> {
        let mut tx = self.begin_write().await?;
        let existing: FedMemberRow = sqlx::query_as(
            r#"
            SELECT member_id, remote_cluster_id, name, endpoint_url,
                   peer_token_nonce, peer_token_cipher, token_scope_cached,
                   allow_insecure_http, allow_insecure_loopback, active_channel_session_id,
                   last_catalog_snapshot_json, last_synced_at, last_error,
                   created_at, updated_at
            FROM federation_members
            WHERE member_id = ?
            "#,
        )
        .bind(member_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!("federation member '{member_id}' not found"))
        })?;
        let name = match req.name {
            Some(n) => {
                let t = n.trim().to_string();
                if t.is_empty() || t.chars().count() > 100 || t.chars().any(char::is_control) {
                    return Err(TaskFlowError::InvalidRequest(
                        "member name must be 1..=100 printable chars".into(),
                    ));
                }
                t
            }
            None => existing.name,
        };
        let endpoint_url = match req.endpoint_url {
            Some(u) => u.trim().trim_end_matches('/').to_string(),
            None => existing.endpoint_url.clone(),
        };
        let endpoint_changed = endpoint_url != existing.endpoint_url;
        let allow_insecure_http = req
            .allow_insecure_http
            .unwrap_or(existing.allow_insecure_http != 0);
        let allow_http_changed = allow_insecure_http != (existing.allow_insecure_http != 0);
        let allow_insecure_loopback = req
            .allow_insecure_loopback
            .unwrap_or(existing.allow_insecure_loopback != 0);
        let loopback_changed = allow_insecure_loopback != (existing.allow_insecure_loopback != 0);
        let token_changed = req.peer_token.is_some();
        let (nonce, cipher) = match req.peer_token {
            Some(raw) => {
                let tok = Zeroizing::new(raw.trim().to_string());
                if tok.is_empty() {
                    return Err(TaskFlowError::InvalidRequest(
                        "peer_token cannot be empty".into(),
                    ));
                }
                let aad = member_peer_token_aad(member_id);
                self.master_key.encrypt_raw_secret(&aad, tok.as_bytes())?
            }
            None => (existing.peer_token_nonce, existing.peer_token_cipher),
        };
        let now = now_utc_str();
        let clear_session =
            endpoint_changed || token_changed || loopback_changed || allow_http_changed;
        if endpoint_changed {
            sqlx::query(
                r#"
                UPDATE federation_members
                SET name = ?, endpoint_url = ?, peer_token_nonce = ?, peer_token_cipher = ?,
                    allow_insecure_http = ?, allow_insecure_loopback = ?,
                    active_channel_session_id = NULL,
                    remote_cluster_id = NULL, token_scope_cached = NULL,
                    last_catalog_snapshot_json = NULL, last_synced_at = NULL,
                    last_error = NULL, updated_at = ?
                WHERE member_id = ?
                "#,
            )
            .bind(&name)
            .bind(&endpoint_url)
            .bind(&nonce)
            .bind(&cipher)
            .bind(if allow_insecure_http { 1 } else { 0 })
            .bind(if allow_insecure_loopback { 1 } else { 0 })
            .bind(&now)
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        } else if clear_session {
            sqlx::query(
                r#"
                UPDATE federation_members
                SET name = ?, endpoint_url = ?, peer_token_nonce = ?, peer_token_cipher = ?,
                    allow_insecure_http = ?, allow_insecure_loopback = ?,
                    active_channel_session_id = NULL,
                    token_scope_cached = CASE WHEN ? != 0 THEN NULL ELSE token_scope_cached END,
                    updated_at = ?
                WHERE member_id = ?
                "#,
            )
            .bind(&name)
            .bind(&endpoint_url)
            .bind(&nonce)
            .bind(&cipher)
            .bind(if allow_insecure_http { 1 } else { 0 })
            .bind(if allow_insecure_loopback { 1 } else { 0 })
            .bind(if token_changed { 1i64 } else { 0i64 })
            .bind(&now)
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        } else {
            sqlx::query(
                r#"
                UPDATE federation_members
                SET name = ?, endpoint_url = ?, peer_token_nonce = ?, peer_token_cipher = ?,
                    allow_insecure_http = ?, allow_insecure_loopback = ?, updated_at = ?
                WHERE member_id = ?
                "#,
            )
            .bind(&name)
            .bind(&endpoint_url)
            .bind(&nonce)
            .bind(&cipher)
            .bind(if allow_insecure_http { 1 } else { 0 })
            .bind(if allow_insecure_loopback { 1 } else { 0 })
            .bind(&now)
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        self.get_federation_member(member_id).await
    }

    pub async fn delete_federation_member(&self, member_id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let res = sqlx::query("DELETE FROM federation_members WHERE member_id = ?")
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "federation member '{member_id}' not found"
            )));
        }
        sqlx::query("DELETE FROM federation_asset_links WHERE side = 'HUB' AND peer_member_id = ?")
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn update_federation_member_sync_state(
        &self,
        member_id: &str,
        remote_cluster_id: Option<&str>,
        token_scope: Option<FederationTokenScope>,
        active_channel_session_id: Option<Option<&str>>,
        catalog_snapshot: Option<&FederationMemberCatalogSnapshot>,
        last_error: Option<Option<&str>>,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        if let Some(rcid) = remote_cluster_id {
            let duplicate: Option<(String,)> = sqlx::query_as(
                "SELECT member_id FROM federation_members WHERE remote_cluster_id = ? AND member_id != ?",
            )
            .bind(rcid)
            .bind(member_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if let Some((other_mid,)) = duplicate {
                return Err(TaskFlowError::Conflict(format!(
                    "remote cluster_id '{rcid}' is already registered under federation member '{other_mid}'"
                )));
            }
            sqlx::query(
                "UPDATE federation_members SET remote_cluster_id = ?, updated_at = ? WHERE member_id = ?",
            )
            .bind(rcid)
            .bind(&now)
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        if let Some(scope) = token_scope {
            sqlx::query(
                "UPDATE federation_members SET token_scope_cached = ?, updated_at = ? WHERE member_id = ?",
            )
            .bind(scope.as_str())
            .bind(&now)
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        if let Some(sid_opt) = active_channel_session_id {
            sqlx::query(
                "UPDATE federation_members SET active_channel_session_id = ?, updated_at = ? WHERE member_id = ?",
            )
            .bind(sid_opt)
            .bind(&now)
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        if let Some(cat) = catalog_snapshot {
            let cat_json = serde_json::to_string(cat)
                .map_err(|e| TaskFlowError::Internal(format!("serialize catalog: {e}")))?;
            let synced_at = if cat.snapshot_at.trim().is_empty() {
                now.as_str()
            } else {
                cat.snapshot_at.as_str()
            };
            sqlx::query(
                "UPDATE federation_members SET last_catalog_snapshot_json = ?, last_synced_at = ?, last_error = NULL, updated_at = ? WHERE member_id = ?",
            )
            .bind(&cat_json)
            .bind(synced_at)
            .bind(&now)
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        if let Some(err_opt) = last_error {
            sqlx::query(
                "UPDATE federation_members SET last_error = ?, updated_at = ? WHERE member_id = ?",
            )
            .bind(err_opt)
            .bind(&now)
            .bind(member_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Member-side Peer Tokens
    // -------------------------------------------------------------------------

    pub async fn list_federation_member_tokens(
        &self,
    ) -> TaskFlowResult<Vec<FederationMemberTokenSummary>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<FedMemberTokenRow> = sqlx::query_as(
            r#"
            SELECT token_id, label, scope, allowed_cidrs_json,
                   window_expires_at, revoked_at, last_used_at, created_at
            FROM federation_member_tokens
            ORDER BY created_at DESC
            "#,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(FedMemberTokenRow::into_summary)
            .collect())
    }

    pub async fn create_federation_member_token(
        &self,
        req: CreateFederationMemberTokenRequest,
    ) -> TaskFlowResult<CreateFederationMemberTokenResponse> {
        let label = req.label.trim().to_string();
        if label.is_empty() || label.chars().count() > 100 || label.chars().any(char::is_control) {
            return Err(TaskFlowError::InvalidRequest(
                "token label must be 1..=100 printable chars".into(),
            ));
        }
        let cidrs: Vec<String> = req
            .allowed_cidrs
            .into_iter()
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .collect();
        let window_expires_at = if let Some(raw_exp) = req
            .window_expires_at
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let parsed = DateTime::parse_from_rfc3339(raw_exp).map_err(|_| {
                TaskFlowError::InvalidRequest(
                    "window_expires_at must be a valid RFC3339 timestamp".into(),
                )
            })?;
            Some(parsed.with_timezone(&Utc).to_rfc3339())
        } else {
            req.window_ttl_secs.filter(|s| *s > 0).map(|secs| {
                (Utc::now() + ChronoDuration::seconds(secs.min(31_536_000) as i64)).to_rfc3339()
            })
        };

        let token_id = short_fed_id("FTOK", 10);
        let raw_secret = format!(
            "tfed_{}{}",
            Uuid::new_v4().simple(),
            Uuid::new_v4().simple()
        );
        let token_sha256 = sha256_hex(raw_secret.as_bytes());
        let cidrs_json = serde_json::to_string(&cidrs)
            .map_err(|e| TaskFlowError::Internal(format!("serialize allowed_cidrs: {e}")))?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        let cfg = Self::get_or_init_federation_config_tx(&mut tx).await?;
        if cfg.role != FederationRole::Member {
            return Err(TaskFlowError::Conflict(format!(
                "local cluster role must be MEMBER to issue federation peer tokens (current role: {})",
                cfg.role.as_str()
            )));
        }
        sqlx::query(
            r#"
            INSERT INTO federation_member_tokens (
                token_id, label, token_sha256, scope, allowed_cidrs_json,
                window_expires_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&token_id)
        .bind(&label)
        .bind(&token_sha256)
        .bind(req.scope.as_str())
        .bind(&cidrs_json)
        .bind(&window_expires_at)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;

        let summary = FederationMemberTokenSummary {
            token_id,
            label,
            scope: req.scope,
            allowed_cidrs: cidrs,
            window_expires_at,
            revoked_at: None,
            last_used_at: None,
            active: true,
            created_at: now,
        };
        Ok(CreateFederationMemberTokenResponse {
            token: summary,
            plaintext_token: raw_secret,
        })
    }

    pub async fn verify_federation_member_token_by_plaintext(
        &self,
        plaintext_token: &str,
    ) -> TaskFlowResult<VerifiedMemberToken> {
        let trimmed = plaintext_token.trim();
        if trimmed.is_empty() {
            return Err(TaskFlowError::Unauthorized(
                "missing federation peer token".into(),
            ));
        }
        let digest = sha256_hex(trimmed.as_bytes());
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let row: Option<FedMemberTokenRow> = sqlx::query_as(
            r#"
            SELECT token_id, label, scope, allowed_cidrs_json,
                   window_expires_at, revoked_at, last_used_at, created_at
            FROM federation_member_tokens
            WHERE token_sha256 = ?
            "#,
        )
        .bind(&digest)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(row) = row else {
            return Err(TaskFlowError::Unauthorized(
                "invalid federation peer token".into(),
            ));
        };
        if row.revoked_at.is_some() {
            return Err(TaskFlowError::Unauthorized(
                "federation peer token has been revoked".into(),
            ));
        }
        if let Some(exp_str) = row.window_expires_at.as_deref()
            && let Ok(exp) = DateTime::parse_from_rfc3339(exp_str)
            && exp.with_timezone(&Utc) <= Utc::now()
        {
            return Err(TaskFlowError::Unauthorized(
                "federation peer token authorization window has expired".into(),
            ));
        }
        sqlx::query("UPDATE federation_member_tokens SET last_used_at = ? WHERE token_id = ?")
            .bind(&now)
            .bind(&row.token_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;

        let allowed_cidrs: Vec<String> =
            serde_json::from_str(&row.allowed_cidrs_json).unwrap_or_default();
        Ok(VerifiedMemberToken {
            token_id: row.token_id,
            label: row.label,
            scope: FederationTokenScope::parse(&row.scope).unwrap_or_default(),
            allowed_cidrs,
            window_expires_at: row.window_expires_at,
        })
    }

    pub async fn get_active_member_token_by_id(
        &self,
        token_id: &str,
    ) -> TaskFlowResult<Option<VerifiedMemberToken>> {
        let mut tx = self.begin_read().await?;
        let row: Option<FedMemberTokenRow> = sqlx::query_as(
            r#"
            SELECT token_id, label, scope, allowed_cidrs_json,
                   window_expires_at, revoked_at, last_used_at, created_at
            FROM federation_member_tokens
            WHERE token_id = ?
            "#,
        )
        .bind(token_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        if row.revoked_at.is_some() {
            return Ok(None);
        }
        if let Some(exp_str) = row.window_expires_at.as_deref()
            && let Ok(exp) = DateTime::parse_from_rfc3339(exp_str)
            && exp.with_timezone(&Utc) <= Utc::now()
        {
            return Ok(None);
        }
        let allowed_cidrs: Vec<String> =
            serde_json::from_str(&row.allowed_cidrs_json).unwrap_or_default();
        Ok(Some(VerifiedMemberToken {
            token_id: row.token_id,
            label: row.label,
            scope: FederationTokenScope::parse(&row.scope).unwrap_or_default(),
            allowed_cidrs,
            window_expires_at: row.window_expires_at,
        }))
    }

    /// Revokes a Member peer token and returns all open `channel_session_id`s opened by it
    /// so the coordinator can immediately evict and zeroize their in-memory session keys.
    pub async fn revoke_federation_member_token(
        &self,
        token_id: &str,
    ) -> TaskFlowResult<Vec<String>> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            "UPDATE federation_member_tokens SET revoked_at = COALESCE(revoked_at, ?) WHERE token_id = ?",
        )
        .bind(&now)
        .bind(token_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "federation member token '{token_id}' not found"
            )));
        }
        let open_sids: Vec<(String,)> = sqlx::query_as(
            "SELECT channel_session_id FROM federation_channel_sessions WHERE side = 'MEMBER' AND token_id = ? AND status = 'OPEN'",
        )
        .bind(token_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "UPDATE federation_channel_sessions SET status = 'CLOSED', closed_at = ? WHERE side = 'MEMBER' AND token_id = ? AND status = 'OPEN'",
        )
        .bind(&now)
        .bind(token_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(open_sids.into_iter().map(|(s,)| s).collect())
    }

    // -------------------------------------------------------------------------
    // Channel Sessions Lifecycle
    // -------------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    pub async fn insert_federation_channel_session(
        &self,
        channel_session_id: &str,
        side: &str,
        peer_member_id: Option<&str>,
        peer_cluster_id: Option<&str>,
        token_id: Option<&str>,
        scope: FederationTokenScope,
        idle_timeout_secs: u64,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        sqlx::query(
            r#"
            INSERT INTO federation_channel_sessions (
                channel_session_id, side, peer_member_id, peer_cluster_id,
                token_id, scope, status, idle_timeout_secs,
                opened_at, last_activity_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, ?)
            "#,
        )
        .bind(channel_session_id)
        .bind(side)
        .bind(peer_member_id)
        .bind(peer_cluster_id)
        .bind(token_id)
        .bind(scope.as_str())
        .bind(idle_timeout_secs as i64)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn touch_federation_channel_session(
        &self,
        channel_session_id: &str,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "UPDATE federation_channel_sessions SET last_activity_at = ? WHERE channel_session_id = ? AND status = 'OPEN'",
        )
        .bind(&now)
        .bind(channel_session_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn close_federation_channel_session(
        &self,
        channel_session_id: &str,
        status: &str,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "UPDATE federation_channel_sessions SET status = ?, closed_at = COALESCE(closed_at, ?) WHERE channel_session_id = ?",
        )
        .bind(status)
        .bind(&now)
        .bind(channel_session_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "UPDATE federation_members SET active_channel_session_id = NULL, updated_at = ? WHERE active_channel_session_id = ?",
        )
        .bind(&now)
        .bind(channel_session_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn expire_stale_federation_channel_sessions(&self) -> TaskFlowResult<Vec<String>> {
        let now_dt = Utc::now();
        let now = now_dt.to_rfc3339();
        let mut tx = self.begin_write().await?;
        let rows: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT channel_session_id, last_activity_at, idle_timeout_secs FROM federation_channel_sessions WHERE status = 'OPEN'",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let mut expired = Vec::new();
        for (sid, last_act, idle_secs) in rows {
            let is_expired = DateTime::parse_from_rfc3339(&last_act)
                .map(|dt| {
                    dt.with_timezone(&Utc) + ChronoDuration::seconds(idle_secs.max(1)) <= now_dt
                })
                .unwrap_or(true);
            if is_expired {
                expired.push(sid);
            }
        }
        for sid in &expired {
            sqlx::query(
                "UPDATE federation_channel_sessions SET status = 'EXPIRED', closed_at = ? WHERE channel_session_id = ?",
            )
            .bind(&now)
            .bind(sid)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            sqlx::query(
                "UPDATE federation_members SET active_channel_session_id = NULL, updated_at = ? WHERE active_channel_session_id = ?",
            )
            .bind(&now)
            .bind(sid)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(expired)
    }

    pub async fn get_federation_channel_session_status(
        &self,
        side: &str,
        channel_session_id: &str,
    ) -> TaskFlowResult<Option<String>> {
        let mut tx = self.begin_read().await?;
        let row: Option<(String,)> = sqlx::query_as(
            "SELECT status FROM federation_channel_sessions WHERE side = ? AND channel_session_id = ?",
        )
        .bind(side)
        .bind(channel_session_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(row.map(|(s,)| s))
    }

    // -------------------------------------------------------------------------
    // Zero-Plaintext Catalog Snapshot
    // -------------------------------------------------------------------------

    pub async fn build_federation_catalog_snapshot(
        &self,
    ) -> TaskFlowResult<FederationMemberCatalogSnapshot> {
        let cfg = self.get_or_init_federation_config().await?;
        let mut tx = self.begin_read().await?;

        let member_links: Vec<FedAssetLinkRow> = sqlx::query_as(
            r#"
            SELECT link_id, side, peer_member_id, remote_cluster_id, asset_kind,
                   hub_asset_id, member_asset_id, ownership_mode, sync_status,
                   synced_revision, synced_digest, last_synced_at, updated_at
            FROM federation_asset_links
            WHERE side = 'MEMBER' AND sync_status != 'DETACHED'
            "#,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let mut managed_map: BTreeMap<(String, String), (FederationOwnershipMode, String)> =
            BTreeMap::new();
        for l in member_links {
            if let Some(om) = FederationOwnershipMode::parse(&l.ownership_mode) {
                managed_map.insert((l.asset_kind, l.member_asset_id), (om, l.link_id));
            }
        }

        // Workspaces summary
        let ws_rows: Vec<FedCatalogWsRow> = sqlx::query_as(
            "SELECT workspace_id, name, owner_group, status, git_source_json, process_data_store_json, portability_pending_creds_json FROM workspaces ORDER BY created_at ASC",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let workspaces = ws_rows
            .into_iter()
            .map(|r| {
                let git_source_kind = serde_json::from_str::<GitRepoSource>(&r.git_source_json)
                    .map(|g| match g {
                        GitRepoSource::BuiltinManaged { .. } => "BUILTIN",
                        GitRepoSource::External { .. } => "EXTERNAL",
                    })
                    .unwrap_or("BUILTIN")
                    .to_string();
                let has_pds = r
                    .process_data_store_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                    .and_then(|v| v.get("enabled").and_then(|e| e.as_bool()))
                    .unwrap_or(false);
                let pending_creds_count = r
                    .portability_pending_creds_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Vec<serde_json::Value>>(raw).ok())
                    .map(|v| v.len() as u64)
                    .unwrap_or(0);
                FederationCatalogWorkspaceItem {
                    workspace_id: r.workspace_id,
                    name: r.name,
                    owner_group: r.owner_group,
                    status: r.status,
                    git_source_kind,
                    has_pds,
                    pending_creds_count,
                }
            })
            .collect();

        // Credentials summary (ZERO plaintext / ZERO cipher / ZERO nonce)
        let cred_rows: Vec<FedCatalogCredRow> = sqlx::query_as(
            "SELECT credential_id, name, kind, owner_group, tags_json, description, masked_preview, revision FROM credentials ORDER BY created_at ASC",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let credentials = cred_rows
            .into_iter()
            .filter_map(|r| {
                let kind = CredentialKind::parse(&r.kind)?;
                let (managed_ownership, managed_link_id) = managed_map
                    .get(&("CREDENTIAL".to_string(), r.credential_id.clone()))
                    .map(|(m, l)| (Some(*m), Some(l.clone())))
                    .unwrap_or((None, None));
                Some(FederationCatalogCredentialItem {
                    credential_id: r.credential_id,
                    name: r.name,
                    kind,
                    owner_group: r.owner_group,
                    tags: serde_json::from_str(&r.tags_json).unwrap_or_default(),
                    description: r.description,
                    masked_preview: r.masked_preview,
                    revision: r.revision,
                    managed_ownership,
                    managed_link_id,
                })
            })
            .collect();

        // Shared Resources summary
        let resources = Self::load_all_resources_tx(&mut tx).await?;
        let shared_resources = resources
            .into_iter()
            .map(|r| {
                let referenced_credential_ids = collect_resource_referenced_credential_ids(&r.spec);
                let bastion_resource_id = r.spec.bastion_resource_id().map(str::to_string);
                let (managed_ownership, managed_link_id) = managed_map
                    .get(&("SHARED_RESOURCE".to_string(), r.resource_id.clone()))
                    .map(|(m, l)| (Some(*m), Some(l.clone())))
                    .unwrap_or((None, None));
                FederationCatalogResourceItem {
                    resource_id: r.resource_id,
                    name: r.name,
                    kind: r.spec.kind().as_str().to_string(),
                    default_alias: r.default_alias,
                    owner_group: r.owner_group,
                    tags: r.tags,
                    description: r.description,
                    revision: r.revision,
                    referenced_credential_ids,
                    bastion_resource_id,
                    managed_ownership,
                    managed_link_id,
                }
            })
            .collect();

        // Governance Profiles summary
        let gov_rows: Vec<FedCatalogGovRow> = sqlx::query_as(
            "SELECT profile_id, slug, name, category, owner_group, is_builtin, enabled, revision FROM governance_profiles ORDER BY is_builtin DESC, slug ASC",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let governance_profiles = gov_rows
            .into_iter()
            .map(|r| {
                let (managed_ownership, managed_link_id) = managed_map
                    .get(&("GOVERNANCE_PROFILE".to_string(), r.profile_id.clone()))
                    .map(|(m, l)| (Some(*m), Some(l.clone())))
                    .unwrap_or((None, None));
                FederationCatalogGovernanceItem {
                    profile_id: r.profile_id,
                    slug: r.slug,
                    name: r.name,
                    category: r.category,
                    owner_group: r.owner_group,
                    is_builtin: r.is_builtin != 0,
                    enabled: r.enabled != 0,
                    revision: r.revision,
                    managed_ownership,
                    managed_link_id,
                }
            })
            .collect();

        // Shared Knowledge Packs summary
        let skp_rows: Vec<(String, String, String, String, String, i64, String)> = sqlx::query_as(
            "SELECT pack_id, slug, name, owner_group, visibility, revision, entries_json FROM shared_knowledge_packs ORDER BY slug ASC",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let shared_knowledge_packs = skp_rows
            .into_iter()
            .map(|(pid, slug, name, grp, vis, rev, entries_j)| {
                let entry_count = serde_json::from_str::<Vec<serde_json::Value>>(&entries_j)
                    .map(|v| v.len() as u64)
                    .unwrap_or(0);
                let (managed_ownership, managed_link_id) = managed_map
                    .get(&("SHARED_KNOWLEDGE_PACK".to_string(), pid.clone()))
                    .map(|(m, l)| (Some(*m), Some(l.clone())))
                    .unwrap_or((None, None));
                FederationCatalogKnowledgePackItem {
                    pack_id: pid,
                    slug,
                    name,
                    owner_group: grp,
                    visibility: vis,
                    revision: rev,
                    entry_count,
                    managed_ownership,
                    managed_link_id,
                }
            })
            .collect();

        Ok(FederationMemberCatalogSnapshot {
            cluster_id: cfg.cluster_id,
            cluster_name: cfg.cluster_name,
            snapshot_at: now_utc_str(),
            workspaces,
            credentials,
            shared_resources,
            governance_profiles,
            shared_knowledge_packs,
        })
    }

    // -------------------------------------------------------------------------
    // Links, Detach, Promote & Audits
    // -------------------------------------------------------------------------

    pub async fn list_federation_asset_links(
        &self,
        side: &str,
        q: &FederationAssetLinksQuery,
    ) -> TaskFlowResult<Vec<FederationAssetLink>> {
        let mut tx = self.begin_read().await?;
        let rows: Vec<FedAssetLinkRow> = sqlx::query_as(
            r#"
            SELECT link_id, side, peer_member_id, remote_cluster_id, asset_kind,
                   hub_asset_id, member_asset_id, ownership_mode, sync_status,
                   synced_revision, synced_digest, last_synced_at, updated_at
            FROM federation_asset_links
            WHERE side = ?
            ORDER BY updated_at DESC
            "#,
        )
        .bind(side)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let mut out = Vec::new();
        for row in rows {
            let link = row.into_model()?;
            if let Some(ref pm) = q.peer_member_id
                && link.peer_member_id.as_deref() != Some(pm.as_str())
            {
                continue;
            }
            if let Some(kind) = q.asset_kind
                && link.asset_kind != kind
            {
                continue;
            }
            if let Some(st) = q.sync_status
                && link.sync_status != st
            {
                continue;
            }
            out.push(link);
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    async fn upsert_federation_asset_link_tx(
        tx: &mut Transaction<'_, Sqlite>,
        side: &str,
        peer_member_id: Option<&str>,
        remote_cluster_id: &str,
        asset_kind: FederationAssetKind,
        hub_asset_id: &str,
        member_asset_id: &str,
        ownership_mode: FederationOwnershipMode,
        sync_status: FederationAssetSyncStatus,
        synced_revision: i64,
        synced_digest: Option<&str>,
        now: &str,
    ) -> TaskFlowResult<String> {
        let new_id = short_fed_id("FLNK", 10);
        sqlx::query(
            r#"
            INSERT INTO federation_asset_links (
                link_id, side, peer_member_id, remote_cluster_id, asset_kind,
                hub_asset_id, member_asset_id, ownership_mode, sync_status,
                synced_revision, synced_digest, last_synced_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (side, remote_cluster_id, asset_kind, hub_asset_id, member_asset_id)
            DO UPDATE SET
                peer_member_id = COALESCE(excluded.peer_member_id, federation_asset_links.peer_member_id),
                ownership_mode = excluded.ownership_mode,
                sync_status = excluded.sync_status,
                synced_revision = excluded.synced_revision,
                synced_digest = excluded.synced_digest,
                last_synced_at = excluded.last_synced_at,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(&new_id)
        .bind(side)
        .bind(peer_member_id)
        .bind(remote_cluster_id)
        .bind(asset_kind.as_str())
        .bind(hub_asset_id)
        .bind(member_asset_id)
        .bind(ownership_mode.as_str())
        .bind(sync_status.as_str())
        .bind(synced_revision)
        .bind(synced_digest)
        .bind(now)
        .bind(now)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;

        let (link_id,): (String,) = sqlx::query_as(
            r#"
            SELECT link_id FROM federation_asset_links
            WHERE side = ? AND remote_cluster_id = ? AND asset_kind = ?
              AND hub_asset_id = ? AND member_asset_id = ?
            "#,
        )
        .bind(side)
        .bind(remote_cluster_id)
        .bind(asset_kind.as_str())
        .bind(hub_asset_id)
        .bind(member_asset_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(link_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_hub_asset_links_after_transfer(
        &self,
        peer_member_id: &str,
        remote_cluster_id: &str,
        ownership_mode: FederationOwnershipMode,
        sync_status: FederationAssetSyncStatus,
        results: &[FederationAssetTransferItemResult],
        source_is_hub: bool,
    ) -> TaskFlowResult<Vec<FederationAssetTransferItemResult>> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let mut out = results.to_vec();
        for item in &mut out {
            if item.action_taken == "SKIPPED" || item.action_taken == "BUILTIN_ALIGNED" {
                continue;
            }
            let Some(ref target_id) = item.target_asset_id else {
                continue;
            };
            let (hub_id, member_id) = if source_is_hub {
                (item.source_asset_id.as_str(), target_id.as_str())
            } else {
                (target_id.as_str(), item.source_asset_id.as_str())
            };
            let link_id = Self::upsert_federation_asset_link_tx(
                &mut tx,
                "HUB",
                Some(peer_member_id),
                remote_cluster_id,
                item.asset_kind,
                hub_id,
                member_id,
                ownership_mode,
                sync_status,
                item.synced_revision,
                item.synced_digest.as_deref(),
                &now,
            )
            .await?;
            item.link_id = Some(link_id);
            item.ownership_mode = Some(ownership_mode);
        }
        tx.commit().await.map_err(db_err)?;
        Ok(out)
    }

    pub async fn detach_member_federation_asset_link(
        &self,
        link_id: &str,
    ) -> TaskFlowResult<FederationDetachAssetResponse> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let row: FedAssetLinkRow = sqlx::query_as(
            r#"
            SELECT link_id, side, peer_member_id, remote_cluster_id, asset_kind,
                   hub_asset_id, member_asset_id, ownership_mode, sync_status,
                   synced_revision, synced_digest, last_synced_at, updated_at
            FROM federation_asset_links
            WHERE link_id = ? AND side = 'MEMBER'
            "#,
        )
        .bind(link_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "member federation asset link '{link_id}' not found"
            ))
        })?;
        sqlx::query(
            r#"
            UPDATE federation_asset_links
            SET ownership_mode = 'DETACHED_COPY', sync_status = 'DETACHED', updated_at = ?
            WHERE link_id = ?
            "#,
        )
        .bind(&now)
        .bind(link_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let detail = serde_json::json!({
            "link_id": link_id,
            "member_asset_id": row.member_asset_id,
            "hub_asset_id": row.hub_asset_id,
        });
        Self::record_audit_tx(
            &mut tx,
            None,
            "DETACH",
            Some(&row.remote_cluster_id),
            Some(&row.asset_kind),
            &format!(
                "Detached {} '{}' from hub '{}'",
                row.asset_kind, row.member_asset_id, row.remote_cluster_id
            ),
            &detail.to_string(),
            "SUCCEEDED",
            None,
            &now,
        )
        .await?;
        let mut updated_row = row;
        updated_row.ownership_mode = "DETACHED_COPY".to_string();
        updated_row.sync_status = "DETACHED".to_string();
        updated_row.updated_at = now;
        tx.commit().await.map_err(db_err)?;
        let link = updated_row.into_model()?;
        Ok(FederationDetachAssetResponse {
            message: format!(
                "{} '{}' detached from hub management and restored to local editability",
                link.asset_kind.as_str(),
                link.member_asset_id
            ),
            link,
        })
    }

    pub async fn promote_member_assets_to_hub_managed(
        &self,
        hub_cluster_id: &str,
        entries: &[FederationPromoteLinkEntry],
    ) -> TaskFlowResult<u64> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let mut promoted = 0u64;
        for entry in entries {
            if entry.asset_kind == FederationAssetKind::GovernanceProfile
                && is_builtin_governance_profile_id(&entry.member_asset_id)
            {
                continue;
            }
            Self::upsert_federation_asset_link_tx(
                &mut tx,
                "MEMBER",
                None,
                hub_cluster_id,
                entry.asset_kind,
                &entry.hub_asset_id,
                &entry.member_asset_id,
                FederationOwnershipMode::HubManaged,
                FederationAssetSyncStatus::InSync,
                entry.synced_revision.max(1),
                entry.synced_digest.as_deref(),
                &now,
            )
            .await?;
            promoted += 1;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(promoted)
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_audit_tx(
        tx: &mut Transaction<'_, Sqlite>,
        channel_session_id: Option<&str>,
        direction: &str,
        remote_cluster_id: Option<&str>,
        asset_kind: Option<&str>,
        summary: &str,
        detail_json: &str,
        result_status: &str,
        error_message: Option<&str>,
        now: &str,
    ) -> TaskFlowResult<()> {
        let audit_id = short_fed_id("FAUD", 10);
        sqlx::query(
            r#"
            INSERT INTO federation_operation_audits (
                audit_id, channel_session_id, direction, remote_cluster_id,
                asset_kind, summary, detail_json, result_status, error_message, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&audit_id)
        .bind(channel_session_id)
        .bind(direction)
        .bind(remote_cluster_id)
        .bind(asset_kind)
        .bind(summary)
        .bind(detail_json)
        .bind(result_status)
        .bind(error_message)
        .bind(now)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_federation_operation_audit(
        &self,
        channel_session_id: Option<&str>,
        direction: &str,
        remote_cluster_id: Option<&str>,
        asset_kind: Option<FederationAssetKind>,
        summary: &str,
        detail: &serde_json::Value,
        result_status: &str,
        error_message: Option<&str>,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        Self::record_audit_tx(
            &mut tx,
            channel_session_id,
            direction,
            remote_cluster_id,
            asset_kind.map(FederationAssetKind::as_str),
            summary,
            &detail.to_string(),
            result_status,
            error_message,
            &now,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn list_federation_operation_audits(
        &self,
        q: &FederationAuditsQuery,
    ) -> TaskFlowResult<Vec<FederationOperationAudit>> {
        let limit = q.limit.unwrap_or(50).clamp(1, 200) as i64;
        let mut tx = self.begin_read().await?;
        let rows: Vec<FedAuditRow> = sqlx::query_as(
            r#"
            SELECT audit_id, channel_session_id, direction, remote_cluster_id,
                   asset_kind, summary, detail_json, result_status, error_message, created_at
            FROM federation_operation_audits
            ORDER BY created_at DESC, rowid DESC
            LIMIT ?
            "#,
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .filter(|r| {
                q.direction
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none_or(|d| r.direction.eq_ignore_ascii_case(d))
            })
            .map(|r| FederationOperationAudit {
                audit_id: r.audit_id,
                channel_session_id: r.channel_session_id,
                direction: r.direction,
                remote_cluster_id: r.remote_cluster_id,
                asset_kind: r.asset_kind.as_deref().and_then(FederationAssetKind::parse),
                summary: r.summary,
                detail_json: r.detail_json,
                result_status: r.result_status,
                error_message: r.error_message,
                created_at: r.created_at,
            })
            .collect())
    }

    // -------------------------------------------------------------------------
    // Load Assets for Transfer & Atomic Receive/Apply
    // -------------------------------------------------------------------------

    pub async fn load_federation_assets_for_transfer(
        &self,
        selections: &[taskflow_proto::FederationAssetSelection],
        include_referenced_credentials: bool,
    ) -> TaskFlowResult<LoadedFederationAssetsBundle> {
        let mut cred_ids = BTreeSet::new();
        let mut res_ids = BTreeSet::new();
        let mut gov_ids = BTreeSet::new();
        let mut skp_ids = BTreeSet::new();
        for s in selections {
            match s.asset_kind {
                FederationAssetKind::Credential => {
                    cred_ids.insert(s.asset_id.trim().to_string());
                }
                FederationAssetKind::SharedResource => {
                    res_ids.insert(s.asset_id.trim().to_string());
                }
                FederationAssetKind::GovernanceProfile => {
                    gov_ids.insert(s.asset_id.trim().to_string());
                }
                FederationAssetKind::SharedKnowledgePack => {
                    skp_ids.insert(s.asset_id.trim().to_string());
                }
            }
        }

        let mut bundle = LoadedFederationAssetsBundle::default();
        let mut tx = self.begin_read().await?;

        // Resources first so we can auto-expand transitively referenced bastions & credentials
        if !res_ids.is_empty() {
            let all_res = Self::load_all_resources_tx(&mut tx).await?;
            let res_by_id: BTreeMap<String, taskflow_proto::SharedResource> = all_res
                .into_iter()
                .map(|r| (r.resource_id.clone(), r))
                .collect();
            if include_referenced_credentials {
                let mut stack: Vec<String> = res_ids.iter().cloned().collect();
                while let Some(rid) = stack.pop() {
                    if let Some(r) = res_by_id.get(&rid)
                        && let Some(bid) = r
                            .spec
                            .bastion_resource_id()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        && res_by_id.contains_key(bid)
                        && res_ids.insert(bid.to_string())
                    {
                        stack.push(bid.to_string());
                    }
                }
            }
            // Emit resources in bastion-first topological order (cycle-safe)
            let mut visited = BTreeSet::new();
            let mut visiting = BTreeSet::new();
            let mut ordered = Vec::with_capacity(res_ids.len());
            fn visit_res(
                id: &str,
                selected: &BTreeSet<String>,
                res_by_id: &BTreeMap<String, taskflow_proto::SharedResource>,
                visiting: &mut BTreeSet<String>,
                visited: &mut BTreeSet<String>,
                ordered: &mut Vec<String>,
            ) {
                if visited.contains(id) || !visiting.insert(id.to_string()) {
                    return;
                }
                if let Some(r) = res_by_id.get(id)
                    && let Some(bid) = r
                        .spec
                        .bastion_resource_id()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    && selected.contains(bid)
                {
                    visit_res(bid, selected, res_by_id, visiting, visited, ordered);
                }
                visiting.remove(id);
                visited.insert(id.to_string());
                ordered.push(id.to_string());
            }
            for rid in &res_ids {
                visit_res(
                    rid,
                    &res_ids,
                    &res_by_id,
                    &mut visiting,
                    &mut visited,
                    &mut ordered,
                );
            }
            for rid in ordered {
                let Some(r) = res_by_id.get(&rid) else {
                    continue;
                };
                if include_referenced_credentials {
                    for cid in collect_resource_referenced_credential_ids(&r.spec) {
                        cred_ids.insert(cid);
                    }
                }
                bundle
                    .shared_resources
                    .push(FederationResourceTransferItem {
                        source_resource_id: r.resource_id.clone(),
                        name: r.name.clone(),
                        default_alias: r.default_alias.clone(),
                        owner_group: r.owner_group.clone(),
                        tags: r.tags.clone(),
                        description: r.description.clone(),
                        spec: r.spec.clone(),
                        revision: r.revision,
                    });
            }
        }

        // Credentials (decrypted strictly in memory for session-key AEAD sealing)
        for cid in cred_ids {
            let row: Option<FedTransferCredRow> = sqlx::query_as(
                r#"
                SELECT credential_id, name, kind, owner_group, tags_json, description,
                       masked_preview, header_name, scheme, secret_nonce, secret_cipher, revision
                FROM credentials WHERE credential_id = ?
                "#,
            )
            .bind(&cid)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            let Some(r) = row else {
                return Err(TaskFlowError::NotFound(format!(
                    "credential '{cid}' not found for federation transfer"
                )));
            };
            let kind = CredentialKind::parse(&r.kind).ok_or_else(|| {
                TaskFlowError::Internal(format!("invalid credential kind '{}'", r.kind))
            })?;
            let payload = self.master_key.decrypt_secret(
                &r.credential_id,
                kind,
                r.revision,
                &r.secret_nonce,
                &r.secret_cipher,
            )?;
            bundle.credentials.push(LoadedCredentialForTransfer {
                source_credential_id: r.credential_id,
                name: r.name,
                kind,
                owner_group: r.owner_group,
                tags: serde_json::from_str(&r.tags_json).unwrap_or_default(),
                description: r.description,
                masked_preview: r.masked_preview,
                header_name: r.header_name,
                scheme: r.scheme,
                revision: r.revision,
                payload,
            });
        }

        // Governance Profiles
        for pid in gov_ids {
            let row: Option<FedTransferGovRow> = sqlx::query_as(
                r#"
                SELECT profile_id, slug, name, category, owner_group, tags_json,
                       description, is_builtin, enabled, revision, spec_json
                FROM governance_profiles WHERE profile_id = ?
                "#,
            )
            .bind(&pid)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            let Some(r) = row else {
                return Err(TaskFlowError::NotFound(format!(
                    "governance profile '{pid}' not found for federation transfer"
                )));
            };
            let category = GovernanceProfileCategory::parse(&r.category)
                .unwrap_or(GovernanceProfileCategory::Custom);
            let spec: GovernanceProfileSpec = serde_json::from_str(&r.spec_json).map_err(|e| {
                TaskFlowError::Internal(format!("decode governance profile spec '{pid}': {e}"))
            })?;
            bundle
                .governance_profiles
                .push(FederationGovernanceTransferItem {
                    source_profile_id: r.profile_id,
                    slug: r.slug,
                    name: r.name,
                    category,
                    owner_group: r.owner_group,
                    tags: serde_json::from_str(&r.tags_json).unwrap_or_default(),
                    description: r.description,
                    is_builtin: r.is_builtin != 0,
                    enabled: r.enabled != 0,
                    revision: r.revision,
                    spec,
                });
        }

        // Shared Knowledge Packs (deliberately strips allowed_workspace_ids & origin_metadata)
        for pid in skp_ids {
            let row: Option<FedTransferSkpRow> = sqlx::query_as(
                r#"
                SELECT pack_id, slug, name, owner_group, tags_json, description,
                       visibility, revision, entries_json
                FROM shared_knowledge_packs WHERE pack_id = ?
                "#,
            )
            .bind(&pid)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            let Some(r) = row else {
                return Err(TaskFlowError::NotFound(format!(
                    "shared knowledge pack '{pid}' not found for federation transfer"
                )));
            };
            let visibility = KnowledgeVisibility::parse(&r.visibility).unwrap_or_default();
            let entries: Vec<SharedKnowledgeEntry> =
                serde_json::from_str(&r.entries_json).unwrap_or_default();
            bundle
                .shared_knowledge_packs
                .push(FederationKnowledgePackTransferItem {
                    source_pack_id: r.pack_id,
                    slug: r.slug,
                    name: r.name,
                    owner_group: r.owner_group,
                    tags: serde_json::from_str(&r.tags_json).unwrap_or_default(),
                    description: r.description,
                    visibility,
                    revision: r.revision,
                    entries,
                });
        }

        Ok(bundle)
    }

    pub async fn apply_federation_received_assets(
        &self,
        input: FederationReceivedAssetsInput,
    ) -> TaskFlowResult<FederationApplyAssetsOutcome> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let mut outcome = FederationApplyAssetsOutcome::default();
        let mut affected_res_ws = BTreeSet::new();
        let mut affected_gov_ws = BTreeSet::new();
        let mut affected_skp_ws = BTreeSet::new();
        let mut cred_id_remap = BTreeMap::<String, String>::new();
        let mut res_id_remap = BTreeMap::<String, String>::new();

        let link_sync_status = if input.ownership_mode == FederationOwnershipMode::DetachedCopy {
            FederationAssetSyncStatus::Detached
        } else {
            FederationAssetSyncStatus::InSync
        };

        // Load existing active link mapping (exclude DETACHED and DETACHED_COPY so locally
        // detached or independent-copy assets enter normal conflict handling instead of being
        // silently overwritten and relocked to HUB_MANAGED).
        let existing_links: Vec<FedAssetLinkRow> = sqlx::query_as(
            r#"
            SELECT link_id, side, peer_member_id, remote_cluster_id, asset_kind,
                   hub_asset_id, member_asset_id, ownership_mode, sync_status,
                   synced_revision, synced_digest, last_synced_at, updated_at
            FROM federation_asset_links
            WHERE side = ?
              AND remote_cluster_id = ?
              AND sync_status != 'DETACHED'
              AND ownership_mode != 'DETACHED_COPY'
            "#,
        )
        .bind(&input.side)
        .bind(&input.remote_cluster_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let linked_target = |kind: FederationAssetKind, source_id: &str| -> Option<String> {
            existing_links.iter().find_map(|l| {
                if l.asset_kind != kind.as_str() {
                    return None;
                }
                if input.side == "MEMBER" && l.hub_asset_id == source_id {
                    Some(l.member_asset_id.clone())
                } else if input.side == "HUB" && l.member_asset_id == source_id {
                    Some(l.hub_asset_id.clone())
                } else {
                    None
                }
            })
        };

        // 1. Credentials (re-encrypted strictly with local MasterKey)
        for cred in &input.credentials {
            cred.payload.validate()?;
            let digest =
                sha256_hex(format!("{}:{}", cred.masked_preview, cred.revision).as_bytes());
            let prev_target =
                linked_target(FederationAssetKind::Credential, &cred.source_credential_id);
            let existing_by_prev = if let Some(ref tid) = prev_target {
                sqlx::query_as::<_, (String, i64)>(
                    "SELECT credential_id, revision FROM credentials WHERE credential_id = ?",
                )
                .bind(tid)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
            } else {
                None
            };
            let existing_by_id = if existing_by_prev.is_none() {
                sqlx::query_as::<_, (String, i64)>(
                    "SELECT credential_id, revision FROM credentials WHERE credential_id = ?",
                )
                .bind(&cred.source_credential_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
            } else {
                None
            };
            let res_rule = find_resolution(
                &input.conflict_resolutions,
                FederationAssetKind::Credential,
                &cred.source_credential_id,
            );
            let action = res_rule.map(|r| r.action).unwrap_or_else(|| {
                if existing_by_prev.is_some() {
                    FederationConflictAction::Overwrite
                } else if existing_by_id.is_some() {
                    FederationConflictAction::Skip
                } else {
                    FederationConflictAction::Overwrite
                }
            });

            let (target_id, local_rev, action_taken) =
                if let Some((tid, cur_rev)) = existing_by_prev {
                    if action == FederationConflictAction::Skip {
                        cred_id_remap.insert(cred.source_credential_id.clone(), tid.clone());
                        outcome.results.push(FederationAssetTransferItemResult {
                            asset_kind: FederationAssetKind::Credential,
                            source_asset_id: cred.source_credential_id.clone(),
                            target_asset_id: Some(tid),
                            action_taken: "SKIPPED".to_string(),
                            ownership_mode: None,
                            link_id: None,
                            synced_revision: cur_rev,
                            synced_digest: Some(digest),
                        });
                        continue;
                    }
                    (tid, cur_rev + 1, "OVERWRITTEN")
                } else if let Some((tid, cur_rev)) = existing_by_id {
                    match action {
                        FederationConflictAction::Skip => {
                            cred_id_remap.insert(cred.source_credential_id.clone(), tid.clone());
                            outcome.results.push(FederationAssetTransferItemResult {
                                asset_kind: FederationAssetKind::Credential,
                                source_asset_id: cred.source_credential_id.clone(),
                                target_asset_id: Some(tid),
                                action_taken: "SKIPPED".to_string(),
                                ownership_mode: None,
                                link_id: None,
                                synced_revision: cur_rev,
                                synced_digest: Some(digest),
                            });
                            continue;
                        }
                        FederationConflictAction::Overwrite => (tid, cur_rev + 1, "OVERWRITTEN"),
                        FederationConflictAction::RemapNewId => {
                            (short_fed_id("CRED", 10), 1, "REMAPPED")
                        }
                    }
                } else if action == FederationConflictAction::RemapNewId {
                    (short_fed_id("CRED", 10), 1, "REMAPPED")
                } else {
                    (
                        cred.source_credential_id.clone(),
                        cred.revision.max(1),
                        "CREATED",
                    )
                };

            let (nonce, cipher) =
                self.master_key
                    .encrypt_secret(&target_id, cred.kind, local_rev, &cred.payload)?;
            let tags_json = serde_json::to_string(&clean_tags(cred.tags.clone()))
                .unwrap_or_else(|_| "[]".into());
            let owner_group = if cred.owner_group.trim().is_empty() {
                "default"
            } else {
                cred.owner_group.trim()
            };
            let masked_preview = cred.payload.masked_preview();
            let header_name = cred.payload.header_name();
            let scheme = cred.payload.scheme();

            if action_taken == "OVERWRITTEN" {
                sqlx::query(
                    r#"
                    UPDATE credentials
                    SET name = ?, kind = ?, owner_group = ?, tags_json = ?, description = ?,
                        masked_preview = ?, header_name = ?, scheme = ?,
                        secret_nonce = ?, secret_cipher = ?, master_key_id = 'v1',
                        revision = ?, updated_at = ?, rotated_at = ?
                    WHERE credential_id = ?
                    "#,
                )
                .bind(cred.name.trim())
                .bind(cred.kind.as_str())
                .bind(owner_group)
                .bind(&tags_json)
                .bind(cred.description.trim())
                .bind(&masked_preview)
                .bind(&header_name)
                .bind(&scheme)
                .bind(&nonce)
                .bind(&cipher)
                .bind(local_rev)
                .bind(&now)
                .bind(&now)
                .bind(&target_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            } else {
                sqlx::query(
                    r#"
                    INSERT INTO credentials (
                        credential_id, name, kind, owner_group, tags_json, description,
                        masked_preview, header_name, scheme, secret_nonce, secret_cipher,
                        master_key_id, revision, created_at, updated_at, rotated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'v1', ?, ?, ?, ?)
                    "#,
                )
                .bind(&target_id)
                .bind(cred.name.trim())
                .bind(cred.kind.as_str())
                .bind(owner_group)
                .bind(&tags_json)
                .bind(cred.description.trim())
                .bind(&masked_preview)
                .bind(&header_name)
                .bind(&scheme)
                .bind(&nonce)
                .bind(&cipher)
                .bind(local_rev)
                .bind(&now)
                .bind(&now)
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            cred_id_remap.insert(cred.source_credential_id.clone(), target_id.clone());
            affected_res_ws.extend(
                self.find_and_recompute_credential_affected_tx(&mut tx, &target_id)
                    .await?,
            );

            let (hub_id, mem_id) = if input.side == "MEMBER" {
                (cred.source_credential_id.as_str(), target_id.as_str())
            } else {
                (target_id.as_str(), cred.source_credential_id.as_str())
            };
            let link_id = Self::upsert_federation_asset_link_tx(
                &mut tx,
                &input.side,
                input.peer_member_id.as_deref(),
                &input.remote_cluster_id,
                FederationAssetKind::Credential,
                hub_id,
                mem_id,
                input.ownership_mode,
                link_sync_status,
                local_rev,
                Some(&digest),
                &now,
            )
            .await?;
            outcome.results.push(FederationAssetTransferItemResult {
                asset_kind: FederationAssetKind::Credential,
                source_asset_id: cred.source_credential_id.clone(),
                target_asset_id: Some(target_id),
                action_taken: action_taken.to_string(),
                ownership_mode: Some(input.ownership_mode),
                link_id: Some(link_id),
                synced_revision: local_rev,
                synced_digest: Some(digest),
            });
        }

        // 2. Shared Resources (two-phase: allocate all target IDs first so Server -> Bastion
        // references never depend on SQL ordering)
        let existing_resources = Self::load_all_resources_tx(&mut tx).await?;
        let mut known_res_ids: BTreeSet<String> = existing_resources
            .iter()
            .map(|r| r.resource_id.clone())
            .collect();
        let mut batch_aliases: BTreeSet<String> = existing_resources
            .iter()
            .map(|r| r.default_alias.to_ascii_lowercase())
            .collect();
        struct PlannedResApply<'a> {
            res: &'a FederationResourceTransferItem,
            digest: String,
            target_id: String,
            local_rev: i64,
            target_alias: String,
            action_taken: &'static str,
            before_affected: BTreeSet<String>,
        }
        let mut planned_resources: Vec<PlannedResApply<'_>> =
            Vec::with_capacity(input.shared_resources.len());
        let all_bindings_snapshot = if input.shared_resources.is_empty() {
            Vec::new()
        } else {
            Self::load_all_bindings_tx(&mut tx).await?
        };
        for res in &input.shared_resources {
            let digest = json_digest(&res.spec);
            let prev_target =
                linked_target(FederationAssetKind::SharedResource, &res.source_resource_id);
            let existing_by_prev = prev_target
                .as_deref()
                .and_then(|tid| existing_resources.iter().find(|r| r.resource_id == tid));
            let existing_by_id = if existing_by_prev.is_none() {
                existing_resources
                    .iter()
                    .find(|r| r.resource_id == res.source_resource_id)
            } else {
                None
            };
            let existing_by_alias = existing_resources
                .iter()
                .find(|r| r.default_alias.eq_ignore_ascii_case(&res.default_alias));
            let res_rule = find_resolution(
                &input.conflict_resolutions,
                FederationAssetKind::SharedResource,
                &res.source_resource_id,
            );
            let action = res_rule.map(|r| r.action).unwrap_or_else(|| {
                if existing_by_prev.is_some() {
                    FederationConflictAction::Overwrite
                } else if existing_by_id.is_some()
                    || existing_by_alias.is_some()
                    || batch_aliases.contains(&res.default_alias.to_ascii_lowercase())
                {
                    FederationConflictAction::Skip
                } else {
                    FederationConflictAction::Overwrite
                }
            });

            let (target_id, local_rev, target_alias, action_taken) = if let Some(ex) =
                existing_by_prev
            {
                if action == FederationConflictAction::Skip {
                    res_id_remap.insert(res.source_resource_id.clone(), ex.resource_id.clone());
                    outcome.results.push(FederationAssetTransferItemResult {
                        asset_kind: FederationAssetKind::SharedResource,
                        source_asset_id: res.source_resource_id.clone(),
                        target_asset_id: Some(ex.resource_id.clone()),
                        action_taken: "SKIPPED".to_string(),
                        ownership_mode: None,
                        link_id: None,
                        synced_revision: ex.revision,
                        synced_digest: Some(digest),
                    });
                    continue;
                }
                let alias = res_rule
                    .and_then(|r| r.override_alias.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&ex.default_alias)
                    .to_string();
                (
                    ex.resource_id.clone(),
                    ex.revision + 1,
                    alias,
                    "OVERWRITTEN",
                )
            } else if let Some(ex) = existing_by_id.or(existing_by_alias) {
                match action {
                    FederationConflictAction::Skip => {
                        res_id_remap.insert(res.source_resource_id.clone(), ex.resource_id.clone());
                        outcome.results.push(FederationAssetTransferItemResult {
                            asset_kind: FederationAssetKind::SharedResource,
                            source_asset_id: res.source_resource_id.clone(),
                            target_asset_id: Some(ex.resource_id.clone()),
                            action_taken: "SKIPPED".to_string(),
                            ownership_mode: None,
                            link_id: None,
                            synced_revision: ex.revision,
                            synced_digest: Some(digest),
                        });
                        continue;
                    }
                    FederationConflictAction::Overwrite => {
                        let alias = res_rule
                            .and_then(|r| r.override_alias.as_deref())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .unwrap_or(&ex.default_alias)
                            .to_string();
                        (
                            ex.resource_id.clone(),
                            ex.revision + 1,
                            alias,
                            "OVERWRITTEN",
                        )
                    }
                    FederationConflictAction::RemapNewId => {
                        let new_id = short_fed_id("RES", 10);
                        let alias = res_rule
                            .and_then(|r| r.override_alias.as_deref())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                            .unwrap_or_else(|| {
                                let suffix = &Uuid::new_v4().simple().to_string()[..6];
                                format!("{}_{}", sanitize_alias_base(&res.default_alias), suffix)
                            });
                        (new_id, 1, alias, "REMAPPED")
                    }
                }
            } else if action == FederationConflictAction::RemapNewId {
                let new_id = short_fed_id("RES", 10);
                let alias = res_rule
                    .and_then(|r| r.override_alias.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| res.default_alias.clone());
                (new_id, 1, alias, "REMAPPED")
            } else {
                let alias = res_rule
                    .and_then(|r| r.override_alias.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&res.default_alias)
                    .to_string();
                (
                    res.source_resource_id.clone(),
                    res.revision.max(1),
                    alias,
                    "CREATED",
                )
            };

            validate_resource_alias(&target_alias)?;
            batch_aliases.insert(target_alias.to_ascii_lowercase());
            known_res_ids.insert(target_id.clone());
            res_id_remap.insert(res.source_resource_id.clone(), target_id.clone());
            let before_affected = if let Some(prev) = existing_resources
                .iter()
                .find(|r| r.resource_id == target_id)
            {
                Self::collect_affected_workspaces_for_resource(
                    prev,
                    &all_bindings_snapshot,
                    &existing_resources,
                )
            } else {
                BTreeSet::new()
            };
            planned_resources.push(PlannedResApply {
                res,
                digest,
                target_id,
                local_rev,
                target_alias,
                action_taken,
                before_affected,
            });
        }

        for plan in planned_resources {
            let res = plan.res;
            let mut spec = res.spec.clone();
            rewrite_resource_spec_refs(&mut spec, &cred_id_remap, &res_id_remap, &known_res_ids);
            let spec_json = serde_json::to_string(&spec)
                .map_err(|e| TaskFlowError::Internal(format!("serialize resource spec: {e}")))?;
            let tags_json = serde_json::to_string(&clean_tags(res.tags.clone()))
                .unwrap_or_else(|_| "[]".into());
            let owner_group = if res.owner_group.trim().is_empty() {
                "default"
            } else {
                res.owner_group.trim()
            };

            if plan.action_taken == "OVERWRITTEN" {
                sqlx::query(
                    r#"
                    UPDATE shared_resources
                    SET name = ?, kind = ?, default_alias = ?, owner_group = ?,
                        tags_json = ?, description = ?, spec_json = ?, revision = ?, updated_at = ?
                    WHERE resource_id = ?
                    "#,
                )
                .bind(res.name.trim())
                .bind(spec.kind().as_str())
                .bind(&plan.target_alias)
                .bind(owner_group)
                .bind(&tags_json)
                .bind(res.description.trim())
                .bind(&spec_json)
                .bind(plan.local_rev)
                .bind(&now)
                .bind(&plan.target_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            } else {
                sqlx::query(
                    r#"
                    INSERT INTO shared_resources (
                        resource_id, name, kind, default_alias, owner_group,
                        tags_json, description, spec_json, revision, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    "#,
                )
                .bind(&plan.target_id)
                .bind(res.name.trim())
                .bind(spec.kind().as_str())
                .bind(&plan.target_alias)
                .bind(owner_group)
                .bind(&tags_json)
                .bind(res.description.trim())
                .bind(&spec_json)
                .bind(plan.local_rev)
                .bind(&now)
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            let updated_model = taskflow_proto::SharedResource {
                resource_id: plan.target_id.clone(),
                name: res.name.trim().to_string(),
                default_alias: plan.target_alias,
                owner_group: owner_group.to_string(),
                tags: clean_tags(res.tags.clone()),
                description: res.description.trim().to_string(),
                spec,
                revision: plan.local_rev,
                bound_workspace_count: 0,
                system_reference_count: 0,
                created_at: now.clone(),
                updated_at: now.clone(),
            };
            affected_res_ws.extend(
                self.recompute_resource_affected_workspaces_tx(
                    &mut tx,
                    &updated_model,
                    &plan.before_affected,
                )
                .await?,
            );

            let (hub_id, mem_id) = if input.side == "MEMBER" {
                (res.source_resource_id.as_str(), plan.target_id.as_str())
            } else {
                (plan.target_id.as_str(), res.source_resource_id.as_str())
            };
            let link_id = Self::upsert_federation_asset_link_tx(
                &mut tx,
                &input.side,
                input.peer_member_id.as_deref(),
                &input.remote_cluster_id,
                FederationAssetKind::SharedResource,
                hub_id,
                mem_id,
                input.ownership_mode,
                link_sync_status,
                plan.local_rev,
                Some(&plan.digest),
                &now,
            )
            .await?;
            outcome.results.push(FederationAssetTransferItemResult {
                asset_kind: FederationAssetKind::SharedResource,
                source_asset_id: res.source_resource_id.clone(),
                target_asset_id: Some(plan.target_id),
                action_taken: plan.action_taken.to_string(),
                ownership_mode: Some(input.ownership_mode),
                link_id: Some(link_id),
                synced_revision: plan.local_rev,
                synced_digest: Some(plan.digest),
            });
        }

        // 3. Governance Profiles (4 built-ins auto-aligned, NEVER overwritten)
        let existing_gov_rows: Vec<(String, String, i64, i64)> = sqlx::query_as(
            "SELECT profile_id, slug, is_builtin, revision FROM governance_profiles",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        for gov in &input.governance_profiles {
            let digest = json_digest(&gov.spec);
            if is_builtin_governance_profile_id(&gov.source_profile_id)
                || gov.is_builtin
                || existing_gov_rows.iter().any(|(pid, slug, is_b, _)| {
                    *is_b != 0
                        && (pid == &gov.source_profile_id || slug.eq_ignore_ascii_case(&gov.slug))
                })
            {
                let aligned_id = existing_gov_rows
                    .iter()
                    .find(|(pid, slug, _, _)| {
                        pid == &gov.source_profile_id || slug.eq_ignore_ascii_case(&gov.slug)
                    })
                    .map(|(pid, _, _, _)| pid.clone())
                    .unwrap_or_else(|| gov.source_profile_id.clone());
                outcome.results.push(FederationAssetTransferItemResult {
                    asset_kind: FederationAssetKind::GovernanceProfile,
                    source_asset_id: gov.source_profile_id.clone(),
                    target_asset_id: Some(aligned_id),
                    action_taken: "BUILTIN_ALIGNED".to_string(),
                    ownership_mode: None,
                    link_id: None,
                    synced_revision: gov.revision,
                    synced_digest: Some(digest),
                });
                continue;
            }

            let prev_target = linked_target(
                FederationAssetKind::GovernanceProfile,
                &gov.source_profile_id,
            );
            let existing_by_prev = prev_target
                .as_deref()
                .and_then(|tid| existing_gov_rows.iter().find(|(pid, _, _, _)| pid == tid));
            let existing_by_id = if existing_by_prev.is_none() {
                existing_gov_rows
                    .iter()
                    .find(|(pid, _, _, _)| pid == &gov.source_profile_id)
            } else {
                None
            };
            let existing_by_slug = existing_gov_rows
                .iter()
                .find(|(_, slug, _, _)| slug.eq_ignore_ascii_case(&gov.slug));
            let res_rule = find_resolution(
                &input.conflict_resolutions,
                FederationAssetKind::GovernanceProfile,
                &gov.source_profile_id,
            );
            let action = res_rule.map(|r| r.action).unwrap_or_else(|| {
                if existing_by_prev.is_some() {
                    FederationConflictAction::Overwrite
                } else if existing_by_id.is_some() || existing_by_slug.is_some() {
                    FederationConflictAction::Skip
                } else {
                    FederationConflictAction::Overwrite
                }
            });

            let (target_id, target_slug, local_rev, action_taken) =
                if let Some((pid, slug, _, cur_rev)) = existing_by_prev {
                    if action == FederationConflictAction::Skip {
                        outcome.results.push(FederationAssetTransferItemResult {
                            asset_kind: FederationAssetKind::GovernanceProfile,
                            source_asset_id: gov.source_profile_id.clone(),
                            target_asset_id: Some(pid.clone()),
                            action_taken: "SKIPPED".to_string(),
                            ownership_mode: None,
                            link_id: None,
                            synced_revision: *cur_rev,
                            synced_digest: Some(digest),
                        });
                        continue;
                    }
                    let next_slug = res_rule
                        .and_then(|r| r.override_slug.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(slug)
                        .to_string();
                    (pid.clone(), next_slug, cur_rev + 1, "OVERWRITTEN")
                } else if let Some((pid, slug, _, cur_rev)) = existing_by_id.or(existing_by_slug) {
                    match action {
                        FederationConflictAction::Skip => {
                            outcome.results.push(FederationAssetTransferItemResult {
                                asset_kind: FederationAssetKind::GovernanceProfile,
                                source_asset_id: gov.source_profile_id.clone(),
                                target_asset_id: Some(pid.clone()),
                                action_taken: "SKIPPED".to_string(),
                                ownership_mode: None,
                                link_id: None,
                                synced_revision: *cur_rev,
                                synced_digest: Some(digest),
                            });
                            continue;
                        }
                        FederationConflictAction::Overwrite => {
                            let next_slug = res_rule
                                .and_then(|r| r.override_slug.as_deref())
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .unwrap_or(slug)
                                .to_string();
                            (pid.clone(), next_slug, cur_rev + 1, "OVERWRITTEN")
                        }
                        FederationConflictAction::RemapNewId => {
                            let next_slug = res_rule
                                .and_then(|r| r.override_slug.as_deref())
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string)
                                .unwrap_or_else(|| {
                                    let suffix = &Uuid::new_v4().simple().to_string()[..6];
                                    format!("{}-{}", sanitize_slug_base(&gov.slug), suffix)
                                });
                            let new_id = format!("gov-{next_slug}");
                            (new_id, next_slug, 1, "REMAPPED")
                        }
                    }
                } else if action == FederationConflictAction::RemapNewId {
                    let next_slug = res_rule
                        .and_then(|r| r.override_slug.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| {
                            let suffix = &Uuid::new_v4().simple().to_string()[..6];
                            format!("{}-{}", sanitize_slug_base(&gov.slug), suffix)
                        });
                    (format!("gov-{next_slug}"), next_slug, 1, "REMAPPED")
                } else {
                    let next_slug = res_rule
                        .and_then(|r| r.override_slug.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(&gov.slug)
                        .to_string();
                    (
                        gov.source_profile_id.clone(),
                        next_slug,
                        gov.revision.max(1),
                        "CREATED",
                    )
                };

            let mut spec = gov.spec.clone();
            if let Some(ep_id) = spec
                .review_policy
                .review_llm_endpoint_resource_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if let Some(mapped) = res_id_remap.get(ep_id) {
                    spec.review_policy.review_llm_endpoint_resource_id = Some(mapped.clone());
                } else if !known_res_ids.contains(ep_id) {
                    spec.review_policy.review_llm_endpoint_resource_id = None;
                }
            }
            let spec_json = serde_json::to_string(&spec)
                .map_err(|e| TaskFlowError::Internal(format!("serialize gov spec: {e}")))?;
            let tags_json = serde_json::to_string(&clean_tags(gov.tags.clone()))
                .unwrap_or_else(|_| "[]".into());
            let owner_group = if gov.owner_group.trim().is_empty() {
                "default"
            } else {
                gov.owner_group.trim()
            };

            if action_taken == "OVERWRITTEN" {
                sqlx::query(
                    r#"
                    UPDATE governance_profiles
                    SET slug = ?, name = ?, category = ?, owner_group = ?, tags_json = ?,
                        description = ?, enabled = ?, revision = ?, spec_json = ?, updated_at = ?
                    WHERE profile_id = ?
                    "#,
                )
                .bind(&target_slug)
                .bind(gov.name.trim())
                .bind(gov.category.as_str())
                .bind(owner_group)
                .bind(&tags_json)
                .bind(gov.description.trim())
                .bind(if gov.enabled { 1 } else { 0 })
                .bind(local_rev)
                .bind(&spec_json)
                .bind(&now)
                .bind(&target_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            } else {
                sqlx::query(
                    r#"
                    INSERT INTO governance_profiles (
                        profile_id, slug, name, category, owner_group, tags_json,
                        description, is_builtin, enabled, revision, spec_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)
                    "#,
                )
                .bind(&target_id)
                .bind(&target_slug)
                .bind(gov.name.trim())
                .bind(gov.category.as_str())
                .bind(owner_group)
                .bind(&tags_json)
                .bind(gov.description.trim())
                .bind(if gov.enabled { 1 } else { 0 })
                .bind(local_rev)
                .bind(&spec_json)
                .bind(&now)
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            sqlx::query(
                r#"
                INSERT INTO governance_profile_revisions (
                    profile_id, revision, spec_json, change_note, source_ws_id, created_at
                ) VALUES (?, ?, ?, ?, NULL, ?)
                "#,
            )
            .bind(&target_id)
            .bind(local_rev)
            .bind(&spec_json)
            .bind(format!("Federation sync from {}", input.remote_cluster_id))
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            let (follow_ws, _) =
                Self::bump_bound_workspaces_tx(&mut tx, &target_id, &now, false).await?;
            affected_gov_ws.extend(follow_ws);

            let (hub_id, mem_id) = if input.side == "MEMBER" {
                (gov.source_profile_id.as_str(), target_id.as_str())
            } else {
                (target_id.as_str(), gov.source_profile_id.as_str())
            };
            let link_id = Self::upsert_federation_asset_link_tx(
                &mut tx,
                &input.side,
                input.peer_member_id.as_deref(),
                &input.remote_cluster_id,
                FederationAssetKind::GovernanceProfile,
                hub_id,
                mem_id,
                input.ownership_mode,
                link_sync_status,
                local_rev,
                Some(&digest),
                &now,
            )
            .await?;
            outcome.results.push(FederationAssetTransferItemResult {
                asset_kind: FederationAssetKind::GovernanceProfile,
                source_asset_id: gov.source_profile_id.clone(),
                target_asset_id: Some(target_id),
                action_taken: action_taken.to_string(),
                ownership_mode: Some(input.ownership_mode),
                link_id: Some(link_id),
                synced_revision: local_rev,
                synced_digest: Some(digest),
            });
        }

        // 4. Shared Knowledge Packs (STRICTLY clears allowed_workspace_ids & origin_metadata)
        let existing_skp_rows: Vec<(String, String, i64)> =
            sqlx::query_as("SELECT pack_id, slug, revision FROM shared_knowledge_packs")
                .fetch_all(&mut *tx)
                .await
                .map_err(db_err)?;
        for pack in &input.shared_knowledge_packs {
            let clean_entries_json = serde_json::to_string(&pack.entries)
                .map_err(|e| TaskFlowError::Internal(format!("serialize pack entries: {e}")))?;
            let sanitized_allowed: Vec<String> = Vec::new();
            let digest = compute_pack_revision_digest(
                &pack.name,
                pack.visibility,
                &sanitized_allowed,
                &pack.entries,
            );
            let prev_target = linked_target(
                FederationAssetKind::SharedKnowledgePack,
                &pack.source_pack_id,
            );
            let existing_by_prev = prev_target
                .as_deref()
                .and_then(|tid| existing_skp_rows.iter().find(|(pid, _, _)| pid == tid));
            let existing_by_id = if existing_by_prev.is_none() {
                existing_skp_rows
                    .iter()
                    .find(|(pid, _, _)| pid == &pack.source_pack_id)
            } else {
                None
            };
            let existing_by_slug = existing_skp_rows
                .iter()
                .find(|(_, slug, _)| slug.eq_ignore_ascii_case(&pack.slug));
            let res_rule = find_resolution(
                &input.conflict_resolutions,
                FederationAssetKind::SharedKnowledgePack,
                &pack.source_pack_id,
            );
            let action = res_rule.map(|r| r.action).unwrap_or_else(|| {
                if existing_by_prev.is_some() {
                    FederationConflictAction::Overwrite
                } else if existing_by_id.is_some() || existing_by_slug.is_some() {
                    FederationConflictAction::Skip
                } else {
                    FederationConflictAction::Overwrite
                }
            });

            let (target_id, target_slug, local_rev, action_taken) =
                if let Some((pid, slug, cur_rev)) = existing_by_prev {
                    if action == FederationConflictAction::Skip {
                        outcome.results.push(FederationAssetTransferItemResult {
                            asset_kind: FederationAssetKind::SharedKnowledgePack,
                            source_asset_id: pack.source_pack_id.clone(),
                            target_asset_id: Some(pid.clone()),
                            action_taken: "SKIPPED".to_string(),
                            ownership_mode: None,
                            link_id: None,
                            synced_revision: *cur_rev,
                            synced_digest: Some(digest),
                        });
                        continue;
                    }
                    let next_slug = res_rule
                        .and_then(|r| r.override_slug.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(slug)
                        .to_string();
                    (pid.clone(), next_slug, cur_rev + 1, "OVERWRITTEN")
                } else if let Some((pid, slug, cur_rev)) = existing_by_id.or(existing_by_slug) {
                    match action {
                        FederationConflictAction::Skip => {
                            outcome.results.push(FederationAssetTransferItemResult {
                                asset_kind: FederationAssetKind::SharedKnowledgePack,
                                source_asset_id: pack.source_pack_id.clone(),
                                target_asset_id: Some(pid.clone()),
                                action_taken: "SKIPPED".to_string(),
                                ownership_mode: None,
                                link_id: None,
                                synced_revision: *cur_rev,
                                synced_digest: Some(digest),
                            });
                            continue;
                        }
                        FederationConflictAction::Overwrite => {
                            let next_slug = res_rule
                                .and_then(|r| r.override_slug.as_deref())
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .unwrap_or(slug)
                                .to_string();
                            (pid.clone(), next_slug, cur_rev + 1, "OVERWRITTEN")
                        }
                        FederationConflictAction::RemapNewId => {
                            let next_slug = res_rule
                                .and_then(|r| r.override_slug.as_deref())
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string)
                                .unwrap_or_else(|| {
                                    let suffix = &Uuid::new_v4().simple().to_string()[..6];
                                    format!("{}-{}", sanitize_slug_base(&pack.slug), suffix)
                                });
                            (format!("skp-{next_slug}"), next_slug, 1, "REMAPPED")
                        }
                    }
                } else if action == FederationConflictAction::RemapNewId {
                    let next_slug = res_rule
                        .and_then(|r| r.override_slug.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| {
                            let suffix = &Uuid::new_v4().simple().to_string()[..6];
                            format!("{}-{}", sanitize_slug_base(&pack.slug), suffix)
                        });
                    (format!("skp-{next_slug}"), next_slug, 1, "REMAPPED")
                } else {
                    let next_slug = res_rule
                        .and_then(|r| r.override_slug.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(&pack.slug)
                        .to_string();
                    (
                        pack.source_pack_id.clone(),
                        next_slug,
                        pack.revision.max(1),
                        "CREATED",
                    )
                };

            let validated_slug = validate_shared_slug(&target_slug)?;
            let tags_json = serde_json::to_string(&clean_tags(pack.tags.clone()))
                .unwrap_or_else(|_| "[]".into());
            let owner_group = if pack.owner_group.trim().is_empty() {
                "default"
            } else {
                pack.owner_group.trim()
            };
            // Always clear allowed_workspace_ids_json and origin_metadata_json across clusters!
            if action_taken == "OVERWRITTEN" {
                sqlx::query(
                    r#"
                    UPDATE shared_knowledge_packs
                    SET slug = ?, name = ?, owner_group = ?, tags_json = ?, description = ?,
                        visibility = ?, allowed_workspace_ids_json = '[]',
                        revision = ?, entries_json = ?, origin_metadata_json = NULL, updated_at = ?
                    WHERE pack_id = ?
                    "#,
                )
                .bind(&validated_slug)
                .bind(pack.name.trim())
                .bind(owner_group)
                .bind(&tags_json)
                .bind(pack.description.trim())
                .bind(pack.visibility.as_str())
                .bind(local_rev)
                .bind(&clean_entries_json)
                .bind(&now)
                .bind(&target_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            } else {
                sqlx::query(
                    r#"
                    INSERT INTO shared_knowledge_packs (
                        pack_id, slug, name, owner_group, tags_json, description,
                        visibility, allowed_workspace_ids_json, revision, entries_json,
                        origin_metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, '[]', ?, ?, NULL, ?, ?)
                    "#,
                )
                .bind(&target_id)
                .bind(&validated_slug)
                .bind(pack.name.trim())
                .bind(owner_group)
                .bind(&tags_json)
                .bind(pack.description.trim())
                .bind(pack.visibility.as_str())
                .bind(local_rev)
                .bind(&clean_entries_json)
                .bind(&now)
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            sqlx::query(
                r#"
                INSERT INTO shared_knowledge_pack_revisions (
                    pack_id, revision, name, visibility, allowed_workspace_ids_json,
                    entries_json, content_digest, created_at
                ) VALUES (?, ?, ?, ?, '[]', ?, ?, ?)
                "#,
            )
            .bind(&target_id)
            .bind(local_rev)
            .bind(pack.name.trim())
            .bind(pack.visibility.as_str())
            .bind(&clean_entries_json)
            .bind(&digest)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            affected_skp_ws.extend(
                Self::list_consumer_ws_ids_tx(&mut tx, "KNOWLEDGE_PACK", &target_id).await?,
            );

            let (hub_id, mem_id) = if input.side == "MEMBER" {
                (pack.source_pack_id.as_str(), target_id.as_str())
            } else {
                (target_id.as_str(), pack.source_pack_id.as_str())
            };
            let link_id = Self::upsert_federation_asset_link_tx(
                &mut tx,
                &input.side,
                input.peer_member_id.as_deref(),
                &input.remote_cluster_id,
                FederationAssetKind::SharedKnowledgePack,
                hub_id,
                mem_id,
                input.ownership_mode,
                link_sync_status,
                local_rev,
                Some(&digest),
                &now,
            )
            .await?;
            outcome.results.push(FederationAssetTransferItemResult {
                asset_kind: FederationAssetKind::SharedKnowledgePack,
                source_asset_id: pack.source_pack_id.clone(),
                target_asset_id: Some(target_id),
                action_taken: action_taken.to_string(),
                ownership_mode: Some(input.ownership_mode),
                link_id: Some(link_id),
                synced_revision: local_rev,
                synced_digest: Some(digest),
            });
        }

        tx.commit().await.map_err(db_err)?;
        outcome.affected_resource_ws_ids = affected_res_ws.into_iter().collect();
        outcome.affected_governance_ws_ids = affected_gov_ws.into_iter().collect();
        outcome.affected_shared_context_ws_ids = affected_skp_ws.into_iter().collect();
        Ok(outcome)
    }

    // -------------------------------------------------------------------------
    // Phase 3: Federation Workspace Transfers (migration 0042)
    // -------------------------------------------------------------------------

    pub async fn create_federation_workspace_transfer(
        &self,
        input: CreateWorkspaceTransferInput<'_>,
    ) -> TaskFlowResult<FederationWorkspaceTransferRecord> {
        let now_dt = Utc::now();
        let now = now_dt.to_rfc3339();
        let expires_at =
            (now_dt + ChronoDuration::seconds(input.timeout_secs.max(1) as i64)).to_rfc3339();
        let mut tx = self.begin_write().await?;
        sqlx::query(
            r#"
            INSERT INTO federation_workspace_transfers (
                transfer_id, side, channel_session_id, peer_cluster_id, direction,
                source_workspace_id, target_workspace_id, export_mode, git_history_mode,
                phase, prev_workspace_status, bundle_sha256, staging_id,
                accompanied_assets_json, dependency_mapping_json, last_error,
                expires_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, ?, NULL, ?, ?, ?)
            "#,
        )
        .bind(input.transfer_id)
        .bind(input.side)
        .bind(input.channel_session_id)
        .bind(input.peer_cluster_id)
        .bind(input.direction.as_str())
        .bind(input.source_workspace_id)
        .bind(input.target_workspace_id)
        .bind(input.export_mode.as_str())
        .bind(input.git_history_mode.as_str())
        .bind(input.phase.as_str())
        .bind(input.staging_id)
        .bind(input.accompanied_assets_json)
        .bind(input.dependency_mapping_json)
        .bind(&expires_at)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            let msg = e.to_string();
            if msg.contains("UNIQUE constraint failed")
                || msg.contains("PRIMARY KEY constraint failed")
            {
                TaskFlowError::Conflict(format!(
                    "federation workspace transfer_id '{}' already exists",
                    input.transfer_id
                ))
            } else {
                db_err(e)
            }
        })?;
        let row: FedWorkspaceTransferRow =
            sqlx::query_as("SELECT * FROM federation_workspace_transfers WHERE transfer_id = ?")
                .bind(input.transfer_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(row.into_record())
    }

    /// Atomically verifies no concurrent federation transfer holds the source workspace,
    /// transitions `workspaces.status` to `MIGRATING` when `export_mode == Migrate`, and inserts
    /// the transfer row (`FROZEN` for Migrate, `STREAMING` for Clone).
    pub async fn freeze_workspace_for_federation_transfer(
        &self,
        input: FreezeWorkspaceTransferInput<'_>,
    ) -> TaskFlowResult<FederationWorkspaceTransferRecord> {
        let now_dt = Utc::now();
        let now = now_dt.to_rfc3339();
        let expires_at =
            (now_dt + ChronoDuration::seconds(input.timeout_secs.max(1) as i64)).to_rfc3339();
        let mut tx = self.begin_write().await?;

        let active_existing: Option<(String, String)> = sqlx::query_as(
            r#"
            SELECT transfer_id, phase
            FROM federation_workspace_transfers
            WHERE side = ? AND source_workspace_id = ?
              AND phase IN ('FROZEN', 'STREAMING', 'APPLIED_PENDING_ACK')
            LIMIT 1
            "#,
        )
        .bind(input.side)
        .bind(input.source_workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some((tid, ph)) = active_existing {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' already has an active federation transfer '{}' ({ph})",
                input.source_workspace_id, tid
            )));
        }

        let ws_row: Option<(String, i64)> =
            sqlx::query_as("SELECT status, version FROM workspaces WHERE workspace_id = ?")
                .bind(input.source_workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((orig_status, orig_version)) = ws_row else {
            return Err(TaskFlowError::NotFound(format!(
                "workspace '{}' not found",
                input.source_workspace_id
            )));
        };

        let phase = if input.export_mode == WorkspaceExportMode::Migrate {
            if orig_status == "MIGRATING" {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{}' is already MIGRATING/FROZEN",
                    input.source_workspace_id
                )));
            }
            let updated = sqlx::query(
                r#"
                UPDATE workspaces
                SET status = 'MIGRATING', version = version + 1, updated_at = ?
                WHERE workspace_id = ? AND version = ? AND status != 'MIGRATING'
                "#,
            )
            .bind(&now)
            .bind(input.source_workspace_id)
            .bind(orig_version)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if updated.rows_affected() != 1 {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{}' state changed concurrently during freeze",
                    input.source_workspace_id
                )));
            }
            FederationWorkspaceTransferPhase::Frozen
        } else {
            FederationWorkspaceTransferPhase::Streaming
        };

        let prev_status_to_store = input
            .rollback_status_override
            .unwrap_or(orig_status.as_str());
        sqlx::query(
            r#"
            INSERT INTO federation_workspace_transfers (
                transfer_id, side, channel_session_id, peer_cluster_id, direction,
                source_workspace_id, target_workspace_id, export_mode, git_history_mode,
                phase, prev_workspace_status, bundle_sha256, staging_id,
                accompanied_assets_json, dependency_mapping_json, last_error,
                expires_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, NULL, NULL, ?, ?, NULL, ?, ?, ?)
            "#,
        )
        .bind(input.transfer_id)
        .bind(input.side)
        .bind(input.channel_session_id)
        .bind(input.peer_cluster_id)
        .bind(input.direction.as_str())
        .bind(input.source_workspace_id)
        .bind(input.export_mode.as_str())
        .bind(input.git_history_mode.as_str())
        .bind(phase.as_str())
        .bind(prev_status_to_store)
        .bind(input.accompanied_assets_json)
        .bind(input.dependency_mapping_json)
        .bind(&expires_at)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let row: FedWorkspaceTransferRow =
            sqlx::query_as("SELECT * FROM federation_workspace_transfers WHERE transfer_id = ?")
                .bind(input.transfer_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(row.into_record())
    }

    pub async fn update_federation_workspace_transfer_progress(
        &self,
        transfer_id: &str,
        side: &str,
        patch: UpdateWorkspaceTransferProgress<'_>,
    ) -> TaskFlowResult<FederationWorkspaceTransferRecord> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let existing: Option<FedWorkspaceTransferRow> = sqlx::query_as(
            "SELECT * FROM federation_workspace_transfers WHERE transfer_id = ? AND side = ?",
        )
        .bind(transfer_id)
        .bind(side)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(cur) = existing else {
            return Err(TaskFlowError::NotFound(format!(
                "federation workspace transfer '{transfer_id}' not found on side '{side}'"
            )));
        };
        let next_phase = patch
            .phase
            .map(|p| p.as_str().to_string())
            .unwrap_or(cur.phase);
        let next_sha = patch
            .bundle_sha256
            .map(str::to_string)
            .or(cur.bundle_sha256);
        let next_staging = match patch.staging_id {
            Some(v) => v.map(str::to_string),
            None => cur.staging_id,
        };
        let next_target = patch
            .target_workspace_id
            .map(str::to_string)
            .or(cur.target_workspace_id);
        let next_acc = patch
            .accompanied_assets_json
            .map(str::to_string)
            .unwrap_or(cur.accompanied_assets_json);
        let next_dep = patch
            .dependency_mapping_json
            .map(str::to_string)
            .unwrap_or(cur.dependency_mapping_json);
        let next_err = match patch.last_error {
            Some(v) => v.map(str::to_string),
            None => cur.last_error,
        };
        sqlx::query(
            r#"
            UPDATE federation_workspace_transfers
            SET phase = ?, bundle_sha256 = ?, staging_id = ?, target_workspace_id = ?,
                accompanied_assets_json = ?, dependency_mapping_json = ?, last_error = ?,
                updated_at = ?
            WHERE transfer_id = ? AND side = ?
            "#,
        )
        .bind(&next_phase)
        .bind(&next_sha)
        .bind(&next_staging)
        .bind(&next_target)
        .bind(&next_acc)
        .bind(&next_dep)
        .bind(&next_err)
        .bind(&now)
        .bind(transfer_id)
        .bind(side)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let row: FedWorkspaceTransferRow = sqlx::query_as(
            "SELECT * FROM federation_workspace_transfers WHERE transfer_id = ? AND side = ?",
        )
        .bind(transfer_id)
        .bind(side)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(row.into_record())
    }

    /// Commits a source-side transfer: for `MIGRATE`, transitions the frozen workspace from
    /// `MIGRATING` to `PAUSED` and writes `migrated_out_meta_json` — NEVER deletes the source!
    #[allow(clippy::too_many_arguments)]
    pub async fn commit_federation_workspace_transfer_source(
        &self,
        transfer_id: &str,
        side: &str,
        target_cluster_label: Option<&str>,
        target_workspace_id: Option<&str>,
        bundle_sha256: Option<&str>,
        transfer_channel: &str,
        clear_node_binding: bool,
    ) -> TaskFlowResult<(FederationWorkspaceTransferRecord, String)> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let existing: Option<FedWorkspaceTransferRow> = sqlx::query_as(
            "SELECT * FROM federation_workspace_transfers WHERE transfer_id = ? AND side = ?",
        )
        .bind(transfer_id)
        .bind(side)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(cur) = existing else {
            return Err(TaskFlowError::NotFound(format!(
                "federation workspace transfer '{transfer_id}' not found on side '{side}'"
            )));
        };
        if cur.phase == "COMMITTED" {
            let ws_status: Option<(String,)> =
                sqlx::query_as("SELECT status FROM workspaces WHERE workspace_id = ?")
                    .bind(&cur.source_workspace_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            tx.commit().await.map_err(db_err)?;
            return Ok((
                cur.into_record(),
                ws_status.map(|(s,)| s).unwrap_or_else(|| "PAUSED".into()),
            ));
        }
        if matches!(cur.phase.as_str(), "ROLLED_BACK" | "FAILED") {
            return Err(TaskFlowError::Conflict(format!(
                "cannot commit transfer '{transfer_id}' already in phase '{}'",
                cur.phase
            )));
        }

        let effective_sha = bundle_sha256
            .map(str::to_string)
            .or_else(|| cur.bundle_sha256.clone());
        let effective_target = target_workspace_id
            .map(str::to_string)
            .or_else(|| cur.target_workspace_id.clone());

        let final_ws_status = if cur.export_mode == "MIGRATE" {
            let meta = MigratedOutMeta {
                mode: WorkspaceExportMode::Migrate,
                migrated_at: now.clone(),
                target_cluster_label: target_cluster_label
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
                target_workspace_id: effective_target.clone(),
                bundle_digest_sha256: effective_sha.clone(),
                transfer_channel: transfer_channel.to_string(),
            };
            let meta_json = serde_json::to_string(&meta).map_err(|e| {
                TaskFlowError::Internal(format!("serialize migrated_out_meta: {e}"))
            })?;
            let clear_flag: i64 = if clear_node_binding { 1 } else { 0 };
            let updated = sqlx::query(
                r#"
                UPDATE workspaces
                SET status = 'PAUSED',
                    assigned_node_id = CASE WHEN ? != 0 THEN NULL ELSE assigned_node_id END,
                    instance_token = CASE WHEN ? != 0 THEN NULL ELSE instance_token END,
                    migrated_out_meta_json = ?,
                    version = version + 1,
                    updated_at = ?
                WHERE workspace_id = ? AND status = 'MIGRATING'
                "#,
            )
            .bind(clear_flag)
            .bind(clear_flag)
            .bind(&meta_json)
            .bind(&now)
            .bind(&cur.source_workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if updated.rows_affected() != 1 {
                return Err(TaskFlowError::Conflict(format!(
                    "source workspace '{}' is no longer in MIGRATING state for commit",
                    cur.source_workspace_id
                )));
            }
            "PAUSED".to_string()
        } else {
            let ws_status: Option<(String,)> =
                sqlx::query_as("SELECT status FROM workspaces WHERE workspace_id = ?")
                    .bind(&cur.source_workspace_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            ws_status.map(|(s,)| s).unwrap_or_else(|| "UNBOUND".into())
        };

        sqlx::query(
            r#"
            UPDATE federation_workspace_transfers
            SET phase = 'COMMITTED',
                target_workspace_id = COALESCE(?, target_workspace_id),
                bundle_sha256 = COALESCE(?, bundle_sha256),
                last_error = NULL,
                updated_at = ?
            WHERE transfer_id = ? AND side = ?
            "#,
        )
        .bind(&effective_target)
        .bind(&effective_sha)
        .bind(&now)
        .bind(transfer_id)
        .bind(side)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let row: FedWorkspaceTransferRow = sqlx::query_as(
            "SELECT * FROM federation_workspace_transfers WHERE transfer_id = ? AND side = ?",
        )
        .bind(transfer_id)
        .bind(side)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok((row.into_record(), final_ws_status))
    }

    /// Rolls back a source-side transfer: restores `MIGRATING` workspace back to
    /// `prev_workspace_status` WITHOUT writing `migrated_out_meta_json`.
    pub async fn rollback_federation_workspace_transfer_source(
        &self,
        transfer_id: &str,
        side: &str,
        reason: &str,
    ) -> TaskFlowResult<(FederationWorkspaceTransferRecord, String)> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let existing: Option<FedWorkspaceTransferRow> = sqlx::query_as(
            "SELECT * FROM federation_workspace_transfers WHERE transfer_id = ? AND side = ?",
        )
        .bind(transfer_id)
        .bind(side)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(cur) = existing else {
            return Err(TaskFlowError::NotFound(format!(
                "federation workspace transfer '{transfer_id}' not found on side '{side}'"
            )));
        };
        if cur.phase == "COMMITTED" {
            return Err(TaskFlowError::Conflict(format!(
                "cannot roll back transfer '{transfer_id}' that is already COMMITTED"
            )));
        }
        if cur.phase == "ROLLED_BACK" {
            let ws_status: Option<(String,)> =
                sqlx::query_as("SELECT status FROM workspaces WHERE workspace_id = ?")
                    .bind(&cur.source_workspace_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            tx.commit().await.map_err(db_err)?;
            return Ok((
                cur.into_record(),
                ws_status.map(|(s,)| s).unwrap_or_else(|| "UNBOUND".into()),
            ));
        }

        if cur.export_mode == "MIGRATE"
            && let Some(ref prev_status) = cur.prev_workspace_status
        {
            let restore = if prev_status == "MIGRATING" {
                "PAUSED"
            } else {
                prev_status.as_str()
            };
            sqlx::query(
                r#"
                UPDATE workspaces
                SET status = ?, version = version + 1, updated_at = ?
                WHERE workspace_id = ? AND status = 'MIGRATING'
                "#,
            )
            .bind(restore)
            .bind(&now)
            .bind(&cur.source_workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        sqlx::query(
            r#"
            UPDATE federation_workspace_transfers
            SET phase = 'ROLLED_BACK', last_error = ?, updated_at = ?
            WHERE transfer_id = ? AND side = ?
            "#,
        )
        .bind(reason)
        .bind(&now)
        .bind(transfer_id)
        .bind(side)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let ws_status: Option<(String,)> =
            sqlx::query_as("SELECT status FROM workspaces WHERE workspace_id = ?")
                .bind(&cur.source_workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let row: FedWorkspaceTransferRow = sqlx::query_as(
            "SELECT * FROM federation_workspace_transfers WHERE transfer_id = ? AND side = ?",
        )
        .bind(transfer_id)
        .bind(side)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok((
            row.into_record(),
            ws_status.map(|(s,)| s).unwrap_or_else(|| "UNBOUND".into()),
        ))
    }

    /// Expires stale `FROZEN | STREAMING | APPLIED_PENDING_ACK` workspace transfers:
    /// restores any `MIGRATING` source workspace back to `prev_workspace_status` without setting
    /// `migrated_out_meta_json` and marks transfer `ROLLED_BACK`.
    pub async fn sweep_expired_federation_workspace_transfers(
        &self,
    ) -> TaskFlowResult<Vec<(String, Option<String>)>> {
        let now_dt = Utc::now();
        let now = now_dt.to_rfc3339();
        let mut tx = self.begin_write().await?;
        let active_rows: Vec<FedWorkspaceTransferRow> = sqlx::query_as(
            r#"
            SELECT * FROM federation_workspace_transfers
            WHERE phase IN ('FROZEN', 'STREAMING', 'APPLIED_PENDING_ACK')
            "#,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let mut rolled_back_items = Vec::new();
        for row in active_rows {
            // Hub ABSORB APPLIED_PENDING_ACK already imported the workspace locally; do NOT
            // falsely rewrite it to ROLLED_BACK (operator reconciles ACK delivery separately).
            if row.side == "HUB" && row.direction == "ABSORB" && row.phase == "APPLIED_PENDING_ACK"
            {
                continue;
            }
            let expired = DateTime::parse_from_rfc3339(&row.expires_at)
                .map(|dt| dt.with_timezone(&Utc) <= now_dt)
                .unwrap_or(true);
            if !expired {
                continue;
            }
            if row.export_mode == "MIGRATE"
                && let Some(ref prev_status) = row.prev_workspace_status
            {
                let restore = if prev_status == "MIGRATING" {
                    "PAUSED"
                } else {
                    prev_status.as_str()
                };
                sqlx::query(
                    r#"
                    UPDATE workspaces
                    SET status = ?, version = version + 1, updated_at = ?
                    WHERE workspace_id = ? AND status = 'MIGRATING'
                    "#,
                )
                .bind(restore)
                .bind(&now)
                .bind(&row.source_workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            sqlx::query(
                r#"
                UPDATE federation_workspace_transfers
                SET phase = 'ROLLED_BACK',
                    staging_id = NULL,
                    last_error = COALESCE(last_error, 'transfer expired before commit ack'),
                    updated_at = ?
                WHERE transfer_id = ?
                "#,
            )
            .bind(&now)
            .bind(&row.transfer_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            rolled_back_items.push((row.transfer_id, row.staging_id));
        }
        tx.commit().await.map_err(db_err)?;
        Ok(rolled_back_items)
    }

    pub async fn get_federation_workspace_transfer(
        &self,
        side: &str,
        transfer_id: &str,
    ) -> TaskFlowResult<Option<FederationWorkspaceTransferRecord>> {
        let mut tx = self.begin_read().await?;
        let row: Option<FedWorkspaceTransferRow> = sqlx::query_as(
            "SELECT * FROM federation_workspace_transfers WHERE side = ? AND transfer_id = ?",
        )
        .bind(side)
        .bind(transfer_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(row.map(FedWorkspaceTransferRow::into_record))
    }

    pub async fn list_federation_workspace_transfers(
        &self,
        side: &str,
        q: &FederationWorkspaceTransfersQuery,
    ) -> TaskFlowResult<Vec<FederationWorkspaceTransferRecord>> {
        let limit = q.limit.unwrap_or(50).clamp(1, 200) as i64;
        let dir_filter = q.direction.map(|d| d.as_str());
        let phase_filter = q.phase.map(|p| p.as_str());
        let mut tx = self.begin_read().await?;
        let rows: Vec<FedWorkspaceTransferRow> = sqlx::query_as(
            r#"
            SELECT * FROM federation_workspace_transfers
            WHERE side = ?
              AND (? IS NULL OR direction = ?)
              AND (? IS NULL OR phase = ?)
            ORDER BY created_at DESC
            LIMIT ?
            "#,
        )
        .bind(side)
        .bind(dir_filter)
        .bind(dir_filter)
        .bind(phase_filter)
        .bind(phase_filter)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(FedWorkspaceTransferRow::into_record)
            .collect())
    }
}
