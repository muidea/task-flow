//! v2.14 Rev.2 Phase 2 — Federation Hub-Initiated On-Demand Channel & 4 Asset Families.
//!
//! Strictly enforces `HUB_INITIATED_ONDEMAND` (Hub always initiates; Member never dials Hub),
//! ephemeral `X25519 + HKDF-SHA256 + CHACHA20_POLY1305` credential envelopes zeroized on
//! close/expiry/revoke, `HUB_MANAGED` read-only protection with emergency Detach,
//! `PENDING_PUSH` dirty tracking without background dialing, `COPY_TO_HUB` default absorb,
//! SSRF/no-redirect outbound HTTP hardening, and CIDR IP allowlisting.

use crate::control_http::{AppHttpError, HttpState, check_admin_auth};
use crate::portability::{PortabilityCoordinator, TempPathGuard};
use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, FromRequestParts, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header, request::Parts};
use axum::response::Response;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::StreamExt;
use modorch::ServiceHandle;
use serde_json::json;
use std::collections::{BTreeSet, HashMap};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use taskflow_proto::{
    CreateFederationMemberRequest, CreateFederationMemberTokenRequest,
    CreateFederationMemberTokenResponse, CredentialSecretPayload, FEDERATION_APPLY_OPTIONS_HEADER,
    FEDERATION_BUNDLE_SHA256_HEADER, FEDERATION_CHANNEL_AUTH_HEADER,
    FEDERATION_DEFAULT_WS_TRANSFER_TIMEOUT_SECS, FEDERATION_MAX_CHANNEL_IDLE_SECS,
    FEDERATION_MAX_WS_TRANSFER_TIMEOUT_SECS, FEDERATION_MIN_CHANNEL_IDLE_SECS,
    FEDERATION_MIN_WS_TRANSFER_TIMEOUT_SECS, FEDERATION_TRANSFER_ID_HEADER,
    FederationAbsorbExecuteRequest, FederationAbsorbMode, FederationAbsorbPreviewRequest,
    FederationAssetKind, FederationAssetLink, FederationAssetLinksQuery,
    FederationAssetPreviewItem, FederationAssetPreviewResponse, FederationAssetSelection,
    FederationAssetSyncStatus, FederationAssetTransferItemResult, FederationAssetTransferResponse,
    FederationAssetsExportWireRequest, FederationAssetsExportWireResponse,
    FederationAssetsReceiveWireRequest, FederationAssetsReceiveWireResponse, FederationAuditsQuery,
    FederationChannelOpenWireRequest, FederationChannelOpenWireResponse, FederationConflictAction,
    FederationDetachAssetResponse, FederationDistributeExecuteRequest,
    FederationDistributePreviewRequest, FederationEncryptedCredentialEnvelope,
    FederationHubChannelOpenRequest, FederationHubChannelStatusResponse, FederationLocalConfig,
    FederationMemberCatalogSnapshot, FederationMemberSummary, FederationMemberTokenSummary,
    FederationOperationAudit, FederationOwnershipMode, FederationPromoteLinkEntry,
    FederationPromoteLinksWireRequest, FederationPromoteLinksWireResponse, FederationRole,
    FederationTokenScope, FederationWorkspaceAbsorbExecuteRequest,
    FederationWorkspaceDependencyGap, FederationWorkspaceDistributeExecuteRequest,
    FederationWorkspaceExportWireRequest, FederationWorkspacePreflightWireRequest,
    FederationWorkspaceReceiveOptions, FederationWorkspaceReceiveWireResponse,
    FederationWorkspaceTransferAckDecision, FederationWorkspaceTransferAckWireRequest,
    FederationWorkspaceTransferAckWireResponse, FederationWorkspaceTransferDirection,
    FederationWorkspaceTransferExecuteResponse, FederationWorkspaceTransferPhase,
    FederationWorkspaceTransferPreflightRequest, FederationWorkspaceTransferPreflightResponse,
    FederationWorkspaceTransferRecord, FederationWorkspaceTransfersQuery,
    PatchFederationMemberRequest, PortabilityDepAction, PortabilityDependencyItem,
    PortabilityDependencyKind, TaskFlowError, TaskFlowResult, UpdateFederationConfigRequest,
    WorkspaceExportMode, WorkspaceExportPreflightRequest, WorkspaceExportPreflightResponse,
    WorkspaceImportApplyRequest, WorkspaceImportDependencyMapping, WorkspaceImportIdStrategy,
    is_builtin_governance_profile_id,
};
use taskflow_storage::{
    FederationEphemeralKeyPair, FederationSessionKey, TaskFlowRepo,
    federation_repo::{
        CreateWorkspaceTransferInput, FederationReceivedAssetsInput, FreezeWorkspaceTransferInput,
        LoadedCredentialForTransfer, UpdateWorkspaceTransferProgress,
    },
};
use tokio::io::AsyncReadExt;
use tokio::sync::RwLock;
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

const CHANNEL_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const WORKSPACE_TRANSFER_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct MemberEndpointPolicy {
    pub allow_insecure_http: bool,
    pub allow_insecure_loopback: bool,
}

impl MemberEndpointPolicy {
    fn from_member(m: &FederationMemberSummary) -> Self {
        Self {
            allow_insecure_http: m.allow_insecure_http,
            allow_insecure_loopback: m.allow_insecure_loopback,
        }
    }
}

struct HubChannelCreds {
    endpoint_url: String,
    endpoint_policy: MemberEndpointPolicy,
    channel_session_id: String,
    hub_cluster_id: String,
    member_cluster_id: String,
    auth_header: String,
    #[allow(dead_code)]
    scope: FederationTokenScope,
}

async fn notify_remote_channel_close_best_effort(
    endpoint_url: &str,
    endpoint_policy: MemberEndpointPolicy,
    sid: &str,
    auth_header: &str,
) {
    if let Ok(client) =
        FederationCoordinator::resolve_and_build_outbound_client(endpoint_url, endpoint_policy)
            .await
    {
        let url = format!(
            "{}/api/v1/federation/member/channel/{sid}/channel/close",
            endpoint_url.trim_end_matches('/')
        );
        let _ = client
            .post(&url)
            .header(FEDERATION_CHANNEL_AUTH_HEADER, auth_header)
            .send()
            .await;
    }
}

struct ActiveFederationChannel {
    channel_session_id: String,
    peer_cluster_id: String,
    token_id: Option<String>,
    scope: FederationTokenScope,
    idle_timeout_secs: u64,
    last_activity_at: DateTime<Utc>,
    session_key: FederationSessionKey,
}

impl ActiveFederationChannel {
    fn is_expired(&self, now: DateTime<Utc>) -> bool {
        self.last_activity_at + ChronoDuration::seconds(self.idle_timeout_secs as i64) <= now
    }

    fn expires_at(&self) -> String {
        (self.last_activity_at + ChronoDuration::seconds(self.idle_timeout_secs as i64))
            .to_rfc3339()
    }
}

#[derive(Clone)]
pub(crate) struct FederationCoordinator {
    pub(crate) repo_handle: ServiceHandle<TaskFlowRepo>,
    /// Hub-side active channels keyed by `member_id`.
    hub_channels: Arc<RwLock<HashMap<String, ActiveFederationChannel>>>,
    /// Member-side active channels keyed by `channel_session_id`.
    member_channels: Arc<RwLock<HashMap<String, ActiveFederationChannel>>>,
}

fn ensure_member_receiver_ready(cfg: &FederationLocalConfig, for_open: bool) -> TaskFlowResult<()> {
    if cfg.role != FederationRole::Member {
        return Err(TaskFlowError::Forbidden(format!(
            "target cluster role is {} (must be MEMBER with member_enabled=true to accept federation channels)",
            cfg.role.as_str()
        )));
    }
    if !cfg.member_enabled {
        let msg = if for_open {
            "member federation receiver is not enabled on this cluster (role=MEMBER, member_enabled=false; enable the passive receiver toggle on the member cluster)"
        } else {
            "member federation receiver is disabled on this cluster (role=MEMBER, member_enabled=false)"
        };
        return Err(TaskFlowError::Forbidden(msg.into()));
    }
    Ok(())
}

impl FederationCoordinator {
    pub(crate) fn new(repo_handle: ServiceHandle<TaskFlowRepo>) -> Self {
        Self {
            repo_handle,
            hub_channels: Arc::new(RwLock::new(HashMap::new())),
            member_channels: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub(crate) async fn sweep_expired_workspace_transfers_once(
        &self,
        portability: &PortabilityCoordinator,
    ) -> usize {
        let Ok(lease) = self.repo_handle.acquire() else {
            return 0;
        };
        match lease.sweep_expired_federation_workspace_transfers().await {
            Ok(items) => {
                if !items.is_empty() {
                    let ids: Vec<&str> = items.iter().map(|(id, _)| id.as_str()).collect();
                    tracing::warn!(
                        count = items.len(),
                        transfer_ids = ?ids,
                        "swept and rolled back expired federation workspace transfers"
                    );
                }
                for (tid, staging_opt) in &items {
                    if let Some(staging_id) = staging_opt
                        && let Err(err) = portability.cancel_import_staging(staging_id).await
                    {
                        tracing::warn!(
                            transfer_id = %tid,
                            staging_id = %staging_id,
                            error = %err,
                            "failed cleaning expired federation import staging"
                        );
                    }
                }
                items.len()
            }
            Err(err) => {
                tracing::warn!(error = %err, "failed sweeping expired federation workspace transfers");
                0
            }
        }
    }

    fn short_id(prefix: &str) -> String {
        let raw = Uuid::new_v4().simple().to_string();
        format!("{prefix}-{}", raw[..12].to_ascii_uppercase())
    }

    fn build_envelope_aad(
        channel_session_id: &str,
        transfer_id: &str,
        src_cluster_id: &str,
        dst_cluster_id: &str,
        credential_id: &str,
        revision: i64,
    ) -> String {
        format!(
            "{channel_session_id}|{transfer_id}|{src_cluster_id}|{dst_cluster_id}|{credential_id}|{revision}"
        )
    }

    async fn resolve_and_build_outbound_client(
        endpoint_url: &str,
        endpoint_policy: MemberEndpointPolicy,
    ) -> TaskFlowResult<reqwest::Client> {
        Self::resolve_and_build_outbound_client_with_timeout(
            endpoint_url,
            endpoint_policy,
            CHANNEL_REQUEST_TIMEOUT,
        )
        .await
    }

    async fn resolve_and_build_outbound_client_with_timeout(
        endpoint_url: &str,
        endpoint_policy: MemberEndpointPolicy,
        timeout: Duration,
    ) -> TaskFlowResult<reqwest::Client> {
        let validated = validate_member_endpoint_url(endpoint_url, endpoint_policy)?;
        let parsed = reqwest::Url::parse(&validated).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid federation endpoint URL: {e}"))
        })?;
        let host = parsed.host_str().unwrap_or("").trim();
        let clean_host = host.trim_start_matches('[').trim_end_matches(']');
        let port = parsed.port_or_known_default().ok_or_else(|| {
            TaskFlowError::InvalidRequest("member endpoint_url missing valid port".into())
        })?;
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout);
        if let Ok(literal_ip) = clean_host.parse::<IpAddr>() {
            if is_forbidden_metadata_or_unspecified_ip(literal_ip) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "member endpoint_url host '{host}' is blocked (link-local/metadata/unspecified/broadcast)"
                )));
            }
            if is_loopback_ip(literal_ip) {
                if !endpoint_policy.allow_insecure_loopback {
                    return Err(TaskFlowError::InvalidRequest(
                        "loopback member endpoint_url requires explicit allow_insecure_loopback=true"
                            .into(),
                    ));
                }
                builder = builder.no_proxy();
            }
        } else {
            let resolved: Vec<SocketAddr> = tokio::net::lookup_host((clean_host, port))
                .await
                .map_err(|e| {
                    TaskFlowError::Conflict(format!(
                        "failed resolving federation member host '{clean_host}': {e}"
                    ))
                })?
                .collect();
            if resolved.is_empty() {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "federation member host '{clean_host}' resolved to no addresses"
                )));
            }
            let mut has_loopback = false;
            for addr in &resolved {
                let ip = addr.ip();
                if is_forbidden_metadata_or_unspecified_ip(ip) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "federation member host '{clean_host}' resolved to blocked address '{ip}'"
                    )));
                }
                if is_loopback_ip(ip) {
                    if !endpoint_policy.allow_insecure_loopback {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "federation member host '{clean_host}' resolved to loopback '{ip}' without allow_insecure_loopback=true"
                        )));
                    }
                    has_loopback = true;
                }
            }
            if has_loopback {
                builder = builder.no_proxy();
            }
            // Pin all pre-validated DNS answers to eliminate DNS rebinding between check and connect.
            builder = builder.resolve_to_addrs(clean_host, &resolved);
        }
        builder.build().map_err(|e| {
            TaskFlowError::Internal(format!("failed building federation HTTP client: {e}"))
        })
    }

    async fn enrich_member_summary(
        &self,
        mut summary: FederationMemberSummary,
    ) -> FederationMemberSummary {
        let now = Utc::now();
        let mut map = self.hub_channels.write().await;
        if let Some(ch) = map.get(&summary.member_id) {
            if ch.is_expired(now) {
                let expired = map.remove(&summary.member_id);
                drop(map);
                if let Some(exp) = expired {
                    if let Ok(lease) = self.repo_handle.acquire() {
                        let _ = lease
                            .close_federation_channel_session(&exp.channel_session_id, "EXPIRED")
                            .await;
                    }
                    drop(exp);
                }
                summary.channel_open = false;
                summary.active_channel_session_id = None;
                summary.channel_expires_at = None;
                summary.channel_scope = None;
            } else {
                summary.channel_open = true;
                summary.active_channel_session_id = Some(ch.channel_session_id.clone());
                summary.channel_expires_at = Some(ch.expires_at());
                summary.channel_scope = Some(ch.scope);
            }
        } else {
            summary.channel_open = false;
            summary.active_channel_session_id = None;
            summary.channel_expires_at = None;
            summary.channel_scope = None;
        }
        summary
    }

    pub(crate) async fn sweep_expired_channels_once(&self) -> usize {
        let now = Utc::now();
        let mut evicted_sids = BTreeSet::new();

        {
            let mut hub = self.hub_channels.write().await;
            let keys: Vec<String> = hub
                .iter()
                .filter(|(_, ch)| ch.is_expired(now))
                .map(|(k, _)| k.clone())
                .collect();
            for k in keys {
                if let Some(ch) = hub.remove(&k) {
                    evicted_sids.insert(ch.channel_session_id.clone());
                    // `ch.session_key` is zeroized immediately on drop
                }
            }
        }
        {
            let mut mem = self.member_channels.write().await;
            let keys: Vec<String> = mem
                .iter()
                .filter(|(_, ch)| ch.is_expired(now))
                .map(|(k, _)| k.clone())
                .collect();
            for k in keys {
                if let Some(ch) = mem.remove(&k) {
                    evicted_sids.insert(ch.channel_session_id.clone());
                }
            }
        }

        if let Ok(lease) = self.repo_handle.acquire() {
            for sid in &evicted_sids {
                if let Err(err) = lease.close_federation_channel_session(sid, "EXPIRED").await {
                    tracing::debug!(channel_session_id = %sid, error = %err, "failed expiring federation channel session");
                }
            }
            if let Ok(db_expired) = lease.expire_stale_federation_channel_sessions().await {
                if !db_expired.is_empty() {
                    let mut hub = self.hub_channels.write().await;
                    hub.retain(|_, ch| !db_expired.contains(&ch.channel_session_id));
                    drop(hub);
                    let mut mem = self.member_channels.write().await;
                    for sid in &db_expired {
                        mem.remove(sid);
                    }
                    evicted_sids.extend(db_expired);
                }
            }
        }
        evicted_sids.len()
    }

    pub(crate) async fn evict_member_sessions_by_ids(&self, sids: &[String]) {
        if sids.is_empty() {
            return;
        }
        let mut mem = self.member_channels.write().await;
        for sid in sids {
            // Drop immediately zeroizes `FederationSessionKey`
            mem.remove(sid);
        }
    }

    pub(crate) async fn evict_all_member_channels(&self) {
        let mut mem = self.member_channels.write().await;
        let sids: Vec<String> = mem.keys().cloned().collect();
        mem.clear();
        drop(mem);
        if !sids.is_empty()
            && let Ok(lease) = self.repo_handle.acquire()
        {
            for sid in sids {
                let _ = lease.close_federation_channel_session(&sid, "CLOSED").await;
            }
        }
    }

    async fn read_hub_channel_credentials(
        &self,
        member_id: &str,
        required_scope_check: impl FnOnce(FederationTokenScope) -> bool,
        required_scope_label: &str,
    ) -> TaskFlowResult<HubChannelCreds> {
        let (endpoint_url, endpoint_policy, hub_cfg) = {
            let lease = self
                .repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let cfg = lease.get_or_init_federation_config().await?;
            let m = lease.get_federation_member(member_id).await?;
            let policy = MemberEndpointPolicy::from_member(&m);
            (m.endpoint_url, policy, cfg)
        };
        if hub_cfg.role != FederationRole::Hub {
            return Err(TaskFlowError::Conflict(
                "local cluster role must be HUB to use federation hub operations".into(),
            ));
        }
        validate_member_endpoint_url(&endpoint_url, endpoint_policy)?;

        let now = Utc::now();
        let (sid, member_cluster_id, scope, auth_header) = {
            let mut map = self.hub_channels.write().await;
            let Some(ch) = map.get_mut(member_id) else {
                return Err(TaskFlowError::Conflict(
                    "federation channel is not open for this member; open channel first".into(),
                ));
            };
            if ch.is_expired(now) {
                let expired = map.remove(member_id);
                drop(map);
                if let Some(exp) = expired
                    && let Ok(lease) = self.repo_handle.acquire()
                {
                    let _ = lease
                        .close_federation_channel_session(&exp.channel_session_id, "EXPIRED")
                        .await;
                }
                return Err(TaskFlowError::Conflict(
                    "federation channel expired due to idle timeout; reopen channel first".into(),
                ));
            }
            if !required_scope_check(ch.scope) {
                return Err(TaskFlowError::Forbidden(format!(
                    "federation channel scope '{}' does not permit {}",
                    ch.scope.as_str(),
                    required_scope_label
                )));
            }
            ch.last_activity_at = now;
            (
                ch.channel_session_id.clone(),
                ch.peer_cluster_id.clone(),
                ch.scope,
                ch.session_key.auth_token_b64(),
            )
        };
        if let Ok(lease) = self.repo_handle.acquire() {
            let _ = lease.touch_federation_channel_session(&sid).await;
        }
        Ok(HubChannelCreds {
            endpoint_url,
            endpoint_policy,
            channel_session_id: sid,
            hub_cluster_id: hub_cfg.cluster_id,
            member_cluster_id,
            auth_header: auth_header.to_string(),
            scope,
        })
    }

    async fn seal_credentials_for_hub(
        &self,
        member_id: &str,
        sid: &str,
        transfer_id: &str,
        hub_cluster_id: &str,
        member_cluster_id: &str,
        creds: Vec<LoadedCredentialForTransfer>,
    ) -> TaskFlowResult<Vec<FederationEncryptedCredentialEnvelope>> {
        let map = self.hub_channels.read().await;
        let ch = map.get(member_id).ok_or_else(|| {
            TaskFlowError::Conflict("federation channel closed during transfer".into())
        })?;
        if ch.channel_session_id != sid {
            return Err(TaskFlowError::Conflict(
                "federation channel session changed during transfer".into(),
            ));
        }
        let mut out = Vec::with_capacity(creds.len());
        for c in creds {
            let aad = Self::build_envelope_aad(
                sid,
                transfer_id,
                hub_cluster_id,
                member_cluster_id,
                &c.source_credential_id,
                c.revision,
            );
            let (nonce_b64, ciphertext_b64) = ch.session_key.seal_json(&aad, &c.payload)?;
            out.push(FederationEncryptedCredentialEnvelope {
                source_credential_id: c.source_credential_id,
                name: c.name,
                kind: c.kind,
                owner_group: c.owner_group,
                tags: c.tags,
                description: c.description,
                masked_preview: c.masked_preview,
                header_name: c.header_name,
                scheme: c.scheme,
                revision: c.revision,
                nonce_b64,
                ciphertext_b64,
            });
        }
        Ok(out)
    }

    async fn open_credentials_on_hub(
        &self,
        member_id: &str,
        sid: &str,
        transfer_id: &str,
        member_cluster_id: &str,
        hub_cluster_id: &str,
        envelopes: Vec<FederationEncryptedCredentialEnvelope>,
    ) -> TaskFlowResult<Vec<LoadedCredentialForTransfer>> {
        let map = self.hub_channels.read().await;
        let ch = map.get(member_id).ok_or_else(|| {
            TaskFlowError::Conflict("federation channel closed during absorb".into())
        })?;
        if ch.channel_session_id != sid {
            return Err(TaskFlowError::Conflict(
                "federation channel session changed during absorb".into(),
            ));
        }
        let mut out = Vec::with_capacity(envelopes.len());
        for env in envelopes {
            let aad = Self::build_envelope_aad(
                sid,
                transfer_id,
                member_cluster_id,
                hub_cluster_id,
                &env.source_credential_id,
                env.revision,
            );
            let payload: CredentialSecretPayload =
                ch.session_key
                    .open_json(&aad, &env.nonce_b64, &env.ciphertext_b64)?;
            out.push(LoadedCredentialForTransfer {
                source_credential_id: env.source_credential_id,
                name: env.name,
                kind: env.kind,
                owner_group: env.owner_group,
                tags: env.tags,
                description: env.description,
                masked_preview: env.masked_preview,
                header_name: env.header_name,
                scheme: env.scheme,
                revision: env.revision,
                payload,
            });
        }
        Ok(out)
    }

    async fn seal_credentials_on_member(
        &self,
        sid: &str,
        transfer_id: &str,
        member_cluster_id: &str,
        hub_cluster_id: &str,
        creds: Vec<LoadedCredentialForTransfer>,
    ) -> TaskFlowResult<Vec<FederationEncryptedCredentialEnvelope>> {
        let map = self.member_channels.read().await;
        let ch = map.get(sid).ok_or_else(|| {
            TaskFlowError::Unauthorized("federation channel session not found or closed".into())
        })?;
        let mut out = Vec::with_capacity(creds.len());
        for c in creds {
            let aad = Self::build_envelope_aad(
                sid,
                transfer_id,
                member_cluster_id,
                hub_cluster_id,
                &c.source_credential_id,
                c.revision,
            );
            let (nonce_b64, ciphertext_b64) = ch.session_key.seal_json(&aad, &c.payload)?;
            out.push(FederationEncryptedCredentialEnvelope {
                source_credential_id: c.source_credential_id,
                name: c.name,
                kind: c.kind,
                owner_group: c.owner_group,
                tags: c.tags,
                description: c.description,
                masked_preview: c.masked_preview,
                header_name: c.header_name,
                scheme: c.scheme,
                revision: c.revision,
                nonce_b64,
                ciphertext_b64,
            });
        }
        Ok(out)
    }

    async fn open_credentials_on_member(
        &self,
        sid: &str,
        transfer_id: &str,
        hub_cluster_id: &str,
        member_cluster_id: &str,
        envelopes: Vec<FederationEncryptedCredentialEnvelope>,
    ) -> TaskFlowResult<Vec<LoadedCredentialForTransfer>> {
        let map = self.member_channels.read().await;
        let ch = map.get(sid).ok_or_else(|| {
            TaskFlowError::Unauthorized("federation channel session not found or closed".into())
        })?;
        let mut out = Vec::with_capacity(envelopes.len());
        for env in envelopes {
            let aad = Self::build_envelope_aad(
                sid,
                transfer_id,
                hub_cluster_id,
                member_cluster_id,
                &env.source_credential_id,
                env.revision,
            );
            let payload: CredentialSecretPayload =
                ch.session_key
                    .open_json(&aad, &env.nonce_b64, &env.ciphertext_b64)?;
            out.push(LoadedCredentialForTransfer {
                source_credential_id: env.source_credential_id,
                name: env.name,
                kind: env.kind,
                owner_group: env.owner_group,
                tags: env.tags,
                description: env.description,
                masked_preview: env.masked_preview,
                header_name: env.header_name,
                scheme: env.scheme,
                revision: env.revision,
                payload,
            });
        }
        Ok(out)
    }

    async fn verify_member_channel_request(
        &self,
        sid: &str,
        headers: &HeaderMap,
        peer_ip: Option<IpAddr>,
        required_scope_check: impl FnOnce(FederationTokenScope) -> bool,
        required_scope_label: &str,
    ) -> TaskFlowResult<(String, String, FederationTokenScope)> {
        let cfg = {
            let lease = self
                .repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            lease.get_or_init_federation_config().await?
        };
        if let Err(err) = ensure_member_receiver_ready(&cfg, false) {
            self.evict_all_member_channels().await;
            return Err(err);
        }
        let provided_auth = headers
            .get(FEDERATION_CHANNEL_AUTH_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .trim()
            .to_string();
        if provided_auth.is_empty() {
            return Err(TaskFlowError::Unauthorized(
                "missing federation channel auth header".into(),
            ));
        }
        let now = Utc::now();
        let (hub_cluster_id, token_id, scope) = {
            let mut map = self.member_channels.write().await;
            let Some(ch) = map.get_mut(sid) else {
                return Err(TaskFlowError::Unauthorized(
                    "federation channel session not found or closed".into(),
                ));
            };
            if ch.is_expired(now) {
                let _ = map.remove(sid);
                drop(map);
                if let Ok(lease) = self.repo_handle.acquire() {
                    let _ = lease.close_federation_channel_session(sid, "EXPIRED").await;
                }
                return Err(TaskFlowError::Unauthorized(
                    "federation channel session expired due to idle timeout".into(),
                ));
            }
            if !ch.session_key.verify_auth_token_b64(&provided_auth) {
                return Err(TaskFlowError::Unauthorized(
                    "invalid federation channel authentication tag".into(),
                ));
            }
            ch.last_activity_at = now;
            (ch.peer_cluster_id.clone(), ch.token_id.clone(), ch.scope)
        };

        let Some(ref tid) = token_id else {
            return Err(TaskFlowError::Unauthorized(
                "channel session missing token binding".into(),
            ));
        };
        let active_tok = {
            let lease = self
                .repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            lease.get_active_member_token_by_id(tid).await?
        };
        let Some(tok) = active_tok else {
            self.evict_member_sessions_by_ids(&[sid.to_string()]).await;
            if let Ok(lease) = self.repo_handle.acquire() {
                let _ = lease.close_federation_channel_session(sid, "CLOSED").await;
            }
            return Err(TaskFlowError::Unauthorized(
                "federation peer token revoked or expired".into(),
            ));
        };
        if !tok.allowed_cidrs.is_empty() && !ip_allowed_by_cidrs(peer_ip, &tok.allowed_cidrs) {
            return Err(TaskFlowError::Forbidden(
                "source IP is not allowed by federation token CIDR whitelist".into(),
            ));
        }
        if !required_scope_check(scope) {
            return Err(TaskFlowError::Forbidden(format!(
                "token scope '{}' does not permit {}",
                scope.as_str(),
                required_scope_label
            )));
        }
        if let Ok(lease) = self.repo_handle.acquire() {
            let _ = lease.touch_federation_channel_session(sid).await;
        }
        Ok((cfg.cluster_id, hub_cluster_id, scope))
    }

    async fn fetch_live_catalog_internal(
        &self,
        endpoint_url: &str,
        endpoint_policy: MemberEndpointPolicy,
        sid: &str,
        auth_header: &str,
    ) -> TaskFlowResult<FederationMemberCatalogSnapshot> {
        let client = Self::resolve_and_build_outbound_client(endpoint_url, endpoint_policy).await?;
        let url = format!(
            "{}/api/v1/federation/member/channel/{sid}/catalog",
            endpoint_url.trim_end_matches('/')
        );
        let resp = client
            .get(&url)
            .header(FEDERATION_CHANNEL_AUTH_HEADER, auth_header)
            .send()
            .await
            .map_err(|e| {
                TaskFlowError::Conflict(format!("failed reaching member catalog endpoint: {e}"))
            })?;
        decode_json_response(resp, "member catalog").await
    }

    async fn build_preview_from_catalogs(
        &self,
        direction: &str,
        source_catalog: &FederationMemberCatalogSnapshot,
        target_catalog: Option<&FederationMemberCatalogSnapshot>,
        existing_links: &[FederationAssetLink],
        selections: &[FederationAssetSelection],
        include_referenced_credentials: bool,
    ) -> FederationAssetPreviewResponse {
        let mut items = Vec::new();
        let mut warnings = Vec::new();
        let mut seen_keys = BTreeSet::<(FederationAssetKind, String)>::new();
        let mut expanded_creds = Vec::<(String, Option<String>)>::new();

        for sel in selections {
            if sel.asset_kind == FederationAssetKind::SharedResource
                && include_referenced_credentials
                && let Some(r) = source_catalog
                    .shared_resources
                    .iter()
                    .find(|x| x.resource_id == sel.asset_id)
            {
                for cid in &r.referenced_credential_ids {
                    expanded_creds.push((cid.clone(), Some(r.resource_id.clone())));
                }
            }
        }

        let target_cred_ids: BTreeSet<&str> = target_catalog
            .map(|c| {
                c.credentials
                    .iter()
                    .map(|x| x.credential_id.as_str())
                    .collect()
            })
            .unwrap_or_default();

        let source_is_hub = direction == "DISTRIBUTE";
        let target_is_still_hub_managed = |kind: FederationAssetKind, target_id: &str| -> bool {
            let Some(tc) = target_catalog else {
                return true;
            };
            match kind {
                FederationAssetKind::Credential => tc.credentials.iter().any(|c| {
                    c.credential_id == target_id
                        && c.managed_ownership == Some(FederationOwnershipMode::HubManaged)
                }),
                FederationAssetKind::SharedResource => tc.shared_resources.iter().any(|r| {
                    r.resource_id == target_id
                        && r.managed_ownership == Some(FederationOwnershipMode::HubManaged)
                }),
                FederationAssetKind::GovernanceProfile => tc.governance_profiles.iter().any(|g| {
                    g.profile_id == target_id
                        && g.managed_ownership == Some(FederationOwnershipMode::HubManaged)
                }),
                FederationAssetKind::SharedKnowledgePack => {
                    tc.shared_knowledge_packs.iter().any(|p| {
                        p.pack_id == target_id
                            && p.managed_ownership == Some(FederationOwnershipMode::HubManaged)
                    })
                }
            }
        };
        let find_link = |kind: FederationAssetKind, src_id: &str| -> Option<&FederationAssetLink> {
            existing_links.iter().find(|l| {
                l.asset_kind == kind
                    && l.sync_status != FederationAssetSyncStatus::Detached
                    && l.ownership_mode != FederationOwnershipMode::DetachedCopy
                    && if source_is_hub {
                        l.hub_asset_id == src_id
                            && target_is_still_hub_managed(kind, &l.member_asset_id)
                    } else {
                        l.member_asset_id == src_id
                    }
            })
        };

        // Explicit credentials + accompanied credentials from selected resources
        let mut all_creds: Vec<(String, Option<String>)> = selections
            .iter()
            .filter(|s| s.asset_kind == FederationAssetKind::Credential)
            .map(|s| (s.asset_id.clone(), None))
            .collect();
        all_creds.extend(expanded_creds);

        for (cid, from_res) in all_creds {
            if !seen_keys.insert((FederationAssetKind::Credential, cid.clone())) {
                continue;
            }
            let Some(c) = source_catalog
                .credentials
                .iter()
                .find(|x| x.credential_id == cid)
            else {
                warnings.push(format!("Credential '{cid}' not found in source catalog"));
                continue;
            };
            let link = find_link(FederationAssetKind::Credential, &cid);
            let existing_target = link.map(|l| {
                if source_is_hub {
                    l.member_asset_id.clone()
                } else {
                    l.hub_asset_id.clone()
                }
            });
            let (conflict_reason, conflict_target_id, recommended_action) =
                if existing_target.is_some() {
                    (None, None, FederationConflictAction::Overwrite)
                } else if target_cred_ids.contains(cid.as_str()) {
                    (
                        Some(format!("Credential ID '{cid}' already exists on target")),
                        Some(cid.clone()),
                        FederationConflictAction::Skip,
                    )
                } else {
                    (None, None, FederationConflictAction::Overwrite)
                };
            items.push(FederationAssetPreviewItem {
                asset_kind: FederationAssetKind::Credential,
                source_asset_id: cid,
                source_label: c.name.clone(),
                source_key: Some(c.kind.as_str().to_string()),
                source_revision: c.revision,
                accompanied_from_resource_id: from_res,
                builtin_aligned: false,
                existing_link_id: link.map(|l| l.link_id.clone()),
                existing_target_id: existing_target,
                conflict_reason,
                conflict_target_id,
                recommended_action,
            });
        }

        // Shared resources
        for sel in selections
            .iter()
            .filter(|s| s.asset_kind == FederationAssetKind::SharedResource)
        {
            if !seen_keys.insert((FederationAssetKind::SharedResource, sel.asset_id.clone())) {
                continue;
            }
            let Some(r) = source_catalog
                .shared_resources
                .iter()
                .find(|x| x.resource_id == sel.asset_id)
            else {
                warnings.push(format!(
                    "SharedResource '{}' not found in source catalog",
                    sel.asset_id
                ));
                continue;
            };
            let link = find_link(FederationAssetKind::SharedResource, &r.resource_id);
            let existing_target = link.map(|l| {
                if source_is_hub {
                    l.member_asset_id.clone()
                } else {
                    l.hub_asset_id.clone()
                }
            });
            let collision = if existing_target.is_none() {
                target_catalog.and_then(|tc| {
                    tc.shared_resources.iter().find(|tr| {
                        tr.resource_id == r.resource_id
                            || tr.default_alias.eq_ignore_ascii_case(&r.default_alias)
                    })
                })
            } else {
                None
            };
            let (conflict_reason, conflict_target_id, recommended_action) =
                if existing_target.is_some() {
                    (None, None, FederationConflictAction::Overwrite)
                } else if let Some(col) = collision {
                    (
                        Some(format!(
                            "Conflicts with target resource '{}' (default_alias '{}')",
                            col.resource_id, col.default_alias
                        )),
                        Some(col.resource_id.clone()),
                        FederationConflictAction::Skip,
                    )
                } else {
                    (None, None, FederationConflictAction::Overwrite)
                };
            items.push(FederationAssetPreviewItem {
                asset_kind: FederationAssetKind::SharedResource,
                source_asset_id: r.resource_id.clone(),
                source_label: r.name.clone(),
                source_key: Some(r.default_alias.clone()),
                source_revision: r.revision,
                accompanied_from_resource_id: None,
                builtin_aligned: false,
                existing_link_id: link.map(|l| l.link_id.clone()),
                existing_target_id: existing_target,
                conflict_reason,
                conflict_target_id,
                recommended_action,
            });
        }

        // Governance profiles
        for sel in selections
            .iter()
            .filter(|s| s.asset_kind == FederationAssetKind::GovernanceProfile)
        {
            if !seen_keys.insert((FederationAssetKind::GovernanceProfile, sel.asset_id.clone())) {
                continue;
            }
            let Some(g) = source_catalog
                .governance_profiles
                .iter()
                .find(|x| x.profile_id == sel.asset_id)
            else {
                warnings.push(format!(
                    "GovernanceProfile '{}' not found in source catalog",
                    sel.asset_id
                ));
                continue;
            };
            if g.is_builtin || is_builtin_governance_profile_id(&g.profile_id) {
                items.push(FederationAssetPreviewItem {
                    asset_kind: FederationAssetKind::GovernanceProfile,
                    source_asset_id: g.profile_id.clone(),
                    source_label: g.name.clone(),
                    source_key: Some(g.slug.clone()),
                    source_revision: g.revision,
                    accompanied_from_resource_id: None,
                    builtin_aligned: true,
                    existing_link_id: None,
                    existing_target_id: Some(g.profile_id.clone()),
                    conflict_reason: None,
                    conflict_target_id: None,
                    recommended_action: FederationConflictAction::Skip,
                });
                continue;
            }
            let link = find_link(FederationAssetKind::GovernanceProfile, &g.profile_id);
            let existing_target = link.map(|l| {
                if source_is_hub {
                    l.member_asset_id.clone()
                } else {
                    l.hub_asset_id.clone()
                }
            });
            let collision = if existing_target.is_none() {
                target_catalog.and_then(|tc| {
                    tc.governance_profiles.iter().find(|tg| {
                        tg.profile_id == g.profile_id || tg.slug.eq_ignore_ascii_case(&g.slug)
                    })
                })
            } else {
                None
            };
            let (conflict_reason, conflict_target_id, recommended_action) =
                if existing_target.is_some() {
                    (None, None, FederationConflictAction::Overwrite)
                } else if let Some(col) = collision {
                    (
                        Some(format!(
                            "Conflicts with target governance profile '{}' (slug '{}')",
                            col.profile_id, col.slug
                        )),
                        Some(col.profile_id.clone()),
                        FederationConflictAction::Skip,
                    )
                } else {
                    (None, None, FederationConflictAction::Overwrite)
                };
            items.push(FederationAssetPreviewItem {
                asset_kind: FederationAssetKind::GovernanceProfile,
                source_asset_id: g.profile_id.clone(),
                source_label: g.name.clone(),
                source_key: Some(g.slug.clone()),
                source_revision: g.revision,
                accompanied_from_resource_id: None,
                builtin_aligned: false,
                existing_link_id: link.map(|l| l.link_id.clone()),
                existing_target_id: existing_target,
                conflict_reason,
                conflict_target_id,
                recommended_action,
            });
        }

        // Shared knowledge packs
        for sel in selections
            .iter()
            .filter(|s| s.asset_kind == FederationAssetKind::SharedKnowledgePack)
        {
            if !seen_keys.insert((
                FederationAssetKind::SharedKnowledgePack,
                sel.asset_id.clone(),
            )) {
                continue;
            }
            let Some(p) = source_catalog
                .shared_knowledge_packs
                .iter()
                .find(|x| x.pack_id == sel.asset_id)
            else {
                warnings.push(format!(
                    "SharedKnowledgePack '{}' not found in source catalog",
                    sel.asset_id
                ));
                continue;
            };
            let link = find_link(FederationAssetKind::SharedKnowledgePack, &p.pack_id);
            let existing_target = link.map(|l| {
                if source_is_hub {
                    l.member_asset_id.clone()
                } else {
                    l.hub_asset_id.clone()
                }
            });
            let collision = if existing_target.is_none() {
                target_catalog.and_then(|tc| {
                    tc.shared_knowledge_packs
                        .iter()
                        .find(|tp| tp.pack_id == p.pack_id || tp.slug.eq_ignore_ascii_case(&p.slug))
                })
            } else {
                None
            };
            let (conflict_reason, conflict_target_id, recommended_action) =
                if existing_target.is_some() {
                    (None, None, FederationConflictAction::Overwrite)
                } else if let Some(col) = collision {
                    (
                        Some(format!(
                            "Conflicts with target knowledge pack '{}' (slug '{}')",
                            col.pack_id, col.slug
                        )),
                        Some(col.pack_id.clone()),
                        FederationConflictAction::Skip,
                    )
                } else {
                    (None, None, FederationConflictAction::Overwrite)
                };
            items.push(FederationAssetPreviewItem {
                asset_kind: FederationAssetKind::SharedKnowledgePack,
                source_asset_id: p.pack_id.clone(),
                source_label: p.name.clone(),
                source_key: Some(p.slug.clone()),
                source_revision: p.revision,
                accompanied_from_resource_id: None,
                builtin_aligned: false,
                existing_link_id: link.map(|l| l.link_id.clone()),
                existing_target_id: existing_target,
                conflict_reason,
                conflict_target_id,
                recommended_action,
            });
        }

        if target_catalog.is_none() {
            warnings.push(
                "Target catalog snapshot unavailable; open channel to detect live conflicts before executing."
                    .into(),
            );
        }

        FederationAssetPreviewResponse {
            direction: direction.to_string(),
            items,
            warnings,
        }
    }
}

// -----------------------------------------------------------------------------
// URL / SSRF / CIDR Helpers
// -----------------------------------------------------------------------------

pub(crate) fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

pub(crate) fn is_loopback_host(host: &str) -> bool {
    let clean = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if clean == "localhost" || clean.ends_with(".localhost") {
        return true;
    }
    clean.parse::<IpAddr>().map(is_loopback_ip).unwrap_or(false)
}

fn is_forbidden_metadata_hostname(host: &str) -> bool {
    let clean = host.trim().trim_end_matches('.').to_ascii_lowercase();
    clean == "metadata.google.internal" || clean.ends_with(".metadata.google.internal")
}

fn is_forbidden_v4(v4: Ipv4Addr) -> bool {
    v4.is_link_local()
        || v4.is_unspecified()
        || v4.is_multicast()
        || v4.is_broadcast()
        || v4 == Ipv4Addr::new(100, 100, 100, 200)
}

fn is_forbidden_metadata_or_unspecified_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_v4(v4),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_forbidden_v4(mapped);
            }
            let seg0 = v6.segments()[0];
            let is_link_local = (seg0 & 0xffc0) == 0xfe80;
            v6.is_unspecified() || is_link_local || v6.is_multicast()
        }
    }
}

pub(crate) fn validate_member_endpoint_url(
    raw_url: &str,
    policy: MemberEndpointPolicy,
) -> TaskFlowResult<String> {
    let trimmed = raw_url.trim().trim_end_matches('/');
    let parsed = reqwest::Url::parse(trimmed).map_err(|e| {
        TaskFlowError::InvalidRequest(format!("invalid member endpoint_url '{trimmed}': {e}"))
    })?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(TaskFlowError::InvalidRequest(
            "member endpoint_url must not embed credentials".into(),
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(TaskFlowError::InvalidRequest(
            "member endpoint_url must not include query string or fragment".into(),
        ));
    }
    let host = parsed.host_str().unwrap_or("").trim();
    if host.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "member endpoint_url host is required".into(),
        ));
    }
    let clean_host = host.trim_start_matches('[').trim_end_matches(']');
    if is_forbidden_metadata_hostname(clean_host) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "member endpoint_url host '{host}' is blocked (metadata hostname)"
        )));
    }
    if let Ok(ip) = clean_host.parse::<IpAddr>()
        && is_forbidden_metadata_or_unspecified_ip(ip)
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "member endpoint_url host '{host}' is blocked (link-local/metadata/unspecified/broadcast)"
        )));
    }
    let loopback = is_loopback_host(host);
    match parsed.scheme() {
        "https" => {
            if loopback && !policy.allow_insecure_loopback {
                return Err(TaskFlowError::InvalidRequest(
                    "loopback member endpoint_url requires explicit allow_insecure_loopback=true"
                        .into(),
                ));
            }
        }
        "http" => {
            if loopback {
                if !policy.allow_insecure_loopback {
                    return Err(TaskFlowError::InvalidRequest(
                        "loopback member endpoint_url requires explicit allow_insecure_loopback=true"
                            .into(),
                    ));
                }
            } else if !policy.allow_insecure_http {
                return Err(TaskFlowError::InvalidRequest(
                    "member endpoint_url uses plain http://; set allow_insecure_http=true explicitly to allow unencrypted HTTP transport (https:// is recommended by default)"
                        .into(),
                ));
            }
        }
        other => {
            return Err(TaskFlowError::InvalidRequest(format!(
                "unsupported member endpoint_url scheme '{other}' (expected https or http)"
            )));
        }
    }
    Ok(trimmed.to_string())
}

fn normalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                IpAddr::V4(v4)
            } else {
                IpAddr::V6(v6)
            }
        }
        v4 => v4,
    }
}

fn parse_cidr(raw: &str) -> TaskFlowResult<(IpAddr, u8)> {
    let trimmed = raw.trim();
    if let Some((ip_part, prefix_part)) = trimmed.split_once('/') {
        let ip: IpAddr = ip_part.trim().parse().map_err(|_| {
            TaskFlowError::InvalidRequest(format!("invalid IP in CIDR '{trimmed}'"))
        })?;
        let prefix: u8 = prefix_part.trim().parse().map_err(|_| {
            TaskFlowError::InvalidRequest(format!("invalid prefix length in CIDR '{trimmed}'"))
        })?;
        match ip {
            IpAddr::V4(v4) => {
                if prefix > 32 {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "CIDR prefix length out of range in '{trimmed}'"
                    )));
                }
                Ok((IpAddr::V4(v4), prefix))
            }
            IpAddr::V6(v6) => {
                if prefix > 128 {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "CIDR prefix length out of range in '{trimmed}'"
                    )));
                }
                if let Some(v4) = v6.to_ipv4_mapped() {
                    if prefix >= 96 {
                        Ok((IpAddr::V4(v4), prefix - 96))
                    } else {
                        Ok((IpAddr::V6(v6), prefix))
                    }
                } else {
                    Ok((IpAddr::V6(v6), prefix))
                }
            }
        }
    } else {
        let ip: IpAddr = trimmed.parse().map_err(|_| {
            TaskFlowError::InvalidRequest(format!("invalid IP/CIDR entry '{trimmed}'"))
        })?;
        let norm = normalize_ip(ip);
        let prefix = match norm {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        Ok((norm, prefix))
    }
}

fn ip_matches_cidr(ip: IpAddr, net: IpAddr, prefix: u8) -> bool {
    match net {
        IpAddr::V4(b) => {
            let IpAddr::V4(a) = normalize_ip(ip) else {
                return false;
            };
            if prefix == 0 {
                return true;
            }
            if prefix >= 32 {
                return a == b;
            }
            let mask = u32::MAX << (32 - prefix);
            (u32::from(a) & mask) == (u32::from(b) & mask)
        }
        IpAddr::V6(b) => {
            let a = match ip {
                IpAddr::V4(v4) => v4.to_ipv6_mapped(),
                IpAddr::V6(v6) => v6,
            };
            if prefix == 0 {
                return true;
            }
            if prefix >= 128 {
                return a == b;
            }
            let mask = u128::MAX << (128 - prefix);
            (u128::from(a) & mask) == (u128::from(b) & mask)
        }
    }
}

fn ip_allowed_by_cidrs(peer_ip: Option<IpAddr>, cidrs: &[String]) -> bool {
    let Some(ip) = peer_ip else {
        return false;
    };
    cidrs.iter().any(|raw| {
        parse_cidr(raw)
            .map(|(net, prefix)| ip_matches_cidr(ip, net, prefix))
            .unwrap_or(false)
    })
}

fn extract_bearer(headers: &HeaderMap) -> Option<String> {
    let raw = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())?
        .trim();
    raw.strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub(crate) struct OptPeerIp(Option<IpAddr>);

impl<S: Send + Sync> FromRequestParts<S> for OptPeerIp {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ConnectInfo(addr)| addr.ip());
        Ok(Self(ip))
    }
}

async fn decode_json_response<T: serde::de::DeserializeOwned>(
    resp: reqwest::Response,
    label: &str,
) -> TaskFlowResult<T> {
    let status = resp.status();
    if status.is_redirection() {
        return Err(TaskFlowError::Conflict(format!(
            "federation {label} refused HTTP redirect ({status}) to prevent token leakage"
        )));
    }
    let bytes = resp.bytes().await.map_err(|e| {
        TaskFlowError::Internal(format!("failed reading federation {label} response: {e}"))
    })?;
    if !status.is_success() {
        let parsed = serde_json::from_slice::<taskflow_proto::ApiErrorBody>(&bytes).ok();
        let code = parsed.as_ref().map(|e| e.code.clone());
        let msg = parsed
            .map(|e| e.message)
            .unwrap_or_else(|| String::from_utf8_lossy(&bytes).to_string());
        return Err(TaskFlowError::from_http_status_and_body(
            status.as_u16(),
            code.as_deref(),
            format!("member {label} failed: {msg}"),
        ));
    }
    serde_json::from_slice::<T>(&bytes).map_err(|e| {
        TaskFlowError::Internal(format!("failed decoding federation {label} response: {e}"))
    })
}

// -----------------------------------------------------------------------------
// HTTP Handlers — Common Config
// -----------------------------------------------------------------------------

pub(crate) async fn get_federation_config(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<FederationLocalConfig>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_or_init_federation_config().await?))
}

pub(crate) async fn put_federation_config(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<UpdateFederationConfigRequest>,
) -> Result<Json<FederationLocalConfig>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let updated = lease.update_federation_config(req).await?;
    drop(lease);
    if updated.role != FederationRole::Member || !updated.member_enabled {
        s.federation.evict_all_member_channels().await;
    }
    Ok(Json(updated))
}

// -----------------------------------------------------------------------------
// HTTP Handlers — Hub Admin
// -----------------------------------------------------------------------------

pub(crate) async fn list_federation_hub_members(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<Vec<FederationMemberSummary>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let raw = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.list_federation_members().await?
    };
    let mut out = Vec::with_capacity(raw.len());
    for m in raw {
        out.push(s.federation.enrich_member_summary(m).await);
    }
    Ok(Json(out))
}

pub(crate) async fn create_federation_hub_member(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(mut req): Json<CreateFederationMemberRequest>,
) -> Result<(StatusCode, Json<FederationMemberSummary>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    req.endpoint_url = validate_member_endpoint_url(
        &req.endpoint_url,
        MemberEndpointPolicy {
            allow_insecure_http: req.allow_insecure_http,
            allow_insecure_loopback: req.allow_insecure_loopback,
        },
    )?;
    let created = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.create_federation_member(req).await?
    };
    Ok((
        StatusCode::CREATED,
        Json(s.federation.enrich_member_summary(created).await),
    ))
}

pub(crate) async fn patch_federation_hub_member(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(mut req): Json<PatchFederationMemberRequest>,
) -> Result<Json<FederationMemberSummary>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let existing = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_federation_member(&member_id).await?
    };
    let existing_policy = MemberEndpointPolicy::from_member(&existing);
    let next_policy = MemberEndpointPolicy {
        allow_insecure_http: req
            .allow_insecure_http
            .unwrap_or(existing.allow_insecure_http),
        allow_insecure_loopback: req
            .allow_insecure_loopback
            .unwrap_or(existing.allow_insecure_loopback),
    };
    let next_url = req
        .endpoint_url
        .as_deref()
        .unwrap_or(&existing.endpoint_url);
    let validated_url = validate_member_endpoint_url(next_url, next_policy)?;
    if req.endpoint_url.is_some() {
        req.endpoint_url = Some(validated_url);
    }
    let endpoint_changed = req
        .endpoint_url
        .as_deref()
        .is_some_and(|u| u != existing.endpoint_url);
    let token_changed = req
        .peer_token
        .as_deref()
        .is_some_and(|t| !t.trim().is_empty());
    let allow_http_changed = req
        .allow_insecure_http
        .is_some_and(|v| v != existing.allow_insecure_http);
    let loopback_changed = req
        .allow_insecure_loopback
        .is_some_and(|v| v != existing.allow_insecure_loopback);
    if endpoint_changed || token_changed || loopback_changed || allow_http_changed {
        let old_opt = {
            let mut map = s.federation.hub_channels.write().await;
            map.remove(&member_id)
        };
        let mut closed_sids = BTreeSet::new();
        if let Some(old) = old_opt {
            let auth = old.session_key.auth_token_b64();
            let sid = old.channel_session_id.clone();
            notify_remote_channel_close_best_effort(
                &existing.endpoint_url,
                existing_policy,
                &sid,
                auth.as_str(),
            )
            .await;
            drop(auth);
            drop(old);
            closed_sids.insert(sid);
        }
        if let Some(db_sid) = existing.active_channel_session_id.as_deref() {
            closed_sids.insert(db_sid.to_string());
        }
        if !closed_sids.is_empty()
            && let Ok(lease) = s.repo_handle.acquire()
        {
            for sid in closed_sids {
                let _ = lease.close_federation_channel_session(&sid, "CLOSED").await;
            }
        }
    }
    let updated = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.patch_federation_member(&member_id, req).await?
    };
    Ok(Json(s.federation.enrich_member_summary(updated).await))
}

pub(crate) async fn delete_federation_hub_member(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let existing = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_federation_member(&member_id).await.ok()
    };
    let old_opt = {
        let mut map = s.federation.hub_channels.write().await;
        map.remove(&member_id)
    };
    if let Some(old) = old_opt {
        let sid = old.channel_session_id.clone();
        if let Some(ref ex) = existing {
            let auth = old.session_key.auth_token_b64();
            notify_remote_channel_close_best_effort(
                &ex.endpoint_url,
                MemberEndpointPolicy::from_member(ex),
                &sid,
                auth.as_str(),
            )
            .await;
            drop(auth);
        }
        drop(old);
        if let Ok(lease) = s.repo_handle.acquire() {
            let _ = lease.close_federation_channel_session(&sid, "CLOSED").await;
        }
    } else if let Some(ref ex) = existing
        && let Some(db_sid) = ex.active_channel_session_id.as_deref()
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let _ = lease
            .close_federation_channel_session(db_sid, "CLOSED")
            .await;
    }
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.delete_federation_member(&member_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn post_federation_hub_channel_open(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    body: Option<Json<FederationHubChannelOpenRequest>>,
) -> Result<Json<FederationHubChannelStatusResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let requested_idle = body.and_then(|Json(b)| b.requested_idle_secs);
    let (hub_cfg, member, peer_token) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let cfg = lease.get_or_init_federation_config().await?;
        let m = lease.get_federation_member(&member_id).await?;
        let tok = lease.get_federation_member_peer_token(&member_id).await?;
        (cfg, m, tok)
    };
    if hub_cfg.role != FederationRole::Hub {
        return Err(TaskFlowError::Conflict(
            "local cluster role must be HUB to open federation channel".into(),
        )
        .into());
    }
    let member_policy = MemberEndpointPolicy::from_member(&member);
    let endpoint = validate_member_endpoint_url(&member.endpoint_url, member_policy)?;
    let kp = FederationEphemeralKeyPair::generate()?;
    let hub_pub = kp.public_key_b64();
    let idle_secs = requested_idle
        .unwrap_or(hub_cfg.default_channel_idle_secs)
        .clamp(
            FEDERATION_MIN_CHANNEL_IDLE_SECS,
            FEDERATION_MAX_CHANNEL_IDLE_SECS,
        );
    let wire_req = FederationChannelOpenWireRequest {
        hub_cluster_id: hub_cfg.cluster_id.clone(),
        hub_cluster_name: hub_cfg.cluster_name.clone(),
        hub_ephemeral_pubkey_b64: hub_pub,
        requested_idle_secs: Some(idle_secs),
    };
    let client =
        FederationCoordinator::resolve_and_build_outbound_client(&endpoint, member_policy).await?;
    let url = format!("{endpoint}/api/v1/federation/member/channel/open");
    let resp_res = client
        .post(&url)
        .bearer_auth(peer_token.as_str())
        .json(&wire_req)
        .send()
        .await;
    drop(peer_token);
    let resp = match resp_res {
        Ok(r) => r,
        Err(err) => {
            let msg = format!("failed connecting to member '{member_id}': {err}");
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .update_federation_member_sync_state(
                        &member_id,
                        None,
                        None,
                        None,
                        None,
                        Some(Some(&msg)),
                    )
                    .await;
                let _ = lease
                    .record_federation_operation_audit(
                        None,
                        "CHANNEL",
                        member.remote_cluster_id.as_deref(),
                        None,
                        &format!("Open channel to '{}' failed", member.name),
                        &json!({ "member_id": member_id }),
                        "FAILED",
                        Some(&msg),
                    )
                    .await;
            }
            return Err(TaskFlowError::Conflict(msg).into());
        }
    };
    let wire_resp: FederationChannelOpenWireResponse =
        match decode_json_response(resp, "channel/open").await {
            Ok(v) => v,
            Err(err) => {
                let msg = err.to_string();
                if let Ok(lease) = s.repo_handle.acquire() {
                    let _ = lease
                        .update_federation_member_sync_state(
                            &member_id,
                            None,
                            None,
                            None,
                            None,
                            Some(Some(&msg)),
                        )
                        .await;
                    let _ = lease
                        .record_federation_operation_audit(
                            None,
                            "CHANNEL",
                            member.remote_cluster_id.as_deref(),
                            None,
                            &format!("Open channel to '{}' rejected", member.name),
                            &json!({ "member_id": member_id }),
                            "FAILED",
                            Some(&msg),
                        )
                        .await;
                }
                return Err(err.into());
            }
        };
    let session_key = kp.derive_session_key(
        &wire_resp.member_ephemeral_pubkey_b64,
        &wire_resp.channel_session_id,
        &wire_resp.member_cluster_id,
        &hub_cfg.cluster_id,
    )?;

    let active_ch = ActiveFederationChannel {
        channel_session_id: wire_resp.channel_session_id.clone(),
        peer_cluster_id: wire_resp.member_cluster_id.clone(),
        token_id: None,
        scope: wire_resp.scope,
        idle_timeout_secs: wire_resp.idle_timeout_secs.clamp(
            FEDERATION_MIN_CHANNEL_IDLE_SECS,
            FEDERATION_MAX_CHANNEL_IDLE_SECS,
        ),
        last_activity_at: Utc::now(),
        session_key,
    };
    let expires_at = active_ch.expires_at();

    // Persist DB rows before inserting into in-memory hub_channels so conflicts/failures
    // never leave a dangling live session or replace a working prior channel.
    let persist_res: TaskFlowResult<FederationMemberSummary> = async {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .insert_federation_channel_session(
                &wire_resp.channel_session_id,
                "HUB",
                Some(&member_id),
                Some(&wire_resp.member_cluster_id),
                None,
                wire_resp.scope,
                wire_resp.idle_timeout_secs,
            )
            .await?;
        if let Err(err) = lease
            .update_federation_member_sync_state(
                &member_id,
                Some(&wire_resp.member_cluster_id),
                Some(wire_resp.scope),
                Some(Some(&wire_resp.channel_session_id)),
                Some(&wire_resp.catalog),
                Some(None),
            )
            .await
        {
            let _ = lease
                .close_federation_channel_session(&wire_resp.channel_session_id, "CLOSED")
                .await;
            return Err(err);
        }
        let _ = lease
            .record_federation_operation_audit(
                Some(&wire_resp.channel_session_id),
                "CHANNEL",
                Some(&wire_resp.member_cluster_id),
                None,
                &format!(
                    "Opened on-demand channel to '{}' ({})",
                    member.name,
                    wire_resp.scope.as_str()
                ),
                &json!({
                    "member_id": member_id,
                    "scope": wire_resp.scope.as_str(),
                    "idle_timeout_secs": wire_resp.idle_timeout_secs,
                }),
                "SUCCEEDED",
                None,
            )
            .await;
        lease.get_federation_member(&member_id).await
    }
    .await;

    let updated = match persist_res {
        Ok(m) => m,
        Err(err) => {
            let auth = active_ch.session_key.auth_token_b64();
            notify_remote_channel_close_best_effort(
                &endpoint,
                member_policy,
                &wire_resp.channel_session_id,
                auth.as_str(),
            )
            .await;
            drop(auth);
            drop(active_ch);
            return Err(err.into());
        }
    };

    // Replace any prior channel only after DB persistence succeeds.
    let displaced = {
        let mut map = s.federation.hub_channels.write().await;
        map.insert(member_id.clone(), active_ch)
    };
    if let Some(old) = displaced {
        let old_sid = old.channel_session_id.clone();
        let old_auth = old.session_key.auth_token_b64();
        notify_remote_channel_close_best_effort(
            &endpoint,
            member_policy,
            &old_sid,
            old_auth.as_str(),
        )
        .await;
        drop(old_auth);
        drop(old);
        if let Ok(lease) = s.repo_handle.acquire() {
            let _ = lease
                .close_federation_channel_session(&old_sid, "CLOSED")
                .await;
        }
    }
    let enriched = s.federation.enrich_member_summary(updated).await;
    Ok(Json(FederationHubChannelStatusResponse {
        member: enriched,
        channel_session_id: Some(wire_resp.channel_session_id),
        channel_open: true,
        expires_at: Some(expires_at),
        catalog: Some(wire_resp.catalog),
    }))
}

pub(crate) async fn post_federation_hub_channel_close(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
) -> Result<Json<FederationHubChannelStatusResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (endpoint_url, endpoint_policy) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let m = lease.get_federation_member(&member_id).await?;
        let policy = MemberEndpointPolicy::from_member(&m);
        (m.endpoint_url, policy)
    };
    let old_opt = {
        let mut map = s.federation.hub_channels.write().await;
        map.remove(&member_id)
    };
    if let Some(old) = old_opt {
        let auth = old.session_key.auth_token_b64();
        let sid = old.channel_session_id.clone();
        let peer_cid = old.peer_cluster_id.clone();
        notify_remote_channel_close_best_effort(
            &endpoint_url,
            endpoint_policy,
            &sid,
            auth.as_str(),
        )
        .await;
        drop(auth);
        drop(old); // Zeroizes session key immediately
        if let Ok(lease) = s.repo_handle.acquire() {
            let _ = lease.close_federation_channel_session(&sid, "CLOSED").await;
            let _ = lease
                .record_federation_operation_audit(
                    Some(&sid),
                    "CHANNEL",
                    Some(&peer_cid),
                    None,
                    "Closed on-demand federation channel",
                    &json!({ "member_id": member_id }),
                    "SUCCEEDED",
                    None,
                )
                .await;
        }
    }
    let member = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_federation_member(&member_id).await?
    };
    let enriched = s.federation.enrich_member_summary(member).await;
    Ok(Json(FederationHubChannelStatusResponse {
        member: enriched,
        channel_session_id: None,
        channel_open: false,
        expires_at: None,
        catalog: None,
    }))
}

pub(crate) async fn post_federation_hub_catalog_refresh(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
) -> Result<Json<FederationMemberSummary>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let creds = s
        .federation
        .read_hub_channel_credentials(&member_id, |_| true, "catalog refresh")
        .await?;
    let cat = s
        .federation
        .fetch_live_catalog_internal(
            &creds.endpoint_url,
            creds.endpoint_policy,
            &creds.channel_session_id,
            &creds.auth_header,
        )
        .await?;
    let updated = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .update_federation_member_sync_state(
                &member_id,
                Some(&cat.cluster_id),
                None,
                None,
                Some(&cat),
                Some(None),
            )
            .await?;
        lease.get_federation_member(&member_id).await?
    };
    Ok(Json(s.federation.enrich_member_summary(updated).await))
}

pub(crate) async fn post_federation_hub_distribute_preview(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(req): Json<FederationDistributePreviewRequest>,
) -> Result<Json<FederationAssetPreviewResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (hub_catalog, member, existing_links) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let hc = lease.build_federation_catalog_snapshot().await?;
        let m = lease.get_federation_member(&member_id).await?;
        let links = lease
            .list_federation_asset_links(
                "HUB",
                &FederationAssetLinksQuery {
                    peer_member_id: Some(member_id.clone()),
                    ..Default::default()
                },
            )
            .await?;
        (hc, m, links)
    };
    let live_target = match s
        .federation
        .read_hub_channel_credentials(&member_id, |_| true, "catalog preview")
        .await
    {
        Ok(creds) => s
            .federation
            .fetch_live_catalog_internal(
                &creds.endpoint_url,
                creds.endpoint_policy,
                &creds.channel_session_id,
                &creds.auth_header,
            )
            .await
            .ok(),
        Err(_) => None,
    };
    let target_cat = live_target
        .as_ref()
        .or(member.last_catalog_snapshot.as_ref());
    let selections = if req.pending_push_only {
        existing_links
            .iter()
            .filter(|l| l.sync_status == FederationAssetSyncStatus::PendingPush)
            .map(|l| FederationAssetSelection {
                asset_kind: l.asset_kind,
                asset_id: l.hub_asset_id.clone(),
            })
            .collect()
    } else {
        req.selections
    };
    let preview = s
        .federation
        .build_preview_from_catalogs(
            "DISTRIBUTE",
            &hub_catalog,
            target_cat,
            &existing_links,
            &selections,
            req.include_referenced_credentials,
        )
        .await;
    Ok(Json(preview))
}

pub(crate) async fn post_federation_hub_distribute(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(req): Json<FederationDistributeExecuteRequest>,
) -> Result<Json<FederationAssetTransferResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        execute_hub_distribute_assets(&s, &member_id, req).await?,
    ))
}

async fn execute_hub_distribute_assets(
    s: &HttpState,
    member_id: &str,
    req: FederationDistributeExecuteRequest,
) -> TaskFlowResult<FederationAssetTransferResponse> {
    let creds = s
        .federation
        .read_hub_channel_credentials(
            member_id,
            FederationTokenScope::allows_assets,
            "asset distribution (requires ASSETS_SYNC or FULL_MIGRATE)",
        )
        .await?;
    let endpoint = creds.endpoint_url;
    let endpoint_policy = creds.endpoint_policy;
    let sid = creds.channel_session_id;
    let hub_cid = creds.hub_cluster_id;
    let mem_cid = creds.member_cluster_id;
    let auth = creds.auth_header;
    let selections = if req.pending_push_only {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let links = lease
            .list_federation_asset_links(
                "HUB",
                &FederationAssetLinksQuery {
                    peer_member_id: Some(member_id.to_string()),
                    sync_status: Some(FederationAssetSyncStatus::PendingPush),
                    ..Default::default()
                },
            )
            .await?;
        links
            .into_iter()
            .map(|l| FederationAssetSelection {
                asset_kind: l.asset_kind,
                asset_id: l.hub_asset_id,
            })
            .collect()
    } else {
        req.selections
    };
    if selections.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "no assets selected for distribution".into(),
        ));
    }
    let transfer_id = FederationCoordinator::short_id("FTRF");
    let ownership_mode = if req.ownership_mode == FederationOwnershipMode::CopyToHub {
        FederationOwnershipMode::HubManaged
    } else {
        req.ownership_mode
    };
    let loaded = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .load_federation_assets_for_transfer(&selections, req.include_referenced_credentials)
            .await?
    };
    let sealed_creds = s
        .federation
        .seal_credentials_for_hub(
            member_id,
            &sid,
            &transfer_id,
            &hub_cid,
            &mem_cid,
            loaded.credentials,
        )
        .await?;
    let wire_req = FederationAssetsReceiveWireRequest {
        transfer_id: transfer_id.clone(),
        sender_cluster_id: hub_cid.clone(),
        ownership_mode,
        conflict_resolutions: req.conflict_resolutions,
        credentials: sealed_creds,
        shared_resources: loaded.shared_resources,
        governance_profiles: loaded.governance_profiles,
        shared_knowledge_packs: loaded.shared_knowledge_packs,
    };
    let client =
        FederationCoordinator::resolve_and_build_outbound_client(&endpoint, endpoint_policy)
            .await?;
    let url = format!("{endpoint}/api/v1/federation/member/channel/{sid}/assets/receive");
    let resp = client
        .post(&url)
        .header(FEDERATION_CHANNEL_AUTH_HEADER, &auth)
        .json(&wire_req)
        .send()
        .await
        .map_err(|e| {
            TaskFlowError::Conflict(format!("failed distributing assets to member: {e}"))
        })?;
    let wire_resp: FederationAssetsReceiveWireResponse =
        decode_json_response(resp, "assets/receive").await?;

    let link_sync_status = if ownership_mode == FederationOwnershipMode::DetachedCopy {
        FederationAssetSyncStatus::Detached
    } else {
        FederationAssetSyncStatus::InSync
    };
    let results = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let updated_results = lease
            .upsert_hub_asset_links_after_transfer(
                member_id,
                &mem_cid,
                ownership_mode,
                link_sync_status,
                &wire_resp.results,
                true,
            )
            .await?;
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                if req.pending_push_only {
                    "ROTATE_PUSH"
                } else {
                    "DISTRIBUTE"
                },
                Some(&mem_cid),
                None,
                &format!(
                    "Distributed {} asset item(s) ({})",
                    updated_results.len(),
                    ownership_mode.as_str()
                ),
                &json!({
                    "transfer_id": transfer_id,
                    "ownership_mode": ownership_mode.as_str(),
                    "pending_push_only": req.pending_push_only,
                    "count": updated_results.len(),
                }),
                "SUCCEEDED",
                None,
            )
            .await;
        updated_results
    };
    if let Ok(cat) = s
        .federation
        .fetch_live_catalog_internal(&endpoint, endpoint_policy, &sid, &auth)
        .await
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let _ = lease
            .update_federation_member_sync_state(
                member_id,
                None,
                None,
                None,
                Some(&cat),
                Some(None),
            )
            .await;
    }
    let member = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_federation_member(member_id).await?
    };
    Ok(FederationAssetTransferResponse {
        transfer_id,
        direction: "DISTRIBUTE".to_string(),
        results,
        affected_workspace_ids: wire_resp.affected_workspace_ids,
        promoted_count: 0,
        member: Some(s.federation.enrich_member_summary(member).await),
    })
}

pub(crate) async fn post_federation_hub_absorb_preview(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(req): Json<FederationAbsorbPreviewRequest>,
) -> Result<Json<FederationAssetPreviewResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (hub_catalog, member, existing_links) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let hc = lease.build_federation_catalog_snapshot().await?;
        let m = lease.get_federation_member(&member_id).await?;
        let links = lease
            .list_federation_asset_links(
                "HUB",
                &FederationAssetLinksQuery {
                    peer_member_id: Some(member_id.clone()),
                    ..Default::default()
                },
            )
            .await?;
        (hc, m, links)
    };
    let live_src = match s
        .federation
        .read_hub_channel_credentials(&member_id, |_| true, "catalog preview")
        .await
    {
        Ok(creds) => s
            .federation
            .fetch_live_catalog_internal(
                &creds.endpoint_url,
                creds.endpoint_policy,
                &creds.channel_session_id,
                &creds.auth_header,
            )
            .await
            .ok(),
        Err(_) => None,
    };
    let src_cat = live_src
        .as_ref()
        .or(member.last_catalog_snapshot.as_ref())
        .ok_or_else(|| {
            TaskFlowError::Conflict(
                "member catalog snapshot unavailable; open channel to refresh first".into(),
            )
        })?;
    let preview = s
        .federation
        .build_preview_from_catalogs(
            "ABSORB",
            src_cat,
            Some(&hub_catalog),
            &existing_links,
            &req.selections,
            req.include_referenced_credentials,
        )
        .await;
    Ok(Json(preview))
}

pub(crate) async fn post_federation_hub_absorb(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(req): Json<FederationAbsorbExecuteRequest>,
) -> Result<Json<FederationAssetTransferResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(execute_hub_absorb_assets(&s, &member_id, req).await?))
}

async fn execute_hub_absorb_assets(
    s: &HttpState,
    member_id: &str,
    req: FederationAbsorbExecuteRequest,
) -> TaskFlowResult<FederationAssetTransferResponse> {
    if req.selections.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "no assets selected for absorb".into(),
        ));
    }
    let creds = s
        .federation
        .read_hub_channel_credentials(
            member_id,
            FederationTokenScope::allows_assets,
            "asset absorb (requires ASSETS_SYNC or FULL_MIGRATE)",
        )
        .await?;
    let endpoint = creds.endpoint_url;
    let endpoint_policy = creds.endpoint_policy;
    let sid = creds.channel_session_id;
    let hub_cid = creds.hub_cluster_id;
    let mem_cid = creds.member_cluster_id;
    let auth = creds.auth_header;
    let transfer_id = FederationCoordinator::short_id("FABS");
    let export_req = FederationAssetsExportWireRequest {
        transfer_id: transfer_id.clone(),
        requester_cluster_id: hub_cid.clone(),
        selections: req.selections,
        include_referenced_credentials: req.include_referenced_credentials,
    };
    let client =
        FederationCoordinator::resolve_and_build_outbound_client(&endpoint, endpoint_policy)
            .await?;
    let url = format!("{endpoint}/api/v1/federation/member/channel/{sid}/assets/export");
    let resp = client
        .post(&url)
        .header(FEDERATION_CHANNEL_AUTH_HEADER, &auth)
        .json(&export_req)
        .send()
        .await
        .map_err(|e| {
            TaskFlowError::Conflict(format!("failed absorbing assets from member: {e}"))
        })?;
    let wire_resp: FederationAssetsExportWireResponse =
        decode_json_response(resp, "assets/export").await?;

    let decrypted_creds = s
        .federation
        .open_credentials_on_hub(
            member_id,
            &sid,
            &transfer_id,
            &mem_cid,
            &hub_cid,
            wire_resp.credentials,
        )
        .await?;
    let hub_ownership = match req.absorb_mode {
        FederationAbsorbMode::CopyToHub => FederationOwnershipMode::CopyToHub,
        FederationAbsorbMode::PromoteToHubManaged => FederationOwnershipMode::HubManaged,
    };
    let applied = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .apply_federation_received_assets(FederationReceivedAssetsInput {
                side: "HUB".to_string(),
                peer_member_id: Some(member_id.to_string()),
                remote_cluster_id: mem_cid.clone(),
                ownership_mode: hub_ownership,
                conflict_resolutions: req.conflict_resolutions,
                credentials: decrypted_creds,
                shared_resources: wire_resp.shared_resources,
                governance_profiles: wire_resp.governance_profiles,
                shared_knowledge_packs: wire_resp.shared_knowledge_packs,
            })
            .await?
    };

    let mut promoted_count = 0u64;
    if req.absorb_mode == FederationAbsorbMode::PromoteToHubManaged {
        let entries: Vec<FederationPromoteLinkEntry> = applied
            .results
            .iter()
            .filter(|r| r.action_taken != "SKIPPED" && r.action_taken != "BUILTIN_ALIGNED")
            .filter_map(|r| {
                Some(FederationPromoteLinkEntry {
                    asset_kind: r.asset_kind,
                    member_asset_id: r.source_asset_id.clone(),
                    hub_asset_id: r.target_asset_id.clone()?,
                    synced_revision: r.synced_revision,
                    synced_digest: r.synced_digest.clone(),
                })
            })
            .collect();
        if !entries.is_empty() {
            let promote_url =
                format!("{endpoint}/api/v1/federation/member/channel/{sid}/assets/promote");
            let promote_resp = client
                .post(&promote_url)
                .header(FEDERATION_CHANNEL_AUTH_HEADER, &auth)
                .json(&FederationPromoteLinksWireRequest {
                    hub_cluster_id: hub_cid.clone(),
                    entries,
                })
                .send()
                .await
                .map_err(|e| {
                    TaskFlowError::Conflict(format!("absorbed assets but promote failed: {e}"))
                })?;
            let pr: FederationPromoteLinksWireResponse =
                decode_json_response(promote_resp, "assets/promote").await?;
            promoted_count = pr.promoted_count;
        }
    }

    // Trigger Hub-local sync for any overwritten bound assets
    if !applied.affected_resource_ws_ids.is_empty() {
        let _ = crate::resource_sync::propagate_workspace_resource_updates_with_handle(
            &s.repo_handle,
            &s.transport,
            &applied.affected_resource_ws_ids,
        )
        .await;
    }
    if !applied.affected_governance_ws_ids.is_empty()
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let _ = crate::resource_sync::broadcast_governance_policy_updates(
            &lease,
            &s.transport,
            &applied.affected_governance_ws_ids,
        )
        .await;
    }
    if !applied.affected_shared_context_ws_ids.is_empty()
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let _ = crate::shared_context_sync::recompute_and_propagate_shared_context_updates(
            &lease,
            Some(&s.git_handle),
            &s.transport,
            &applied.affected_shared_context_ws_ids,
        )
        .await;
    }

    let mut affected_ws: BTreeSet<String> = BTreeSet::new();
    affected_ws.extend(applied.affected_resource_ws_ids);
    affected_ws.extend(applied.affected_governance_ws_ids);
    affected_ws.extend(applied.affected_shared_context_ws_ids);

    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "ABSORB",
                Some(&mem_cid),
                None,
                &format!(
                    "Absorbed {} asset item(s) ({})",
                    applied.results.len(),
                    req.absorb_mode.as_str()
                ),
                &json!({
                    "transfer_id": transfer_id,
                    "absorb_mode": req.absorb_mode.as_str(),
                    "promoted_count": promoted_count,
                }),
                "SUCCEEDED",
                None,
            )
            .await;
    }
    if let Ok(cat) = s
        .federation
        .fetch_live_catalog_internal(&endpoint, endpoint_policy, &sid, &auth)
        .await
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let _ = lease
            .update_federation_member_sync_state(
                member_id,
                None,
                None,
                None,
                Some(&cat),
                Some(None),
            )
            .await;
    }
    let member = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_federation_member(member_id).await?
    };
    Ok(FederationAssetTransferResponse {
        transfer_id,
        direction: "ABSORB".to_string(),
        results: applied.results,
        affected_workspace_ids: affected_ws.into_iter().collect(),
        promoted_count,
        member: Some(s.federation.enrich_member_summary(member).await),
    })
}

pub(crate) async fn list_federation_hub_links(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<FederationAssetLinksQuery>,
) -> Result<Json<Vec<FederationAssetLink>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_federation_asset_links("HUB", &q).await?))
}

pub(crate) async fn list_federation_hub_audits(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<FederationAuditsQuery>,
) -> Result<Json<Vec<FederationOperationAudit>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_federation_operation_audits(&q).await?))
}

// -----------------------------------------------------------------------------
// HTTP Handlers — Member Admin
// -----------------------------------------------------------------------------

pub(crate) async fn list_federation_member_tokens(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<Vec<FederationMemberTokenSummary>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_federation_member_tokens().await?))
}

pub(crate) async fn create_federation_member_token(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateFederationMemberTokenRequest>,
) -> Result<(StatusCode, Json<CreateFederationMemberTokenResponse>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    for cidr in &req.allowed_cidrs {
        if !cidr.trim().is_empty() {
            parse_cidr(cidr)?;
        }
    }
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let cfg = lease.get_or_init_federation_config().await?;
    if cfg.role != FederationRole::Member {
        return Err(TaskFlowError::Conflict(format!(
            "local cluster role must be MEMBER to issue federation peer tokens (current role: {})",
            cfg.role.as_str()
        ))
        .into());
    }
    Ok((
        StatusCode::CREATED,
        Json(lease.create_federation_member_token(req).await?),
    ))
}

pub(crate) async fn revoke_federation_member_token(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(token_id): AxumPath<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let open_sids = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.revoke_federation_member_token(&token_id).await?
    };
    s.federation.evict_member_sessions_by_ids(&open_sids).await;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn list_federation_member_links(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<FederationAssetLinksQuery>,
) -> Result<Json<Vec<FederationAssetLink>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_federation_asset_links("MEMBER", &q).await?))
}

pub(crate) async fn post_federation_member_detach_asset(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(link_id): AxumPath<String>,
) -> Result<Json<FederationDetachAssetResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(
        lease.detach_member_federation_asset_link(&link_id).await?,
    ))
}

// -----------------------------------------------------------------------------
// HTTP Handlers — Member Channel Wire Protocol (Peer Token / Session Auth)
// -----------------------------------------------------------------------------

pub(crate) async fn post_federation_member_channel_open(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    Json(req): Json<FederationChannelOpenWireRequest>,
) -> Result<Json<FederationChannelOpenWireResponse>, AppHttpError> {
    let peer_ip = conn.0;
    let cfg = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_or_init_federation_config().await?
    };
    ensure_member_receiver_ready(&cfg, true)?;
    let bearer = extract_bearer(&headers).ok_or_else(|| {
        TaskFlowError::Unauthorized("missing Bearer federation peer token".into())
    })?;
    let verified = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .verify_federation_member_token_by_plaintext(&bearer)
            .await?
    };
    if !verified.allowed_cidrs.is_empty() && !ip_allowed_by_cidrs(peer_ip, &verified.allowed_cidrs)
    {
        return Err(TaskFlowError::Forbidden(
            "source IP is not allowed by federation token CIDR whitelist".into(),
        )
        .into());
    }

    let sid = FederationCoordinator::short_id("FCH");
    let mem_kp = FederationEphemeralKeyPair::generate()?;
    let mem_pub = mem_kp.public_key_b64();
    let session_key = mem_kp.derive_session_key(
        &req.hub_ephemeral_pubkey_b64,
        &sid,
        &cfg.cluster_id,
        &req.hub_cluster_id,
    )?;
    let idle_secs = req
        .requested_idle_secs
        .unwrap_or(cfg.default_channel_idle_secs)
        .clamp(
            FEDERATION_MIN_CHANNEL_IDLE_SECS,
            cfg.default_channel_idle_secs
                .max(FEDERATION_MIN_CHANNEL_IDLE_SECS),
        )
        .clamp(
            FEDERATION_MIN_CHANNEL_IDLE_SECS,
            FEDERATION_MAX_CHANNEL_IDLE_SECS,
        );
    let active_ch = ActiveFederationChannel {
        channel_session_id: sid.clone(),
        peer_cluster_id: req.hub_cluster_id.clone(),
        token_id: Some(verified.token_id.clone()),
        scope: verified.scope,
        idle_timeout_secs: idle_secs,
        last_activity_at: Utc::now(),
        session_key,
    };
    let expires_at = active_ch.expires_at();
    {
        let mut map = s.federation.member_channels.write().await;
        map.insert(sid.clone(), active_ch);
    }

    let catalog = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .insert_federation_channel_session(
                &sid,
                "MEMBER",
                None,
                Some(&req.hub_cluster_id),
                Some(&verified.token_id),
                verified.scope,
                idle_secs,
            )
            .await?;
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "CHANNEL",
                Some(&req.hub_cluster_id),
                None,
                &format!(
                    "Accepted on-demand channel from hub '{}' ({})",
                    req.hub_cluster_name,
                    verified.scope.as_str()
                ),
                &json!({ "token_id": verified.token_id, "scope": verified.scope.as_str() }),
                "SUCCEEDED",
                None,
            )
            .await;
        lease.build_federation_catalog_snapshot().await?
    };

    Ok(Json(FederationChannelOpenWireResponse {
        channel_session_id: sid,
        member_cluster_id: cfg.cluster_id,
        member_cluster_name: cfg.cluster_name,
        member_ephemeral_pubkey_b64: mem_pub,
        scope: verified.scope,
        idle_timeout_secs: idle_secs,
        expires_at,
        catalog,
    }))
}

pub(crate) async fn get_federation_member_channel_catalog(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath(sid): AxumPath<String>,
) -> Result<Json<FederationMemberCatalogSnapshot>, AppHttpError> {
    let peer_ip = conn.0;
    s.federation
        .verify_member_channel_request(&sid, &headers, peer_ip, |_| true, "catalog")
        .await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.build_federation_catalog_snapshot().await?))
}

pub(crate) async fn post_federation_member_channel_assets_receive(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath(sid): AxumPath<String>,
    Json(req): Json<FederationAssetsReceiveWireRequest>,
) -> Result<Json<FederationAssetsReceiveWireResponse>, AppHttpError> {
    let peer_ip = conn.0;
    let (member_cid, hub_cid, _scope) = s
        .federation
        .verify_member_channel_request(
            &sid,
            &headers,
            peer_ip,
            FederationTokenScope::allows_assets,
            "assets/receive",
        )
        .await?;
    let decrypted_creds = s
        .federation
        .open_credentials_on_member(
            &sid,
            &req.transfer_id,
            &hub_cid,
            &member_cid,
            req.credentials,
        )
        .await?;
    let ownership_mode = if req.ownership_mode == FederationOwnershipMode::CopyToHub {
        FederationOwnershipMode::HubManaged
    } else {
        req.ownership_mode
    };
    let applied = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .apply_federation_received_assets(FederationReceivedAssetsInput {
                side: "MEMBER".to_string(),
                peer_member_id: None,
                remote_cluster_id: hub_cid.clone(),
                ownership_mode,
                conflict_resolutions: req.conflict_resolutions,
                credentials: decrypted_creds,
                shared_resources: req.shared_resources,
                governance_profiles: req.governance_profiles,
                shared_knowledge_packs: req.shared_knowledge_packs,
            })
            .await?
    };

    let mut dispatched = 0u64;
    let mut pending = 0u64;
    if !applied.affected_resource_ws_ids.is_empty() {
        let (d, p) = crate::resource_sync::propagate_workspace_resource_updates_with_handle(
            &s.repo_handle,
            &s.transport,
            &applied.affected_resource_ws_ids,
        )
        .await;
        dispatched += d as u64;
        pending += p as u64;
    }
    if !applied.affected_governance_ws_ids.is_empty()
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let res = crate::resource_sync::broadcast_governance_policy_updates(
            &lease,
            &s.transport,
            &applied.affected_governance_ws_ids,
        )
        .await;
        for r in res {
            if r.status == "SYNCED" {
                dispatched += 1;
            } else {
                pending += 1;
            }
        }
    }
    if !applied.affected_shared_context_ws_ids.is_empty()
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let (d, p, _) = crate::shared_context_sync::recompute_and_propagate_shared_context_updates(
            &lease,
            Some(&s.git_handle),
            &s.transport,
            &applied.affected_shared_context_ws_ids,
        )
        .await;
        dispatched += d as u64;
        pending += p as u64;
    }

    let mut affected_ws = BTreeSet::new();
    affected_ws.extend(applied.affected_resource_ws_ids);
    affected_ws.extend(applied.affected_governance_ws_ids);
    affected_ws.extend(applied.affected_shared_context_ws_ids);

    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "DISTRIBUTE",
                Some(&hub_cid),
                None,
                &format!(
                    "Received {} asset item(s) from hub ({})",
                    applied.results.len(),
                    ownership_mode.as_str()
                ),
                &json!({
                    "transfer_id": req.transfer_id,
                    "ownership_mode": ownership_mode.as_str(),
                    "dispatched_sync_count": dispatched,
                    "pending_sync_count": pending,
                }),
                "SUCCEEDED",
                None,
            )
            .await;
    }
    Ok(Json(FederationAssetsReceiveWireResponse {
        transfer_id: req.transfer_id,
        results: applied.results,
        affected_workspace_ids: affected_ws.into_iter().collect(),
        dispatched_sync_count: dispatched,
        pending_sync_count: pending,
    }))
}

pub(crate) async fn post_federation_member_channel_assets_export(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath(sid): AxumPath<String>,
    Json(req): Json<FederationAssetsExportWireRequest>,
) -> Result<Json<FederationAssetsExportWireResponse>, AppHttpError> {
    let peer_ip = conn.0;
    let (member_cid, hub_cid, _scope) = s
        .federation
        .verify_member_channel_request(
            &sid,
            &headers,
            peer_ip,
            FederationTokenScope::allows_assets,
            "assets/export",
        )
        .await?;
    let loaded = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .load_federation_assets_for_transfer(
                &req.selections,
                req.include_referenced_credentials,
            )
            .await?
    };
    let sealed_creds = s
        .federation
        .seal_credentials_on_member(
            &sid,
            &req.transfer_id,
            &member_cid,
            &hub_cid,
            loaded.credentials,
        )
        .await?;
    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "ABSORB",
                Some(&hub_cid),
                None,
                &format!(
                    "Exported {} cred(s), {} res, {} gov, {} pack(s) to hub",
                    sealed_creds.len(),
                    loaded.shared_resources.len(),
                    loaded.governance_profiles.len(),
                    loaded.shared_knowledge_packs.len()
                ),
                &json!({ "transfer_id": req.transfer_id }),
                "SUCCEEDED",
                None,
            )
            .await;
    }
    Ok(Json(FederationAssetsExportWireResponse {
        transfer_id: req.transfer_id,
        exporter_cluster_id: member_cid,
        credentials: sealed_creds,
        shared_resources: loaded.shared_resources,
        governance_profiles: loaded.governance_profiles,
        shared_knowledge_packs: loaded.shared_knowledge_packs,
    }))
}

pub(crate) async fn post_federation_member_channel_assets_promote(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath(sid): AxumPath<String>,
    Json(req): Json<FederationPromoteLinksWireRequest>,
) -> Result<Json<FederationPromoteLinksWireResponse>, AppHttpError> {
    let peer_ip = conn.0;
    let (_member_cid, hub_cid, _scope) = s
        .federation
        .verify_member_channel_request(
            &sid,
            &headers,
            peer_ip,
            FederationTokenScope::allows_assets,
            "assets/promote",
        )
        .await?;
    let promoted = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let cnt = lease
            .promote_member_assets_to_hub_managed(&hub_cid, &req.entries)
            .await?;
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "ABSORB",
                Some(&hub_cid),
                None,
                &format!("Promoted {cnt} local asset(s) to HUB_MANAGED"),
                &json!({ "promoted_count": cnt }),
                "SUCCEEDED",
                None,
            )
            .await;
        cnt
    };
    Ok(Json(FederationPromoteLinksWireResponse {
        promoted_count: promoted,
    }))
}

pub(crate) async fn post_federation_member_channel_close(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath(sid): AxumPath<String>,
) -> Result<StatusCode, AppHttpError> {
    let peer_ip = conn.0;
    let (_member_cid, hub_cid, _scope) = s
        .federation
        .verify_member_channel_request(&sid, &headers, peer_ip, |_| true, "channel/close")
        .await?;
    s.federation
        .evict_member_sessions_by_ids(std::slice::from_ref(&sid))
        .await;
    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease.close_federation_channel_session(&sid, "CLOSED").await;
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "CHANNEL",
                Some(&hub_cid),
                None,
                "Closed federation channel upon hub request",
                &json!({}),
                "SUCCEEDED",
                None,
            )
            .await;
    }
    Ok(StatusCode::NO_CONTENT)
}

// -----------------------------------------------------------------------------
// Phase 3: Hub-Initiated Workspace Distribute & Absorb (migration 0042)
// -----------------------------------------------------------------------------

fn asset_kind_for_dep_kind(kind: Option<PortabilityDependencyKind>) -> Option<FederationAssetKind> {
    match kind {
        Some(PortabilityDependencyKind::Credential) => Some(FederationAssetKind::Credential),
        Some(PortabilityDependencyKind::SharedResource) => {
            Some(FederationAssetKind::SharedResource)
        }
        Some(PortabilityDependencyKind::GovernanceProfile) => {
            Some(FederationAssetKind::GovernanceProfile)
        }
        Some(PortabilityDependencyKind::SharedKnowledgePack) => {
            Some(FederationAssetKind::SharedKnowledgePack)
        }
        _ => None,
    }
}

fn target_catalog_has_asset(
    target_catalog: &FederationMemberCatalogSnapshot,
    kind: FederationAssetKind,
    target_id: &str,
) -> bool {
    match kind {
        FederationAssetKind::Credential => target_catalog
            .credentials
            .iter()
            .any(|c| c.credential_id == target_id),
        FederationAssetKind::SharedResource => target_catalog
            .shared_resources
            .iter()
            .any(|r| r.resource_id == target_id),
        FederationAssetKind::GovernanceProfile => target_catalog
            .governance_profiles
            .iter()
            .any(|g| g.profile_id == target_id),
        FederationAssetKind::SharedKnowledgePack => target_catalog
            .shared_knowledge_packs
            .iter()
            .any(|p| p.pack_id == target_id),
    }
}

fn compute_workspace_dependency_gaps(
    direction: FederationWorkspaceTransferDirection,
    deps: &[PortabilityDependencyItem],
    links: &[FederationAssetLink],
    source_catalog: &FederationMemberCatalogSnapshot,
    target_catalog: &FederationMemberCatalogSnapshot,
) -> Vec<FederationWorkspaceDependencyGap> {
    let source_is_hub = direction == FederationWorkspaceTransferDirection::Distribute;
    let mut gaps = Vec::with_capacity(deps.len());
    for dep in deps {
        let asset_kind = asset_kind_for_dep_kind(dep.kind);
        let src_id = dep.source_ref_id.trim();
        if let (Some(ak), false) = (asset_kind, src_id.is_empty()) {
            if ak == FederationAssetKind::GovernanceProfile
                && is_builtin_governance_profile_id(src_id)
            {
                gaps.push(FederationWorkspaceDependencyGap {
                    dep_key: dep.dep_key.clone(),
                    kind: dep.kind,
                    source_ref_id: src_id.to_string(),
                    source_label: dep.source_label.clone(),
                    usage_sites: dep.usage_sites.clone(),
                    required_for_activation: dep.required_for_activation,
                    gap_status: "BUILTIN_ALIGNED".to_string(),
                    can_accompany_sync: false,
                    suggested_target_ref_id: Some(src_id.to_string()),
                    conflict_reason: None,
                    conflict_target_id: None,
                });
                continue;
            }
            let existing_link = links.iter().find(|l| {
                l.asset_kind == ak
                    && l.sync_status != FederationAssetSyncStatus::Detached
                    && l.ownership_mode != FederationOwnershipMode::DetachedCopy
                    && if source_is_hub {
                        l.hub_asset_id == src_id
                    } else {
                        l.member_asset_id == src_id
                    }
            });
            if let Some(link) = existing_link {
                let target_id = if source_is_hub {
                    link.member_asset_id.clone()
                } else {
                    link.hub_asset_id.clone()
                };
                if target_catalog_has_asset(target_catalog, ak, &target_id) {
                    let is_pending =
                        source_is_hub && link.sync_status == FederationAssetSyncStatus::PendingPush;
                    gaps.push(FederationWorkspaceDependencyGap {
                        dep_key: dep.dep_key.clone(),
                        kind: dep.kind,
                        source_ref_id: src_id.to_string(),
                        source_label: dep.source_label.clone(),
                        usage_sites: dep.usage_sites.clone(),
                        required_for_activation: dep.required_for_activation,
                        gap_status: if is_pending {
                            "LINKED_PENDING_PUSH".to_string()
                        } else {
                            "ALREADY_LINKED".to_string()
                        },
                        can_accompany_sync: is_pending,
                        suggested_target_ref_id: Some(target_id),
                        conflict_reason: None,
                        conflict_target_id: None,
                    });
                    continue;
                }
            }
            let (conflict_reason, conflict_target_id) = match ak {
                FederationAssetKind::Credential => {
                    if target_catalog
                        .credentials
                        .iter()
                        .any(|c| c.credential_id == src_id)
                    {
                        (
                            Some(format!("Credential ID '{src_id}' already exists on target")),
                            Some(src_id.to_string()),
                        )
                    } else {
                        (None, None)
                    }
                }
                FederationAssetKind::SharedResource => {
                    let src_res = source_catalog
                        .shared_resources
                        .iter()
                        .find(|r| r.resource_id == src_id);
                    let hit = src_res.and_then(|sr| {
                        target_catalog.shared_resources.iter().find(|tr| {
                            tr.resource_id == sr.resource_id
                                || tr.default_alias.eq_ignore_ascii_case(&sr.default_alias)
                        })
                    });
                    if let Some(col) = hit {
                        (
                            Some(format!(
                                "Conflicts with target resource '{}' (alias '{}')",
                                col.resource_id, col.default_alias
                            )),
                            Some(col.resource_id.clone()),
                        )
                    } else {
                        (None, None)
                    }
                }
                FederationAssetKind::GovernanceProfile => {
                    let src_gov = source_catalog
                        .governance_profiles
                        .iter()
                        .find(|g| g.profile_id == src_id);
                    let hit = src_gov.and_then(|sg| {
                        target_catalog.governance_profiles.iter().find(|tg| {
                            tg.profile_id == sg.profile_id || tg.slug.eq_ignore_ascii_case(&sg.slug)
                        })
                    });
                    if let Some(col) = hit {
                        (
                            Some(format!(
                                "Conflicts with target governance profile '{}' (slug '{}')",
                                col.profile_id, col.slug
                            )),
                            Some(col.profile_id.clone()),
                        )
                    } else {
                        (None, None)
                    }
                }
                FederationAssetKind::SharedKnowledgePack => {
                    let src_skp = source_catalog
                        .shared_knowledge_packs
                        .iter()
                        .find(|p| p.pack_id == src_id);
                    let hit = src_skp.and_then(|sp| {
                        target_catalog.shared_knowledge_packs.iter().find(|tp| {
                            tp.pack_id == sp.pack_id || tp.slug.eq_ignore_ascii_case(&sp.slug)
                        })
                    });
                    if let Some(col) = hit {
                        (
                            Some(format!(
                                "Conflicts with target knowledge pack '{}' (slug '{}')",
                                col.pack_id, col.slug
                            )),
                            Some(col.pack_id.clone()),
                        )
                    } else {
                        (None, None)
                    }
                }
            };
            gaps.push(FederationWorkspaceDependencyGap {
                dep_key: dep.dep_key.clone(),
                kind: dep.kind,
                source_ref_id: src_id.to_string(),
                source_label: dep.source_label.clone(),
                usage_sites: dep.usage_sites.clone(),
                required_for_activation: dep.required_for_activation,
                gap_status: "MISSING_CAN_ACCOMPANY".to_string(),
                can_accompany_sync: true,
                suggested_target_ref_id: None,
                conflict_reason,
                conflict_target_id,
            });
        } else {
            gaps.push(FederationWorkspaceDependencyGap {
                dep_key: dep.dep_key.clone(),
                kind: dep.kind,
                source_ref_id: src_id.to_string(),
                source_label: dep.source_label.clone(),
                usage_sites: dep.usage_sites.clone(),
                required_for_activation: dep.required_for_activation,
                gap_status: "MANUAL_REBIND_OR_UNBIND".to_string(),
                can_accompany_sync: false,
                suggested_target_ref_id: None,
                conflict_reason: None,
                conflict_target_id: None,
            });
        }
    }
    gaps
}

fn upsert_dep_mapping(
    mappings: &mut Vec<WorkspaceImportDependencyMapping>,
    dep_key: String,
    target_ref_id: String,
) {
    if mappings.iter().any(|m| m.dep_key == dep_key) {
        return;
    }
    mappings.push(WorkspaceImportDependencyMapping {
        dep_key,
        action: PortabilityDepAction::Rebind,
        target_ref_id: Some(target_ref_id),
    });
}

fn merge_accompanied_mappings(
    gaps: &[FederationWorkspaceDependencyGap],
    results: &[FederationAssetTransferItemResult],
    mappings: &mut Vec<WorkspaceImportDependencyMapping>,
) {
    for gap in gaps {
        let Some(ak) = asset_kind_for_dep_kind(gap.kind) else {
            continue;
        };
        if let Some(res) = results.iter().find(|r| {
            r.asset_kind == ak
                && r.source_asset_id == gap.source_ref_id
                && r.action_taken != "SKIPPED"
                && r.target_asset_id.is_some()
        }) && let Some(ref tid) = res.target_asset_id
        {
            upsert_dep_mapping(mappings, gap.dep_key.clone(), tid.clone());
        }
    }
}

fn build_accompany_selections(
    gaps: &[FederationWorkspaceDependencyGap],
    existing_mappings: &[WorkspaceImportDependencyMapping],
) -> Vec<FederationAssetSelection> {
    let mut seen = BTreeSet::<(FederationAssetKind, String)>::new();
    let mut out = Vec::new();
    for gap in gaps {
        if !gap.can_accompany_sync || existing_mappings.iter().any(|m| m.dep_key == gap.dep_key) {
            continue;
        }
        let Some(ak) = asset_kind_for_dep_kind(gap.kind) else {
            continue;
        };
        if gap.source_ref_id.is_empty() {
            continue;
        }
        if seen.insert((ak, gap.source_ref_id.clone())) {
            out.push(FederationAssetSelection {
                asset_kind: ak,
                asset_id: gap.source_ref_id.clone(),
            });
        }
    }
    out
}

async fn send_member_ws_transfer_ack(
    endpoint: &str,
    endpoint_policy: MemberEndpointPolicy,
    sid: &str,
    auth: &str,
    transfer_id: &str,
    req: &FederationWorkspaceTransferAckWireRequest,
) -> TaskFlowResult<FederationWorkspaceTransferAckWireResponse> {
    let client =
        FederationCoordinator::resolve_and_build_outbound_client(endpoint, endpoint_policy).await?;
    let url =
        format!("{endpoint}/api/v1/federation/member/channel/{sid}/transfers/{transfer_id}/ack");
    let resp = client
        .post(&url)
        .header(FEDERATION_CHANNEL_AUTH_HEADER, auth)
        .json(req)
        .send()
        .await
        .map_err(|e| TaskFlowError::Conflict(format!("failed sending transfer ack: {e}")))?;
    decode_json_response(resp, "transfers/ack").await
}

async fn build_hub_distribute_preflight_internal(
    s: &HttpState,
    member_id: &str,
    req: &FederationWorkspaceTransferPreflightRequest,
) -> TaskFlowResult<(
    FederationWorkspaceTransferPreflightResponse,
    HubChannelCreds,
)> {
    let creds = s
        .federation
        .read_hub_channel_credentials(
            member_id,
            FederationTokenScope::allows_workspace_transfer,
            "workspace distribute (requires FULL_MIGRATE)",
        )
        .await?;
    let preflight = s
        .portability
        .preflight_export(
            &req.workspace_id,
            WorkspaceExportPreflightRequest {
                export_mode: req.export_mode,
                git_history_mode: req.git_history_mode,
            },
        )
        .await?;
    let member_cat = s
        .federation
        .fetch_live_catalog_internal(
            &creds.endpoint_url,
            creds.endpoint_policy,
            &creds.channel_session_id,
            &creds.auth_header,
        )
        .await?;
    let (hub_cat, links) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let hc = lease.build_federation_catalog_snapshot().await?;
        let ls = lease
            .list_federation_asset_links(
                "HUB",
                &FederationAssetLinksQuery {
                    peer_member_id: Some(member_id.to_string()),
                    ..Default::default()
                },
            )
            .await?;
        (hc, ls)
    };
    let ws_conflict = member_cat
        .workspaces
        .iter()
        .any(|w| w.workspace_id == req.workspace_id);
    let recommended_id_strategy = if ws_conflict {
        WorkspaceImportIdStrategy::RemapIds
    } else {
        WorkspaceImportIdStrategy::KeepIds
    };
    let dependency_gaps = compute_workspace_dependency_gaps(
        FederationWorkspaceTransferDirection::Distribute,
        &preflight.dependencies,
        &links,
        &hub_cat,
        &member_cat,
    );
    let mut warnings = preflight.warnings;
    if ws_conflict {
        warnings.push(format!(
            "目标从属集群已存在工作区 '{}'；建议使用 REMAP_IDS 或指定新 target_workspace_id",
            req.workspace_id
        ));
    }
    let resp = FederationWorkspaceTransferPreflightResponse {
        direction: FederationWorkspaceTransferDirection::Distribute,
        member_id: member_id.to_string(),
        workspace_id: preflight.workspace_id,
        workspace_status: preflight.workspace_status,
        estimated_bundle_bytes: preflight.estimated_bundle_bytes,
        pds_writable_clean: preflight.pds_writable_clean,
        pds_check_message: preflight.pds_check_message,
        downstream_consumers_count: preflight.downstream_consumers_count,
        workspace_id_conflict: ws_conflict,
        recommended_id_strategy,
        dependency_gaps,
        warnings,
        blockers: preflight.blockers,
    };
    Ok((resp, creds))
}

async fn build_hub_absorb_preflight_internal(
    s: &HttpState,
    member_id: &str,
    req: &FederationWorkspaceTransferPreflightRequest,
) -> TaskFlowResult<(
    FederationWorkspaceTransferPreflightResponse,
    HubChannelCreds,
)> {
    let creds = s
        .federation
        .read_hub_channel_credentials(
            member_id,
            FederationTokenScope::allows_workspace_transfer,
            "workspace absorb (requires FULL_MIGRATE)",
        )
        .await?;
    let client = FederationCoordinator::resolve_and_build_outbound_client(
        &creds.endpoint_url,
        creds.endpoint_policy,
    )
    .await?;
    let url = format!(
        "{}/api/v1/federation/member/channel/{}/workspaces/preflight",
        creds.endpoint_url, creds.channel_session_id
    );
    let wire_resp = client
        .post(&url)
        .header(FEDERATION_CHANNEL_AUTH_HEADER, &creds.auth_header)
        .json(&FederationWorkspacePreflightWireRequest {
            workspace_id: req.workspace_id.clone(),
            export_mode: req.export_mode,
            git_history_mode: req.git_history_mode,
        })
        .send()
        .await
        .map_err(|e| {
            TaskFlowError::Conflict(format!("failed calling member workspace preflight: {e}"))
        })?;
    let preflight: WorkspaceExportPreflightResponse =
        decode_json_response(wire_resp, "workspaces/preflight").await?;
    let member_cat = s
        .federation
        .fetch_live_catalog_internal(
            &creds.endpoint_url,
            creds.endpoint_policy,
            &creds.channel_session_id,
            &creds.auth_header,
        )
        .await?;
    let (hub_cat, links, ws_conflict) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let hc = lease.build_federation_catalog_snapshot().await?;
        let ls = lease
            .list_federation_asset_links(
                "HUB",
                &FederationAssetLinksQuery {
                    peer_member_id: Some(member_id.to_string()),
                    ..Default::default()
                },
            )
            .await?;
        let exists = lease.get_workspace(&req.workspace_id).await.is_ok();
        (hc, ls, exists)
    };
    let recommended_id_strategy = if ws_conflict {
        WorkspaceImportIdStrategy::RemapIds
    } else {
        WorkspaceImportIdStrategy::KeepIds
    };
    let dependency_gaps = compute_workspace_dependency_gaps(
        FederationWorkspaceTransferDirection::Absorb,
        &preflight.dependencies,
        &links,
        &member_cat,
        &hub_cat,
    );
    let mut warnings = preflight.warnings;
    if ws_conflict {
        warnings.push(format!(
            "主控集群已存在工作区 '{}'；建议使用 REMAP_IDS 或指定新 target_workspace_id",
            req.workspace_id
        ));
    }
    let resp = FederationWorkspaceTransferPreflightResponse {
        direction: FederationWorkspaceTransferDirection::Absorb,
        member_id: member_id.to_string(),
        workspace_id: preflight.workspace_id,
        workspace_status: preflight.workspace_status,
        estimated_bundle_bytes: preflight.estimated_bundle_bytes,
        pds_writable_clean: preflight.pds_writable_clean,
        pds_check_message: preflight.pds_check_message,
        downstream_consumers_count: preflight.downstream_consumers_count,
        workspace_id_conflict: ws_conflict,
        recommended_id_strategy,
        dependency_gaps,
        warnings,
        blockers: preflight.blockers,
    };
    Ok((resp, creds))
}

pub(crate) async fn post_federation_hub_ws_distribute_preflight(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(req): Json<FederationWorkspaceTransferPreflightRequest>,
) -> Result<Json<FederationWorkspaceTransferPreflightResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (resp, ..) = build_hub_distribute_preflight_internal(&s, &member_id, &req).await?;
    Ok(Json(resp))
}

pub(crate) async fn post_federation_hub_ws_absorb_preflight(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(req): Json<FederationWorkspaceTransferPreflightRequest>,
) -> Result<Json<FederationWorkspaceTransferPreflightResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (resp, ..) = build_hub_absorb_preflight_internal(&s, &member_id, &req).await?;
    Ok(Json(resp))
}

pub(crate) async fn post_federation_hub_ws_distribute_execute(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(req): Json<FederationWorkspaceDistributeExecuteRequest>,
) -> Result<Json<FederationWorkspaceTransferExecuteResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (preflight, creds) = build_hub_distribute_preflight_internal(
        &s,
        &member_id,
        &FederationWorkspaceTransferPreflightRequest {
            workspace_id: req.workspace_id.clone(),
            export_mode: req.export_mode,
            git_history_mode: req.git_history_mode,
        },
    )
    .await?;
    let endpoint = creds.endpoint_url;
    let endpoint_policy = creds.endpoint_policy;
    let sid = creds.channel_session_id;
    let mem_cid = creds.member_cluster_id;
    let auth = creds.auth_header;
    let mut warnings = preflight.warnings.clone();
    let mut dep_mappings = req.dependency_mappings.clone();
    for gap in &preflight.dependency_gaps {
        let auto_bind = matches!(
            gap.gap_status.as_str(),
            "BUILTIN_ALIGNED" | "ALREADY_LINKED"
        ) || (!req.accompany_missing_assets
            && gap.gap_status == "LINKED_PENDING_PUSH");
        if auto_bind && let Some(ref tid) = gap.suggested_target_ref_id {
            upsert_dep_mapping(&mut dep_mappings, gap.dep_key.clone(), tid.clone());
        }
    }

    if req.export_mode == WorkspaceExportMode::Migrate {
        if preflight.workspace_status == "MIGRATING" {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is currently MIGRATING",
                req.workspace_id
            ))
            .into());
        }
        if matches!(
            preflight.workspace_status.as_str(),
            "ACTIVE" | "AWAITING_INPUT"
        ) && !req.auto_pause
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is {}; pause first or pass auto_pause=true",
                req.workspace_id, preflight.workspace_status
            ))
            .into());
        }
    }
    let mut accompanied_assets = Vec::new();
    if req.accompany_missing_assets {
        let selections = build_accompany_selections(&preflight.dependency_gaps, &dep_mappings);
        if !selections.is_empty() {
            let ownership_mode =
                if req.accompany_ownership_mode == FederationOwnershipMode::CopyToHub {
                    FederationOwnershipMode::HubManaged
                } else {
                    req.accompany_ownership_mode
                };
            let acc_resp = execute_hub_distribute_assets(
                &s,
                &member_id,
                FederationDistributeExecuteRequest {
                    selections,
                    include_referenced_credentials: true,
                    pending_push_only: false,
                    ownership_mode,
                    conflict_resolutions: req.asset_conflict_resolutions.clone(),
                },
            )
            .await?;
            merge_accompanied_mappings(
                &preflight.dependency_gaps,
                &acc_resp.results,
                &mut dep_mappings,
            );
            accompanied_assets = acc_resp.results;
        }
    }

    let transfer_id = FederationCoordinator::short_id("FWTR");
    let timeout_secs = req
        .transfer_timeout_secs
        .unwrap_or(FEDERATION_DEFAULT_WS_TRANSFER_TIMEOUT_SECS)
        .clamp(
            FEDERATION_MIN_WS_TRANSFER_TIMEOUT_SECS,
            FEDERATION_MAX_WS_TRANSFER_TIMEOUT_SECS,
        );
    let accompanied_json =
        serde_json::to_string(&accompanied_assets).unwrap_or_else(|_| "[]".into());
    let dep_map_json = serde_json::to_string(&dep_mappings).unwrap_or_else(|_| "[]".into());

    let agent_isolated = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        if req.export_mode == WorkspaceExportMode::Migrate {
            s.portability
                .wait_existing_pause_quiescing_public(&lease, &req.workspace_id)
                .await?;
        }
        let _dispatch_guard = if req.export_mode == WorkspaceExportMode::Migrate {
            Some(
                lease
                    .acquire_workspace_dispatch_lock(&req.workspace_id)
                    .await,
            )
        } else {
            None
        };
        let (agent_iso, rollback_override) = if req.export_mode == WorkspaceExportMode::Migrate {
            let (ws, iso, node_quiesced) = s
                .portability
                .prepare_migrate_source_quiesce_and_pds(&lease, &req.workspace_id, req.auto_pause)
                .await?;
            let rb = if node_quiesced
                || matches!(
                    ws.status,
                    taskflow_proto::WorkspaceStatus::Active
                        | taskflow_proto::WorkspaceStatus::AwaitingInput
                ) {
                Some("PAUSED")
            } else {
                None
            };
            (iso, rb)
        } else {
            let ws = lease.get_workspace(&req.workspace_id).await?;
            if ws.status == taskflow_proto::WorkspaceStatus::Migrating {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{}' is currently MIGRATING",
                    req.workspace_id
                ))
                .into());
            }
            (true, None)
        };
        lease
            .freeze_workspace_for_federation_transfer(FreezeWorkspaceTransferInput {
                transfer_id: &transfer_id,
                side: "HUB",
                channel_session_id: &sid,
                peer_cluster_id: &mem_cid,
                direction: FederationWorkspaceTransferDirection::Distribute,
                source_workspace_id: &req.workspace_id,
                export_mode: req.export_mode,
                git_history_mode: req.git_history_mode,
                accompanied_assets_json: &accompanied_json,
                dependency_mapping_json: &dep_map_json,
                timeout_secs,
                rollback_status_override: rollback_override,
            })
            .await?;
        agent_iso
    };

    let mut built = match s
        .portability
        .build_export_bundle_artifact(&req.workspace_id, req.export_mode, req.git_history_mode)
        .await
    {
        Ok(b) => b,
        Err(err) => {
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .rollback_federation_workspace_transfer_source(
                        &transfer_id,
                        "HUB",
                        &format!("bundle build failed: {err}"),
                    )
                    .await;
                let _ = lease
                    .record_federation_operation_audit(
                        Some(&sid),
                        "WS_TRANSFER",
                        Some(&mem_cid),
                        None,
                        &format!(
                            "Distribute workspace '{}' failed during pack",
                            req.workspace_id
                        ),
                        &json!({ "transfer_id": transfer_id, "direction": "DISTRIBUTE" }),
                        "FAILED",
                        Some(&err.to_string()),
                    )
                    .await;
            }
            return Err(err.into());
        }
    };

    let bundle_sha256 = built.bundle_sha256.clone();
    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .update_federation_workspace_transfer_progress(
                &transfer_id,
                "HUB",
                UpdateWorkspaceTransferProgress {
                    phase: Some(FederationWorkspaceTransferPhase::Streaming),
                    bundle_sha256: Some(&bundle_sha256),
                    ..Default::default()
                },
            )
            .await;
    }

    let recv_opts = FederationWorkspaceReceiveOptions {
        id_strategy: req.id_strategy,
        target_workspace_id: req.target_workspace_id.clone(),
        target_owner_group: req.target_owner_group.clone(),
        allow_missing_required_creds_unbound: req.allow_missing_required_creds_unbound,
        dependency_mappings: dep_mappings,
        source_workspace_id: req.workspace_id.clone(),
        export_mode: req.export_mode,
        git_history_mode: req.git_history_mode,
    };
    let opts_b64 = BASE64_STANDARD.encode(
        serde_json::to_vec(&recv_opts)
            .map_err(|e| TaskFlowError::Internal(format!("encode receive options: {e}")))?,
    );
    let upload_res: TaskFlowResult<FederationWorkspaceReceiveWireResponse> = async {
        let mut file = tokio::fs::File::open(&built.path)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("open export bundle for upload: {e}")))?;
        let bundle_len = built.bundle_size;
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(8);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                match file.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx
                            .send(Ok(Bytes::copy_from_slice(&buf[..n])))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        break;
                    }
                }
            }
        });
        let client = FederationCoordinator::resolve_and_build_outbound_client_with_timeout(
            &endpoint,
            endpoint_policy,
            WORKSPACE_TRANSFER_REQUEST_TIMEOUT,
        )
        .await?;
        let url = format!("{endpoint}/api/v1/federation/member/channel/{sid}/workspaces/receive");
        let resp = client
            .post(&url)
            .header(FEDERATION_CHANNEL_AUTH_HEADER, &auth)
            .header(FEDERATION_TRANSFER_ID_HEADER, &transfer_id)
            .header(FEDERATION_BUNDLE_SHA256_HEADER, &bundle_sha256)
            .header(FEDERATION_APPLY_OPTIONS_HEADER, &opts_b64)
            .header(header::CONTENT_TYPE, "application/gzip")
            .header(header::CONTENT_LENGTH, bundle_len)
            .body(reqwest::Body::wrap_stream(ReceiverStream::new(rx)))
            .send()
            .await
            .map_err(|e| {
                TaskFlowError::Conflict(format!("failed streaming workspace bundle to member: {e}"))
            })?;
        decode_json_response(resp, "workspaces/receive").await
    }
    .await;
    built.temp_guard.disarm();
    let rm_path = built.path.clone();
    let _ = tokio::task::spawn_blocking(move || std::fs::remove_file(&rm_path)).await;

    let wire_resp = match upload_res {
        Ok(r) => r,
        Err(err) => {
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .rollback_federation_workspace_transfer_source(
                        &transfer_id,
                        "HUB",
                        &err.to_string(),
                    )
                    .await;
                let _ = lease
                    .record_federation_operation_audit(
                        Some(&sid),
                        "WS_TRANSFER",
                        Some(&mem_cid),
                        None,
                        &format!(
                            "Distribute workspace '{}' failed and rolled back",
                            req.workspace_id
                        ),
                        &json!({ "transfer_id": transfer_id, "direction": "DISTRIBUTE" }),
                        "FAILED",
                        Some(&err.to_string()),
                    )
                    .await;
            }
            return Err(err.into());
        }
    };
    if !wire_resp.bundle_sha256.is_empty() && wire_resp.bundle_sha256 != bundle_sha256 {
        let msg = format!(
            "member reported mismatched bundle_sha256 (expected {bundle_sha256}, got {})",
            wire_resp.bundle_sha256
        );
        if let Ok(lease) = s.repo_handle.acquire() {
            let _ = lease
                .rollback_federation_workspace_transfer_source(&transfer_id, "HUB", &msg)
                .await;
        }
        return Err(TaskFlowError::Conflict(msg).into());
    }

    let transfer = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let m = lease.get_federation_member(&member_id).await?;
        let (tr, _ws_st) = lease
            .commit_federation_workspace_transfer_source(
                &transfer_id,
                "HUB",
                Some(&m.name),
                Some(&wire_resp.target_workspace_id),
                Some(&bundle_sha256),
                "FEDERATION_DISTRIBUTE",
                agent_isolated,
            )
            .await?;
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "WS_TRANSFER",
                Some(&mem_cid),
                None,
                &format!(
                    "Distributed workspace '{}' -> '{}' ({})",
                    req.workspace_id,
                    wire_resp.target_workspace_id,
                    req.export_mode.as_str()
                ),
                &json!({
                    "transfer_id": transfer_id,
                    "direction": "DISTRIBUTE",
                    "source_workspace_id": req.workspace_id,
                    "target_workspace_id": wire_resp.target_workspace_id,
                    "accompanied_count": accompanied_assets.len(),
                }),
                "SUCCEEDED",
                None,
            )
            .await;
        tr
    };
    warnings.extend(wire_resp.warnings);
    if let Ok(cat) = s
        .federation
        .fetch_live_catalog_internal(&endpoint, endpoint_policy, &sid, &auth)
        .await
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let _ = lease
            .update_federation_member_sync_state(
                &member_id,
                None,
                None,
                None,
                Some(&cat),
                Some(None),
            )
            .await;
    }
    let member_summary = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let m = lease.get_federation_member(&member_id).await?;
        s.federation.enrich_member_summary(m).await
    };
    Ok(Json(FederationWorkspaceTransferExecuteResponse {
        transfer,
        target_workspace_id: wire_resp.target_workspace_id,
        target_workspace_status: wire_resp.target_workspace_status,
        id_remap: wire_resp.id_remap,
        accompanied_assets,
        pending_required_credentials: wire_resp.pending_required_credentials,
        ack_delivered: true,
        warnings,
        member: Some(member_summary),
    }))
}

pub(crate) async fn post_federation_hub_ws_absorb_execute(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(member_id): AxumPath<String>,
    Json(req): Json<FederationWorkspaceAbsorbExecuteRequest>,
) -> Result<Json<FederationWorkspaceTransferExecuteResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (preflight, creds) = build_hub_absorb_preflight_internal(
        &s,
        &member_id,
        &FederationWorkspaceTransferPreflightRequest {
            workspace_id: req.workspace_id.clone(),
            export_mode: req.export_mode,
            git_history_mode: req.git_history_mode,
        },
    )
    .await?;
    let endpoint = creds.endpoint_url;
    let endpoint_policy = creds.endpoint_policy;
    let sid = creds.channel_session_id;
    let mem_cid = creds.member_cluster_id;
    let auth = creds.auth_header;
    let hub_cluster_name = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_or_init_federation_config().await?.cluster_name
    };
    let mut warnings = preflight.warnings.clone();
    let mut dep_mappings = req.dependency_mappings.clone();
    for gap in &preflight.dependency_gaps {
        let auto_bind = matches!(
            gap.gap_status.as_str(),
            "BUILTIN_ALIGNED" | "ALREADY_LINKED"
        ) || (!req.accompany_missing_assets
            && gap.gap_status == "LINKED_PENDING_PUSH");
        if auto_bind && let Some(ref tid) = gap.suggested_target_ref_id {
            upsert_dep_mapping(&mut dep_mappings, gap.dep_key.clone(), tid.clone());
        }
    }

    if req.export_mode == WorkspaceExportMode::Migrate {
        if preflight.workspace_status == "MIGRATING" {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is currently MIGRATING",
                req.workspace_id
            ))
            .into());
        }
        if matches!(
            preflight.workspace_status.as_str(),
            "ACTIVE" | "AWAITING_INPUT"
        ) && !req.auto_pause
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is {}; pause first or pass auto_pause=true",
                req.workspace_id, preflight.workspace_status
            ))
            .into());
        }
    }
    let mut accompanied_assets = Vec::new();
    if req.accompany_missing_assets {
        let selections = build_accompany_selections(&preflight.dependency_gaps, &dep_mappings);
        if !selections.is_empty() {
            let acc_resp = execute_hub_absorb_assets(
                &s,
                &member_id,
                FederationAbsorbExecuteRequest {
                    selections,
                    include_referenced_credentials: true,
                    absorb_mode: req.accompany_absorb_mode,
                    conflict_resolutions: req.asset_conflict_resolutions.clone(),
                },
            )
            .await?;
            merge_accompanied_mappings(
                &preflight.dependency_gaps,
                &acc_resp.results,
                &mut dep_mappings,
            );
            accompanied_assets = acc_resp.results;
        }
    }

    let transfer_id = FederationCoordinator::short_id("FWAB");
    let timeout_secs = req
        .transfer_timeout_secs
        .unwrap_or(FEDERATION_DEFAULT_WS_TRANSFER_TIMEOUT_SECS)
        .clamp(
            FEDERATION_MIN_WS_TRANSFER_TIMEOUT_SECS,
            FEDERATION_MAX_WS_TRANSFER_TIMEOUT_SECS,
        );
    let accompanied_json =
        serde_json::to_string(&accompanied_assets).unwrap_or_else(|_| "[]".into());
    let dep_map_json = serde_json::to_string(&dep_mappings).unwrap_or_else(|_| "[]".into());
    {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .create_federation_workspace_transfer(CreateWorkspaceTransferInput {
                transfer_id: &transfer_id,
                side: "HUB",
                channel_session_id: &sid,
                peer_cluster_id: &mem_cid,
                direction: FederationWorkspaceTransferDirection::Absorb,
                source_workspace_id: &req.workspace_id,
                target_workspace_id: None,
                export_mode: req.export_mode,
                git_history_mode: req.git_history_mode,
                phase: FederationWorkspaceTransferPhase::Streaming,
                accompanied_assets_json: &accompanied_json,
                dependency_mapping_json: &dep_map_json,
                timeout_secs,
                staging_id: None,
            })
            .await?;
    }

    let client = FederationCoordinator::resolve_and_build_outbound_client_with_timeout(
        &endpoint,
        endpoint_policy,
        WORKSPACE_TRANSFER_REQUEST_TIMEOUT,
    )
    .await?;
    let url = format!("{endpoint}/api/v1/federation/member/channel/{sid}/workspaces/export");
    let export_resp = match client
        .post(&url)
        .header(FEDERATION_CHANNEL_AUTH_HEADER, &auth)
        .json(&FederationWorkspaceExportWireRequest {
            transfer_id: transfer_id.clone(),
            workspace_id: req.workspace_id.clone(),
            export_mode: req.export_mode,
            git_history_mode: req.git_history_mode,
            auto_pause: req.auto_pause,
            transfer_timeout_secs: Some(timeout_secs),
        })
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => {
            let msg = format!("failed calling member workspace export: {err}");
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .rollback_federation_workspace_transfer_source(&transfer_id, "HUB", &msg)
                    .await;
            }
            return Err(TaskFlowError::Conflict(msg).into());
        }
    };
    let status = export_resp.status();
    if status.is_redirection() {
        let msg = format!(
            "federation workspaces/export refused HTTP redirect ({status}) to prevent token leakage"
        );
        if let Ok(lease) = s.repo_handle.acquire() {
            let _ = lease
                .rollback_federation_workspace_transfer_source(&transfer_id, "HUB", &msg)
                .await;
        }
        return Err(TaskFlowError::Conflict(msg).into());
    }
    if !status.is_success() {
        let bytes = export_resp.bytes().await.unwrap_or_default();
        let parsed = serde_json::from_slice::<taskflow_proto::ApiErrorBody>(&bytes).ok();
        let code = parsed.as_ref().map(|e| e.code.clone());
        let msg = parsed
            .map(|e| e.message)
            .unwrap_or_else(|| String::from_utf8_lossy(&bytes).to_string());
        if let Ok(lease) = s.repo_handle.acquire() {
            let _ = lease
                .rollback_federation_workspace_transfer_source(&transfer_id, "HUB", &msg)
                .await;
        }
        return Err(TaskFlowError::from_http_status_and_body(
            status.as_u16(),
            code.as_deref(),
            format!("member workspaces/export failed: {msg}"),
        )
        .into());
    }

    let expected_sha = export_resp
        .headers()
        .get("x-taskflow-bundle-sha256")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let body_stream = export_resp
        .bytes_stream()
        .map(|chunk| chunk.map_err(std::io::Error::other));

    let inspect_res = s
        .portability
        .inspect_import(Body::from_stream(body_stream))
        .await;
    let inspect = match inspect_res {
        Ok(i) => i,
        Err(err) => {
            let _ = send_member_ws_transfer_ack(
                &endpoint,
                endpoint_policy,
                &sid,
                &auth,
                &transfer_id,
                &FederationWorkspaceTransferAckWireRequest {
                    decision: FederationWorkspaceTransferAckDecision::RolledBack,
                    target_workspace_id: None,
                    target_cluster_label: Some(hub_cluster_name),
                    bundle_sha256: expected_sha,
                    error_message: Some(err.to_string()),
                },
            )
            .await;
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .rollback_federation_workspace_transfer_source(
                        &transfer_id,
                        "HUB",
                        &err.to_string(),
                    )
                    .await;
                let _ = lease
                    .record_federation_operation_audit(
                        Some(&sid),
                        "WS_TRANSFER",
                        Some(&mem_cid),
                        None,
                        &format!(
                            "Absorb workspace '{}' inspect failed; rolled back",
                            req.workspace_id
                        ),
                        &json!({ "transfer_id": transfer_id, "direction": "ABSORB" }),
                        "FAILED",
                        Some(&err.to_string()),
                    )
                    .await;
            }
            return Err(err.into());
        }
    };
    let actual_sha = inspect.manifest.bundle_digest_sha256.clone();
    if let Some(ref exp) = expected_sha
        && exp != &actual_sha
    {
        let msg = format!("absorbed bundle checksum mismatch (expected {exp}, got {actual_sha})");
        let _ = s
            .portability
            .cancel_import_staging(&inspect.staging_id)
            .await;
        let _ = send_member_ws_transfer_ack(
            &endpoint,
            endpoint_policy,
            &sid,
            &auth,
            &transfer_id,
            &FederationWorkspaceTransferAckWireRequest {
                decision: FederationWorkspaceTransferAckDecision::RolledBack,
                target_workspace_id: None,
                target_cluster_label: Some(hub_cluster_name),
                bundle_sha256: Some(actual_sha),
                error_message: Some(msg.clone()),
            },
        )
        .await;
        if let Ok(lease) = s.repo_handle.acquire() {
            let _ = lease
                .rollback_federation_workspace_transfer_source(&transfer_id, "HUB", &msg)
                .await;
        }
        return Err(TaskFlowError::Conflict(msg).into());
    }

    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .update_federation_workspace_transfer_progress(
                &transfer_id,
                "HUB",
                UpdateWorkspaceTransferProgress {
                    bundle_sha256: Some(&actual_sha),
                    staging_id: Some(Some(&inspect.staging_id)),
                    ..Default::default()
                },
            )
            .await;
    }

    let apply_req = WorkspaceImportApplyRequest {
        target_workspace_id: req.target_workspace_id.clone(),
        target_owner_group: req.target_owner_group.clone(),
        id_strategy: req.id_strategy,
        dependency_mappings: dep_mappings,
        allow_missing_required_creds_unbound: req.allow_missing_required_creds_unbound,
    };
    let applied = match s
        .portability
        .apply_import_with_channel(&inspect.staging_id, apply_req, "FEDERATION_ABSORB")
        .await
    {
        Ok(a) => a,
        Err(err) => {
            let _ = s
                .portability
                .cancel_import_staging(&inspect.staging_id)
                .await;
            let _ = send_member_ws_transfer_ack(
                &endpoint,
                endpoint_policy,
                &sid,
                &auth,
                &transfer_id,
                &FederationWorkspaceTransferAckWireRequest {
                    decision: FederationWorkspaceTransferAckDecision::RolledBack,
                    target_workspace_id: None,
                    target_cluster_label: Some(hub_cluster_name),
                    bundle_sha256: Some(actual_sha),
                    error_message: Some(err.to_string()),
                },
            )
            .await;
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .rollback_federation_workspace_transfer_source(
                        &transfer_id,
                        "HUB",
                        &err.to_string(),
                    )
                    .await;
                let _ = lease
                    .record_federation_operation_audit(
                        Some(&sid),
                        "WS_TRANSFER",
                        Some(&mem_cid),
                        None,
                        &format!(
                            "Absorb workspace '{}' apply failed; rolled back",
                            req.workspace_id
                        ),
                        &json!({ "transfer_id": transfer_id, "direction": "ABSORB" }),
                        "FAILED",
                        Some(&err.to_string()),
                    )
                    .await;
            }
            return Err(err.into());
        }
    };

    let target_ws_id = applied.workspace.workspace_id.clone();
    let target_ws_status = applied.workspace.status.as_str().to_string();
    let ack_res = send_member_ws_transfer_ack(
        &endpoint,
        endpoint_policy,
        &sid,
        &auth,
        &transfer_id,
        &FederationWorkspaceTransferAckWireRequest {
            decision: FederationWorkspaceTransferAckDecision::Committed,
            target_workspace_id: Some(target_ws_id.clone()),
            target_cluster_label: Some(hub_cluster_name),
            bundle_sha256: Some(actual_sha.clone()),
            error_message: None,
        },
    )
    .await;
    let ack_delivered = ack_res.is_ok();
    let final_phase = if ack_delivered {
        FederationWorkspaceTransferPhase::Committed
    } else {
        if let Err(ref e) = ack_res {
            warnings.push(format!(
                "工作区已在主控导入成功，但向从属发送 COMMITTED Ack 失败（从属将在超时后自动解冻，请核对避免双活）：{e}"
            ));
        }
        FederationWorkspaceTransferPhase::AppliedPendingAck
    };
    let transfer = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ack_err = ack_res.err().map(|e| e.to_string());
        let tr = lease
            .update_federation_workspace_transfer_progress(
                &transfer_id,
                "HUB",
                UpdateWorkspaceTransferProgress {
                    phase: Some(final_phase),
                    bundle_sha256: Some(&actual_sha),
                    staging_id: Some(None),
                    target_workspace_id: Some(&target_ws_id),
                    last_error: Some(ack_err.as_deref()),
                    ..Default::default()
                },
            )
            .await?;
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "WS_TRANSFER",
                Some(&mem_cid),
                None,
                &format!(
                    "Absorbed workspace '{}' -> '{}' (ack_delivered={ack_delivered})",
                    req.workspace_id, target_ws_id
                ),
                &json!({
                    "transfer_id": transfer_id,
                    "direction": "ABSORB",
                    "source_workspace_id": req.workspace_id,
                    "target_workspace_id": target_ws_id,
                    "ack_delivered": ack_delivered,
                    "accompanied_count": accompanied_assets.len(),
                }),
                "SUCCEEDED",
                None,
            )
            .await;
        tr
    };
    warnings.extend(applied.warnings);
    if let Ok(cat) = s
        .federation
        .fetch_live_catalog_internal(&endpoint, endpoint_policy, &sid, &auth)
        .await
        && let Ok(lease) = s.repo_handle.acquire()
    {
        let _ = lease
            .update_federation_member_sync_state(
                &member_id,
                None,
                None,
                None,
                Some(&cat),
                Some(None),
            )
            .await;
    }
    let member_summary = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let m = lease.get_federation_member(&member_id).await?;
        s.federation.enrich_member_summary(m).await
    };
    Ok(Json(FederationWorkspaceTransferExecuteResponse {
        transfer,
        target_workspace_id: target_ws_id,
        target_workspace_status: target_ws_status,
        id_remap: applied.id_remap,
        accompanied_assets,
        pending_required_credentials: applied.pending_required_credentials,
        ack_delivered,
        warnings,
        member: Some(member_summary),
    }))
}

pub(crate) async fn list_federation_hub_workspace_transfers(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<FederationWorkspaceTransfersQuery>,
) -> Result<Json<Vec<FederationWorkspaceTransferRecord>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(
        lease.list_federation_workspace_transfers("HUB", &q).await?,
    ))
}

pub(crate) async fn post_federation_member_channel_ws_preflight(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath(sid): AxumPath<String>,
    Json(req): Json<FederationWorkspacePreflightWireRequest>,
) -> Result<Json<WorkspaceExportPreflightResponse>, AppHttpError> {
    let peer_ip = conn.0;
    s.federation
        .verify_member_channel_request(
            &sid,
            &headers,
            peer_ip,
            FederationTokenScope::allows_workspace_transfer,
            "workspaces/preflight (requires FULL_MIGRATE)",
        )
        .await?;
    Ok(Json(
        s.portability
            .preflight_export(
                &req.workspace_id,
                WorkspaceExportPreflightRequest {
                    export_mode: req.export_mode,
                    git_history_mode: req.git_history_mode,
                },
            )
            .await?,
    ))
}

pub(crate) async fn post_federation_member_channel_ws_export(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath(sid): AxumPath<String>,
    Json(req): Json<FederationWorkspaceExportWireRequest>,
) -> Result<Response, AppHttpError> {
    let peer_ip = conn.0;
    let (_member_cid, hub_cid, _scope) = s
        .federation
        .verify_member_channel_request(
            &sid,
            &headers,
            peer_ip,
            FederationTokenScope::allows_workspace_transfer,
            "workspaces/export (requires FULL_MIGRATE)",
        )
        .await?;
    let timeout_secs = req
        .transfer_timeout_secs
        .unwrap_or(FEDERATION_DEFAULT_WS_TRANSFER_TIMEOUT_SECS)
        .clamp(
            FEDERATION_MIN_WS_TRANSFER_TIMEOUT_SECS,
            FEDERATION_MAX_WS_TRANSFER_TIMEOUT_SECS,
        );
    {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        if req.export_mode == WorkspaceExportMode::Migrate {
            s.portability
                .wait_existing_pause_quiescing_public(&lease, &req.workspace_id)
                .await?;
        }
        let _dispatch_guard = if req.export_mode == WorkspaceExportMode::Migrate {
            Some(
                lease
                    .acquire_workspace_dispatch_lock(&req.workspace_id)
                    .await,
            )
        } else {
            None
        };
        let rollback_override = if req.export_mode == WorkspaceExportMode::Migrate {
            let (ws, _iso, node_quiesced) = s
                .portability
                .prepare_migrate_source_quiesce_and_pds(&lease, &req.workspace_id, req.auto_pause)
                .await?;
            if node_quiesced
                || matches!(
                    ws.status,
                    taskflow_proto::WorkspaceStatus::Active
                        | taskflow_proto::WorkspaceStatus::AwaitingInput
                )
            {
                Some("PAUSED")
            } else {
                None
            }
        } else {
            let ws = lease.get_workspace(&req.workspace_id).await?;
            if ws.status == taskflow_proto::WorkspaceStatus::Migrating {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{}' is currently MIGRATING",
                    req.workspace_id
                ))
                .into());
            }
            None
        };
        lease
            .freeze_workspace_for_federation_transfer(FreezeWorkspaceTransferInput {
                transfer_id: &req.transfer_id,
                side: "MEMBER",
                channel_session_id: &sid,
                peer_cluster_id: &hub_cid,
                direction: FederationWorkspaceTransferDirection::Absorb,
                source_workspace_id: &req.workspace_id,
                export_mode: req.export_mode,
                git_history_mode: req.git_history_mode,
                accompanied_assets_json: "[]",
                dependency_mapping_json: "[]",
                timeout_secs,
                rollback_status_override: rollback_override,
            })
            .await?;
    }

    let mut built = match s
        .portability
        .build_export_bundle_artifact(&req.workspace_id, req.export_mode, req.git_history_mode)
        .await
    {
        Ok(b) => b,
        Err(err) => {
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .rollback_federation_workspace_transfer_source(
                        &req.transfer_id,
                        "MEMBER",
                        &format!("member bundle build failed: {err}"),
                    )
                    .await;
            }
            return Err(err.into());
        }
    };
    let bundle_sha256 = built.bundle_sha256.clone();
    let bundle_size = built.bundle_size;
    let next_phase = if req.export_mode == WorkspaceExportMode::Migrate {
        FederationWorkspaceTransferPhase::AppliedPendingAck
    } else {
        FederationWorkspaceTransferPhase::Committed
    };
    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .update_federation_workspace_transfer_progress(
                &req.transfer_id,
                "MEMBER",
                UpdateWorkspaceTransferProgress {
                    phase: Some(next_phase),
                    bundle_sha256: Some(&bundle_sha256),
                    ..Default::default()
                },
            )
            .await;
    }

    let bundle_path = built.path.clone();
    let mut file = match tokio::fs::File::open(&bundle_path).await {
        Ok(f) => f,
        Err(e) => {
            let msg = format!("reopen member bundle for stream: {e}");
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .rollback_federation_workspace_transfer_source(&req.transfer_id, "MEMBER", &msg)
                    .await;
            }
            return Err(TaskFlowError::Internal(msg).into());
        }
    };
    built.temp_guard.disarm();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(8);
    tokio::spawn(async move {
        let _cleanup = TempPathGuard::new(bundle_path);
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match file.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    if tx
                        .send(Ok(Bytes::copy_from_slice(&buf[..n])))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Err(err) => {
                    let _ = tx.send(Err(err)).await;
                    break;
                }
            }
        }
    });
    let mut resp = Response::new(Body::from_stream(ReceiverStream::new(rx)));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/gzip"),
    );
    resp.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&bundle_size.to_string())
            .unwrap_or_else(|_| HeaderValue::from_static("0")),
    );
    if let Ok(hv) = HeaderValue::from_str(&bundle_sha256) {
        resp.headers_mut().insert("x-taskflow-bundle-sha256", hv);
    }
    if let Ok(hv) = HeaderValue::from_str(&req.transfer_id) {
        resp.headers_mut().insert(FEDERATION_TRANSFER_ID_HEADER, hv);
    }
    Ok(resp)
}

pub(crate) async fn post_federation_member_channel_ws_receive(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath(sid): AxumPath<String>,
    body: Body,
) -> Result<Json<FederationWorkspaceReceiveWireResponse>, AppHttpError> {
    let peer_ip = conn.0;
    let (_member_cid, hub_cid, _scope) = s
        .federation
        .verify_member_channel_request(
            &sid,
            &headers,
            peer_ip,
            FederationTokenScope::allows_workspace_transfer,
            "workspaces/receive (requires FULL_MIGRATE)",
        )
        .await?;
    let transfer_id = headers
        .get(FEDERATION_TRANSFER_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| FederationCoordinator::short_id("FWRC"));
    let expected_sha = headers
        .get(FEDERATION_BUNDLE_SHA256_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let opts_b64 = headers
        .get(FEDERATION_APPLY_OPTIONS_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            TaskFlowError::InvalidRequest("missing x-federation-apply-options-b64 header".into())
        })?;
    let opts_bytes = BASE64_STANDARD.decode(opts_b64).map_err(|e| {
        TaskFlowError::InvalidRequest(format!("invalid base64 apply options header: {e}"))
    })?;
    let opts: FederationWorkspaceReceiveOptions = serde_json::from_slice(&opts_bytes)
        .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid apply options JSON: {e}")))?;

    let inspect = s.portability.inspect_import(body).await?;
    let actual_sha = inspect.manifest.bundle_digest_sha256.clone();
    if let Some(ref exp) = expected_sha
        && exp != &actual_sha
    {
        let _ = s
            .portability
            .cancel_import_staging(&inspect.staging_id)
            .await;
        return Err(TaskFlowError::InvalidRequest(format!(
            "received bundle checksum mismatch (expected {exp}, got {actual_sha})"
        ))
        .into());
    }
    let dep_map_json =
        serde_json::to_string(&opts.dependency_mappings).unwrap_or_else(|_| "[]".into());
    let create_res = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .create_federation_workspace_transfer(CreateWorkspaceTransferInput {
                transfer_id: &transfer_id,
                side: "MEMBER",
                channel_session_id: &sid,
                peer_cluster_id: &hub_cid,
                direction: FederationWorkspaceTransferDirection::Distribute,
                source_workspace_id: &opts.source_workspace_id,
                target_workspace_id: None,
                export_mode: opts.export_mode,
                git_history_mode: opts.git_history_mode,
                phase: FederationWorkspaceTransferPhase::Streaming,
                accompanied_assets_json: "[]",
                dependency_mapping_json: &dep_map_json,
                timeout_secs: FEDERATION_DEFAULT_WS_TRANSFER_TIMEOUT_SECS,
                staging_id: Some(&inspect.staging_id),
            })
            .await
    };
    if let Err(err) = create_res {
        let _ = s
            .portability
            .cancel_import_staging(&inspect.staging_id)
            .await;
        return Err(err.into());
    }

    let apply_req = WorkspaceImportApplyRequest {
        target_workspace_id: opts.target_workspace_id,
        target_owner_group: opts.target_owner_group,
        id_strategy: opts.id_strategy,
        dependency_mappings: opts.dependency_mappings,
        allow_missing_required_creds_unbound: opts.allow_missing_required_creds_unbound,
    };
    let applied = match s
        .portability
        .apply_import_with_channel(&inspect.staging_id, apply_req, "FEDERATION_DISTRIBUTE")
        .await
    {
        Ok(a) => a,
        Err(err) => {
            let _ = s
                .portability
                .cancel_import_staging(&inspect.staging_id)
                .await;
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .update_federation_workspace_transfer_progress(
                        &transfer_id,
                        "MEMBER",
                        UpdateWorkspaceTransferProgress {
                            phase: Some(FederationWorkspaceTransferPhase::Failed),
                            bundle_sha256: Some(&actual_sha),
                            staging_id: Some(None),
                            last_error: Some(Some(&err.to_string())),
                            ..Default::default()
                        },
                    )
                    .await;
                let _ = lease
                    .record_federation_operation_audit(
                        Some(&sid),
                        "WS_TRANSFER",
                        Some(&hub_cid),
                        None,
                        &format!(
                            "Receive workspace '{}' from hub failed",
                            opts.source_workspace_id
                        ),
                        &json!({ "transfer_id": transfer_id, "direction": "DISTRIBUTE" }),
                        "FAILED",
                        Some(&err.to_string()),
                    )
                    .await;
            }
            return Err(err.into());
        }
    };
    let target_ws_id = applied.workspace.workspace_id.clone();
    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .update_federation_workspace_transfer_progress(
                &transfer_id,
                "MEMBER",
                UpdateWorkspaceTransferProgress {
                    phase: Some(FederationWorkspaceTransferPhase::Committed),
                    bundle_sha256: Some(&actual_sha),
                    staging_id: Some(None),
                    target_workspace_id: Some(&target_ws_id),
                    last_error: Some(None),
                    ..Default::default()
                },
            )
            .await;
        let _ = lease
            .record_federation_operation_audit(
                Some(&sid),
                "WS_TRANSFER",
                Some(&hub_cid),
                None,
                &format!(
                    "Received workspace '{}' -> '{}' from hub",
                    opts.source_workspace_id, target_ws_id
                ),
                &json!({
                    "transfer_id": transfer_id,
                    "direction": "DISTRIBUTE",
                    "target_workspace_id": target_ws_id,
                }),
                "SUCCEEDED",
                None,
            )
            .await;
    }
    Ok(Json(FederationWorkspaceReceiveWireResponse {
        transfer_id,
        target_workspace_id: target_ws_id,
        target_workspace_status: applied.workspace.status.as_str().to_string(),
        id_remap: applied.id_remap,
        pending_required_credentials: applied.pending_required_credentials,
        warnings: applied.warnings,
        bundle_sha256: actual_sha,
    }))
}

pub(crate) async fn post_federation_member_channel_ws_transfer_ack(
    State(s): State<HttpState>,
    conn: OptPeerIp,
    headers: HeaderMap,
    AxumPath((sid, tid)): AxumPath<(String, String)>,
    Json(req): Json<FederationWorkspaceTransferAckWireRequest>,
) -> Result<Json<FederationWorkspaceTransferAckWireResponse>, AppHttpError> {
    let peer_ip = conn.0;
    let (_member_cid, hub_cid, _scope) = s
        .federation
        .verify_member_channel_request(
            &sid,
            &headers,
            peer_ip,
            FederationTokenScope::allows_workspace_transfer,
            "transfers/ack (requires FULL_MIGRATE)",
        )
        .await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let existing = lease
        .get_federation_workspace_transfer("MEMBER", &tid)
        .await?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!("member workspace transfer '{tid}' not found"))
        })?;
    if existing.channel_session_id != sid || existing.peer_cluster_id != hub_cid {
        return Err(TaskFlowError::Forbidden(
            "transfer ack does not match the active channel session or hub cluster".into(),
        )
        .into());
    }
    let (updated, ws_status) = match req.decision {
        FederationWorkspaceTransferAckDecision::Committed => {
            let clear_node_binding = match lease.get_workspace(&existing.source_workspace_id).await
            {
                Ok(w) => match w.assigned_node_id {
                    None => true,
                    Some(nid) => match lease.get_node(&nid).await {
                        Err(_) => true,
                        Ok(nv) => {
                            taskflow_proto::is_sim_endpoint(&nv.node.endpoint)
                                || (nv.node.admin_status == taskflow_proto::NodeAdminStatus::Online
                                    && nv.node.health_status
                                        != taskflow_proto::NodeHealthStatus::Unreachable
                                    && s.transport.is_tunnel_connected(&nid).await)
                        }
                    },
                },
                Err(_) => true,
            };
            let res = lease
                .commit_federation_workspace_transfer_source(
                    &tid,
                    "MEMBER",
                    req.target_cluster_label.as_deref(),
                    req.target_workspace_id.as_deref(),
                    req.bundle_sha256.as_deref(),
                    "FEDERATION_ABSORB",
                    clear_node_binding,
                )
                .await?;
            let _ = lease
                .record_federation_operation_audit(
                    Some(&sid),
                    "WS_TRANSFER",
                    Some(&hub_cid),
                    None,
                    &format!(
                        "Committed absorb ack for '{}' -> paused",
                        existing.source_workspace_id
                    ),
                    &json!({ "transfer_id": tid, "decision": "COMMITTED" }),
                    "SUCCEEDED",
                    None,
                )
                .await;
            res
        }
        FederationWorkspaceTransferAckDecision::RolledBack => {
            let reason = req
                .error_message
                .as_deref()
                .unwrap_or("hub reported absorb failure; rolled back");
            let res = lease
                .rollback_federation_workspace_transfer_source(&tid, "MEMBER", reason)
                .await?;
            let _ = lease
                .record_federation_operation_audit(
                    Some(&sid),
                    "WS_TRANSFER",
                    Some(&hub_cid),
                    None,
                    &format!(
                        "Rolled back absorb ack for '{}'; restored {}",
                        existing.source_workspace_id, res.1
                    ),
                    &json!({ "transfer_id": tid, "decision": "ROLLED_BACK" }),
                    "SUCCEEDED",
                    Some(reason),
                )
                .await;
            res
        }
    };
    Ok(Json(FederationWorkspaceTransferAckWireResponse {
        transfer_id: updated.transfer_id,
        phase: updated.phase,
        source_workspace_id: updated.source_workspace_id,
        source_workspace_status: ws_status,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    #[test]
    fn url_ssrf_and_cidr_validation() {
        let default_policy = MemberEndpointPolicy::default();
        let http_only = MemberEndpointPolicy {
            allow_insecure_http: true,
            allow_insecure_loopback: false,
        };
        let loopback_only = MemberEndpointPolicy {
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        };
        let both = MemberEndpointPolicy {
            allow_insecure_http: true,
            allow_insecure_loopback: true,
        };

        // HTTPS default and loopback
        assert!(
            validate_member_endpoint_url("https://member.internal:19080", default_policy).is_ok()
        );
        assert!(validate_member_endpoint_url("https://127.0.0.1:19080", default_policy).is_err());
        assert!(validate_member_endpoint_url("https://127.0.0.1:19080", http_only).is_err());
        assert!(validate_member_endpoint_url("https://127.0.0.1:19080", loopback_only).is_ok());

        // Non-loopback HTTP requires explicit allow_insecure_http=true
        assert!(
            validate_member_endpoint_url("http://member.internal:19080", default_policy).is_err()
        );
        assert!(
            validate_member_endpoint_url("http://member.internal:19080", loopback_only).is_err()
        );
        assert!(validate_member_endpoint_url("http://member.internal:19080", http_only).is_ok());
        assert!(
            validate_member_endpoint_url("http://192.168.11.186:8080", default_policy).is_err()
        );
        assert!(validate_member_endpoint_url("http://192.168.11.186:8080", loopback_only).is_err());
        assert!(validate_member_endpoint_url("http://192.168.11.186:8080", http_only).is_ok());

        // Loopback HTTP still requires allow_insecure_loopback=true even when allow_insecure_http=true
        assert!(validate_member_endpoint_url("http://127.0.0.1:19080", default_policy).is_err());
        assert!(validate_member_endpoint_url("http://127.0.0.1:19080", http_only).is_err());
        assert!(validate_member_endpoint_url("http://localhost:19080", http_only).is_err());
        assert!(validate_member_endpoint_url("http://localhost.:19080", http_only).is_err());
        assert!(validate_member_endpoint_url("http://[::1]:19080", http_only).is_err());
        assert!(validate_member_endpoint_url("http://127.0.0.1:19080", loopback_only).is_ok());
        assert!(validate_member_endpoint_url("http://localhost.:19080", loopback_only).is_ok());

        // Metadata / unspecified / credentials / query / fragment stay blocked even with both flags
        assert!(validate_member_endpoint_url("http://169.254.169.254/latest", both).is_err());
        assert!(validate_member_endpoint_url("https://0.0.0.0:19080", both).is_err());
        assert!(validate_member_endpoint_url("https://user:pass@member.example", both).is_err());
        assert!(validate_member_endpoint_url("https://member.example?foo=bar", both).is_err());
        assert!(validate_member_endpoint_url("https://member.example#frag", both).is_err());

        // Illegal schemes stay rejected even when both flags are true
        for bad_scheme_url in [
            "ftp://member.internal:21",
            "file:///etc/passwd",
            "ws://member.internal:19080",
            "wss://member.internal:19080",
            "gopher://member.internal:70",
        ] {
            assert!(
                validate_member_endpoint_url(bad_scheme_url, both).is_err(),
                "must reject {bad_scheme_url}"
            );
        }

        assert!(ip_allowed_by_cidrs(
            Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1))),
            &["127.0.0.0/8".into()]
        ));
        assert!(!ip_allowed_by_cidrs(
            Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))),
            &["127.0.0.0/8".into()]
        ));
        assert!(ip_allowed_by_cidrs(
            Some(IpAddr::V6(Ipv6Addr::new(
                0, 0, 0, 0, 0, 0xffff, 0x7f00, 0x0001
            ))),
            &["127.0.0.1/32".into()]
        ));
        assert!(!ip_allowed_by_cidrs(None, &["127.0.0.1/32".into()]));

        // [F-01] IPv4-mapped IPv6 CIDR normalization & shift-overflow protection
        assert!(ip_allowed_by_cidrs(
            Some(IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3))),
            &["::ffff:10.0.0.0/104".into()]
        ));
        assert!(!ip_allowed_by_cidrs(
            Some(IpAddr::V4(Ipv4Addr::new(11, 1, 2, 3))),
            &["::ffff:10.0.0.0/104".into()]
        ));
        assert!(ip_allowed_by_cidrs(
            Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1))),
            &["::ffff:127.0.0.1/128".into()]
        ));
        assert!(!ip_allowed_by_cidrs(
            Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))),
            &["::ffff:127.0.0.1/128".into()]
        ));
        assert!(ip_allowed_by_cidrs(
            Some(IpAddr::V6(Ipv6Addr::new(
                0, 0, 0, 0, 0, 0xffff, 0x0a02, 0x0304
            ))),
            &["::ffff:10.0.0.0/64".into()]
        ));
        assert!(ip_allowed_by_cidrs(
            Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1))),
            &["0.0.0.0/0".into()]
        ));
        assert!(ip_allowed_by_cidrs(
            Some(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            &["::/0".into()]
        ));
        assert!(parse_cidr("::ffff:10.0.0.0/129").is_err());
        assert!(parse_cidr("10.0.0.0/33").is_err());
        assert!(ip_allowed_by_cidrs(
            Some(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            &["::1/128".into()]
        ));

        // [F-02] Extra metadata IP / broadcast / metadata hostname checks
        assert!(validate_member_endpoint_url("http://100.100.100.200/latest", both).is_err());
        assert!(validate_member_endpoint_url("https://255.255.255.255:19080", both).is_err());
        assert!(validate_member_endpoint_url("http://[::ffff:100.100.100.200]/", both).is_err());
        assert!(
            validate_member_endpoint_url("https://metadata.google.internal/computeMetadata", both)
                .is_err()
        );
        assert!(
            validate_member_endpoint_url("https://foo.metadata.google.internal/latest", both)
                .is_err()
        );
    }

    #[tokio::test]
    async fn outbound_dns_pinning_and_http_policy() {
        let default_policy = MemberEndpointPolicy::default();
        let http_only = MemberEndpointPolicy {
            allow_insecure_http: true,
            allow_insecure_loopback: false,
        };
        let res = FederationCoordinator::resolve_and_build_outbound_client(
            "https://localhost:19080",
            default_policy,
        )
        .await;
        assert!(
            res.is_err(),
            "localhost must be blocked when allow_insecure_loopback=false"
        );
        let http_localhost = FederationCoordinator::resolve_and_build_outbound_client(
            "http://localhost:19080",
            http_only,
        )
        .await;
        assert!(
            http_localhost.is_err(),
            "http://localhost must still be blocked when allow_insecure_http=true and allow_insecure_loopback=false"
        );
        assert!(
            FederationCoordinator::resolve_and_build_outbound_client(
                "http://192.168.11.186:8080",
                default_policy,
            )
            .await
            .is_err(),
            "non-loopback http must be rejected by default"
        );
        assert!(
            FederationCoordinator::resolve_and_build_outbound_client(
                "http://192.168.11.186:8080",
                http_only,
            )
            .await
            .is_ok(),
            "non-loopback http must be allowed with allow_insecure_http=true"
        );
        assert!(
            FederationCoordinator::resolve_and_build_outbound_client(
                "https://192.168.11.186:8443",
                default_policy,
            )
            .await
            .is_ok(),
            "https must remain allowed by default"
        );
    }
}
