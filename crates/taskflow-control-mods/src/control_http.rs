use crate::{
    agent_transport::AgentTransport,
    agent_tunnel::AgentTunnelHub,
    builtin_git::{BuiltinGitService, WorkspaceFileOp},
    hosting_proxy::{
        ConsumeTicketMsg, HOSTING_PROXY_CONSUME_TICKET, HOSTING_PROXY_INPUT,
        HOSTING_PROXY_ISSUE_TICKET, HOSTING_PROXY_RUNTIME, HOSTING_PROXY_STREAM, IssueTicketMsg,
        ProxyInputMsg, ProxyRuntimeMsg, ProxyStreamMsg, ProxyStreamResponseSlot,
    },
    messages::{
        DeliveryStateMutation, MigrationExecuteMsg, NodeHeartbeatMsg, NodePatchMsg,
        NodeRegisterMsg, RuntimeHealthSlot, TaskItemActionMsg, WorkspaceActionMsg,
        WorkspaceContextMutateMsg, WorkspaceCreateMsg, WorkspaceDeleteMsg,
        WorkspaceDispatchNextMsg, WorkspaceFlushDeliveryMdMsg, WorkspaceFlushDeliveryMdResult,
        WorkspaceProposalsMsg, WorkspaceReattachIdleMsg, WorkspaceReclaimSubsessionsMsg,
        WorkspaceReportMsg, WorkspaceSchedulableEvent, WorkspaceStateCommitMsg, decode_reply,
        map_hub_err,
    },
    state_ledger::{
        CONTROL_WORKSPACES_CONTEXT_MUTATE, CONTROL_WORKSPACES_CREATE, CONTROL_WORKSPACES_DELETE,
        CONTROL_WORKSPACES_DISPATCH_NEXT, CONTROL_WORKSPACES_FLUSH_DELIVERY_MD,
        CONTROL_WORKSPACES_REATTACH_IDLE, CONTROL_WORKSPACES_RECLAIM_SUBSESSIONS, DispatchAttempt,
        apply_acp_driver_config_patch, dispatch_next_runnable_item_unlocked,
        is_recoverable_send_turn_conflict, is_transient_checkpoint_or_archive_conflict,
    },
    update_coordinator::{
        UpdateCoordinator, UpdateCoordinatorConfig, validate_path_segment, validate_version_segment,
    },
};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path, Query, State, ws::WebSocketUpgrade},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post, put},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use futures_util::stream::try_unfold;
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::SeekFrom,
    net::SocketAddr,
    num::NonZeroUsize,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use taskflow_proto::{
    AcpPermissionMode, AgentUploadChatAttachmentItem, AgentUploadChatAttachmentsRequest,
    ApiErrorBody, AuthoritativeWorkspaceState, BatchNodeUpdateRequest, BatchNodeUpdateResponse,
    BatchWorkspaceFilesRequest, CancelUpdateJobResponse, CleanWorkspaceTmpResponse,
    ClusterAgentProfileView, ClusterAgentProfilesResponse, CommitReason,
    CommitWorkspaceStateRequest, ContextInspectorQuery, ContextInspectorResponse,
    ContextRefreshApplyRequest, ContextRefreshApplyResponse, ContextRefreshPreviewRequest,
    ContextRefreshPreviewResponse, ControlRefreshNodeProfilesResponse, CreateCredentialRequest,
    CreateGovernanceProfileRequest, CreateManagedSubsessionRequest,
    CreateManagedSubsessionResponse, CreateNodeRequest, CreateSharedResourceRequest,
    CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceFileShareRequest,
    CreateWorkspaceFileShareResponse, CreateWorkspaceRequest, CredentialListQuery,
    CredentialReferencesResponse, CredentialSummary, DEFAULT_FILE_SHARE_TTL_SECS,
    DataRepoRuntimeState, DataRepoStatusSummary, DataRepoSyncPolicy, DataStoreLayoutMode,
    DeleteSharedResourceResponse, DeleteWorkspaceFileQuery, DeleteWorkspaceQueuedTurnResponse,
    DispatchWorkspaceFilesRequest, EffectiveGovernancePolicy, ExecuteWorkspaceItemRequest,
    ExecutionDriverMode, GcWorkspaceRequest, GitRemoteSyncState, GitRepoScope, GitRepoSource,
    GitStatusSource, GovernanceProfile, GovernanceProfileDetailResponse,
    GovernanceProfileMutationResponse, GuardEnforcementMode, HarvestAuditCheckItem,
    HarvestAuditLevel, HarvestAuditQuery, HostedWorkspaceSnapshot, HostingMode,
    ListManagedSubsessionsResponse, ListWorkspaceFileSharesQuery, ListWorkspaceFileSharesResponse,
    ListWorkspaceQueuedTurnsResponse, MAX_FILE_SHARE_TTL_SECS,
    MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES, MAX_QUEUED_TURN_PROMPT_BYTES, MIN_FILE_SHARE_TTL_SECS,
    ManagedSubsessionReviewDecision, ManagedSubsessionStatus, MigrateWorkspaceRequest,
    MigrationMode, MigrationOrder, MkdirWorkspaceFileRequest, NamedDataRepoStatusSummary,
    NamedRepoGitStatus, NodeAdminStatus, NodeHealthStatus, NodeHeartbeatRequest,
    NodeHeartbeatResponse, PatchCredentialRequest, PatchNodeRequest, PatchSharedResourceRequest,
    PatchTaskItemRequest, PatchWorkTaskRequest, PatchWorkspaceRequest, PreflightCommandCheckItem,
    PreflightToolsRequest, PreflightToolsResponse, PreviewEffectiveGovernanceRequest,
    PreviewEffectiveGovernanceResponse, PreviewWorkspaceResourcesRequest, ProcessDataStoreConfig,
    PromoteGovernanceLessonRequest, PromoteGovernanceLessonResponse,
    PromoteWorkspaceQueuedTurnDeliveryMode, PromoteWorkspaceQueuedTurnRequest,
    PromoteWorkspaceQueuedTurnResponse, PublicFileShareAccessQuery, PushDataRepoRequest,
    PushDataRepoResponse, PutWorkspaceFileContentRequest, PutWorkspaceGovernanceBindingsRequest,
    PutWorkspaceGovernanceBindingsResponse, PutWorkspaceResourcesRequest,
    ReclaimWorkspaceSubsessionsRequest, ReclaimWorkspaceSubsessionsResponse,
    RefreshDataRepoRequest, RefreshDataRepoResponse, RefreshNodeProfilesRequest,
    RefreshNodeProfilesResponse, ReleaseManifest, RenameWorkspaceFileRequest, RepoGitStatus,
    ReportWorkspaceStatusRequest, ReviewManagedSubsessionRequest, ReviewManagedSubsessionResponse,
    RotateCredentialRequest, RotateCredentialResponse, RunWorkspaceGuardsApiRequest,
    RunWorkspaceGuardsRequest, RunWorkspaceGuardsResponse, RuntimeSnapshotQuery, SessionMode,
    SessionUpdateRecord, SharedResource, SharedResourceListQuery, SharedResourceMutationResponse,
    SharedResourceReferencesResponse, StreamTicketResponse, SubmitProposalsRequest,
    SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, SyncDataRepoConfigRequest,
    SyncDataRepoConfigResponse, SyncDeliveryStateRequest, SyncDeliveryStateResponse,
    SyncWorkspaceFilesRequest, SyncWorkspaceFilesResponse, SyncWorkspaceMetadataRequest,
    SyncWorkspaceMetadataResponse, SyncWorkspaceResourcesApiRequest, TaskFlowError, TaskItem,
    TaskItemAction, TaskItemActionRequest, TaskItemStatus, TaskPriority,
    ToggleGovernanceProfileRequest, TriggerControlUpdateRequest, TriggerNodeUpdateRequest,
    TurnAttachmentRef, UpdateCheckRequest, UpdateGovernanceProfileRequest, UpdateJob, UpdateRole,
    UpdateRollout, UpdateStatusResponse, UploadChatAttachmentsResponse,
    UpsertWorkspaceContextFilesRequest, WorkTask, WorkerNodeView, Workspace,
    WorkspaceAcpProfileOptionsRequest, WorkspaceAcpProfileOptionsResponse, WorkspaceAction,
    WorkspaceActionRequest, WorkspaceContextFile, WorkspaceDetailResponse,
    WorkspaceFileConflictResponse, WorkspaceFileContentQuery, WorkspaceFileContentResponse,
    WorkspaceFileDownloadQuery, WorkspaceFileEntry, WorkspaceFileMutationResponse,
    WorkspaceFileScope, WorkspaceFileSearchQuery, WorkspaceFileSearchResponse,
    WorkspaceFileShareSummary, WorkspaceFileSource, WorkspaceFileTreeQuery,
    WorkspaceFileTreeResponse, WorkspaceFileZone, WorkspaceGitDiffFileQuery,
    WorkspaceGitDiffFileResponse, WorkspaceGitDiffFilesQuery, WorkspaceGitDiffFilesResponse,
    WorkspaceGitStatusQuery, WorkspaceGitStatusResponse, WorkspaceGovernanceResponse,
    WorkspaceHarvestAuditReport, WorkspaceInputAck, WorkspaceInputCommand, WorkspaceInputPayload,
    WorkspaceListQuery, WorkspaceRecoveryContextResponse, WorkspaceResourcesView,
    WorkspaceSessionHistoryResponse, WorkspaceStatus, WorkspaceStorageCleanupApplyRequest,
    WorkspaceStorageCleanupApplyResponse, WorkspaceStorageCleanupPreviewResponse,
    WorkspaceTmpStatsResponse, build_content_disposition_attachment,
    build_content_disposition_inline, classify_workspace_file_zone, decode_bounded_utf8_preview,
    detect_is_binary, guess_mime_type, is_ephemeral_subsession_key, is_review_subsession_key,
    normalize_and_validate_dir_path, normalize_and_validate_workspace_file_path,
    normalize_tunnel_control_base_url, resolve_preview_mode_and_limit,
    sanitize_git_url_for_display, sanitize_session_key,
    topics::{
        CONTROL_ITEMS_ACTION, CONTROL_NODES_HEARTBEAT, CONTROL_NODES_PATCH, CONTROL_NODES_REGISTER,
        CONTROL_PROPOSALS_SUBMIT, CONTROL_WORKSPACES_ACTION, CONTROL_WORKSPACES_REPORT,
        CONTROL_WORKSPACES_STATE_COMMIT, MIGRATION_EXECUTE, WORKSPACE_SCHEDULABLE,
    },
    validate_process_data_store_config, validate_turn_attachments,
};
use taskflow_storage::{
    CreateWorkspaceFileShareInput, EnqueueWorkspaceQueuedTurnInput, TaskFlowRepo,
    hash_file_share_token,
};
use taskflow_updater::RestartTrigger;
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt},
    net::TcpSocket,
};
use tower_http::{cors::CorsLayer, services::ServeDir};

/// Wait budget for `CONTROL_WORKSPACES_ACTION` Start/Resume (exceeds `state_ledger` 1230s,
/// `agent_rpc` 1200s, and `GIT_CLONE_TIMEOUT` 900s to prevent premature DB rollback split-brain).
const WORKSPACE_START_RESUME_ACTION_WAIT_TIMEOUT: Duration = Duration::from_secs(1245);

#[derive(Debug, Clone, Deserialize)]
pub struct ControlHttpConfig {
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
    #[serde(default = "default_enable_ui")]
    pub enable_ui: bool,
    #[serde(default)]
    pub frontend_dir: Option<String>,
    #[serde(default)]
    pub admin_api_token: String,
    #[serde(default)]
    pub cluster_token: String,
    #[serde(default)]
    pub control_advertise_url: Option<String>,
    #[serde(default)]
    pub draft_attachments_dir: Option<String>,
    #[serde(default)]
    pub update: UpdateCoordinatorConfig,
}

fn default_listen_addr() -> String {
    "0.0.0.0:8080".to_string()
}

fn default_enable_ui() -> bool {
    true
}

impl Default for ControlHttpConfig {
    fn default() -> Self {
        Self {
            listen_addr: default_listen_addr(),
            enable_ui: default_enable_ui(),
            frontend_dir: None,
            admin_api_token: String::new(),
            cluster_token: String::new(),
            control_advertise_url: None,
            draft_attachments_dir: None,
            update: UpdateCoordinatorConfig::default(),
        }
    }
}

pub fn control_http_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("control-http"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
        ComponentRef::initiator("builtin-git"),
        ComponentRef::initiator("agent-tunnel"),
        ComponentRef::module("node-registry"),
        ComponentRef::module("state-ledger"),
        ComponentRef::module("migration-orchestrator"),
        ComponentRef::module("hosting-proxy"),
    ];
    desc.execution = ExecutionPolicy::Concurrent {
        max_in_flight: NonZeroUsize::new(256).expect("non-zero"),
    };
    desc.failure = FailurePolicy::FailFast;
    desc
}

pub struct ControlHttpFactory {
    pub bound_addr: Arc<Mutex<Option<SocketAddr>>>,
    pub runtime_health: RuntimeHealthSlot,
    pub hosting_mode: HostingMode,
    pub service_name: Option<String>,
    pub restart_trigger: Arc<RestartTrigger>,
}

impl ControlHttpFactory {
    pub fn new(runtime_health: RuntimeHealthSlot) -> Self {
        Self {
            bound_addr: Arc::new(Mutex::new(None)),
            runtime_health,
            hosting_mode: HostingMode::Manual,
            service_name: None,
            restart_trigger: Arc::new(RestartTrigger::new()),
        }
    }

    pub fn with_update_runtime(
        mut self,
        hosting_mode: HostingMode,
        service_name: Option<String>,
        restart_trigger: Arc<RestartTrigger>,
    ) -> Self {
        self.hosting_mode = hosting_mode;
        self.service_name = service_name;
        self.restart_trigger = restart_trigger;
        self
    }
}

impl ModuleFactory for ControlHttpFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        control_http_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let cfg: ControlHttpConfig = serde_json::from_value(config.clone()).map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid control-http config: {e}"))
        })?;
        cfg.listen_addr.parse::<SocketAddr>().map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid listen_addr {}: {e}", cfg.listen_addr))
        })?;
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let mut cfg = if config.is_null() {
            ControlHttpConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid control-http config: {e}"))
            })?
        };
        if cfg.update.cluster_token.is_empty() && !cfg.cluster_token.is_empty() {
            cfg.update.cluster_token = cfg.cluster_token.clone();
        }
        if cfg.update.control_advertise_url.is_none() {
            cfg.update.control_advertise_url = cfg.control_advertise_url.clone();
        }

        let coord = UpdateCoordinator::new(
            cfg.update.clone(),
            self.hosting_mode,
            self.service_name.clone(),
            self.restart_trigger.clone(),
        )
        .map_err(FrameworkError::InvalidConfig)?;

        Ok(Box::new(ControlHttpModule {
            config: cfg,
            bound_addr: self.bound_addr.clone(),
            runtime_health: self.runtime_health.clone(),
            update_coord: Arc::new(coord),
            socket: None,
            repo_handle: None,
            git_handle: None,
            tunnel_handle: None,
            server_task: None,
            update_timer: None,
            update_sweeper_timer: None,
            draft_cleanup_timer: None,
            self_inspection_timer: None,
        }))
    }
}

pub struct ControlHttpModule {
    config: ControlHttpConfig,
    bound_addr: Arc<Mutex<Option<SocketAddr>>>,
    runtime_health: RuntimeHealthSlot,
    update_coord: Arc<UpdateCoordinator>,
    socket: Option<TcpSocket>,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
    git_handle: Option<ServiceHandle<BuiltinGitService>>,
    tunnel_handle: Option<ServiceHandle<AgentTunnelHub>>,
    server_task: Option<TaskHandle>,
    update_timer: Option<TimerHandle>,
    update_sweeper_timer: Option<TimerHandle>,
    draft_cleanup_timer: Option<TimerHandle>,
    self_inspection_timer: Option<TimerHandle>,
}

fn io_err(e: std::io::Error) -> FrameworkError {
    FrameworkError::InvalidConfig(e.to_string())
}

#[async_trait]
impl Lifecycle for ControlHttpModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        let git = ctx
            .services
            .get::<BuiltinGitService>(&ComponentRef::initiator("builtin-git"), "builtin-git")?;
        self.repo_handle = Some(repo);
        self.git_handle = Some(git);
        let tunnel = ctx
            .services
            .get::<AgentTunnelHub>(&ComponentRef::initiator("agent-tunnel"), "agent-tunnel")?;
        self.update_coord.attach_tunnel(tunnel.clone());
        self.tunnel_handle = Some(tunnel);

        let addr: SocketAddr = self
            .config
            .listen_addr
            .parse()
            .map_err(|e| FrameworkError::InvalidConfig(format!("bad listen_addr: {e}")))?;
        let socket = if addr.is_ipv4() {
            TcpSocket::new_v4()
        } else {
            TcpSocket::new_v6()
        }
        .map_err(io_err)?;
        socket.set_reuseaddr(true).map_err(io_err)?;
        socket.bind(addr).map_err(io_err)?;
        let local = socket.local_addr().map_err(io_err)?;
        *self.bound_addr.lock().unwrap() = Some(local);
        if let Some(ref gh) = self.git_handle {
            if let Ok(lease) = gh.acquire() {
                lease.set_default_http_port(local.port());
            }
        }
        self.socket = Some(socket);
        Ok(())
    }

    async fn begin_shutdown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.update_coord.begin_shutdown().await;
        if let Some(task) = &self.server_task {
            task.cancel();
        }
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(timer) = self.update_timer.take() {
            timer.cancel();
            timer.wait().await;
        }
        if let Some(timer) = self.update_sweeper_timer.take() {
            timer.cancel();
            timer.wait().await;
        }
        if let Some(timer) = self.draft_cleanup_timer.take() {
            timer.cancel();
            timer.wait().await;
        }
        if let Some(timer) = self.self_inspection_timer.take() {
            timer.cancel();
            timer.wait().await;
        }
        if let Some(task) = &self.server_task {
            let _ = task.wait_finished().await;
        }
        self.update_coord.quiesce().await;
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.socket.take();
        self.server_task.take();
        self.update_timer.take();
        self.update_sweeper_timer.take();
        self.draft_cleanup_timer.take();
        self.self_inspection_timer.take();
        self.repo_handle.take();
        self.git_handle.take();
        self.tunnel_handle.take();
        Ok(())
    }
}

#[async_trait]
impl Module for ControlHttpModule {
    fn descriptor(&self) -> ComponentDescriptor {
        control_http_descriptor()
    }

    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let socket = self
            .socket
            .take()
            .ok_or_else(|| FrameworkError::InvalidConfig("control-http socket missing".into()))?;
        let listener = socket.listen(1024).map_err(io_err)?;
        let repo_handle = self.repo_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo handle missing".into())
        })?;
        let git_handle = self.git_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("builtin-git handle missing".into())
        })?;
        let tunnel_handle = self.tunnel_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("agent-tunnel handle missing".into())
        })?;
        let external = ctx.event_hub.external();
        let runtime_health = self.runtime_health.clone();
        let frontend_dir = self.config.frontend_dir.clone();
        let local_addr = listener.local_addr().map_err(io_err)?;
        if let Ok(gl) = git_handle.acquire() {
            gl.set_default_http_port(local_addr.port());
        }
        let update_coord = self.update_coord.clone();

        let draft_attachments_dir = self
            .config
            .draft_attachments_dir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| {
                git_handle
                    .acquire()
                    .ok()
                    .and_then(|gl| gl.repos_dir().parent().map(|p| p.join("draft-attachments")))
                    .unwrap_or_else(|| std::path::PathBuf::from("./data/draft-attachments"))
            });
        std::fs::create_dir_all(&draft_attachments_dir).map_err(|e| {
            FrameworkError::InvalidConfig(format!("create draft_attachments_dir failed: {e}"))
        })?;
        let tunnel_handle_for_hook = tunnel_handle.clone();
        let transport =
            AgentTransport::new(tunnel_handle, self.config.cluster_token.trim().to_string());
        let triage_coord = crate::draft_triage::DraftTriageCoordinator::with_context(
            repo_handle.clone(),
            transport.clone(),
            Some(git_handle.clone()),
            Some(draft_attachments_dir.clone()),
            2,
        );
        if let Ok(lease) = repo_handle.acquire() {
            match lease
                .audit_and_reconcile_orphaned_draft_dispatches(true)
                .await
            {
                Ok(report) if report.anomalies_repaired > 0 => {
                    tracing::warn!(
                        event = "draft_dispatch_consistency_repaired",
                        source = "control_startup",
                        checked = report.checked_undispatched_drafts,
                        found = report.anomalies_found,
                        repaired = report.anomalies_repaired,
                        "repaired orphaned draft dispatches on control startup"
                    );
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "startup orphaned draft dispatch consistency check failed"
                    );
                }
            }
        }
        let recovered_triages = triage_coord.recover_pending_on_startup().await;
        if recovered_triages > 0 {
            tracing::info!(
                recovered_triages,
                "re-enqueued pending/interrupted draft triages on startup"
            );
        }
        if let Ok(lease) = repo_handle.acquire() {
            match lease
                .fail_orphaned_running_context_refresh_jobs_on_startup()
                .await
            {
                Ok(n) if n > 0 => {
                    tracing::warn!(
                        recovered_audit_jobs = n,
                        "marked orphaned RUNNING context refresh audit jobs as FAILED on control startup"
                    );
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "failed recovering orphaned context refresh audit jobs on startup"
                    );
                }
            }
        }

        if let Ok(lease) = repo_handle.acquire() {
            match lease
                .recover_orphaned_self_inspection_runs_on_startup()
                .await
            {
                Ok(n) if n > 0 => {
                    tracing::warn!(
                        recovered_runs = n,
                        "recovered orphaned self-inspection runs on control startup"
                    );
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "failed recovering orphaned self-inspection runs on startup"
                    );
                }
            }
        }
        let self_inspection = Arc::new(crate::self_inspection::SelfInspectionCoordinator::new(
            repo_handle.clone(),
            Some(git_handle.clone()),
            transport.clone(),
        ));
        if let Ok(hub) = tunnel_handle_for_hook.acquire() {
            let coord = self_inspection.clone();
            hub.set_business_dispatch_hook(Arc::new(move |node_id: &str, source: &str| {
                coord.on_business_dispatch_to_node_with_source(node_id, source);
            }));
            let coord_timeout = self_inspection.clone();
            hub.set_tunnel_timeout_hook(Arc::new(move |endpoint_class: &str| {
                let c = coord_timeout.clone();
                let cls = endpoint_class.to_string();
                if let Ok(rt) = tokio::runtime::Handle::try_current() {
                    rt.spawn(async move {
                        c.counters.record_tunnel_timeout(&cls).await;
                    });
                }
            }));
            let coord_stall = self_inspection.clone();
            hub.set_review_stall_hook(Arc::new(move |reason_class: &str| {
                let c = coord_stall.clone();
                let cls = reason_class.to_string();
                if let Ok(rt) = tokio::runtime::Handle::try_current() {
                    rt.spawn(async move {
                        c.counters.record_review_cycle_stall(&cls).await;
                    });
                }
            }));
            let triage_for_hook = triage_coord.clone();
            hub.set_draft_triage_enqueue_hook(Arc::new(move |draft_id, workspace_hint| {
                triage_for_hook.enqueue(draft_id, workspace_hint, false);
            }));
        }
        let cleanup_dir = draft_attachments_dir.clone();
        let repo_cleanup = repo_handle.clone();
        let portability = Arc::new(crate::portability::PortabilityCoordinator::new(
            repo_handle.clone(),
            git_handle.clone(),
            transport.clone(),
            self.config.control_advertise_url.clone(),
            draft_attachments_dir.clone(),
            self.config.admin_api_token.trim().to_string(),
            self.config.cluster_token.trim().to_string(),
        ));
        let recovered_stagings = portability
            .recover_orphaned_applying_stagings_on_startup()
            .await;
        if recovered_stagings > 0 {
            tracing::warn!(
                recovered_stagings,
                "recovered orphaned APPLYING workspace import stagings on control startup"
            );
        }
        let portability_sweep = portability.clone();
        let portability_sweep_fed = portability.clone();
        let federation = Arc::new(crate::federation::FederationCoordinator::new(
            repo_handle.clone(),
        ));
        let recovered_fed_transfers = federation
            .sweep_expired_workspace_transfers_once(&portability)
            .await;
        if recovered_fed_transfers > 0 {
            tracing::warn!(
                recovered_fed_transfers,
                "rolled back expired federation workspace transfers on control startup"
            );
        }
        let federation_sweep = federation.clone();
        let state = HttpState {
            repo_handle: repo_handle.clone(),
            git_handle,
            external,
            runtime_health,
            update_coord: update_coord.clone(),
            local_health_url: format!("http://127.0.0.1:{}/healthz", local_addr.port()),
            control_advertise_url: self.config.control_advertise_url.clone(),
            admin_api_token: self.config.admin_api_token.trim().to_string(),
            cluster_token: self.config.cluster_token.trim().to_string(),
            draft_attachments_dir,
            dispatching_drafts: Arc::new(tokio::sync::Mutex::new(std::collections::HashSet::new())),
            ingest_inflight: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
            triage_coord,
            transport,
            self_inspection: self_inspection.clone(),
            portability,
            federation,
        };
        let mut router = build_router(state);
        let ui_mode = if self.config.enable_ui {
            if let Some(dir) = frontend_dir.filter(|d| std::path::Path::new(d).exists()) {
                router = router.fallback_service(ServeDir::new(dir));
                "external_dir"
            } else {
                router = router.fallback(crate::embedded_ui::serve_embedded);
                "embedded"
            }
        } else {
            "disabled"
        };
        let router = router
            .layer(axum::middleware::from_fn_with_state(
                self_inspection.clone(),
                record_api_5xx_middleware,
            ))
            .layer(CorsLayer::permissive());

        tracing::info!(
            addr = %local_addr,
            ui_mode,
            "control-http listening"
        );
        self.server_task = Some(ctx.tasks.spawn(move |cancel| async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                cancel.cancelled().await;
            })
            .await
            .map_err(|e| FrameworkError::InvalidConfig(format!("axum serve error: {e}")))
        })?);

        let repo_sweep = repo_handle.clone();
        let coord_sweep = update_coord.clone();
        self.update_sweeper_timer = Some(ctx.tasks.interval(
            IntervalSpec {
                period: Duration::from_secs(30),
                policy: TickPolicy::SkipIfRunning,
            },
            Arc::new(move |_| {
                let repo_sweep = repo_sweep.clone();
                let coord_sweep = coord_sweep.clone();
                let federation_sweep = federation_sweep.clone();
                let portability_sweep_fed = portability_sweep_fed.clone();
                Box::pin(async move {
                    let active_rollouts = coord_sweep.active_rollout_ids();
                    if let Ok(lease) = repo_sweep.acquire()
                        && let Err(err) = lease
                            .sweep_stale_update_jobs(360, 600, &active_rollouts)
                            .await
                    {
                        tracing::debug!(error = %err, "background stale update job sweep failed");
                    }
                    let _ = federation_sweep.sweep_expired_channels_once().await;
                    let _ = federation_sweep
                        .sweep_expired_workspace_transfers_once(&portability_sweep_fed)
                        .await;
                    Ok(())
                })
            }),
        )?);
        if self.config.update.enabled && self.config.update.check_interval_secs > 0 {
            let coord = update_coord;
            let repo_bg = repo_handle;
            let period = Duration::from_secs(self.config.update.check_interval_secs.max(60));
            self.update_timer = Some(ctx.tasks.interval(
                IntervalSpec {
                    period,
                    policy: TickPolicy::SkipIfRunning,
                },
                Arc::new(move |_| {
                    let coord = coord.clone();
                    let repo_bg = repo_bg.clone();
                    Box::pin(async move {
                        tokio::select! {
                            _ = coord.shutdown_cancelled() => {}
                            res = coord.check_latest_release_with_handle(&repo_bg, None) => {
                                if let Err(err) = res {
                                    tracing::debug!(error = %err, "background GitHub release check failed");
                                }
                            }
                        }
                        Ok(())
                    })
                }),
            )?);
        }
        self.draft_cleanup_timer = Some(ctx.tasks.interval(
            IntervalSpec {
                period: Duration::from_secs(1800),
                policy: TickPolicy::SkipIfRunning,
            },
            Arc::new(move |_| {
                let repo_cleanup = repo_cleanup.clone();
                let cleanup_dir = cleanup_dir.clone();
                let portability_sweep = portability_sweep.clone();
                Box::pin(async move {
                    crate::draft_http::run_scheduled_draft_cleanup_once(
                        &repo_cleanup,
                        &cleanup_dir,
                    )
                    .await;
                    portability_sweep.sweep_expired_stagings_once().await;
                    if let Ok(lease) = repo_cleanup.acquire()
                        && let Err(err) = lease.sweep_expired_or_revoked_file_shares(86_400).await
                    {
                        tracing::debug!(error = %err, "background expired file share sweep failed");
                    }
                    Ok(())
                })
            }),
        )?);
        self.self_inspection_timer = Some(ctx.tasks.interval(
            IntervalSpec {
                period: Duration::from_secs(60),
                policy: TickPolicy::SkipIfRunning,
            },
            Arc::new(move |_| {
                let coord = self_inspection.clone();
                Box::pin(async move {
                    coord.run_scheduled_tick_once().await;
                    Ok(())
                })
            }),
        )?);
        Ok(())
    }
}

const INSTALL_AGENT_SH: &[u8] = include_bytes!("../../../scripts/install-agent.sh");
const INSTALL_AGENT_PS1: &[u8] = include_bytes!("../../../scripts/windows/install-agent.ps1");
const UNINSTALL_AGENT_SH: &[u8] = include_bytes!("../../../scripts/uninstall-agent.sh");
const UNINSTALL_AGENT_PS1: &[u8] = include_bytes!("../../../scripts/windows/uninstall-agent.ps1");
const UNINSTALL_CONTROL_SH: &[u8] = include_bytes!("../../../scripts/uninstall-control.sh");
const UNINSTALL_CONTROL_PS1: &[u8] =
    include_bytes!("../../../scripts/windows/uninstall-control.ps1");
static INSTALL_AGENT_SH_LF: LazyLock<Vec<u8>> = LazyLock::new(|| strip_cr(INSTALL_AGENT_SH));
static UNINSTALL_AGENT_SH_LF: LazyLock<Vec<u8>> = LazyLock::new(|| strip_cr(UNINSTALL_AGENT_SH));
static UNINSTALL_CONTROL_SH_LF: LazyLock<Vec<u8>> =
    LazyLock::new(|| strip_cr(UNINSTALL_CONTROL_SH));

fn strip_cr(input: &[u8]) -> Vec<u8> {
    input.iter().copied().filter(|&b| b != b'\r').collect()
}

#[derive(Clone)]
pub(crate) struct HttpState {
    pub(crate) repo_handle: ServiceHandle<TaskFlowRepo>,
    pub(crate) git_handle: ServiceHandle<BuiltinGitService>,
    pub(crate) external: ExternalEventHub,
    runtime_health: RuntimeHealthSlot,
    update_coord: Arc<UpdateCoordinator>,
    local_health_url: String,
    pub(crate) control_advertise_url: Option<String>,
    pub(crate) admin_api_token: String,
    pub(crate) cluster_token: String,
    pub(crate) draft_attachments_dir: std::path::PathBuf,
    pub(crate) dispatching_drafts: Arc<tokio::sync::Mutex<std::collections::HashSet<String>>>,
    pub(crate) ingest_inflight: Arc<tokio::sync::Mutex<std::collections::HashMap<String, usize>>>,
    pub(crate) triage_coord: crate::draft_triage::DraftTriageCoordinator,
    pub(crate) transport: AgentTransport,
    pub(crate) self_inspection: Arc<crate::self_inspection::SelfInspectionCoordinator>,
    pub(crate) portability: Arc<crate::portability::PortabilityCoordinator>,
    pub(crate) federation: Arc<crate::federation::FederationCoordinator>,
}

async fn record_api_5xx_middleware(
    State(coord): State<Arc<crate::self_inspection::SelfInspectionCoordinator>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let route_group = classify_api_route_group(req.uri().path());
    let resp = next.run(req).await;
    if resp.status().is_server_error() {
        coord.counters.record_api_5xx(route_group).await;
    }
    resp
}

fn classify_api_route_group(path: &str) -> &'static str {
    let rest = path
        .strip_prefix("/api/v1/")
        .or_else(|| path.strip_prefix("/internal/v1/"))
        .unwrap_or("");
    match rest.split('/').next().unwrap_or("") {
        "workspaces" => "workspaces",
        "drafts" => "drafts",
        "nodes" => "nodes",
        "governance" => "governance",
        "self-inspection" => "self-inspection",
        "todos" => "todos",
        "resources" => "resources",
        "federation" => "federation",
        "updates" => "updates",
        "portability" => "portability",
        _ => "other",
    }
}

fn build_router(state: HttpState) -> Router {
    let git_routes = Router::new()
        .route("/git/{ws_repo}/info/refs", get(git_info_refs))
        .route("/git/{ws_repo}/git-upload-pack", post(git_upload_pack))
        .route("/git/{ws_repo}/git-receive-pack", post(git_receive_pack))
        .layer(DefaultBodyLimit::max(256 * 1024 * 1024));

    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/v1/auth/status", get(get_auth_status))
        .route("/api/v1/overview", get(get_overview))
        .route("/api/v1/agent-profiles", get(get_cluster_agent_profiles))
        .route("/api/v1/nodes", get(list_nodes).post(create_node_admin))
        .route(
            "/api/v1/nodes/{node_id}",
            patch(patch_node).delete(delete_node),
        )
        .route(
            "/api/v1/nodes/{node_id}/profiles/refresh",
            post(post_refresh_node_profiles),
        )
        // v2.0 Workspaces (L1 -> L2 -> L3)
        .route(
            "/api/v1/workspaces",
            get(list_workspaces)
                .post(create_workspace)
                .layer(DefaultBodyLimit::max(4 * 1024 * 1024)),
        )
        .route(
            "/api/v1/workspaces/{ws_id}",
            get(get_workspace)
                .patch(patch_workspace)
                .delete(delete_workspace),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/states",
            get(list_workspace_states),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context",
            get(get_workspace_context),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context/refresh-preview",
            post(post_workspace_context_refresh_preview),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context/refresh-apply",
            post(post_workspace_context_refresh_apply),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context/refresh-audit",
            post(post_workspace_context_refresh_audit),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context/refresh-audit/latest",
            get(get_workspace_context_refresh_audit_latest),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context/refresh-audit/{job_id}",
            get(get_workspace_context_refresh_audit),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context/refresh-audit/{job_id}/cancel",
            post(post_workspace_context_refresh_audit_cancel),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context/refresh-audit/{job_id}/discard",
            post(post_workspace_context_refresh_audit_discard),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/storage/cleanup-preview",
            get(get_workspace_storage_cleanup_preview),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/storage/cleanup-apply",
            post(post_workspace_storage_cleanup_apply),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context/files",
            post(post_workspace_context_files)
                .delete(delete_workspace_context_file)
                .layer(DefaultBodyLimit::max(4 * 1024 * 1024)),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/tree",
            get(get_workspace_files_tree),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/search",
            get(get_workspace_files_search),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/content",
            get(get_workspace_file_content)
                .put(put_workspace_file_content)
                .layer(DefaultBodyLimit::max(4 * 1024 * 1024)),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/batch",
            post(post_workspace_files_batch).layer(DefaultBodyLimit::max(4 * 1024 * 1024)),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/mkdir",
            post(post_workspace_files_mkdir),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/rename",
            post(post_workspace_files_rename),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files",
            delete(delete_workspace_file),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/dispatch",
            post(post_dispatch_workspace_files),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/download",
            get(get_workspace_file_download),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/shares",
            get(list_workspace_file_shares).post(post_create_workspace_file_share),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/files/shares/{share_id}",
            delete(delete_workspace_file_share),
        )
        .route("/share/files/{token}", get(get_shared_workspace_file))
        .route(
            "/api/v1/workspaces/{ws_id}/data-repo/push",
            post(post_push_workspace_data_repo),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/data-repo/refresh",
            post(post_refresh_workspace_data_repo),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/data-repo/normalize-branch",
            post(post_normalize_workspace_data_repo_branch),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/tmp/stats",
            get(get_workspace_tmp_stats),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/tmp/clean",
            post(post_clean_workspace_tmp),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/git-status",
            get(get_workspace_git_status),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/git-diff/files",
            get(get_workspace_git_diff_files),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/git-diff/file",
            get(get_workspace_git_diff_file),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/sync-delivery-state",
            post(post_sync_workspace_delivery_state),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/harvest-audit",
            get(get_workspace_harvest_audit),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/actions",
            post(post_workspace_action),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/migrate",
            post(post_migrate_workspace),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/runtime",
            get(get_workspace_runtime),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/acp-profile-options",
            get(get_workspace_acp_profile_options),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/stream-ticket",
            post(post_stream_ticket),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/stream",
            get(get_workspace_stream),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/input",
            post(post_workspace_input),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/chat-attachments",
            post(post_upload_workspace_chat_attachments)
                .layer(DefaultBodyLimit::max(25 * 1024 * 1024)),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/turns",
            post(post_submit_workspace_turn),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/queued-turns",
            get(list_workspace_queued_turns),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/queued-turns/{queue_id}",
            delete(delete_workspace_queued_turn),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/queued-turns/{queue_id}/promote",
            post(promote_workspace_queued_turn),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/subsessions",
            get(list_managed_subsessions).post(create_managed_subsession),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/subsessions/{sub_id}/review",
            post(review_managed_subsession),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/subsessions/reclaim",
            post(post_reclaim_workspace_subsessions),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/review-cycles",
            get(list_workspace_review_cycles),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/review-cycles/{cycle_id}/skip",
            post(skip_workspace_review_cycle),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/review-cycles/{cycle_id}/remediate",
            post(remediate_workspace_review_cycle),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/review-cycles/{cycle_id}/retry-review",
            post(retry_workspace_review_cycle),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/review-cycles/{cycle_id}/release-queue",
            post(release_workspace_review_cycle_queue),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/review-cycles/{cycle_id}/notes",
            post(append_workspace_review_cycle_note),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/review-cycles/{cycle_id}/findings/{finding_id}/decision",
            put(upsert_workspace_review_finding_decision)
                .delete(delete_workspace_review_finding_decision),
        )
        .route("/api/v1/todos", get(crate::todos_http::list_control_todos))
        .route(
            "/api/v1/workspaces/{ws_id}/todos",
            post(crate::todos_http::create_workspace_todo),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/handoff-drafts",
            post(crate::draft_http::post_workspace_handoff_draft),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/todos/{todo_id}/resolve",
            post(crate::todos_http::resolve_workspace_todo),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/todos/{todo_id}/dismiss",
            post(crate::todos_http::dismiss_workspace_todo),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/sessions/{session_key}/history",
            get(get_workspace_session_history),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/tasks",
            get(list_work_tasks).post(create_work_task),
        )
        .route(
            "/api/v1/tasks/{task_id}",
            patch(patch_work_task).delete(delete_work_task),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/tasks/{task_id}/items",
            get(list_task_items).post(create_task_item),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/items/{item_id}/acknowledge-outcome",
            post(post_acknowledge_task_item_outcome),
        )
        .route(
            "/api/v1/items/{item_id}",
            get(get_task_item)
                .patch(patch_task_item)
                .delete(delete_task_item),
        )
        .route("/api/v1/items/{item_id}/actions", post(post_item_action))
        .route("/api/v1/migrations", get(list_migrations))
        .route("/api/v1/migrations/{order_id}", get(get_migration))
        // v2.2 Shared Resources & Credentials
        .route(
            "/api/v1/credentials",
            get(list_credentials).post(create_credential),
        )
        .route(
            "/api/v1/credentials/{cred_id}",
            patch(patch_credential).delete(delete_credential),
        )
        .route(
            "/api/v1/credentials/{cred_id}/rotate",
            post(rotate_credential),
        )
        .route(
            "/api/v1/credentials/{cred_id}/references",
            get(get_credential_references),
        )
        .route(
            "/api/v1/resources",
            get(list_shared_resources).post(create_shared_resource),
        )
        .route(
            "/api/v1/resources/{res_id}",
            patch(patch_shared_resource).delete(delete_shared_resource),
        )
        .route(
            "/api/v1/resources/{res_id}/references",
            get(get_shared_resource_references),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/resources",
            get(get_workspace_resources).put(put_workspace_resources),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/resources/preview",
            post(preview_workspace_resources),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/resources/sync",
            post(post_sync_workspace_resources),
        )
        // v2.13 Cross-Workspace Information Sharing (dual-track, strictly read-only)
        .route(
            "/api/v1/shared-knowledge/packs",
            get(crate::shared_context_http::list_shared_knowledge_packs)
                .post(crate::shared_context_http::create_shared_knowledge_pack),
        )
        .route(
            "/api/v1/shared-knowledge/packs/{pack_id}",
            get(crate::shared_context_http::get_shared_knowledge_pack)
                .put(crate::shared_context_http::update_shared_knowledge_pack)
                .delete(crate::shared_context_http::delete_shared_knowledge_pack),
        )
        .route(
            "/api/v1/shared-knowledge/packs/{pack_id}/references",
            get(crate::shared_context_http::list_shared_knowledge_pack_references),
        )
        .route(
            "/api/v1/shared-knowledge/packs/{pack_id}/revisions",
            get(crate::shared_context_http::list_shared_knowledge_pack_revisions),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/context-export",
            get(crate::shared_context_http::get_workspace_context_export)
                .put(crate::shared_context_http::put_workspace_context_export),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/shared-context/discover",
            get(crate::shared_context_http::discover_workspace_shared_context),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/shared-context/bindings",
            get(crate::shared_context_http::get_workspace_shared_context_bindings)
                .put(crate::shared_context_http::put_workspace_shared_context_bindings),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/shared-context/preview",
            post(crate::shared_context_http::preview_workspace_shared_context),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/shared-context/sync",
            post(crate::shared_context_http::post_sync_workspace_shared_context),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/auto-attach/evaluate",
            post(crate::auto_attach::post_evaluate_workspace_auto_attach),
        )
        // v2.21 Phase 3 Unified Governance & Knowledge Proposal Engine
        .route(
            "/api/v1/governance-knowledge/proposals",
            get(crate::proposals::list_proposals_http),
        )
        .route(
            "/api/v1/governance-knowledge/proposals/{proposal_id}",
            get(crate::proposals::get_proposal_http),
        )
        .route(
            "/api/v1/governance-knowledge/proposals/{proposal_id}/dry-run",
            post(crate::proposals::dry_run_proposal_http),
        )
        .route(
            "/api/v1/governance-knowledge/proposals/{proposal_id}/apply",
            post(crate::proposals::apply_proposal_http),
        )
        .route(
            "/api/v1/governance-knowledge/proposals/{proposal_id}/reject",
            post(crate::proposals::reject_proposal_http),
        )
        .route(
            "/api/v1/governance-knowledge/proposals/{proposal_id}/rollback",
            post(crate::proposals::rollback_proposal_http),
        )
        .route(
            "/api/v1/governance-knowledge/automation-settings",
            get(crate::proposals::get_automation_settings_http)
                .put(crate::proposals::put_automation_settings_http),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/shared-context",
            get(crate::shared_context_http::get_workspace_shared_context_view),
        )
        // v2.7 Shared Governance Profiles & Guard Runner
        .route(
            "/api/v1/governance/profiles",
            get(list_governance_profiles).post(create_governance_profile),
        )
        .route(
            "/api/v1/governance/profiles/{profile_id}",
            get(get_governance_profile_detail)
                .put(update_governance_profile)
                .delete(delete_governance_profile),
        )
        .route(
            "/api/v1/governance/profiles/{profile_id}/toggle",
            post(toggle_governance_profile),
        )
        .route(
            "/api/v1/governance/profiles/{profile_id}/promote-lesson",
            post(promote_governance_lesson),
        )
        .route(
            "/api/v1/governance/preview-effective",
            post(preview_effective_governance),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/governance",
            get(get_workspace_governance),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/governance/bindings",
            put(put_workspace_governance_bindings),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/governance/run-guards",
            post(post_run_workspace_guards),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/governance/apply-suggestion",
            post(post_workspace_governance_apply_suggestion),
        )
        // v2.14 Rev.2 Phase 1 Offline workspace portability (Admin-only)
        .route(
            "/api/v1/workspaces/import/inspect",
            post(crate::portability::post_workspace_import_inspect)
                .layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/api/v1/workspaces/import/{staging_id}/apply",
            post(crate::portability::post_workspace_import_apply),
        )
        .route(
            "/api/v1/workspaces/import/{staging_id}",
            delete(crate::portability::delete_workspace_import_staging),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/export/preflight",
            post(crate::portability::post_workspace_export_preflight),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/export",
            post(crate::portability::post_workspace_export),
        )
        .route(
            "/api/v1/workspaces/{ws_id}/portability/audits",
            get(crate::portability::get_workspace_portability_audits),
        )
        // v2.14 Rev.2 Phase 2 Federation Hub-Initiated On-Demand Channel & Assets
        .route(
            "/api/v1/federation/config",
            get(crate::federation::get_federation_config)
                .put(crate::federation::put_federation_config),
        )
        .route(
            "/api/v1/federation/hub/members",
            get(crate::federation::list_federation_hub_members)
                .post(crate::federation::create_federation_hub_member),
        )
        .route(
            "/api/v1/federation/hub/members/{id}",
            patch(crate::federation::patch_federation_hub_member)
                .delete(crate::federation::delete_federation_hub_member),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/channel/open",
            post(crate::federation::post_federation_hub_channel_open),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/channel/close",
            post(crate::federation::post_federation_hub_channel_close),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/catalog/refresh",
            post(crate::federation::post_federation_hub_catalog_refresh),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/assets/distribute/preview",
            post(crate::federation::post_federation_hub_distribute_preview),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/assets/distribute",
            post(crate::federation::post_federation_hub_distribute),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/assets/absorb/preview",
            post(crate::federation::post_federation_hub_absorb_preview),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/assets/absorb",
            post(crate::federation::post_federation_hub_absorb),
        )
        .route(
            "/api/v1/federation/hub/assets/links",
            get(crate::federation::list_federation_hub_links),
        )
        .route(
            "/api/v1/federation/hub/audits",
            get(crate::federation::list_federation_hub_audits),
        )
        // v2.14 Rev.2 Phase 3 Hub-Initiated Workspace Distribute & Absorb
        .route(
            "/api/v1/federation/hub/members/{id}/workspaces/distribute/preflight",
            post(crate::federation::post_federation_hub_ws_distribute_preflight),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/workspaces/distribute/execute",
            post(crate::federation::post_federation_hub_ws_distribute_execute),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/workspaces/absorb/preflight",
            post(crate::federation::post_federation_hub_ws_absorb_preflight),
        )
        .route(
            "/api/v1/federation/hub/members/{id}/workspaces/absorb/execute",
            post(crate::federation::post_federation_hub_ws_absorb_execute),
        )
        .route(
            "/api/v1/federation/hub/workspace-transfers",
            get(crate::federation::list_federation_hub_workspace_transfers),
        )
        .route(
            "/api/v1/federation/member/tokens",
            get(crate::federation::list_federation_member_tokens)
                .post(crate::federation::create_federation_member_token),
        )
        .route(
            "/api/v1/federation/member/tokens/{tid}",
            delete(crate::federation::revoke_federation_member_token),
        )
        .route(
            "/api/v1/federation/member/assets/links",
            get(crate::federation::list_federation_member_links),
        )
        .route(
            "/api/v1/federation/member/assets/{link_id}/detach",
            post(crate::federation::post_federation_member_detach_asset),
        )
        .route(
            "/api/v1/federation/member/channel/open",
            post(crate::federation::post_federation_member_channel_open),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/catalog",
            get(crate::federation::get_federation_member_channel_catalog),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/assets/receive",
            post(crate::federation::post_federation_member_channel_assets_receive),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/assets/export",
            post(crate::federation::post_federation_member_channel_assets_export),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/assets/promote",
            post(crate::federation::post_federation_member_channel_assets_promote),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/channel/close",
            post(crate::federation::post_federation_member_channel_close),
        )
        // v2.14 Rev.2 Phase 3 Member Channel Workspace Transfer routes
        .route(
            "/api/v1/federation/member/channel/{sid}/workspaces/preflight",
            post(crate::federation::post_federation_member_channel_ws_preflight),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/workspaces/export",
            post(crate::federation::post_federation_member_channel_ws_export),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/workspaces/receive",
            post(crate::federation::post_federation_member_channel_ws_receive)
                .layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/transfers/{tid}/ack",
            post(crate::federation::post_federation_member_channel_ws_transfer_ack),
        )
        // v2.20 Periodic idle self-inspection routes
        .route(
            "/api/v1/self-inspection/settings",
            get(crate::self_inspection::get_self_inspection_settings)
                .put(crate::self_inspection::put_self_inspection_settings),
        )
        .route(
            "/api/v1/self-inspection/summary",
            get(crate::self_inspection::get_self_inspection_summary),
        )
        .route(
            "/api/v1/self-inspection/runs",
            get(crate::self_inspection::list_self_inspection_runs)
                .post(crate::self_inspection::post_trigger_self_inspection_run),
        )
        .route(
            "/api/v1/self-inspection/runs/{run_id}",
            get(crate::self_inspection::get_self_inspection_run),
        )
        .route(
            "/api/v1/self-inspection/runs/{run_id}/cancel",
            post(crate::self_inspection::post_cancel_self_inspection_run),
        )
        .route(
            "/api/v1/self-inspection/findings/{fingerprint}",
            patch(crate::self_inspection::patch_self_inspection_finding),
        )
        .route(
            "/api/v1/self-inspection/findings/{fingerprint}/create-draft",
            post(crate::self_inspection::post_create_self_inspection_draft),
        )
        .route(
            "/api/v1/self-inspection/findings/{fingerprint}/create-todo",
            post(crate::self_inspection::post_create_self_inspection_todo),
        )
        // Online Version Update routes
        .route("/api/v1/updates/status", get(get_update_status))
        .route("/api/v1/updates/check", post(post_check_updates))
        .route(
            "/api/v1/updates/control/apply",
            post(post_apply_control_update),
        )
        .route(
            "/api/v1/updates/nodes/{node_id}/apply",
            post(post_apply_node_update),
        )
        .route(
            "/api/v1/updates/nodes/{node_id}/prestage",
            post(post_prestage_node_update),
        )
        .route(
            "/api/v1/updates/nodes/batch-apply",
            post(post_batch_apply_nodes),
        )
        .route(
            "/api/v1/updates/nodes/batch-prestage",
            post(post_batch_prestage_nodes),
        )
        .route("/api/v1/updates/jobs", get(get_update_jobs))
        .route(
            "/api/v1/updates/jobs/{job_id}/cancel",
            post(post_cancel_update_job),
        )
        .route("/api/v1/updates/rollouts", get(get_update_rollouts))
        .route(
            "/api/v1/updates/rollouts/{rollout_id}",
            get(get_update_rollout_detail),
        )
        .route(
            "/api/v1/updates/rollouts/{rollout_id}/cancel",
            post(post_cancel_update_rollout),
        )
        .route(
            "/api/v1/updates/rollouts/{rollout_id}/retry-failed",
            post(post_retry_failed_rollout),
        )
        // Install / Uninstall Scripts
        .route("/install/agent.sh", get(serve_install_agent_sh))
        .route("/install/agent.ps1", get(serve_install_agent_ps1))
        .route("/uninstall/agent.sh", get(serve_uninstall_agent_sh))
        .route("/uninstall/agent.ps1", get(serve_uninstall_agent_ps1))
        .route("/uninstall/control.sh", get(serve_uninstall_control_sh))
        .route("/uninstall/control.ps1", get(serve_uninstall_control_ps1))
        .route(
            "/internal/v1/updates/packages/{version}/{platform}/{role}",
            get(internal_download_package).head(internal_download_package),
        )
        // Internal Agent -> Control routes
        .route("/internal/v1/nodes", post(create_node_internal))
        .route(
            "/internal/v1/nodes/{node_id}/heartbeat",
            post(post_heartbeat),
        )
        .route("/internal/v1/nodes/{node_id}/tunnel", get(ws_agent_tunnel))
        .route(
            "/internal/v1/workspaces/{ws_id}/recovery-context",
            get(get_recovery_context),
        )
        .route(
            "/internal/v1/workspaces/{ws_id}/states",
            post(post_commit_state),
        )
        .route(
            "/internal/v1/workspaces/{ws_id}/report",
            post(post_report_workspace_status),
        )
        .route(
            "/internal/v1/workspaces/{ws_id}/proposals",
            post(post_submit_proposals),
        )
        .merge(crate::draft_http::draft_routes())
        .merge(git_routes)
        .with_state(state)
}

pub(crate) struct AppHttpError(pub(crate) TaskFlowError);

impl From<TaskFlowError> for AppHttpError {
    fn from(value: TaskFlowError) -> Self {
        Self(value)
    }
}

impl IntoResponse for AppHttpError {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.0.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let body = ApiErrorBody {
            code: self.0.code().to_string(),
            message: self.0.to_string(),
            detail: None,
        };
        (status, Json(body)).into_response()
    }
}

pub(crate) fn check_admin_auth(s: &HttpState, headers: &HeaderMap) -> Result<(), AppHttpError> {
    if s.admin_api_token.is_empty() {
        return Ok(());
    }
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim();
    let token = auth
        .strip_prefix("Bearer ")
        .or_else(|| auth.strip_prefix("bearer "))
        .map(str::trim)
        .unwrap_or("");
    if !crate::constant_time_eq(token.as_bytes(), s.admin_api_token.as_bytes()) {
        return Err(
            TaskFlowError::Unauthorized("invalid or missing admin Bearer token".into()).into(),
        );
    }
    Ok(())
}

pub(crate) fn check_admin_or_orchestrator_auth(
    s: &HttpState,
    headers: &HeaderMap,
    workspace_id: &str,
) -> Result<(), AppHttpError> {
    if check_admin_auth(s, headers).is_ok() {
        return Ok(());
    }
    let header_tok = headers
        .get("X-TaskFlow-Orchestrator-Token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let bearer_tok = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            let trimmed = raw.trim();
            trimmed
                .strip_prefix("Bearer ")
                .or_else(|| trimmed.strip_prefix("bearer "))
        })
        .map(str::trim)
        .filter(|v| !v.is_empty());
    if let Ok(lease) = s.repo_handle.acquire() {
        for cand in [header_tok, bearer_tok].into_iter().flatten() {
            if lease.verify_orchestrator_token(workspace_id, cand) {
                return Ok(());
            }
        }
    }
    Err(TaskFlowError::Unauthorized(
        "invalid or missing admin Bearer token or workspace orchestrator token".into(),
    )
    .into())
}

fn check_cluster_auth(s: &HttpState, headers: &HeaderMap) -> Result<(), AppHttpError> {
    if s.cluster_token.is_empty() {
        return Ok(());
    }
    let provided = headers
        .get("X-TaskFlow-Cluster-Token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("");
    if !crate::constant_time_eq(provided.as_bytes(), s.cluster_token.as_bytes()) {
        return Err(TaskFlowError::Unauthorized(
            "invalid or missing X-TaskFlow-Cluster-Token".into(),
        )
        .into());
    }
    Ok(())
}

fn extract_host_hint_from_headers(headers: &HeaderMap) -> Option<String> {
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| s.eq_ignore_ascii_case("http") || s.eq_ignore_ascii_case("https"))
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_else(|| "http".to_string());
    Some(format!("{proto}://{host}"))
}

const TUNNEL_BUILTIN_GIT_MAX_BODY_BYTES: usize = 256 * 1024 * 1024;

fn build_tunnel_builtin_git_handler(
    git_handle: ServiceHandle<BuiltinGitService>,
    node_id: String,
) -> crate::agent_tunnel::BuiltinGitTunnelHandler {
    std::sync::Arc::new(move |req: axum::http::Request<axum::body::Body>| {
        let git_handle = git_handle.clone();
        let node_id = node_id.clone();
        Box::pin(async move {
            let method = req.method().as_str().to_ascii_uppercase();
            let path = req.uri().path().to_string();
            let Some(ws_repo) = taskflow_proto::parse_builtin_git_repo_segment(&path) else {
                return StatusCode::NOT_FOUND.into_response();
            };
            let ws_repo = ws_repo.to_string();
            let tail = path
                .strip_prefix("/git/")
                .and_then(|s| s.strip_prefix(&ws_repo))
                .and_then(|s| s.strip_prefix('/'))
                .unwrap_or("")
                .to_string();
            let Ok(gl) = git_handle.acquire() else {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            };
            match (method.as_str(), tail.as_str()) {
                ("GET", "info/refs") => {
                    let q = match Query::<GitInfoRefsQuery>::try_from_uri(req.uri()) {
                        Ok(Query(q)) => q,
                        Err(err) => {
                            return (StatusCode::BAD_REQUEST, format!("invalid query: {err}"))
                                .into_response();
                        }
                    };
                    gl.handle_info_refs_for_node(
                        &ws_repo,
                        q.service.as_deref(),
                        req.headers(),
                        Some(&node_id),
                    )
                    .await
                }
                ("POST", "git-upload-pack") => {
                    let headers = req.headers().clone();
                    let body = match axum::body::to_bytes(
                        req.into_body(),
                        TUNNEL_BUILTIN_GIT_MAX_BODY_BYTES,
                    )
                    .await
                    {
                        Ok(b) => b,
                        Err(err) => {
                            let status = if err
                                .to_string()
                                .to_ascii_lowercase()
                                .contains("length limit")
                            {
                                StatusCode::PAYLOAD_TOO_LARGE
                            } else {
                                StatusCode::BAD_REQUEST
                            };
                            return (status, format!("invalid git-upload-pack body: {err}"))
                                .into_response();
                        }
                    };
                    gl.handle_upload_pack_for_node(&ws_repo, &headers, body, Some(&node_id))
                        .await
                }
                ("POST", "git-receive-pack") => {
                    let headers = req.headers().clone();
                    let body = match axum::body::to_bytes(
                        req.into_body(),
                        TUNNEL_BUILTIN_GIT_MAX_BODY_BYTES,
                    )
                    .await
                    {
                        Ok(b) => b,
                        Err(err) => {
                            let status = if err
                                .to_string()
                                .to_ascii_lowercase()
                                .contains("length limit")
                            {
                                StatusCode::PAYLOAD_TOO_LARGE
                            } else {
                                StatusCode::BAD_REQUEST
                            };
                            return (status, format!("invalid git-receive-pack body: {err}"))
                                .into_response();
                        }
                    };
                    gl.handle_receive_pack_for_node(&ws_repo, &headers, body, Some(&node_id))
                        .await
                }
                _ => StatusCode::FORBIDDEN.into_response(),
            }
        })
    })
}

async fn ws_agent_tunnel(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    ws: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Result<Response, AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    let ws = ws.map_err(|e| TaskFlowError::InvalidRequest(e.to_string()))?;
    let hub = s
        .transport
        .hub_handle()
        .and_then(|h| h.acquire().ok())
        .map(|lease| (*lease).clone())
        .ok_or_else(|| TaskFlowError::Internal("agent-tunnel service unavailable".into()))?;
    let host_hint = extract_host_hint_from_headers(&headers);
    let git_handler = build_tunnel_builtin_git_handler(s.git_handle.clone(), node_id.clone());
    Ok(ws.max_message_size(512 * 1024).on_upgrade(move |socket| {
        hub.accept_websocket_with_git_handler(socket, node_id, host_hint, Some(git_handler))
    }))
}

async fn healthz() -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn get_auth_status(State(s): State<HttpState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "admin_auth_required": !s.admin_api_token.is_empty(),
    }))
}

// -----------------------------------------------------------------------------
// Builtin Git Smart HTTP Handlers
// -----------------------------------------------------------------------------

#[derive(Deserialize)]
struct GitInfoRefsQuery {
    service: Option<String>,
}

async fn git_info_refs(
    State(s): State<HttpState>,
    Path(ws_repo): Path<String>,
    Query(q): Query<GitInfoRefsQuery>,
    headers: HeaderMap,
) -> Response {
    let Ok(gl) = s.git_handle.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    gl.handle_info_refs(&ws_repo, q.service.as_deref(), &headers)
        .await
}

async fn git_upload_pack(
    State(s): State<HttpState>,
    Path(ws_repo): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(gl) = s.git_handle.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    gl.handle_upload_pack(&ws_repo, &headers, body).await
}

async fn git_receive_pack(
    State(s): State<HttpState>,
    Path(ws_repo): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(gl) = s.git_handle.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    gl.handle_receive_pack(&ws_repo, &headers, body).await
}

// -----------------------------------------------------------------------------
// Updates & Scripts Handlers
// -----------------------------------------------------------------------------

fn resolve_control_base_url(headers: &HeaderMap, fallback_health: &str) -> String {
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| *s == "https" || *s == "http")
        .unwrap_or("http");
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        let trimmed = host.trim();
        if !trimmed.is_empty() {
            return format!("{scheme}://{trimmed}");
        }
    }
    fallback_health.trim_end_matches("/healthz").to_string()
}

async fn get_update_status(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<UpdateStatusResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        s.update_coord
            .get_status_with_handle(&s.repo_handle)
            .await?,
    ))
}

async fn post_check_updates(
    State(s): State<HttpState>,
    headers: HeaderMap,
    req_opt: Option<Json<UpdateCheckRequest>>,
) -> Result<Json<ReleaseManifest>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let prerelease = req_opt.and_then(|j| j.0.prerelease);
    Ok(Json(
        s.update_coord
            .check_latest_release_with_handle(&s.repo_handle, prerelease)
            .await?,
    ))
}

async fn post_apply_control_update(
    State(s): State<HttpState>,
    headers: HeaderMap,
    req_opt: Option<Json<TriggerControlUpdateRequest>>,
) -> Result<(StatusCode, Json<UpdateJob>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = req_opt.map(|j| j.0).unwrap_or_default();
    let job = s
        .update_coord
        .apply_control_update_with_handle(&s.repo_handle, req, &s.local_health_url)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn post_apply_node_update(
    State(s): State<HttpState>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
    req_opt: Option<Json<TriggerNodeUpdateRequest>>,
) -> Result<(StatusCode, Json<UpdateJob>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let base_url = resolve_control_base_url(&headers, &s.local_health_url);
    let req = req_opt.map(|j| j.0).unwrap_or_default();
    let job = s
        .update_coord
        .apply_node_update_with_handle(&s.repo_handle, &node_id, req, &base_url)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn post_prestage_node_update(
    State(s): State<HttpState>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
    req_opt: Option<Json<taskflow_proto::PrestageNodeUpdateRequest>>,
) -> Result<(StatusCode, Json<UpdateJob>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let base_url = resolve_control_base_url(&headers, &s.local_health_url);
    let req = req_opt.map(|j| j.0).unwrap_or_default();
    let job = s
        .update_coord
        .prestage_node_update_with_handle(&s.repo_handle, &node_id, req, &base_url)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn post_batch_apply_nodes(
    State(s): State<HttpState>,
    headers: HeaderMap,
    req_opt: Option<Json<BatchNodeUpdateRequest>>,
) -> Result<Json<BatchNodeUpdateResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let base_url = resolve_control_base_url(&headers, &s.local_health_url);
    let req = req_opt.map(|j| j.0).unwrap_or_default();
    Ok(Json(
        s.update_coord
            .batch_apply_node_updates(&s.repo_handle, req, &base_url)
            .await?,
    ))
}

async fn post_batch_prestage_nodes(
    State(s): State<HttpState>,
    headers: HeaderMap,
    req_opt: Option<Json<taskflow_proto::BatchPrestageNodesRequest>>,
) -> Result<Json<taskflow_proto::BatchPrestageNodesResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let base_url = resolve_control_base_url(&headers, &s.local_health_url);
    let req = req_opt.map(|j| j.0).unwrap_or_default();
    Ok(Json(
        s.update_coord
            .batch_prestage_nodes(&s.repo_handle, req, &base_url)
            .await?,
    ))
}

#[derive(Debug, Deserialize, Default)]
struct UpdateJobsQuery {
    limit: Option<i64>,
}

async fn get_update_jobs(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<UpdateJobsQuery>,
) -> Result<Json<Vec<UpdateJob>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let limit = q.limit.unwrap_or(100).clamp(1, 500);
    Ok(Json(lease.list_update_jobs(limit).await?))
}

#[derive(Debug, Deserialize, Default)]
struct CancelUpdateJobBody {
    reason: Option<String>,
}

async fn post_cancel_update_job(
    State(s): State<HttpState>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
    body_opt: Option<Json<CancelUpdateJobBody>>,
) -> Result<Json<CancelUpdateJobResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let reason = body_opt
        .and_then(|b| b.0.reason)
        .filter(|r| !r.trim().is_empty())
        .unwrap_or_else(|| "cancelled by operator".to_string());
    Ok(Json(
        s.update_coord
            .cancel_job_with_handle(&s.repo_handle, &job_id, &reason)
            .await?,
    ))
}

async fn get_update_rollouts(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<UpdateJobsQuery>,
) -> Result<Json<Vec<UpdateRollout>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let limit = q.limit.unwrap_or(20).clamp(1, 100);
    Ok(Json(lease.list_update_rollouts(limit).await?))
}

async fn get_update_rollout_detail(
    State(s): State<HttpState>,
    Path(rollout_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let rollout = lease.get_update_rollout(&rollout_id).await?;
    let jobs = lease.list_jobs_by_rollout(&rollout_id).await?;
    Ok(Json(json!({
        "rollout": rollout,
        "jobs": jobs,
    })))
}

async fn post_cancel_update_rollout(
    State(s): State<HttpState>,
    Path(rollout_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<UpdateRollout>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        s.update_coord
            .cancel_rollout_with_handle(&s.repo_handle, &rollout_id)
            .await?,
    ))
}

async fn post_retry_failed_rollout(
    State(s): State<HttpState>,
    Path(rollout_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<BatchNodeUpdateResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let base_url = resolve_control_base_url(&headers, &s.local_health_url);
    Ok(Json(
        s.update_coord
            .retry_failed_rollout(&s.repo_handle, &rollout_id, &base_url)
            .await?,
    ))
}

async fn serve_install_agent_sh() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/x-shellscript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        INSTALL_AGENT_SH_LF.as_slice(),
    )
        .into_response()
}

async fn serve_install_agent_ps1() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        INSTALL_AGENT_PS1,
    )
        .into_response()
}

async fn serve_uninstall_agent_sh() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/x-shellscript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        UNINSTALL_AGENT_SH_LF.as_slice(),
    )
        .into_response()
}

async fn serve_uninstall_agent_ps1() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        UNINSTALL_AGENT_PS1,
    )
        .into_response()
}

async fn serve_uninstall_control_sh() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/x-shellscript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        UNINSTALL_CONTROL_SH_LF.as_slice(),
    )
        .into_response()
}

async fn serve_uninstall_control_ps1() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        UNINSTALL_CONTROL_PS1,
    )
        .into_response()
}

fn parse_http_byte_range(raw: &str, total_size: u64) -> Option<Result<(u64, u64), ()>> {
    let trimmed = raw.trim();
    let prefix = trimmed.get(..6)?;
    if !prefix.eq_ignore_ascii_case("bytes=") {
        return None;
    }
    let spec = &trimmed[6..];
    if spec.contains(',') {
        return None;
    }
    let (start_s, end_s) = spec.trim().split_once('-')?;
    let start_s = start_s.trim();
    let end_s = end_s.trim();
    let parse_u64_digits = |s: &str| -> Option<u64> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse::<u64>().ok()
    };
    if total_size == 0 {
        return Some(Err(()));
    }
    if start_s.is_empty() {
        let Some(suffix_len) = parse_u64_digits(end_s).filter(|&v| v > 0) else {
            return Some(Err(()));
        };
        let start = total_size.saturating_sub(suffix_len);
        return Some(Ok((start, total_size - 1)));
    }
    let Some(start) = parse_u64_digits(start_s) else {
        return Some(Err(()));
    };
    if start >= total_size {
        return Some(Err(()));
    }
    let end = if end_s.is_empty() {
        total_size - 1
    } else {
        let Some(e) = parse_u64_digits(end_s) else {
            return Some(Err(()));
        };
        if e < start {
            return Some(Err(()));
        }
        e.min(total_size - 1)
    };
    Some(Ok((start, end)))
}

fn stream_bounded_file(file: tokio::fs::File, remaining: u64) -> Body {
    let stream = try_unfold((file, remaining), |(mut f, rem)| async move {
        if rem == 0 {
            return Ok::<Option<(Bytes, (tokio::fs::File, u64))>, std::io::Error>(None);
        }
        let to_read = usize::try_from(rem.min(64 * 1024)).unwrap_or(64 * 1024);
        let mut buf = vec![0u8; to_read];
        let n = f.read(&mut buf).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "cached package truncated while streaming",
            ));
        }
        buf.truncate(n);
        Ok(Some((Bytes::from(buf), (f, rem.saturating_sub(n as u64)))))
    });
    Body::from_stream(stream)
}

async fn internal_download_package(
    State(s): State<HttpState>,
    method: Method,
    headers: HeaderMap,
    Path((version, platform, role_raw)): Path<(String, String, String)>,
) -> Result<Response, AppHttpError> {
    validate_version_segment(&version)?;
    validate_path_segment("platform", &platform)?;
    let role = UpdateRole::parse(&role_raw)
        .ok_or_else(|| TaskFlowError::InvalidRequest(format!("invalid role {role_raw}")))?;

    if headers.contains_key("X-TaskFlow-Cluster-Token") {
        check_cluster_auth(&s, &headers)?;
    }
    let has_valid_cluster = !s.cluster_token.is_empty() && check_cluster_auth(&s, &headers).is_ok();
    let has_valid_admin = !s.admin_api_token.is_empty() && check_admin_auth(&s, &headers).is_ok();
    let has_explicit_auth = has_valid_cluster || has_valid_admin;
    let is_open_dev = s.cluster_token.is_empty() && s.admin_api_token.is_empty();

    let pkg = if method == Method::HEAD {
        s.update_coord
            .open_cached_package_metadata_with_handle(&s.repo_handle, &version, &platform, role)
            .await?
    } else {
        s.update_coord
            .open_cached_package_file_with_handle_opts(
                &s.repo_handle,
                &version,
                &platform,
                role,
                has_explicit_auth || is_open_dev,
                has_explicit_auth,
            )
            .await?
    };

    let (file_opt, total_size) = if method == Method::HEAD {
        let sz = tokio::fs::metadata(&pkg.path)
            .await
            .map(|m| m.len())
            .unwrap_or(pkg.size_bytes);
        (None, sz)
    } else {
        let f = tokio::fs::File::open(&pkg.path)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("open cached package failed: {e}")))?;
        let sz = f
            .metadata()
            .await
            .map(|m| m.len())
            .unwrap_or(pkg.size_bytes);
        (Some(f), sz)
    };

    let etag = format!("\"{}\"", pkg.sha256);

    // RFC 9110 §13.1.5 requires strong ETag comparison (reject weak W/ ETags and unquoted values).
    let if_range_matches = headers
        .get(header::IF_RANGE)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .is_none_or(|raw_ir| raw_ir == etag);

    let requested_range = if if_range_matches {
        headers
            .get(header::RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| parse_http_byte_range(raw, total_size))
    } else {
        None
    };

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    resp_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{}\"", pkg.filename)) {
        resp_headers.insert(header::CONTENT_DISPOSITION, v);
    }
    if let Ok(v) = HeaderValue::from_str(&etag) {
        resp_headers.insert(header::ETAG, v);
    }
    if let Ok(v) = HeaderValue::from_str(&pkg.sha256) {
        resp_headers.insert(header::HeaderName::from_static("x-taskflow-sha256"), v);
    }
    if let Ok(v) = HeaderValue::from_str(&pkg.version) {
        resp_headers.insert(header::HeaderName::from_static("x-taskflow-version"), v);
    }

    match requested_range {
        Some(Err(())) => {
            if let Ok(v) = HeaderValue::from_str(&format!("bytes */{total_size}")) {
                resp_headers.insert(header::CONTENT_RANGE, v);
            }
            resp_headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
            Ok((
                StatusCode::RANGE_NOT_SATISFIABLE,
                resp_headers,
                Body::empty(),
            )
                .into_response())
        }
        Some(Ok((start, end))) => {
            let len = end - start + 1;
            if let Ok(v) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total_size}")) {
                resp_headers.insert(header::CONTENT_RANGE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&len.to_string()) {
                resp_headers.insert(header::CONTENT_LENGTH, v);
            }
            if let Some(mut file) = file_opt {
                file.seek(SeekFrom::Start(start)).await.map_err(|e| {
                    TaskFlowError::Internal(format!("seek cached package failed: {e}"))
                })?;
                Ok((
                    StatusCode::PARTIAL_CONTENT,
                    resp_headers,
                    stream_bounded_file(file, len),
                )
                    .into_response())
            } else {
                Ok((StatusCode::PARTIAL_CONTENT, resp_headers, Body::empty()).into_response())
            }
        }
        None => {
            if let Ok(v) = HeaderValue::from_str(&total_size.to_string()) {
                resp_headers.insert(header::CONTENT_LENGTH, v);
            }
            if let Some(file) = file_opt {
                Ok((
                    StatusCode::OK,
                    resp_headers,
                    stream_bounded_file(file, total_size),
                )
                    .into_response())
            } else {
                Ok((StatusCode::OK, resp_headers, Body::empty()).into_response())
            }
        }
    }
}

// -----------------------------------------------------------------------------
// Overview & Nodes
// -----------------------------------------------------------------------------

async fn get_overview(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<Value>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let summary = s.runtime_health.summary();
    let mut overview = lease.get_overview(summary).await?;
    if let Ok(nodes) = lease.list_nodes().await {
        let mut offline_tunnel_count = 0i64;
        for n in nodes {
            if n.node.admin_status == NodeAdminStatus::Online
                && n.node.health_status == NodeHealthStatus::Healthy
                && !s.transport.is_node_schedulable_transport(&n.node).await
            {
                offline_tunnel_count += 1;
            }
        }
        overview.schedulable_nodes = (overview.schedulable_nodes - offline_tunnel_count).max(0);
    }
    Ok(Json(serde_json::to_value(overview).unwrap()))
}

async fn list_nodes(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<Vec<WorkerNodeView>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let mut nodes = lease.list_nodes().await?;
    s.transport.enrich_node_views(&mut nodes).await;
    Ok(Json(nodes))
}

async fn create_node_admin(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(mut req): Json<CreateNodeRequest>,
) -> Result<(StatusCode, Json<WorkerNodeView>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    validate_admin_create_node_request(&mut req)?;
    dispatch_register_node(&s, req).await
}

fn validate_admin_create_node_request(req: &mut CreateNodeRequest) -> Result<(), TaskFlowError> {
    let ep = req.endpoint.trim().to_string();
    let mut clean_node_id = req
        .node_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    if taskflow_proto::is_tunnel_endpoint(&ep) {
        let tun_id = ep[taskflow_proto::TUNNEL_ENDPOINT_PREFIX.len()..].trim();
        if tun_id.is_empty()
            || tun_id.chars().any(|c| {
                c.is_control() || c.is_whitespace() || matches!(c, '/' | '\\' | '?' | '#' | '%')
            })
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid tunnel endpoint '{ep}': node_id segment contains forbidden characters"
            )));
        }
        match clean_node_id.as_deref() {
            None => {
                clean_node_id = Some(tun_id.to_string());
            }
            Some(nid) if nid != tun_id => {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "tunnel endpoint '{ep}' does not match node_id '{nid}'; expected '{}'",
                    taskflow_proto::tunnel_endpoint_for(nid)
                )));
            }
            _ => {}
        }
        req.endpoint = taskflow_proto::tunnel_endpoint_for(tun_id);
    } else if taskflow_proto::is_sim_endpoint(&ep) {
        let sim_id = ep["sim://".len()..].trim();
        if sim_id.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "invalid sim:// endpoint: missing simulator identifier".into(),
            ));
        }
        req.endpoint = format!("sim://{sim_id}");
    } else {
        return Err(TaskFlowError::InvalidRequest(
            "manual node registration requires a tunnel://<node_id> (or sim://<id>) endpoint; HTTP direct endpoints are no longer supported".into(),
        ));
    }
    req.node_id = clean_node_id;
    Ok(())
}

async fn create_node_internal(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateNodeRequest>,
) -> Result<(StatusCode, Json<WorkerNodeView>), AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    dispatch_register_node(&s, req).await
}

async fn dispatch_register_node(
    s: &HttpState,
    req: CreateNodeRequest,
) -> Result<(StatusCode, Json<WorkerNodeView>), AppHttpError> {
    let lane = req.node_id.clone().unwrap_or_else(|| req.endpoint.clone());
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_NODES_REGISTER,
        Destination::Component(ComponentRef::module("node-registry")),
        NodeRegisterMsg(req),
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let mut node: WorkerNodeView = decode_reply(reply)?;
    s.transport.enrich_node_view(&mut node).await;
    Ok((StatusCode::CREATED, Json(node)))
}

async fn patch_node(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(req): Json<PatchNodeRequest>,
) -> Result<Json<WorkerNodeView>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_NODES_PATCH,
        Destination::Component(ComponentRef::module("node-registry")),
        NodePatchMsg {
            node_id: node_id.clone(),
            req,
        },
        MessageOptions {
            lane_key: Some(node_id),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let mut node: WorkerNodeView = decode_reply(reply)?;
    s.transport.enrich_node_view(&mut node).await;
    Ok(Json(node))
}

async fn delete_node(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.delete_node(&node_id).await?;
    drop(lease);
    let hub_opt = s
        .transport
        .hub_handle()
        .and_then(|h| h.acquire().ok())
        .map(|h| (*h).clone());
    if let Some(hub) = hub_opt {
        hub.disconnect_node(&node_id).await;
    }
    Ok(StatusCode::NO_CONTENT)
}

// -----------------------------------------------------------------------------
// v2.0 Workspaces (L1), WorkTasks (L2), TaskItems (L3), Runtime, Stream, Input
// -----------------------------------------------------------------------------

async fn list_workspaces(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<WorkspaceListQuery>,
) -> Result<Json<Vec<Workspace>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_workspaces(&query).await?))
}

#[derive(Debug, Deserialize, Default)]
struct GetWorkspaceQuery {
    #[serde(default)]
    compact: bool,
    #[serde(default)]
    items_limit: Option<usize>,
    #[serde(default)]
    states_limit: Option<usize>,
}

const DEFAULT_COMPACT_ITEMS_LIMIT: usize = 30;
const DEFAULT_COMPACT_STATES_LIMIT: usize = 30;
const MAX_COMPACT_LIMIT: usize = 200;
const COMPACT_FIELD_MAX_BYTES: usize = 512;
const COMPACT_OUTCOME_MAX_BYTES: usize = 2048;

fn truncate_utf8_with_ellipsis(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

fn is_terminal_item_status(status: TaskItemStatus) -> bool {
    matches!(
        status,
        TaskItemStatus::Completed | TaskItemStatus::Skipped | TaskItemStatus::Failed
    )
}

fn item_session_key_for_compact(item: &TaskItem) -> String {
    item.driver_config
        .as_ref()
        .and_then(|v| v.get("session_key"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("main")
        .to_string()
}

fn item_has_review_exemption(item: &TaskItem) -> bool {
    item.structured_outcome
        .as_ref()
        .and_then(|v| v.get("review_exemption"))
        .is_some_and(Value::is_object)
}

fn slim_guard_runs_json_array(arr: &[Value]) -> Value {
    let mut out = Vec::with_capacity(arr.len());
    for entry in arr {
        if let Value::Object(map) = entry {
            let mut next = map.clone();
            for key in ["output_tail_redacted", "output_tail"] {
                if let Some(Value::String(s)) = next.get_mut(key)
                    && s.len() > COMPACT_FIELD_MAX_BYTES
                {
                    *s = truncate_utf8_with_ellipsis(s, COMPACT_FIELD_MAX_BYTES);
                }
            }
            out.push(Value::Object(next));
        } else {
            out.push(entry.clone());
        }
    }
    Value::Array(out)
}

fn slim_terminal_task_item(mut it: TaskItem) -> TaskItem {
    if !is_terminal_item_status(it.status) {
        return it;
    }
    if it.exec_command.len() > COMPACT_FIELD_MAX_BYTES {
        it.exec_command = truncate_utf8_with_ellipsis(&it.exec_command, COMPACT_FIELD_MAX_BYTES);
    }
    if let Some(Value::Object(ref mut map)) = it.driver_config
        && let Some(Value::String(prompt)) = map.get_mut("prompt")
        && prompt.len() > COMPACT_FIELD_MAX_BYTES
    {
        *prompt = truncate_utf8_with_ellipsis(prompt, COMPACT_FIELD_MAX_BYTES);
    }
    for g in &mut it.guard_runs {
        if g.output_tail_redacted.len() > COMPACT_FIELD_MAX_BYTES {
            g.output_tail_redacted =
                truncate_utf8_with_ellipsis(&g.output_tail_redacted, COMPACT_FIELD_MAX_BYTES);
        }
    }
    if let Some(ref outcome) = it.structured_outcome {
        let mut cleaned_outcome = outcome.clone();
        if let Value::Object(ref mut map) = cleaned_outcome {
            for heavy_key in [
                "review_report_raw",
                "review_response_text",
                "data_repos_snapshot",
            ] {
                map.remove(heavy_key);
            }
        }
        let ser_len = serde_json::to_string(&cleaned_outcome)
            .map(|s| s.len())
            .unwrap_or(0);
        if ser_len > COMPACT_OUTCOME_MAX_BYTES
            && let Value::Object(map) = cleaned_outcome
        {
            let mut slim = serde_json::Map::new();
            for key in [
                "review_exemption",
                "summary",
                "status",
                "exit_code",
                "error",
                "turn_harvest",
                "session_key",
                "turn_count",
                "item_id",
                "verdict",
                "auto_review_trigger",
            ] {
                if let Some(val) = map.get(key) {
                    slim.insert(key.to_string(), val.clone());
                }
            }
            if let Some(Value::String(s)) = map.get("response_preview") {
                slim.insert(
                    "response_preview".to_string(),
                    Value::String(truncate_utf8_with_ellipsis(s, COMPACT_FIELD_MAX_BYTES)),
                );
            }
            if let Some(Value::Array(grs)) = map.get("guard_runs") {
                slim.insert("guard_runs".to_string(), slim_guard_runs_json_array(grs));
            }
            slim.insert("_compacted".to_string(), Value::Bool(true));
            it.structured_outcome = Some(Value::Object(slim));
        } else {
            it.structured_outcome = Some(cleaned_outcome);
        }
    }
    it
}

fn compact_workspace_detail_items(
    workspace: &Workspace,
    items: Vec<TaskItem>,
    dispatched_drafts_by_item: &std::collections::BTreeMap<String, String>,
    active_review_cycle: Option<&taskflow_proto::WorkspaceReviewCycle>,
    managed_subsessions: &[taskflow_proto::WorkspaceManagedSubsession],
    items_limit: usize,
) -> (Vec<TaskItem>, bool) {
    let total = items.len();
    let mut pinned_ids: std::collections::HashSet<String> = std::collections::HashSet::new();
    if let Some(ref aid) = workspace.active_item_id
        && !aid.trim().is_empty()
    {
        pinned_ids.insert(aid.clone());
    }
    for k in dispatched_drafts_by_item.keys() {
        pinned_ids.insert(k.clone());
    }
    for sub in managed_subsessions {
        if !matches!(
            sub.status,
            ManagedSubsessionStatus::Destroyed | ManagedSubsessionStatus::Cancelled
        ) {
            pinned_ids.insert(sub.item_id.clone());
            if let Some(ref rid) = sub.review_item_id
                && !rid.trim().is_empty()
            {
                pinned_ids.insert(rid.clone());
            }
        }
    }
    if let Some(cyc) = active_review_cycle {
        pinned_ids.insert(cyc.source_item_id.clone());
        if let Some(ref rid) = cyc.current_review_item_id {
            pinned_ids.insert(rid.clone());
        }
        if let Some(ref mid) = cyc.current_remediate_item_id {
            pinned_ids.insert(mid.clone());
        }
    }
    for it in &items {
        if !is_terminal_item_status(it.status) {
            pinned_ids.insert(it.item_id.clone());
        }
    }
    // Pin the latest item carrying `review_exemption` per session_key so UI badges stay accurate.
    let mut latest_exemption_by_session: std::collections::HashMap<String, (&str, &str, &str)> =
        std::collections::HashMap::new();
    for it in &items {
        if !item_has_review_exemption(it) {
            continue;
        }
        let sk = item_session_key_for_compact(it);
        let replace = latest_exemption_by_session
            .get(&sk)
            .is_none_or(|prev| (it.updated_at.as_str(), it.item_id.as_str()) > (prev.0, prev.1));
        if replace {
            latest_exemption_by_session.insert(
                sk,
                (
                    it.updated_at.as_str(),
                    it.item_id.as_str(),
                    it.item_id.as_str(),
                ),
            );
        }
    }
    for (_, _, iid) in latest_exemption_by_session.into_values() {
        pinned_ids.insert(iid.to_string());
    }
    // Pin direct `depends_on` targets of already-pinned items so Live Console unmetDeps checks stay accurate.
    let dep_ids: Vec<String> = items
        .iter()
        .filter(|it| pinned_ids.contains(&it.item_id))
        .flat_map(|it| it.depends_on.iter())
        .map(|d| d.trim())
        .filter(|d| !d.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    for dep_id in dep_ids {
        pinned_ids.insert(dep_id);
    }

    let mut terminal_candidates: Vec<(&str, &str)> = items
        .iter()
        .filter(|it| !pinned_ids.contains(&it.item_id))
        .map(|it| (it.updated_at.as_str(), it.item_id.as_str()))
        .collect();
    terminal_candidates.sort_by(|a, b| b.cmp(a));
    for (_, iid) in terminal_candidates.into_iter().take(items_limit) {
        pinned_ids.insert(iid.to_string());
    }

    let retained: Vec<TaskItem> = items
        .into_iter()
        .filter(|it| pinned_ids.contains(&it.item_id))
        .map(slim_terminal_task_item)
        .collect();
    let truncated = retained.len() < total;
    (retained, truncated)
}

async fn get_workspace(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(query): Query<GetWorkspaceQuery>,
) -> Result<Json<WorkspaceDetailResponse>, AppHttpError> {
    if check_admin_auth(&s, &headers).is_err() && check_cluster_auth(&s, &headers).is_err() {
        return Err(TaskFlowError::Unauthorized("missing admin or cluster token".into()).into());
    }
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let workspace = lease.get_workspace(&ws_id).await?;
    let (
        tasks,
        items,
        states,
        migrations,
        dispatched_drafts_by_item,
        linked_drafts,
        queued_turns,
        active_review_cycle,
        review_cycles,
        managed_subsessions,
    ) = tokio::try_join!(
        lease.list_work_tasks(&ws_id),
        lease.list_workspace_items(&ws_id),
        lease.list_workspace_states(&ws_id),
        lease.list_workspace_migrations(&ws_id, 50),
        lease.list_dispatched_drafts_by_item(&ws_id),
        lease.list_workspace_linked_drafts(&ws_id),
        lease.list_workspace_queued_turns(&ws_id),
        lease.get_blocking_review_cycle(&ws_id),
        lease.list_workspace_review_cycles(&ws_id, 5),
        lease.list_workspace_managed_subsessions(&ws_id),
    )?;
    let mut managed_subsessions = managed_subsessions;
    hydrate_managed_subsessions(&mut managed_subsessions, &items, None);
    let total_items_count = items.len();
    let total_states_count = states.len();
    let (items, items_truncated, states, states_truncated) = if query.compact {
        let items_limit = query
            .items_limit
            .unwrap_or(DEFAULT_COMPACT_ITEMS_LIMIT)
            .clamp(1, MAX_COMPACT_LIMIT);
        let states_limit = query
            .states_limit
            .unwrap_or(DEFAULT_COMPACT_STATES_LIMIT)
            .clamp(1, MAX_COMPACT_LIMIT);
        let (compact_items, i_trunc) = compact_workspace_detail_items(
            &workspace,
            items,
            &dispatched_drafts_by_item,
            active_review_cycle.as_ref(),
            &managed_subsessions,
            items_limit,
        );
        let mut compact_states = states;
        let s_trunc = compact_states.len() > states_limit;
        if s_trunc {
            compact_states.truncate(states_limit);
        }
        // Keep full data_repos_snapshot only on the latest state; strip historical duplicates.
        for st in compact_states.iter_mut().skip(1) {
            st.data_repos_snapshot.clear();
        }
        (compact_items, i_trunc, compact_states, s_trunc)
    } else {
        (items, false, states, false)
    };
    Ok(Json(WorkspaceDetailResponse {
        workspace,
        tasks,
        items,
        states,
        migrations,
        dispatched_drafts_by_item,
        linked_drafts,
        queued_turns,
        active_review_cycle,
        review_cycles,
        managed_subsessions,
        compact: query.compact,
        items_truncated,
        total_items_count,
        states_truncated,
        total_states_count,
    }))
}

async fn create_workspace(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(mut req): Json<CreateWorkspaceRequest>,
) -> Result<(StatusCode, Json<Workspace>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    if let Some(ref ov) = req.auto_review_override {
        ov.validate().map_err(TaskFlowError::InvalidRequest)?;
    }
    validate_process_data_store(req.process_data_store.as_mut())?;
    let idem = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let lane = req
        .workspace_id
        .clone()
        .or_else(|| idem.clone())
        .unwrap_or_else(|| req.name.clone());
    let seed_markers: Vec<String> = req
        .seed_files
        .iter()
        .filter_map(|sf| {
            let p = sf.path.replace('\\', "/");
            let base = p.rsplit('/').next().unwrap_or(&p);
            for known in [
                "Cargo.toml",
                "go.mod",
                "package.json",
                "pyproject.toml",
                "Makefile",
                "frontend/index.html",
            ] {
                if p.eq_ignore_ascii_case(known) || base.eq_ignore_ascii_case(known) {
                    return Some(known.to_string());
                }
            }
            None
        })
        .collect();
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_CREATE,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceCreateMsg {
            req,
            idempotency_key: idem,
        },
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let ws: Workspace = decode_reply(reply)?;
    if let Ok(lease) = s.repo_handle.acquire()
        && let Err(err) = Box::pin(crate::auto_attach::trigger_workspace_auto_attach_by_policy(
            &lease,
            Some(&s.git_handle),
            &s.transport,
            &ws.workspace_id,
            &seed_markers,
        ))
        .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            error = %err,
            "workspace auto-attach evaluation failed after create_workspace"
        );
    }
    s.triage_coord
        .notify_workspace_catalog_changed("workspace_created");
    Ok((StatusCode::CREATED, Json(ws)))
}

async fn patch_workspace(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(mut req): Json<PatchWorkspaceRequest>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    if let Some(ref ov) = req.auto_review_override {
        ov.validate().map_err(TaskFlowError::InvalidRequest)?;
    }
    validate_process_data_store(req.process_data_store.as_mut())?;
    let pds_patched = req.process_data_store.is_some();
    let auto_review_patched = req.auto_review_override.is_some();
    let force_remove_dirty = req.force_remove_dirty;
    let metadata_patched = req.name.is_some()
        || req.common_goal.is_some()
        || req.retention_policy.is_some()
        || req.context_manifest.is_some();
    let catalog_relevant = req.name.is_some()
        || req.common_goal.is_some()
        || req.routing_keywords.is_some()
        || req.affinity_tags.is_some();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let prev_ws = lease.get_workspace(&ws_id).await?;
    let removed_repos: Vec<(String, String)> = if let (Some(prev_pds), Some(next_pds)) = (
        prev_ws.process_data_store.as_ref(),
        req.process_data_store.as_ref(),
    ) && prev_pds.enabled
        && next_pds.enabled
        && prev_pds.layout_mode == DataStoreLayoutMode::MultiSubdir
        && next_pds.layout_mode == DataStoreLayoutMode::MultiSubdir
    {
        prev_pds
            .effective_repos()
            .into_iter()
            .filter(|pr| {
                !next_pds
                    .repos
                    .iter()
                    .any(|nr| nr.enabled && nr.repo_id.eq_ignore_ascii_case(&pr.repo_id))
            })
            .map(|pr| (pr.repo_id.clone(), pr.effective_mount_path()))
            .collect()
    } else {
        Vec::new()
    };
    let (branch_changed_repos, single_branch_changed): (Vec<String>, bool) =
        if let (Some(prev_pds), Some(next_pds)) = (
            prev_ws.process_data_store.as_ref(),
            req.process_data_store.as_ref(),
        ) && prev_pds.enabled
            && next_pds.enabled
        {
            if prev_pds.layout_mode == DataStoreLayoutMode::MultiSubdir
                && next_pds.layout_mode == DataStoreLayoutMode::MultiSubdir
            {
                let prev_active = prev_pds.effective_repos();
                let changed = next_pds
                    .effective_repos()
                    .into_iter()
                    .filter(|nr| {
                        prev_active
                            .iter()
                            .find(|pr| pr.repo_id.eq_ignore_ascii_case(&nr.repo_id))
                            .is_some_and(|pr| pr.effective_branch() != nr.effective_branch())
                    })
                    .map(|nr| nr.repo_id)
                    .collect();
                (changed, false)
            } else if prev_pds.layout_mode == DataStoreLayoutMode::SingleRoot
                && next_pds.layout_mode == DataStoreLayoutMode::SingleRoot
            {
                (
                    Vec::new(),
                    prev_pds.effective_branch() != next_pds.effective_branch(),
                )
            } else {
                (Vec::new(), false)
            }
        } else {
            (Vec::new(), false)
        };
    let topology_changed = !removed_repos.is_empty()
        || !branch_changed_repos.is_empty()
        || single_branch_changed
        || match (
            prev_ws.process_data_store.as_ref(),
            req.process_data_store.as_ref(),
        ) {
            (Some(prev), Some(next)) => {
                next.enabled != prev.enabled
                    || next.repos.len() != prev.repos.len()
                    || next.repos.iter().any(|nr| {
                        nr.enabled
                            && !prev.repos.iter().any(|pr| {
                                pr.enabled && pr.repo_id.eq_ignore_ascii_case(&nr.repo_id)
                            })
                    })
            }
            (None, Some(next)) => next.enabled,
            _ => false,
        };

    let layout_immutable_violation = prev_ws
        .process_data_store
        .as_ref()
        .is_some_and(|p| p.enabled || p.layout_locked)
        && req.process_data_store.as_ref().is_some_and(|n| {
            !n.enabled
                || n.layout_mode
                    != prev_ws
                        .process_data_store
                        .as_ref()
                        .map(|p| p.layout_mode)
                        .unwrap_or_default()
        });
    let topology_active_locked = matches!(
        prev_ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput | WorkspaceStatus::Migrating
    );

    let need_removal_live_check = !removed_repos.is_empty() && !force_remove_dirty;
    let need_branch_live_check = !branch_changed_repos.is_empty() || single_branch_changed;
    // Enforce C3 dirty/unpushed removal & branch-switch guards before persisting on hosted workspaces.
    if (need_removal_live_check || need_branch_live_check)
        && !layout_immutable_violation
        && !topology_active_locked
        && prev_ws.status != WorkspaceStatus::Unbound
        && prev_ws.current_epoch > 0
        && let Some(ref node_id) = prev_ws.assigned_node_id
    {
        let node_cand = lease.get_node(node_id).await.ok().filter(|n| {
            n.node.admin_status == NodeAdminStatus::Online
                && n.node.health_status == NodeHealthStatus::Healthy
                && !n.node.endpoint.trim().is_empty()
                && !taskflow_proto::is_sim_endpoint(&n.node.endpoint)
        });
        let node = match node_cand {
            Some(n) if s.transport.is_tunnel_connected(&n.node.node_id).await => Some(n),
            _ => None,
        };
        if node.is_none() {
            if need_removal_live_check {
                let ids: Vec<&str> = removed_repos.iter().map(|(id, _)| id.as_str()).collect();
                return Err(TaskFlowError::Conflict(format!(
                    "DIRTY_REPO_REMOVAL_GUARD: 承载节点离线或不可达，无法核对待移除子仓库 [{}] 的未提交或未推送变更；请节点在线后再试或传入 force_remove_dirty=true 强制移除",
                    ids.join(", ")
                ))
                .into());
            }
        } else if let Some(n) = node {
            let live_res = fetch_live_workspace_git_status(
                &s.repo_handle,
                &s.git_handle,
                &s.transport,
                s.control_advertise_url.as_deref(),
                &prev_ws,
                &n,
                &WorkspaceGitStatusQuery {
                    refresh_remote: false,
                    scope: taskflow_proto::GitStatusScopeFilter::Data,
                    force: true,
                    include_diff_stat: false,
                    ..Default::default()
                },
                Duration::from_secs(8),
            )
            .await;
            let live = match live_res {
                Ok(l) => l,
                Err(err) => {
                    if need_removal_live_check {
                        return Err(TaskFlowError::Conflict(format!(
                            "DIRTY_REPO_REMOVAL_GUARD: 核对节点数据目录状态失败 ({err})，请重试或传入 force_remove_dirty=true 强制移除"
                        ))
                        .into());
                    }
                    return Err(TaskFlowError::Conflict(format!(
                        "DIRTY_REPO_BRANCH_CHANGE_GUARD: 核对节点数据目录状态失败 ({err})，无法安全切换分支"
                    ))
                    .into());
                }
            };
            if need_removal_live_check {
                let dirty_ids: Vec<String> = removed_repos
                    .iter()
                    .filter_map(|(rid, _)| {
                        let nr = live
                            .data_repos
                            .iter()
                            .find(|x| x.repo_id.eq_ignore_ascii_case(rid));
                        match nr {
                            Some(x)
                                if x.status.dirty_count > 0
                                    || x.status.has_uncommitted_changes
                                    || x.status.ahead_count.unwrap_or(0) > 0 =>
                            {
                                Some(format!(
                                    "{}(dirty={}, ahead={})",
                                    x.repo_id,
                                    x.status.dirty_count,
                                    x.status.ahead_count.unwrap_or(0)
                                ))
                            }
                            _ => None,
                        }
                    })
                    .collect();
                if !dirty_ids.is_empty() {
                    return Err(TaskFlowError::Conflict(format!(
                        "DIRTY_REPO_REMOVAL_GUARD: 以下待移除子仓库存在未提交或未推送变更：{}；请先提交推送或确认传入 force_remove_dirty=true 强制移除",
                        dirty_ids.join(", ")
                    ))
                    .into());
                }
            }
            if need_branch_live_check {
                let mut dirty_branch_repos: Vec<String> = branch_changed_repos
                    .iter()
                    .filter_map(|rid| {
                        let nr = live
                            .data_repos
                            .iter()
                            .find(|x| x.repo_id.eq_ignore_ascii_case(rid));
                        match nr {
                            Some(x)
                                if x.status.dirty_count > 0
                                    || x.status.has_uncommitted_changes
                                    || x.status.ahead_count.unwrap_or(0) > 0 =>
                            {
                                Some(format!(
                                    "{}(dirty={}, ahead={})",
                                    x.repo_id,
                                    x.status.dirty_count,
                                    x.status.ahead_count.unwrap_or(0)
                                ))
                            }
                            _ => None,
                        }
                    })
                    .collect();
                if single_branch_changed
                    && (live.data_repo.dirty_count > 0
                        || live.data_repo.has_uncommitted_changes
                        || live.data_repo.ahead_count.unwrap_or(0) > 0)
                {
                    dirty_branch_repos.push(format!(
                        "default(dirty={}, ahead={})",
                        live.data_repo.dirty_count,
                        live.data_repo.ahead_count.unwrap_or(0)
                    ));
                }
                if !dirty_branch_repos.is_empty() {
                    return Err(TaskFlowError::Conflict(format!(
                        "DIRTY_REPO_BRANCH_CHANGE_GUARD: 以下待切换分支的数据仓库存在未提交或未推送变更：{}；请先提交推送或清理后再切换分支",
                        dirty_branch_repos.join(", ")
                    ))
                    .into());
                }
            }
        }
    }

    let mut updated = lease.patch_workspace(&ws_id, req).await?;
    if updated.resource_bundle_digest != prev_ws.resource_bundle_digest {
        let (dispatched, _) = crate::resource_sync::propagate_workspace_resource_updates(
            &lease,
            &s.transport,
            std::slice::from_ref(&updated.workspace_id),
        )
        .await;
        if dispatched > 0
            && let Ok(fresh) = lease.get_workspace(&updated.workspace_id).await
        {
            updated = fresh;
        }
    }
    let gov_policy_bumped = updated.governance_policy_revision > prev_ws.governance_policy_revision;
    let rollback_gov_guard = build_pds_rollback_gov_guard(
        prev_ws.process_data_store.as_ref(),
        updated.process_data_store.as_ref(),
        prev_ws.auto_review_override.as_ref(),
        updated.auto_review_override.as_ref(),
        prev_ws.governance_policy_revision,
        updated.governance_policy_revision,
    );
    let online_node_target = if (pds_patched || metadata_patched || auto_review_patched)
        && updated.status != WorkspaceStatus::Unbound
        && updated.status != WorkspaceStatus::Migrating
        && updated.current_epoch > 0
        && let Some(ref node_id) = updated.assigned_node_id
        && let Ok(node) = lease.get_node(node_id).await
        && s.transport.is_node_live_reachable(&node.node).await
    {
        Some(node_id.clone())
    } else {
        None
    };

    if pds_patched && let Some(ref target_node_id) = online_node_target {
        let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(
            &lease,
            updated.process_data_store.as_ref(),
        )
        .await;
        let sync_req = SyncDataRepoConfigRequest {
            workspace_id: updated.workspace_id.clone(),
            work_dir: Some(updated.work_dir.clone()),
            epoch: updated.current_epoch,
            instance_token: updated.instance_token.clone().unwrap_or_default(),
            process_data_store: resolved_pds,
            force_remove_dirty,
            removed_repo_mounts: removed_repos,
        };
        let url_path = format!(
            "/agent/v1/workspaces/{}/data-repo/config",
            updated.workspace_id
        );
        match s
            .transport
            .post_json(
                target_node_id,
                &url_path,
                &sync_req,
                Some(Duration::from_secs(if topology_changed { 30 } else { 5 })),
            )
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                let bytes = resp.bytes().await.unwrap_or_default();
                if status.is_success() {
                    if let Ok(parsed) = serde_json::from_slice::<SyncDataRepoConfigResponse>(&bytes)
                        && lease
                            .update_workspace_data_repos_state(
                                &updated.workspace_id,
                                None,
                                parsed.data_repo_branch.as_deref(),
                                parsed.data_repo_head_sha.as_deref(),
                                parsed.data_repo_dirty_count,
                                updated.data_disk_used_mb,
                                (!parsed.data_repos_state.is_empty())
                                    .then_some(parsed.data_repos_state.as_slice()),
                            )
                            .await
                            .is_ok()
                        && let Ok(fresh) = lease.get_workspace(&updated.workspace_id).await
                    {
                        updated = fresh;
                    }
                } else if topology_changed
                    && !(updated.status == WorkspaceStatus::Paused
                        && status == reqwest::StatusCode::NOT_FOUND
                        && String::from_utf8_lossy(&bytes)
                            .to_ascii_lowercase()
                            .contains("not hosted on node"))
                {
                    let _ = lease
                        .restore_workspace_process_data_store(
                            &updated.workspace_id,
                            prev_ws.process_data_store.as_ref(),
                            rollback_gov_guard,
                        )
                        .await;
                    let _ = lease
                        .update_workspace_data_repos_state(
                            &updated.workspace_id,
                            None,
                            prev_ws.data_repo_branch.as_deref(),
                            prev_ws.data_repo_head_sha.as_deref(),
                            prev_ws.data_repo_dirty_count,
                            prev_ws.data_disk_used_mb,
                            (!prev_ws.data_repos_state.is_empty())
                                .then_some(prev_ws.data_repos_state.as_slice()),
                        )
                        .await;
                    return Err(decode_agent_err(status, &bytes).await);
                }
            }
            Err(err) if topology_changed => {
                let _ = lease
                    .restore_workspace_process_data_store(
                        &updated.workspace_id,
                        prev_ws.process_data_store.as_ref(),
                        rollback_gov_guard,
                    )
                    .await;
                let _ = lease
                    .update_workspace_data_repos_state(
                        &updated.workspace_id,
                        None,
                        prev_ws.data_repo_branch.as_deref(),
                        prev_ws.data_repo_head_sha.as_deref(),
                        prev_ws.data_repo_dirty_count,
                        prev_ws.data_disk_used_mb,
                        (!prev_ws.data_repos_state.is_empty())
                            .then_some(prev_ws.data_repos_state.as_slice()),
                    )
                    .await;
                return Err(TaskFlowError::Conflict(format!(
                    "AGENT_DATA_CONFIG_SYNC_FAILED: 节点同步数据仓库配置失败 ({err})"
                ))
                .into());
            }
            Err(_) => {}
        }
    }

    if (metadata_patched || gov_policy_bumped)
        && let Some(ref target_node_id) = online_node_target
    {
        let gov_update = match resolve_governance_sync_update(&lease, &updated).await {
            Ok(up) => up,
            Err(err) => {
                tracing::warn!(
                    workspace_id = %updated.workspace_id,
                    error = %err,
                    "compile_effective_governance_policy failed on patch_workspace; skipping governance sync payload"
                );
                GovernanceSyncUpdate::Skip
            }
        };
        let (sync_resp, synced_gov_rev) = send_workspace_metadata_sync_to_endpoint_with_gov(
            &s.transport,
            target_node_id,
            &updated,
            false,
            false,
            vec![],
            gov_update,
        )
        .await;
        if sync_resp.is_some()
            && let Some(rev) = synced_gov_rev
        {
            let _ = lease
                .mark_workspace_governance_synced(&updated.workspace_id, rev)
                .await;
        }
    }
    if pds_patched
        && let Err(err) = Box::pin(crate::auto_attach::trigger_workspace_auto_attach_by_policy(
            &lease,
            Some(&s.git_handle),
            &s.transport,
            &updated.workspace_id,
            &[],
        ))
        .await
    {
        tracing::warn!(
            workspace_id = %updated.workspace_id,
            error = %err,
            "workspace auto-attach evaluation failed after patch_workspace pds update"
        );
    }
    if catalog_relevant {
        s.triage_coord
            .notify_workspace_catalog_changed("workspace_patched");
    }
    Ok(Json(updated))
}

fn build_pds_rollback_gov_guard(
    prev_pds: Option<&ProcessDataStoreConfig>,
    updated_pds: Option<&ProcessDataStoreConfig>,
    prev_auto_review: Option<&taskflow_proto::WorkspaceAutoReviewOverride>,
    updated_auto_review: Option<&taskflow_proto::WorkspaceAutoReviewOverride>,
    prev_gov_rev: i64,
    updated_gov_rev: i64,
) -> Option<taskflow_storage::GovernanceRevRollbackGuard> {
    let pds_enabled_changed =
        prev_pds.is_some_and(|c| c.enabled) != updated_pds.is_some_and(|c| c.enabled);
    if !pds_enabled_changed {
        return None;
    }
    let auto_review_changed = updated_auto_review != prev_auto_review;
    let gov_rev_bumped_by_this_patch = updated_gov_rev == prev_gov_rev.max(0).saturating_add(1);
    Some(taskflow_storage::GovernanceRevRollbackGuard {
        pds_enabled_changed,
        expected_bumped_rev: updated_gov_rev,
        prev_rev: prev_gov_rev,
        allow_revert_to_prev: gov_rev_bumped_by_this_patch && !auto_review_changed,
    })
}

pub(crate) enum GovernanceSyncUpdate {
    Skip,
    Clear { policy_revision: i64 },
    Apply(Box<EffectiveGovernancePolicy>),
}

pub(crate) async fn workspace_defaults_match_target_profile(
    repo: &TaskFlowRepo,
    ws: &taskflow_proto::Workspace,
    target_profile: &str,
    preferred_node_id: Option<&str>,
) -> bool {
    let target = target_profile.trim();
    if target.is_empty() {
        return true;
    }
    if let Some(ws_prof) = ws
        .default_acp_profile
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return ws_prof.eq_ignore_ascii_case(target);
    }
    let eff_default = resolve_effective_acp_profile(
        repo,
        None,
        Some(ws),
        preferred_node_id.or(ws.assigned_node_id.as_deref()),
    )
    .await;
    eff_default.eq_ignore_ascii_case(target)
}

pub async fn resolve_effective_acp_profile(
    repo: &TaskFlowRepo,
    explicit: Option<&str>,
    ws: Option<&Workspace>,
    preferred_node_id: Option<&str>,
) -> String {
    if let Some(p) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return p.to_string();
    }
    if let Some(p) = ws
        .and_then(|w| w.default_acp_profile.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return p.to_string();
    }
    let target_node = preferred_node_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            ws.and_then(|w| w.assigned_node_id.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    if let Ok(nodes) = repo.list_nodes().await {
        if let Some(nid) = target_node
            && let Some(nv) = nodes.iter().find(|n| n.node.node_id == nid)
            && let Some(ap) = nv
                .node
                .host_info
                .agent_profiles
                .iter()
                .find(|p| p.available && !p.id.trim().is_empty())
        {
            return ap.id.trim().to_string();
        }
        let mut online_nodes: Vec<_> = nodes
            .iter()
            .filter(|n| {
                n.node.admin_status == NodeAdminStatus::Online
                    && n.node.health_status == NodeHealthStatus::Healthy
            })
            .collect();
        online_nodes.sort_by(|a, b| a.node.node_id.cmp(&b.node.node_id));
        for nv in online_nodes {
            if let Some(ap) = nv
                .node
                .host_info
                .agent_profiles
                .iter()
                .find(|p| p.available && !p.id.trim().is_empty())
            {
                return ap.id.trim().to_string();
            }
        }
        let mut all_nodes: Vec<_> = nodes.iter().collect();
        all_nodes.sort_by(|a, b| a.node.node_id.cmp(&b.node.node_id));
        for nv in all_nodes {
            if let Some(ap) = nv
                .node
                .host_info
                .agent_profiles
                .iter()
                .find(|p| p.available && !p.id.trim().is_empty())
            {
                return ap.id.trim().to_string();
            }
        }
    }
    taskflow_proto::default_acp_profile_id()
}

pub(crate) async fn resolve_governance_sync_update(
    repo: &TaskFlowRepo,
    ws: &Workspace,
) -> Result<GovernanceSyncUpdate, String> {
    match repo
        .compile_effective_governance_policy(&ws.workspace_id)
        .await
    {
        Ok(Some(pol)) => Ok(GovernanceSyncUpdate::Apply(Box::new(pol))),
        Ok(None) => Ok(GovernanceSyncUpdate::Clear {
            policy_revision: ws.governance_policy_revision,
        }),
        Err(e) => Err(e.to_string()),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn send_workspace_metadata_sync_to_endpoint_with_gov(
    transport: &AgentTransport,
    node_id: &str,
    ws: &Workspace,
    force_reanchor: bool,
    rebuild_t2_memory: bool,
    prune_recent_delivery_keys: Vec<String>,
    gov_update: GovernanceSyncUpdate,
) -> (Option<SyncWorkspaceMetadataResponse>, Option<i64>) {
    send_workspace_metadata_sync_to_endpoint_full(
        transport,
        node_id,
        ws,
        force_reanchor,
        rebuild_t2_memory,
        prune_recent_delivery_keys,
        gov_update,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn send_workspace_metadata_sync_to_endpoint_full(
    transport: &AgentTransport,
    node_id: &str,
    ws: &Workspace,
    force_reanchor: bool,
    rebuild_t2_memory: bool,
    prune_recent_delivery_keys: Vec<String>,
    gov_update: GovernanceSyncUpdate,
    sanitize_context_json: bool,
) -> (Option<SyncWorkspaceMetadataResponse>, Option<i64>) {
    let (
        governance_policy_revision,
        effective_governance_policy,
        clear_governance_policy,
        synced_rev,
    ) = match gov_update {
        GovernanceSyncUpdate::Skip => (0, None, false, None),
        GovernanceSyncUpdate::Clear { policy_revision } => {
            (policy_revision, None, true, Some(policy_revision))
        }
        GovernanceSyncUpdate::Apply(pol) => {
            let rev = pol.policy_revision;
            (rev, Some(*pol), false, Some(rev))
        }
    };
    let meta_req = SyncWorkspaceMetadataRequest {
        workspace_id: ws.workspace_id.clone(),
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        name: Some(ws.name.clone()),
        common_goal: Some(ws.common_goal.clone()),
        retention_policy: Some(ws.retention_policy.clone()),
        context_manifest: ws.context_manifest.clone(),
        metadata_version: ws.metadata_version,
        force_reanchor,
        rebuild_t2_memory,
        sanitize_context_json,
        prune_recent_delivery_keys,
        governance_policy_revision,
        effective_governance_policy,
        clear_governance_policy,
        data_repo_exports: None,
    };
    let timeout_secs = if meta_req.force_reanchor
        || meta_req.rebuild_t2_memory
        || meta_req.sanitize_context_json
        || !meta_req.prune_recent_delivery_keys.is_empty()
    {
        30
    } else {
        10
    };
    let url_path = format!("/agent/v1/workspaces/{}/metadata/sync", ws.workspace_id);
    match transport
        .post_json(
            node_id,
            &url_path,
            &meta_req,
            Some(Duration::from_secs(timeout_secs)),
        )
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            match resp.json::<SyncWorkspaceMetadataResponse>().await {
                Ok(parsed) => (Some(parsed), synced_rev),
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %ws.workspace_id,
                        error = %err,
                        "workspace metadata/sync response JSON decode failed"
                    );
                    (None, None)
                }
            }
        }
        Ok(resp) => {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                status = %st,
                body = %body,
                "best-effort workspace metadata/sync returned non-2xx"
            );
            (None, None)
        }
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                error = %err,
                "best-effort workspace metadata/sync push failed"
            );
            (None, None)
        }
    }
}

pub(crate) async fn push_workspace_metadata_sync(
    repo: &TaskFlowRepo,
    transport: &AgentTransport,
    ws_id: &str,
) -> bool {
    let Ok(ws) = repo.get_workspace(ws_id).await else {
        return false;
    };
    if matches!(
        ws.status,
        WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
    ) || ws.current_epoch <= 0
    {
        return false;
    }
    let Some(ref node_id) = ws.assigned_node_id else {
        return false;
    };
    let Ok(node) = repo.get_node(node_id).await else {
        return false;
    };
    if node.node.admin_status == NodeAdminStatus::Offline
        || node.node.health_status != NodeHealthStatus::Healthy
        || node.node.endpoint.trim().is_empty()
        || taskflow_proto::is_sim_endpoint(&node.node.endpoint)
        || !transport.is_tunnel_connected(node_id).await
    {
        return false;
    }
    let gov_update = match resolve_governance_sync_update(repo, &ws).await {
        Ok(up) => up,
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                error = %err,
                "compile_effective_governance_policy failed on push_workspace_metadata_sync; skipping governance sync payload"
            );
            GovernanceSyncUpdate::Skip
        }
    };
    let (sync_resp, synced_gov_rev) = send_workspace_metadata_sync_to_endpoint_with_gov(
        transport,
        node_id,
        &ws,
        false,
        false,
        vec![],
        gov_update,
    )
    .await;
    if sync_resp.is_some() {
        if let Some(rev) = synced_gov_rev {
            let _ = repo
                .mark_workspace_governance_synced(&ws.workspace_id, rev)
                .await;
        }
        true
    } else {
        false
    }
}

async fn delete_workspace(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let ws = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_workspace(&ws_id).await?
    };
    if ws.status == WorkspaceStatus::Migrating {
        return Err(TaskFlowError::MigrationInProgress(format!(
            "workspace {ws_id} is currently migrating"
        ))
        .into());
    }

    let bound_node_target = if let Some(ref node_id) = ws.assigned_node_id {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .get_node(node_id)
            .await
            .ok()
            .filter(|n| {
                !n.node.endpoint.trim().is_empty()
                    && !taskflow_proto::is_sim_endpoint(&n.node.endpoint)
            })
            .map(|_| node_id.clone())
    } else {
        None
    };

    let affected_shared_consumers = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .list_consumer_workspace_ids_for_source("WORKSPACE_EXPORT", &ws_id)
            .await
            .map_err(|err| {
                tracing::warn!(
                    workspace_id = %ws_id,
                    error = %err,
                    "failed querying shared-context consumers before workspace deletion"
                );
                err
            })?
    };

    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_DELETE,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceDeleteMsg {
            workspace_id: ws_id.clone(),
        },
        MessageOptions {
            lane_key: Some(ws_id.clone()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let _: Value = decode_reply(reply)?;
    s.triage_coord
        .notify_workspace_catalog_changed("workspace_deleted");
    if !affected_shared_consumers.is_empty() {
        match s.repo_handle.acquire() {
            Ok(lease) => {
                let _ = Box::pin(
                    crate::shared_context_sync::recompute_and_propagate_shared_context_updates(
                        &lease,
                        Some(&s.git_handle),
                        &s.transport,
                        &affected_shared_consumers,
                    ),
                )
                .await;
            }
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_id,
                    error = %err,
                    "failed acquiring repo lease to refresh shared-context consumers after workspace deletion"
                );
            }
        }
    }

    // Stop active child process tree and clean active directory on bound Agent ONLY AFTER DB deletion succeeds.
    if let Some(target_node_id) = bound_node_target {
        let pause_req = serde_json::json!({
            "epoch": ws.current_epoch,
            "instance_token": ws.instance_token.clone().unwrap_or_default(),
            "action": "PAUSE"
        });
        let action_path = format!("/agent/v1/workspaces/{ws_id}/action");
        let _ = s
            .transport
            .post_json(&target_node_id, &action_path, &pause_req, None)
            .await;

        let gc_req = GcWorkspaceRequest {
            workspace_id: ws_id,
            work_dir: Some(ws.work_dir.clone()),
            expected_epoch: ws.current_epoch,
            retain_secs: 0,
        };
        let _ = s
            .transport
            .post_json(&target_node_id, "/agent/v1/workspaces/gc", &gc_req, None)
            .await;
    }

    Ok(StatusCode::NO_CONTENT)
}

async fn list_workspace_states(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<Vec<AuthoritativeWorkspaceState>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_workspace_states(&ws_id).await?))
}

async fn build_context_inspector_response(
    s: &HttpState,
    ws_id: String,
    req_file: Option<String>,
    include_outcomes: bool,
    outcomes_limit: Option<usize>,
) -> Result<ContextInspectorResponse, AppHttpError> {
    let (ws, states, task_ids_recent) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(&ws_id).await?;
        let states = lease.list_workspace_states(&ws_id).await?;
        let task_ids_recent = if include_outcomes && outcomes_limit.is_some() {
            let mut tasks = lease.list_work_tasks(&ws_id).await?;
            tasks.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
            tasks
                .into_iter()
                .map(|t| t.task_id)
                .collect::<Vec<String>>()
        } else {
            Vec::new()
        };
        (ws, states, task_ids_recent)
    };
    let last_purged = states
        .first()
        .map(|st| st.purged_ephemeral_count)
        .unwrap_or(0);
    let last_purged_paths = states
        .first()
        .map(|st| st.purged_ephemeral_paths.clone())
        .unwrap_or_default();
    let mut files = Vec::new();
    let mut context_json: Option<WorkspaceContextFile> = None;
    let mut outcomes: BTreeMap<String, Value> = BTreeMap::new();
    let mut selected_file_content: Option<String> = None;

    if let Some(ref commit_sha) = ws.head_commit_sha {
        if let Ok(gl) = s.git_handle.acquire() {
            if let Ok(list) = gl.list_files_at_commit(&ws_id, commit_sha).await {
                files = list;
            }
            if let Ok(Some(ctx_bytes)) = gl
                .read_file_at_commit(&ws_id, commit_sha, ".taskflow/context.json")
                .await
            {
                context_json = serde_json::from_slice(&ctx_bytes).ok();
            }
            if include_outcomes {
                let outcome_cap = outcomes_limit.map(|n| n.clamp(1, 500));
                let mut outcome_files: Vec<&taskflow_proto::ContextFileEntry> = files
                    .iter()
                    .filter(|f| {
                        f.path.starts_with(".taskflow/outcomes/") && f.path.ends_with(".json")
                    })
                    .collect();
                if let Some(cap) = outcome_cap {
                    let mut rank: std::collections::HashMap<&str, usize> =
                        std::collections::HashMap::with_capacity(task_ids_recent.len());
                    for (idx, tid) in task_ids_recent.iter().enumerate() {
                        rank.insert(tid.as_str(), idx);
                    }
                    outcome_files.sort_by_key(|f| {
                        let key = f
                            .path
                            .trim_start_matches(".taskflow/outcomes/")
                            .trim_end_matches(".json");
                        (
                            rank.get(key).copied().unwrap_or(usize::MAX),
                            std::cmp::Reverse(f.path.as_str()),
                        )
                    });
                    outcome_files.truncate(cap);
                }
                for f in outcome_files {
                    if let Ok(Some(bytes)) =
                        gl.read_file_at_commit(&ws_id, commit_sha, &f.path).await
                    {
                        if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
                            let key = f
                                .path
                                .trim_start_matches(".taskflow/outcomes/")
                                .trim_end_matches(".json")
                                .to_string();
                            outcomes.insert(key, val);
                        }
                    }
                }
            }
            if let Some(ref target) = req_file {
                if let Ok(Some(bytes)) = gl.read_file_at_commit(&ws_id, commit_sha, target).await {
                    selected_file_content = Some(String::from_utf8_lossy(&bytes).to_string());
                }
            }
        }
    }

    Ok(ContextInspectorResponse {
        workspace_id: ws_id,
        commit_sha: ws.head_commit_sha,
        context_revision: ws.context_revision,
        context_json,
        outcomes,
        files,
        selected_file: req_file,
        selected_file_content,
        last_purged_ephemeral_count: last_purged,
        last_purged_ephemeral_paths: last_purged_paths,
    })
}

async fn get_workspace_context(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<ContextInspectorQuery>,
) -> Result<Json<ContextInspectorResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        build_context_inspector_response(
            &s,
            ws_id,
            q.file,
            q.include_outcomes.unwrap_or(true),
            q.outcomes_limit,
        )
        .await?,
    ))
}

async fn post_workspace_context_refresh_preview(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<ContextRefreshPreviewRequest>,
) -> Result<Json<ContextRefreshPreviewResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        crate::context_refresh::preview_workspace_context_refresh(&s, &ws_id, req).await?,
    ))
}

async fn post_workspace_context_refresh_apply(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<ContextRefreshApplyRequest>,
) -> Result<Json<ContextRefreshApplyResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        crate::context_refresh::apply_workspace_context_refresh(&s, &ws_id, req).await?,
    ))
}

async fn post_workspace_context_refresh_audit(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<taskflow_proto::StartContextRefreshAuditRequest>,
) -> Result<(StatusCode, Json<taskflow_proto::ContextRefreshAuditJob>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let job =
        crate::context_refresh::start_workspace_context_refresh_audit(&s, &ws_id, req).await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn get_workspace_context_refresh_audit_latest(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<Option<taskflow_proto::ContextRefreshAuditJob>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        crate::context_refresh::get_latest_workspace_context_refresh_audit(&s, &ws_id).await?,
    ))
}

async fn get_workspace_context_refresh_audit(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, job_id)): Path<(String, String)>,
) -> Result<Json<taskflow_proto::ContextRefreshAuditJob>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        crate::context_refresh::get_workspace_context_refresh_audit(&s, &ws_id, &job_id).await?,
    ))
}

async fn post_workspace_context_refresh_audit_cancel(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, job_id)): Path<(String, String)>,
) -> Result<Json<taskflow_proto::ContextRefreshAuditJob>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        crate::context_refresh::cancel_workspace_context_refresh_audit(&s, &ws_id, &job_id).await?,
    ))
}

async fn post_workspace_context_refresh_audit_discard(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, job_id)): Path<(String, String)>,
) -> Result<Json<taskflow_proto::ContextRefreshAuditJob>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        crate::context_refresh::discard_workspace_context_refresh_audit(&s, &ws_id, &job_id)
            .await?,
    ))
}

async fn get_workspace_storage_cleanup_preview(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<WorkspaceStorageCleanupPreviewResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        crate::workspace_cleanup::preview_workspace_storage_cleanup(&s, &ws_id).await?,
    ))
}

async fn post_workspace_storage_cleanup_apply(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<WorkspaceStorageCleanupApplyRequest>,
) -> Result<Json<WorkspaceStorageCleanupApplyResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(
        crate::workspace_cleanup::apply_workspace_storage_cleanup(&s, &ws_id, req).await?,
    ))
}

#[derive(Debug, Deserialize)]
struct DeleteContextFileQuery {
    path: String,
}

async fn post_workspace_context_files(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<UpsertWorkspaceContextFilesRequest>,
) -> Result<Json<ContextInspectorResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    if req.files.is_empty() {
        return Err(TaskFlowError::InvalidRequest("files array cannot be empty".into()).into());
    }
    let last_path = req.files.last().map(|f| f.path.clone());
    let msg_text = format!(
        "supplement {} context file(s) in {}",
        req.files.len(),
        ws_id
    );
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_CONTEXT_MUTATE,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceContextMutateMsg {
            workspace_id: ws_id.clone(),
            upserts: req.files,
            deletes: vec![],
            message: msg_text,
        },
        MessageOptions {
            lane_key: Some(ws_id.clone()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let _ws: Workspace = decode_reply(reply)?;
    let selected =
        last_path.and_then(|p| taskflow_proto::normalize_and_validate_seed_path(&p).ok());
    Ok(Json(
        build_context_inspector_response(&s, ws_id, selected, true, None).await?,
    ))
}

async fn delete_workspace_context_file(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<DeleteContextFileQuery>,
) -> Result<Json<ContextInspectorResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let msg_text = format!("remove context file {} in {}", q.path, ws_id);
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_CONTEXT_MUTATE,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceContextMutateMsg {
            workspace_id: ws_id.clone(),
            upserts: vec![],
            deletes: vec![q.path],
            message: msg_text,
        },
        MessageOptions {
            lane_key: Some(ws_id.clone()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let _ws: Workspace = decode_reply(reply)?;
    Ok(Json(
        build_context_inspector_response(&s, ws_id, None, true, None).await?,
    ))
}

enum FileProxyMode {
    Auto,
    LiveOnly,
    GitOnly,
}

fn parse_file_source_mode(raw: Option<&str>) -> Result<FileProxyMode, AppHttpError> {
    match raw.map(str::trim).filter(|v| !v.is_empty()) {
        None => Ok(FileProxyMode::Auto),
        Some(v) if v.eq_ignore_ascii_case("auto") => Ok(FileProxyMode::Auto),
        Some(v) if v.eq_ignore_ascii_case("live") || v.eq_ignore_ascii_case("agent_live") => {
            Ok(FileProxyMode::LiveOnly)
        }
        Some(v)
            if v.eq_ignore_ascii_case("git") || v.eq_ignore_ascii_case("control_git_snapshot") =>
        {
            Ok(FileProxyMode::GitOnly)
        }
        Some(other) => Err(TaskFlowError::InvalidRequest(format!(
            "unsupported workspace files source '{other}'; expected auto|live|git"
        ))
        .into()),
    }
}

pub(crate) async fn resolve_workspace_file_target(
    s: &HttpState,
    ws_id: &str,
) -> Result<(Workspace, Option<WorkerNodeView>, bool), AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(ws_id).await?;
    let node = match ws.assigned_node_id.as_deref() {
        Some(nid) => lease.get_node(nid).await.ok(),
        None => None,
    };
    let can_live = if ws.status != WorkspaceStatus::Migrating
        && ws.status != WorkspaceStatus::Unbound
        && let Some(ref n) = node
    {
        s.transport.is_node_live_reachable(&n.node).await
    } else {
        false
    };
    Ok((ws, node, can_live))
}

fn format_git_snapshot_notice(
    ws: &Workspace,
    can_live: bool,
    fallback_reason: Option<&str>,
) -> String {
    if let Some(reason) = fallback_reason {
        return format!(
            "节点实时目录暂不可用（{reason}），已自动回退至 Control Builtin-Git 快照；tmp/ 仅节点在线就绪时可见。"
        );
    }
    if ws.status == WorkspaceStatus::Migrating {
        return "工作区正处于跨节点迁移冻结期，当前安全展示 Control Builtin-Git 最新检查点快照；tmp/ 仅节点在线时可见。".to_string();
    }
    if can_live {
        return "当前已切换至 Builtin-Git 检查点快照对比视图：仅展示已入库文件，tmp/ 与未提交改动需切回「Agent 实时磁盘」查看。".to_string();
    }
    "当前工作区无在线健康绑定节点，已自动展示 Control Builtin-Git 检查点快照；tmp/ 仅节点在线时可见。".to_string()
}

fn validate_process_data_store(
    pds: Option<&mut ProcessDataStoreConfig>,
) -> Result<(), AppHttpError> {
    if let Some(cfg) = pds {
        cfg.normalize_and_derive_roles();
        validate_process_data_store_config(cfg)?;
    }
    Ok(())
}

fn primary_repo_of(pds: &ProcessDataStoreConfig) -> Option<taskflow_proto::DataRepoConfig> {
    let repos = pds.effective_repos();
    repos
        .iter()
        .find(|r| r.role == taskflow_proto::DataRepoRole::Primary)
        .cloned()
        .or_else(|| repos.into_iter().next())
}

fn build_db_data_repo_summary(ws: &Workspace) -> Option<DataRepoStatusSummary> {
    let pds = ws.process_data_store.as_ref()?;
    if !pds.enabled {
        return None;
    }
    if pds.is_multi_repo()
        && let Some(primary) = primary_repo_of(pds)
    {
        let st = ws
            .data_repos_state
            .iter()
            .find(|s| s.repo_id.eq_ignore_ascii_case(&primary.repo_id));
        let branch = st
            .and_then(|s| s.branch.clone())
            .filter(|s| !s.trim().is_empty())
            .or_else(|| ws.data_repo_branch.clone().filter(|s| !s.trim().is_empty()))
            .or_else(|| primary.effective_branch())
            .unwrap_or_else(|| "main".to_string());
        return Some(DataRepoStatusSummary {
            enabled: true,
            git_repo_url: primary.git_repo_url.clone(),
            branch,
            head_sha: st
                .and_then(|s| s.head_sha.clone())
                .or_else(|| ws.data_repo_head_sha.clone()),
            dirty_count: ws.data_repo_dirty_count,
            disk_used_mb: ws.data_disk_used_mb,
            active_data_dir: ws.active_data_dir.clone(),
            sync_policy: primary.sync_policy,
            required_disk_mb: pds.required_disk_mb,
            has_remote: Some(!primary.git_repo_url.trim().is_empty()),
            remote_ref: None,
            remote_sha: None,
            sync_state: Some(GitRemoteSyncState::Unknown),
            ahead_count: None,
            behind_count: None,
        });
    }
    let branch = ws
        .data_repo_branch
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| pds.effective_branch())
        .unwrap_or_else(|| "main".to_string());
    Some(DataRepoStatusSummary {
        enabled: true,
        git_repo_url: pds.git_repo_url.clone(),
        branch,
        head_sha: ws.data_repo_head_sha.clone(),
        dirty_count: ws.data_repo_dirty_count,
        disk_used_mb: ws.data_disk_used_mb,
        active_data_dir: ws.active_data_dir.clone(),
        sync_policy: pds.sync_policy,
        required_disk_mb: pds.required_disk_mb,
        has_remote: Some(!pds.git_repo_url.trim().is_empty()),
        remote_ref: None,
        remote_sha: None,
        sync_state: Some(GitRemoteSyncState::Unknown),
        ahead_count: None,
        behind_count: None,
    })
}

fn build_db_data_repo_summaries(ws: &Workspace) -> Vec<NamedDataRepoStatusSummary> {
    let Some(pds) = ws
        .process_data_store
        .as_ref()
        .filter(|p| p.enabled && p.is_multi_repo())
    else {
        return Vec::new();
    };
    pds.effective_repos()
        .into_iter()
        .map(|r| {
            let st = ws
                .data_repos_state
                .iter()
                .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
            let branch = st
                .and_then(|s| s.branch.clone())
                .filter(|s| !s.trim().is_empty())
                .or_else(|| r.effective_branch())
                .unwrap_or_else(|| "main".to_string());
            NamedDataRepoStatusSummary {
                repo_id: r.repo_id.clone(),
                display_name: r.display_name.clone(),
                mount_path: r.effective_mount_path(),
                role: r.role,
                enabled: r.enabled,
                summary: DataRepoStatusSummary {
                    enabled: r.enabled,
                    git_repo_url: sanitize_git_url_for_display(&r.git_repo_url),
                    branch,
                    head_sha: st.and_then(|s| s.head_sha.clone()),
                    dirty_count: st.map(|s| s.dirty_count).unwrap_or(0),
                    disk_used_mb: st.map(|s| s.disk_used_mb).unwrap_or(0),
                    active_data_dir: ws.active_data_dir.clone(),
                    sync_policy: r.sync_policy,
                    required_disk_mb: pds.required_disk_mb,
                    has_remote: Some(!r.git_repo_url.trim().is_empty()),
                    remote_ref: None,
                    remote_sha: None,
                    sync_state: Some(GitRemoteSyncState::Unknown),
                    ahead_count: None,
                    behind_count: None,
                },
            }
        })
        .collect()
}

fn enrich_data_repo_summary(live: &mut Option<DataRepoStatusSummary>, ws: &Workspace) {
    let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) else {
        return;
    };
    if let Some(summary) = live.as_mut() {
        if summary.git_repo_url.trim().is_empty() {
            summary.git_repo_url = primary_repo_of(pds)
                .map(|r| r.git_repo_url)
                .unwrap_or_else(|| pds.git_repo_url.clone());
        }
        if summary.disk_used_mb == 0 && ws.data_disk_used_mb > 0 {
            summary.disk_used_mb = ws.data_disk_used_mb;
        }
        summary.sync_policy = primary_repo_of(pds)
            .map(|r| r.sync_policy)
            .unwrap_or(pds.sync_policy);
        summary.required_disk_mb = pds.required_disk_mb;
    } else {
        *live = build_db_data_repo_summary(ws);
    }
}

fn enrich_data_repo_summaries(live: &mut Vec<NamedDataRepoStatusSummary>, ws: &Workspace) {
    let Some(pds) = ws
        .process_data_store
        .as_ref()
        .filter(|p| p.enabled && p.is_multi_repo())
    else {
        return;
    };
    if live.is_empty() {
        *live = build_db_data_repo_summaries(ws);
        return;
    }
    let repos = pds.effective_repos();
    for item in live.iter_mut() {
        if let Some(cfg) = repos
            .iter()
            .find(|r| r.repo_id.eq_ignore_ascii_case(&item.repo_id))
        {
            if item.summary.git_repo_url.trim().is_empty() {
                item.summary.git_repo_url = sanitize_git_url_for_display(&cfg.git_repo_url);
            }
            item.summary.sync_policy = cfg.sync_policy;
            item.summary.required_disk_mb = pds.required_disk_mb;
            item.role = cfg.role;
            if item.display_name.is_none() {
                item.display_name = cfg.display_name.clone();
            }
        }
    }
}

fn build_control_cache_workspace_git_status(
    ws: &Workspace,
    error: Option<String>,
) -> RepoGitStatus {
    let (branch, remote_url) = match &ws.git_source {
        GitRepoSource::BuiltinManaged { base_ref } => {
            let br = if ws.current_epoch > 0 {
                format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch)
            } else {
                base_ref.clone()
            };
            (Some(br), Some("builtin-git".to_string()))
        }
        GitRepoSource::External {
            repo_url, base_ref, ..
        } => (
            Some(base_ref.clone()),
            Some(sanitize_git_url_for_display(repo_url)),
        ),
    };
    RepoGitStatus {
        scope: GitRepoScope::Workspace,
        enabled: true,
        is_git_repo: true,
        source: GitStatusSource::ControlCache,
        local_path: None,
        branch,
        detached_head: false,
        head_sha: ws
            .node_synced_commit_sha
            .clone()
            .or_else(|| ws.head_commit_sha.clone()),
        has_uncommitted_changes: false,
        dirty_count: 0,
        staged_count: 0,
        unstaged_count: 0,
        untracked_count: 0,
        conflicted_count: 0,
        filtered_runtime_count: 0,
        dirty_sample: Vec::new(),
        has_remote: true,
        remote_name: Some("origin".to_string()),
        remote_url,
        remote_ref: None,
        remote_sha: ws.head_commit_sha.clone(),
        sync_state: GitRemoteSyncState::Unknown,
        ahead_count: None,
        behind_count: None,
        remote_checked_live: false,
        remote_checked_at: None,
        diff_stat_summary: None,
        diff_patch_preview: None,
        error,
        dirty_fingerprint: None,
        cargo_manifest_version_bump_only: None,
        per_file_prod_lines: Default::default(),
    }
}

fn build_control_cache_data_git_status(ws: &Workspace, error: Option<String>) -> RepoGitStatus {
    let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) else {
        return RepoGitStatus::disabled(GitRepoScope::Data);
    };
    if pds.is_multi_repo()
        && let Some(primary) = primary_repo_of(pds)
    {
        let st = ws
            .data_repos_state
            .iter()
            .find(|s| s.repo_id.eq_ignore_ascii_case(&primary.repo_id));
        let branch = st
            .and_then(|s| s.branch.clone())
            .filter(|s| !s.trim().is_empty())
            .or_else(|| ws.data_repo_branch.clone().filter(|s| !s.trim().is_empty()))
            .or_else(|| primary.effective_branch());
        let head_sha = st
            .and_then(|s| s.head_sha.clone())
            .or_else(|| ws.data_repo_head_sha.clone());
        let has_remote = !primary.git_repo_url.trim().is_empty();
        return RepoGitStatus {
            scope: GitRepoScope::Data,
            enabled: true,
            is_git_repo: head_sha.is_some() || ws.active_data_dir.is_some(),
            source: GitStatusSource::ControlCache,
            local_path: ws.active_data_dir.clone(),
            branch,
            detached_head: false,
            head_sha,
            has_uncommitted_changes: ws.data_repo_dirty_count > 0,
            dirty_count: ws.data_repo_dirty_count,
            staged_count: 0,
            unstaged_count: 0,
            untracked_count: 0,
            conflicted_count: 0,
            filtered_runtime_count: 0,
            dirty_sample: Vec::new(),
            has_remote,
            remote_name: has_remote.then(|| "origin".to_string()),
            remote_url: has_remote.then(|| sanitize_git_url_for_display(&primary.git_repo_url)),
            remote_ref: None,
            remote_sha: None,
            sync_state: GitRemoteSyncState::Unknown,
            ahead_count: None,
            behind_count: None,
            remote_checked_live: false,
            remote_checked_at: None,
            diff_stat_summary: None,
            diff_patch_preview: None,
            error,
            dirty_fingerprint: None,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
        };
    }
    let branch = ws
        .data_repo_branch
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| pds.effective_branch());
    let has_remote = !pds.git_repo_url.trim().is_empty();
    RepoGitStatus {
        scope: GitRepoScope::Data,
        enabled: true,
        is_git_repo: ws.data_repo_head_sha.is_some() || ws.active_data_dir.is_some(),
        source: GitStatusSource::ControlCache,
        local_path: ws.active_data_dir.clone(),
        branch,
        detached_head: false,
        head_sha: ws.data_repo_head_sha.clone(),
        has_uncommitted_changes: ws.data_repo_dirty_count > 0,
        dirty_count: ws.data_repo_dirty_count,
        staged_count: 0,
        unstaged_count: 0,
        untracked_count: 0,
        conflicted_count: 0,
        filtered_runtime_count: 0,
        dirty_sample: Vec::new(),
        has_remote,
        remote_name: has_remote.then(|| "origin".to_string()),
        remote_url: has_remote.then(|| sanitize_git_url_for_display(&pds.git_repo_url)),
        remote_ref: None,
        remote_sha: None,
        sync_state: GitRemoteSyncState::Unknown,
        ahead_count: None,
        behind_count: None,
        remote_checked_live: false,
        remote_checked_at: None,
        diff_stat_summary: None,
        diff_patch_preview: None,
        error,
        dirty_fingerprint: None,
        cargo_manifest_version_bump_only: None,
        per_file_prod_lines: Default::default(),
    }
}

fn build_control_cache_data_repos_git_status(
    ws: &Workspace,
    error: Option<String>,
) -> Vec<NamedRepoGitStatus> {
    let Some(pds) = ws
        .process_data_store
        .as_ref()
        .filter(|p| p.enabled && p.is_multi_repo())
    else {
        return Vec::new();
    };
    pds.effective_repos()
        .into_iter()
        .map(|r| {
            let st = ws
                .data_repos_state
                .iter()
                .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
            let mount_path = r.effective_mount_path();
            let branch = st
                .and_then(|s| s.branch.clone())
                .filter(|s| !s.trim().is_empty())
                .or_else(|| r.effective_branch());
            let head_sha = st.and_then(|s| s.head_sha.clone());
            let dirty_count = st.map(|s| s.dirty_count).unwrap_or(0);
            let has_remote = !r.git_repo_url.trim().is_empty();
            let local_path = ws.active_data_dir.as_deref().map(|base| {
                format!(
                    "{}/{}",
                    base.trim_end_matches('/'),
                    mount_path.trim_start_matches('/')
                )
            });
            NamedRepoGitStatus {
                repo_id: r.repo_id.clone(),
                display_name: r.display_name.clone(),
                mount_path,
                role: r.role,
                sync_policy: r.sync_policy,
                enabled: r.enabled,
                status: RepoGitStatus {
                    scope: GitRepoScope::Data,
                    enabled: r.enabled,
                    is_git_repo: head_sha.is_some() || ws.active_data_dir.is_some(),
                    source: GitStatusSource::ControlCache,
                    local_path,
                    branch,
                    detached_head: false,
                    head_sha,
                    has_uncommitted_changes: dirty_count > 0,
                    dirty_count,
                    staged_count: 0,
                    unstaged_count: 0,
                    untracked_count: 0,
                    conflicted_count: 0,
                    filtered_runtime_count: 0,
                    dirty_sample: Vec::new(),
                    has_remote,
                    remote_name: has_remote.then(|| "origin".to_string()),
                    remote_url: has_remote.then(|| sanitize_git_url_for_display(&r.git_repo_url)),
                    remote_ref: None,
                    remote_sha: None,
                    sync_state: GitRemoteSyncState::Unknown,
                    ahead_count: None,
                    behind_count: None,
                    remote_checked_live: false,
                    remote_checked_at: None,
                    diff_stat_summary: None,
                    diff_patch_preview: None,
                    error: error.clone(),
                    dirty_fingerprint: None,
                    cargo_manifest_version_bump_only: None,
                    per_file_prod_lines: Default::default(),
                },
            }
        })
        .collect()
}

async fn cross_check_builtin_workspace_git_status(
    s: &HttpState,
    ws: &Workspace,
    repo: &mut RepoGitStatus,
) {
    let GitRepoSource::BuiltinManaged { base_ref } = &ws.git_source else {
        return;
    };
    if repo.source != GitStatusSource::AgentLive || !repo.is_git_repo || repo.remote_checked_live {
        return;
    }
    let expected_branch = if ws.current_epoch > 0 {
        format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch)
    } else {
        base_ref.clone()
    };
    if repo.branch.as_deref() != Some(expected_branch.as_str()) {
        return;
    }
    let Some(ctrl_sha) = ws
        .head_commit_sha
        .as_deref()
        .filter(|sha| !sha.trim().is_empty())
    else {
        return;
    };
    let compare_base = match repo.sync_state {
        GitRemoteSyncState::InSync => repo.head_sha.as_deref(),
        GitRemoteSyncState::Ahead => repo.remote_sha.as_deref(),
        _ => return,
    };
    let Some(base_sha) = compare_base.filter(|sha| !sha.trim().is_empty()) else {
        return;
    };
    if base_sha == ctrl_sha {
        return;
    }

    // Prefer exact commit ancestry check against local builtin_git bare repo.
    let exact_behind = if let Ok(gl) = s.git_handle.acquire() {
        gl.count_commits_ahead_async(&ws.workspace_id, base_sha, ctrl_sha)
            .await
    } else {
        None
    };

    let behind = match exact_behind {
        // Control SHA is equal to or an ancestor of node's SHA (DB slightly lagging behind a fresh push).
        Some(0) => return,
        Some(n) => Some(n),
        // Fallback only when Control explicitly knows it has an undispatched commit.
        None if ws.head_commit_sha != ws.node_synced_commit_sha => {
            repo.behind_count.filter(|&c| c > 0)
        }
        None => return,
    };

    repo.remote_sha = Some(ctrl_sha.to_string());
    repo.behind_count = behind;
    match repo.sync_state {
        GitRemoteSyncState::InSync => {
            repo.sync_state = GitRemoteSyncState::Behind;
        }
        GitRemoteSyncState::Ahead => {
            repo.sync_state = GitRemoteSyncState::Diverged;
        }
        _ => {}
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn fetch_live_workspace_git_status(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: &ServiceHandle<BuiltinGitService>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ws: &Workspace,
    n: &WorkerNodeView,
    q: &WorkspaceGitStatusQuery,
    timeout: Duration,
) -> Result<WorkspaceGitStatusResponse, String> {
    let (
        workspace_git_repo_url,
        workspace_base_ref,
        workspace_expected_branch,
        workspace_scoped_git_token,
    ) = match &ws.git_source {
        GitRepoSource::BuiltinManaged { base_ref } => {
            let expected_branch = if ws.current_epoch > 0 {
                format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch)
            } else {
                base_ref.clone()
            };
            let (url, tok) = if q.scope.includes_workspace() && q.refresh_remote {
                let effective_adv = transport
                    .resolve_control_base_for_node(control_advertise_url, &n.node.node_id)
                    .await;
                if let Ok(gl) = git_handle.acquire() {
                    let _ = gl.ensure_repo(&ws.workspace_id).await;
                    let u = gl.resolve_git_repo_url(&ws.workspace_id, effective_adv.as_deref());
                    let t = gl
                        .issue_scoped_token(
                            &ws.workspace_id,
                            &n.node.node_id,
                            ws.current_epoch,
                            None,
                        )
                        .await;
                    (Some(u), Some(t))
                } else {
                    (None, None)
                }
            } else {
                (None, None)
            };
            (url, Some(base_ref.clone()), Some(expected_branch), tok)
        }
        GitRepoSource::External {
            repo_url, base_ref, ..
        } => {
            let tok = if q.scope.includes_workspace() && q.refresh_remote {
                if let Ok(lease) = repo_handle.acquire() {
                    crate::resource_sync::resolve_external_git_token(&lease, &ws.git_source, None)
                        .await
                } else {
                    None
                }
            } else {
                None
            };
            (
                Some(repo_url.clone()),
                Some(base_ref.clone()),
                Some(base_ref.clone()),
                tok,
            )
        }
    };

    let data_expected_branch = ws
        .process_data_store
        .as_ref()
        .and_then(|p| p.effective_branch())
        .or_else(|| ws.data_repo_branch.clone())
        .filter(|s| !s.trim().is_empty());

    let resolved_pds = if q.scope.includes_data() && q.refresh_remote {
        if let Ok(lease) = repo_handle.acquire() {
            crate::resource_sync::resolve_workspace_pds_for_agent(
                &lease,
                ws.process_data_store.as_ref(),
            )
            .await
        } else {
            ws.process_data_store.clone().map(|mut p| {
                p.credential_ref = None;
                for r in &mut p.repos {
                    r.credential_ref = None;
                }
                p
            })
        }
    } else {
        ws.process_data_store.clone().map(|mut p| {
            p.credential_ref = None;
            for r in &mut p.repos {
                r.credential_ref = None;
            }
            p
        })
    };

    let parsed_data_base_shas = parse_data_base_shas_query(q.data_base_shas.as_deref());
    let agent_req = taskflow_proto::AgentWorkspaceGitStatusRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        scope: q.scope,
        refresh_remote: q.refresh_remote,
        force: q.force,
        workspace_git_repo_url,
        workspace_base_ref,
        workspace_expected_branch,
        workspace_scoped_git_token,
        process_data_store: resolved_pds,
        data_expected_branch,
        include_diff_stat: q.include_diff_stat,
        include_diff_patch: q.include_diff_patch,
        base_sha: q.base_sha.clone(),
        workspace_base_sha: q.workspace_base_sha.clone(),
        data_base_sha: q.data_base_sha.clone(),
        repo_id: q.repo_id.clone(),
        data_base_shas: parsed_data_base_shas,
    };

    let url_path = format!("/agent/v1/workspaces/{}/git-status", ws.workspace_id);
    let rpc_res = transport
        .post_json(&n.node.node_id, &url_path, &agent_req, Some(timeout))
        .await;

    match rpc_res {
        Ok(resp) if resp.status().is_success() => {
            match resp.json::<WorkspaceGitStatusResponse>().await {
                Ok(mut live) => {
                    live.node_id = Some(n.node.node_id.clone());
                    Ok(live)
                }
                Err(e) => Err(format!(
                    "解析节点 Git 状态响应失败，已回退为控制面缓存: {e}"
                )),
            }
        }
        Ok(resp) => {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            Err(format!(
                "节点 Git 状态接口返回 {status}，已回退为控制面缓存{}",
                if body.trim().is_empty() {
                    String::new()
                } else {
                    format!(": {}", body.chars().take(120).collect::<String>())
                }
            ))
        }
        Err(e) => Err(format!("节点暂不可达，已回退为控制面缓存: {e}")),
    }
}

fn parse_data_base_shas_query(raw: Option<&str>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return out;
    };
    if s.starts_with('{')
        && let Ok(map) = serde_json::from_str::<BTreeMap<String, String>>(s)
    {
        for (k, v) in map {
            let kt = k.trim().to_string();
            let vt = v.trim().to_string();
            if !kt.is_empty() && !vt.is_empty() {
                out.insert(kt, vt);
            }
        }
        return out;
    }
    for part in s.split(',') {
        if let Some((k, v)) = part.split_once('=') {
            let kt = k.trim().to_string();
            let vt = v.trim().to_string();
            if !kt.is_empty() && !vt.is_empty() {
                out.insert(kt, vt);
            }
        }
    }
    out
}

async fn get_workspace_git_status(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<WorkspaceGitStatusQuery>,
) -> Result<Json<WorkspaceGitStatusResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    let checked_at = chrono::Utc::now().to_rfc3339();
    let layout_mode = ws
        .process_data_store
        .as_ref()
        .filter(|p| p.enabled)
        .map(|p| p.layout_mode)
        .unwrap_or_default();

    if !can_live || node.is_none() {
        let notice = if ws.status == WorkspaceStatus::Migrating {
            "工作区正在迁移中，暂不执行实时 Git 检测".to_string()
        } else if ws.assigned_node_id.is_none() {
            "工作区尚未绑定节点，当前展示控制面缓存".to_string()
        } else {
            "承载节点离线或不可用，当前展示控制面缓存".to_string()
        };
        return Ok(Json(WorkspaceGitStatusResponse {
            workspace_id: ws.workspace_id.clone(),
            node_id: ws.assigned_node_id.clone(),
            checked_at,
            workspace_repo: build_control_cache_workspace_git_status(&ws, Some(notice.clone())),
            data_repo: build_control_cache_data_git_status(&ws, Some(notice.clone())),
            layout_mode,
            data_repos: filter_data_repos_by_query_repo(
                build_control_cache_data_repos_git_status(&ws, Some(notice)),
                q.repo_id.as_deref(),
            ),
        }));
    }

    let n = node.expect("checked Some");
    match fetch_live_workspace_git_status(
        &s.repo_handle,
        &s.git_handle,
        &s.transport,
        s.control_advertise_url.as_deref(),
        &ws,
        &n,
        &q,
        Duration::from_secs(25),
    )
    .await
    {
        Ok(mut live) => {
            if !q.scope.includes_workspace() {
                live.workspace_repo = build_control_cache_workspace_git_status(&ws, None);
            } else {
                cross_check_builtin_workspace_git_status(&s, &ws, &mut live.workspace_repo).await;
            }
            if !q.scope.includes_data() {
                live.layout_mode = layout_mode;
                live.data_repo = build_control_cache_data_git_status(&ws, None);
                live.data_repos = filter_data_repos_by_query_repo(
                    build_control_cache_data_repos_git_status(&ws, None),
                    q.repo_id.as_deref(),
                );
            } else {
                live.layout_mode = layout_mode;
                live.data_repos =
                    filter_data_repos_by_query_repo(live.data_repos, q.repo_id.as_deref());
            }
            Ok(Json(live))
        }
        Err(msg) => Ok(Json(WorkspaceGitStatusResponse {
            workspace_id: ws.workspace_id.clone(),
            node_id: ws.assigned_node_id.clone(),
            checked_at,
            workspace_repo: build_control_cache_workspace_git_status(&ws, Some(msg.clone())),
            data_repo: build_control_cache_data_git_status(&ws, Some(msg.clone())),
            layout_mode,
            data_repos: filter_data_repos_by_query_repo(
                build_control_cache_data_repos_git_status(&ws, Some(msg)),
                q.repo_id.as_deref(),
            ),
        })),
    }
}

fn parse_git_diff_scope(scope: WorkspaceFileScope) -> Result<GitRepoScope, AppHttpError> {
    match scope {
        WorkspaceFileScope::Workspace => Ok(GitRepoScope::Workspace),
        WorkspaceFileScope::Data => Ok(GitRepoScope::Data),
        WorkspaceFileScope::Tmp => Err(TaskFlowError::InvalidRequest(
            "git diff is only supported for workspace and data scopes".into(),
        )
        .into()),
    }
}

fn reject_blocked_git_diff_path(
    scope: WorkspaceFileScope,
    rel_path: &str,
) -> Result<(), AppHttpError> {
    let clean = rel_path
        .trim()
        .replace('\\', "/")
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    if clean.is_empty() || clean.split('/').any(|seg| seg == ".git") {
        return Err(TaskFlowError::InvalidRequest(
            "access to '.git' path diff is forbidden".into(),
        )
        .into());
    }
    if scope == WorkspaceFileScope::Workspace {
        for base in [".taskflow/runtime", "tmp/.taskflow-runtime"] {
            if clean == base
                || clean.starts_with(&format!("{base}/"))
                || clean == format!("{base}.staging")
                || clean.starts_with(&format!("{base}.staging/"))
                || clean == format!("{base}.old")
                || clean.starts_with(&format!("{base}.old/"))
            {
                return Err(TaskFlowError::InvalidRequest(
                    "access to runtime SSH private key or secret path diff is forbidden".into(),
                )
                .into());
            }
        }
        if clean == ".taskflow" || clean.starts_with(".taskflow/") || clean == "tmp" {
            return Err(TaskFlowError::InvalidRequest(
                "access to internal or runtime path diff is forbidden".into(),
            )
            .into());
        }
    }
    reject_blocked_workspace_runtime_path(scope, rel_path)
}

fn build_workspace_git_diff_branch_meta(
    ws: &Workspace,
) -> (Option<String>, Option<String>, Option<String>) {
    let (ws_base_ref, ws_expected_branch) = match &ws.git_source {
        GitRepoSource::BuiltinManaged { base_ref } => {
            let expected = if ws.current_epoch > 0 {
                format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch)
            } else {
                base_ref.clone()
            };
            (Some(base_ref.clone()), Some(expected))
        }
        GitRepoSource::External { base_ref, .. } => {
            (Some(base_ref.clone()), Some(base_ref.clone()))
        }
    };
    let data_expected_branch = ws
        .process_data_store
        .as_ref()
        .and_then(|p| p.effective_branch())
        .or_else(|| ws.data_repo_branch.clone())
        .filter(|s| !s.trim().is_empty());
    (ws_base_ref, ws_expected_branch, data_expected_branch)
}

fn redact_pds_credentials_for_diff(ws: &Workspace) -> Option<ProcessDataStoreConfig> {
    ws.process_data_store.clone().map(|mut p| {
        p.credential_ref = None;
        for r in &mut p.repos {
            r.credential_ref = None;
        }
        p
    })
}

async fn get_workspace_git_diff_files(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<WorkspaceGitDiffFilesQuery>,
) -> Result<Json<WorkspaceGitDiffFilesResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let repo_scope = parse_git_diff_scope(q.scope)?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    if repo_scope == GitRepoScope::Data {
        if ws.process_data_store.as_ref().is_none_or(|c| !c.enabled) {
            return Err(TaskFlowError::Conflict(
                "process_data_store is not enabled on workspace".into(),
            )
            .into());
        }
        let _ = resolve_validated_repo_query(&ws, q.repo_id.as_deref())?;
    }
    if !can_live || node.is_none() {
        return Err(TaskFlowError::Conflict(
            "工作区节点未在线或正在迁移中，暂无法实时比对修改差异".into(),
        )
        .into());
    }
    let n = node.expect("checked Some");
    let (workspace_base_ref, workspace_expected_branch, data_expected_branch) =
        build_workspace_git_diff_branch_meta(&ws);
    let agent_req = taskflow_proto::AgentWorkspaceGitDiffFilesRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        scope: repo_scope,
        repo_id: if repo_scope == GitRepoScope::Data {
            q.repo_id.clone()
        } else {
            None
        },
        mode: q.mode,
        process_data_store: if repo_scope == GitRepoScope::Data {
            redact_pds_credentials_for_diff(&ws)
        } else {
            None
        },
        workspace_base_ref,
        workspace_expected_branch,
        data_expected_branch,
    };
    let url_path = format!("/agent/v1/workspaces/{}/git-diff/files", ws.workspace_id);
    let resp = s
        .transport
        .post_json(
            &n.node.node_id,
            &url_path,
            &agent_req,
            Some(Duration::from_secs(15)),
        )
        .await
        .map_err(|e| e.into_taskflow_error("节点差异比对请求失败"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(crate::messages::decode_agent_http_error(
            status,
            &body,
            "节点差异比对失败".to_string(),
        )
        .into());
    }
    let parsed: WorkspaceGitDiffFilesResponse = resp
        .json()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("解析节点差异列表响应失败: {e}")))?;
    Ok(Json(parsed))
}

async fn get_workspace_git_diff_file(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<WorkspaceGitDiffFileQuery>,
) -> Result<Json<WorkspaceGitDiffFileResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let repo_scope = parse_git_diff_scope(q.scope)?;
    let clean_path = normalize_and_validate_workspace_file_path(&q.path)
        .map_err(TaskFlowError::InvalidRequest)?;
    reject_blocked_git_diff_path(q.scope, &clean_path)?;
    let clean_old_path = match q
        .old_path
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        Some(op) => {
            let norm = normalize_and_validate_workspace_file_path(op)
                .map_err(TaskFlowError::InvalidRequest)?;
            reject_blocked_git_diff_path(q.scope, &norm)?;
            Some(norm)
        }
        None => None,
    };

    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    if repo_scope == GitRepoScope::Data {
        if ws.process_data_store.as_ref().is_none_or(|c| !c.enabled) {
            return Err(TaskFlowError::Conflict(
                "process_data_store is not enabled on workspace".into(),
            )
            .into());
        }
        let _ = resolve_validated_repo_query(&ws, q.repo_id.as_deref())?;
    }
    if !can_live || node.is_none() {
        return Err(TaskFlowError::Conflict(
            "工作区节点未在线或正在迁移中，暂无法实时比对修改差异".into(),
        )
        .into());
    }
    let n = node.expect("checked Some");
    let (workspace_base_ref, workspace_expected_branch, data_expected_branch) =
        build_workspace_git_diff_branch_meta(&ws);
    let agent_req = taskflow_proto::AgentWorkspaceGitDiffFileRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        scope: repo_scope,
        repo_id: if repo_scope == GitRepoScope::Data {
            q.repo_id.clone()
        } else {
            None
        },
        mode: q.mode,
        path: clean_path,
        old_path: clean_old_path,
        context_lines: q.context_lines,
        max_bytes: q.max_bytes,
        process_data_store: if repo_scope == GitRepoScope::Data {
            redact_pds_credentials_for_diff(&ws)
        } else {
            None
        },
        workspace_base_ref,
        workspace_expected_branch,
        data_expected_branch,
    };
    let url_path = format!("/agent/v1/workspaces/{}/git-diff/file", ws.workspace_id);
    let resp = s
        .transport
        .post_json(
            &n.node.node_id,
            &url_path,
            &agent_req,
            Some(Duration::from_secs(15)),
        )
        .await
        .map_err(|e| e.into_taskflow_error("节点文件差异请求失败"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(crate::messages::decode_agent_http_error(
            status,
            &body,
            "节点文件差异读取失败".to_string(),
        )
        .into());
    }
    let parsed: WorkspaceGitDiffFileResponse = resp
        .json()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("解析节点文件差异响应失败: {e}")))?;
    Ok(Json(parsed))
}

fn filter_data_repos_by_query_repo(
    repos: Vec<NamedRepoGitStatus>,
    repo_id: Option<&str>,
) -> Vec<NamedRepoGitStatus> {
    let Some(rid) = repo_id
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    else {
        return repos;
    };
    repos
        .into_iter()
        .filter(|r| r.repo_id.eq_ignore_ascii_case(rid))
        .collect()
}

fn scope_query_str(scope: WorkspaceFileScope) -> &'static str {
    match scope {
        WorkspaceFileScope::Workspace => "workspace",
        WorkspaceFileScope::Data => "data",
        WorkspaceFileScope::Tmp => "tmp",
    }
}

pub(crate) enum AgentFetchOutcome<T> {
    Ok(T),
    Fallback(String),
    Fatal(AppHttpError),
}

async fn decode_agent_err(status: reqwest::StatusCode, body_bytes: &[u8]) -> AppHttpError {
    if let Ok(parsed) = serde_json::from_slice::<ApiErrorBody>(body_bytes) {
        return AppHttpError(TaskFlowError::from_http_status_and_body(
            status.as_u16(),
            Some(&parsed.code),
            &parsed.message,
        ));
    }
    let raw_msg = String::from_utf8_lossy(body_bytes).to_string();
    let err = match status.as_u16() {
        400 | 401 | 403 | 404 | 409 | 422 => {
            TaskFlowError::from_http_status_and_body(status.as_u16(), None, &raw_msg)
        }
        _ => TaskFlowError::Internal(format!("agent rpc failed ({status}): {raw_msg}")),
    };
    AppHttpError(err)
}

pub(crate) async fn fetch_agent_json_with_fallback<T: serde::de::DeserializeOwned>(
    s: &HttpState,
    node_id: &str,
    url_path: &str,
    query: &[(&str, String)],
    allow_fallback: bool,
) -> AgentFetchOutcome<T> {
    let query_refs: Vec<(&str, &str)> = query.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let resp = match s.transport.get(node_id, url_path, &query_refs, None).await {
        Ok(r) => r,
        Err(e) => {
            if allow_fallback {
                return AgentFetchOutcome::Fallback(format!("agent unreachable: {e}"));
            }
            return AgentFetchOutcome::Fatal(e.into_taskflow_error("agent request failed").into());
        }
    };
    let status = resp.status();
    let body_bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(e) => {
            return AgentFetchOutcome::Fatal(
                TaskFlowError::Internal(format!("read agent response failed: {e}")).into(),
            );
        }
    };
    if status.is_success() {
        match serde_json::from_slice::<T>(&body_bytes) {
            Ok(parsed) => AgentFetchOutcome::Ok(parsed),
            Err(e) => AgentFetchOutcome::Fatal(
                TaskFlowError::Internal(format!("invalid agent json response: {e}")).into(),
            ),
        }
    } else if allow_fallback
        && (status == reqwest::StatusCode::NOT_FOUND || status.is_server_error())
    {
        let detail = serde_json::from_slice::<ApiErrorBody>(&body_bytes)
            .ok()
            .map(|e| e.message)
            .unwrap_or_else(|| String::from_utf8_lossy(&body_bytes).to_string());
        let trimmed = detail.trim();
        let reason = if trimmed.is_empty() {
            format!("agent HTTP {status}")
        } else {
            let short: String = trimmed.chars().take(200).collect();
            format!("agent HTTP {status}: {short}")
        };
        AgentFetchOutcome::Fallback(reason)
    } else {
        AgentFetchOutcome::Fatal(decode_agent_err(status, &body_bytes).await)
    }
}

async fn build_git_snapshot_tree(
    s: &HttpState,
    ws: &Workspace,
    can_live: bool,
    fallback_reason: Option<&str>,
    include_hidden: bool,
) -> Result<WorkspaceFileTreeResponse, AppHttpError> {
    let mut entries_map: BTreeMap<String, WorkspaceFileEntry> = BTreeMap::new();
    let mut truncated = false;
    let commit_sha = ws.head_commit_sha.clone();

    if let Some(ref sha) = commit_sha {
        if let Ok(gl) = s.git_handle.acquire() {
            let files = gl.list_files_at_commit(&ws.workspace_id, sha).await?;
            for f in files {
                let first_seg = f.path.split('/').next().unwrap_or("");
                if first_seg.eq_ignore_ascii_case(".git") {
                    continue;
                }
                let (zone, hidden) = classify_workspace_file_zone(&f.path);
                if hidden && !include_hidden {
                    continue;
                }
                let parts: Vec<&str> = f.path.split('/').collect();
                for depth in 1..parts.len() {
                    let dir_path = parts[..depth].join("/");
                    let (dir_zone, dir_hidden) = classify_workspace_file_zone(&dir_path);
                    if dir_hidden && !include_hidden {
                        continue;
                    }
                    entries_map
                        .entry(dir_path.clone())
                        .or_insert_with(|| WorkspaceFileEntry {
                            name: parts[depth - 1].to_string(),
                            path: dir_path,
                            is_dir: true,
                            zone: dir_zone,
                            size_bytes: 0,
                            mtime: None,
                            hidden: dir_hidden,
                            has_children: Some(true),
                            ignored: false,
                        });
                }
                if entries_map.len() >= 5000 {
                    truncated = true;
                    break;
                }
                entries_map.insert(
                    f.path.clone(),
                    WorkspaceFileEntry {
                        name: parts.last().copied().unwrap_or(&f.path).to_string(),
                        path: f.path,
                        is_dir: false,
                        zone,
                        size_bytes: f.size_bytes,
                        mtime: None,
                        hidden,
                        has_children: None,
                        ignored: false,
                    },
                );
            }
        }
    }

    // Materialize default artifacts/ directory in Git view for consistent quick-jump UX.
    entries_map
        .entry("artifacts".to_string())
        .or_insert_with(|| WorkspaceFileEntry {
            name: "artifacts".to_string(),
            path: "artifacts".to_string(),
            is_dir: true,
            zone: WorkspaceFileZone::Artifacts,
            size_bytes: 0,
            mtime: None,
            hidden: false,
            has_children: Some(false),
            ignored: false,
        });

    let mut entries: Vec<WorkspaceFileEntry> = entries_map.into_values().collect();
    entries.sort_by(|a, b| b.is_dir.cmp(&a.is_dir).then_with(|| a.path.cmp(&b.path)));

    let notice = if commit_sha.is_none() {
        "工作区尚无 Git 检查点提交记录。".to_string()
    } else {
        format_git_snapshot_notice(ws, can_live, fallback_reason)
    };

    let short_sha = commit_sha
        .as_deref()
        .map(|v| v.chars().take(8).collect::<String>())
        .unwrap_or_else(|| "none".to_string());

    Ok(WorkspaceFileTreeResponse {
        workspace_id: ws.workspace_id.clone(),
        work_dir: ws.work_dir.clone(),
        scope: WorkspaceFileScope::Workspace,
        dir: String::new(),
        source: WorkspaceFileSource::ControlGitSnapshot,
        can_live,
        node_id: ws.assigned_node_id.clone(),
        epoch: ws.current_epoch,
        commit_sha,
        root_display_path: format!(
            "<Control builtin_git>/ws/{}/epoch-{} @ {}",
            ws.workspace_id, ws.current_epoch, short_sha
        ),
        notice: Some(notice),
        entries,
        truncated,
        total_in_dir: None,
        has_more: false,
        next_offset: None,
        data_repo_summary: None,
        data_layout_mode: DataStoreLayoutMode::default(),
        data_repo_summaries: Vec::new(),
    })
}

async fn build_git_snapshot_content(
    s: &HttpState,
    ws: &Workspace,
    q: &WorkspaceFileContentQuery,
) -> Result<WorkspaceFileContentResponse, AppHttpError> {
    let clean_rel = normalize_and_validate_workspace_file_path(&q.path)
        .map_err(TaskFlowError::InvalidRequest)?;
    let sha = ws.head_commit_sha.as_deref().ok_or_else(|| {
        TaskFlowError::NotFound(format!(
            "workspace '{}' has no commit snapshot yet",
            ws.workspace_id
        ))
    })?;
    let gl = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let bytes = gl
        .read_file_at_commit(&ws.workspace_id, sha, &clean_rel)
        .await?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "file '{clean_rel}' not found in Git snapshot {sha}"
            ))
        })?;

    let size_bytes = bytes.len() as u64;
    let (zone, _) = classify_workspace_file_zone(&clean_rel);
    let mime_type = guess_mime_type(&clean_rel).to_string();
    let sha256 =
        (size_bytes <= 32 * 1024 * 1024).then(|| crate::builtin_git::sha256_hex_bytes(&bytes));
    let (norm_mode, limit) = resolve_preview_mode_and_limit(q.mode.as_deref(), q.max_bytes);
    let is_binary = detect_is_binary(&clean_rel, &bytes);
    if is_binary {
        return Ok(WorkspaceFileContentResponse {
            workspace_id: ws.workspace_id.clone(),
            path: clean_rel,
            zone,
            source: WorkspaceFileSource::ControlGitSnapshot,
            size_bytes,
            mtime: None,
            mime_type,
            is_binary: true,
            sha256,
            mode: norm_mode.to_string(),
            truncated: false,
            preview_bytes: 0,
            content: None,
        });
    }

    let is_tail = norm_mode == "tail";
    let truncated = bytes.len() > limit;
    let slice = if !truncated {
        &bytes[..]
    } else if is_tail {
        &bytes[bytes.len() - limit..]
    } else {
        &bytes[..limit]
    };
    let text = decode_bounded_utf8_preview(slice, is_tail && truncated, !is_tail && truncated);

    Ok(WorkspaceFileContentResponse {
        workspace_id: ws.workspace_id.clone(),
        path: clean_rel,
        zone,
        source: WorkspaceFileSource::ControlGitSnapshot,
        size_bytes,
        mtime: None,
        mime_type,
        is_binary: false,
        sha256,
        mode: norm_mode.to_string(),
        truncated,
        preview_bytes: slice.len(),
        content: Some(text),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileStreamDisposition {
    Attachment,
    InlineShare,
}

async fn build_git_snapshot_file_response(
    s: &HttpState,
    ws: &Workspace,
    rel_path: &str,
    disposition: FileStreamDisposition,
) -> Result<Response, AppHttpError> {
    let clean_rel = normalize_and_validate_workspace_file_path(rel_path)
        .map_err(TaskFlowError::InvalidRequest)?;
    let sha = ws.head_commit_sha.as_deref().ok_or_else(|| {
        TaskFlowError::NotFound(format!(
            "workspace '{}' has no commit snapshot yet",
            ws.workspace_id
        ))
    })?;
    let gl = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let bytes = gl
        .read_file_at_commit(&ws.workspace_id, sha, &clean_rel)
        .await?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "file '{clean_rel}' not found in Git snapshot {sha}"
            ))
        })?;
    let content_disposition = match disposition {
        FileStreamDisposition::Attachment => build_content_disposition_attachment(&clean_rel),
        FileStreamDisposition::InlineShare => build_content_disposition_inline(&clean_rel),
    };
    let mime_type = guess_mime_type(&clean_rel);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime_type)
        .header(header::CONTENT_LENGTH, bytes.len().to_string())
        .header(header::CONTENT_DISPOSITION, content_disposition)
        .header("X-Content-Type-Options", "nosniff")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(bytes))
        .map_err(|e| TaskFlowError::Internal(format!("build git download response: {e}")).into())
}

fn resolve_workspace_multi_repo_mount(ws: &Workspace, repo_id: &str) -> Option<String> {
    let pds = ws.process_data_store.as_ref()?;
    if !pds.enabled || !pds.is_multi_repo() {
        return None;
    }
    pds.effective_repos()
        .into_iter()
        .find(|r| r.repo_id.eq_ignore_ascii_case(repo_id))
        .map(|r| r.effective_mount_path())
}

fn resolve_validated_repo_query(
    ws: &Workspace,
    raw_repo_id: Option<&str>,
) -> Result<Option<(String, String)>, AppHttpError> {
    let Some(clean_rid) = raw_repo_id
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(str::to_string)
    else {
        return Ok(None);
    };
    let mount = resolve_workspace_multi_repo_mount(ws, &clean_rid).ok_or_else(|| {
        AppHttpError(TaskFlowError::NotFound(format!(
            "repo_id '{clean_rid}' not found in workspace '{}'",
            ws.workspace_id
        )))
    })?;
    Ok(Some((clean_rid, mount)))
}

async fn get_workspace_files_tree(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<WorkspaceFileTreeQuery>,
) -> Result<Json<WorkspaceFileTreeResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let mode = parse_file_source_mode(q.source.as_deref())?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    let clean_dir =
        normalize_and_validate_dir_path(q.dir.as_deref()).map_err(TaskFlowError::InvalidRequest)?;

    if q.scope == WorkspaceFileScope::Data {
        let data_layout_mode = ws
            .process_data_store
            .as_ref()
            .filter(|c| c.enabled)
            .map(|c| c.layout_mode)
            .unwrap_or_default();
        let pds_enabled = ws.process_data_store.as_ref().is_some_and(|c| c.enabled);
        if !pds_enabled {
            return Ok(Json(WorkspaceFileTreeResponse {
                workspace_id: ws.workspace_id.clone(),
                work_dir: ws.work_dir.clone(),
                scope: WorkspaceFileScope::Data,
                dir: clean_dir,
                source: WorkspaceFileSource::Unavailable,
                can_live: false,
                node_id: ws.assigned_node_id.clone(),
                epoch: ws.current_epoch,
                commit_sha: ws.data_repo_head_sha.clone(),
                root_display_path: String::new(),
                notice: Some("当前工作区未启用数据目录。".to_string()),
                entries: Vec::new(),
                truncated: false,
                total_in_dir: Some(0),
                has_more: false,
                next_offset: None,
                data_repo_summary: None,
                data_layout_mode,
                data_repo_summaries: Vec::new(),
            }));
        }

        let unavailable_resp = |notice: String| WorkspaceFileTreeResponse {
            workspace_id: ws.workspace_id.clone(),
            work_dir: ws.work_dir.clone(),
            scope: WorkspaceFileScope::Data,
            dir: clean_dir.clone(),
            source: WorkspaceFileSource::Unavailable,
            can_live: false,
            node_id: ws.assigned_node_id.clone(),
            epoch: ws.current_epoch,
            commit_sha: ws.data_repo_head_sha.clone(),
            root_display_path: ws.active_data_dir.clone().unwrap_or_default(),
            notice: Some(notice),
            entries: Vec::new(),
            truncated: false,
            total_in_dir: Some(0),
            has_more: false,
            next_offset: None,
            data_repo_summary: build_db_data_repo_summary(&ws),
            data_layout_mode,
            data_repo_summaries: build_db_data_repo_summaries(&ws),
        };

        let repo_target = resolve_validated_repo_query(&ws, q.repo_id.as_deref())?;

        if !can_live || matches!(mode, FileProxyMode::GitOnly) {
            return Ok(Json(unavailable_resp(
                "承载节点离线或未绑定，数据目录暂不可实时浏览（仅可通过远端 Git 仓库恢复或查看）。"
                    .to_string(),
            )));
        }

        if let Some(ref n) = node {
            let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
            let mut query = vec![
                ("scope", "data".to_string()),
                ("dir", clean_dir.clone()),
                ("recursive", "false".to_string()),
                ("include_hidden", q.include_hidden.to_string()),
                ("work_dir", ws.work_dir.clone()),
                ("limit", q.limit.unwrap_or(200).to_string()),
                ("offset", q.offset.unwrap_or(0).to_string()),
            ];
            if let Some(hi) = q.hide_ignored {
                query.push(("hide_ignored", hi.to_string()));
            }
            if let Some((ref clean_rid, ref matched_mount)) = repo_target {
                query.push(("repo_id", clean_rid.clone()));
                query.push(("mount_path", matched_mount.clone()));
            }
            match fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                &s,
                &n.node.node_id,
                &url_path,
                &query,
                clean_dir.is_empty(),
            )
            .await
            {
                AgentFetchOutcome::Ok(mut live) => {
                    live.work_dir = ws.work_dir.clone();
                    live.scope = WorkspaceFileScope::Data;
                    live.can_live = true;
                    live.node_id = ws.assigned_node_id.clone();
                    live.epoch = ws.current_epoch;
                    live.data_layout_mode = data_layout_mode;
                    enrich_data_repo_summary(&mut live.data_repo_summary, &ws);
                    enrich_data_repo_summaries(&mut live.data_repo_summaries, &ws);
                    live.commit_sha = live
                        .data_repo_summary
                        .as_ref()
                        .and_then(|d| d.head_sha.clone())
                        .or_else(|| ws.data_repo_head_sha.clone());
                    live.notice = Some(format!(
                        "只读模式 · 节点 {} 实时读取数据目录（受独立 Git 仓库管理，不随工作区控制面编辑同步）。",
                        n.node.node_id
                    ));
                    return Ok(Json(live));
                }
                AgentFetchOutcome::Fallback(reason) => {
                    let notice = if let Some((ref clean_rid, _)) = repo_target {
                        if reason.starts_with("agent HTTP 5") {
                            format!(
                                "子仓 '{clean_rid}' 实时读取暂不可用（{reason}），请稍后刷新或检查节点状态。"
                            )
                        } else {
                            format!(
                                "子仓 '{clean_rid}' 正在节点初始化克隆或尚未就绪（{reason}），请稍后刷新。"
                            )
                        }
                    } else {
                        format!("数据目录暂不可访问（{reason}）。")
                    };
                    return Ok(Json(unavailable_resp(notice)));
                }
                AgentFetchOutcome::Fatal(err) => return Err(err),
            }
        }
        return Ok(Json(unavailable_resp(
            "承载节点不可用，数据目录暂不可浏览。".to_string(),
        )));
    }

    if q.scope == WorkspaceFileScope::Tmp {
        let unavailable_tmp = |notice: String| WorkspaceFileTreeResponse {
            workspace_id: ws.workspace_id.clone(),
            work_dir: ws.work_dir.clone(),
            scope: WorkspaceFileScope::Tmp,
            dir: clean_dir.clone(),
            source: WorkspaceFileSource::Unavailable,
            can_live: false,
            node_id: ws.assigned_node_id.clone(),
            epoch: ws.current_epoch,
            commit_sha: None,
            root_display_path: String::new(),
            notice: Some(notice),
            entries: Vec::new(),
            truncated: false,
            total_in_dir: Some(0),
            has_more: false,
            next_offset: None,
            data_repo_summary: None,
            data_layout_mode: DataStoreLayoutMode::default(),
            data_repo_summaries: Vec::new(),
        };
        if !can_live || matches!(mode, FileProxyMode::GitOnly) {
            return Ok(Json(unavailable_tmp(
                "承载节点离线或未绑定，临时目录仅在工作区在线时实时可读。".to_string(),
            )));
        }
        if let Some(ref n) = node {
            let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
            let mut query = vec![
                ("scope", "tmp".to_string()),
                ("dir", clean_dir.clone()),
                ("recursive", "false".to_string()),
                ("include_hidden", q.include_hidden.to_string()),
                ("work_dir", ws.work_dir.clone()),
                ("limit", q.limit.unwrap_or(200).to_string()),
                ("offset", q.offset.unwrap_or(0).to_string()),
            ];
            if let Some(hi) = q.hide_ignored {
                query.push(("hide_ignored", hi.to_string()));
            }
            if let Some(ref rid) = q.repo_id {
                let clean_rid = rid.trim();
                if !clean_rid.is_empty() {
                    query.push(("repo_id", clean_rid.to_string()));
                }
            }
            match fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                &s,
                &n.node.node_id,
                &url_path,
                &query,
                true,
            )
            .await
            {
                AgentFetchOutcome::Ok(mut live) => {
                    live.work_dir = ws.work_dir.clone();
                    live.scope = WorkspaceFileScope::Tmp;
                    live.can_live = true;
                    live.node_id = ws.assigned_node_id.clone();
                    live.epoch = ws.current_epoch;
                    live.notice = Some(format!(
                        "只读模式 · 节点 {} 实时读取临时目录（不纳入 Git 同步与跨节点迁移）。",
                        n.node.node_id
                    ));
                    return Ok(Json(live));
                }
                AgentFetchOutcome::Fallback(reason) => {
                    return Ok(Json(unavailable_tmp(format!(
                        "临时目录暂不可访问（{reason}）。"
                    ))));
                }
                AgentFetchOutcome::Fatal(err) => return Err(err),
            }
        }
        return Ok(Json(unavailable_tmp(
            "承载节点不可用，临时目录暂不可浏览。".to_string(),
        )));
    }

    let mut fallback_reason = None;
    if !matches!(mode, FileProxyMode::GitOnly) {
        if !can_live {
            if matches!(mode, FileProxyMode::LiveOnly) {
                return Err(TaskFlowError::Conflict(
                    "workspace is not bound to an online healthy non-migrating node".into(),
                )
                .into());
            }
        } else if let Some(ref n) = node {
            let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
            let mut query = vec![
                ("scope", "workspace".to_string()),
                ("include_hidden", q.include_hidden.to_string()),
                ("work_dir", ws.work_dir.clone()),
            ];
            if q.dir.is_some() || q.recursive == Some(false) {
                query.push(("dir", clean_dir.clone()));
                query.push(("recursive", "false".to_string()));
                query.push(("limit", q.limit.unwrap_or(200).to_string()));
                query.push(("offset", q.offset.unwrap_or(0).to_string()));
                if let Some(hi) = q.hide_ignored {
                    query.push(("hide_ignored", hi.to_string()));
                }
            } else {
                query.push(("recursive", "true".to_string()));
            }
            match fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                &s,
                &n.node.node_id,
                &url_path,
                &query,
                matches!(mode, FileProxyMode::Auto),
            )
            .await
            {
                AgentFetchOutcome::Ok(mut live) => {
                    live.work_dir = ws.work_dir.clone();
                    live.scope = WorkspaceFileScope::Workspace;
                    live.can_live = can_live;
                    live.node_id = ws.assigned_node_id.clone();
                    live.epoch = ws.current_epoch;
                    live.commit_sha = ws.head_commit_sha.clone();
                    live.notice = Some(format!(
                        "已连接在线节点 {}：实时读取工作目录磁盘（包含未提交变更；临时文件请切换至「临时目录」查看）。",
                        n.node.node_id
                    ));
                    return Ok(Json(live));
                }
                AgentFetchOutcome::Fallback(reason) => fallback_reason = Some(reason),
                AgentFetchOutcome::Fatal(err) => return Err(err),
            }
        }
    }

    if q.dir.is_none() && q.recursive != Some(false) {
        return Ok(Json(
            build_git_snapshot_tree(
                &s,
                &ws,
                can_live,
                fallback_reason.as_deref(),
                q.include_hidden,
            )
            .await?,
        ));
    }

    let limit = q.limit.unwrap_or(200);
    let offset = q.offset.unwrap_or(0);
    let (entries, total_in_dir, has_more) = if let Some(ref sha) = ws.head_commit_sha {
        let gl = s
            .git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        gl.list_dir_entries_at_commit(
            &ws.workspace_id,
            sha,
            &clean_dir,
            q.include_hidden,
            limit,
            offset,
        )
        .await?
    } else if clean_dir.is_empty() {
        let list = vec![WorkspaceFileEntry {
            name: "artifacts".to_string(),
            path: "artifacts".to_string(),
            is_dir: true,
            zone: WorkspaceFileZone::Artifacts,
            size_bytes: 0,
            mtime: None,
            hidden: false,
            has_children: Some(false),
            ignored: false,
        }];
        (list, 1, false)
    } else {
        (Vec::new(), 0, false)
    };

    let notice = if ws.head_commit_sha.is_none() {
        "工作区尚无 Git 检查点提交记录。".to_string()
    } else {
        format_git_snapshot_notice(&ws, can_live, fallback_reason.as_deref())
    };
    let short_sha = ws
        .head_commit_sha
        .as_deref()
        .map(|v| v.chars().take(8).collect::<String>())
        .unwrap_or_else(|| "none".to_string());

    Ok(Json(WorkspaceFileTreeResponse {
        workspace_id: ws.workspace_id.clone(),
        work_dir: ws.work_dir.clone(),
        scope: WorkspaceFileScope::Workspace,
        dir: clean_dir,
        source: WorkspaceFileSource::ControlGitSnapshot,
        can_live,
        node_id: ws.assigned_node_id.clone(),
        epoch: ws.current_epoch,
        commit_sha: ws.head_commit_sha.clone(),
        root_display_path: format!(
            "<Control builtin_git>/ws/{}/epoch-{} @ {}",
            ws.workspace_id, ws.current_epoch, short_sha
        ),
        notice: Some(notice),
        entries,
        truncated: has_more,
        total_in_dir: Some(total_in_dir),
        has_more,
        next_offset: has_more.then_some(offset + limit.clamp(1, 1000)),
        data_repo_summary: None,
        data_layout_mode: DataStoreLayoutMode::default(),
        data_repo_summaries: Vec::new(),
    }))
}

async fn get_workspace_files_search(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<WorkspaceFileSearchQuery>,
) -> Result<Json<WorkspaceFileSearchResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let mode = parse_file_source_mode(q.source.as_deref())?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;

    if q.scope == WorkspaceFileScope::Data {
        if ws.process_data_store.as_ref().is_none_or(|c| !c.enabled) {
            return Err(TaskFlowError::Conflict(
                "process_data_store is not enabled on workspace".into(),
            )
            .into());
        }
        if !can_live || matches!(mode, FileProxyMode::GitOnly) {
            return Err(TaskFlowError::Conflict(
                "workspace is not bound to an online healthy node for searching process data"
                    .into(),
            )
            .into());
        }
    } else if q.scope == WorkspaceFileScope::Tmp {
        if !can_live || matches!(mode, FileProxyMode::GitOnly) {
            return Err(TaskFlowError::Conflict(
                "workspace is not bound to an online healthy node for searching tmp dir".into(),
            )
            .into());
        }
    } else if !can_live && matches!(mode, FileProxyMode::LiveOnly) {
        return Err(TaskFlowError::Conflict(
            "workspace is not bound to an online healthy non-migrating node".into(),
        )
        .into());
    }

    if !matches!(mode, FileProxyMode::GitOnly)
        && can_live
        && let Some(ref n) = node
    {
        let url_path = format!("/agent/v1/workspaces/{}/files/search", ws.workspace_id);
        let mut query = vec![
            ("scope", scope_query_str(q.scope).to_string()),
            ("q", q.q.clone()),
            ("include_hidden", q.include_hidden.to_string()),
            ("limit", q.limit.unwrap_or(100).to_string()),
            ("work_dir", ws.work_dir.clone()),
        ];
        if let Some(hi) = q.hide_ignored {
            query.push(("hide_ignored", hi.to_string()));
        }
        let data_repo_target = if q.scope == WorkspaceFileScope::Data {
            resolve_validated_repo_query(&ws, q.repo_id.as_deref())?
        } else {
            None
        };
        if let Some((ref rid, ref mount)) = data_repo_target {
            query.push(("repo_id", rid.clone()));
            query.push(("mount_path", mount.clone()));
        }
        match fetch_agent_json_with_fallback::<WorkspaceFileSearchResponse>(
            &s,
            &n.node.node_id,
            &url_path,
            &query,
            q.scope == WorkspaceFileScope::Workspace && matches!(mode, FileProxyMode::Auto),
        )
        .await
        {
            AgentFetchOutcome::Ok(live) => return Ok(Json(live)),
            AgentFetchOutcome::Fallback(_) => {}
            AgentFetchOutcome::Fatal(err) => return Err(err),
        }
    }

    let (entries, truncated) = if let Some(ref sha) = ws.head_commit_sha {
        let gl = s
            .git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        gl.search_files_at_commit(
            &ws.workspace_id,
            sha,
            &q.q,
            q.include_hidden,
            q.limit.unwrap_or(100),
        )
        .await?
    } else {
        (Vec::new(), false)
    };

    Ok(Json(WorkspaceFileSearchResponse {
        workspace_id: ws.workspace_id,
        scope: WorkspaceFileScope::Workspace,
        source: WorkspaceFileSource::ControlGitSnapshot,
        query: q.q,
        entries,
        truncated,
    }))
}

fn reject_blocked_workspace_runtime_path(
    scope: WorkspaceFileScope,
    rel_path: &str,
) -> Result<(), AppHttpError> {
    if scope == WorkspaceFileScope::Data {
        return Ok(());
    }
    let clean = rel_path
        .trim()
        .replace('\\', "/")
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    if clean == ".taskflow/runtime_state.json" {
        return Err(TaskFlowError::InvalidRequest(
            "access to '.taskflow/runtime_state.json' is forbidden".into(),
        )
        .into());
    }
    let bases: &[&str] = if scope == WorkspaceFileScope::Tmp {
        &["runtime", ".taskflow/runtime", "tmp/.taskflow-runtime"]
    } else {
        &[".taskflow/runtime", "tmp/.taskflow-runtime"]
    };
    for base in bases {
        let staging = format!("{base}.staging");
        let old = format!("{base}.old");
        if clean == staging
            || clean.starts_with(&format!("{staging}/"))
            || clean == old
            || clean.starts_with(&format!("{old}/"))
        {
            return Err(TaskFlowError::InvalidRequest(
                "access to runtime staging/backup directory is forbidden".into(),
            )
            .into());
        }
        if let Some(rest) = clean.strip_prefix(&format!("{base}/")) {
            if rest != "resources.json" && rest != "ssh/config" {
                return Err(TaskFlowError::InvalidRequest(
                    "access to runtime SSH private key or secret file is forbidden".into(),
                )
                .into());
            }
        } else if clean == *base || clean == format!("{base}/ssh") {
            return Err(TaskFlowError::InvalidRequest(
                "path is a runtime directory, not a regular file".into(),
            )
            .into());
        }
    }
    Ok(())
}

async fn get_workspace_file_content(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<WorkspaceFileContentQuery>,
) -> Result<Json<WorkspaceFileContentResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let clean_rel = normalize_and_validate_workspace_file_path(&q.path)
        .map_err(TaskFlowError::InvalidRequest)?;
    reject_blocked_workspace_runtime_path(q.scope, &clean_rel)?;
    let mode = parse_file_source_mode(q.source.as_deref())?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;

    if q.scope == WorkspaceFileScope::Data {
        if ws.process_data_store.as_ref().is_none_or(|c| !c.enabled) {
            return Err(TaskFlowError::Conflict(
                "process_data_store is not enabled on workspace".into(),
            )
            .into());
        }
        if !can_live || matches!(mode, FileProxyMode::GitOnly) {
            return Err(TaskFlowError::Conflict(
                "process data directory is only readable live when workspace node is online".into(),
            )
            .into());
        }
    } else if q.scope == WorkspaceFileScope::Tmp
        && (!can_live || matches!(mode, FileProxyMode::GitOnly))
    {
        return Err(TaskFlowError::Conflict(
            "workspace tmp directory is only readable live when workspace node is online".into(),
        )
        .into());
    }

    if !matches!(mode, FileProxyMode::GitOnly) {
        if !can_live {
            if matches!(mode, FileProxyMode::LiveOnly) {
                return Err(TaskFlowError::Conflict(
                    "workspace is not bound to an online healthy non-migrating node".into(),
                )
                .into());
            }
        } else if let Some(ref n) = node {
            let url_path = format!("/agent/v1/workspaces/{}/files/content", ws.workspace_id);
            let mut query = vec![
                ("path", q.path.clone()),
                ("scope", scope_query_str(q.scope).to_string()),
                ("work_dir", ws.work_dir.clone()),
            ];
            if let Some(ref m) = q.mode {
                query.push(("mode", m.clone()));
            }
            if let Some(mb) = q.max_bytes {
                query.push(("max_bytes", mb.to_string()));
            }
            let data_repo_target = if q.scope == WorkspaceFileScope::Data {
                resolve_validated_repo_query(&ws, q.repo_id.as_deref())?
            } else {
                None
            };
            if let Some((ref rid, ref mount)) = data_repo_target {
                query.push(("repo_id", rid.clone()));
                query.push(("mount_path", mount.clone()));
            }
            match fetch_agent_json_with_fallback::<WorkspaceFileContentResponse>(
                &s,
                &n.node.node_id,
                &url_path,
                &query,
                q.scope == WorkspaceFileScope::Workspace && matches!(mode, FileProxyMode::Auto),
            )
            .await
            {
                AgentFetchOutcome::Ok(live) => return Ok(Json(live)),
                AgentFetchOutcome::Fallback(_) => {}
                AgentFetchOutcome::Fatal(err) => return Err(err),
            }
        }
    }

    build_git_snapshot_content(&s, &ws, &q).await.map(Json)
}

fn reject_blocked_file_share_path(
    scope: WorkspaceFileScope,
    rel_path: &str,
) -> Result<(), AppHttpError> {
    reject_blocked_workspace_runtime_path(scope, rel_path)?;
    if scope == WorkspaceFileScope::Data {
        return Ok(());
    }
    let clean = rel_path
        .trim()
        .replace('\\', "/")
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    let bases: &[&str] = if scope == WorkspaceFileScope::Tmp {
        &["runtime", ".taskflow/runtime", "tmp/.taskflow-runtime"]
    } else {
        &[".taskflow/runtime", "tmp/.taskflow-runtime"]
    };
    for base in bases {
        if clean == *base || clean.starts_with(&format!("{base}/")) {
            return Err(TaskFlowError::InvalidRequest(
                "sharing runtime config or secret files is forbidden".into(),
            )
            .into());
        }
    }
    Ok(())
}

fn build_shared_file_csp(content_type: &str) -> &'static str {
    let essence = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match essence.as_str() {
        "text/html"
        | "application/xhtml+xml"
        | "image/svg+xml"
        | "application/xml"
        | "text/xml" => {
            "sandbox; default-src 'none'; style-src 'unsafe-inline'; img-src data:; font-src data:; connect-src 'none'; form-action 'none'; base-uri 'none'; frame-ancestors 'none'"
        }
        "application/pdf" => "default-src 'none'; object-src 'self'; frame-ancestors 'none'",
        _ => {
            "default-src 'none'; img-src 'self' data:; media-src 'self'; style-src 'unsafe-inline'; frame-ancestors 'none'"
        }
    }
}

fn is_valid_share_token_syntax(token: &str) -> bool {
    (16..=128).contains(&token.len())
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn shared_file_error_response(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
) -> Response {
    let body = ApiErrorBody {
        code: code.to_string(),
        message: message.into(),
        detail: None,
    };
    (
        status,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(body),
    )
        .into_response()
}

fn file_proxy_mode_str(mode: &FileProxyMode) -> &'static str {
    match mode {
        FileProxyMode::Auto => "auto",
        FileProxyMode::LiveOnly => "live",
        FileProxyMode::GitOnly => "git",
    }
}

#[allow(clippy::too_many_arguments)]
async fn stream_workspace_file_inner(
    s: &HttpState,
    ws: &Workspace,
    node: Option<&WorkerNodeView>,
    can_live: bool,
    scope: WorkspaceFileScope,
    clean_rel: &str,
    mode: FileProxyMode,
    repo_id: Option<&str>,
    disposition: FileStreamDisposition,
) -> Result<Response, AppHttpError> {
    if scope == WorkspaceFileScope::Data {
        if ws.process_data_store.as_ref().is_none_or(|c| !c.enabled) {
            return Err(TaskFlowError::Conflict(
                "process_data_store is not enabled on workspace".into(),
            )
            .into());
        }
        if !can_live || matches!(mode, FileProxyMode::GitOnly) {
            return Err(TaskFlowError::Conflict(
                "process data directory is only downloadable live when workspace node is online"
                    .into(),
            )
            .into());
        }
    } else if scope == WorkspaceFileScope::Tmp
        && (!can_live || matches!(mode, FileProxyMode::GitOnly))
    {
        return Err(TaskFlowError::Conflict(
            "workspace tmp directory is only downloadable live when workspace node is online"
                .into(),
        )
        .into());
    }

    if !matches!(mode, FileProxyMode::GitOnly) {
        if !can_live {
            if matches!(mode, FileProxyMode::LiveOnly) {
                return Err(TaskFlowError::Conflict(
                    "workspace is not bound to an online healthy non-migrating node".into(),
                )
                .into());
            }
        } else if let Some(n) = node {
            let url_path = format!("/agent/v1/workspaces/{}/files/download", ws.workspace_id);
            let scope_str = scope_query_str(scope);
            let data_repo_target = if scope == WorkspaceFileScope::Data {
                resolve_validated_repo_query(ws, repo_id)?
            } else {
                None
            };
            let mut query: Vec<(&str, String)> = vec![
                ("path", clean_rel.to_string()),
                ("scope", scope_str.to_string()),
                ("work_dir", ws.work_dir.clone()),
            ];
            if let Some((ref rid, ref mount)) = data_repo_target {
                query.push(("repo_id", rid.clone()));
                query.push(("mount_path", mount.clone()));
            }
            let query_refs: Vec<(&str, &str)> =
                query.iter().map(|(k, v)| (*k, v.as_str())).collect();
            match s
                .transport
                .get_stream(&n.node.node_id, &url_path, &query_refs, &[])
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    let content_type = resp
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_else(|| guess_mime_type(clean_rel))
                        .to_string();
                    let content_len = resp
                        .headers()
                        .get(header::CONTENT_LENGTH)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    let content_disp = match disposition {
                        FileStreamDisposition::InlineShare => {
                            build_content_disposition_inline(clean_rel)
                        }
                        FileStreamDisposition::Attachment => resp
                            .headers()
                            .get(header::CONTENT_DISPOSITION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string)
                            .unwrap_or_else(|| build_content_disposition_attachment(clean_rel)),
                    };

                    let mut builder = Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, content_type)
                        .header(header::CONTENT_DISPOSITION, content_disp)
                        .header("X-Content-Type-Options", "nosniff")
                        .header(header::CACHE_CONTROL, "no-store");
                    if let Some(len) = content_len {
                        builder = builder.header(header::CONTENT_LENGTH, len);
                    }
                    return builder
                        .body(Body::from_stream(resp.into_bytes_stream()))
                        .map_err(|e| {
                            TaskFlowError::Internal(format!("proxy download response: {e}")).into()
                        });
                }
                Ok(resp) => {
                    let status = resp.status();
                    let body_bytes = resp.bytes().await.unwrap_or_default();
                    let allow_fallback = scope == WorkspaceFileScope::Workspace
                        && matches!(mode, FileProxyMode::Auto)
                        && (status == reqwest::StatusCode::NOT_FOUND || status.is_server_error());
                    if !allow_fallback {
                        return Err(decode_agent_err(status, &body_bytes).await);
                    }
                }
                Err(e) => {
                    if scope != WorkspaceFileScope::Workspace
                        || !matches!(mode, FileProxyMode::Auto)
                    {
                        return Err(e
                            .into_taskflow_error("agent download request failed")
                            .into());
                    }
                }
            }
        }
    }

    build_git_snapshot_file_response(s, ws, clean_rel, disposition).await
}

async fn get_workspace_file_download(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<WorkspaceFileDownloadQuery>,
) -> Result<Response, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let clean_rel = normalize_and_validate_workspace_file_path(&q.path)
        .map_err(TaskFlowError::InvalidRequest)?;
    reject_blocked_workspace_runtime_path(q.scope, &clean_rel)?;
    let mode = parse_file_source_mode(q.source.as_deref())?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    stream_workspace_file_inner(
        &s,
        &ws,
        node.as_ref(),
        can_live,
        q.scope,
        &clean_rel,
        mode,
        q.repo_id.as_deref(),
        FileStreamDisposition::Attachment,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn verify_share_target_file_exists(
    s: &HttpState,
    ws: &Workspace,
    node: Option<&WorkerNodeView>,
    can_live: bool,
    scope: WorkspaceFileScope,
    clean_rel: &str,
    mode: FileProxyMode,
    data_repo_target: Option<&(String, String)>,
) -> Result<(), AppHttpError> {
    if scope == WorkspaceFileScope::Data {
        if ws.process_data_store.as_ref().is_none_or(|c| !c.enabled) {
            return Err(TaskFlowError::Conflict(
                "process_data_store is not enabled on workspace".into(),
            )
            .into());
        }
        if !can_live || matches!(mode, FileProxyMode::GitOnly) {
            return Err(TaskFlowError::Conflict(
                "process data directory is only shareable live when workspace node is online"
                    .into(),
            )
            .into());
        }
    } else if scope == WorkspaceFileScope::Tmp
        && (!can_live || matches!(mode, FileProxyMode::GitOnly))
    {
        return Err(TaskFlowError::Conflict(
            "workspace tmp directory is only shareable live when workspace node is online".into(),
        )
        .into());
    }

    if !matches!(mode, FileProxyMode::GitOnly) {
        if !can_live {
            if matches!(mode, FileProxyMode::LiveOnly) {
                return Err(TaskFlowError::Conflict(
                    "workspace is not bound to an online healthy non-migrating node".into(),
                )
                .into());
            }
        } else if let Some(n) = node {
            let url_path = format!("/agent/v1/workspaces/{}/files/content", ws.workspace_id);
            let mut query = vec![
                ("path", clean_rel.to_string()),
                ("scope", scope_query_str(scope).to_string()),
                ("work_dir", ws.work_dir.clone()),
                ("max_bytes", "1".to_string()),
            ];
            if let Some((rid, mount)) = data_repo_target {
                query.push(("repo_id", rid.clone()));
                query.push(("mount_path", mount.clone()));
            }
            match fetch_agent_json_with_fallback::<WorkspaceFileContentResponse>(
                s,
                &n.node.node_id,
                &url_path,
                &query,
                scope == WorkspaceFileScope::Workspace && matches!(mode, FileProxyMode::Auto),
            )
            .await
            {
                AgentFetchOutcome::Ok(_) => return Ok(()),
                AgentFetchOutcome::Fallback(_) => {}
                AgentFetchOutcome::Fatal(err) => return Err(err),
            }
        }
    }

    let sha = ws.head_commit_sha.as_deref().ok_or_else(|| {
        TaskFlowError::NotFound(format!(
            "workspace '{}' has no commit snapshot yet",
            ws.workspace_id
        ))
    })?;
    let gl = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let exists = gl
        .read_file_at_commit(&ws.workspace_id, sha, clean_rel)
        .await?
        .is_some();
    if !exists {
        return Err(TaskFlowError::NotFound(format!(
            "file '{clean_rel}' not found in Git snapshot {sha}"
        ))
        .into());
    }
    Ok(())
}

async fn post_create_workspace_file_share(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<CreateWorkspaceFileShareRequest>,
) -> Result<(StatusCode, Json<CreateWorkspaceFileShareResponse>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let clean_rel = normalize_and_validate_workspace_file_path(&req.path)
        .map_err(TaskFlowError::InvalidRequest)?;
    reject_blocked_file_share_path(req.scope, &clean_rel)?;
    let mode = parse_file_source_mode(req.source.as_deref())?;
    let source_mode = file_proxy_mode_str(&mode).to_string();
    let ttl_secs = req.ttl_secs.unwrap_or(DEFAULT_FILE_SHARE_TTL_SECS);
    if !(MIN_FILE_SHARE_TTL_SECS..=MAX_FILE_SHARE_TTL_SECS).contains(&ttl_secs) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "ttl_secs must be between {MIN_FILE_SHARE_TTL_SECS} and {MAX_FILE_SHARE_TTL_SECS}"
        ))
        .into());
    }

    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    let data_repo_target = if req.scope == WorkspaceFileScope::Data {
        resolve_validated_repo_query(&ws, req.repo_id.as_deref())?
    } else {
        None
    };

    verify_share_target_file_exists(
        &s,
        &ws,
        node.as_ref(),
        can_live,
        req.scope,
        &clean_rel,
        mode,
        data_repo_target.as_ref(),
    )
    .await?;

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (share, token) = lease
        .create_workspace_file_share(CreateWorkspaceFileShareInput {
            workspace_id: ws.workspace_id,
            scope: req.scope,
            repo_id: data_repo_target.map(|(rid, _)| rid),
            file_path: clean_rel,
            source_mode,
            ttl_secs,
        })
        .await?;

    let base_url = resolve_control_base_url(&headers, &s.local_health_url);
    let share_path = format!("/share/files/{token}");
    let share_url = format!("{base_url}{share_path}");
    let download_url = format!("{share_url}?download=1");
    Ok((
        StatusCode::CREATED,
        Json(CreateWorkspaceFileShareResponse {
            share,
            token,
            share_path,
            share_url,
            download_url,
        }),
    ))
}

async fn list_workspace_file_shares(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<ListWorkspaceFileSharesQuery>,
) -> Result<Json<ListWorkspaceFileSharesResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let clean_path = match q.path.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
        Some(raw) => Some(
            normalize_and_validate_workspace_file_path(raw)
                .map_err(TaskFlowError::InvalidRequest)?,
        ),
        None => None,
    };
    let clean_repo = q
        .repo_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty() && !v.eq_ignore_ascii_case("all"));
    let include_inactive = q.include_inactive.unwrap_or(false);
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let shares = lease
        .list_workspace_file_shares(
            &ws_id,
            q.scope,
            clean_repo,
            clean_path.as_deref(),
            include_inactive,
        )
        .await?;
    Ok(Json(ListWorkspaceFileSharesResponse { shares }))
}

async fn delete_workspace_file_share(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, share_id)): Path<(String, String)>,
) -> Result<Json<WorkspaceFileShareSummary>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let summary = lease.revoke_workspace_file_share(&ws_id, &share_id).await?;
    Ok(Json(summary))
}

async fn get_shared_workspace_file(
    State(s): State<HttpState>,
    Path(token): Path<String>,
    Query(q): Query<PublicFileShareAccessQuery>,
) -> Response {
    if !is_valid_share_token_syntax(&token) {
        return shared_file_error_response(
            StatusCode::NOT_FOUND,
            "ERR_NOT_FOUND",
            "temporary file share link not found",
        );
    }

    let token_hash = hash_file_share_token(&token);
    let share = {
        let lease = match s.repo_handle.acquire() {
            Ok(l) => l,
            Err(e) => {
                return shared_file_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "ERR_INTERNAL",
                    e.to_string(),
                );
            }
        };
        match lease
            .get_workspace_file_share_by_token_hash(&token_hash)
            .await
        {
            Ok(Some(found)) => found,
            Ok(None) => {
                return shared_file_error_response(
                    StatusCode::NOT_FOUND,
                    "ERR_NOT_FOUND",
                    "temporary file share link not found",
                );
            }
            Err(err) => {
                let status = StatusCode::from_u16(err.http_status())
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                return shared_file_error_response(status, err.code(), err.to_string());
            }
        }
    };

    if share.revoked_at.is_some() {
        return shared_file_error_response(
            StatusCode::GONE,
            "ERR_SHARE_REVOKED",
            "temporary file share link has been revoked",
        );
    }
    let expires_at = chrono::DateTime::parse_from_rfc3339(&share.expires_at)
        .map(|dt| dt.with_timezone(&chrono::Utc))
        .ok();
    if expires_at.is_none_or(|dt| dt <= chrono::Utc::now()) {
        return shared_file_error_response(
            StatusCode::GONE,
            "ERR_SHARE_EXPIRED",
            "temporary file share link has expired",
        );
    }
    if let Some(req_ws) = q
        .workspace_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        && req_ws != share.workspace_id
    {
        return shared_file_error_response(
            StatusCode::FORBIDDEN,
            "ERR_FORBIDDEN",
            "share token does not belong to requested workspace",
        );
    }

    let clean_rel = match normalize_and_validate_workspace_file_path(&share.path) {
        Ok(p) => p,
        Err(msg) => {
            return shared_file_error_response(StatusCode::BAD_REQUEST, "ERR_INVALID_REQUEST", msg);
        }
    };
    if let Err(err) = reject_blocked_file_share_path(share.scope, &clean_rel) {
        let status = StatusCode::from_u16(err.0.http_status()).unwrap_or(StatusCode::BAD_REQUEST);
        return shared_file_error_response(status, err.0.code(), err.0.to_string());
    }
    let mode = match parse_file_source_mode(Some(&share.source)) {
        Ok(m) => m,
        Err(err) => {
            let status =
                StatusCode::from_u16(err.0.http_status()).unwrap_or(StatusCode::BAD_REQUEST);
            return shared_file_error_response(status, err.0.code(), err.0.to_string());
        }
    };

    let (ws, node, can_live) = match resolve_workspace_file_target(&s, &share.workspace_id).await {
        Ok(v) => v,
        Err(err) => {
            let status = StatusCode::from_u16(err.0.http_status()).unwrap_or(StatusCode::NOT_FOUND);
            return shared_file_error_response(status, err.0.code(), err.0.to_string());
        }
    };
    let disposition = if q.download.unwrap_or(false) {
        FileStreamDisposition::Attachment
    } else {
        FileStreamDisposition::InlineShare
    };
    let mut resp = match stream_workspace_file_inner(
        &s,
        &ws,
        node.as_ref(),
        can_live,
        share.scope,
        &clean_rel,
        mode,
        share.repo_id.as_deref(),
        disposition,
    )
    .await
    {
        Ok(r) => r,
        Err(err) => {
            let status = StatusCode::from_u16(err.0.http_status())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            return shared_file_error_response(status, err.0.code(), err.0.to_string());
        }
    };

    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    let csp = build_shared_file_csp(&content_type);
    let headers_mut = resp.headers_mut();
    if let Ok(v) = header::HeaderValue::from_str(csp) {
        headers_mut.insert(header::CONTENT_SECURITY_POLICY, v);
    }
    headers_mut.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    headers_mut.insert(
        header::REFERRER_POLICY,
        header::HeaderValue::from_static("no-referrer"),
    );
    headers_mut.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    headers_mut.insert(
        header::HeaderName::from_static("x-robots-tag"),
        header::HeaderValue::from_static("noindex, nofollow"),
    );

    let lease = match s.repo_handle.acquire() {
        Ok(l) => l,
        Err(e) => {
            return shared_file_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "ERR_INTERNAL",
                e.to_string(),
            );
        }
    };
    match lease
        .record_workspace_file_share_access(&share.share_id, chrono::Utc::now())
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            return shared_file_error_response(
                StatusCode::GONE,
                "ERR_SHARE_REVOKED",
                "temporary file share link is no longer active",
            );
        }
        Err(err) => {
            let status = StatusCode::from_u16(err.http_status())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            return shared_file_error_response(status, err.code(), err.to_string());
        }
    }

    resp
}

async fn sync_workspace_files_to_node(
    s: &HttpState,
    ws: &Workspace,
    node: &WorkerNodeView,
    changed_paths: Vec<String>,
    force_overwrite: bool,
) -> Result<SyncWorkspaceFilesResponse, AppHttpError> {
    let target_commit_sha = ws.head_commit_sha.clone().ok_or_else(|| {
        TaskFlowError::Conflict("workspace has no commit snapshot to dispatch".into())
    })?;
    let effective_adv = s
        .transport
        .resolve_control_base_for_node(s.control_advertise_url.as_deref(), &node.node.node_id)
        .await;
    let gl = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let repo_url = gl.resolve_git_repo_url(&ws.workspace_id, effective_adv.as_deref());
    let scoped_tok = gl
        .issue_scoped_token(&ws.workspace_id, &node.node.node_id, ws.current_epoch, None)
        .await;
    let req = SyncWorkspaceFilesRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        git_repo_url: repo_url,
        scoped_git_token: Some(scoped_tok),
        target_commit_sha,
        target_context_revision: ws.context_revision,
        changed_paths,
        force_overwrite,
    };
    let url_path = format!("/agent/v1/workspaces/{}/sync-files", ws.workspace_id);
    let resp = s
        .transport
        .post_json(
            &node.node.node_id,
            &url_path,
            &req,
            Some(Duration::from_secs(30)),
        )
        .await
        .map_err(|e| e.into_taskflow_error("agent sync-files failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read sync-files response: {e}")))?;
    if !status.is_success() {
        return Err(decode_agent_err(status, &bytes).await);
    }
    let parsed = serde_json::from_slice::<SyncWorkspaceFilesResponse>(&bytes)
        .map_err(|e| TaskFlowError::Internal(format!("decode sync-files response: {e}")))?;
    Ok(parsed)
}

pub(crate) async fn commit_and_maybe_dispatch_workspace_files(
    s: &HttpState,
    ws_id: &str,
    ops: Vec<WorkspaceFileOp>,
    base_commit_sha: Option<&str>,
    commit_message: &str,
    auto_dispatch: bool,
) -> Result<WorkspaceFileMutationResponse, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let gl = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let expected_base = base_commit_sha
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    // When callers omit `base_commit_sha` (e.g. draft handover into a unique `drafts/<id>/` dir),
    // retry bounded CAS conflicts caused by a concurrent post-turn Agent checkpoint push/commit.
    let max_attempts = if expected_base.is_none() { 10 } else { 1 };
    let mut commit_result = None;
    for attempt in 0..max_attempts {
        let ws = lease.get_workspace(ws_id).await?;
        let base_ref = match &ws.git_source {
            GitRepoSource::BuiltinManaged { base_ref } => base_ref.clone(),
            GitRepoSource::External { .. } => {
                return Err(TaskFlowError::InvalidRequest(
                    "online file editing is only supported for BUILTIN_MANAGED workspaces".into(),
                )
                .into());
            }
        };
        if ws.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is currently migrating; try again after migration finishes",
                ws.workspace_id
            ))
            .into());
        }
        if let Some(ref exp) = expected_base
            && ws.head_commit_sha.as_deref() != Some(exp.as_str())
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' changed concurrently on control plane (expected commit {}, current {:?})",
                ws.workspace_id, exp, ws.head_commit_sha
            ))
            .into());
        }

        let branch = if ws.current_epoch > 0 {
            format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch)
        } else {
            lease
                .list_workspace_states(&ws.workspace_id)
                .await
                .ok()
                .and_then(|states| states.into_iter().next())
                .map(|st| st.git_branch)
                .filter(|b| !b.is_empty())
                .unwrap_or(base_ref)
        };
        let new_rev = ws.context_revision + 1;
        let prev_oid = ws.head_commit_sha.clone();
        let (out, changed_paths) = match gl
            .mutate_workspace_files_extended(
                &ws.workspace_id,
                &branch,
                prev_oid.as_deref(),
                ws.current_epoch,
                new_rev,
                &ws.common_goal,
                &ws.retention_policy,
                &ops,
                commit_message,
            )
            .await
        {
            Ok(v) => v,
            Err(TaskFlowError::Conflict(msg))
                if expected_base.is_none() && attempt + 1 < max_attempts =>
            {
                if msg.contains("concurrent branch advance") && attempt >= 2 {
                    match crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
                        &lease,
                        &gl,
                        &ws,
                        Some(&branch),
                        crate::state_ledger::ReconcileTrigger::ConcurrentWriteRetry,
                    )
                    .await
                    {
                        Ok(Some(_)) => continue,
                        Ok(None) => {}
                        Err(rec_err) => {
                            tracing::warn!(
                                workspace_id = %ws.workspace_id,
                                error = %rec_err,
                                "orphan BuiltinGit reconcile check failed during file mutation retry"
                            );
                        }
                    }
                }
                tracing::debug!(
                    workspace_id = %ws.workspace_id,
                    attempt = attempt + 1,
                    error = %msg,
                    "retrying workspace file mutation after concurrent checkpoint ref advance"
                );
                tokio::time::sleep(Duration::from_millis(((attempt as u64 + 1) * 50).min(300)))
                    .await;
                continue;
            }
            Err(TaskFlowError::Conflict(msg))
                if expected_base.is_some() && msg.contains("concurrent branch advance") =>
            {
                tokio::time::sleep(Duration::from_millis(150)).await;
                let fresh_ws = lease.get_workspace(ws_id).await?;
                if fresh_ws.head_commit_sha != ws.head_commit_sha {
                    return Err(TaskFlowError::Conflict(format!(
                        "workspace '{}' changed concurrently on control plane (expected commit {}, current {:?})",
                        fresh_ws.workspace_id,
                        expected_base.as_deref().unwrap_or(""),
                        fresh_ws.head_commit_sha
                    ))
                    .into());
                }
                if let Ok(Some(reconciled)) =
                    crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
                        &lease,
                        &gl,
                        &fresh_ws,
                        Some(&branch),
                        crate::state_ledger::ReconcileTrigger::ConcurrentWriteRetry,
                    )
                    .await
                {
                    return Err(TaskFlowError::Conflict(format!(
                        "workspace '{}' reconciled stale head {:?} -> {:?} from BuiltinGit; reload and retry",
                        fresh_ws.workspace_id, fresh_ws.head_commit_sha, reconciled.head_commit_sha
                    ))
                    .into());
                }
                return Err(TaskFlowError::Conflict(msg).into());
            }
            Err(err) => return Err(err.into()),
        };

        match lease
            .record_workspace_file_commit(
                &ws.workspace_id,
                ws.current_epoch,
                prev_oid.as_deref(),
                out.context_revision,
                &out.git_branch,
                &out.commit_sha,
                &out.context_digest_sha256,
                CommitReason::ManualEdit,
            )
            .await
        {
            Ok(w) => {
                commit_result = Some((w, out, changed_paths));
                break;
            }
            Err(db_err) => {
                let _ = gl
                    .rollback_branch_ref_if_matches(
                        &ws.workspace_id,
                        &out.git_branch,
                        &out.commit_sha,
                        out.parent_commit_sha.as_deref(),
                    )
                    .await;
                if matches!(db_err, TaskFlowError::Conflict(_)) && attempt + 1 < max_attempts {
                    tracing::debug!(
                        workspace_id = %ws.workspace_id,
                        attempt = attempt + 1,
                        error = %db_err,
                        "retrying workspace file commit after concurrent state commit"
                    );
                    tokio::time::sleep(Duration::from_millis(((attempt as u64 + 1) * 50).min(300)))
                        .await;
                    continue;
                }
                return Err(db_err.into());
            }
        }
    }
    let (mut updated_ws, out, changed_paths) = commit_result.ok_or_else(|| {
        TaskFlowError::Conflict(format!(
            "workspace '{}' changed concurrently on control plane; retry shortly",
            ws_id
        ))
    })?;
    if !out.no_op {
        let repo_handle = s.repo_handle.clone();
        let git_handle = s.git_handle.clone();
        let transport = s.transport.clone();
        let up_ws_id = updated_ws.workspace_id.clone();
        tokio::spawn(async move {
            if let Ok(lease) = repo_handle.acquire() {
                Box::pin(crate::shared_context_sync::on_upstream_workspace_committed(
                    &lease,
                    Some(&git_handle),
                    &transport,
                    &up_ws_id,
                ))
                .await;
            }
        });
    }

    if updated_ws.assigned_node_id.is_none() {
        return Ok(WorkspaceFileMutationResponse {
            workspace: updated_ws,
            commit_sha: out.commit_sha,
            context_revision: out.context_revision,
            dispatched: false,
            pending_sync: false,
            changed_paths,
            conflicts: Vec::new(),
            message: "已提交至控制面 Git 仓库（工作区暂未绑定节点，调度时将自动检出）。"
                .to_string(),
        });
    }

    let has_blocking_item = if updated_ws.status != WorkspaceStatus::Paused {
        match lease.list_workspace_items(&updated_ws.workspace_id).await {
            Ok(mut items) => {
                if items.iter().any(|it| {
                    it.is_blocking_serial_dispatch()
                        && it.status == TaskItemStatus::SessionIdle
                        && !it.is_multiturn_acp()
                }) && lease
                    .heal_orphaned_single_turn_session_idle_items(&updated_ws.workspace_id)
                    .await
                    .unwrap_or(0)
                    > 0
                {
                    match lease.list_workspace_items(&updated_ws.workspace_id).await {
                        Ok(refreshed) => items = refreshed,
                        Err(err) => {
                            tracing::warn!(
                                workspace_id = %updated_ws.workspace_id,
                                error = %err,
                                "list_workspace_items failed after healing orphaned items; deferring live dispatch fail-closed"
                            );
                            items.clear();
                            return Ok(WorkspaceFileMutationResponse {
                                workspace: updated_ws,
                                commit_sha: out.commit_sha,
                                context_revision: out.context_revision,
                                dispatched: false,
                                pending_sync: true,
                                changed_paths,
                                conflicts: Vec::new(),
                                message: "已安全提交至控制面 Git（暂时无法核验活跃执行项，已保守延迟同步至节点）。"
                                    .to_string(),
                            });
                        }
                    }
                }
                items.into_iter().any(|it| it.is_blocking_serial_dispatch())
            }
            Err(err) => {
                tracing::warn!(
                    workspace_id = %updated_ws.workspace_id,
                    error = %err,
                    "list_workspace_items failed; deferring live dispatch fail-closed"
                );
                true
            }
        }
    } else {
        false
    };
    let is_running = matches!(
        updated_ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
    ) || has_blocking_item;
    if !auto_dispatch || is_running {
        let msg = if is_running {
            "工作区有任务正在运行：已安全提交至控制面 Git，待手动「立即分派到节点」或任务间隙同步。"
        } else {
            "已保存至控制面 Git，等待手动分派到节点。"
        };
        return Ok(WorkspaceFileMutationResponse {
            workspace: updated_ws,
            commit_sha: out.commit_sha,
            context_revision: out.context_revision,
            dispatched: false,
            pending_sync: true,
            changed_paths,
            conflicts: Vec::new(),
            message: msg.to_string(),
        });
    }

    let mut sync_err_note: Option<String> = None;
    let (_, node, can_live) = resolve_workspace_file_target(s, ws_id).await?;
    if can_live && let Some(ref n) = node {
        match sync_workspace_files_to_node(s, &updated_ws, n, changed_paths.clone(), false).await {
            Ok(sync_resp) if sync_resp.conflict_paths.is_empty() => {
                updated_ws = lease
                    .mark_workspace_node_synced(
                        &updated_ws.workspace_id,
                        &sync_resp.synced_commit_sha,
                    )
                    .await?;
                return Ok(WorkspaceFileMutationResponse {
                    workspace: updated_ws,
                    commit_sha: out.commit_sha,
                    context_revision: out.context_revision,
                    dispatched: true,
                    pending_sync: false,
                    changed_paths,
                    conflicts: Vec::new(),
                    message: format!("已提交至控制面并自动同步至工作节点 {}。", n.node.node_id),
                });
            }
            Ok(sync_resp) => {
                return Ok(WorkspaceFileMutationResponse {
                    workspace: updated_ws,
                    commit_sha: out.commit_sha,
                    context_revision: out.context_revision,
                    dispatched: false,
                    pending_sync: true,
                    changed_paths: sync_resp.conflict_paths,
                    conflicts: sync_resp.conflicts,
                    message: "已保存至控制面 Git，但工作节点存在本地未提交冲突；请查看差异并解决。"
                        .to_string(),
                });
            }
            Err(err) => {
                sync_err_note = Some(err.0.to_string());
            }
        }
    }

    let message = match sync_err_note {
        Some(err_msg) => {
            format!("已保存至控制面 Git，同步工作节点失败（{err_msg}），待手动「立即分派到节点」。")
        }
        None => "已保存至控制面 Git，工作节点暂不可达，待节点恢复后可分派同步。".to_string(),
    };

    Ok(WorkspaceFileMutationResponse {
        workspace: updated_ws,
        commit_sha: out.commit_sha,
        context_revision: out.context_revision,
        dispatched: false,
        pending_sync: true,
        changed_paths,
        conflicts: Vec::new(),
        message,
    })
}

pub(crate) struct ContextRefreshFileCommitOutcome {
    pub commit_sha: String,
    pub pruned_delivery_count: usize,
    pub conflicts: Vec<taskflow_proto::ConflictFileDetail>,
    pub pending_sync: bool,
    pub message: String,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit_context_refresh_files_and_patch_metadata(
    s: &HttpState,
    ws_id: &str,
    ops: Vec<WorkspaceFileOp>,
    base_commit_sha: Option<&str>,
    commit_message: &str,
    auto_dispatch: bool,
    expected_metadata_version: Option<i64>,
    new_common_goal: Option<String>,
    new_context_manifest: Option<taskflow_proto::WorkspaceContextManifest>,
) -> Result<(Workspace, Option<ContextRefreshFileCommitOutcome>), AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if ops.is_empty() {
        let patched = lease
            .patch_workspace_with_expected_metadata_version(
                ws_id,
                expected_metadata_version,
                PatchWorkspaceRequest {
                    common_goal: new_common_goal,
                    context_manifest: new_context_manifest,
                    ..Default::default()
                },
            )
            .await?;
        return Ok((patched, None));
    }

    let gl = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let expected_base = base_commit_sha
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    const MAX_ATTEMPTS: usize = 4;
    let mut commit_res = None;
    for attempt in 0..MAX_ATTEMPTS {
        let ws = lease.get_workspace(ws_id).await?;
        let base_ref = match &ws.git_source {
            GitRepoSource::BuiltinManaged { base_ref } => base_ref.clone(),
            GitRepoSource::External { .. } => {
                return Err(TaskFlowError::InvalidRequest(
                    "online file editing is only supported for BUILTIN_MANAGED workspaces".into(),
                )
                .into());
            }
        };
        if ws.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is currently migrating; try again after migration finishes",
                ws.workspace_id
            ))
            .into());
        }
        if let Some(exp_ver) = expected_metadata_version
            && ws.metadata_version != exp_ver
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' metadata_version changed concurrently (expected v{exp_ver}, current v{})",
                ws.workspace_id, ws.metadata_version
            ))
            .into());
        }
        if let Some(ref exp) = expected_base
            && ws.head_commit_sha.as_deref() != Some(exp.as_str())
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' changed concurrently on control plane (expected commit {}, current {:?})",
                ws.workspace_id, exp, ws.head_commit_sha
            ))
            .into());
        }

        let branch = if ws.current_epoch > 0 {
            format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch)
        } else {
            lease
                .list_workspace_states(&ws.workspace_id)
                .await
                .ok()
                .and_then(|states| states.into_iter().next())
                .map(|st| st.git_branch)
                .filter(|b| !b.is_empty())
                .unwrap_or(base_ref)
        };
        let effective_goal = new_common_goal
            .as_deref()
            .map(str::trim)
            .filter(|g| !g.is_empty())
            .unwrap_or(ws.common_goal.as_str());
        let new_rev = ws.context_revision + 1;
        let prev_oid = ws.head_commit_sha.clone();
        let (out, changed_paths) = match gl
            .mutate_workspace_files_extended(
                &ws.workspace_id,
                &branch,
                prev_oid.as_deref(),
                ws.current_epoch,
                new_rev,
                effective_goal,
                &ws.retention_policy,
                &ops,
                commit_message,
            )
            .await
        {
            Ok(v) => v,
            Err(TaskFlowError::Conflict(msg)) if msg.contains("concurrent branch advance") => {
                if attempt < 2 && attempt + 1 < MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_millis((attempt as u64 + 1) * 50)).await;
                    continue;
                }
                match crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
                    &lease,
                    &gl,
                    &ws,
                    Some(&branch),
                    crate::state_ledger::ReconcileTrigger::ConcurrentWriteRetry,
                )
                .await
                {
                    Ok(Some(reconciled)) => {
                        if expected_base.is_some() {
                            return Err(TaskFlowError::Conflict(format!(
                                "workspace '{}' reconciled stale head {:?} -> {:?} from BuiltinGit; reload and retry",
                                ws.workspace_id, ws.head_commit_sha, reconciled.head_commit_sha
                            ))
                            .into());
                        }
                        if attempt + 1 < MAX_ATTEMPTS {
                            continue;
                        }
                        return Err(TaskFlowError::Conflict(msg).into());
                    }
                    Ok(None) => {
                        if expected_base.is_none() && attempt + 1 < MAX_ATTEMPTS {
                            tokio::time::sleep(Duration::from_millis(
                                ((attempt as u64 + 1) * 50).min(300),
                            ))
                            .await;
                            continue;
                        }
                        return Err(TaskFlowError::Conflict(msg).into());
                    }
                    Err(rec_err) => {
                        tracing::warn!(
                            workspace_id = %ws.workspace_id,
                            error = %rec_err,
                            "orphan BuiltinGit reconcile check failed during context refresh file commit"
                        );
                        return Err(TaskFlowError::Conflict(msg).into());
                    }
                }
            }
            Err(err) => return Err(err.into()),
        };

        if out.no_op {
            let patched = lease
                .patch_workspace_with_expected_metadata_version(
                    ws_id,
                    expected_metadata_version,
                    PatchWorkspaceRequest {
                        common_goal: new_common_goal.clone(),
                        context_manifest: new_context_manifest.clone(),
                        ..Default::default()
                    },
                )
                .await?;
            return Ok((patched, None));
        }

        let updated_ws = match lease
            .record_workspace_file_commit_and_patch_metadata(
                &ws.workspace_id,
                ws.current_epoch,
                prev_oid.as_deref(),
                out.context_revision,
                &out.git_branch,
                &out.commit_sha,
                &out.context_digest_sha256,
                CommitReason::ManualEdit,
                expected_metadata_version,
                new_common_goal.clone(),
                new_context_manifest.clone(),
            )
            .await
        {
            Ok(w) => w,
            Err(db_err) => {
                let _ = gl
                    .rollback_branch_ref_if_matches(
                        &ws.workspace_id,
                        &out.git_branch,
                        &out.commit_sha,
                        out.parent_commit_sha.as_deref(),
                    )
                    .await;
                return Err(db_err.into());
            }
        };
        commit_res = Some((updated_ws, out, changed_paths));
        break;
    }
    let (mut updated_ws, out, changed_paths) = commit_res.ok_or_else(|| {
        TaskFlowError::Conflict(format!(
            "workspace '{}' changed concurrently on control plane; retry shortly",
            ws_id
        ))
    })?;

    {
        let repo_handle = s.repo_handle.clone();
        let git_handle = s.git_handle.clone();
        let transport = s.transport.clone();
        let up_ws_id = updated_ws.workspace_id.clone();
        tokio::spawn(async move {
            if let Ok(lease) = repo_handle.acquire() {
                Box::pin(crate::shared_context_sync::on_upstream_workspace_committed(
                    &lease,
                    Some(&git_handle),
                    &transport,
                    &up_ws_id,
                ))
                .await;
            }
        });
    }

    if updated_ws.assigned_node_id.is_none() {
        return Ok((
            updated_ws,
            Some(ContextRefreshFileCommitOutcome {
                commit_sha: out.commit_sha,
                pruned_delivery_count: out.pruned_delivery_count,
                conflicts: Vec::new(),
                pending_sync: false,
                message: "已提交至控制面 Git 仓库（工作区暂未绑定节点，调度时将自动检出）。"
                    .to_string(),
            }),
        ));
    }

    let has_blocking_item = if updated_ws.status != WorkspaceStatus::Paused {
        match lease.list_workspace_items(&updated_ws.workspace_id).await {
            Ok(items) => items.into_iter().any(|it| it.is_blocking_serial_dispatch()),
            Err(err) => {
                tracing::warn!(
                    workspace_id = %updated_ws.workspace_id,
                    error = %err,
                    "list_workspace_items failed after context refresh commit; deferring live dispatch fail-closed"
                );
                true
            }
        }
    } else {
        false
    };
    let is_running = matches!(
        updated_ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
    ) || has_blocking_item;
    if !auto_dispatch || is_running {
        return Ok((
            updated_ws,
            Some(ContextRefreshFileCommitOutcome {
                commit_sha: out.commit_sha,
                pruned_delivery_count: out.pruned_delivery_count,
                conflicts: Vec::new(),
                pending_sync: true,
                message: if is_running {
                    "工作区有任务正在运行：已安全提交至控制面 Git，待任务间隙同步。".to_string()
                } else {
                    "已保存至控制面 Git，等待手动分派到节点。".to_string()
                },
            }),
        ));
    }

    let mut sync_err_note: Option<String> = None;
    let (_, node, can_live) = resolve_workspace_file_target(s, ws_id).await?;
    if can_live && let Some(ref n) = node {
        match sync_workspace_files_to_node(s, &updated_ws, n, changed_paths.clone(), false).await {
            Ok(sync_resp) if sync_resp.conflict_paths.is_empty() => {
                updated_ws = lease
                    .mark_workspace_node_synced(
                        &updated_ws.workspace_id,
                        &sync_resp.synced_commit_sha,
                    )
                    .await?;
                return Ok((
                    updated_ws,
                    Some(ContextRefreshFileCommitOutcome {
                        commit_sha: out.commit_sha,
                        pruned_delivery_count: out.pruned_delivery_count,
                        conflicts: Vec::new(),
                        pending_sync: false,
                        message: format!("已提交至控制面并自动同步至工作节点 {}。", n.node.node_id),
                    }),
                ));
            }
            Ok(sync_resp) => {
                return Ok((
                    updated_ws,
                    Some(ContextRefreshFileCommitOutcome {
                        commit_sha: out.commit_sha,
                        pruned_delivery_count: out.pruned_delivery_count,
                        conflicts: sync_resp.conflicts,
                        pending_sync: true,
                        message:
                            "已保存至控制面 Git，但工作节点存在本地未提交冲突；请查看差异并解决。"
                                .to_string(),
                    }),
                ));
            }
            Err(err) => {
                sync_err_note = Some(err.0.to_string());
            }
        }
    }
    Ok((
        updated_ws,
        Some(ContextRefreshFileCommitOutcome {
            commit_sha: out.commit_sha,
            pruned_delivery_count: out.pruned_delivery_count,
            conflicts: Vec::new(),
            pending_sync: true,
            message: match sync_err_note {
                Some(err_msg) => {
                    format!("已保存至控制面 Git，同步工作节点失败（{err_msg}），待节点恢复后同步。")
                }
                None => "已保存至控制面 Git，工作节点暂不可达，待节点恢复后同步。".to_string(),
            },
        }),
    ))
}

async fn put_workspace_file_content(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<PutWorkspaceFileContentRequest>,
) -> Result<Json<WorkspaceFileMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let msg = req
        .message
        .as_deref()
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| format!("online edit {}", req.path));
    let op = WorkspaceFileOp::Upsert {
        path: req.path,
        content: req.content,
        base_sha256: req.base_sha256,
    };
    commit_and_maybe_dispatch_workspace_files(
        &s,
        &ws_id,
        vec![op],
        req.base_commit_sha.as_deref(),
        &msg,
        req.auto_dispatch,
    )
    .await
    .map(Json)
}

async fn post_workspace_files_batch(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<BatchWorkspaceFilesRequest>,
) -> Result<Json<WorkspaceFileMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let mut ops = Vec::with_capacity(req.upserts.len() + req.deletes.len());
    for d in req.deletes {
        ops.push(WorkspaceFileOp::Delete {
            path: d,
            recursive: false,
        });
    }
    for u in req.upserts {
        ops.push(WorkspaceFileOp::Upsert {
            path: u.path,
            content: u.content,
            base_sha256: None,
        });
    }
    let msg = req
        .message
        .as_deref()
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .unwrap_or("batch workspace files update")
        .to_string();
    commit_and_maybe_dispatch_workspace_files(
        &s,
        &ws_id,
        ops,
        req.base_commit_sha.as_deref(),
        &msg,
        req.auto_dispatch,
    )
    .await
    .map(Json)
}

async fn post_workspace_files_mkdir(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<MkdirWorkspaceFileRequest>,
) -> Result<Json<WorkspaceFileMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let msg = format!("mkdir {}", req.path);
    commit_and_maybe_dispatch_workspace_files(
        &s,
        &ws_id,
        vec![WorkspaceFileOp::Mkdir { path: req.path }],
        None,
        &msg,
        req.auto_dispatch,
    )
    .await
    .map(Json)
}

async fn post_workspace_files_rename(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<RenameWorkspaceFileRequest>,
) -> Result<Json<WorkspaceFileMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let msg = format!("rename {} -> {}", req.from_path, req.to_path);
    commit_and_maybe_dispatch_workspace_files(
        &s,
        &ws_id,
        vec![WorkspaceFileOp::Rename {
            from_path: req.from_path,
            to_path: req.to_path,
        }],
        req.base_commit_sha.as_deref(),
        &msg,
        req.auto_dispatch,
    )
    .await
    .map(Json)
}

async fn delete_workspace_file(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<DeleteWorkspaceFileQuery>,
) -> Result<Json<WorkspaceFileMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let msg = format!("delete {}", q.path);
    commit_and_maybe_dispatch_workspace_files(
        &s,
        &ws_id,
        vec![WorkspaceFileOp::Delete {
            path: q.path,
            recursive: q.recursive,
        }],
        q.base_commit_sha.as_deref(),
        &msg,
        q.auto_dispatch,
    )
    .await
    .map(Json)
}

async fn post_dispatch_workspace_files(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<DispatchWorkspaceFilesRequest>>,
) -> Result<Response, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    if !matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. }) {
        return Err(TaskFlowError::InvalidRequest(
            "file dispatch is only supported for BUILTIN_MANAGED workspaces".into(),
        )
        .into());
    }
    if !can_live {
        return Err(TaskFlowError::Conflict(
            "workspace is not bound to an online healthy non-migrating node".into(),
        )
        .into());
    }
    let Some(ref n) = node else {
        return Err(TaskFlowError::Conflict("workspace node unavailable".into()).into());
    };
    let sync_resp =
        sync_workspace_files_to_node(&s, &ws, n, req.changed_paths.clone(), req.force_overwrite)
            .await?;

    if !sync_resp.conflict_paths.is_empty() {
        let conflict = WorkspaceFileConflictResponse {
            code: "ERR_CONFLICT".to_string(),
            message: format!(
                "工作节点 {} 存在未提交本地修改与本次分派冲突（{} 个文件）",
                n.node.node_id,
                sync_resp.conflict_paths.len()
            ),
            workspace_id: ws.workspace_id,
            head_commit_sha: ws.head_commit_sha.unwrap_or_default(),
            conflict_paths: sync_resp.conflict_paths,
            conflicts: sync_resp.conflicts,
        };
        return Ok((StatusCode::CONFLICT, Json(conflict)).into_response());
    }

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let updated_ws = lease
        .mark_workspace_node_synced(&ws_id, &sync_resp.synced_commit_sha)
        .await?;
    let pending_sync = updated_ws.head_commit_sha != updated_ws.node_synced_commit_sha;
    let resp = WorkspaceFileMutationResponse {
        workspace: updated_ws,
        commit_sha: sync_resp.synced_commit_sha,
        context_revision: ws.context_revision,
        dispatched: true,
        pending_sync,
        changed_paths: req.changed_paths,
        conflicts: Vec::new(),
        message: format!("已分派同步至节点 {}。", n.node.node_id),
    };
    Ok((StatusCode::OK, Json(resp)).into_response())
}

fn merge_data_repo_op_results_into_states(
    ws: &Workspace,
    pds: &ProcessDataStoreConfig,
    results: &[taskflow_proto::DataRepoOpResult],
) -> (Vec<DataRepoRuntimeState>, u32) {
    let mut merged = ws.data_repos_state.clone();
    for cfg in pds.effective_repos() {
        if !merged
            .iter()
            .any(|s| s.repo_id.eq_ignore_ascii_case(&cfg.repo_id))
        {
            merged.push(DataRepoRuntimeState {
                repo_id: cfg.repo_id.clone(),
                mount_path: cfg.effective_mount_path(),
                branch: cfg.effective_branch(),
                head_sha: None,
                dirty_count: 0,
                disk_used_mb: 0,
                archive_warning: None,
            });
        }
    }
    for res in results {
        if let Some(st) = merged
            .iter_mut()
            .find(|s| s.repo_id.eq_ignore_ascii_case(&res.repo_id))
        {
            if !res.mount_path.trim().is_empty() {
                st.mount_path = res.mount_path.clone();
            }
            if !res.branch.trim().is_empty() {
                st.branch = Some(res.branch.clone());
            }
            if !res.head_commit_sha.trim().is_empty() {
                st.head_sha = Some(res.head_commit_sha.clone());
            }
            st.dirty_count = res.dirty_count;
            st.archive_warning =
                taskflow_proto::resolve_repo_op_archive_warning(st.archive_warning.as_deref(), res);
        } else {
            merged.push(DataRepoRuntimeState {
                repo_id: res.repo_id.clone(),
                mount_path: res.mount_path.clone(),
                branch: (!res.branch.trim().is_empty()).then(|| res.branch.clone()),
                head_sha: (!res.head_commit_sha.trim().is_empty())
                    .then(|| res.head_commit_sha.clone()),
                dirty_count: res.dirty_count,
                disk_used_mb: 0,
                archive_warning: taskflow_proto::resolve_repo_op_archive_warning(None, res),
            });
        }
    }
    let total_dirty = merged
        .iter()
        .fold(0u32, |acc, s| acc.saturating_add(s.dirty_count));
    (merged, total_dirty)
}

async fn post_push_workspace_data_repo(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<Value>>,
) -> Result<Json<PushDataRepoResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    let Some(pds) = ws.process_data_store.clone().filter(|p| p.enabled) else {
        return Err(TaskFlowError::InvalidRequest(
            "process_data_store is not enabled on workspace".into(),
        )
        .into());
    };
    let repo_id = body
        .as_ref()
        .and_then(|v| v.get("repo_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if pds.is_multi_repo() {
        let repos = pds.effective_repos();
        if let Some(ref rid) = repo_id {
            let Some(target) = repos.iter().find(|r| r.repo_id.eq_ignore_ascii_case(rid)) else {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "unknown repo_id '{rid}' in process_data_store"
                ))
                .into());
            };
            if target.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "READ_ONLY_REPO_PUSH_FORBIDDEN: sub-repo '{}' is configured READ_ONLY_PULL",
                    target.repo_id
                ))
                .into());
            }
        } else if repos
            .iter()
            .all(|r| r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull)
        {
            return Err(TaskFlowError::InvalidRequest(
                "READ_ONLY_REPO_PUSH_FORBIDDEN: all configured sub-repos are READ_ONLY_PULL".into(),
            )
            .into());
        }
    } else {
        if let Some(ref rid) = repo_id
            && !rid.eq_ignore_ascii_case("default")
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "unknown repo_id '{rid}' for SINGLE_ROOT process_data_store"
            ))
            .into());
        }
        if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
            return Err(TaskFlowError::InvalidRequest(
                "READ_ONLY_REPO_PUSH_FORBIDDEN: workspace process_data_store is configured READ_ONLY_PULL"
                    .into(),
            )
            .into());
        }
    }
    if !can_live {
        return Err(TaskFlowError::Conflict(
            "workspace is not bound to an online healthy non-migrating node".into(),
        )
        .into());
    }
    let Some(ref n) = node else {
        return Err(TaskFlowError::Conflict("workspace node unavailable".into()).into());
    };
    let msg = body
        .as_ref()
        .and_then(|v| {
            v.get("message")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    v.get("commit_message")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
        })
        .map(str::to_string);
    let resolved_pds = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        crate::resource_sync::resolve_workspace_pds_for_agent(&lease, Some(&pds))
            .await
            .unwrap_or_else(|| pds.clone())
    };
    let agent_req = PushDataRepoRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        process_data_store: resolved_pds,
        message: msg,
        repo_id: repo_id.clone(),
        enforce_sync_policy: false,
    };
    let url_path = format!("/agent/v1/workspaces/{}/data-repo/push", ws.workspace_id);
    let resp = s
        .transport
        .post_json(&n.node.node_id, &url_path, &agent_req, None)
        .await
        .map_err(|e| e.into_taskflow_error("agent data-repo/push failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read data-repo/push response: {e}")))?;
    if !status.is_success() {
        return Err(decode_agent_err(status, &bytes).await);
    }
    let parsed = serde_json::from_slice::<PushDataRepoResponse>(&bytes)
        .map_err(|e| TaskFlowError::Internal(format!("decode data-repo/push response: {e}")))?;

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if pds.is_multi_repo() && !parsed.results.is_empty() {
        let (merged_states, total_dirty) =
            merge_data_repo_op_results_into_states(&ws, &pds, &parsed.results);
        let primary_id = primary_repo_of(&pds).map(|r| r.repo_id);
        let primary_st = primary_id
            .as_deref()
            .and_then(|pid| {
                merged_states
                    .iter()
                    .find(|s| s.repo_id.eq_ignore_ascii_case(pid))
            })
            .or_else(|| merged_states.first());
        let primary_br = primary_st
            .and_then(|s| s.branch.as_deref())
            .or((!parsed.data_repo_branch.is_empty()).then_some(parsed.data_repo_branch.as_str()));
        let primary_sha = primary_st
            .and_then(|s| s.head_sha.as_deref())
            .or((!parsed.head_commit_sha.is_empty()).then_some(parsed.head_commit_sha.as_str()));
        let _ = lease
            .update_workspace_data_repos_state(
                &ws.workspace_id,
                None,
                primary_br,
                primary_sha,
                total_dirty,
                ws.data_disk_used_mb,
                Some(&merged_states),
            )
            .await;
    } else {
        let _ = lease
            .update_workspace_data_repo_state(
                &ws.workspace_id,
                None,
                Some(&parsed.data_repo_branch),
                (!parsed.head_commit_sha.is_empty()).then_some(parsed.head_commit_sha.as_str()),
                parsed.dirty_count,
                ws.data_disk_used_mb,
            )
            .await;
    }
    let _ = lease
        .update_workspace_harvest_audit(&ws.workspace_id, None)
        .await;

    Ok(Json(parsed))
}

async fn post_refresh_workspace_data_repo(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<Value>>,
) -> Result<Json<RefreshDataRepoResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    let Some(pds) = ws.process_data_store.clone().filter(|p| p.enabled) else {
        return Err(TaskFlowError::InvalidRequest(
            "process_data_store is not enabled on workspace".into(),
        )
        .into());
    };
    let repo_id = body
        .as_ref()
        .and_then(|v| v.get("repo_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref rid) = repo_id {
        if pds.is_multi_repo() {
            if !pds
                .effective_repos()
                .iter()
                .any(|r| r.repo_id.eq_ignore_ascii_case(rid))
            {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "unknown repo_id '{rid}' in process_data_store"
                ))
                .into());
            }
        } else if !rid.eq_ignore_ascii_case("default") {
            return Err(TaskFlowError::InvalidRequest(format!(
                "unknown repo_id '{rid}' for SINGLE_ROOT process_data_store"
            ))
            .into());
        }
    }
    if !can_live {
        return Err(TaskFlowError::Conflict(
            "workspace is not bound to an online healthy non-migrating node".into(),
        )
        .into());
    }
    let Some(ref n) = node else {
        return Err(TaskFlowError::Conflict("workspace node unavailable".into()).into());
    };
    let resolved_pds = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        crate::resource_sync::resolve_workspace_pds_for_agent(&lease, Some(&pds))
            .await
            .unwrap_or_else(|| pds.clone())
    };
    let agent_req = RefreshDataRepoRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        process_data_store: resolved_pds,
        repo_id: repo_id.clone(),
    };
    let url_path = format!("/agent/v1/workspaces/{}/data-repo/refresh", ws.workspace_id);
    let resp = s
        .transport
        .post_json(&n.node.node_id, &url_path, &agent_req, None)
        .await
        .map_err(|e| e.into_taskflow_error("agent data-repo/refresh failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read data-repo/refresh response: {e}")))?;
    if !status.is_success() {
        return Err(decode_agent_err(status, &bytes).await);
    }
    let parsed = serde_json::from_slice::<RefreshDataRepoResponse>(&bytes)
        .map_err(|e| TaskFlowError::Internal(format!("decode data-repo/refresh response: {e}")))?;

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if pds.is_multi_repo() && !parsed.results.is_empty() {
        let (merged_states, total_dirty) =
            merge_data_repo_op_results_into_states(&ws, &pds, &parsed.results);
        let primary_id = primary_repo_of(&pds).map(|r| r.repo_id);
        let primary_st = primary_id
            .as_deref()
            .and_then(|pid| {
                merged_states
                    .iter()
                    .find(|s| s.repo_id.eq_ignore_ascii_case(pid))
            })
            .or_else(|| merged_states.first());
        let primary_br = primary_st
            .and_then(|s| s.branch.as_deref())
            .or((!parsed.data_repo_branch.is_empty()).then_some(parsed.data_repo_branch.as_str()));
        let primary_sha = primary_st
            .and_then(|s| s.head_sha.as_deref())
            .or((!parsed.head_commit_sha.is_empty()).then_some(parsed.head_commit_sha.as_str()));
        let _ = lease
            .update_workspace_data_repos_state(
                &ws.workspace_id,
                None,
                primary_br,
                primary_sha,
                total_dirty,
                ws.data_disk_used_mb,
                Some(&merged_states),
            )
            .await;
    } else {
        let _ = lease
            .update_workspace_data_repo_state(
                &ws.workspace_id,
                None,
                Some(&parsed.data_repo_branch),
                (!parsed.head_commit_sha.is_empty()).then_some(parsed.head_commit_sha.as_str()),
                parsed.dirty_count,
                ws.data_disk_used_mb,
            )
            .await;
    }
    let _ = lease
        .update_workspace_harvest_audit(&ws.workspace_id, None)
        .await;

    Ok(Json(parsed))
}

async fn get_workspace_tmp_stats(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<WorkspaceTmpStatsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    if !can_live {
        return Err(TaskFlowError::Conflict(
            "workspace is not bound to an online healthy non-migrating node".into(),
        )
        .into());
    }
    let Some(ref n) = node else {
        return Err(TaskFlowError::Conflict("workspace node unavailable".into()).into());
    };
    let url_path = format!("/agent/v1/workspaces/{}/tmp/stats", ws.workspace_id);
    let resp = s
        .transport
        .get(
            &n.node.node_id,
            &url_path,
            &[("work_dir", ws.work_dir.as_str())],
            None,
        )
        .await
        .map_err(|e| e.into_taskflow_error("agent tmp/stats failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read tmp/stats response: {e}")))?;
    if !status.is_success() {
        return Err(decode_agent_err(status, &bytes).await);
    }
    let parsed = serde_json::from_slice::<WorkspaceTmpStatsResponse>(&bytes)
        .map_err(|e| TaskFlowError::Internal(format!("decode tmp/stats response: {e}")))?;
    Ok(Json(parsed))
}

#[derive(Debug, Clone, Default, Deserialize)]
struct CleanTmpQuery {
    #[serde(default)]
    include_caches: bool,
}

async fn post_acknowledge_task_item_outcome(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, item_id)): Path<(String, String)>,
    Json(req): Json<taskflow_proto::AcknowledgeItemOutcomeRequest>,
) -> Result<Json<TaskItem>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s.repo_handle.acquire().map_err(map_hub_err)?;
    let updated = lease
        .acknowledge_task_item_outcome(
            &ws_id,
            &item_id,
            req.superseded_by_item_id.as_deref(),
            req.note.as_deref(),
        )
        .await?;
    Ok(Json(updated))
}

async fn post_clean_workspace_tmp(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<CleanTmpQuery>,
) -> Result<Json<CleanWorkspaceTmpResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    if !can_live {
        return Err(TaskFlowError::Conflict(
            "workspace is not bound to an online healthy non-migrating node".into(),
        )
        .into());
    }
    let Some(ref n) = node else {
        return Err(TaskFlowError::Conflict("workspace node unavailable".into()).into());
    };
    let url_path = format!("/agent/v1/workspaces/{}/tmp/clean", ws.workspace_id);
    let mut query_pairs = vec![("work_dir", ws.work_dir.as_str())];
    if q.include_caches {
        query_pairs.push(("include_caches", "true"));
    }
    let resp = s
        .transport
        .send_request(
            &n.node.node_id,
            reqwest::Method::POST,
            &url_path,
            &query_pairs,
            &[],
            Bytes::new(),
            None,
            false,
        )
        .await
        .map_err(|e| e.into_taskflow_error("agent tmp/clean failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read tmp/clean response: {e}")))?;
    if !status.is_success() {
        return Err(decode_agent_err(status, &bytes).await);
    }
    let parsed = serde_json::from_slice::<CleanWorkspaceTmpResponse>(&bytes)
        .map_err(|e| TaskFlowError::Internal(format!("decode tmp/clean response: {e}")))?;
    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .merge_workspace_diagnostic_snapshot(
                &ws.workspace_id,
                Some(parsed.remaining_bytes),
                None,
                None,
            )
            .await;
        let _ = lease
            .update_workspace_harvest_audit(&ws.workspace_id, None)
            .await;
    }
    Ok(Json(parsed))
}

fn normalize_validated_commit_sha(raw: Option<&str>) -> Result<Option<String>, AppHttpError> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if !(7..=40).contains(&val.len()) || !val.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(TaskFlowError::InvalidRequest(
            "commit_sha must be 7-40 ASCII hexadecimal characters".into(),
        )
        .into());
    }
    Ok(Some(val.to_ascii_lowercase()))
}

pub(crate) fn is_valid_release_tag_token(val: &str) -> bool {
    taskflow_proto::is_valid_release_tag_token(val)
}

fn normalize_validated_release_tag(raw: Option<&str>) -> Result<Option<String>, AppHttpError> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if !is_valid_release_tag_token(val) {
        return Err(TaskFlowError::InvalidRequest(
            "release_tag contains unsupported or unsafe characters".into(),
        )
        .into());
    }
    Ok(Some(val.to_string()))
}

async fn post_sync_workspace_delivery_state(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<SyncDeliveryStateRequest>,
) -> Result<Json<SyncDeliveryStateResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let mut commit_sha = normalize_validated_commit_sha(req.commit_sha.as_deref())?;
    let mut commit_shas: BTreeMap<String, String> = BTreeMap::new();
    for (raw_k, raw_v) in req.commit_shas {
        let k = raw_k.trim().to_string();
        if k.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "commit_shas contains empty repo_id key".into(),
            )
            .into());
        }
        if let Some(clean_sha) = normalize_validated_commit_sha(Some(raw_v.as_str()))? {
            commit_shas.insert(k, clean_sha);
        }
    }
    let release_tag = normalize_validated_release_tag(req.release_tag.as_deref())?;
    if commit_sha.is_none() && commit_shas.is_empty() && release_tag.is_none() {
        return Err(TaskFlowError::InvalidRequest(
            "at least one of commit_sha, commit_shas, or release_tag must be provided".into(),
        )
        .into());
    }
    let note_checked = req
        .note
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.chars().count() > 500 {
                Err(AppHttpError(TaskFlowError::InvalidRequest(
                    "note exceeds 500 characters".into(),
                )))
            } else {
                Ok(s.to_string())
            }
        })
        .transpose()?;

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    let commit_shas = if let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled)
        && !commit_shas.is_empty()
    {
        let active_repos = pds.effective_repos();
        let mut canonical = BTreeMap::new();
        for (raw_key, sha) in &commit_shas {
            let trimmed_key = raw_key.trim();
            let Some(repo) = active_repos
                .iter()
                .find(|r| r.repo_id.eq_ignore_ascii_case(trimmed_key))
            else {
                let disabled_hit = pds.is_multi_repo()
                    && pds
                        .repos
                        .iter()
                        .any(|r| !r.enabled && r.repo_id.eq_ignore_ascii_case(trimmed_key));
                let detail = if disabled_hit {
                    format!(
                        "repository '{trimmed_key}' in commit_shas is disabled in process_data_store"
                    )
                } else if pds.is_multi_repo() {
                    format!(
                        "unknown repository '{trimmed_key}' in commit_shas (not configured in process_data_store.repos)"
                    )
                } else {
                    format!(
                        "invalid repository '{trimmed_key}' in commit_shas for SINGLE_ROOT workspace (expected 'default')"
                    )
                };
                return Err(TaskFlowError::InvalidRequest(detail).into());
            };
            if repo.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "READ_ONLY_PULL repository '{}' cannot be recorded in commit_shas",
                    repo.repo_id
                ))
                .into());
            }
            if canonical.contains_key(&repo.repo_id) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "duplicate repository key '{}' in commit_shas",
                    repo.repo_id
                ))
                .into());
            }
            canonical.insert(repo.repo_id.clone(), sha.clone());
        }
        canonical
    } else {
        commit_shas
    };
    if commit_sha.is_none() && !commit_shas.is_empty() {
        commit_sha = ws
            .process_data_store
            .as_ref()
            .and_then(primary_repo_of)
            .and_then(|pr| {
                commit_shas
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(&pr.repo_id))
                    .map(|(_, v)| v.clone())
            })
            .or_else(|| commit_shas.values().next().cloned());
    }

    let target_ids: Vec<String> = match req.draft_ids {
        Some(ids) => {
            let mut dedup = Vec::new();
            for raw_id in ids {
                let id = raw_id.trim().to_string();
                if !id.is_empty() && !dedup.contains(&id) {
                    dedup.push(id);
                }
            }
            if dedup.is_empty() {
                return Err(TaskFlowError::InvalidRequest(
                    "draft_ids cannot be empty when specified".into(),
                )
                .into());
            }
            let matched = lease
                .list_workspace_drafts_for_delivery_sync(&ws_id, Some(&dedup))
                .await?;
            let matched_ids: Vec<String> = matched.into_iter().map(|d| d.draft_id).collect();
            let invalid_ids: Vec<&str> = dedup
                .iter()
                .filter(|id| !matched_ids.contains(id))
                .map(String::as_str)
                .collect();
            if !invalid_ids.is_empty() {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "draft_ids contain unknown, cross-workspace, or non-dispatched/completed drafts for workspace '{ws_id}': {}",
                    invalid_ids.join(", ")
                ))
                .into());
            }
            matched_ids
        }
        None => {
            let items = lease.list_workspace_items(&ws_id).await.unwrap_or_default();
            let tasks = lease.list_work_tasks(&ws_id).await.unwrap_or_default();
            let pds_enabled = ws.process_data_store.as_ref().is_some_and(|p| p.enabled);
            let mut eff_heads_map: BTreeMap<String, String> = BTreeMap::new();
            let mut writable_dirty = ws.data_repo_dirty_count > 0;
            if let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) {
                if pds.is_multi_repo() {
                    writable_dirty = false;
                    for r in pds.effective_repos() {
                        if r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                            continue;
                        }
                        if let Some(st) = ws
                            .data_repos_state
                            .iter()
                            .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id))
                        {
                            if st.dirty_count > 0 {
                                writable_dirty = true;
                            }
                            if let Some(ref sha) = st.head_sha
                                && !sha.trim().is_empty()
                            {
                                eff_heads_map.insert(r.repo_id, sha.clone());
                            }
                        }
                    }
                } else if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    writable_dirty = false;
                }
            }
            let single_root_writable = pds_enabled
                && ws.process_data_store.as_ref().is_some_and(|p| {
                    p.is_multi_repo() || p.sync_policy != DataRepoSyncPolicy::ReadOnlyPull
                });
            let eff_head = single_root_writable
                .then_some(ws.data_repo_head_sha.as_deref())
                .flatten();
            let ro_repo_ids = readonly_data_repo_ids(&ws);
            lease
                .list_workspace_drafts_for_delivery_sync(&ws_id, None)
                .await?
                .into_iter()
                .filter(|d| {
                    (d.status == taskflow_proto::DraftStatus::Dispatched
                        && is_dispatched_draft_awaiting_review(d, &items, &tasks)
                        && draft_has_unsynced_data_delivery(
                            d,
                            eff_head,
                            &eff_heads_map,
                            writable_dirty,
                        ))
                        || (req.include_completed
                            && (eff_head.is_some() || !eff_heads_map.is_empty())
                            && completed_draft_has_unsynced_own_data_delivery(
                                d,
                                &items,
                                &ro_repo_ids,
                            ))
                })
                .map(|d| d.draft_id)
                .collect()
        }
    };

    if target_ids.is_empty() {
        return Ok(Json(SyncDeliveryStateResponse {
            workspace_id: ws_id,
            updated_draft_ids: Vec::new(),
            flushed_draft_md_ids: Vec::new(),
            deferred_draft_md_flush: false,
            commit_sha,
            commit_shas,
            release_tag,
            synced_at: chrono::Utc::now().to_rfc3339(),
        }));
    }

    let draft_guards =
        crate::draft_http::acquire_sorted_draft_guards(s.dispatching_drafts.clone(), &target_ids)
            .await?;
    let h = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_FLUSH_DELIVERY_MD,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceFlushDeliveryMdMsg {
            workspace_id: ws_id.clone(),
            draft_ids: Some(target_ids),
            mutation: Some(DeliveryStateMutation {
                commit_sha: commit_sha.clone(),
                commit_shas: commit_shas.clone(),
                release_tag: release_tag.clone(),
                note: note_checked,
                only_if_unbound: false,
                expected_item_id: None,
                expected_followup_count: None,
                expected_reopen_count: None,
            }),
        },
        MessageOptions {
            lane_key: Some(format!("delivery-flush:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = h.wait(Duration::from_secs(30)).await.map_err(map_hub_err)?;
    let res: WorkspaceFlushDeliveryMdResult = decode_reply(reply)?;
    drop(draft_guards);

    Ok(Json(SyncDeliveryStateResponse {
        workspace_id: ws_id,
        updated_draft_ids: res.updated_ids,
        flushed_draft_md_ids: res.flushed_ids,
        deferred_draft_md_flush: res.deferred,
        commit_sha,
        commit_shas,
        release_tag,
        synced_at: chrono::Utc::now().to_rfc3339(),
    }))
}

fn escalate_audit_level(current: &mut HarvestAuditLevel, target: HarvestAuditLevel) {
    match (*current, target) {
        (_, HarvestAuditLevel::Drift) => *current = HarvestAuditLevel::Drift,
        (HarvestAuditLevel::Healthy, HarvestAuditLevel::Attention) => {
            *current = HarvestAuditLevel::Attention
        }
        _ => {}
    }
}

fn is_dispatched_draft_awaiting_review(
    d: &taskflow_proto::DraftEntry,
    items: &[taskflow_proto::TaskItem],
    tasks: &[taskflow_proto::WorkTask],
) -> bool {
    let task_id = d
        .dispatched_task_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(tid) = task_id
        && !tasks.iter().any(|t| t.task_id == tid)
    {
        return false;
    }
    if let Some(iid) = d
        .dispatched_item_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return items.iter().find(|it| it.item_id == iid).is_some_and(|it| {
            it.status == TaskItemStatus::Completed
                || (it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent
                    && it.status == TaskItemStatus::SessionIdle
                    && (it.is_multiturn_acp() || it.structured_outcome.is_some()))
        });
    }
    if let Some(tid) = task_id {
        return tasks
            .iter()
            .find(|t| t.task_id == tid)
            .is_some_and(|t| t.status == taskflow_proto::TaskStatus::Completed);
    }
    false
}

fn is_dispatched_draft_attention(
    d: &taskflow_proto::DraftEntry,
    items: &[taskflow_proto::TaskItem],
    tasks: &[taskflow_proto::WorkTask],
) -> bool {
    let task_id = d
        .dispatched_task_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(tid) = task_id
        && !tasks.iter().any(|t| t.task_id == tid)
    {
        return true;
    }
    if let Some(iid) = d
        .dispatched_item_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return match items.iter().find(|it| it.item_id == iid) {
            None => true,
            Some(it) => matches!(
                it.status,
                TaskItemStatus::Failed | TaskItemStatus::AwaitingInput
            ),
        };
    }
    if let Some(tid) = task_id {
        return tasks.iter().find(|t| t.task_id == tid).is_some_and(|t| {
            matches!(
                t.status,
                taskflow_proto::TaskStatus::Failed | taskflow_proto::TaskStatus::AwaitingInput
            )
        });
    }
    false
}

fn draft_has_unsynced_data_delivery(
    d: &taskflow_proto::DraftEntry,
    effective_data_head: Option<&str>,
    effective_data_heads: &BTreeMap<String, String>,
    live_data_dirty: bool,
) -> bool {
    let has_commit = d
        .delivered_commit_sha
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    let has_commits_map = !d.delivered_commits.is_empty();
    let has_tag = d
        .delivered_release_tag
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    if has_commit || has_commits_map || has_tag {
        return false;
    }
    if !effective_data_heads.is_empty() {
        if live_data_dirty {
            return true;
        }
        return effective_data_heads.iter().any(|(rid, cur_sha)| {
            match d
                .dispatched_data_repo_heads
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(rid))
                .map(|(_, v)| v.trim())
                .filter(|s| !s.is_empty())
            {
                Some(base_sha) => !same_git_commit_sha(base_sha, cur_sha),
                None => true,
            }
        });
    }
    let Some(cur_head) = effective_data_head.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    if live_data_dirty {
        return true;
    }
    if let Some(base_sha) = d
        .dispatched_data_repo_head_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return !same_git_commit_sha(base_sha, cur_head);
    }
    true
}

pub(crate) fn same_git_commit_sha(a: &str, b: &str) -> bool {
    let a = a.trim().to_ascii_lowercase();
    let b = b.trim().to_ascii_lowercase();
    if a.is_empty() || b.is_empty() {
        return false;
    }
    if a == b {
        return true;
    }
    a.len().min(b.len()) >= 7
        && a.chars().all(|c| c.is_ascii_hexdigit())
        && b.chars().all(|c| c.is_ascii_hexdigit())
        && (a.starts_with(&b) || b.starts_with(&a))
}

pub(crate) fn is_non_placeholder_delivery_token(val: &str) -> bool {
    let low = val.trim().to_ascii_lowercase();
    !low.is_empty()
        && !matches!(
            low.as_str(),
            "none" | "n/a" | "null" | "-" | "无" | "暂无" | "unchanged"
        )
}

pub(crate) fn is_non_placeholder_release_tag(val: &str) -> bool {
    taskflow_proto::is_non_placeholder_release_tag(val)
}

pub(crate) fn readonly_data_repo_ids(ws: &Workspace) -> std::collections::HashSet<String> {
    ws.process_data_store
        .as_ref()
        .filter(|p| p.enabled && p.is_multi_repo())
        .map(|p| {
            p.effective_repos()
                .into_iter()
                .filter(|r| r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull)
                .map(|r| r.repo_id.to_ascii_lowercase())
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn writable_data_repo_heads_from_workspace<'a>(
    ws: &'a Workspace,
    override_states: Option<&'a [taskflow_proto::DataRepoRuntimeState]>,
) -> (Option<&'a str>, BTreeMap<String, String>) {
    let primary_sha = ws
        .data_repo_head_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut heads_map = BTreeMap::new();
    let is_multi = ws
        .process_data_store
        .as_ref()
        .is_some_and(|p| p.enabled && p.is_multi_repo());
    if !is_multi {
        return (primary_sha, heads_map);
    }
    let readonly_ids = readonly_data_repo_ids(ws);
    let states = override_states
        .filter(|s| !s.is_empty())
        .unwrap_or(&ws.data_repos_state);
    for st in states {
        let rid_low = st.repo_id.trim().to_ascii_lowercase();
        if rid_low.is_empty() || readonly_ids.contains(&rid_low) {
            continue;
        }
        if let Some(sha) = st
            .head_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            heads_map.insert(st.repo_id.clone(), sha.to_string());
        }
    }
    (primary_sha, heads_map)
}

fn completed_draft_has_unsynced_own_data_delivery(
    d: &taskflow_proto::DraftEntry,
    items: &[taskflow_proto::TaskItem],
    readonly_repo_ids: &std::collections::HashSet<String>,
) -> bool {
    let empty_tags = std::collections::HashSet::new();
    completed_draft_has_unsynced_own_data_delivery_with_prior_tags(
        d,
        items,
        readonly_repo_ids,
        &empty_tags,
    )
}

fn completed_draft_has_unsynced_own_data_delivery_with_prior_tags(
    d: &taskflow_proto::DraftEntry,
    items: &[taskflow_proto::TaskItem],
    readonly_repo_ids: &std::collections::HashSet<String>,
    prior_released_tags: &std::collections::HashSet<String>,
) -> bool {
    if d.status != taskflow_proto::DraftStatus::Completed {
        return false;
    }
    if d.delivered_commit_sha
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        || !d.delivered_commits.is_empty()
        || d.delivered_release_tag
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    {
        return false;
    }
    let base_sha_opt = d
        .dispatched_data_repo_head_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if base_sha_opt.is_none() && d.dispatched_data_repo_heads.is_empty() {
        return false;
    }
    let matches_draft = |it: &taskflow_proto::TaskItem| -> bool {
        if d.dispatched_item_id
            .as_deref()
            .is_some_and(|iid| !iid.is_empty() && iid == it.item_id)
        {
            return true;
        }
        d.dispatched_mode != Some(taskflow_proto::DraftDispatchMode::AcpTurn)
            && d.dispatched_task_id
                .as_deref()
                .is_some_and(|tid| !tid.is_empty() && tid == it.task_id)
    };
    let head_advanced_for = |rid: &str, sha: &str| -> bool {
        if readonly_repo_ids.contains(&rid.trim().to_ascii_lowercase()) {
            return false;
        }
        if let Some((_, b)) = d
            .dispatched_data_repo_heads
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(rid))
        {
            return !same_git_commit_sha(b, sha);
        }
        if d.dispatched_data_repo_heads.is_empty()
            && let Some(base_sha) = base_sha_opt
        {
            return !same_git_commit_sha(base_sha, sha);
        }
        true
    };
    items.iter().filter(|it| matches_draft(it)).any(|it| {
        let outcome_advanced = base_sha_opt.is_some_and(|base_sha| {
            it.structured_outcome
                .as_ref()
                .and_then(|v| v.get("data_repo_head_sha"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|sha| !same_git_commit_sha(sha, base_sha))
        });
        let snapshot_array_advanced = it
            .structured_outcome
            .as_ref()
            .and_then(|v| v.get("data_repos_snapshot"))
            .and_then(|v| v.as_array())
            .is_some_and(|arr| {
                arr.iter().any(|entry| {
                    let rid = entry
                        .get("repo_id")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .unwrap_or("");
                    let sha = entry
                        .get("head_sha")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .unwrap_or("");
                    !rid.is_empty() && !sha.is_empty() && head_advanced_for(rid, sha)
                })
            });
        let multi_outcome_advanced = snapshot_array_advanced
            || it
                .structured_outcome
                .as_ref()
                .and_then(|v| v.get("data_repo_heads"))
                .and_then(|v| v.as_object())
                .is_some_and(|obj| {
                    obj.iter().any(|(rid, val)| {
                        val.as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .is_some_and(|sha| head_advanced_for(rid, sha))
                    })
                });
        let harvest_delivery = it.turn_harvest.as_ref().is_some_and(|th| {
            let is_research_only =
                th.change_kind == Some(taskflow_proto::TurnChangeKind::ResearchQa);
            let single_commit_advanced = base_sha_opt.is_some_and(|base_sha| {
                th.deliverables
                    .data_repo_commit
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| is_non_placeholder_delivery_token(s))
                    .is_some_and(|sha| !same_git_commit_sha(sha, base_sha))
            });
            let multi_commit_advanced =
                th.deliverables.data_repo_commits.iter().any(|(rid, sha)| {
                    let s = sha.trim();
                    is_non_placeholder_delivery_token(s) && head_advanced_for(rid, s)
                });
            let tag_delivery = !is_research_only
                && th
                    .deliverables
                    .release_tag
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|tag| {
                        is_non_placeholder_release_tag(tag)
                            && !prior_released_tags.contains(&tag.to_ascii_lowercase())
                    });
            single_commit_advanced || multi_commit_advanced || tag_delivery
        });
        outcome_advanced || multi_outcome_advanced || harvest_delivery
    })
}

#[cfg(test)]
fn evaluate_outcome_integrity_check(
    items: &[taskflow_proto::TaskItem],
    p2_as_info: bool,
    level: &mut HarvestAuditLevel,
) -> HarvestAuditCheckItem {
    evaluate_outcome_integrity_check_with_drafts_and_subs(items, &[], &[], p2_as_info, level)
}

fn evaluate_outcome_integrity_check_with_drafts_and_subs(
    items: &[taskflow_proto::TaskItem],
    ws_drafts: &[taskflow_proto::DraftEntry],
    managed_subsessions: &[taskflow_proto::WorkspaceManagedSubsession],
    p2_as_info: bool,
    level: &mut HarvestAuditLevel,
) -> HarvestAuditCheckItem {
    let completed_draft_item_ids: std::collections::HashSet<&str> = ws_drafts
        .iter()
        .filter(|d| d.status == taskflow_proto::DraftStatus::Completed)
        .filter_map(|d| d.dispatched_item_id.as_deref())
        .collect();
    let item_by_id: std::collections::HashMap<&str, &taskflow_proto::TaskItem> =
        items.iter().map(|it| (it.item_id.as_str(), it)).collect();
    let clean_draft_item_ids: std::collections::HashSet<&str> = ws_drafts
        .iter()
        .filter_map(|d| {
            let iid = d.dispatched_item_id.as_deref()?;
            let it = item_by_id.get(iid)?;
            let th = it.turn_harvest.as_ref()?;
            let ga = taskflow_proto::reconcile_harvest_goal_alignment(
                th.goal_alignment.as_deref(),
                th.review_verdict.as_deref(),
                th.severity_counts,
            )
            .unwrap_or_default();
            let sev_bad = th.severity_counts.is_some_and(|c| c.p0 > 0 || c.p1 > 0);
            if matches!(ga.as_str(), "PASS" | "INTENTIONAL_CHANGE") && !sev_bad {
                Some(iid)
            } else {
                None
            }
        })
        .collect();
    let mut superseded_draft_map: std::collections::HashMap<&str, &str> =
        std::collections::HashMap::new();
    for d in ws_drafts {
        if let Some(clean_iid) = d
            .dispatched_item_id
            .as_deref()
            .filter(|iid| clean_draft_item_ids.contains(iid))
        {
            for hist_iid in d
                .dispatch_history
                .iter()
                .filter_map(|h| h.from_item_id.as_deref())
            {
                superseded_draft_map.insert(hist_iid, clean_iid);
            }
        } else if d.status == taskflow_proto::DraftStatus::Completed {
            for hist_iid in d
                .dispatch_history
                .iter()
                .filter_map(|h| h.from_item_id.as_deref())
            {
                superseded_draft_map.insert(hist_iid, "");
            }
        }
    }
    let mut superseded_count = 0usize;
    let mut latest_by_task: std::collections::HashMap<&str, &taskflow_proto::TaskItem> =
        std::collections::HashMap::new();
    // Tracks any newer structured/active item (including active multi-turn Running/AwaitingInput
    // or a newer PARTIAL/open_items turn) so legacy pre-v2.5 items lacking outcome/harvest do not
    // resurface as zombie DRIFT when the task has clearly moved on.
    let mut latest_successor_by_task: std::collections::HashMap<&str, &taskflow_proto::TaskItem> =
        std::collections::HashMap::new();
    for it in items {
        if it.turn_harvest.is_none()
            && crate::subsession_lifecycle::is_session_lifecycle_close_outcome(
                it.structured_outcome.as_ref(),
            )
        {
            continue;
        }
        let eligible_done_or_idle = it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent
            && (it.status == TaskItemStatus::Completed
                || (it.status == TaskItemStatus::SessionIdle && it.is_multiturn_acp()));
        if eligible_done_or_idle {
            latest_by_task
                .entry(it.task_id.as_str())
                .and_modify(|cur| {
                    if (it.updated_at.as_str(), it.step_index, it.item_id.as_str())
                        > (
                            cur.updated_at.as_str(),
                            cur.step_index,
                            cur.item_id.as_str(),
                        )
                    {
                        *cur = it;
                    }
                })
                .or_insert(it);
        }
        let eligible_successor = it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent
            && ((it.status == TaskItemStatus::Completed && it.turn_harvest.is_some())
                || (it.is_multiturn_acp()
                    && it.status == TaskItemStatus::SessionIdle
                    && it.turn_harvest.is_some())
                || matches!(
                    it.status,
                    TaskItemStatus::Running | TaskItemStatus::AwaitingInput
                ));
        if eligible_successor {
            latest_successor_by_task
                .entry(it.task_id.as_str())
                .and_modify(|cur| {
                    if (it.updated_at.as_str(), it.step_index, it.item_id.as_str())
                        > (
                            cur.updated_at.as_str(),
                            cur.step_index,
                            cur.item_id.as_str(),
                        )
                    {
                        *cur = it;
                    }
                })
                .or_insert(it);
        }
    }
    let superseded_task_ids: std::collections::HashSet<&str> = latest_by_task
        .iter()
        .filter_map(|(&tid, it)| {
            let th = it.turn_harvest.as_ref()?;
            let ga = taskflow_proto::reconcile_harvest_goal_alignment(
                th.goal_alignment.as_deref(),
                th.review_verdict.as_deref(),
                th.severity_counts,
            )
            .unwrap_or_default();
            let filtered_open = taskflow_proto::filter_harvest_open_items(
                th.open_items
                    .iter()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect(),
                p2_as_info,
                Some(ga.as_str()),
                th.review_verdict.as_deref(),
                th.severity_counts,
            );
            let has_open = !filtered_open.is_empty();
            let verdict_upper = th
                .review_verdict
                .as_deref()
                .map(|v| v.trim().to_ascii_uppercase());
            let verdict_blocked_or_fix =
                matches!(verdict_upper.as_deref(), Some("BLOCKED" | "NEEDS_FIX"));
            let sev_blocked = th.severity_counts.is_some_and(|c| c.p0 > 0 || c.p1 > 0);
            if !matches!(ga.as_str(), "PARTIAL" | "BLOCKED")
                && !verdict_blocked_or_fix
                && !sev_blocked
                && !has_open
            {
                Some(tid)
            } else {
                None
            }
        })
        .collect();
    let mut completed_with_gaps = Vec::new();
    let mut completed_missing_outcome = Vec::new();
    let mut completed_missing_harvest = Vec::new();
    let mut has_blocked = false;
    let mut recent_done_or_idle: Vec<_> = items
        .iter()
        .filter(|it| {
            if it.turn_harvest.is_none()
                && crate::subsession_lifecycle::is_session_lifecycle_close_outcome(
                    it.structured_outcome.as_ref(),
                )
            {
                return false;
            }
            (it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent
                || it.turn_harvest.is_some())
                && (it.status == TaskItemStatus::Completed
                    || (it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent
                        && it.status == TaskItemStatus::SessionIdle
                        && it.is_multiturn_acp()))
        })
        .collect();
    recent_done_or_idle.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| b.step_index.cmp(&a.step_index))
            .then_with(|| b.item_id.cmp(&a.item_id))
    });
    for it in recent_done_or_idle.into_iter().take(10) {
        let is_explicit_ack = it.outcome_acknowledged_at.is_some();
        let is_draft_superseded = completed_draft_item_ids.contains(it.item_id.as_str())
            || superseded_draft_map.contains_key(it.item_id.as_str());
        let is_superseded = is_explicit_ack
            || is_draft_superseded
            || (superseded_task_ids.contains(it.task_id.as_str())
                && latest_by_task
                    .get(it.task_id.as_str())
                    .is_some_and(|latest| {
                        (
                            latest.updated_at.as_str(),
                            latest.step_index,
                            latest.item_id.as_str(),
                        ) > (it.updated_at.as_str(), it.step_index, it.item_id.as_str())
                    }));
        if is_explicit_ack || is_draft_superseded {
            superseded_count += 1;
        }
        if let Some(ref th) = it.turn_harvest {
            let ga = taskflow_proto::reconcile_harvest_goal_alignment(
                th.goal_alignment.as_deref(),
                th.review_verdict.as_deref(),
                th.severity_counts,
            )
            .unwrap_or_default();
            let filtered_open = taskflow_proto::filter_harvest_open_items(
                th.open_items
                    .iter()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect(),
                p2_as_info,
                Some(ga.as_str()),
                th.review_verdict.as_deref(),
                th.severity_counts,
            );
            let open_count = filtered_open.len();
            let verdict_upper = th
                .review_verdict
                .as_deref()
                .map(|v| v.trim().to_ascii_uppercase());
            let verdict_blocked = verdict_upper.as_deref() == Some("BLOCKED");
            let verdict_needs_fix = verdict_upper.as_deref() == Some("NEEDS_FIX");
            let sev_blocked = th.severity_counts.is_some_and(|c| c.p0 > 0 || c.p1 > 0);
            let is_clean_delegation_yield = crate::draft_triage::is_main_session_item(it)
                && ga == "PARTIAL"
                && !verdict_blocked
                && !verdict_needs_fix
                && !sev_blocked
                && open_count == 0
                && crate::draft_triage::all_delegated_subsessions_valid(
                    &th.delegated_subsessions,
                    managed_subsessions,
                );
            if !is_superseded && (ga == "BLOCKED" || verdict_blocked) {
                has_blocked = true;
            }
            if !is_superseded
                && !is_clean_delegation_yield
                && (ga == "PARTIAL"
                    || ga == "BLOCKED"
                    || verdict_blocked
                    || verdict_needs_fix
                    || sev_blocked
                    || open_count > 0)
            {
                let effective_status = if !ga.is_empty() {
                    ga.as_str()
                } else {
                    verdict_upper.as_deref().unwrap_or("UNSET")
                };
                completed_with_gaps.push(format!(
                    "{} (goal_alignment={effective_status}, open_items={open_count})",
                    it.item_id,
                ));
            }
        } else if it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent {
            let is_legacy_superseded = is_superseded
                || latest_successor_by_task
                    .get(it.task_id.as_str())
                    .is_some_and(|succ| {
                        (
                            succ.updated_at.as_str(),
                            succ.step_index,
                            succ.item_id.as_str(),
                        ) > (it.updated_at.as_str(), it.step_index, it.item_id.as_str())
                    });
            if !is_legacy_superseded {
                if it.structured_outcome.is_none() {
                    completed_missing_outcome.push(it.item_id.clone());
                } else {
                    completed_missing_harvest.push(it.item_id.clone());
                }
            }
        }
    }
    if !completed_with_gaps.is_empty() || !completed_missing_outcome.is_empty() {
        escalate_audit_level(
            level,
            if has_blocked || !completed_missing_outcome.is_empty() {
                HarvestAuditLevel::Drift
            } else {
                HarvestAuditLevel::Attention
            },
        );
        let mut details = Vec::new();
        for iid in &completed_missing_outcome {
            details.push(format!("{iid} (missing structured_outcome)"));
        }
        details.extend(completed_with_gaps.clone());
        HarvestAuditCheckItem {
            key: "outcome_integrity".into(),
            title: "轮次交付汇总".into(),
            status: "WARN".into(),
            summary: format!(
                "发现 {} 个执行项缺少 outcome 或存在 PARTIAL/BLOCKED/未完项条目",
                completed_with_gaps.len() + completed_missing_outcome.len()
            ),
            details,
        }
    } else if !completed_missing_harvest.is_empty() {
        // Legacy pre-v2.5 items that still have structured_outcome and zero open gaps report INFO
        // for transparency without inflating the workspace badge into `待处理` (Attention).
        HarvestAuditCheckItem {
            key: "outcome_integrity".into(),
            title: "轮次交付汇总".into(),
            status: "INFO".into(),
            summary: format!(
                "{} 个历史 ACP 执行项缺少结构化交付汇总（TurnHarvest）记录（均有 outcome 留痕）",
                completed_missing_harvest.len()
            ),
            details: completed_missing_harvest,
        }
    } else {
        let sup_note = if superseded_count > 0 {
            format!("（已核销或被取代 {superseded_count} 项）")
        } else {
            String::new()
        };
        HarvestAuditCheckItem {
            key: "outcome_integrity".into(),
            title: "轮次交付汇总".into(),
            status: "OK".into(),
            summary: format!("近期已完成或挂起 ACP 执行项均已产出交付汇总且无未完项{sup_note}"),
            details: Vec::new(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn evaluate_draft_action_sync_check_with_readonly(
    ws_drafts: &[taskflow_proto::DraftEntry],
    items: &[taskflow_proto::TaskItem],
    tasks: &[taskflow_proto::WorkTask],
    effective_data_head: Option<&str>,
    effective_data_heads: &BTreeMap<String, String>,
    live_data_dirty: bool,
    readonly_repo_ids: &std::collections::HashSet<String>,
    level: &mut HarvestAuditLevel,
) -> (HarvestAuditCheckItem, u32, u32, Vec<String>) {
    let dispatched_drafts: Vec<_> = ws_drafts
        .iter()
        .filter(|d| d.status == taskflow_proto::DraftStatus::Dispatched)
        .collect();
    let pending_dispatched_drafts = dispatched_drafts.len() as u32;
    let awaiting_review_drafts = dispatched_drafts
        .iter()
        .filter(|d| is_dispatched_draft_awaiting_review(d, items, tasks))
        .count() as u32;
    let mut reclaim_failed = Vec::new();
    let mut reclaim_pending = Vec::new();
    let mut gaps_found = Vec::new();
    let mut attention_dispatched = Vec::new();
    let mut awaiting_delivery_sync = Vec::new();
    let mut pending_md_flush = Vec::new();
    let mut completed_unsynced_delivery = Vec::new();

    for d in ws_drafts {
        if d.delivery_md_pending {
            pending_md_flush.push(d.draft_id.clone());
        } else if effective_data_head.is_some() || !effective_data_heads.is_empty() {
            let prior_tags: std::collections::HashSet<String> = d
                .dispatched_at
                .as_deref()
                .map(|cur_disp| {
                    ws_drafts
                        .iter()
                        .filter(|other| other.draft_id != d.draft_id)
                        .filter_map(|other| {
                            let tag = other
                                .delivered_release_tag
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())?;
                            let bound_at = other
                                .completed_at
                                .as_deref()
                                .unwrap_or(other.updated_at.as_str());
                            (bound_at <= cur_disp).then(|| tag.to_ascii_lowercase())
                        })
                        .collect()
                })
                .unwrap_or_default();
            if completed_draft_has_unsynced_own_data_delivery_with_prior_tags(
                d,
                items,
                readonly_repo_ids,
                &prior_tags,
            ) {
                completed_unsynced_delivery.push(d.draft_id.clone());
            }
        }
    }

    for d in &dispatched_drafts {
        match d.subsession_reclaim_status {
            Some(taskflow_proto::SubsessionReclaimStatus::ReclaimFailed) => {
                reclaim_failed.push(d.draft_id.clone());
            }
            Some(
                taskflow_proto::SubsessionReclaimStatus::PendingMainReclaim
                | taskflow_proto::SubsessionReclaimStatus::MainReclaiming,
            ) => {
                reclaim_pending.push(d.draft_id.clone());
            }
            _ => {}
        }
        if is_dispatched_draft_attention(d, items, tasks) {
            attention_dispatched.push(d.draft_id.clone());
        }
        if d.last_review_status.as_deref() == Some("GAPS_FOUND") {
            gaps_found.push(d.draft_id.clone());
        } else if is_dispatched_draft_awaiting_review(d, items, tasks)
            && draft_has_unsynced_data_delivery(
                d,
                effective_data_head,
                effective_data_heads,
                live_data_dirty,
            )
        {
            awaiting_delivery_sync.push(d.draft_id.clone());
        }
    }

    let check = if !reclaim_failed.is_empty()
        || !gaps_found.is_empty()
        || !attention_dispatched.is_empty()
    {
        escalate_audit_level(
            level,
            if !reclaim_failed.is_empty() {
                HarvestAuditLevel::Drift
            } else {
                HarvestAuditLevel::Attention
            },
        );
        let mut details = Vec::new();
        if !reclaim_failed.is_empty() {
            details.push(format!("子会话验收回收失败: {}", reclaim_failed.join(", ")));
        }
        if !attention_dispatched.is_empty() {
            details.push(format!(
                "执行异常/待审批/目标已删: {}",
                attention_dispatched.join(", ")
            ));
        }
        if !gaps_found.is_empty() {
            details.push(format!("审查发现遗漏: {}", gaps_found.join(", ")));
        }
        if !reclaim_pending.is_empty() {
            details.push(format!("待主会话验收回收: {}", reclaim_pending.join(", ")));
        }
        if !awaiting_delivery_sync.is_empty() {
            details.push(format!(
                "待同步交付 Commit/Tag: {}",
                awaiting_delivery_sync.join(", ")
            ));
        }
        if !pending_md_flush.is_empty() {
            details.push(format!(
                "待回写 DRAFT.md (pending_md_flush): {}",
                pending_md_flush.join(", ")
            ));
        }
        if !completed_unsynced_delivery.is_empty() {
            details.push(format!(
                "已结单待绑定交付 Commit/Tag: {}",
                completed_unsynced_delivery.join(", ")
            ));
        }
        let unique_warn_count: std::collections::HashSet<&str> = reclaim_failed
            .iter()
            .chain(attention_dispatched.iter())
            .chain(gaps_found.iter())
            .chain(reclaim_pending.iter())
            .chain(awaiting_delivery_sync.iter())
            .chain(pending_md_flush.iter())
            .map(String::as_str)
            .collect();
        let mut summary = format!("{} 个已分派草案存在异常或待补全项", unique_warn_count.len());
        if !completed_unsynced_delivery.is_empty() {
            summary.push_str(&format!(
                "；另有 {} 个已结单草案未绑定交付 Commit/Tag",
                completed_unsynced_delivery.len()
            ));
        }
        HarvestAuditCheckItem {
            key: "draft_action_sync".into(),
            title: "草案与交付状态同步".into(),
            status: "WARN".into(),
            summary,
            details,
        }
    } else if !reclaim_pending.is_empty()
        || !awaiting_delivery_sync.is_empty()
        || !pending_md_flush.is_empty()
    {
        escalate_audit_level(level, HarvestAuditLevel::Attention);
        let mut details = Vec::new();
        if !reclaim_pending.is_empty() {
            details.push(format!("待主会话验收回收: {}", reclaim_pending.join(", ")));
        }
        if !awaiting_delivery_sync.is_empty() {
            details.push(format!(
                "待同步交付 Commit/Tag: {}",
                awaiting_delivery_sync.join(", ")
            ));
        }
        if !pending_md_flush.is_empty() {
            details.push(format!(
                "待回写 DRAFT.md (pending_md_flush): {}",
                pending_md_flush.join(", ")
            ));
        }
        if !completed_unsynced_delivery.is_empty() {
            details.push(format!(
                "已结单待绑定交付 Commit/Tag: {}",
                completed_unsynced_delivery.join(", ")
            ));
        }
        let unique_info_count: std::collections::HashSet<&str> = reclaim_pending
            .iter()
            .chain(awaiting_delivery_sync.iter())
            .chain(pending_md_flush.iter())
            .map(String::as_str)
            .collect();
        let mut summary = if reclaim_pending.is_empty() && awaiting_delivery_sync.is_empty() {
            format!("{} 个草案待回写 DRAFT.md", unique_info_count.len())
        } else {
            format!(
                "{} 个草案待处理、绑定交付状态或回写 DRAFT.md（保持 DISPATCHED 供人工终验）",
                unique_info_count.len()
            )
        };
        if !completed_unsynced_delivery.is_empty() {
            summary.push_str(&format!(
                "；另有 {} 个已结单草案未绑定交付 Commit/Tag",
                completed_unsynced_delivery.len()
            ));
        }
        HarvestAuditCheckItem {
            key: "draft_action_sync".into(),
            title: "草案与交付状态同步".into(),
            status: "INFO".into(),
            summary,
            details,
        }
    } else if !completed_unsynced_delivery.is_empty() {
        // Non-escalating INFO hint when completed drafts exist whose data_repo has advanced
        // since dispatch and have not yet bound delivered_commit_sha / delivered_release_tag.
        HarvestAuditCheckItem {
            key: "draft_action_sync".into(),
            title: "草案与交付状态同步".into(),
            status: "INFO".into(),
            summary: format!(
                "{} 个已结单草案尚未绑定交付 Commit/Tag（可按需执行 sync-delivery-state）",
                completed_unsynced_delivery.len()
            ),
            details: vec![format!(
                "已结单待绑定交付 Commit/Tag: {}",
                completed_unsynced_delivery.join(", ")
            )],
        }
    } else {
        HarvestAuditCheckItem {
            key: "draft_action_sync".into(),
            title: "草案与交付状态同步".into(),
            status: "OK".into(),
            summary: if pending_dispatched_drafts == 0 {
                "当前工作区无待处理 DISPATCHED 草案".into()
            } else if awaiting_review_drafts > 0
                && pending_dispatched_drafts > awaiting_review_drafts
            {
                format!(
                    "{awaiting_review_drafts} 个草案已执行完成待人工终验，另 {} 个正在推进中（无待同步代码交付）",
                    pending_dispatched_drafts - awaiting_review_drafts
                )
            } else if awaiting_review_drafts > 0 {
                format!("{awaiting_review_drafts} 个草案已执行完成待人工终验（无待同步代码交付）")
            } else {
                format!("{pending_dispatched_drafts} 个已分派草案正在推进中，交付记录已对齐")
            },
            details: Vec::new(),
        }
    };
    (
        check,
        pending_dispatched_drafts,
        awaiting_review_drafts,
        reclaim_failed,
    )
}

fn compact_diff_stat_one_line(raw: &str) -> String {
    let lines: Vec<&str> = raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    let Some(&first) = lines.first() else {
        return String::new();
    };
    let summary = if lines.len() >= 2 {
        let last = lines[lines.len() - 1];
        if last != first
            && (last.contains("file changed")
                || last.contains("files changed")
                || last.contains("insertion")
                || last.contains("deletion"))
        {
            format!("{first} ({last})")
        } else {
            first.to_string()
        }
    } else {
        first.to_string()
    };
    if summary.chars().count() > 160 {
        let clipped: String = summary.chars().take(157).collect();
        format!("{clipped}…")
    } else {
        summary
    }
}

fn format_read_only_behind_note(repo_id: &str, status: &RepoGitStatus) -> Option<String> {
    let behind = status.behind_count.unwrap_or(0);
    if status.sync_state == GitRemoteSyncState::Behind || behind > 0 {
        let count_hint = if behind > 0 {
            format!("落后远端 {behind} 个提交")
        } else {
            "落后于远端分支".to_string()
        };
        Some(format!(
            "{repo_id}: READ_ONLY_PULL 只读依赖仓{count_hint}（可手动触发 /data-repo/refresh 拉取，不阻塞交付与迁移）"
        ))
    } else {
        None
    }
}

fn classify_managed_subsession_audit_lists(
    subsessions: &[taskflow_proto::WorkspaceManagedSubsession],
    items: &[TaskItem],
    review_cycles: &[taskflow_proto::WorkspaceReviewCycle],
    now_utc: chrono::DateTime<chrono::Utc>,
) -> (Vec<String>, Vec<String>, Vec<String>) {
    let has_blocking_review_barrier = review_cycles
        .iter()
        .any(|rc| !rc.status.is_terminal() && !rc.barrier_released);
    let has_active_blocking_item = items.iter().any(|it| it.is_blocking_serial_dispatch());
    let mut overdue_subs = Vec::new();
    let mut fresh_subs = Vec::new();
    let mut uncleaned_subs = Vec::new();
    for sub in subsessions {
        if matches!(
            sub.status,
            ManagedSubsessionStatus::PendingMainReview | ManagedSubsessionStatus::Reviewing
        ) {
            let overdue = chrono::DateTime::parse_from_rfc3339(&sub.updated_at)
                .map(|dt| {
                    now_utc - dt.with_timezone(&chrono::Utc) >= chrono::Duration::seconds(600)
                })
                .unwrap_or(true);
            let desc = format!(
                "{} ({:?}, updated_at={})",
                sub.subsession_id, sub.status, sub.updated_at
            );
            if !overdue {
                fresh_subs.push(desc);
            } else if sub.status == ManagedSubsessionStatus::PendingMainReview {
                let blocked_by_sibling = subsessions.iter().any(|other| {
                    other.subsession_id != sub.subsession_id
                        && matches!(
                            other.status,
                            ManagedSubsessionStatus::Pending | ManagedSubsessionStatus::Running
                        )
                });
                let blocked_from_main_wakeup =
                    has_blocking_review_barrier || blocked_by_sibling || has_active_blocking_item;
                if blocked_from_main_wakeup {
                    fresh_subs.push(format!("{desc} [等待评审屏障或活跃槽位释放]"));
                } else {
                    overdue_subs.push(desc);
                }
            } else if has_active_blocking_item {
                fresh_subs.push(format!("{desc} [主会话评审运行中]"));
            } else {
                overdue_subs.push(desc);
            }
        } else if matches!(
            sub.status,
            ManagedSubsessionStatus::Accepted
                | ManagedSubsessionStatus::Cancelled
                | ManagedSubsessionStatus::Failed
        ) {
            uncleaned_subs.push(format!(
                "{} ({:?}, updated_at={})",
                sub.subsession_id, sub.status, sub.updated_at
            ));
        }
    }
    (overdue_subs, fresh_subs, uncleaned_subs)
}

async fn get_workspace_harvest_audit(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<HarvestAuditQuery>,
) -> Result<Json<WorkspaceHarvestAuditReport>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;

    if !q.refresh
        && let Some(mut cached) = ws.last_harvest_audit.clone()
        && let Some(ref ts) = ws.last_harvest_audited_at
        && let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(ts)
    {
        let age = chrono::Utc::now() - parsed.with_timezone(&chrono::Utc);
        if age < chrono::Duration::seconds(30) {
            cached.cached = true;
            return Ok(Json(cached));
        }
    }

    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    let live_node = node
        .as_ref()
        .filter(|n| can_live && !taskflow_proto::is_sim_endpoint(&n.node.endpoint));
    let node_online = live_node.is_some();
    let tunnel_offline_on_bound_healthy_node = ws.status != WorkspaceStatus::Migrating
        && ws.status != WorkspaceStatus::Unbound
        && !can_live
        && node.as_ref().is_some_and(|n| {
            n.node.admin_status == NodeAdminStatus::Online
                && n.node.health_status == NodeHealthStatus::Healthy
                && !n.node.endpoint.trim().is_empty()
                && !taskflow_proto::is_sim_endpoint(&n.node.endpoint)
        });

    let items = lease.list_workspace_items(&ws_id).await.unwrap_or_default();
    let tasks = lease.list_work_tasks(&ws_id).await.unwrap_or_default();
    let ws_drafts = lease
        .list_workspace_drafts_for_delivery_sync(&ws_id, None)
        .await
        .unwrap_or_default();
    let subsessions = lease
        .list_workspace_managed_subsessions(&ws_id)
        .await
        .unwrap_or_default();

    let ws_gov_res = lease.get_workspace_governance(&ws_id).await;
    let p2_as_info = ws_gov_res
        .as_ref()
        .ok()
        .and_then(|g| g.effective_policy.as_ref())
        .is_some_and(|p| p.review_policy.p2_as_info);

    let mut level = HarvestAuditLevel::Healthy;
    let mut checks = Vec::with_capacity(8);
    let mut any_live_probe_failed = false;

    // 1. outcome_integrity
    let mut outcome_check = evaluate_outcome_integrity_check_with_drafts_and_subs(
        &items,
        &ws_drafts,
        &subsessions,
        p2_as_info,
        &mut level,
    );
    let latest_review_cycle = lease
        .list_workspace_review_cycles(&ws_id, 1)
        .await
        .ok()
        .and_then(|v| v.into_iter().next());
    if let Some(soft_hint) = detect_oversized_turn_soft_hint(&items, latest_review_cycle.as_ref()) {
        outcome_check.details.push(soft_hint);
    }
    checks.push(outcome_check);

    // 3. data_repo_anchor_parity (live probed first so draft_action_sync knows live HEAD & dirty state)
    let mut live_data_head_sha: Option<String> = None;
    let mut live_writable_heads: BTreeMap<String, String> = BTreeMap::new();
    let mut live_data_dirty = false;
    if let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) {
        if pds.is_multi_repo() {
            for r in pds.effective_repos() {
                if r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    continue;
                }
                if let Some(st) = ws
                    .data_repos_state
                    .iter()
                    .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id))
                {
                    if st.dirty_count > 0 {
                        live_data_dirty = true;
                    }
                    if let Some(ref sha) = st.head_sha
                        && !sha.trim().is_empty()
                    {
                        live_writable_heads.insert(r.repo_id, sha.clone());
                    }
                }
            }
        } else if pds.sync_policy != DataRepoSyncPolicy::ReadOnlyPull {
            live_data_dirty = ws.data_repo_dirty_count > 0;
        }
    }
    let data_repo_check = if ws.process_data_store.as_ref().is_none_or(|p| !p.enabled) {
        HarvestAuditCheckItem {
            key: "data_repo_anchor_parity".into(),
            title: "数据仓库基线与脏工作区核对".into(),
            status: "SKIPPED".into(),
            summary: "工作区未启用独立数据目录（process_data_store），已跳过".into(),
            details: Vec::new(),
        }
    } else if let Some(n) = live_node {
        match fetch_live_workspace_git_status(
            &s.repo_handle,
            &s.git_handle,
            &s.transport,
            s.control_advertise_url.as_deref(),
            &ws,
            n,
            &WorkspaceGitStatusQuery {
                refresh_remote: false,
                scope: taskflow_proto::GitStatusScopeFilter::Data,
                force: false,
                include_diff_stat: true,
                base_sha: None,
                ..Default::default()
            },
            Duration::from_secs(10),
        )
        .await
        {
            Ok(live) => {
                let pds = ws.process_data_store.as_ref().expect("checked enabled");
                if pds.is_multi_repo() || !live.data_repos.is_empty() {
                    live_writable_heads.clear();
                    live_data_dirty = false;
                    let mut drift_issues = Vec::new();
                    let mut attention_issues = Vec::new();
                    let mut details = Vec::new();
                    let mut clean_diff_summaries = Vec::new();
                    let mut readonly_behind_notes = Vec::new();
                    let mut writable_checked = 0u32;
                    let mut readonly_skipped = 0u32;
                    let repos_cfg = pds.effective_repos();
                    for nr in &live.data_repos {
                        let policy = repos_cfg
                            .iter()
                            .find(|r| r.repo_id.eq_ignore_ascii_case(&nr.repo_id))
                            .map(|r| r.sync_policy)
                            .unwrap_or(nr.sync_policy);
                        if policy == DataRepoSyncPolicy::ReadOnlyPull {
                            readonly_skipped = readonly_skipped.saturating_add(1);
                            if let Some(note) =
                                format_read_only_behind_note(&nr.repo_id, &nr.status)
                            {
                                readonly_behind_notes.push(note);
                            }
                            continue;
                        }
                        writable_checked = writable_checked.saturating_add(1);
                        let st = &nr.status;
                        let r_dirty = st.has_uncommitted_changes || st.dirty_count > 0;
                        let r_ahead = st.ahead_count.unwrap_or(0);
                        let mut repo_has_issue = false;
                        if let Some(ref err_msg) = st.error {
                            attention_issues.push(format!("{}: 探测异常 ({err_msg})", nr.repo_id));
                            if let Some(ref ds) = st.diff_stat_summary {
                                details.push(format!("[{}] {ds}", nr.repo_id));
                            }
                            continue;
                        }
                        if !st.is_git_repo {
                            drift_issues.push(format!("{}: 尚非有效 Git 仓库", nr.repo_id));
                            if let Some(ref ds) = st.diff_stat_summary {
                                details.push(format!("[{}] {ds}", nr.repo_id));
                            }
                            continue;
                        }
                        if let Some(ref sha) = st.head_sha
                            && !sha.trim().is_empty()
                        {
                            live_writable_heads.insert(nr.repo_id.clone(), sha.clone());
                        }
                        let db_st = ws
                            .data_repos_state
                            .iter()
                            .find(|s| s.repo_id.eq_ignore_ascii_case(&nr.repo_id));
                        let cfg_br = repos_cfg
                            .iter()
                            .find(|r| r.repo_id.eq_ignore_ascii_case(&nr.repo_id))
                            .and_then(|r| r.effective_branch());
                        if let (Some(cbr), Some(lbr)) = (cfg_br.as_deref(), st.branch.as_deref())
                            && cbr != lbr
                        {
                            drift_issues.push(format!(
                                "{}: 分支 ({lbr}) 与配置 ({cbr}) 不一致",
                                nr.repo_id
                            ));
                            repo_has_issue = true;
                        } else if let (Some(a), Some(b)) = (
                            db_st.and_then(|s| s.head_sha.as_deref()),
                            st.head_sha.as_deref(),
                        ) && a != b
                        {
                            drift_issues.push(format!(
                                "{}: 节点 HEAD ({b}) 与控制面 ({a}) 不一致",
                                nr.repo_id
                            ));
                            repo_has_issue = true;
                        } else if db_st.and_then(|s| s.head_sha.as_deref()).is_some()
                            && st.head_sha.is_none()
                        {
                            drift_issues.push(format!("{}: 未读取到 HEAD 提交", nr.repo_id));
                            repo_has_issue = true;
                        }
                        if r_dirty || r_ahead > 0 {
                            live_data_dirty |= r_dirty;
                            attention_issues.push(format!(
                                "{}: dirty={}, ahead={}",
                                nr.repo_id, st.dirty_count, r_ahead
                            ));
                            repo_has_issue = true;
                        }
                        if let Some(ref ds) = st.diff_stat_summary {
                            if repo_has_issue {
                                details.push(format!("[{}] {ds}", nr.repo_id));
                            } else {
                                let compact = compact_diff_stat_one_line(ds);
                                if !compact.is_empty() {
                                    clean_diff_summaries
                                        .push(format!("[{}] {compact}", nr.repo_id));
                                }
                            }
                        }
                    }
                    if let Some(primary) = primary_repo_of(pds) {
                        live_data_head_sha = live_writable_heads.get(&primary.repo_id).cloned();
                    }
                    if !drift_issues.is_empty() {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Drift);
                        details.extend(drift_issues.clone());
                        details.extend(readonly_behind_notes);
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "WARN".into(),
                            summary: format!("{} 个可写子仓库存在基线漂移", drift_issues.len()),
                            details,
                        }
                    } else if !attention_issues.is_empty() {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                        details.extend(attention_issues.clone());
                        details.extend(readonly_behind_notes);
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "WARN".into(),
                            summary: format!(
                                "{} 个可写子仓库存在未提交或待推送变更（已忽略 {} 个 READ_ONLY_PULL 依赖仓）",
                                attention_issues.len(),
                                readonly_skipped
                            ),
                            details,
                        }
                    } else if !readonly_behind_notes.is_empty() {
                        let behind_cnt = readonly_behind_notes.len();
                        let clean_cnt = clean_diff_summaries.len();
                        details.extend(clean_diff_summaries.into_iter().take(4));
                        if clean_cnt > 4 {
                            details.push(format!("… 等共 {writable_checked} 个可写子仓状态正常"));
                        }
                        details.extend(readonly_behind_notes);
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "INFO".into(),
                            summary: format!(
                                "{writable_checked} 个可写子仓库与控制面基线一致（{behind_cnt} 个 READ_ONLY_PULL 依赖仓落后于远端，提示按需刷新）"
                            ),
                            details,
                        }
                    } else {
                        let clean_cnt = clean_diff_summaries.len();
                        details.extend(clean_diff_summaries.into_iter().take(4));
                        if clean_cnt > 4 {
                            details.push(format!("… 等共 {writable_checked} 个可写子仓状态正常"));
                        }
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "OK".into(),
                            summary: format!(
                                "{writable_checked} 个可写子仓库与控制面基线一致（已忽略 {readonly_skipped} 个 READ_ONLY_PULL 依赖仓）"
                            ),
                            details,
                        }
                    }
                } else {
                    let db_sha = ws.data_repo_head_sha.as_deref();
                    let live_sha = live.data_repo.head_sha.clone();
                    let cfg_branch = pds.effective_branch();
                    let live_branch = live.data_repo.branch.as_deref();
                    let dirty_flag =
                        live.data_repo.has_uncommitted_changes || live.data_repo.dirty_count > 0;
                    if live.data_repo.error.is_none() && live.data_repo.is_git_repo {
                        live_data_head_sha = live_sha.clone();
                        live_data_dirty = if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                            false
                        } else {
                            dirty_flag
                        };
                    }
                    if let Some(ref err_msg) = live.data_repo.error {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "WARN".into(),
                            summary: "节点数据仓库状态探测返回异常".into(),
                            details: vec![err_msg.clone()],
                        }
                    } else if !live.data_repo.is_git_repo {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Drift);
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "WARN".into(),
                            summary: "已启用独立数据目录但节点路径尚非有效 Git 仓库".into(),
                            details: live.data_repo.local_path.into_iter().collect(),
                        }
                    } else if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                        if let Some(note) = format_read_only_behind_note("default", &live.data_repo)
                        {
                            HarvestAuditCheckItem {
                                key: "data_repo_anchor_parity".into(),
                                title: "数据仓库基线与脏工作区核对".into(),
                                status: "INFO".into(),
                                summary: "数据目录为 READ_ONLY_PULL 只读依赖仓，当前落后于远端（提示按需刷新，不阻塞交付）"
                                    .into(),
                                details: vec![note],
                            }
                        } else {
                            HarvestAuditCheckItem {
                                key: "data_repo_anchor_parity".into(),
                                title: "数据仓库基线与脏工作区核对".into(),
                                status: "OK".into(),
                                summary: "数据目录为 READ_ONLY_PULL 只读依赖仓，跳过脏树/漂移阻塞"
                                    .into(),
                                details: Vec::new(),
                            }
                        }
                    } else if let (Some(cfg_br), Some(live_br)) =
                        (cfg_branch.as_deref(), live_branch)
                        && cfg_br != live_br
                    {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Drift);
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "WARN".into(),
                            summary: format!(
                                "节点数据仓库分支 ({live_br}) 与配置分支 ({cfg_br}) 不一致"
                            ),
                            details: live.data_repo.diff_stat_summary.into_iter().collect(),
                        }
                    } else if let (Some(a), Some(b)) = (db_sha, live_sha.as_deref())
                        && a != b
                    {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Drift);
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "WARN".into(),
                            summary: format!("节点数据仓库 HEAD ({b}) 与控制面记录 ({a}) 不一致"),
                            details: live.data_repo.diff_stat_summary.into_iter().collect(),
                        }
                    } else if let Some(a) = db_sha
                        && live_sha.is_none()
                    {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Drift);
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "WARN".into(),
                            summary: format!(
                                "控制面记录数据仓库基线 ({a})，但节点端未读取到 HEAD 提交"
                            ),
                            details: live.data_repo.diff_stat_summary.into_iter().collect(),
                        }
                    } else if live.data_repo.has_uncommitted_changes
                        || live.data_repo.ahead_count.unwrap_or(0) > 0
                    {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                        let mut details = Vec::new();
                        if let Some(ds) = live.data_repo.diff_stat_summary {
                            details.push(ds);
                        }
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "WARN".into(),
                            summary: format!(
                                "数据仓库存在 {} 项未提交变更或 {} 个待推送提交",
                                live.data_repo.dirty_count,
                                live.data_repo.ahead_count.unwrap_or(0)
                            ),
                            details,
                        }
                    } else {
                        HarvestAuditCheckItem {
                            key: "data_repo_anchor_parity".into(),
                            title: "数据仓库基线与脏工作区核对".into(),
                            status: "OK".into(),
                            summary: format!(
                                "数据目录与控制面基线一致（dirty=0, sha={}）",
                                live_sha.as_deref().unwrap_or("-")
                            ),
                            details: Vec::new(),
                        }
                    }
                }
            }
            Err(err) => {
                any_live_probe_failed = true;
                escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                HarvestAuditCheckItem {
                    key: "data_repo_anchor_parity".into(),
                    title: "数据仓库基线与脏工作区核对".into(),
                    status: "SKIPPED".into(),
                    summary: format!("节点探测超时或不可达，已降级跳过: {err}"),
                    details: Vec::new(),
                }
            }
        }
    } else if tunnel_offline_on_bound_healthy_node {
        any_live_probe_failed = true;
        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
        HarvestAuditCheckItem {
            key: "data_repo_anchor_parity".into(),
            title: "数据仓库基线与脏工作区核对".into(),
            status: "SKIPPED".into(),
            summary: "节点反向隧道离线，实时数据目录探测不可达，已降级跳过".into(),
            details: Vec::new(),
        }
    } else {
        HarvestAuditCheckItem {
            key: "data_repo_anchor_parity".into(),
            title: "数据仓库基线与脏工作区核对".into(),
            status: "SKIPPED".into(),
            summary: "工作区未绑定在线健康节点或处于迁移中，已跳过实时数据目录探测".into(),
            details: Vec::new(),
        }
    };

    // 2. draft_action_sync
    let data_store_enabled = ws.process_data_store.as_ref().is_some_and(|p| p.enabled);
    let is_ro_single = ws.process_data_store.as_ref().is_some_and(|p| {
        p.enabled && !p.is_multi_repo() && p.sync_policy == DataRepoSyncPolicy::ReadOnlyPull
    });
    let effective_data_head = if data_store_enabled && !is_ro_single {
        live_data_head_sha
            .as_deref()
            .or(ws.data_repo_head_sha.as_deref())
    } else {
        None
    };
    let ro_repo_ids = readonly_data_repo_ids(&ws);
    let (draft_sync_check, pending_dispatched_drafts, awaiting_review_drafts, reclaim_failed) =
        evaluate_draft_action_sync_check_with_readonly(
            &ws_drafts,
            &items,
            &tasks,
            effective_data_head,
            &live_writable_heads,
            live_data_dirty,
            &ro_repo_ids,
            &mut level,
        );
    checks.push(draft_sync_check);
    checks.push(data_repo_check);

    // 4. tmp_dir_cleanliness (live probed whenever cache misses or refresh=true)
    const TMP_CACHE_WARN_BYTES: u64 = 256 * 1024 * 1024;
    let mut tmp_reclaimable_bytes = 0u64;
    let mut tmp_cache_bytes = 0u64;

    if let Some(n) = live_node {
        let url_path = format!("/agent/v1/workspaces/{}/tmp/stats", ws.workspace_id);
        let probe = s
            .transport
            .get(
                &n.node.node_id,
                &url_path,
                &[("work_dir", ws.work_dir.as_str())],
                Some(Duration::from_secs(3)),
            )
            .await;
        match probe {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(stats) = resp.json::<WorkspaceTmpStatsResponse>().await {
                    tmp_reclaimable_bytes = stats.total_bytes;
                    tmp_cache_bytes = stats.cache_bytes;
                    let has_residual = stats.file_count > 0 || stats.total_bytes > 0;
                    let has_cache = stats.cache_file_count > 0 || stats.cache_bytes > 0;
                    let cache_oversized = stats.cache_bytes >= TMP_CACHE_WARN_BYTES;
                    if has_residual {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                        let cache_note = if has_cache {
                            format!(
                                "（另有托管工具缓存 {} 个文件 / {} 字节）",
                                stats.cache_file_count, stats.cache_bytes
                            )
                        } else {
                            String::new()
                        };
                        checks.push(HarvestAuditCheckItem {
                            key: "tmp_dir_cleanliness".into(),
                            title: "临时目录 ($TASKFLOW_TMP_DIR) 整洁度".into(),
                            status: "WARN".into(),
                            summary: format!(
                                "临时目录存在 {} 个残留文件 / {} 字节，可按需清理{cache_note}",
                                stats.file_count, stats.total_bytes
                            ),
                            details: Vec::new(),
                        });
                    } else if cache_oversized {
                        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                        checks.push(HarvestAuditCheckItem {
                            key: "tmp_dir_cleanliness".into(),
                            title: "临时目录 ($TASKFLOW_TMP_DIR) 整洁度".into(),
                            status: "WARN".into(),
                            summary: format!(
                                "托管工具缓存体积偏大：{} 个文件 / {} 字节（超过 256 MiB 阈值），可在「清理 tmp」勾选清理工具缓存",
                                stats.cache_file_count, stats.cache_bytes
                            ),
                            details: Vec::new(),
                        });
                    } else if has_cache {
                        checks.push(HarvestAuditCheckItem {
                            key: "tmp_dir_cleanliness".into(),
                            title: "临时目录 ($TASKFLOW_TMP_DIR) 整洁度".into(),
                            status: "INFO".into(),
                            summary: format!(
                                "无残留临时文件；托管工具缓存 {} 个文件 / {} 字节（低于 256 MiB 阈值，无需清理）",
                                stats.cache_file_count, stats.cache_bytes
                            ),
                            details: Vec::new(),
                        });
                    } else {
                        checks.push(HarvestAuditCheckItem {
                            key: "tmp_dir_cleanliness".into(),
                            title: "临时目录 ($TASKFLOW_TMP_DIR) 整洁度".into(),
                            status: "OK".into(),
                            summary: "临时目录为空，无需清理".into(),
                            details: Vec::new(),
                        });
                    }
                } else {
                    any_live_probe_failed = true;
                    escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                    checks.push(HarvestAuditCheckItem {
                        key: "tmp_dir_cleanliness".into(),
                        title: "临时目录 ($TASKFLOW_TMP_DIR) 整洁度".into(),
                        status: "SKIPPED".into(),
                        summary: "解析节点临时目录统计失败，已跳过".into(),
                        details: Vec::new(),
                    });
                }
            }
            _ => {
                any_live_probe_failed = true;
                escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                checks.push(HarvestAuditCheckItem {
                    key: "tmp_dir_cleanliness".into(),
                    title: "临时目录 ($TASKFLOW_TMP_DIR) 整洁度".into(),
                    status: "SKIPPED".into(),
                    summary: "节点临时目录统计请求超时或不可达，已降级跳过".into(),
                    details: Vec::new(),
                });
            }
        }
    } else if tunnel_offline_on_bound_healthy_node {
        any_live_probe_failed = true;
        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
        checks.push(HarvestAuditCheckItem {
            key: "tmp_dir_cleanliness".into(),
            title: "临时目录 ($TASKFLOW_TMP_DIR) 整洁度".into(),
            status: "SKIPPED".into(),
            summary: "节点反向隧道离线，临时目录统计不可达，已降级跳过".into(),
            details: Vec::new(),
        });
    } else {
        checks.push(HarvestAuditCheckItem {
            key: "tmp_dir_cleanliness".into(),
            title: "临时目录 ($TASKFLOW_TMP_DIR) 整洁度".into(),
            status: "SKIPPED".into(),
            summary: "工作区未绑定在线健康节点或处于迁移中，已跳过临时目录探测".into(),
            details: Vec::new(),
        });
    }

    // 5. orphan_subsessions
    if matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. })
        && let Ok(gl) = s.git_handle.acquire()
        && let Ok(health) = gl.inspect_repo_objects_health(&ws.workspace_id).await
    {
        let obj_bytes = health.loose_bytes.saturating_add(health.pack_bytes);
        if obj_bytes >= 128 * 1024 * 1024
            && let Some(tmp_chk) = checks.iter_mut().find(|c| c.key == "tmp_dir_cleanliness")
        {
            let mb = (obj_bytes as f64) / (1024.0 * 1024.0);
            tmp_chk.details.push(format!(
                "提示：BuiltinGit 对象库当前体积约 {mb:.1} MiB（loose={} / pack={}），可在工作区空闲后于下方「存储清理」执行 git gc 压缩",
                health.loose_count, health.pack_count
            ));
        }
    }
    let now_utc = chrono::Utc::now();
    let review_cycles = lease
        .list_workspace_review_cycles(&ws_id, 200)
        .await
        .unwrap_or_default();
    let has_blocking_review_barrier = review_cycles
        .iter()
        .any(|rc| !rc.status.is_terminal() && !rc.barrier_released);
    let has_active_blocking_item = items.iter().any(|it| it.is_blocking_serial_dispatch());
    let (mut overdue_subs, mut fresh_subs, uncleaned_subs) =
        classify_managed_subsession_audit_lists(&subsessions, &items, &review_cycles, now_utc);
    let mut audit_drafts = ws_drafts;
    let mut seen_draft_ids: std::collections::HashSet<String> =
        audit_drafts.iter().map(|d| d.draft_id.clone()).collect();
    for extra in lease
        .list_drafts_needing_subsession_destroy(&ws_id)
        .await
        .unwrap_or_default()
    {
        if seen_draft_ids.insert(extra.draft_id.clone()) {
            audit_drafts.push(extra);
        }
    }
    let mut orphan_draft_sessions = Vec::new();
    for d in &audit_drafts {
        let Some(ref sk) = d.dispatched_session_key else {
            continue;
        };
        if !is_ephemeral_subsession_key(sk) {
            continue;
        }
        if d.subsession_reclaim_status == Some(taskflow_proto::SubsessionReclaimStatus::Destroyed) {
            continue;
        }
        let item_terminal_or_missing = if let Some(ref tid) = d.dispatched_task_id {
            let task_items: Vec<_> = items.iter().filter(|it| &it.task_id == tid).collect();
            if task_items.is_empty() {
                true
            } else {
                task_items.iter().all(|it| it.status.is_terminal())
            }
        } else {
            d.dispatched_item_id
                .as_deref()
                .and_then(|iid| items.iter().find(|it| it.item_id == iid))
                .is_none_or(|it| it.status.is_terminal())
        };
        let is_unreclaimed_orphan = matches!(
            d.status,
            taskflow_proto::DraftStatus::Completed
                | taskflow_proto::DraftStatus::Archived
                | taskflow_proto::DraftStatus::Merged
                | taskflow_proto::DraftStatus::Triaged
        ) || matches!(
            d.subsession_reclaim_status,
            Some(taskflow_proto::SubsessionReclaimStatus::Reclaimed)
        ) || (matches!(
            d.subsession_reclaim_status,
            Some(taskflow_proto::SubsessionReclaimStatus::Active) | None
        ) && item_terminal_or_missing);
        if is_unreclaimed_orphan {
            orphan_draft_sessions.push(format!(
                "{} (session={}, draft_status={:?}, reclaim={:?})",
                d.draft_id, sk, d.status, d.subsession_reclaim_status
            ));
        } else if matches!(
            d.subsession_reclaim_status,
            Some(
                taskflow_proto::SubsessionReclaimStatus::PendingMainReclaim
                    | taskflow_proto::SubsessionReclaimStatus::MainReclaiming
            )
        ) {
            let overdue = chrono::DateTime::parse_from_rfc3339(&d.updated_at)
                .map(|dt| {
                    now_utc - dt.with_timezone(&chrono::Utc) >= chrono::Duration::seconds(600)
                })
                .unwrap_or(true);
            if overdue {
                let desc = format!(
                    "{} ({sk}, reclaim={:?}, updated_at={})",
                    d.draft_id, d.subsession_reclaim_status, d.updated_at
                );
                if has_blocking_review_barrier || has_active_blocking_item {
                    fresh_subs.push(format!("{desc} [等待评审屏障或活跃槽位释放]"));
                } else {
                    overdue_subs.push(desc);
                }
            }
        }
    }

    let mut orphan_review_sessions: std::collections::BTreeSet<String> =
        std::collections::BTreeSet::new();
    if let Some(n) = live_node {
        let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
        let query = [
            ("scope", "workspace"),
            ("dir", ".taskflow/sessions"),
            ("recursive", "false"),
            ("include_hidden", "true"),
            ("hide_ignored", "false"),
            ("work_dir", ws.work_dir.as_str()),
            ("limit", "200"),
            ("offset", "0"),
        ];
        if let Ok(resp) = s
            .transport
            .get(
                &n.node.node_id,
                &url_path,
                &query,
                Some(Duration::from_secs(3)),
            )
            .await
            && resp.status().is_success()
            && let Ok(tree) = resp.json::<WorkspaceFileTreeResponse>().await
        {
            let mut active_review_keys: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            for rc in &review_cycles {
                if !rc.status.is_terminal()
                    && let Some(ref rsk) = rc.current_review_session_key
                {
                    let trimmed = rsk.trim();
                    if !trimmed.is_empty() {
                        active_review_keys.insert(trimmed.to_string());
                    }
                }
            }
            for it in &items {
                if !it.status.is_terminal()
                    && let Some(sk) = it
                        .driver_config
                        .as_ref()
                        .and_then(|v| v.get("session_key"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    && taskflow_proto::is_review_subsession_key(sk)
                {
                    active_review_keys.insert(sk.to_string());
                }
            }
            for entry in &tree.entries {
                if entry.is_dir {
                    continue;
                }
                if let Some(sk) = taskflow_proto::session_key_from_session_filename(&entry.name)
                    && taskflow_proto::is_review_subsession_key(sk)
                    && !active_review_keys.contains(sk)
                {
                    orphan_review_sessions.insert(sk.to_string());
                }
            }
        }
    }

    if !overdue_subs.is_empty()
        || !reclaim_failed.is_empty()
        || !orphan_draft_sessions.is_empty()
        || !uncleaned_subs.is_empty()
        || !orphan_review_sessions.is_empty()
    {
        escalate_audit_level(
            &mut level,
            if !reclaim_failed.is_empty() {
                HarvestAuditLevel::Drift
            } else {
                HarvestAuditLevel::Attention
            },
        );
        let mut details = Vec::new();
        details.extend(overdue_subs.clone());
        for s in &uncleaned_subs {
            details.push(format!("orphan managed subsession not destroyed: {s}"));
        }
        for d in &orphan_draft_sessions {
            details.push(format!("orphan draft subsession not destroyed: {d}"));
        }
        for r in &orphan_review_sessions {
            details.push(format!("orphan review session files not purged: {r}"));
        }
        for d in &reclaim_failed {
            details.push(format!("draft reclaim failed: {d}"));
        }
        details.extend(fresh_subs.clone());
        checks.push(HarvestAuditCheckItem {
            key: "orphan_subsessions".into(),
            title: "孤立子会话与清理队列".into(),
            status: "WARN".into(),
            summary: format!(
                "{} 个超时/孤立子会话或失败清理项待处理",
                overdue_subs.len()
                    + uncleaned_subs.len()
                    + orphan_draft_sessions.len()
                    + orphan_review_sessions.len()
                    + reclaim_failed.len()
            ),
            details,
        });
    } else if !fresh_subs.is_empty() {
        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
        checks.push(HarvestAuditCheckItem {
            key: "orphan_subsessions".into(),
            title: "孤立子会话与清理队列".into(),
            status: "INFO".into(),
            summary: format!(
                "{} 个受控子会话等待主会话评审清理（尚在正常窗口内）",
                fresh_subs.len()
            ),
            details: fresh_subs,
        });
    } else {
        checks.push(HarvestAuditCheckItem {
            key: "orphan_subsessions".into(),
            title: "孤立子会话与清理队列".into(),
            status: "OK".into(),
            summary: "无滞留或孤立的子会话待清理".into(),
            details: Vec::new(),
        });
    }

    // 6. governance_guards
    match ws_gov_res {
        Ok(gov) => {
            let active_bindings: Vec<_> = gov
                .bindings
                .iter()
                .filter(|b| b.enabled && b.profile_enabled)
                .collect();
            let active_rules_map: std::collections::HashMap<
                String,
                &taskflow_proto::EffectiveGuardRule,
            > = gov
                .effective_policy
                .as_ref()
                .map(|p| {
                    p.guard_rules
                        .iter()
                        .map(|r| (r.rule_id.trim().to_ascii_lowercase(), r))
                        .collect()
                })
                .unwrap_or_default();
            let active_guard_runs: Vec<(
                &taskflow_proto::GuardRunEvidence,
                taskflow_proto::GuardEnforcementMode,
                bool,
            )> = gov
                .latest_guard_runs
                .iter()
                .filter_map(|g| {
                    active_rules_map
                        .get(&g.rule_id.trim().to_ascii_lowercase())
                        .map(|rule| {
                            let is_stale = g
                                .rule_fingerprint
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .is_some_and(|fp| fp != rule.spec_fingerprint());
                            (g, rule.enforcement, is_stale)
                        })
                })
                .collect();
            let required_failures: Vec<_> = active_guard_runs
                .iter()
                .filter(|(g, enf, is_stale)| {
                    !*is_stale && *enf == GuardEnforcementMode::Required && g.status.is_failure()
                })
                .map(|(g, _, _)| *g)
                .collect();
            let advisory_failures: Vec<_> = active_guard_runs
                .iter()
                .filter(|(g, enf, is_stale)| {
                    !*is_stale && *enf == GuardEnforcementMode::Advisory && g.status.is_failure()
                })
                .map(|(g, _, _)| *g)
                .collect();
            let stale_failures: Vec<_> = active_guard_runs
                .iter()
                .filter(|(g, _, is_stale)| *is_stale && g.status.is_failure())
                .map(|(g, enf, _)| (*g, *enf))
                .collect();
            let pinned_updates: Vec<_> =
                gov.bindings.iter().filter(|b| b.update_available).collect();
            let mut sync_notes: Vec<String> = Vec::new();
            for b in &pinned_updates {
                sync_notes.push(format!(
                    "锁定规程 `{}` 当前为 rev.{}，库中已有新版 rev.{}",
                    b.profile_slug, b.effective_revision, b.latest_revision
                ));
            }
            if gov.pending_sync {
                sync_notes.push(format!(
                    "节点规程同步滞后：已同步 rev.{} < 策略 rev.{}",
                    gov.node_synced_governance_revision, gov.governance_policy_revision
                ));
            }

            if gov.bindings.is_empty() {
                if gov.pending_sync {
                    checks.push(HarvestAuditCheckItem {
                        key: "governance_guards".into(),
                        title: "共享规程与托管门禁".into(),
                        status: "INFO".into(),
                        summary: format!(
                            "已清空共享规程（等待节点同步 rev.{}）",
                            gov.governance_policy_revision
                        ),
                        details: sync_notes,
                    });
                } else {
                    checks.push(HarvestAuditCheckItem {
                        key: "governance_guards".into(),
                        title: "共享规程与托管门禁".into(),
                        status: "INFO".into(),
                        summary: "未挂载共享工程规程（按默认基线运行，建议在工作区设置中挂载通用研发底座与技术栈规程）".into(),
                        details: vec![
                            "当前工作区未启用 [T0 Policy] 注入、P2=INFO 停止标准及 Agent 托管 Guard Runner；可前往「工作区设置 → 共享工程规程」按需挂载。".into(),
                        ],
                    });
                }
            } else if !required_failures.is_empty() {
                escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                let mut details = Vec::new();
                for g in &required_failures {
                    details.push(format!(
                        "REQUIRED `{}`{} ({}) 失败：status={}, exit={:?}",
                        g.rule_id,
                        crate::draft_triage::format_guard_repo_tag(g.repo_id.as_deref()),
                        g.rule_name,
                        g.status.as_str(),
                        g.exit_code
                    ));
                }
                for (g, enf) in &stale_failures {
                    details.push(format!(
                        "⏳ [规程已更新·待复测] {} `{}`{} ({}) 历史失败已被新规则替代：status={}, exit={:?}",
                        enf.as_str(),
                        g.rule_id,
                        crate::draft_triage::format_guard_repo_tag(g.repo_id.as_deref()),
                        g.rule_name,
                        g.status.as_str(),
                        g.exit_code
                    ));
                }
                details.extend(sync_notes);
                checks.push(HarvestAuditCheckItem {
                    key: "governance_guards".into(),
                    title: "共享规程与托管门禁".into(),
                    status: "WARN".into(),
                    summary: format!(
                        "{} 条 REQUIRED 客观门禁最近执行失败（可通过「重新运行门禁」复测）",
                        required_failures.len()
                    ),
                    details,
                });
            } else if active_bindings.is_empty() {
                checks.push(HarvestAuditCheckItem {
                    key: "governance_guards".into(),
                    title: "共享规程与托管门禁".into(),
                    status: "INFO".into(),
                    summary: format!(
                        "已挂载 {} 项规程，但当前均处于停用/禁用状态（按默认基线运行）",
                        gov.bindings.len()
                    ),
                    details: sync_notes,
                });
            } else if !advisory_failures.is_empty()
                || !stale_failures.is_empty()
                || !pinned_updates.is_empty()
                || gov.pending_sync
            {
                // Advisory alerts, stale superseded failures, outdated pinned revisions & sync lag report INFO without escalating overall_level.
                let mut details = Vec::new();
                for g in &advisory_failures {
                    details.push(format!(
                        "ADVISORY `{}`{} ({}) 非阻塞告警：status={}, exit={:?}",
                        g.rule_id,
                        crate::draft_triage::format_guard_repo_tag(g.repo_id.as_deref()),
                        g.rule_name,
                        g.status.as_str(),
                        g.exit_code
                    ));
                }
                for (g, enf) in &stale_failures {
                    details.push(format!(
                        "⏳ [规程已更新·待复测] {} `{}`{} ({}) 历史失败已被新规则替代：status={}, exit={:?}",
                        enf.as_str(),
                        g.rule_id,
                        crate::draft_triage::format_guard_repo_tag(g.repo_id.as_deref()),
                        g.rule_name,
                        g.status.as_str(),
                        g.exit_code
                    ));
                }
                details.extend(sync_notes);
                let stale_note = if !stale_failures.is_empty() {
                    format!(" / {} 条历史失败待复测", stale_failures.len())
                } else {
                    String::new()
                };
                checks.push(HarvestAuditCheckItem {
                    key: "governance_guards".into(),
                    title: "共享规程与托管门禁".into(),
                    status: "INFO".into(),
                    summary: format!(
                        "已挂载 {} 项规程（policy_rev={}；{} 条建议告警{} / {} 项可升级锁定版本{}）",
                        active_bindings.len(),
                        gov.governance_policy_revision,
                        advisory_failures.len(),
                        stale_note,
                        pinned_updates.len(),
                        if gov.pending_sync { " / 待同步" } else { "" }
                    ),
                    details,
                });
            } else {
                // Detect profiles whose non-stale active rules are 100% SKIPPED_NO_MATCH due to marker/repo mismatch.
                let fresh_runs: Vec<_> = active_guard_runs
                    .iter()
                    .filter(|(_, _, is_stale)| !*is_stale)
                    .collect();
                let mut runs_by_slug: BTreeMap<String, Vec<&taskflow_proto::GuardRunEvidence>> =
                    BTreeMap::new();
                for (g, _, _) in &fresh_runs {
                    let slug = g.source_profile_slug.trim().to_string();
                    if !slug.is_empty() {
                        runs_by_slug.entry(slug).or_default().push(*g);
                    }
                }
                let mut suspected_misbound_slugs: Vec<String> = Vec::new();
                for (slug, runs) in &runs_by_slug {
                    let all_marker_skip = !runs.is_empty()
                        && runs.iter().all(|g| {
                            if g.status != taskflow_proto::GuardRunStatus::SkippedNoMatch {
                                return false;
                            }
                            if let Some(reason) = g.skip_reason {
                                return reason.is_marker_mismatch();
                            }
                            let tail = &g.output_tail_redacted;
                            tail.contains("does not match repo_marker_files")
                                || tail.contains("matched repo_selector/repo_marker_files")
                                || tail.contains(
                                    "no writable data repos matched rule/markers/file_globs",
                                )
                        });
                    if all_marker_skip {
                        suspected_misbound_slugs.push(slug.clone());
                    }
                }
                let all_guards_skipped = !fresh_runs.is_empty()
                    && fresh_runs.iter().all(|(g, _, _)| {
                        g.status == taskflow_proto::GuardRunStatus::SkippedNoMatch
                    });
                let recent_code_turns = items
                    .iter()
                    .filter(|it| {
                        it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent
                            && matches!(
                                it.status,
                                TaskItemStatus::Completed | TaskItemStatus::SessionIdle
                            )
                            && (it
                                .turn_harvest
                                .as_ref()
                                .and_then(|h| h.deliverables.data_repo_commit.as_deref())
                                .is_some_and(|s| !s.trim().is_empty())
                                || !it.guard_runs.is_empty()
                                || it
                                    .structured_outcome
                                    .as_ref()
                                    .and_then(|v| v.get("turn_changed_files"))
                                    .and_then(Value::as_array)
                                    .is_some_and(|a| !a.is_empty()))
                    })
                    .count();

                if all_guards_skipped
                    && recent_code_turns >= 2
                    && !suspected_misbound_slugs.is_empty()
                {
                    escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                    let mut details: Vec<String> = suspected_misbound_slugs
                        .iter()
                        .map(|slug| {
                            format!(
                                "规程 `{slug}` 下所有规则均因标记文件/仓库不匹配被 SKIPPED_NO_MATCH，请检查是否误挂并按技术栈替换（如 package.json 工程建议挂载 `node-web-project`）"
                            )
                        })
                        .collect();
                    details.push(format!(
                        "最近已检测到 {recent_code_turns} 轮含代码/门禁记录的执行项，但 0 条门禁实际命中运行。"
                    ));
                    checks.push(HarvestAuditCheckItem {
                        key: "governance_guards".into(),
                        title: "共享规程与托管门禁".into(),
                        status: "WARN".into(),
                        summary: format!(
                            "已生效 {} 项规程，但 {} 条门禁全部 SKIPPED_NO_MATCH（零真实门禁执行）",
                            active_bindings.len(),
                            active_guard_runs.len()
                        ),
                        details,
                    });
                } else if !suspected_misbound_slugs.is_empty() {
                    let details: Vec<String> = suspected_misbound_slugs
                        .iter()
                        .map(|slug| {
                            format!(
                                "疑似错挂规程 `{slug}`：其下全部门禁均因标记文件/仓库不匹配被跳过，建议核对是否需要解绑或替换"
                            )
                        })
                        .collect();
                    checks.push(HarvestAuditCheckItem {
                        key: "governance_guards".into(),
                        title: "共享规程与托管门禁".into(),
                        status: "INFO".into(),
                        summary: format!(
                            "已生效 {} 项共享规程（policy_rev={}），检测到 {} 项规程疑似未命中目标仓标记",
                            active_bindings.len(),
                            gov.governance_policy_revision,
                            suspected_misbound_slugs.len()
                        ),
                        details,
                    });
                } else {
                    let guard_note = if active_guard_runs.is_empty() {
                        "尚未触发当前生效托管门禁".to_string()
                    } else {
                        format!(
                            "最近 {} 条有效门禁全部通过或未改动跳过",
                            active_guard_runs.len()
                        )
                    };
                    checks.push(HarvestAuditCheckItem {
                        key: "governance_guards".into(),
                        title: "共享规程与托管门禁".into(),
                        status: "OK".into(),
                        summary: format!(
                            "已生效 {} 项共享规程（policy_rev={}），{}",
                            active_bindings.len(),
                            gov.governance_policy_revision,
                            guard_note
                        ),
                        details: Vec::new(),
                    });
                }
            }

            if let Some(n) = live_node
                && !active_bindings.is_empty()
                && let Some(ref eff) = gov.effective_policy
                && !eff.guard_rules.is_empty()
            {
                match probe_workspace_governance_preflight(&s, &n.node.node_id, eff, q.refresh)
                    .await
                {
                    PreflightProbeOutcome::Ok(pf) => {
                        if !pf.ok && !pf.missing.is_empty() {
                            escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                            let mut details = vec![
                                format!("环境派生来源：{}", pf.env_source),
                                format!("当前生效 PATH（节选）：{}", pf.effective_path_summary),
                            ];
                            for m in &pf.missing {
                                let req_by = if m.required_by.is_empty() {
                                    String::new()
                                } else {
                                    format!("（被规则 {} 依赖）", m.required_by.join("、"))
                                };
                                details.push(format!(
                                    "缺少命令 `{}`{req_by}：{}",
                                    m.command, m.guidance
                                ));
                            }
                            checks.push(HarvestAuditCheckItem {
                                key: "toolchain_preflight".into(),
                                title: "托管节点工具依赖预检".into(),
                                status: "WARN".into(),
                                summary: pf.summary,
                                details,
                            });
                        } else if !pf.checked_tools.is_empty() {
                            checks.push(HarvestAuditCheckItem {
                                key: "toolchain_preflight".into(),
                                title: "托管节点工具依赖预检".into(),
                                status: "OK".into(),
                                summary: pf.summary,
                                details: Vec::new(),
                            });
                        }
                    }
                    PreflightProbeOutcome::Unsupported => {}
                    PreflightProbeOutcome::Failed(err) => {
                        any_live_probe_failed = true;
                        escalate_audit_level(&mut level, HarvestAuditLevel::Attention);
                        checks.push(HarvestAuditCheckItem {
                            key: "toolchain_preflight".into(),
                            title: "托管节点工具依赖预检".into(),
                            status: "SKIPPED".into(),
                            summary: "节点工具依赖预检探测失败，已跳过实时校验".into(),
                            details: vec![err],
                        });
                    }
                }
            }
        }
        Err(_) => {
            checks.push(HarvestAuditCheckItem {
                key: "governance_guards".into(),
                title: "共享规程与托管门禁".into(),
                status: "SKIPPED".into(),
                summary: "读取工作区共享规程配置失败，已跳过".into(),
                details: Vec::new(),
            });
        }
    }

    let readiness_check = build_context_manifest_readiness_check(ws.context_manifest.as_ref());
    checks.push(readiness_check);

    let report = WorkspaceHarvestAuditReport {
        workspace_id: ws_id.clone(),
        level,
        audited_at: chrono::Utc::now().to_rfc3339(),
        cached: false,
        node_online,
        pending_dispatched_drafts,
        awaiting_review_drafts,
        tmp_reclaimable_bytes,
        tmp_cache_bytes,
        checks,
    };
    if !any_live_probe_failed {
        let _ = lease
            .update_workspace_harvest_audit(&ws_id, Some(&report))
            .await;
    }
    Ok(Json(report))
}

fn build_context_manifest_readiness_check(
    manifest_ref: Option<&taskflow_proto::WorkspaceContextManifest>,
) -> HarvestAuditCheckItem {
    let manifest_uninitialized = manifest_ref.is_none_or(|m| {
        m.tier0_charter_files.is_empty()
            && m.charter_notes.is_empty()
            && m.feature_context_map.is_empty()
            && m.tier2_index_files.is_empty()
            && m.tier3_archive_files.is_empty()
            && m.last_refreshed_at.is_none()
    });
    if let Some(m) = manifest_ref
        && (!m.drift_hints.is_empty() || !m.pending_feature_proposals.is_empty())
    {
        let mut details = m.drift_hints.clone();
        for prop in &m.pending_feature_proposals {
            let reason = prop.reason.trim();
            if reason.is_empty() {
                details.push(format!(
                    "待审核新特性建议 `{}`（尚未自动写入 T1 路由）",
                    prop.entry.feature_key
                ));
            } else {
                details.push(format!(
                    "待审核新特性建议 `{}`：{}",
                    prop.entry.feature_key, reason
                ));
            }
        }
        let summary = if !m.drift_hints.is_empty() && !m.pending_feature_proposals.is_empty() {
            format!(
                "检测到 {} 项上下文结构漂移与 {} 项待审核新特性建议，可通过「管理 ▾ → 强制刷新上下文」审核采纳",
                m.drift_hints.len(),
                m.pending_feature_proposals.len()
            )
        } else if !m.pending_feature_proposals.is_empty() {
            format!(
                "发现 {} 项待审核新特性建议（默认不自动写入特性表），可在「管理 ▾ → 强制刷新上下文」采纳或忽略",
                m.pending_feature_proposals.len()
            )
        } else {
            format!(
                "检测到 {} 项上下文结构漂移，建议通过「管理 ▾ → 强制刷新上下文」审核采纳",
                m.drift_hints.len()
            )
        };
        HarvestAuditCheckItem {
            key: "context_manifest_readiness".into(),
            title: "上下文分层与动态漂移".into(),
            status: "INFO".into(),
            summary,
            details,
        }
    } else if manifest_uninitialized {
        HarvestAuditCheckItem {
            key: "context_manifest_readiness".into(),
            title: "上下文分层与动态漂移".into(),
            status: "INFO".into(),
            summary: "上下文分级清单尚未初始化，可通过「管理 ▾ → 强制刷新上下文」一键初始化 T0–T3"
                .into(),
            details: Vec::new(),
        }
    } else {
        let feat_cnt = manifest_ref.map_or(0, |m| m.feature_context_map.len());
        let dead_features: Vec<String> = manifest_ref
            .map(|m| {
                m.feature_context_map
                    .iter()
                    .filter(|f| f.match_keywords.is_empty() && f.path_prefixes.is_empty())
                    .map(|f| f.feature_key.clone())
                    .collect()
            })
            .unwrap_or_default();
        let cal_note = manifest_ref
            .and_then(|m| m.last_auto_calibrated_at.as_deref())
            .map(|ts| format!(" · 最近自动校准：{ts}"))
            .unwrap_or_default();
        if feat_cnt == 0 {
            HarvestAuditCheckItem {
                key: "context_manifest_readiness".into(),
                title: "上下文分层与动态漂移".into(),
                status: "INFO".into(),
                summary: format!(
                    "上下文清单已创建但尚未配置任何 T1 特性映射（0 项），建议通过「管理 ▾ → 强制刷新上下文」补全 feature_context_map 以避免 T1 连续零命中{cal_note}"
                ),
                details: Vec::new(),
            }
        } else if !dead_features.is_empty() {
            HarvestAuditCheckItem {
                key: "context_manifest_readiness".into(),
                title: "上下文分层与动态漂移".into(),
                status: "INFO".into(),
                summary: format!(
                    "已配置 {feat_cnt} 项 T1 特性映射，其中 {} 项零关键词零路径前缀（不可路由死特性）{cal_note}",
                    dead_features.len()
                ),
                details: dead_features
                    .into_iter()
                    .map(|fk| {
                        format!(
                            "特性 `{fk}` 同时缺少 match_keywords 与 path_prefixes，请补齐路由信号或移除"
                        )
                    })
                    .collect(),
            }
        } else {
            HarvestAuditCheckItem {
                key: "context_manifest_readiness".into(),
                title: "上下文分层与动态漂移".into(),
                status: "OK".into(),
                summary: format!("已配置 {feat_cnt} 项 T1 特性映射，无结构漂移{cal_note}"),
                details: Vec::new(),
            }
        }
    }
}

async fn post_workspace_action(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<WorkspaceActionRequest>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let wait_timeout = if matches!(req.action, WorkspaceAction::Start | WorkspaceAction::Resume) {
        WORKSPACE_START_RESUME_ACTION_WAIT_TIMEOUT
    } else {
        Duration::from_secs(45)
    };
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_ACTION,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceActionMsg {
            workspace_id: ws_id.clone(),
            req,
            preferred_item_id: None,
        },
        MessageOptions {
            lane_key: Some(format!("action:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle.wait(wait_timeout).await.map_err(map_hub_err)?;
    let ws: Workspace = decode_reply(reply)?;
    Ok(Json(ws))
}

async fn post_migrate_workspace(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<MigrateWorkspaceRequest>,
) -> Result<(StatusCode, Json<MigrationOrder>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        MIGRATION_EXECUTE,
        Destination::Component(ComponentRef::module("migration-orchestrator")),
        MigrationExecuteMsg {
            workspace_id: ws_id.clone(),
            req,
            preferred_item_id: None,
        },
        MessageOptions {
            lane_key: Some(ws_id),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_hub_err)?;
    let order: MigrationOrder = decode_reply(reply)?;
    Ok((StatusCode::ACCEPTED, Json(order)))
}

async fn get_workspace_runtime(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<RuntimeSnapshotQuery>,
) -> Result<Json<HostedWorkspaceSnapshot>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        HOSTING_PROXY_RUNTIME,
        Destination::Component(ComponentRef::module("hosting-proxy")),
        ProxyRuntimeMsg {
            workspace_id: ws_id,
            tail_lines: q.tail_lines,
        },
        MessageOptions::default(),
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_hub_err)?;
    Ok(Json(decode_reply(reply)?))
}

fn deserialize_query_bool_tolerant<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum BoolOrStr {
        Bool(bool),
        Str(String),
    }
    match BoolOrStr::deserialize(deserializer)? {
        BoolOrStr::Bool(v) => Ok(v),
        BoolOrStr::Str(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => Ok(true),
            "false" | "0" | "no" | "off" | "" => Ok(false),
            other => Err(serde::de::Error::custom(format!(
                "invalid boolean query value '{other}'"
            ))),
        },
    }
}

#[derive(Debug, Default, Deserialize)]
struct WorkspaceAcpProfileOptionsQuery {
    #[serde(default)]
    agent_profile: Option<String>,
    #[serde(default, deserialize_with = "deserialize_query_bool_tolerant")]
    force: bool,
}

fn format_workorch_tok_count(n: u32) -> Option<String> {
    if n == 0 {
        return None;
    }
    if n >= 1000 && n % 1000 == 0 {
        Some(format!("{}k", n / 1000))
    } else {
        Some(n.to_string())
    }
}

fn format_workorch_model_description(
    spec: &taskflow_proto::WorkOrchModelInjectSpec,
    default_cw: Option<u32>,
    default_mt: Option<u32>,
    default_re: Option<&str>,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(cw) = spec
        .context_window
        .or(default_cw)
        .and_then(format_workorch_tok_count)
    {
        parts.push(format!("ctx {cw}"));
    }
    if let Some(mt) = spec
        .max_tokens
        .or(default_mt)
        .and_then(format_workorch_tok_count)
    {
        parts.push(format!("max {mt}"));
    }
    if let Some(re) = spec
        .reasoning_effort
        .as_deref()
        .or(default_re)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        parts.push(format!("effort={re}"));
    }
    (!parts.is_empty()).then(|| parts.join(" · "))
}

fn format_workorch_provider_description(
    caps: &taskflow_proto::AcpProviderCapabilities,
    default_model: Option<&str>,
) -> String {
    let mut parts = vec![caps.protocol.clone()];
    if let Some(m) = default_model.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(m.to_string());
    }
    let mut tags = Vec::new();
    if !caps.reasoning_effort.is_empty() {
        tags.push("effort".to_string());
    }
    if caps.image_input {
        tags.push("image".to_string());
    }
    if caps.prompt_cache {
        tags.push("cache".to_string());
    }
    if caps.web_search {
        tags.push("web_search".to_string());
    }
    if caps.read_url {
        tags.push("read_url".to_string());
    }
    if caps.strict_tools {
        tags.push("strict_tools".to_string());
    }
    if caps.auto_title {
        tags.push("auto_title".to_string());
    }
    if let Some(ref sc) = caps.safety_check {
        tags.push(format!("safety={sc}"));
    }
    if !tags.is_empty() {
        parts.push(tags.join(", "));
    }
    parts.join(" · ")
}

async fn build_endpoint_fallback_profile_options(
    lease: &TaskFlowRepo,
    ws: &Workspace,
    profile_id: &str,
    profile_info: Option<&taskflow_proto::AgentProfileInfo>,
) -> Option<WorkspaceAcpProfileOptionsResponse> {
    let is_workorch = profile_id.eq_ignore_ascii_case("workorch")
        || profile_info.is_some_and(|p| p.is_workorch || p.provider_injection_supported);
    if !is_workorch {
        return None;
    }
    let explicitly_legacy =
        profile_info.is_some_and(|p| p.available && !p.provider_injection_supported);
    let primary_id_opt = ws
        .acp_llm_endpoint_resource_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut ordered_ids: Vec<String> = Vec::new();
    if let Some(primary) = primary_id_opt {
        ordered_ids.push(primary.to_string());
    }
    for extra in &ws.acp_llm_extra_endpoint_resource_ids {
        let clean = extra.trim();
        if !clean.is_empty() && !ordered_ids.iter().any(|existing| existing == clean) {
            ordered_ids.push(clean.to_string());
        }
    }
    if ordered_ids.is_empty() {
        return None;
    }

    struct PrimaryFallbackMeta {
        provider: String,
        model: Option<String>,
        thought_level: Option<String>,
        available_models: Vec<taskflow_proto::AcpConfigOptionChoice>,
        capabilities: taskflow_proto::AcpProviderCapabilities,
    }
    let has_multiple = ordered_ids.len() > 1;
    let mut used_names = std::collections::BTreeSet::new();
    let mut provider_descriptors = Vec::new();
    let mut available_providers = Vec::new();
    let mut primary_meta: Option<PrimaryFallbackMeta> = None;

    for res_id in ordered_ids {
        let is_primary = primary_id_opt == Some(res_id.as_str());
        let Ok(res) = lease.get_shared_resource(&res_id).await else {
            continue;
        };
        let taskflow_proto::SharedResourceSpec::Endpoint {
            ref credential_slots,
            ref extra_meta,
            ..
        } = res.spec
        else {
            continue;
        };
        let prefer_alias = has_multiple || !is_primary || !explicitly_legacy;
        let base_alias = if prefer_alias {
            let a = res.default_alias.trim();
            if !a.is_empty() {
                a
            } else if has_multiple || !is_primary {
                res.resource_id.as_str()
            } else {
                ""
            }
        } else {
            ""
        };
        let Some(spec) =
            taskflow_proto::build_workorch_provider_spec_from_endpoint(base_alias, &res.spec, None)
        else {
            continue;
        };
        let mut unique_name = spec.name.clone();
        if has_multiple || !is_primary {
            let mut suffix = 2u32;
            while !used_names.insert(unique_name.to_ascii_lowercase()) {
                unique_name = format!("{}-{suffix}", spec.name);
                suffix += 1;
            }
        }
        let configured = !credential_slots.is_empty();
        let caps = taskflow_proto::derive_workorch_endpoint_capabilities(
            &spec.provider_type,
            configured,
            extra_meta,
        );
        let desc_text = format_workorch_provider_description(&caps, spec.default_model.as_deref());
        let model_descs: Vec<taskflow_proto::AcpModelDescriptor> =
            spec.models.iter().map(|m| m.to_descriptor()).collect();
        let model_choices: Vec<taskflow_proto::AcpConfigOptionChoice> = spec
            .models
            .iter()
            .map(|m| taskflow_proto::AcpConfigOptionChoice {
                value: m.id.clone(),
                name: m.id.clone(),
                description: format_workorch_model_description(
                    m,
                    spec.context_window,
                    spec.max_tokens,
                    spec.reasoning_effort.as_deref(),
                ),
            })
            .collect();
        let provider_choice = taskflow_proto::AcpConfigOptionChoice {
            value: unique_name.clone(),
            name: unique_name.clone(),
            description: Some(desc_text),
        };
        provider_descriptors.push(taskflow_proto::AcpProviderDescriptor {
            name: unique_name.clone(),
            default_model: spec.default_model.clone(),
            models: model_descs,
            capabilities: caps.clone(),
        });
        available_providers.push(provider_choice);
        if is_primary && primary_meta.is_none() {
            let effort =
                if taskflow_proto::workorch_provider_supports_reasoning_effort(&spec.provider_type)
                {
                    spec.reasoning_effort.clone()
                } else {
                    None
                };
            primary_meta = Some(PrimaryFallbackMeta {
                provider: unique_name,
                model: spec.default_model.clone(),
                thought_level: effort,
                available_models: model_choices,
                capabilities: caps,
            });
        }
    }

    if provider_descriptors.is_empty() {
        return None;
    }
    if let Some(PrimaryFallbackMeta {
        provider: current_provider,
        model: current_model,
        thought_level: current_thought_level,
        available_models,
        capabilities: active_caps,
    }) = primary_meta
    {
        return Some(WorkspaceAcpProfileOptionsResponse {
            workspace_id: ws.workspace_id.clone(),
            agent_profile: profile_id.to_string(),
            source: "endpoint_fallback".to_string(),
            current_model_name: current_model.clone(),
            current_model,
            current_thought_level_name: current_thought_level.clone(),
            current_thought_level,
            available_models,
            current_provider_name: Some(current_provider.clone()),
            current_provider: Some(current_provider),
            available_providers,
            active_provider_capabilities: Some(active_caps),
            provider_descriptors,
            note: Some("preview derived from bound ENDPOINT resource metadata".to_string()),
            ..Default::default()
        });
    }
    Some(WorkspaceAcpProfileOptionsResponse {
        workspace_id: ws.workspace_id.clone(),
        agent_profile: profile_id.to_string(),
        source: "endpoint_fallback".to_string(),
        available_providers,
        provider_descriptors,
        note: Some("preview derived from extra ENDPOINT resource metadata".to_string()),
        ..Default::default()
    })
}

async fn get_workspace_acp_profile_options(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<WorkspaceAcpProfileOptionsQuery>,
) -> Result<Json<WorkspaceAcpProfileOptionsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    let profile_id = resolve_effective_acp_profile(
        &lease,
        q.agent_profile.as_deref(),
        Some(&ws),
        ws.assigned_node_id.as_deref(),
    )
    .await;
    let profile_info = {
        let mut found: Option<taskflow_proto::AgentProfileInfo> = None;
        if let Some(ref nid) = ws.assigned_node_id
            && let Ok(nv) = lease.get_node(nid).await
        {
            found = nv
                .node
                .host_info
                .agent_profiles
                .iter()
                .find(|p| p.id.eq_ignore_ascii_case(&profile_id))
                .cloned();
        }
        if found.is_none()
            && let Ok(nodes) = lease.list_nodes().await
        {
            found = nodes
                .into_iter()
                .filter(|nv| nv.node.admin_status == NodeAdminStatus::Online)
                .find_map(|nv| {
                    nv.node
                        .host_info
                        .agent_profiles
                        .into_iter()
                        .find(|p| p.id.eq_ignore_ascii_case(&profile_id))
                });
        }
        found
    };
    let fallback =
        build_endpoint_fallback_profile_options(&lease, &ws, &profile_id, profile_info.as_ref())
            .await;
    let degraded_note: Option<String>;

    if ws.status == WorkspaceStatus::Paused {
        degraded_note = Some("workspace is paused; live probing skipped".to_string());
    } else if let Some(ref node_id) = ws.assigned_node_id
        && let Ok(nv) = lease.get_node(node_id).await
    {
        if !taskflow_proto::is_sim_endpoint(&nv.node.endpoint)
            && nv.node.admin_status == NodeAdminStatus::Online
            && s.transport.is_tunnel_connected(node_id).await
        {
            let probe_req = WorkspaceAcpProfileOptionsRequest {
                agent_profile: profile_id.clone(),
                force: q.force,
            };
            let path = format!("/agent/v1/workspaces/{ws_id}/acp-profile-options");
            match s
                .transport
                .post_json(node_id, &path, &probe_req, Some(Duration::from_secs(14)))
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    match resp.json::<WorkspaceAcpProfileOptionsResponse>().await {
                        Ok(agent_resp) if agent_resp.source != "unavailable" => {
                            return Ok(Json(agent_resp));
                        }
                        Ok(agent_resp) => {
                            degraded_note = agent_resp.note;
                        }
                        Err(e) => {
                            degraded_note = Some(format!("decode probe response failed: {e}"));
                        }
                    }
                }
                Ok(resp) => {
                    let st = resp.status();
                    let err_body = resp.text().await.unwrap_or_default();
                    degraded_note = Some(if st == StatusCode::NOT_FOUND {
                        if err_body.to_ascii_lowercase().contains("not hosted on node") {
                            "workspace is not currently hosted on node; live probing skipped"
                                .to_string()
                        } else {
                            "node agent version does not support live ACP option probing"
                                .to_string()
                        }
                    } else {
                        format!("node returned HTTP {st} while probing ACP options")
                    });
                }
                Err(e) => {
                    degraded_note = Some(format!("probe RPC failed: {e}"));
                }
            }
        } else {
            degraded_note =
                Some("assigned node is offline or simulated; live probing skipped".to_string());
        }
    } else {
        degraded_note = Some("workspace is unbound; live probing skipped".to_string());
    }

    if let Some(fb) = fallback {
        return Ok(Json(fb));
    }
    Ok(Json(WorkspaceAcpProfileOptionsResponse {
        workspace_id: ws_id,
        agent_profile: profile_id,
        source: "unavailable".to_string(),
        note: degraded_note,
        ..Default::default()
    }))
}

async fn post_stream_ticket(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<StreamTicketResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        HOSTING_PROXY_ISSUE_TICKET,
        Destination::Component(ComponentRef::module("hosting-proxy")),
        IssueTicketMsg {
            workspace_id: ws_id,
        },
        MessageOptions::default(),
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(5))
        .await
        .map_err(map_hub_err)?;
    Ok(Json(decode_reply(reply)?))
}

#[derive(Debug, Deserialize, Default)]
struct ControlStreamQuery {
    since_seq: Option<u64>,
    ticket: Option<String>,
}

async fn request_proxy_stream(
    s: &HttpState,
    ws_id: &str,
    since_seq: u64,
    last_event_id: Option<String>,
) -> Result<taskflow_proto::TaskFlowResult<Response>, AppHttpError> {
    let handle = crate::messages::request_external_wait::<_, ProxyStreamResponseSlot>(
        &s.external,
        HOSTING_PROXY_STREAM,
        Destination::Component(ComponentRef::module("hosting-proxy")),
        ProxyStreamMsg {
            workspace_id: ws_id.to_string(),
            since_seq,
            last_event_id,
        },
        MessageOptions::default(),
    )
    .await
    .map_err(map_hub_err)?;
    let slot = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_hub_err)?;
    slot.result
        .lock()
        .unwrap()
        .take()
        .ok_or_else(|| AppHttpError(TaskFlowError::Internal("empty stream proxy slot".into())))
}

async fn get_workspace_stream(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<ControlStreamQuery>,
) -> Result<Response, AppHttpError> {
    let ticket_ok = if let Some(ref ticket) = q.ticket {
        let h = crate::messages::request_external_wait::<_, Value>(
            &s.external,
            HOSTING_PROXY_CONSUME_TICKET,
            Destination::Component(ComponentRef::module("hosting-proxy")),
            ConsumeTicketMsg {
                workspace_id: ws_id.clone(),
                ticket: ticket.clone(),
            },
            MessageOptions::default(),
        )
        .await
        .map_err(map_hub_err)?;
        let reply = h.wait(Duration::from_secs(5)).await.map_err(map_hub_err)?;
        decode_reply::<bool>(reply).unwrap_or(false)
    } else {
        false
    };

    if !ticket_ok {
        check_admin_auth(&s, &headers)?;
    }

    let last_event_id = headers
        .get("Last-Event-ID")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let since_seq = q
        .since_seq
        .or_else(|| last_event_id.as_deref().and_then(|v| v.trim().parse().ok()))
        .unwrap_or(0);

    let mut res = request_proxy_stream(&s, &ws_id, since_seq, last_event_id.clone()).await?;
    if let Err(TaskFlowError::NotFound(ref msg)) = res
        && msg.to_ascii_lowercase().contains("not hosted")
    {
        let already_activating = if let Ok(lease) = s.repo_handle.acquire() {
            if lease.is_workspace_control_activating(&ws_id) {
                true
            } else if let Ok(ws) = lease.get_workspace(&ws_id).await {
                lease.is_workspace_activating_on_node(&ws_id, ws.assigned_node_id.as_deref())
                    || lease.has_inflight_migration(&ws_id).await.unwrap_or(false)
            } else {
                false
            }
        } else {
            false
        };
        if already_activating {
            return Err(AppHttpError(TaskFlowError::Conflict(format!(
                "workspace {ws_id} is initializing on node; please retry shortly"
            ))));
        }
        let reattach_ok = match crate::messages::request_external_wait::<_, Value>(
            &s.external,
            CONTROL_WORKSPACES_REATTACH_IDLE,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceReattachIdleMsg {
                workspace_id: ws_id.clone(),
            },
            MessageOptions {
                lane_key: Some(format!("reattach:{ws_id}")),
                ..Default::default()
            },
        )
        .await
        {
            Ok(h) => match h.wait(Duration::from_secs(60)).await {
                Ok(reply) => decode_reply::<bool>(reply).unwrap_or(false),
                Err(_) => false,
            },
            Err(_) => false,
        };
        if reattach_ok {
            res = request_proxy_stream(&s, &ws_id, since_seq, last_event_id).await?;
        }
    }
    res.map_err(AppHttpError)
}

const DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT: Duration = Duration::from_secs(35);

fn workspace_input_hub_wait_timeout(payload: &WorkspaceInputPayload) -> Duration {
    match payload {
        WorkspaceInputPayload::SendTurn { .. }
        | WorkspaceInputPayload::CloseSession { .. }
        | WorkspaceInputPayload::CompleteSessionTurn { .. } => Duration::from_secs(30),
        WorkspaceInputPayload::AppendTurn { .. } => Duration::from_secs(22),
        _ => Duration::from_secs(15),
    }
}

async fn post_workspace_input(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(cmd): Json<WorkspaceInputCommand>,
) -> Result<Json<WorkspaceInputAck>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let wait_timeout = workspace_input_hub_wait_timeout(&cmd.payload);
    if let WorkspaceInputPayload::AppendTurn {
        ref prompt,
        ref attachments,
        allow_review_context,
        ref review_cycle_id,
        ..
    } = cmd.payload
    {
        if allow_review_context
            || review_cycle_id
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
        {
            return Err(TaskFlowError::InvalidRequest(
                "use /review-cycles/:cycle_id/notes to append supplemental review context".into(),
            )
            .into());
        }
        if prompt.trim().is_empty() && attachments.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "AppendTurn requires a non-empty prompt or at least one attachment".into(),
            )
            .into());
        }
        if prompt.trim().len() > taskflow_proto::MAX_QUEUED_TURN_PROMPT_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "AppendTurn prompt exceeds {} bytes",
                taskflow_proto::MAX_QUEUED_TURN_PROMPT_BYTES
            ))
            .into());
        }
        taskflow_proto::validate_turn_attachments(attachments)?;
    }
    if let WorkspaceInputPayload::Interrupt { ref item_id } = cmd.payload {
        tracing::info!(
            workspace_id = %ws_id,
            expected_epoch = cmd.expected_epoch,
            idempotency_key = %cmd.idempotency_key,
            item_id = ?item_id,
            "forwarding workspace Interrupt input to agent"
        );
    }
    match &cmd.payload {
        WorkspaceInputPayload::SendTurn { session_key, .. }
        | WorkspaceInputPayload::AppendTurn { session_key, .. }
        | WorkspaceInputPayload::CloseSession { session_key, .. }
            if taskflow_proto::is_review_subsession_key(&sanitize_session_key(session_key)) =>
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "refusing to mutate independent review subsession '{}'; use /review-cycles/:cycle_id/skip",
                sanitize_session_key(session_key)
            ))
            .into());
        }
        _ => {}
    }
    if let WorkspaceInputPayload::SendTurn { session_key, .. }
    | WorkspaceInputPayload::AppendTurn { session_key, .. } = &cmd.payload
    {
        let clean_sk = sanitize_session_key(session_key);
        let is_controlled = {
            let lease = s
                .repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            find_active_controlled_subsession(&lease, &ws_id, &clean_sk)
                .await?
                .is_some()
        };
        if is_controlled {
            return Err(
                TaskFlowError::Conflict(controlled_subsession_turn_conflict_message(&clean_sk))
                    .into(),
            );
        }
    }
    let close_session_info = match &cmd.payload {
        WorkspaceInputPayload::CloseSession {
            session_key, purge, ..
        } => {
            if *purge && !is_ephemeral_subsession_key(&sanitize_session_key(session_key)) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "refusing to purge non-ephemeral session '{}'",
                    sanitize_session_key(session_key)
                ))
                .into());
            }
            Some((session_key.clone(), *purge))
        }
        _ => None,
    };
    let config_option_change = match &cmd.payload {
        WorkspaceInputPayload::SetSessionConfigOption {
            session_key,
            config_id,
            value,
        } => Some((session_key.clone(), config_id.clone(), value.clone())),
        _ => None,
    };
    let send_turn_clear_autofix = match &cmd.payload {
        WorkspaceInputPayload::SendTurn {
            session_key,
            item_id,
            guard_auto_fix: None,
            ..
        } => Some((session_key.clone(), item_id.clone())),
        _ => None,
    };
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        HOSTING_PROXY_INPUT,
        Destination::Component(ComponentRef::module("hosting-proxy")),
        ProxyInputMsg {
            workspace_id: ws_id.clone(),
            cmd,
            skip_eval_gate_wait: false,
            allow_review_supplement: false,
            expected_review_cycle_id: None,
        },
        MessageOptions::default(),
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle.wait(wait_timeout).await.map_err(map_hub_err)?;
    let ack: WorkspaceInputAck = decode_reply(reply)?;
    if ack.accepted
        && let Ok(lease) = s.repo_handle.acquire()
    {
        if close_session_info.is_some() || send_turn_clear_autofix.is_some() {
            let _dispatch_guard = lease.acquire_workspace_dispatch_lock(&ws_id).await;
            if let Some((ref sk, purge)) = close_session_info {
                let _ = lease
                    .complete_session_idle_items_for_session(&ws_id, sk)
                    .await;
                if purge && is_ephemeral_subsession_key(&sanitize_session_key(sk)) {
                    let _ = lease
                        .mark_draft_subsession_destroyed_by_session_key(&ws_id, sk)
                        .await;
                }
            }
            if let Some((ref sk, ref iid)) = send_turn_clear_autofix {
                let _ = lease
                    .clear_session_item_guard_auto_fix(&ws_id, iid.as_deref(), sk)
                    .await;
                let _ = lease
                    .clear_session_item_review_auto_fix(&ws_id, iid.as_deref(), sk)
                    .await;
            }
        }
        if let Some((ref sk, ref cid, ref val)) = config_option_change {
            let _ = lease
                .update_session_idle_item_config_option(&ws_id, sk, cid, val)
                .await;
            if sanitize_session_key(sk) == "main"
                && let Ok(ws) = lease.get_workspace(&ws_id).await
            {
                let ws_default_prof = resolve_effective_acp_profile(
                    &lease,
                    None,
                    Some(&ws),
                    ws.assigned_node_id.as_deref(),
                )
                .await;
                let mut main_session_profile = None;
                if let Ok(handle) = crate::messages::request_external_wait::<_, Value>(
                    &s.external,
                    HOSTING_PROXY_RUNTIME,
                    Destination::Component(ComponentRef::module("hosting-proxy")),
                    ProxyRuntimeMsg {
                        workspace_id: ws_id.clone(),
                        tail_lines: 0,
                    },
                    MessageOptions::default(),
                )
                .await
                    && let Ok(Ok(reply)) = tokio::time::timeout(
                        Duration::from_secs(5),
                        handle.wait(Duration::from_secs(5)),
                    )
                    .await
                    && let Ok(snap) = decode_reply::<HostedWorkspaceSnapshot>(reply)
                {
                    main_session_profile = snap
                        .sessions
                        .iter()
                        .find(|sess| sanitize_session_key(&sess.session_key) == "main")
                        .map(|sess| sess.agent_profile.trim().to_string())
                        .filter(|p| !p.is_empty());
                }
                if main_session_profile.is_none()
                    && let Ok(items) = lease.list_workspace_items(&ws_id).await
                {
                    let mut main_items: Vec<TaskItem> = items
                        .into_iter()
                        .filter(|it| {
                            it.driver_mode == ExecutionDriverMode::AcpAgent
                                && it.is_multiturn_acp()
                                && matches!(
                                    it.status,
                                    TaskItemStatus::Running
                                        | TaskItemStatus::AwaitingInput
                                        | TaskItemStatus::SessionIdle
                                )
                                && it
                                    .acp_driver_config()
                                    .and_then(|c| c.session_key)
                                    .map(|k| sanitize_session_key(&k))
                                    .unwrap_or_else(|| "main".to_string())
                                    == "main"
                        })
                        .collect();
                    main_items.sort_by(|a, b| {
                        let a_live = matches!(
                            a.status,
                            TaskItemStatus::Running | TaskItemStatus::AwaitingInput
                        );
                        let b_live = matches!(
                            b.status,
                            TaskItemStatus::Running | TaskItemStatus::AwaitingInput
                        );
                        b_live
                            .cmp(&a_live)
                            .then_with(|| b.updated_at.cmp(&a.updated_at))
                    });
                    main_session_profile = main_items.into_iter().find_map(|it| {
                        it.acp_driver_config()
                            .map(|c| c.agent_profile.trim().to_string())
                            .filter(|p| !p.is_empty())
                    });
                }
                let main_profile_matches_default = main_session_profile
                    .as_deref()
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .is_none_or(|p| p.eq_ignore_ascii_case(&ws_default_prof));
                if main_profile_matches_default {
                    let patch = match cid.trim() {
                        "model" => Some(PatchWorkspaceRequest {
                            default_acp_model: Some(val.trim().to_string()),
                            ..Default::default()
                        }),
                        "thought_level" | "reasoning_effort" | "effort" => {
                            Some(PatchWorkspaceRequest {
                                default_acp_thought_level: Some(val.trim().to_string()),
                                ..Default::default()
                            })
                        }
                        "provider" => Some(PatchWorkspaceRequest {
                            default_acp_model: Some(String::new()),
                            default_acp_thought_level: Some(String::new()),
                            ..Default::default()
                        }),
                        _ => None,
                    };
                    if let Some(patch_req) = patch {
                        let _ = lease.patch_workspace(&ws_id, patch_req).await;
                    }
                }
            }
        }
    }
    Ok(Json(ack))
}

async fn get_cluster_agent_profiles(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<ClusterAgentProfilesResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let nodes = lease.list_nodes().await?;

    let mut by_id: BTreeMap<String, ClusterAgentProfileView> = BTreeMap::new();
    for nv in nodes {
        let online = nv.node.admin_status == NodeAdminStatus::Online
            && nv.node.health_status == NodeHealthStatus::Healthy
            && s.transport.is_node_schedulable_transport(&nv.node).await;
        for ap in &nv.node.host_info.agent_profiles {
            let entry = by_id
                .entry(ap.id.clone())
                .or_insert_with(|| ClusterAgentProfileView {
                    profile: ap.clone(),
                    node_ids: Vec::new(),
                });
            if !entry.profile.available && ap.available {
                entry.profile = ap.clone();
            }
            if online && ap.available && !entry.node_ids.contains(&nv.node.node_id) {
                entry.node_ids.push(nv.node.node_id.clone());
            }
        }
    }

    Ok(Json(ClusterAgentProfilesResponse {
        profiles: by_id.into_values().collect(),
    }))
}

const MANUAL_PROFILE_REFRESH_RPC_TIMEOUT: Duration = Duration::from_secs(30);
const TURN_PREFLIGHT_PROFILE_HEAL_TIMEOUT: Duration = Duration::from_secs(8);

async fn refresh_node_profiles_via_tunnel(
    lease: &TaskFlowRepo,
    transport: &AgentTransport,
    node_id: &str,
    req: &RefreshNodeProfilesRequest,
    rpc_timeout: Duration,
) -> taskflow_proto::TaskFlowResult<ControlRefreshNodeProfilesResponse> {
    let nv = lease.get_node(node_id).await?;
    if taskflow_proto::is_sim_endpoint(&nv.node.endpoint) {
        return Err(TaskFlowError::InvalidRequest(
            "simulated node does not support live ACP profile refresh".into(),
        ));
    }
    if !transport.is_tunnel_connected(node_id).await {
        return Err(TaskFlowError::Conflict(format!(
            "node {node_id} reverse tunnel is not connected"
        )));
    }
    let resp = transport
        .post_json(
            node_id,
            "/agent/v1/profiles/refresh",
            req,
            Some(rpc_timeout),
        )
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("node {node_id} profile refresh RPC failed: {e}"))
        })?;
    let status = resp.status();
    if status == StatusCode::NOT_FOUND {
        return Err(TaskFlowError::Conflict(
            "node agent version does not support live profile refresh; please upgrade agent".into(),
        ));
    }
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        let detail = body.trim();
        let msg = if detail.is_empty() {
            format!("node {node_id} profile refresh returned HTTP {status}")
        } else {
            format!("node {node_id} profile refresh returned HTTP {status}: {detail}")
        };
        return Err(TaskFlowError::Internal(msg));
    }
    let agent_resp: RefreshNodeProfilesResponse = resp.json().await.map_err(|e| {
        TaskFlowError::Internal(format!("decode node {node_id} profile refresh error: {e}"))
    })?;
    let updated_at = if agent_resp.refreshed_at.trim().is_empty() {
        None
    } else {
        Some(agent_resp.refreshed_at.as_str())
    };
    let mut updated_node = lease
        .sync_node_agent_profiles(node_id, &agent_resp.agent_profiles, updated_at)
        .await?;
    transport.enrich_node_view(&mut updated_node).await;
    Ok(ControlRefreshNodeProfilesResponse {
        node: updated_node,
        agent_profiles: agent_resp.agent_profiles,
        capability_tags: agent_resp.capability_tags,
        changed: agent_resp.changed,
        env_source: agent_resp.env_source,
        effective_path_summary: agent_resp.effective_path_summary,
        refreshed_at: agent_resp.refreshed_at,
    })
}

async fn post_refresh_node_profiles(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    req: Option<Json<RefreshNodeProfilesRequest>>,
) -> Result<Json<ControlRefreshNodeProfilesResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let req = req.map(|Json(r)| r).unwrap_or_default();
    let res = Box::pin(refresh_node_profiles_via_tunnel(
        &lease,
        &s.transport,
        &node_id,
        &req,
        MANUAL_PROFILE_REFRESH_RPC_TIMEOUT,
    ))
    .await?;
    Ok(Json(res))
}

async fn post_submit_workspace_turn(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<SubmitWorkspaceTurnRequest>,
) -> Result<Json<SubmitWorkspaceTurnResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let resp = Box::pin(submit_workspace_turn_inner(&s, ws_id.clone(), req)).await?;
    if let Ok(lease) = s.repo_handle.acquire()
        && let Ok(ws) = lease.get_workspace(&ws_id).await
        && let Some(ref node_id) = ws.assigned_node_id
    {
        s.self_inspection
            .record_node_dispatch_with_source(node_id, "submit_turn")
            .await;
    }
    Ok(Json(resp))
}

async fn list_workspace_queued_turns(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<ListWorkspaceQueuedTurnsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let _ = lease.get_workspace(&ws_id).await?;
    let queued_turns = lease.list_workspace_queued_turns(&ws_id).await?;
    Ok(Json(ListWorkspaceQueuedTurnsResponse {
        workspace_id: ws_id,
        queued_turns,
    }))
}

async fn delete_workspace_queued_turn(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, queue_id)): Path<(String, String)>,
) -> Result<Json<DeleteWorkspaceQueuedTurnResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let _dispatch_guard = lease.acquire_workspace_dispatch_lock(&ws_id).await;
    let _ = lease.get_workspace(&ws_id).await?;
    let queued_turn = lease
        .delete_workspace_queued_turn(&ws_id, &queue_id)
        .await?;
    let queued_turns = lease.list_workspace_queued_turns(&ws_id).await?;
    Ok(Json(DeleteWorkspaceQueuedTurnResponse {
        workspace_id: ws_id,
        deleted: true,
        queued_turn,
        queued_turns,
    }))
}

async fn try_dispatch_next_queued_turn_rpc(s: &HttpState, ws_id: &str) -> bool {
    if let Ok(h) = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_DISPATCH_NEXT,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceDispatchNextMsg {
            workspace_id: ws_id.to_string(),
            preferred_item_id: None,
        },
        MessageOptions {
            lane_key: Some(format!("dispatch:{ws_id}")),
            ..Default::default()
        },
    )
    .await
        && let Ok(reply) = h.wait(DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT).await
        && let Ok(val) = decode_reply::<Value>(reply)
        && val.get("dispatched").and_then(Value::as_bool) == Some(true)
    {
        return true;
    }
    false
}

fn norm_opt_str(val: &Option<String>) -> Option<&str> {
    val.as_deref().map(str::trim).filter(|s| !s.is_empty())
}

struct AppendTargetCheck<'a> {
    session_key: &'a str,
    agent_profile: &'a str,
    permission_mode: Option<AcpPermissionMode>,
    target_node_id: Option<&'a str>,
    req_model: Option<&'a str>,
    req_thought_level: Option<&'a str>,
    enforce_ws_default_match: bool,
    is_promote: bool,
}

fn append_dest_phrase(is_promote: bool, detail: &str) -> String {
    if is_promote {
        format!("已置顶待{detail}优先执行")
    } else {
        format!("已加入提交队列待{detail}执行")
    }
}

fn check_append_active_eligibility_inner<'a>(
    ws: &taskflow_proto::Workspace,
    active_item: Option<&'a TaskItem>,
    target: &AppendTargetCheck<'_>,
    blocking_review: Option<&taskflow_proto::WorkspaceReviewCycle>,
) -> Result<&'a TaskItem, String> {
    let is_promote = target.is_promote;
    match ws.status {
        WorkspaceStatus::Active => {}
        WorkspaceStatus::AwaitingInput => {
            return Err(format!(
                "当前工作区正在等待交互或审批输入，暂无法轮中追加，{}",
                append_dest_phrase(is_promote, "确认后")
            ));
        }
        WorkspaceStatus::Paused => {
            return Err(format!(
                "工作区处于暂停状态，{}",
                append_dest_phrase(is_promote, "恢复后")
            ));
        }
        WorkspaceStatus::Migrating => {
            return Err(format!(
                "工作区正在迁移中，{}",
                append_dest_phrase(is_promote, "迁移完成后")
            ));
        }
        WorkspaceStatus::Blocked => {
            return Err(format!(
                "工作区当前受阻，{}",
                append_dest_phrase(is_promote, "重试恢复后")
            ));
        }
        WorkspaceStatus::Idle
            if active_item.is_some_and(|it| {
                it.status == taskflow_proto::TaskItemStatus::SessionIdle && !it.is_multiturn_acp()
            }) =>
        {
            let it = active_item.expect("checked above");
            return Err(format!(
                "上一单轮任务 {} 正在等待状态提交与归档收尾（{}%），暂无法立即派发，{}",
                it.item_id,
                it.progress_pct,
                append_dest_phrase(is_promote, "归档提交完成后")
            ));
        }
        _ => {
            return Err(format!(
                "工作区当前不处于执行中，{}",
                append_dest_phrase(is_promote, "本轮结束后")
            ));
        }
    }
    if ws.pending_interaction.is_some() {
        return Err(format!(
            "当前工作区存在待处理的交互或审批请求，暂无法轮中追加，{}",
            append_dest_phrase(is_promote, "确认后")
        ));
    }
    let Some(active_item) = active_item else {
        return Err(format!(
            "当前工作区暂无可追加的活跃执行任务，{}",
            if is_promote {
                "已置顶待优先执行".to_string()
            } else {
                "已加入提交队列待执行".to_string()
            }
        ));
    };
    if active_item.status != taskflow_proto::TaskItemStatus::Running {
        return Err(format!(
            "当前活跃任务并非运行中状态，暂无法轮中追加，{}",
            append_dest_phrase(is_promote, "本轮结束后")
        ));
    }
    if ws.assigned_node_id.is_none() {
        return Err(format!(
            "工作区尚未绑定执行节点，{}",
            append_dest_phrase(is_promote, "节点就绪后")
        ));
    }
    if let Some(target_nid) = target.target_node_id
        && ws.assigned_node_id.as_deref() != Some(target_nid)
    {
        return Err(if is_promote {
            "目标执行节点与当前托管节点不一致，无法追加到当前节点会话，已置顶待节点匹配或人工调整后处理".to_string()
        } else {
            "目标执行节点与当前托管节点不一致，无法追加到当前节点会话，已加入提交队列待节点匹配或人工调整后处理".to_string()
        });
    }
    if active_item.driver_mode != ExecutionDriverMode::AcpAgent {
        return Err(format!(
            "当前正在执行的任务非 ACP 会话，无法轮中追加，{}",
            append_dest_phrase(is_promote, "当前任务完成后")
        ));
    }
    let Some(active_cfg) = active_item.acp_driver_config() else {
        return Err(format!(
            "当前 ACP 任务配置不完整，无法轮中追加，{}",
            append_dest_phrase(is_promote, "本轮结束后")
        ));
    };
    let active_sk = sanitize_session_key(active_cfg.session_key.as_deref().unwrap_or("main"));
    if let Some(cyc) = blocking_review {
        return Err(format!(
            "当前工作区处于自动评审事务屏障保护期 ({})，暂不可轮中追加，{}",
            cyc.status.as_str(),
            append_dest_phrase(is_promote, "评审闭环或释放后")
        ));
    }
    if active_cfg
        .session_key
        .as_deref()
        .is_some_and(is_review_subsession_key)
    {
        return Err(format!(
            "当前正在执行独立只读评审子会话，暂不可轮中追加，{}",
            append_dest_phrase(is_promote, "评审完成后")
        ));
    }
    if active_cfg.review_auto_fix.is_some() {
        return Err(format!(
            "当前正在执行自动评审收口轮，暂不可轮中追加，{}",
            append_dest_phrase(is_promote, "评审闭环后")
        ));
    }
    if active_cfg.turn_id.is_some() {
        return Err(format!(
            "当前正在执行自动化子会话验收/回收轮，暂不可轮中追加，{}",
            append_dest_phrase(is_promote, "本轮结束后")
        ));
    }
    if active_cfg.guard_auto_fix.is_some() {
        return Err(format!(
            "当前正在执行自动化门禁修复轮，暂不可轮中追加，{}",
            append_dest_phrase(is_promote, "本轮结束后")
        ));
    }
    if active_cfg.session_mode != SessionMode::MultiTurn && active_sk != "main" {
        return Err(format!(
            "当前处于隔离单轮任务执行中，不支持轮中追加，{}",
            append_dest_phrase(is_promote, "本轮结束后")
        ));
    }
    let target_sk = sanitize_session_key(target.session_key);
    if active_sk != target_sk {
        return Err(format!(
            "当前正在执行会话「{active_sk}」，暂不能直接追加到会话「{target_sk}」，{}",
            append_dest_phrase(is_promote, "本轮结束后")
        ));
    }
    if !target.agent_profile.trim().is_empty()
        && !active_cfg.agent_profile.trim().is_empty()
        && !target
            .agent_profile
            .eq_ignore_ascii_case(active_cfg.agent_profile.trim())
    {
        return Err(format!(
            "指令绑定的智能体与当前运行会话不一致，{}",
            append_dest_phrase(is_promote, "本轮结束后")
        ));
    }
    if let Some(req_pm) = target.permission_mode
        && req_pm != active_cfg.permission_mode
    {
        return Err(if is_promote {
            "排队指令的权限审批模式与当前运行会话不一致，为保障审批边界已置顶待本轮结束后优先执行"
                .to_string()
        } else {
            "指令的权限审批模式与当前运行会话不一致，为保障审批边界已加入提交队列待本轮结束后执行"
                .to_string()
        });
    }
    let ws_defaults_match_active = ws
        .default_acp_profile
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none_or(|wp| wp.eq_ignore_ascii_case(active_cfg.agent_profile.trim()));
    let ws_def_model = if ws_defaults_match_active {
        norm_opt_str(&ws.default_acp_model)
    } else {
        None
    };
    let active_cfg_model = norm_opt_str(&active_cfg.model);
    let active_model = active_cfg_model.or(ws_def_model);
    let target_model = target.req_model.map(str::trim).filter(|s| !s.is_empty());
    let model_mismatch = if target.enforce_ws_default_match {
        match (target_model, active_cfg_model) {
            (Some(pm), _) => active_model != Some(pm),
            (None, Some(am)) => ws_def_model != Some(am),
            (None, None) => false,
        }
    } else {
        target_model.is_some_and(|pm| active_model != Some(pm))
    };
    if model_mismatch {
        return Err(if is_promote {
            "排队指令指定的模型与当前运行会话不一致，无法轮中追加，已置顶待本轮结束后优先执行"
                .to_string()
        } else {
            "指令指定的模型与当前运行会话不一致，无法轮中追加，已加入提交队列待本轮结束后执行"
                .to_string()
        });
    }
    let ws_def_thought = if ws_defaults_match_active {
        norm_opt_str(&ws.default_acp_thought_level)
    } else {
        None
    };
    let active_cfg_thought = norm_opt_str(&active_cfg.thought_level);
    let active_thought = active_cfg_thought.or(ws_def_thought);
    let target_thought = target
        .req_thought_level
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let thought_mismatch = if target.enforce_ws_default_match {
        match (target_thought, active_cfg_thought) {
            (Some(pt), _) => active_thought != Some(pt),
            (None, Some(at)) => ws_def_thought != Some(at),
            (None, None) => false,
        }
    } else {
        target_thought.is_some_and(|pt| active_thought != Some(pt))
    };
    if thought_mismatch {
        return Err(if is_promote {
            "排队指令指定的思考等级与当前运行会话不一致，无法轮中追加，已置顶待本轮结束后优先执行"
                .to_string()
        } else {
            "指令指定的思考等级与当前运行会话不一致，无法轮中追加，已加入提交队列待本轮结束后执行"
                .to_string()
        });
    }
    Ok(active_item)
}

fn check_append_active_eligibility<'a>(
    ws: &taskflow_proto::Workspace,
    active_item: Option<&'a TaskItem>,
    promoted: &taskflow_proto::WorkspaceQueuedTurn,
    blocking_review: Option<&taskflow_proto::WorkspaceReviewCycle>,
) -> Result<&'a TaskItem, String> {
    check_append_active_eligibility_inner(
        ws,
        active_item,
        &AppendTargetCheck {
            session_key: &promoted.session_key,
            agent_profile: &promoted.agent_profile,
            permission_mode: Some(promoted.permission_mode),
            target_node_id: promoted.target_node_id.as_deref(),
            req_model: promoted.model.as_deref(),
            req_thought_level: promoted.thought_level.as_deref(),
            enforce_ws_default_match: true,
            is_promote: true,
        },
        blocking_review,
    )
}

fn check_append_active_eligibility_for_submit<'a>(
    ws: &taskflow_proto::Workspace,
    active_item: &'a TaskItem,
    params: &NormalizedWorkspaceTurnParams,
    req: &SubmitWorkspaceTurnRequest,
) -> Result<&'a TaskItem, String> {
    check_append_active_eligibility_inner(
        ws,
        Some(active_item),
        &AppendTargetCheck {
            session_key: &params.session_key,
            agent_profile: req.agent_profile.as_deref().unwrap_or(""),
            permission_mode: req.permission_mode,
            target_node_id: req.target_node_id.as_deref(),
            req_model: req.model.as_deref(),
            req_thought_level: req.thought_level.as_deref(),
            enforce_ws_default_match: false,
            is_promote: false,
        },
        None,
    )
}

fn is_definitive_append_pre_execution_rejection(err: &TaskFlowError) -> bool {
    match err {
        TaskFlowError::Conflict(msg) => {
            let lower = msg.to_ascii_lowercase();
            !lower.contains("timeout") && !lower.contains("timed out")
        }
        TaskFlowError::EpochFenced(_)
        | TaskFlowError::NodeBusy(_)
        | TaskFlowError::NodeNotSchedulable(_) => true,
        TaskFlowError::InvalidRequest(msg) => {
            let lower = msg.to_ascii_lowercase();
            msg.contains("422")
                || lower.contains("unknown variant")
                || msg.contains("AppendTurn requires")
        }
        _ => false,
    }
}

fn map_append_turn_error_reason(err_msg: &str, is_promote: bool) -> String {
    let lower = err_msg.to_ascii_lowercase();
    let msg =
        if lower.contains("awaiting user interaction") || lower.contains("permission approval") {
            "当前会话正在等待审批或交互输入，无法轮中追加，已置顶待确认后优先执行"
        } else if lower.contains("automated subsession") {
            "当前正在执行自动化子会话验收/回收轮，暂不可轮中追加，已置顶待本轮结束后优先执行"
        } else if lower.contains("guard auto-fix") {
            "当前正在执行自动化门禁修复轮，暂不可轮中追加，已置顶待本轮结束后优先执行"
        } else if lower.contains("review remediation") || lower.contains("read-only review") {
            "当前正在执行自动评审或评审收口轮，暂不可轮中追加，已置顶待评审闭环后优先执行"
        } else if lower.contains("paused") || lower.contains("quiescing") {
            "工作区处于暂停或停机整理中，无法轮中追加，已置顶待恢复后优先执行"
        } else if lower.contains("does not support mid-turn append")
            || lower.contains("method not found")
            || lower.contains("-32601")
        {
            "当前 ACP 智能体不支持轮中追加，已置顶待本轮结束后优先执行"
        } else if lower.contains("initializing")
            || lower.contains("finalizing")
            || lower.contains("finalized")
        {
            "当前会话仍在启动或收尾中，暂无法追加，已置顶待就绪后优先执行"
        } else if lower.contains("multiturn")
            || lower.contains("does not match requested session")
            || lower.contains("not the active acp item")
        {
            "当前会话形态或活跃会话不匹配，无法轮中追加，已置顶待本轮结束后优先执行"
        } else if lower.contains("migrating") {
            "工作区正在迁移中，已置顶待迁移完成后优先执行"
        } else if lower.contains("upgrading") {
            "托管节点正在升级中，已置顶待升级完成后优先执行"
        } else if lower.contains("tunnel") && lower.contains("offline") {
            "托管节点反向隧道离线，暂无法轮中追加，已置顶待重连后优先执行"
        } else if lower.contains("stopping")
            || lower.contains("cancelled")
            || lower.contains("unhealthy")
            || lower.contains("closed before")
            || lower.contains("ended before")
            || lower.contains("no active acp turn")
        {
            "当前轮正在结束，已置顶待下一轮优先执行"
        } else if lower.contains("timed out") || lower.contains("timeout") {
            "等待会话接收追加指令超时，已置顶待本轮结束后优先执行"
        } else {
            "当前无法轮中追加，已置顶待本轮结束后优先执行"
        };
    if is_promote {
        msg.to_string()
    } else {
        msg.replace("已置顶", "已加入提交队列")
            .replace("优先执行", "执行")
    }
}

async fn release_queued_turn_with_retry(
    lease: &taskflow_storage::TaskFlowRepo,
    ws_id: &str,
    queue_id: &str,
) -> taskflow_proto::TaskFlowResult<()> {
    match lease.release_workspace_queued_turn(queue_id, None).await {
        Ok(released) => {
            if !released {
                tracing::warn!(
                    workspace_id = %ws_id,
                    queue_id = %queue_id,
                    "release_workspace_queued_turn affected 0 rows while releasing DISPATCHING turn"
                );
            }
            Ok(())
        }
        Err(first_err) => {
            tracing::warn!(
                workspace_id = %ws_id,
                queue_id = %queue_id,
                error = %first_err,
                "release_workspace_queued_turn failed; retrying once"
            );
            let released = lease.release_workspace_queued_turn(queue_id, None).await?;
            if !released {
                tracing::warn!(
                    workspace_id = %ws_id,
                    queue_id = %queue_id,
                    "release_workspace_queued_turn retry affected 0 rows"
                );
            }
            Ok(())
        }
    }
}

async fn promote_workspace_queued_turn(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, queue_id)): Path<(String, String)>,
    body: Option<Json<PromoteWorkspaceQueuedTurnRequest>>,
) -> Result<Json<PromoteWorkspaceQueuedTurnResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Box::pin(promote_workspace_queued_turn_inner(
        &s, ws_id, queue_id, body,
    ))
    .await
    .map(Json)
}

async fn promote_workspace_queued_turn_inner(
    s: &HttpState,
    ws_id: String,
    queue_id: String,
    body: Option<Json<PromoteWorkspaceQueuedTurnRequest>>,
) -> Result<PromoteWorkspaceQueuedTurnResponse, AppHttpError> {
    let delivery_mode = body
        .as_ref()
        .map(|b| b.0.effective_delivery_mode())
        .unwrap_or(PromoteWorkspaceQueuedTurnDeliveryMode::PinOnly);
    let cancel_review_cycle = body.as_ref().is_some_and(|b| b.0.cancel_review_cycle);
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (dg, eval_timed_out) = lease
        .acquire_workspace_dispatch_lock_after_review_eval(&ws_id, Duration::from_millis(3000))
        .await;
    let mut dispatch_guard = Some(dg);
    let mut ws = lease.get_workspace(&ws_id).await?;
    let blocking_review = lease.get_blocking_review_cycle(&ws_id).await?;
    let eval_in_flight = lease.is_review_eval_in_flight(&ws_id);
    let closure_in_flight = lease.is_pre_checkpoint_settlement_in_flight(&ws_id)
        || lease.is_post_commit_closure_in_flight(&ws_id);
    let review_eval_in_flight = eval_timed_out || eval_in_flight || closure_in_flight;
    let promoted = lease
        .promote_workspace_queued_turn(&ws_id, &queue_id)
        .await?;
    let active_item =
        find_blocking_item_healing_orphaned_single_turn(&lease, &ws_id, &mut ws).await?;

    let mut action = "PROMOTED".to_string();
    let mut fallback_reason: Option<String> = None;

    if let Some(ref rev_cyc) = blocking_review {
        match delivery_mode {
            PromoteWorkspaceQueuedTurnDeliveryMode::PinOnly => {
                let _ = dispatch_guard.take();
                fallback_reason =
                    Some("已置顶，将在当前评审闭环或人工释放屏障后优先执行".to_string());
            }
            PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive => {
                let active_sk = sanitize_session_key(&rev_cyc.source_session_key);
                let queued_sk = sanitize_session_key(&promoted.session_key);
                let pre_err = if matches!(
                    ws.status,
                    WorkspaceStatus::Migrating | WorkspaceStatus::Paused | WorkspaceStatus::Blocked
                ) {
                    Some(format!(
                        "当前工作区处于 {} 状态，暂无法追加评审补充信息，已置顶待恢复后优先执行",
                        ws.status.as_str()
                    ))
                } else if let Some(target_nid) = promoted.target_node_id.as_deref()
                    && ws.assigned_node_id.as_deref() != Some(target_nid)
                {
                    Some(
                        "目标执行节点与当前托管节点不一致，无法追加评审补充信息，已置顶待匹配后处理"
                            .to_string(),
                    )
                } else if active_sk != queued_sk {
                    Some(format!(
                        "当前自动评审归属会话「{active_sk}」，暂不能直接将「{queued_sk}」的排队指令追加为评审补充信息，已置顶待释放后优先执行"
                    ))
                } else {
                    None
                };
                if let Some(reason) = pre_err {
                    let _ = dispatch_guard.take();
                    action = "PROMOTED_FALLBACK_QUEUED".to_string();
                    fallback_reason = Some(reason);
                } else {
                    let claimed = lease
                        .claim_workspace_queued_turn_by_id(&ws_id, &queue_id)
                        .await?;
                    let Some(claimed) = claimed else {
                        let _ = dispatch_guard.take();
                        action = "PROMOTED_FALLBACK_QUEUED".to_string();
                        fallback_reason =
                            Some("当前已有排队指令正在派发中，已置顶待随后优先执行".to_string());
                        let queued_turns = lease.list_workspace_queued_turns(&ws_id).await?;
                        return Ok(PromoteWorkspaceQueuedTurnResponse {
                            workspace_id: ws_id,
                            queue_id,
                            action,
                            queued_turns,
                            dispatched_turn: None,
                            fallback_reason,
                            review_cycle: None,
                            review_note_delivered_live: None,
                        });
                    };
                    let secrets = crate::review_orchestrator::load_workspace_redaction_secrets(
                        &lease, &ws_id,
                    )
                    .await;
                    let note =
                        match crate::review_orchestrator::prepare_redacted_review_supplemental_note(
                            &claimed.prompt,
                            claimed.attachments.clone(),
                            rev_cyc.status,
                            &secrets,
                        ) {
                            Ok(n) => n,
                            Err(e) => {
                                let _ =
                                    release_queued_turn_with_retry(&lease, &ws_id, &queue_id).await;
                                let _ = dispatch_guard.take();
                                let queued_turns =
                                    lease.list_workspace_queued_turns(&ws_id).await?;
                                return Ok(PromoteWorkspaceQueuedTurnResponse {
                                    workspace_id: ws_id,
                                    queue_id,
                                    action: "PROMOTED_FALLBACK_QUEUED".to_string(),
                                    queued_turns,
                                    dispatched_turn: None,
                                    fallback_reason: Some(format!("无法转为评审补充信息：{e}")),
                                    review_cycle: None,
                                    review_note_delivered_live: None,
                                });
                            }
                        };
                    let updated_cycle = match lease
                        .append_review_cycle_supplemental_note(
                            &ws_id,
                            &rev_cyc.cycle_id,
                            note.clone(),
                        )
                        .await
                    {
                        Ok(c) => c,
                        Err(e) => {
                            let _ = release_queued_turn_with_retry(&lease, &ws_id, &queue_id).await;
                            let _ = dispatch_guard.take();
                            let queued_turns = lease.list_workspace_queued_turns(&ws_id).await?;
                            return Ok(PromoteWorkspaceQueuedTurnResponse {
                                workspace_id: ws_id,
                                queue_id,
                                action: "PROMOTED_FALLBACK_QUEUED".to_string(),
                                queued_turns,
                                dispatched_turn: None,
                                fallback_reason: Some(format!("记录评审补充信息失败：{e}")),
                                review_cycle: None,
                                review_note_delivered_live: None,
                            });
                        }
                    };
                    if !lease.complete_workspace_queued_turn(&queue_id).await? {
                        let _ = lease.delete_workspace_queued_turn(&ws_id, &queue_id).await;
                    }
                    let live_target =
                        crate::review_orchestrator::resolve_live_review_supplement_target(
                            &ws,
                            &updated_cycle,
                        );
                    let expected_epoch = ws.current_epoch;
                    let cycle_id = rev_cyc.cycle_id.clone();
                    let _ = dispatch_guard.take();
                    drop(lease);
                    let (final_cycle, delivered_live, _detail) = Box::pin(
                        crate::review_orchestrator::deliver_review_supplemental_note_live(
                            &s.external,
                            &s.repo_handle,
                            &ws_id,
                            expected_epoch,
                            &cycle_id,
                            &note,
                            live_target,
                            updated_cycle,
                        ),
                    )
                    .await;
                    let after_lease = s
                        .repo_handle
                        .acquire()
                        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                    let queued_turns = after_lease.list_workspace_queued_turns(&ws_id).await?;
                    return Ok(PromoteWorkspaceQueuedTurnResponse {
                        workspace_id: ws_id,
                        queue_id,
                        action: "PROMOTED_AND_APPENDED_REVIEW_NOTE".to_string(),
                        queued_turns,
                        dispatched_turn: None,
                        fallback_reason: None,
                        review_cycle: Some(final_cycle),
                        review_note_delivered_live: Some(delivered_live),
                    });
                }
            }
            PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive => {
                if !cancel_review_cycle {
                    let _ = dispatch_guard.take();
                    action = "PROMOTED_FALLBACK_QUEUED".to_string();
                    fallback_reason = Some(
                        "当前存在活跃评审屏障，如需立即中断评审并插队执行请确认跳过评审"
                            .to_string(),
                    );
                } else {
                    let cycle_id = rev_cyc.cycle_id.clone();
                    let _ = dispatch_guard.take();
                    drop(lease);
                    let action_resp: taskflow_proto::ReviewCycleActionResponse =
                        Box::pin(dispatch_review_cycle_action_command(
                            s,
                            crate::messages::WorkspaceReviewCycleActionMsg {
                                workspace_id: ws_id.clone(),
                                cycle_id,
                                kind: crate::messages::WorkspaceReviewCycleActionKind::Skip {
                                    reason: Some("interrupted by user queued-turn promote".into()),
                                    advance_baseline: false,
                                },
                            },
                        ))
                        .await?;
                    let dispatched_next = action_resp.dispatched_next;
                    let after_lease = s
                        .repo_handle
                        .acquire()
                        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                    let queued_turns = after_lease.list_workspace_queued_turns(&ws_id).await?;
                    let final_action = if dispatched_next
                        || !queued_turns.iter().any(|q| q.queue_id == queue_id)
                    {
                        "PROMOTED_AND_DISPATCHED".to_string()
                    } else {
                        "PROMOTED_AND_INTERRUPTED".to_string()
                    };
                    return Ok(PromoteWorkspaceQueuedTurnResponse {
                        workspace_id: ws_id,
                        queue_id,
                        action: final_action,
                        queued_turns,
                        dispatched_turn: None,
                        fallback_reason: None,
                        review_cycle: None,
                        review_note_delivered_live: None,
                    });
                }
            }
        }
    } else if review_eval_in_flight {
        let _ = dispatch_guard.take();
        let is_closure_only = !eval_timed_out && !eval_in_flight && closure_in_flight;
        match delivery_mode {
            PromoteWorkspaceQueuedTurnDeliveryMode::PinOnly => {
                fallback_reason = Some(if is_closure_only {
                    "当前任务正在收尾提交状态，已置顶等待收尾通过后按序调度".to_string()
                } else {
                    "当前工作区正在执行独立评审门禁评估，已置顶等待评估完成后调度".to_string()
                });
            }
            PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive
            | PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive => {
                action = "PROMOTED_FALLBACK_QUEUED".to_string();
                fallback_reason = Some(if is_closure_only {
                    "当前任务正在收尾提交状态，已置顶待收尾通过后再处理".to_string()
                } else {
                    "当前工作区正在执行独立评审门禁评估，已置顶待评审评估状态稳定后再处理"
                        .to_string()
                });
            }
        }
        let queued_turns = lease.list_workspace_queued_turns(&ws_id).await?;
        return Ok(PromoteWorkspaceQueuedTurnResponse {
            workspace_id: ws_id,
            queue_id,
            action,
            queued_turns,
            dispatched_turn: None,
            fallback_reason,
            review_cycle: None,
            review_note_delivered_live: None,
        });
    } else if active_item.is_none()
        && matches!(ws.status, WorkspaceStatus::Idle | WorkspaceStatus::Active)
    {
        let _ = dispatch_guard.take();
        if Box::pin(try_dispatch_next_queued_turn_rpc(s, &ws_id)).await {
            action = "PROMOTED_AND_DISPATCHED".to_string();
        }
    } else if ws.status == WorkspaceStatus::Unbound {
        let _ = dispatch_guard.take();
        let _ = s.external.publish(
            WORKSPACE_SCHEDULABLE,
            Destination::Broadcast,
            WorkspaceSchedulableEvent {
                workspace_id: ws_id.clone(),
            },
            MessageOptions::default(),
            PublishPolicy::DropNewest,
        );
    } else if delivery_mode == PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive {
        match check_append_active_eligibility(&ws, active_item.as_ref(), &promoted, None) {
            Err(reason) => {
                let _ = dispatch_guard.take();
                action = "PROMOTED_FALLBACK_QUEUED".to_string();
                fallback_reason = Some(reason);
            }
            Ok(active) => {
                let claimed = lease
                    .claim_workspace_queued_turn_by_id(&ws_id, &queue_id)
                    .await?;
                let _ = dispatch_guard.take();
                let Some(claimed) = claimed else {
                    action = "PROMOTED_FALLBACK_QUEUED".to_string();
                    fallback_reason =
                        Some("当前已有排队指令正在派发中，已置顶待随后优先执行".to_string());
                    let queued_turns = lease.list_workspace_queued_turns(&ws_id).await?;
                    tracing::info!(
                        workspace_id = %ws_id,
                        queue_id = %queue_id,
                        ?delivery_mode,
                        action = %action,
                        fallback_reason = ?fallback_reason,
                        "promoted queued turn fallback before claim"
                    );
                    return Ok(PromoteWorkspaceQueuedTurnResponse {
                        workspace_id: ws_id,
                        queue_id,
                        action,
                        queued_turns,
                        dispatched_turn: None,
                        fallback_reason,
                        review_cycle: None,
                        review_note_delivered_live: None,
                    });
                };
                let cmd = WorkspaceInputCommand {
                    expected_epoch: ws.current_epoch,
                    idempotency_key: format!("append-{}", claimed.queue_id),
                    payload: WorkspaceInputPayload::AppendTurn {
                        session_key: claimed.session_key.clone(),
                        item_id: Some(active.item_id.clone()),
                        prompt: claimed.prompt.clone(),
                        attachments: claimed.attachments.clone(),
                        turn_id: Some(claimed.queue_id.clone()),
                        allow_review_context: false,
                        review_cycle_id: None,
                    },
                };
                let rpc_res = match crate::messages::request_external_wait::<_, Value>(
                    &s.external,
                    HOSTING_PROXY_INPUT,
                    Destination::Component(ComponentRef::module("hosting-proxy")),
                    ProxyInputMsg {
                        workspace_id: ws_id.clone(),
                        cmd,
                        skip_eval_gate_wait: false,
                        allow_review_supplement: false,
                        expected_review_cycle_id: None,
                    },
                    MessageOptions::default(),
                )
                .await
                {
                    Ok(h) => match h.wait(Duration::from_secs(22)).await {
                        Ok(reply) => decode_reply::<WorkspaceInputAck>(reply),
                        Err(e) => Err(map_hub_err(e)),
                    },
                    Err(e) => Err(map_hub_err(e)),
                };
                match rpc_res {
                    Ok(ack) if ack.accepted => {
                        if !lease.complete_workspace_queued_turn(&queue_id).await? {
                            tracing::error!(
                                workspace_id = %ws_id,
                                queue_id = %queue_id,
                                "complete_workspace_queued_turn affected 0 rows after accepted AppendTurn; deleting row to prevent duplicate execution"
                            );
                            let _ = lease.delete_workspace_queued_turn(&ws_id, &queue_id).await;
                        }
                        if let Err(err) =
                            Box::pin(lease.auto_resolve_session_soft_todos_on_user_turn(
                                &ws_id,
                                &claimed.session_key,
                                &claimed.created_at,
                            ))
                            .await
                        {
                            tracing::warn!(
                                workspace_id = %ws_id,
                                queue_id = %queue_id,
                                error = %err,
                                "auto_resolve_session_soft_todos_on_user_turn failed after PROMOTED_AND_APPENDED"
                            );
                        }
                        action = "PROMOTED_AND_APPENDED".to_string();
                    }
                    Ok(_) => {
                        release_queued_turn_with_retry(&lease, &ws_id, &queue_id).await?;
                        action = "PROMOTED_FALLBACK_QUEUED".to_string();
                        fallback_reason =
                            Some("当前无法轮中追加，已置顶待本轮结束后优先执行".to_string());
                    }
                    Err(err) => {
                        let err_str = err.to_string();
                        tracing::warn!(
                            workspace_id = %ws_id,
                            queue_id = %queue_id,
                            error = %err_str,
                            "AppendTurn RPC returned error during queued turn promote"
                        );
                        if is_definitive_append_pre_execution_rejection(&err) {
                            release_queued_turn_with_retry(&lease, &ws_id, &queue_id).await?;
                            let reason = map_append_turn_error_reason(&err_str, true);
                            let mut post_ws = lease.get_workspace(&ws_id).await?;
                            let post_active = find_blocking_item_healing_orphaned_single_turn(
                                &lease,
                                &ws_id,
                                &mut post_ws,
                            )
                            .await?
                            .is_some();
                            if !post_active
                                && matches!(
                                    post_ws.status,
                                    WorkspaceStatus::Idle | WorkspaceStatus::Active
                                )
                                && Box::pin(try_dispatch_next_queued_turn_rpc(s, &ws_id)).await
                            {
                                action = "PROMOTED_AND_DISPATCHED".to_string();
                            } else {
                                action = "PROMOTED_FALLBACK_QUEUED".to_string();
                                fallback_reason = Some(reason);
                            }
                        } else {
                            const AMBIGUOUS_ERR_MSG: &str = "追加指令投递结果未确认（通信超时或链路中断），为防重复执行已标记为派发失败，请核查当前会话后再决定重试或撤销";
                            match lease
                                .fail_workspace_queued_turn(&queue_id, AMBIGUOUS_ERR_MSG)
                                .await
                            {
                                Ok(true) => {}
                                Ok(false) => {
                                    tracing::error!(
                                        workspace_id = %ws_id,
                                        queue_id = %queue_id,
                                        "fail_workspace_queued_turn affected 0 rows after ambiguous AppendTurn error"
                                    );
                                }
                                Err(first_fail_err) => {
                                    tracing::warn!(
                                        workspace_id = %ws_id,
                                        queue_id = %queue_id,
                                        error = %first_fail_err,
                                        "fail_workspace_queued_turn failed after ambiguous AppendTurn error; retrying once"
                                    );
                                    let _ = lease
                                        .fail_workspace_queued_turn(&queue_id, AMBIGUOUS_ERR_MSG)
                                        .await;
                                }
                            }
                            action = "PROMOTED_FALLBACK_QUEUED".to_string();
                            fallback_reason = Some(AMBIGUOUS_ERR_MSG.to_string());
                        }
                    }
                }
            }
        }
    } else if delivery_mode == PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive
        && let Some(active) = active_item
        && matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
        )
        && ws.assigned_node_id.is_some()
    {
        let _ = dispatch_guard.take();
        let cmd = WorkspaceInputCommand {
            expected_epoch: ws.current_epoch,
            idempotency_key: format!("promote-int-{}", uuid::Uuid::new_v4().simple()),
            payload: WorkspaceInputPayload::Interrupt {
                item_id: Some(active.item_id),
            },
        };
        if let Ok(h) = crate::messages::request_external_wait::<_, Value>(
            &s.external,
            HOSTING_PROXY_INPUT,
            Destination::Component(ComponentRef::module("hosting-proxy")),
            ProxyInputMsg {
                workspace_id: ws_id.clone(),
                cmd,
                skip_eval_gate_wait: false,
                allow_review_supplement: false,
                expected_review_cycle_id: None,
            },
            MessageOptions::default(),
        )
        .await
            && let Ok(reply) = h.wait(Duration::from_secs(10)).await
            && decode_reply::<WorkspaceInputAck>(reply).is_ok()
        {
            action = "PROMOTED_AND_INTERRUPTED".to_string();
        }
    }

    drop(dispatch_guard);
    let queued_turns = lease.list_workspace_queued_turns(&ws_id).await?;
    if action == "PROMOTED_AND_DISPATCHED"
        && let Some(still_present) = queued_turns.iter().find(|q| q.queue_id == queue_id)
    {
        if still_present.status == taskflow_proto::WorkspaceQueuedTurnStatus::Failed {
            action = "PROMOTED_FALLBACK_QUEUED".to_string();
            fallback_reason = still_present
                .last_error
                .clone()
                .or(fallback_reason)
                .or_else(|| Some("该排队指令派发失败，请检查错误信息后重试或撤销".to_string()));
        } else if delivery_mode == PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive {
            action = "PROMOTED_FALLBACK_QUEUED".to_string();
            fallback_reason = fallback_reason
                .or_else(|| Some("当前已改由其他任务优先执行，该指令已保留在队首等待".to_string()));
        } else {
            action = "PROMOTED".to_string();
        }
    }
    tracing::info!(
        workspace_id = %ws_id,
        queue_id = %queue_id,
        ?delivery_mode,
        action = %action,
        fallback_reason = ?fallback_reason,
        remaining_queue_len = queued_turns.len(),
        "completed queued turn promote request"
    );
    Ok(PromoteWorkspaceQueuedTurnResponse {
        workspace_id: ws_id,
        queue_id,
        action,
        queued_turns,
        dispatched_turn: None,
        fallback_reason,
        review_cycle: None,
        review_note_delivered_live: None,
    })
}

async fn fetch_live_workspace_runtime_snapshot(
    s: &HttpState,
    ws_id: &str,
) -> Option<HostedWorkspaceSnapshot> {
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        HOSTING_PROXY_RUNTIME,
        Destination::Component(ComponentRef::module("hosting-proxy")),
        ProxyRuntimeMsg {
            workspace_id: ws_id.to_string(),
            tail_lines: 0,
        },
        MessageOptions::default(),
    )
    .await
    .ok()?;
    let reply = tokio::time::timeout(Duration::from_secs(3), handle.wait(Duration::from_secs(3)))
        .await
        .ok()?
        .ok()?;
    decode_reply::<HostedWorkspaceSnapshot>(reply).ok()
}

fn hydrate_managed_subsessions(
    subs: &mut [taskflow_proto::WorkspaceManagedSubsession],
    items: &[TaskItem],
    live_snap: Option<&HostedWorkspaceSnapshot>,
) {
    let item_by_id: std::collections::HashMap<&str, &TaskItem> =
        items.iter().map(|it| (it.item_id.as_str(), it)).collect();
    for sub in subs.iter_mut() {
        let linked_item = item_by_id.get(sub.item_id.as_str()).copied().or_else(|| {
            items
                .iter()
                .filter(|it| {
                    it.driver_mode == ExecutionDriverMode::AcpAgent
                        && it
                            .acp_driver_config()
                            .and_then(|c| c.session_key)
                            .is_some_and(|k| sanitize_session_key(&k) == sub.session_key)
                })
                .max_by(|a, b| a.updated_at.cmp(&b.updated_at))
        });
        if let Some(cfg) = linked_item.and_then(|it| it.acp_driver_config()) {
            let prof = cfg.agent_profile.trim();
            if !prof.is_empty() {
                sub.agent_profile = Some(prof.to_string());
            }
            sub.model = cfg
                .model
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            sub.thought_level = cfg
                .thought_level
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string);
        }
        if let Some(sess) = live_snap.and_then(|snap| {
            snap.sessions
                .iter()
                .find(|s| sanitize_session_key(&s.session_key) == sub.session_key)
        }) {
            if sub.agent_profile.is_none() {
                let prof = sess.agent_profile.trim();
                if !prof.is_empty() {
                    sub.agent_profile = Some(prof.to_string());
                }
            }
            if let Some(m) = sess
                .current_model
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
            {
                sub.model = Some(m.to_string());
            }
            if let Some(tl) = sess
                .current_thought_level
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
            {
                sub.thought_level = Some(tl.to_string());
            }
            let last_act = sess.last_activity_at.trim();
            if !last_act.is_empty() {
                sub.last_activity_at = Some(last_act.to_string());
            }
            sub.live_turn_count = Some(sess.turn_count);
            sub.live_event_count = Some(sess.event_count);
        }
    }
}

fn build_focus_repo_env_overrides(
    ws: &Workspace,
    focus_repos: &[String],
) -> std::collections::BTreeMap<String, String> {
    let mut env_overrides = std::collections::BTreeMap::new();
    if focus_repos.is_empty() {
        return env_overrides;
    }
    env_overrides.insert("TASKFLOW_FOCUS_REPOS".to_string(), focus_repos.join(","));
    if let Some(ref pds) = ws.process_data_store
        && pds.enabled
        && pds.is_multi_repo()
    {
        let eff = pds.effective_repos();
        let mut mounts = Vec::new();
        let mut all_subdir = true;
        for rid in focus_repos {
            let Some(found) = eff.iter().find(|r| r.repo_id.eq_ignore_ascii_case(rid)) else {
                all_subdir = false;
                break;
            };
            let clean = found
                .mount_path
                .trim()
                .replace('\\', "/")
                .trim_matches('/')
                .to_string();
            if clean.is_empty() || clean == "." {
                all_subdir = false;
                break;
            }
            if !mounts.iter().any(|m: &String| m == &clean) {
                mounts.push(clean);
            }
        }
        if all_subdir && !mounts.is_empty() {
            env_overrides.insert("TASKFLOW_FOCUS_REPO_MOUNTS".to_string(), mounts.join(","));
        }
    }
    env_overrides
}

async fn list_managed_subsessions(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<ListManagedSubsessionsResponse>, AppHttpError> {
    check_admin_or_orchestrator_auth(&s, &headers, &ws_id)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let _ = lease.get_workspace(&ws_id).await?;
    let mut subsessions = lease.list_workspace_managed_subsessions(&ws_id).await?;
    let items = lease.list_workspace_items(&ws_id).await.unwrap_or_default();
    let live_snap = if !subsessions.is_empty() {
        fetch_live_workspace_runtime_snapshot(&s, &ws_id).await
    } else {
        None
    };
    hydrate_managed_subsessions(&mut subsessions, &items, live_snap.as_ref());
    Ok(Json(ListManagedSubsessionsResponse { subsessions }))
}

#[allow(clippy::too_many_arguments)]
fn build_managed_subsession_brief_markdown(
    subsession_id: &str,
    session_key: &str,
    title: &str,
    goal: &str,
    context_brief: &str,
    context_files: &[String],
    focus_repos: &[String],
    out_of_scope_repos: &[String],
    read_only_repos: &[String],
    prompt: &str,
) -> String {
    let mut out = format!(
        "# 受控子会话任务简报：{title}\n\n\
         - 子会话 ID：`{subsession_id}`\n\
         - 会话通道：`{session_key}`\n\
         - 父会话：`main`\n\
         - 目标：{goal}\n"
    );
    if !focus_repos.is_empty() {
        out.push_str(&format!(
            "- 聚焦子仓 (focus_repos)：{}\n",
            focus_repos.join(", ")
        ));
    }
    if !out_of_scope_repos.is_empty() || !read_only_repos.is_empty() {
        let mut parts = Vec::new();
        if !out_of_scope_repos.is_empty() {
            parts.push(format!(
                "非本次修改目标仓：[{}]",
                out_of_scope_repos.join(", ")
            ));
        }
        if !read_only_repos.is_empty() {
            parts.push(format!(
                "只读依赖仓 (READ_ONLY_PULL)：[{}]",
                read_only_repos.join(", ")
            ));
        }
        out.push_str(&format!("- 子仓边界约束：{}\n", parts.join("；")));
    }
    out.push('\n');
    if !context_brief.trim().is_empty() {
        out.push_str(&format!(
            "## 背景与前置上下文\n\n{}\n\n",
            context_brief.trim()
        ));
    }
    if !context_files.is_empty() {
        out.push_str("## 关联参考文件\n\n");
        for f in context_files {
            if !f.trim().is_empty() {
                out.push_str(&format!("- `{}`\n", f.trim()));
            }
        }
        out.push('\n');
    }
    out.push_str(&format!("## 执行指令\n\n{}\n", prompt.trim()));
    out
}

async fn create_managed_subsession(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<CreateManagedSubsessionRequest>,
) -> Result<(StatusCode, Json<CreateManagedSubsessionResponse>), AppHttpError> {
    check_admin_or_orchestrator_auth(&s, &headers, &ws_id)?;
    let title = req.title.trim().to_string();
    let goal = req.goal.trim().to_string();
    let prompt_body = req.prompt.trim().to_string();
    if title.is_empty() || goal.is_empty() || prompt_body.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "title, goal, and prompt are required for controlled subsession creation".into(),
        )
        .into());
    }

    let mut focus_repos: Vec<String> = Vec::new();
    let mut seen_focus = std::collections::HashSet::new();
    for raw_rid in req.focus_repos {
        let clean = raw_rid.trim().to_string();
        if !clean.is_empty() && seen_focus.insert(clean.to_ascii_lowercase()) {
            focus_repos.push(clean);
        }
    }

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    if matches!(
        ws.status,
        WorkspaceStatus::Migrating | WorkspaceStatus::Paused
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is {} and cannot create a controlled subsession",
            ws.workspace_id,
            ws.status.as_str()
        ))
        .into());
    }

    let (out_of_scope_repos, read_only_repos) = if let Some(ref pds) = ws.process_data_store
        && pds.enabled
        && pds.is_multi_repo()
    {
        let eff = pds.effective_repos();
        let mut normalized_focus = Vec::with_capacity(focus_repos.len());
        for rid in &focus_repos {
            let Some(found) = eff.iter().find(|r| r.repo_id.eq_ignore_ascii_case(rid)) else {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "unknown repo_id '{rid}' in focus_repos for workspace '{ws_id}'"
                ))
                .into());
            };
            if found.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "READ_ONLY_PULL repository '{}' cannot be targeted in subsession focus_repos",
                    found.repo_id
                ))
                .into());
            }
            normalized_focus.push(found.repo_id.clone());
        }
        focus_repos = normalized_focus;
        let focus_low: std::collections::HashSet<String> =
            focus_repos.iter().map(|s| s.to_ascii_lowercase()).collect();
        let ro: Vec<String> = eff
            .iter()
            .filter(|r| r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull)
            .map(|r| r.repo_id.clone())
            .collect();
        let non_target: Vec<String> = if !focus_low.is_empty() {
            eff.iter()
                .filter(|r| {
                    r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull
                        && !focus_low.contains(&r.repo_id.to_ascii_lowercase())
                })
                .map(|r| r.repo_id.clone())
                .collect()
        } else {
            Vec::new()
        };
        (non_target, ro)
    } else if !focus_repos.is_empty() {
        let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) else {
            return Err(TaskFlowError::InvalidRequest(
                "focus_repos requires an enabled process_data_store".to_string(),
            )
            .into());
        };
        if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
            return Err(TaskFlowError::InvalidRequest(
                "SINGLE_ROOT READ_ONLY_PULL workspace does not allow focus_repos write targets"
                    .to_string(),
            )
            .into());
        }
        if !focus_repos
            .iter()
            .all(|rid| rid.eq_ignore_ascii_case("default"))
        {
            return Err(TaskFlowError::InvalidRequest(
                "SINGLE_ROOT workspace only allows 'default' in focus_repos".to_string(),
            )
            .into());
        }
        focus_repos = vec!["default".to_string()];
        (Vec::new(), Vec::new())
    } else {
        (Vec::new(), Vec::new())
    };

    let ws_items = lease.list_workspace_items(&ws_id).await.unwrap_or_default();
    let agent_profile = if let Some(explicit_profile) = req
        .agent_profile
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        canonicalize_and_validate_acp_profile_for_node(
            &lease,
            &s.transport,
            None,
            ws.assigned_node_id.as_deref(),
            explicit_profile,
        )
        .await?
    } else {
        resolve_and_validate_fallback_acp_profile_for_node(
            &lease,
            &s.transport,
            &ws,
            &ws_items,
            None,
        )
        .await?
    };

    let subsession_id = format!(
        "SUB-{}",
        uuid::Uuid::new_v4().simple().to_string()[..8].to_uppercase()
    );
    let session_key = format!("sub-{}", subsession_id[4..].to_ascii_lowercase());
    let brief_path = format!("subsessions/{subsession_id}/BRIEF.md");
    let context_brief = req
        .context_brief
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_string();
    let brief_md = build_managed_subsession_brief_markdown(
        &subsession_id,
        &session_key,
        &title,
        &goal,
        &context_brief,
        &req.context_files,
        &focus_repos,
        &out_of_scope_repos,
        &read_only_repos,
        &prompt_body,
    );

    if matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. }) {
        let _ = commit_and_maybe_dispatch_workspace_files(
            &s,
            &ws.workspace_id,
            vec![WorkspaceFileOp::UpsertBytes {
                path: brief_path.clone(),
                content: brief_md.into_bytes(),
            }],
            None,
            &format!("chore(taskflow): create controlled subsession {subsession_id} brief"),
            true,
        )
        .await?;
    }

    let task = lease
        .create_work_task(
            &ws_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: format!("[子会话 {subsession_id}] {title}"),
                goal_description: goal.clone(),
                priority: TaskPriority::P2,
                task_params: serde_json::json!({
                    "controlled_subsession_id": subsession_id,
                    "parent_session_key": "main",
                    "session_key": session_key,
                    "brief_path": brief_path,
                    "focus_repos": focus_repos,
                }),
            },
        )
        .await?;

    let mut sub_prompt = format!(
        "[TaskFlow 受控隔离子会话 {subsession_id}]\n\
         - 任务目标：{goal}\n\
         - 上下文说明文件：`{brief_path}`"
    );
    if !focus_repos.is_empty() {
        sub_prompt.push_str(&format!("\n- 聚焦子仓：{}", focus_repos.join(", ")));
    }
    if !out_of_scope_repos.is_empty() || !read_only_repos.is_empty() {
        sub_prompt.push_str(&format!(
            "\n- 修改边界：非目标仓 [{}]；只读依赖仓 [{}]",
            out_of_scope_repos.join(", "),
            read_only_repos.join(", ")
        ));
    }
    if !context_brief.is_empty() {
        sub_prompt.push_str(&format!("\n- 前置上下文：\n{context_brief}"));
    }
    if !req.context_files.is_empty() {
        sub_prompt.push_str(&format!("\n- 参考文件：{}", req.context_files.join(", ")));
    }
    sub_prompt.push_str(
        "\n- 门禁与测试效率：工作区已启用的 AgentManagedGuards 会在本轮结束后自动执行；开发期请优先对直接修改的包/测试文件运行定向测试，避免在轮末重复执行全仓自动门禁命令（除非定位失败）。",
    );
    sub_prompt.push_str(&format!("\n\n[具体执行指令]\n{prompt_body}"));

    let trigger_now = req.trigger_immediately.unwrap_or(true);
    let mut driver_cfg = serde_json::json!({
        "agent_profile": agent_profile,
        "session_key": session_key,
        "session_mode": "SINGLE_TURN",
        "permission_mode": req.permission_mode.unwrap_or(AcpPermissionMode::AutoInWorkspace),
        "prompt": sub_prompt,
    });
    let live_snap = fetch_live_workspace_runtime_snapshot(&s, &ws_id).await;
    let live_main_sess = live_snap.as_ref().and_then(|snap| {
        snap.sessions.iter().find(|sess| {
            sanitize_session_key(&sess.session_key) == "main"
                && sess.agent_profile.eq_ignore_ascii_case(&agent_profile)
        })
    });
    let inherit_ws_defaults =
        workspace_defaults_match_target_profile(&lease, &ws, &agent_profile, None).await;
    let latest_main_cfg = find_latest_main_acp_item(&ws_items)
        .map(|(_, cfg)| cfg)
        .filter(|cfg| cfg.agent_profile.eq_ignore_ascii_case(&agent_profile));
    if let Some(map) = driver_cfg.as_object_mut() {
        let explicit_model = req
            .model
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string);
        let live_main_model = live_main_sess
            .and_then(|sess| sess.current_model.as_deref())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string);
        let chosen_model = explicit_model
            .clone()
            .or(live_main_model)
            .or_else(|| {
                if inherit_ws_defaults {
                    ws.default_acp_model.clone()
                } else {
                    None
                }
            })
            .or_else(|| latest_main_cfg.as_ref().and_then(|c| c.model.clone()));
        if let Some(m) = chosen_model.clone() {
            map.insert("model".into(), Value::String(m));
        }
        let is_orch = chosen_model
            .as_deref()
            .is_some_and(|m| m.to_ascii_lowercase().contains("orchestrator"));
        let live_main_tl = (!is_orch)
            .then(|| {
                live_main_sess
                    .and_then(|sess| sess.current_thought_level.as_deref())
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .map(str::to_string)
            })
            .flatten();
        let chosen_tl = req
            .thought_level
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
            .or(live_main_tl)
            .or_else(|| {
                if inherit_ws_defaults && !is_orch {
                    ws.default_acp_thought_level.clone()
                } else {
                    None
                }
            })
            .or_else(|| {
                if !is_orch {
                    latest_main_cfg
                        .as_ref()
                        .and_then(|c| c.thought_level.clone())
                } else {
                    None
                }
            });
        if let Some(tl) = chosen_tl {
            map.insert("thought_level".into(), Value::String(tl));
        }
        if !trigger_now {
            map.insert("auto_dispatch".into(), Value::Bool(false));
        }
    }

    let focus_env_overrides = build_focus_repo_env_overrides(&ws, &focus_repos);
    let item = lease
        .create_task_item(
            &ws_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: title.clone(),
                depends_on: Vec::new(),
                exec_type: "PROCESS".to_string(),
                driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
                driver_config: Some(driver_cfg),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: focus_env_overrides,
                resumable: true,
                cross_platform: true,
            },
        )
        .await?;

    let mut subsession = lease
        .create_managed_subsession(taskflow_storage::CreateManagedSubsessionRecord {
            subsession_id: subsession_id.clone(),
            workspace_id: ws_id.clone(),
            session_key: session_key.clone(),
            parent_session_key: "main".to_string(),
            title,
            goal,
            context_brief,
            context_files: req.context_files,
            focus_repos,
            task_id: task.task_id,
            item_id: item.item_id.clone(),
        })
        .await?;
    hydrate_managed_subsessions(
        std::slice::from_mut(&mut subsession),
        std::slice::from_ref(&item),
        None,
    );
    lease.emit_workspace_subsessions_updated(&ws_id).await;

    let dispatch_state = if !trigger_now {
        "QUEUED_MANUAL".to_string()
    } else if ws.status == WorkspaceStatus::Unbound {
        let _ = s.external.publish(
            WORKSPACE_SCHEDULABLE,
            Destination::Broadcast,
            WorkspaceSchedulableEvent {
                workspace_id: ws_id.clone(),
            },
            MessageOptions::default(),
            PublishPolicy::DropNewest,
        );
        "SCHEDULING".to_string()
    } else {
        let h = crate::messages::request_external_wait::<_, Value>(
            &s.external,
            CONTROL_WORKSPACES_DISPATCH_NEXT,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceDispatchNextMsg {
                workspace_id: ws_id.clone(),
                preferred_item_id: Some(item.item_id.clone()),
            },
            MessageOptions {
                lane_key: Some(format!("dispatch:{ws_id}")),
                ..Default::default()
            },
        )
        .await
        .map_err(map_hub_err)?;
        let reply = h
            .wait(DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT)
            .await
            .map_err(map_hub_err)?;
        let val = decode_reply::<Value>(reply)?;
        if val.get("deferred").and_then(Value::as_bool) == Some(true) {
            "QUEUED_AFTER_CURRENT_TURN".to_string()
        } else if val.get("dispatched").and_then(Value::as_bool) == Some(true) {
            "DISPATCHED".to_string()
        } else {
            "QUEUED".to_string()
        }
    };

    Ok((
        StatusCode::CREATED,
        Json(CreateManagedSubsessionResponse {
            subsession,
            brief_path,
            dispatch_state,
        }),
    ))
}

async fn apply_skip_item_idempotent(
    lease: &TaskFlowRepo,
    item_id: &str,
    reason: &str,
) -> taskflow_proto::TaskFlowResult<()> {
    match lease
        .apply_task_item_action(item_id, TaskItemAction::Skip, Some(reason))
        .await
    {
        Ok(_) => Ok(()),
        Err(TaskFlowError::Conflict(msg)) => match lease.get_task_item(item_id).await {
            Ok(it)
                if matches!(
                    it.status,
                    TaskItemStatus::Completed | TaskItemStatus::Skipped
                ) =>
            {
                Ok(())
            }
            Ok(it) => Err(TaskFlowError::Conflict(format!(
                "cannot skip item '{item_id}' in status {:?}: {msg}",
                it.status
            ))),
            Err(e) => Err(e),
        },
        Err(e) => Err(e),
    }
}

#[allow(clippy::too_many_arguments)]
async fn destroy_managed_subsession_with_conflict_retry(
    s: &HttpState,
    ws_id: &str,
    session_key: &str,
    reclaim_rec: Value,
    was_live: bool,
) -> taskflow_proto::TaskFlowResult<bool> {
    let delays_ms: &[u64] = if was_live {
        &[100, 150, 200, 300, 400, 500, 500]
    } else {
        &[100, 200]
    };
    let mut attempt = 0usize;
    loop {
        match crate::subsession_lifecycle::destroy_ephemeral_draft_subsession(
            &s.repo_handle,
            Some(&s.git_handle),
            &s.transport,
            ws_id,
            session_key,
            None,
            Some(reclaim_rec.clone()),
            false,
        )
        .await
        {
            Ok(destroyed) => return Ok(destroyed),
            Err(TaskFlowError::Conflict(msg)) if attempt < delays_ms.len() => {
                let wait_ms = delays_ms[attempt];
                attempt += 1;
                tracing::debug!(
                    workspace_id = %ws_id,
                    session_key = %session_key,
                    attempt,
                    wait_ms,
                    error = %msg,
                    "CloseSession returned Conflict while tearing down subsession; backing off and retrying"
                );
                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn review_managed_subsession(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, sub_id)): Path<(String, String)>,
    Json(req): Json<ReviewManagedSubsessionRequest>,
) -> Result<Json<ReviewManagedSubsessionResponse>, AppHttpError> {
    check_admin_or_orchestrator_auth(&s, &headers, &ws_id)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    if ws.status == WorkspaceStatus::Migrating {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is MIGRATING and cannot review controlled subsession '{sub_id}'",
            ws.workspace_id
        ))
        .into());
    }
    let sub = lease.get_managed_subsession(&ws_id, &sub_id).await?;

    if sub.status == ManagedSubsessionStatus::Destroyed {
        return match req.decision {
            ManagedSubsessionReviewDecision::Accept => {
                if sub.review_decision == Some(ManagedSubsessionReviewDecision::Cancel) {
                    Err(TaskFlowError::Conflict(format!(
                        "controlled subsession '{sub_id}' is already CANCELLED and DESTROYED"
                    ))
                    .into())
                } else {
                    Ok(Json(ReviewManagedSubsessionResponse {
                        subsession: sub,
                        next_item_id: None,
                        destroyed: true,
                    }))
                }
            }
            ManagedSubsessionReviewDecision::Cancel => {
                if sub.review_decision == Some(ManagedSubsessionReviewDecision::Cancel) {
                    Ok(Json(ReviewManagedSubsessionResponse {
                        subsession: sub,
                        next_item_id: None,
                        destroyed: true,
                    }))
                } else {
                    Err(TaskFlowError::Conflict(format!(
                        "controlled subsession '{sub_id}' is already ACCEPTED and DESTROYED"
                    ))
                    .into())
                }
            }
            ManagedSubsessionReviewDecision::Rework => Err(TaskFlowError::Conflict(format!(
                "controlled subsession '{sub_id}' is already DESTROYED"
            ))
            .into()),
        };
    }
    if sub.status == ManagedSubsessionStatus::Accepted
        && matches!(
            req.decision,
            ManagedSubsessionReviewDecision::Rework | ManagedSubsessionReviewDecision::Cancel
        )
    {
        return Err(TaskFlowError::Conflict(format!(
            "controlled subsession '{sub_id}' is already ACCEPTED and cannot be modified"
        ))
        .into());
    }
    if sub.status == ManagedSubsessionStatus::Cancelled
        && matches!(
            req.decision,
            ManagedSubsessionReviewDecision::Accept | ManagedSubsessionReviewDecision::Rework
        )
    {
        return Err(TaskFlowError::Conflict(format!(
            "controlled subsession '{sub_id}' is already CANCELLED and cannot transition to {:?}",
            req.decision
        ))
        .into());
    }

    let note = req
        .note
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string);

    match req.decision {
        ManagedSubsessionReviewDecision::Accept => {
            if matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. }) {
                let review_path = format!("subsessions/{sub_id}/REVIEW.md");
                let review_md = format!(
                    "# 受控子会话验收记录：{}\n\n\
                     - 子会话 ID：`{}`\n\
                     - 会话通道：`{}`\n\
                     - 验收结论：`ACCEPT`\n\
                     - 返工次数：{}\n\
                     - 验收备注：{}\n\
                     - 时间：{}\n",
                    sub.title,
                    sub.subsession_id,
                    sub.session_key,
                    sub.rework_count,
                    note.as_deref().unwrap_or("验收通过"),
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                );
                let _ = commit_and_maybe_dispatch_workspace_files(
                    &s,
                    &ws_id,
                    vec![WorkspaceFileOp::UpsertBytes {
                        path: review_path,
                        content: review_md.into_bytes(),
                    }],
                    None,
                    &format!("chore(taskflow): record subsession {sub_id} acceptance"),
                    true,
                )
                .await;
            }
            if let Ok(prev_it) = lease.get_task_item(&sub.item_id).await
                && matches!(
                    prev_it.status,
                    TaskItemStatus::Pending
                        | TaskItemStatus::Ready
                        | TaskItemStatus::Paused
                        | TaskItemStatus::Failed
                )
            {
                apply_skip_item_idempotent(
                    &lease,
                    &prev_it.item_id,
                    "accepted and closed by main session",
                )
                .await?;
            }
            let accepted_sub = lease
                .mark_managed_subsession_accepted(&ws_id, &sub_id, note.as_deref())
                .await?;
            let reclaim_rec = serde_json::json!({
                "subsession_id": sub.subsession_id,
                "title": sub.title,
                "session_key": sub.session_key,
                "decision": "ACCEPT",
                "note": note,
                "destroyed_reason": "main_accepted",
            });
            match destroy_managed_subsession_with_conflict_retry(
                &s,
                &ws_id,
                &sub.session_key,
                reclaim_rec,
                false,
            )
            .await
            {
                Ok(_) => {
                    let updated = lease
                        .mark_managed_subsession_destroyed(&ws_id, &sub_id)
                        .await?;
                    lease.emit_workspace_subsessions_updated(&ws_id).await;
                    if let Ok(h) = crate::messages::request_external_wait::<_, Value>(
                        &s.external,
                        CONTROL_WORKSPACES_DISPATCH_NEXT,
                        Destination::Component(ComponentRef::module("state-ledger")),
                        WorkspaceDispatchNextMsg {
                            workspace_id: ws_id.clone(),
                            preferred_item_id: None,
                        },
                        MessageOptions {
                            lane_key: Some(format!("dispatch:{ws_id}")),
                            ..Default::default()
                        },
                    )
                    .await
                    {
                        tokio::spawn(async move {
                            let _ = h.wait(DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT).await;
                        });
                    }
                    Ok(Json(ReviewManagedSubsessionResponse {
                        subsession: updated,
                        next_item_id: None,
                        destroyed: true,
                    }))
                }
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %ws_id,
                        subsession_id = %sub_id,
                        session_key = %sub.session_key,
                        error = %err,
                        "physical purge of accepted controlled subsession failed; keeping status ACCEPTED for retry/sweep"
                    );
                    lease.emit_workspace_subsessions_updated(&ws_id).await;
                    Ok(Json(ReviewManagedSubsessionResponse {
                        subsession: accepted_sub,
                        next_item_id: None,
                        destroyed: false,
                    }))
                }
            }
        }
        ManagedSubsessionReviewDecision::Cancel => {
            if matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. }) {
                let review_path = format!("subsessions/{sub_id}/REVIEW.md");
                let review_md = format!(
                    "# 受控子会话作废记录：{}\n\n\
                     - 子会话 ID：`{}`\n\
                     - 会话通道：`{}`\n\
                     - 验收结论：`CANCEL`（作废关闭）\n\
                     - 返工次数：{}\n\
                     - 作废原因：{}\n\
                     - 时间：{}\n",
                    sub.title,
                    sub.subsession_id,
                    sub.session_key,
                    sub.rework_count,
                    note.as_deref().unwrap_or("main 主会话作废关闭"),
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                );
                let _ = commit_and_maybe_dispatch_workspace_files(
                    &s,
                    &ws_id,
                    vec![WorkspaceFileOp::UpsertBytes {
                        path: review_path,
                        content: review_md.into_bytes(),
                    }],
                    None,
                    &format!("chore(taskflow): record subsession {sub_id} cancellation"),
                    true,
                )
                .await;
            }
            let skip_reason = note.as_deref().unwrap_or("cancelled by main session");
            let mut was_live = false;
            if let Ok(prev_it) = lease.get_task_item(&sub.item_id).await {
                was_live = matches!(
                    prev_it.status,
                    TaskItemStatus::Running | TaskItemStatus::AwaitingInput
                );
                if was_live && ws.assigned_node_id.is_some() {
                    let cmd = WorkspaceInputCommand {
                        expected_epoch: ws.current_epoch,
                        idempotency_key: format!("sub-cancel-{}", uuid::Uuid::new_v4().simple()),
                        payload: WorkspaceInputPayload::Interrupt {
                            item_id: Some(prev_it.item_id.clone()),
                        },
                    };
                    if let Ok(h) = crate::messages::request_external_wait::<_, Value>(
                        &s.external,
                        HOSTING_PROXY_INPUT,
                        Destination::Component(ComponentRef::module("hosting-proxy")),
                        ProxyInputMsg {
                            workspace_id: ws_id.clone(),
                            cmd,
                            skip_eval_gate_wait: true,
                            allow_review_supplement: false,
                            expected_review_cycle_id: None,
                        },
                        MessageOptions::default(),
                    )
                    .await
                    {
                        let _ = tokio::time::timeout(
                            Duration::from_secs(5),
                            h.wait(Duration::from_secs(5)),
                        )
                        .await;
                    }
                }
                if matches!(
                    prev_it.status,
                    TaskItemStatus::Pending
                        | TaskItemStatus::Ready
                        | TaskItemStatus::Running
                        | TaskItemStatus::AwaitingInput
                        | TaskItemStatus::SessionIdle
                        | TaskItemStatus::Paused
                        | TaskItemStatus::Failed
                ) {
                    apply_skip_item_idempotent(&lease, &prev_it.item_id, skip_reason).await?;
                }
            }
            if let Some(ref rev_iid) = sub.review_item_id
                && let Ok(rev_it) = lease.get_task_item(rev_iid).await
                && matches!(
                    rev_it.status,
                    TaskItemStatus::Pending | TaskItemStatus::Ready | TaskItemStatus::Paused
                )
            {
                apply_skip_item_idempotent(&lease, &rev_it.item_id, "subsession cancelled").await?;
            }
            let cancelled_sub = lease
                .mark_managed_subsession_cancelled(&ws_id, &sub_id, note.as_deref())
                .await?;
            let reclaim_rec = serde_json::json!({
                "subsession_id": sub.subsession_id,
                "title": sub.title,
                "session_key": sub.session_key,
                "decision": "CANCEL",
                "note": note,
                "destroyed_reason": "main_cancelled",
            });
            match destroy_managed_subsession_with_conflict_retry(
                &s,
                &ws_id,
                &sub.session_key,
                reclaim_rec,
                was_live,
            )
            .await
            {
                Ok(_) => {
                    let updated = lease
                        .mark_managed_subsession_destroyed(&ws_id, &sub_id)
                        .await?;
                    lease.emit_workspace_subsessions_updated(&ws_id).await;
                    if let Ok(h) = crate::messages::request_external_wait::<_, Value>(
                        &s.external,
                        CONTROL_WORKSPACES_DISPATCH_NEXT,
                        Destination::Component(ComponentRef::module("state-ledger")),
                        WorkspaceDispatchNextMsg {
                            workspace_id: ws_id.clone(),
                            preferred_item_id: None,
                        },
                        MessageOptions {
                            lane_key: Some(format!("dispatch:{ws_id}")),
                            ..Default::default()
                        },
                    )
                    .await
                    {
                        tokio::spawn(async move {
                            let _ = h.wait(DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT).await;
                        });
                    }
                    Ok(Json(ReviewManagedSubsessionResponse {
                        subsession: updated,
                        next_item_id: None,
                        destroyed: true,
                    }))
                }
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %ws_id,
                        subsession_id = %sub_id,
                        session_key = %sub.session_key,
                        error = %err,
                        "physical purge of cancelled controlled subsession failed; keeping status CANCELLED for retry/sweep"
                    );
                    lease.emit_workspace_subsessions_updated(&ws_id).await;
                    Ok(Json(ReviewManagedSubsessionResponse {
                        subsession: cancelled_sub,
                        next_item_id: None,
                        destroyed: false,
                    }))
                }
            }
        }
        ManagedSubsessionReviewDecision::Rework => {
            let instruction = req
                .rework_instruction
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .or(note.as_deref())
                .ok_or_else(|| {
                    TaskFlowError::InvalidRequest(
                        "rework_instruction or note is required when decision is REWORK".into(),
                    )
                })?
                .to_string();

            if let Some(patch) = req
                .context_brief_patch
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                && matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. })
                && let Ok(gl) = s.git_handle.acquire()
                && let Some(ref sha) = ws.head_commit_sha
            {
                let brief_path = format!("subsessions/{sub_id}/BRIEF.md");
                if let Ok(Some(bytes)) = gl.read_file_at_commit(&ws_id, sha, &brief_path).await {
                    let mut text = String::from_utf8_lossy(&bytes).to_string();
                    text.push_str(&format!(
                        "\n\n## 补充上下文（第 {} 次返工）\n\n{patch}\n",
                        sub.rework_count + 1
                    ));
                    let _ = commit_and_maybe_dispatch_workspace_files(
                        &s,
                        &ws_id,
                        vec![WorkspaceFileOp::UpsertBytes {
                            path: brief_path,
                            content: text.into_bytes(),
                        }],
                        None,
                        &format!("chore(taskflow): append rework brief for {sub_id}"),
                        true,
                    )
                    .await;
                }
            }

            let prev_item = lease.get_task_item(&sub.item_id).await.ok();
            let prev_cfg = prev_item
                .as_ref()
                .and_then(|pi| pi.acp_driver_config())
                .unwrap_or_default();
            let ws_items = lease.list_workspace_items(&ws_id).await.unwrap_or_default();
            let prev_profile = prev_cfg.agent_profile.trim();
            let rework_profile = resolve_and_validate_fallback_acp_profile_for_node(
                &lease,
                &s.transport,
                &ws,
                &ws_items,
                (!prev_profile.is_empty()).then_some(prev_profile),
            )
            .await?;
            if let Some(ref pi) = prev_item
                && matches!(
                    pi.status,
                    TaskItemStatus::Pending
                        | TaskItemStatus::Ready
                        | TaskItemStatus::Paused
                        | TaskItemStatus::Failed
                )
            {
                let _ = lease
                    .apply_task_item_action(
                        &pi.item_id,
                        TaskItemAction::Skip,
                        Some("superseded by main REWORK instruction"),
                    )
                    .await;
            }
            let rework_round = sub.rework_count + 1;
            let rework_prompt = format!(
                "[TaskFlow 受控子会话 {sub_id} · 第 {rework_round} 次返工指令]\n\
                 - 原任务目标：{}\n\
                 - 简报路径：`subsessions/{sub_id}/BRIEF.md`\n\
                 - 主会话验收反馈：{}\n\n\
                 [本轮修复与收口要求]\n{}\n",
                sub.goal,
                note.as_deref().unwrap_or("请按返工要求收口遗留项"),
                instruction,
            );
            let mut driver_cfg = serde_json::json!({
                "agent_profile": rework_profile,
                "session_key": sub.session_key,
                "session_mode": "SINGLE_TURN",
                "permission_mode": prev_cfg.permission_mode,
                "prompt": rework_prompt,
            });
            let inherit_ws_defaults =
                workspace_defaults_match_target_profile(&lease, &ws, &rework_profile, None).await;
            let live_snap = if prev_cfg.model.is_none()
                || !prev_cfg.agent_profile.eq_ignore_ascii_case(&rework_profile)
            {
                fetch_live_workspace_runtime_snapshot(&s, &ws_id).await
            } else {
                None
            };
            let live_main_sess = live_snap.as_ref().and_then(|snap| {
                snap.sessions.iter().find(|sess| {
                    sanitize_session_key(&sess.session_key) == "main"
                        && sess.agent_profile.eq_ignore_ascii_case(&rework_profile)
                })
            });
            if let Some(map) = driver_cfg.as_object_mut() {
                let keep_prev_model = prev_cfg
                    .model
                    .as_deref()
                    .filter(|_| prev_cfg.agent_profile.eq_ignore_ascii_case(&rework_profile));
                let live_main_model = live_main_sess
                    .and_then(|sess| sess.current_model.as_deref())
                    .map(str::trim)
                    .filter(|v| !v.is_empty());
                let chosen_model = keep_prev_model.or(live_main_model).or_else(|| {
                    inherit_ws_defaults
                        .then_some(ws.default_acp_model.as_deref())
                        .flatten()
                });
                if let Some(m) = chosen_model {
                    map.insert("model".into(), Value::String(m.to_string()));
                }
                let is_orch =
                    chosen_model.is_some_and(|m| m.to_ascii_lowercase().contains("orchestrator"));
                let keep_prev_tl = prev_cfg.thought_level.as_deref().filter(|_| {
                    !is_orch && prev_cfg.agent_profile.eq_ignore_ascii_case(&rework_profile)
                });
                let live_main_tl = (!is_orch)
                    .then(|| {
                        live_main_sess
                            .and_then(|sess| sess.current_thought_level.as_deref())
                            .map(str::trim)
                            .filter(|v| !v.is_empty())
                    })
                    .flatten();
                if let Some(tl) = keep_prev_tl.or(live_main_tl).or_else(|| {
                    (inherit_ws_defaults && !is_orch)
                        .then_some(ws.default_acp_thought_level.as_deref())
                        .flatten()
                }) {
                    map.insert("thought_level".into(), Value::String(tl.to_string()));
                }
            }

            let focus_env_overrides = build_focus_repo_env_overrides(&ws, &sub.focus_repos);
            let new_item = lease
                .create_task_item(
                    &ws_id,
                    &sub.task_id,
                    CreateTaskItemRequest {
                        item_id: None,
                        step_index: None,
                        name: format!("{}（返工第 {} 轮）", sub.title, rework_round),
                        depends_on: Vec::new(),
                        exec_type: "PROCESS".to_string(),
                        driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
                        driver_config: Some(driver_cfg),
                        exec_command: String::new(),
                        quiesce_hook_cmd: None,
                        env_overrides: focus_env_overrides,
                        resumable: true,
                        cross_platform: true,
                    },
                )
                .await?;

            let updated = match lease
                .record_managed_subsession_rework(
                    &ws_id,
                    &sub_id,
                    &new_item.item_id,
                    note.as_deref(),
                    req.context_brief_patch.as_deref(),
                )
                .await
            {
                Ok(u) => u,
                Err(err) => {
                    let _ = lease.delete_task_item(&new_item.item_id).await;
                    return Err(err.into());
                }
            };

            if ws.status == WorkspaceStatus::Unbound {
                let _ = s.external.publish(
                    WORKSPACE_SCHEDULABLE,
                    Destination::Broadcast,
                    WorkspaceSchedulableEvent {
                        workspace_id: ws_id.clone(),
                    },
                    MessageOptions::default(),
                    PublishPolicy::DropNewest,
                );
            } else {
                let h = crate::messages::request_external_wait::<_, Value>(
                    &s.external,
                    CONTROL_WORKSPACES_DISPATCH_NEXT,
                    Destination::Component(ComponentRef::module("state-ledger")),
                    WorkspaceDispatchNextMsg {
                        workspace_id: ws_id.clone(),
                        preferred_item_id: Some(new_item.item_id.clone()),
                    },
                    MessageOptions {
                        lane_key: Some(format!("dispatch:{ws_id}")),
                        ..Default::default()
                    },
                )
                .await
                .map_err(map_hub_err)?;
                tokio::spawn(async move {
                    let _ = h.wait(DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT).await;
                });
            }

            lease.emit_workspace_subsessions_updated(&ws_id).await;

            Ok(Json(ReviewManagedSubsessionResponse {
                subsession: updated,
                next_item_id: Some(new_item.item_id),
                destroyed: false,
            }))
        }
    }
}

async fn post_normalize_workspace_data_repo_branch(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<Value>>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let repo_id = body
        .as_ref()
        .and_then(|b| b.get("repo_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (mut updated, changed) = lease
        .normalize_legacy_data_repo_branch_for_repo(&ws_id, repo_id.as_deref())
        .await?;
    if changed
        && let Some(ref nid) = updated.assigned_node_id
        && let Ok(node) = lease.get_node(nid).await
        && node.node.admin_status != NodeAdminStatus::Offline
        && node.node.health_status == NodeHealthStatus::Healthy
        && s.transport.is_tunnel_connected(nid).await
    {
        let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(
            &lease,
            updated.process_data_store.as_ref(),
        )
        .await;
        let sync_req = SyncDataRepoConfigRequest {
            workspace_id: updated.workspace_id.clone(),
            work_dir: Some(updated.work_dir.clone()),
            epoch: updated.current_epoch,
            instance_token: updated.instance_token.clone().unwrap_or_default(),
            process_data_store: resolved_pds,
            force_remove_dirty: false,
            removed_repo_mounts: Vec::new(),
        };
        let url_path = format!(
            "/agent/v1/workspaces/{}/data-repo/config",
            updated.workspace_id
        );
        if let Ok(resp) = s
            .transport
            .post_json(nid, &url_path, &sync_req, Some(Duration::from_secs(5)))
            .await
            && resp.status().is_success()
            && let Ok(parsed) = resp.json::<SyncDataRepoConfigResponse>().await
            && lease
                .update_workspace_data_repos_state(
                    &updated.workspace_id,
                    None,
                    parsed.data_repo_branch.as_deref(),
                    parsed.data_repo_head_sha.as_deref(),
                    parsed.data_repo_dirty_count,
                    updated.data_disk_used_mb,
                    (!parsed.data_repos_state.is_empty())
                        .then_some(parsed.data_repos_state.as_slice()),
                )
                .await
                .is_ok()
            && let Ok(fresh) = lease.get_workspace(&updated.workspace_id).await
        {
            updated = fresh;
        }
    }
    Ok(Json(updated))
}

async fn post_reclaim_workspace_subsessions(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<ReclaimWorkspaceSubsessionsRequest>>,
) -> Result<Json<ReclaimWorkspaceSubsessionsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let h = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_RECLAIM_SUBSESSIONS,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceReclaimSubsessionsMsg {
            workspace_id: ws_id.clone(),
            draft_ids: req.draft_ids,
            include_idle_acp_sessions: req.include_idle_acp_sessions.unwrap_or(false),
            sweep_legacy_closed: req.sweep_legacy_closed.unwrap_or(false),
            destroy_only: false,
            wait_if_inflight: true,
        },
        MessageOptions {
            lane_key: Some(format!("reclaim:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = h.wait(Duration::from_secs(60)).await.map_err(map_hub_err)?;
    let res: ReclaimWorkspaceSubsessionsResponse = decode_reply(reply)?;
    Ok(Json(res))
}

async fn list_workspace_review_cycles(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<taskflow_proto::ListWorkspaceReviewCyclesResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    let active_review_cycle = lease.get_blocking_review_cycle(&ws_id).await?;
    let review_cycles = lease.list_workspace_review_cycles(&ws_id, 20).await?;
    let effective_review_policy =
        crate::review_orchestrator::resolve_effective_review_policy(&lease, &ws).await?;
    Ok(Json(taskflow_proto::ListWorkspaceReviewCyclesResponse {
        workspace_id: ws_id,
        active_review_cycle,
        review_cycles,
        effective_review_policy,
    }))
}

async fn dispatch_review_cycle_action_command(
    s: &HttpState,
    msg: crate::messages::WorkspaceReviewCycleActionMsg,
) -> Result<taskflow_proto::ReviewCycleActionResponse, AppHttpError> {
    let ws_id = msg.workspace_id.clone();
    let h = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        crate::state_ledger::CONTROL_WORKSPACES_REVIEW_CYCLE_ACTION,
        Destination::Component(ComponentRef::module("state-ledger")),
        msg,
        MessageOptions {
            lane_key: Some(format!("review-action:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = h.wait(Duration::from_secs(60)).await.map_err(map_hub_err)?;
    Ok(decode_reply(reply)?)
}

async fn skip_workspace_review_cycle(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, cycle_id)): Path<(String, String)>,
    body: Option<Json<taskflow_proto::SkipReviewCycleRequest>>,
) -> Result<Json<taskflow_proto::ReviewCycleActionResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let reason = req
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            if req.advance_baseline {
                "skipped by user (baseline advanced)".to_string()
            } else {
                "skipped by user".to_string()
            }
        });
    let res = dispatch_review_cycle_action_command(
        &s,
        crate::messages::WorkspaceReviewCycleActionMsg {
            workspace_id: ws_id,
            cycle_id,
            kind: crate::messages::WorkspaceReviewCycleActionKind::Skip {
                reason: Some(reason),
                advance_baseline: req.advance_baseline,
            },
        },
    )
    .await?;
    Ok(Json(res))
}

async fn remediate_workspace_review_cycle(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, cycle_id)): Path<(String, String)>,
    body: Option<Json<taskflow_proto::RemediateReviewCycleRequest>>,
) -> Result<Json<taskflow_proto::ReviewCycleActionResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let res = dispatch_review_cycle_action_command(
        &s,
        crate::messages::WorkspaceReviewCycleActionMsg {
            workspace_id: ws_id,
            cycle_id,
            kind: crate::messages::WorkspaceReviewCycleActionKind::Remediate {
                scope: req.scope,
                user_note: req.user_note,
            },
        },
    )
    .await?;
    Ok(Json(res))
}

async fn retry_workspace_review_cycle(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, cycle_id)): Path<(String, String)>,
    body: Option<Json<taskflow_proto::RetryReviewCycleRequest>>,
) -> Result<Json<taskflow_proto::ReviewCycleActionResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let res = dispatch_review_cycle_action_command(
        &s,
        crate::messages::WorkspaceReviewCycleActionMsg {
            workspace_id: ws_id,
            cycle_id,
            kind: crate::messages::WorkspaceReviewCycleActionKind::RetryReview {
                user_note: req.user_note,
            },
        },
    )
    .await?;
    Ok(Json(res))
}

async fn release_workspace_review_cycle_queue(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, cycle_id)): Path<(String, String)>,
) -> Result<Json<taskflow_proto::ReviewCycleActionResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let res = dispatch_review_cycle_action_command(
        &s,
        crate::messages::WorkspaceReviewCycleActionMsg {
            workspace_id: ws_id,
            cycle_id,
            kind: crate::messages::WorkspaceReviewCycleActionKind::ReleaseQueue,
        },
    )
    .await?;
    Ok(Json(res))
}

async fn append_workspace_review_cycle_note(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, cycle_id)): Path<(String, String)>,
    Json(req): Json<taskflow_proto::AppendReviewCycleNoteRequest>,
) -> Result<Json<taskflow_proto::AppendReviewCycleNoteResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (note, expected_epoch, live_target, updated_cycle) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(&ws_id).await?;
        let cycle = lease.get_review_cycle(&ws_id, &cycle_id).await?;
        if cycle.status.is_terminal() {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is already terminal ({})",
                cycle.status.as_str()
            ))
            .into());
        }
        let secrets =
            crate::review_orchestrator::load_workspace_redaction_secrets(&lease, &ws_id).await;
        let note = crate::review_orchestrator::prepare_redacted_review_supplemental_note(
            &req.content,
            req.attachments,
            cycle.status,
            &secrets,
        )?;
        let updated_cycle = lease
            .append_review_cycle_supplemental_note(&ws_id, &cycle_id, note.clone())
            .await?;
        let live_target =
            crate::review_orchestrator::resolve_live_review_supplement_target(&ws, &updated_cycle);
        (note, ws.current_epoch, live_target, updated_cycle)
    };

    let (final_cycle, delivered_live, delivery_detail) =
        crate::review_orchestrator::deliver_review_supplemental_note_live(
            &s.external,
            &s.repo_handle,
            &ws_id,
            expected_epoch,
            &cycle_id,
            &note,
            live_target,
            updated_cycle,
        )
        .await;
    let final_note = final_cycle
        .supplemental_notes
        .iter()
        .find(|n| n.note_id == note.note_id)
        .cloned()
        .unwrap_or(note);
    Ok(Json(taskflow_proto::AppendReviewCycleNoteResponse {
        workspace_id: ws_id,
        cycle: final_cycle,
        note: final_note,
        delivered_live,
        delivery_detail,
    }))
}

#[derive(Debug, Default, Deserialize)]
struct DeleteReviewFindingDecisionQuery {
    #[serde(default)]
    expected_revision: Option<u64>,
}

async fn upsert_workspace_review_finding_decision(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, cycle_id, finding_id)): Path<(String, String, String)>,
    Json(req): Json<taskflow_proto::UpsertReviewFindingDecisionRequest>,
) -> Result<Json<taskflow_proto::ReviewFindingDecisionResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (_dispatch_guard, eval_timed_out) = lease
        .acquire_workspace_dispatch_lock_after_review_eval(&ws_id, Duration::from_secs(3))
        .await;
    if eval_timed_out || lease.is_review_eval_in_flight(&ws_id) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{ws_id}' has a review lifecycle transition in progress; retry shortly"
        ))
        .into());
    }
    let _ws = lease.get_workspace(&ws_id).await?;
    let secrets =
        crate::review_orchestrator::load_workspace_redaction_secrets(&lease, &ws_id).await;
    let (redacted_opinion, clean_idem) =
        crate::review_orchestrator::prepare_redacted_review_finding_decision(
            req.action,
            &req.opinion,
            req.idempotency_key.as_deref(),
            &secrets,
        )?;
    let (updated_cycle, saved) = lease
        .upsert_review_finding_decision(
            &ws_id,
            &cycle_id,
            finding_id.trim(),
            req.action,
            redacted_opinion,
            req.expected_revision,
            clean_idem,
        )
        .await?;
    Ok(Json(taskflow_proto::ReviewFindingDecisionResponse {
        workspace_id: ws_id,
        cycle: updated_cycle,
        decision: Some(saved),
    }))
}

async fn delete_workspace_review_finding_decision(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, cycle_id, finding_id)): Path<(String, String, String)>,
    Query(query): Query<DeleteReviewFindingDecisionQuery>,
) -> Result<Json<taskflow_proto::ReviewFindingDecisionResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (_dispatch_guard, eval_timed_out) = lease
        .acquire_workspace_dispatch_lock_after_review_eval(&ws_id, Duration::from_secs(3))
        .await;
    if eval_timed_out || lease.is_review_eval_in_flight(&ws_id) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{ws_id}' has a review lifecycle transition in progress; retry shortly"
        ))
        .into());
    }
    let _ws = lease.get_workspace(&ws_id).await?;
    let updated_cycle = lease
        .delete_review_finding_decision(
            &ws_id,
            &cycle_id,
            finding_id.trim(),
            query.expected_revision,
        )
        .await?;
    Ok(Json(taskflow_proto::ReviewFindingDecisionResponse {
        workspace_id: ws_id,
        cycle: updated_cycle,
        decision: None,
    }))
}

fn format_chat_attachment_unavailable_reason(
    ws: &Workspace,
    node: Option<&WorkerNodeView>,
) -> String {
    if ws.status == WorkspaceStatus::Migrating {
        return format!(
            "workspace '{}' is currently migrating; wait for migration completion before uploading chat attachments",
            ws.workspace_id
        );
    }
    if ws.status == WorkspaceStatus::Unbound || ws.assigned_node_id.is_none() {
        return format!(
            "workspace '{}' is not bound to a running node; send a text turn or bind a node before uploading chat attachments",
            ws.workspace_id
        );
    }
    let nid = ws.assigned_node_id.as_deref().unwrap_or("");
    let Some(n) = node else {
        return format!(
            "hosted node '{nid}' for workspace '{}' was not found or is offline",
            ws.workspace_id
        );
    };
    if n.node.admin_status != NodeAdminStatus::Online {
        return format!(
            "hosted node '{nid}' is not online (admin_status={}, health_status={}); cannot upload chat attachments",
            n.node.admin_status.as_str(),
            n.node.health_status.as_str(),
        );
    }
    if n.node.health_status != NodeHealthStatus::Healthy {
        return format!(
            "hosted node '{nid}' is unhealthy (admin_status={}, health_status={}); cannot upload chat attachments",
            n.node.admin_status.as_str(),
            n.node.health_status.as_str(),
        );
    }
    if taskflow_proto::is_sim_endpoint(&n.node.endpoint) {
        return format!(
            "hosted node '{nid}' is a simulated node (sim://); cannot upload chat attachments"
        );
    }
    format!(
        "hosted node '{nid}' reverse tunnel is offline (admin_status={}, health_status={}); cannot upload chat attachments",
        n.node.admin_status.as_str(),
        n.node.health_status.as_str(),
    )
}

async fn post_upload_workspace_chat_attachments(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Bytes,
) -> Result<(StatusCode, Json<UploadChatAttachmentsResponse>), AppHttpError> {
    const MAX_FILES: usize = 5;
    const MAX_SINGLE_BYTES: usize = 10 * 1024 * 1024;
    const MAX_TOTAL_BYTES: usize = 20 * 1024 * 1024;

    check_admin_auth(&s, &headers)?;
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !ct.to_ascii_lowercase().starts_with("multipart/form-data") {
        return Err(TaskFlowError::InvalidRequest(
            "chat-attachments requires multipart/form-data".into(),
        )
        .into());
    }
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;
    if !can_live {
        return Err(
            TaskFlowError::Conflict(format_chat_attachment_unavailable_reason(
                &ws,
                node.as_ref(),
            ))
            .into(),
        );
    }
    let Some(ref n) = node else {
        return Err(TaskFlowError::Conflict("workspace node unavailable".into()).into());
    };

    let form = crate::draft_http::parse_multipart_form_data(ct, &body)?;
    if form.files.is_empty() {
        return Err(
            TaskFlowError::InvalidRequest("at least one file must be uploaded".into()).into(),
        );
    }
    if form.files.len() > MAX_FILES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "too many attachments (max {MAX_FILES} files per upload)"
        ))
        .into());
    }
    let mut total_bytes = 0usize;
    let mut items = Vec::with_capacity(form.files.len());
    for part in form.files {
        if part.data.len() > MAX_SINGLE_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "file '{}' exceeds 10MB limit",
                part.filename
            ))
            .into());
        }
        total_bytes = total_bytes.saturating_add(part.data.len());
        if total_bytes > MAX_TOTAL_BYTES {
            return Err(TaskFlowError::InvalidRequest(
                "total attachments exceed 20MB limit".into(),
            )
            .into());
        }
        items.push(AgentUploadChatAttachmentItem {
            filename: part.filename,
            mime_type: part.content_type,
            content_base64: BASE64.encode(&part.data),
        });
    }
    let agent_req = AgentUploadChatAttachmentsRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        files: items,
    };
    let url_path = format!("/agent/v1/workspaces/{}/chat-attachments", ws.workspace_id);
    let resp = s
        .transport
        .post_json(
            &n.node.node_id,
            &url_path,
            &agent_req,
            Some(Duration::from_secs(60)),
        )
        .await
        .map_err(|e| e.into_taskflow_error("agent chat-attachments failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read chat-attachments response: {e}")))?;
    if !status.is_success() {
        return Err(decode_agent_err(status, &bytes).await);
    }
    let parsed = serde_json::from_slice::<UploadChatAttachmentsResponse>(&bytes)
        .map_err(|e| TaskFlowError::Internal(format!("decode chat-attachments response: {e}")))?;
    Ok((StatusCode::CREATED, Json(parsed)))
}

pub(crate) struct PreparedWorkspaceTurnPreflight {
    pub(crate) session_key: String,
    pub(crate) agent_profile: String,
    pub(crate) permission_mode: AcpPermissionMode,
    pub(crate) prompt_trimmed: String,
    pub(crate) req_model: Option<String>,
    pub(crate) req_thought_level: Option<String>,
    pub(crate) attachments: Vec<TurnAttachmentRef>,
    pub(crate) target_change: bool,
    pub(crate) preselected_target_node: Option<String>,
}

pub(crate) struct NormalizedWorkspaceTurnParams {
    pub(crate) session_key: String,
    pub(crate) agent_profile: String,
    pub(crate) permission_mode: AcpPermissionMode,
    pub(crate) prompt_trimmed: String,
    pub(crate) req_model: Option<String>,
    pub(crate) req_thought_level: Option<String>,
    pub(crate) attachments: Vec<TurnAttachmentRef>,
    pub(crate) initial_ws: Workspace,
}

fn node_advertises_acp_profiles(nv: &WorkerNodeView) -> bool {
    nv.node
        .capability_tags
        .iter()
        .any(|t| t.starts_with("acp:"))
        || !nv.node.host_info.agent_profiles.is_empty()
}

fn node_has_authoritative_or_advertised_acp_profiles(nv: &WorkerNodeView) -> bool {
    node_advertises_acp_profiles(nv) || nv.node.host_info.agent_profiles_authoritative
}

fn node_supports_acp_profile_ref(nv: &WorkerNodeView, profile_id: &str) -> bool {
    let req_tag = format!("acp:{profile_id}");
    nv.node.capability_tags.contains(&req_tag)
        || nv
            .node
            .host_info
            .agent_profiles
            .iter()
            .any(|ap| ap.id == profile_id && ap.available)
}

fn find_canonical_acp_profile_on_node(nv: &WorkerNodeView, profile_id: &str) -> Option<String> {
    if let Some(ap) = nv
        .node
        .host_info
        .agent_profiles
        .iter()
        .find(|ap| ap.available && ap.id.eq_ignore_ascii_case(profile_id))
    {
        return Some(ap.id.clone());
    }
    nv.node.capability_tags.iter().find_map(|tag| {
        tag.strip_prefix("acp:")
            .filter(|id| id.eq_ignore_ascii_case(profile_id))
            .map(str::to_string)
    })
}

fn node_supported_acp_profile_ids(nv: &WorkerNodeView) -> Vec<String> {
    let mut seen = std::collections::BTreeMap::<String, String>::new();
    for ap in &nv.node.host_info.agent_profiles {
        if ap.available && !ap.id.trim().is_empty() {
            seen.entry(ap.id.to_ascii_lowercase())
                .or_insert_with(|| ap.id.trim().to_string());
        }
    }
    for tag in &nv.node.capability_tags {
        if let Some(id) = tag
            .strip_prefix("acp:")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            seen.entry(id.to_ascii_lowercase())
                .or_insert_with(|| id.to_string());
        }
    }
    seen.into_values().collect()
}

pub(crate) fn find_latest_main_acp_item(
    ws_items: &[TaskItem],
) -> Option<(&TaskItem, taskflow_proto::AcpDriverConfig)> {
    ws_items
        .iter()
        .enumerate()
        .filter_map(|(idx, it)| {
            let cfg = it.acp_driver_config()?;
            if cfg.session_key.as_deref().unwrap_or("main") == "main" {
                let active_rank: u8 = match it.status {
                    TaskItemStatus::Running
                    | TaskItemStatus::AwaitingInput
                    | TaskItemStatus::SessionIdle => 2,
                    TaskItemStatus::Ready | TaskItemStatus::Pending | TaskItemStatus::Paused => 1,
                    TaskItemStatus::Completed
                    | TaskItemStatus::Failed
                    | TaskItemStatus::Skipped => 0,
                };
                Some((active_rank, idx, it, cfg))
            } else {
                None
            }
        })
        .max_by(|(ra, ia, a, _), (rb, ib, b, _)| {
            (*ra, a.updated_at.as_str(), *ia).cmp(&(*rb, b.updated_at.as_str(), *ib))
        })
        .map(|(_, _, it, cfg)| (it, cfg))
}

pub(crate) async fn resolve_latest_main_acp_profile(
    lease: &TaskFlowRepo,
    ws: Option<&Workspace>,
    ws_items: &[TaskItem],
) -> String {
    let latest_main = find_latest_main_acp_item(ws_items);
    if let Some((it, cfg)) = latest_main.as_ref()
        && matches!(
            it.status,
            TaskItemStatus::Running | TaskItemStatus::AwaitingInput | TaskItemStatus::SessionIdle
        )
        && !cfg.agent_profile.trim().is_empty()
    {
        return cfg.agent_profile.trim().to_string();
    }
    if let Some(p) = ws
        .and_then(|w| w.default_acp_profile.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return p.to_string();
    }
    if let Some((_, cfg)) = latest_main
        && !cfg.agent_profile.trim().is_empty()
    {
        return cfg.agent_profile.trim().to_string();
    }
    let pref_node = ws.and_then(|w| w.assigned_node_id.as_deref());
    resolve_effective_acp_profile(lease, None, None, pref_node).await
}

pub(crate) async fn resolve_and_validate_fallback_acp_profile_for_node(
    lease: &TaskFlowRepo,
    transport: &AgentTransport,
    ws: &Workspace,
    ws_items: &[TaskItem],
    preferred_first: Option<&str>,
) -> Result<String, AppHttpError> {
    let mut candidates: Vec<String> = Vec::new();
    let push_unique = |list: &mut Vec<String>, raw: &str| {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && !list.iter().any(|c| c.eq_ignore_ascii_case(trimmed)) {
            list.push(trimmed.to_string());
        }
    };
    if let Some(pref) = preferred_first {
        push_unique(&mut candidates, pref);
    }
    let latest_main = find_latest_main_acp_item(ws_items);
    if let Some((it, cfg)) = latest_main.as_ref()
        && matches!(
            it.status,
            TaskItemStatus::Running | TaskItemStatus::AwaitingInput | TaskItemStatus::SessionIdle
        )
    {
        push_unique(&mut candidates, &cfg.agent_profile);
    }
    if let Some(default_prof) = ws.default_acp_profile.as_deref() {
        push_unique(&mut candidates, default_prof);
    }
    if let Some((_, cfg)) = latest_main.as_ref() {
        push_unique(&mut candidates, &cfg.agent_profile);
    }
    let node_effective =
        resolve_effective_acp_profile(lease, None, None, ws.assigned_node_id.as_deref()).await;
    push_unique(&mut candidates, &node_effective);

    let mut first_err: Option<AppHttpError> = None;
    for cand in candidates {
        match canonicalize_and_validate_acp_profile_for_node(
            lease,
            transport,
            None,
            ws.assigned_node_id.as_deref(),
            &cand,
        )
        .await
        {
            Ok(canonical) => return Ok(canonical),
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
    }
    Err(first_err.unwrap_or_else(|| {
        TaskFlowError::InvalidRequest("agent_profile cannot be empty".into()).into()
    }))
}

pub(crate) async fn canonicalize_and_validate_acp_profile_for_node(
    lease: &TaskFlowRepo,
    transport: &AgentTransport,
    target_node_id: Option<&str>,
    assigned_node_id: Option<&str>,
    raw_profile: &str,
) -> Result<String, AppHttpError> {
    let trimmed = raw_profile.trim();
    if trimmed.is_empty() {
        return Err(TaskFlowError::InvalidRequest("agent_profile cannot be empty".into()).into());
    }
    pre_heal_acp_profile_before_dispatch_lock(
        lease,
        transport,
        target_node_id,
        assigned_node_id,
        trimmed,
    )
    .await;
    let check_node = target_node_id.or(assigned_node_id);
    if let Some(nid) = check_node {
        if let Ok(nv) = lease.get_node(nid).await
            && !taskflow_proto::is_sim_endpoint(&nv.node.endpoint)
            && node_has_authoritative_or_advertised_acp_profiles(&nv)
        {
            if let Some(canonical) = find_canonical_acp_profile_on_node(&nv, trimmed) {
                return Ok(canonical);
            }
            let supported = node_supported_acp_profile_ids(&nv);
            return Err(TaskFlowError::InvalidRequest(format!(
                "node {nid} does not support ACP profile '{trimmed}' (supported: [{}])",
                supported.join(", ")
            ))
            .into());
        }
    } else if let Ok(nodes) = lease.list_nodes().await {
        let active_nodes: Vec<_> = nodes
            .into_iter()
            .filter(|n| {
                n.node.admin_status == NodeAdminStatus::Online
                    && n.node.health_status == NodeHealthStatus::Healthy
                    && !taskflow_proto::is_sim_endpoint(&n.node.endpoint)
            })
            .collect();
        if active_nodes
            .iter()
            .any(node_has_authoritative_or_advertised_acp_profiles)
        {
            if let Some(canonical) = active_nodes
                .iter()
                .find_map(|n| find_canonical_acp_profile_on_node(n, trimmed))
            {
                return Ok(canonical);
            }
            let mut supported_map = std::collections::BTreeMap::<String, String>::new();
            for n in &active_nodes {
                for id in node_supported_acp_profile_ids(n) {
                    supported_map.entry(id.to_ascii_lowercase()).or_insert(id);
                }
            }
            let supported: Vec<String> = supported_map.into_values().collect();
            return Err(TaskFlowError::InvalidRequest(format!(
                "no online healthy node supports ACP profile '{trimmed}' (supported: [{}])",
                supported.join(", ")
            ))
            .into());
        }
    }
    Ok(trimmed.to_string())
}

async fn pre_heal_acp_profile_before_dispatch_lock(
    lease: &TaskFlowRepo,
    transport: &AgentTransport,
    target_node_id: Option<&str>,
    assigned_node_id: Option<&str>,
    agent_profile: &str,
) {
    let check_node = target_node_id.or(assigned_node_id);
    if let Some(nid) = check_node {
        if let Ok(nv) = lease.get_node(nid).await
            && !taskflow_proto::is_sim_endpoint(&nv.node.endpoint)
            && node_has_authoritative_or_advertised_acp_profiles(&nv)
            && !node_supports_acp_profile_ref(&nv, agent_profile)
            && nv.node.admin_status == NodeAdminStatus::Online
            && transport.is_tunnel_connected(nid).await
        {
            let refresh_req = RefreshNodeProfilesRequest {
                force: false,
                requested_profile_id: Some(agent_profile.to_string()),
            };
            let _ = Box::pin(refresh_node_profiles_via_tunnel(
                lease,
                transport,
                nid,
                &refresh_req,
                TURN_PREFLIGHT_PROFILE_HEAL_TIMEOUT,
            ))
            .await;
        }
        return;
    }

    let Ok(nodes) = lease.list_nodes().await else {
        return;
    };
    let active_nodes: Vec<_> = nodes
        .into_iter()
        .filter(|n| {
            n.node.admin_status == NodeAdminStatus::Online
                && n.node.health_status == NodeHealthStatus::Healthy
                && !taskflow_proto::is_sim_endpoint(&n.node.endpoint)
        })
        .collect();
    let mut connected_active = Vec::new();
    for cand in &active_nodes {
        if transport.is_tunnel_connected(&cand.node.node_id).await {
            connected_active.push(cand);
        }
    }
    if connected_active.is_empty()
        || !connected_active
            .iter()
            .any(|n| node_has_authoritative_or_advertised_acp_profiles(n))
        || connected_active
            .iter()
            .any(|n| node_supports_acp_profile_ref(n, agent_profile))
    {
        return;
    }

    let connected_ids: Vec<String> = connected_active
        .into_iter()
        .map(|cand| cand.node.node_id.clone())
        .collect();

    use futures_util::stream::{FuturesUnordered, StreamExt};
    let refresh_req = RefreshNodeProfilesRequest {
        force: false,
        requested_profile_id: Some(agent_profile.to_string()),
    };
    let mut futs = FuturesUnordered::new();
    for cid in connected_ids {
        let req_clone = refresh_req.clone();
        futs.push(async move {
            Box::pin(refresh_node_profiles_via_tunnel(
                lease,
                transport,
                &cid,
                &req_clone,
                TURN_PREFLIGHT_PROFILE_HEAL_TIMEOUT,
            ))
            .await
        });
    }
    let _ = tokio::time::timeout(TURN_PREFLIGHT_PROFILE_HEAL_TIMEOUT, async {
        while let Some(res) = futs.next().await {
            if let Ok(refreshed) = res
                && node_supports_acp_profile_ref(&refreshed.node, agent_profile)
            {
                break;
            }
        }
    })
    .await;
}

async fn validate_acp_profile_for_queue_or_turn(
    lease: &TaskFlowRepo,
    target_node_id: Option<&str>,
    assigned_node_id: Option<&str>,
    agent_profile: &str,
) -> Result<(), AppHttpError> {
    let check_node = target_node_id.or(assigned_node_id);
    if let Some(nid) = check_node {
        if let Ok(nv) = lease.get_node(nid).await
            && !taskflow_proto::is_sim_endpoint(&nv.node.endpoint)
            && node_has_authoritative_or_advertised_acp_profiles(&nv)
            && !node_supports_acp_profile_ref(&nv, agent_profile)
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "node {nid} does not support ACP profile '{agent_profile}'"
            ))
            .into());
        }
    } else if let Ok(nodes) = lease.list_nodes().await {
        let active_nodes: Vec<_> = nodes
            .into_iter()
            .filter(|n| {
                n.node.admin_status == NodeAdminStatus::Online
                    && n.node.health_status == NodeHealthStatus::Healthy
                    && !taskflow_proto::is_sim_endpoint(&n.node.endpoint)
            })
            .collect();
        if active_nodes
            .iter()
            .any(node_has_authoritative_or_advertised_acp_profiles)
            && !active_nodes
                .iter()
                .any(|n| node_supports_acp_profile_ref(n, agent_profile))
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "no online healthy node supports ACP profile '{agent_profile}'"
            ))
            .into());
        }
    }
    Ok(())
}

async fn normalize_workspace_turn_params(
    lease: &TaskFlowRepo,
    ws_id: &str,
    req: &SubmitWorkspaceTurnRequest,
) -> Result<NormalizedWorkspaceTurnParams, AppHttpError> {
    let prompt_trimmed = req.prompt.trim().to_string();
    let attachments = req.attachments.clone();
    if prompt_trimmed.is_empty() && attachments.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "prompt or attachments cannot both be empty".into(),
        )
        .into());
    }
    if prompt_trimmed.len() > MAX_QUEUED_TURN_PROMPT_BYTES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "prompt exceeds {MAX_QUEUED_TURN_PROMPT_BYTES} byte limit"
        ))
        .into());
    }
    if let Some(ref idem) = req.idempotency_key
        && idem.trim().len() > MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "idempotency_key exceeds {MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES} byte limit"
        ))
        .into());
    }
    validate_turn_attachments(&attachments)?;
    let session_key = sanitize_session_key(req.session_key.as_deref().unwrap_or("main"));
    let initial_ws = lease.get_workspace(ws_id).await?;
    let agent_profile = resolve_effective_acp_profile(
        lease,
        req.agent_profile.as_deref(),
        Some(&initial_ws),
        req.target_node_id.as_deref(),
    )
    .await;
    let permission_mode = req.permission_mode.unwrap_or_default();
    let inherit_ws_defaults = if req
        .agent_profile
        .as_deref()
        .map(str::trim)
        .is_none_or(str::is_empty)
    {
        true
    } else {
        workspace_defaults_match_target_profile(
            lease,
            &initial_ws,
            &agent_profile,
            req.target_node_id.as_deref(),
        )
        .await
    };
    let req_model = req
        .model
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string);
    let req_thought_level = req
        .thought_level
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string);
    let req_model = req_model.or_else(|| {
        inherit_ws_defaults
            .then(|| {
                initial_ws
                    .default_acp_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .map(str::to_string)
            })
            .flatten()
    });
    let explicit_req_tl = req
        .thought_level
        .as_deref()
        .map(str::trim)
        .is_some_and(|v| !v.is_empty());
    let req_thought_level = if req_model
        .as_deref()
        .is_some_and(|m| m.to_ascii_lowercase().contains("orchestrator"))
        && !explicit_req_tl
    {
        None
    } else {
        req_thought_level.or_else(|| {
            inherit_ws_defaults
                .then(|| {
                    initial_ws
                        .default_acp_thought_level
                        .as_deref()
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                        .map(str::to_string)
                })
                .flatten()
        })
    };

    Ok(NormalizedWorkspaceTurnParams {
        session_key,
        agent_profile,
        permission_mode,
        prompt_trimmed,
        req_model,
        req_thought_level,
        attachments,
        initial_ws,
    })
}

async fn find_blocking_item_healing_orphaned_single_turn(
    lease: &TaskFlowRepo,
    ws_id: &str,
    ws: &mut Workspace,
) -> Result<Option<TaskItem>, TaskFlowError> {
    if ws.status == WorkspaceStatus::Paused {
        return Ok(None);
    }
    let items = lease.list_workspace_items(ws_id).await?;
    let active_item = items
        .iter()
        .find(|it| it.is_blocking_serial_dispatch())
        .cloned();
    let has_single_turn_idle = items.iter().any(|it| {
        it.is_blocking_serial_dispatch()
            && it.status == TaskItemStatus::SessionIdle
            && !it.is_multiturn_acp()
    });
    if has_single_turn_idle
        && lease
            .heal_orphaned_single_turn_session_idle_items(ws_id)
            .await
            .unwrap_or(0)
            > 0
    {
        *ws = lease.get_workspace(ws_id).await?;
        if ws.status == WorkspaceStatus::Paused {
            return Ok(None);
        }
        return Ok(lease
            .list_workspace_items(ws_id)
            .await?
            .into_iter()
            .find(|it| it.is_blocking_serial_dispatch()));
    }
    Ok(active_item)
}

async fn finish_workspace_turn_preflight(
    lease: &TaskFlowRepo,
    transport: &AgentTransport,
    ws_id: &str,
    req: &SubmitWorkspaceTurnRequest,
    params: NormalizedWorkspaceTurnParams,
) -> Result<PreparedWorkspaceTurnPreflight, AppHttpError> {
    let NormalizedWorkspaceTurnParams {
        session_key,
        agent_profile,
        permission_mode,
        prompt_trimmed,
        req_model,
        req_thought_level,
        attachments,
        mut initial_ws,
    } = params;
    if initial_ws.status == WorkspaceStatus::Migrating {
        return Err(
            TaskFlowError::Conflict(format!("workspace {ws_id} is currently migrating")).into(),
        );
    }
    if let Some(active_item) =
        find_blocking_item_healing_orphaned_single_turn(lease, ws_id, &mut initial_ws).await?
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace {ws_id} already has active item {} in {:?}",
            active_item.item_id, active_item.status
        ))
        .into());
    }
    if let Some(ref cyc) = lease.get_blocking_review_cycle(ws_id).await? {
        return Err(TaskFlowError::Conflict(format!(
            "workspace {ws_id} has active review cycle barrier {} ({})",
            cyc.cycle_id,
            cyc.status.as_str()
        ))
        .into());
    }
    if lease.is_review_eval_in_flight(ws_id) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace {ws_id} has active review cycle barrier evaluation in progress"
        ))
        .into());
    }
    if lease.is_pre_checkpoint_settlement_in_flight(ws_id)
        || lease.is_post_commit_closure_in_flight(ws_id)
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace {ws_id} is finalizing active task closure before scheduling next turn"
        ))
        .into());
    }
    if lease.has_dispatching_workspace_queued_turn(ws_id).await?
        || (!req.urgent && lease.has_workspace_queued_turns(ws_id, false, true).await?)
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace {ws_id} has queued turns waiting in FIFO order"
        ))
        .into());
    }
    if let Some(explicit_node_id) = req
        .target_node_id
        .as_deref()
        .or(initial_ws.assigned_node_id.as_deref())
    {
        if let Ok(nv) = lease.get_node(explicit_node_id).await
            && !transport.is_node_schedulable_transport(&nv.node).await
        {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {explicit_node_id} reverse tunnel is offline"
            ))
            .into());
        }
        if lease
            .get_active_blocking_upgrade_job(UpdateRole::Agent, explicit_node_id)
            .await?
            .is_some()
        {
            return Err(TaskFlowError::NodeBusy(format!(
                "node {explicit_node_id} is upgrading; please retry shortly"
            ))
            .into());
        }
    }
    validate_acp_profile_for_queue_or_turn(
        lease,
        req.target_node_id.as_deref(),
        initial_ws.assigned_node_id.as_deref(),
        &agent_profile,
    )
    .await?;

    let target_change = req
        .target_node_id
        .as_deref()
        .is_some_and(|t| initial_ws.assigned_node_id.as_deref() != Some(t));
    let preselected_target_node = if initial_ws.status == WorkspaceStatus::Unbound
        || initial_ws.assigned_node_id.is_none()
        || target_change
    {
        if let Some(t) = req.target_node_id.clone() {
            Some(t)
        } else if let Some(a) = initial_ws.assigned_node_id.clone() {
            Some(a)
        } else {
            let req_tag = format!("acp:{agent_profile}");
            let candidates = lease.list_nodes().await?;
            let mut best: Option<((usize, i32), String)> = None;
            for n in candidates {
                if n.node.admin_status != NodeAdminStatus::Online
                    || n.node.health_status != NodeHealthStatus::Healthy
                    || n.available_slots < initial_ws.required_slots as i32
                    || n.disk_free_mb < initial_ws.disk_quota_mb as i64
                    || !(n.node.capability_tags.contains(&req_tag)
                        || n.node
                            .host_info
                            .agent_profiles
                            .iter()
                            .any(|ap| ap.id == agent_profile && ap.available))
                {
                    continue;
                }
                if !transport.is_node_schedulable_transport(&n.node).await {
                    continue;
                }
                let tag_hits = initial_ws
                    .affinity_tags
                    .iter()
                    .filter(|t| n.node.capability_tags.contains(*t))
                    .count();
                let score = (tag_hits, n.available_slots);
                if best.as_ref().is_none_or(|(b_score, _)| score > *b_score) {
                    best = Some((score, n.node.node_id));
                }
            }
            let chosen = best.map(|(_, nid)| nid).ok_or_else(|| {
                TaskFlowError::Conflict(format!(
                    "no online healthy node available for ACP profile '{agent_profile}'"
                ))
            })?;
            Some(chosen)
        }
    } else {
        None
    };

    if let Some(check_node_id) = preselected_target_node
        .as_deref()
        .or(initial_ws.assigned_node_id.as_deref())
    {
        if let Ok(nv) = lease.get_node(check_node_id).await
            && !transport.is_node_schedulable_transport(&nv.node).await
        {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {check_node_id} reverse tunnel is offline"
            ))
            .into());
        }
        if lease
            .get_active_blocking_upgrade_job(UpdateRole::Agent, check_node_id)
            .await?
            .is_some()
        {
            return Err(TaskFlowError::NodeBusy(format!(
                "node {check_node_id} is upgrading; please retry shortly"
            ))
            .into());
        }
    }

    Ok(PreparedWorkspaceTurnPreflight {
        session_key,
        agent_profile,
        permission_mode,
        prompt_trimmed,
        req_model,
        req_thought_level,
        attachments,
        target_change,
        preselected_target_node,
    })
}

pub(crate) async fn prepare_workspace_turn_preflight(
    lease: &TaskFlowRepo,
    transport: &AgentTransport,
    ws_id: &str,
    req: &SubmitWorkspaceTurnRequest,
) -> Result<PreparedWorkspaceTurnPreflight, AppHttpError> {
    let params = normalize_workspace_turn_params(lease, ws_id, req).await?;
    Box::pin(pre_heal_acp_profile_before_dispatch_lock(
        lease,
        transport,
        req.target_node_id.as_deref(),
        params.initial_ws.assigned_node_id.as_deref(),
        &params.agent_profile,
    ))
    .await;
    finish_workspace_turn_preflight(lease, transport, ws_id, req, params).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_prepared_workspace_turn(
    s: &HttpState,
    lease: &TaskFlowRepo,
    ws: &Workspace,
    task: &WorkTask,
    item: &TaskItem,
    reused_idle: bool,
    needs_start_or_resume: bool,
    preflight: &PreparedWorkspaceTurnPreflight,
    idempotency_key: Option<String>,
    main_system_context: Option<String>,
    dispatch_guard: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    prev_idle_patch: Option<&(Option<Value>, String)>,
    did_pause_resume: &mut bool,
) -> Result<SubmitWorkspaceTurnResponse, AppHttpError> {
    let ws_id = ws.workspace_id.clone();
    let session_key = preflight.session_key.clone();

    if needs_start_or_resume {
        let _ = dispatch_guard.take();
        let epoch = if let Some(ref target) = preflight.preselected_target_node
            && (preflight.target_change
                || ws.assigned_node_id.is_none()
                || ws.status == WorkspaceStatus::Unbound)
        {
            let h = crate::messages::request_external_wait::<_, Value>(
                &s.external,
                MIGRATION_EXECUTE,
                Destination::Component(ComponentRef::module("migration-orchestrator")),
                MigrationExecuteMsg {
                    workspace_id: ws_id.clone(),
                    req: MigrateWorkspaceRequest {
                        target_node_id: Some(target.clone()),
                        mode: MigrationMode::LiveCheckpoint,
                        operator: "user".into(),
                        reason: "submit ACP turn on target node".into(),
                        force_takeover: false,
                    },
                    preferred_item_id: Some(item.item_id.clone()),
                },
                MessageOptions {
                    lane_key: Some(ws_id.clone()),
                    ..Default::default()
                },
            )
            .await
            .map_err(map_hub_err)?;
            let reply = h
                .wait(DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT)
                .await
                .map_err(map_hub_err)?;
            let _order: MigrationOrder = decode_reply(reply)?;
            lease.get_workspace(&ws_id).await?.current_epoch
        } else {
            let action = if ws.status == WorkspaceStatus::Blocked {
                WorkspaceAction::Start
            } else {
                WorkspaceAction::Resume
            };
            let h = crate::messages::request_external_wait::<_, Value>(
                &s.external,
                CONTROL_WORKSPACES_ACTION,
                Destination::Component(ComponentRef::module("state-ledger")),
                WorkspaceActionMsg {
                    workspace_id: ws_id.clone(),
                    req: WorkspaceActionRequest {
                        action,
                        expected_version: None,
                        reason: Some("submit ACP turn".into()),
                    },
                    preferred_item_id: Some(item.item_id.clone()),
                },
                MessageOptions {
                    lane_key: Some(format!("action:{ws_id}")),
                    ..Default::default()
                },
            )
            .await
            .map_err(map_hub_err)?;
            let reply = h
                .wait(WORKSPACE_START_RESUME_ACTION_WAIT_TIMEOUT)
                .await
                .map_err(map_hub_err)?;
            let updated_ws: Workspace = decode_reply(reply)?;
            updated_ws.current_epoch
        };

        return build_turn_submit_response(
            lease,
            ws_id,
            task.task_id.clone(),
            item.item_id.clone(),
            session_key,
            "START_OR_RESUME",
            epoch,
        )
        .await;
    }

    if reused_idle {
        if ws.resource_bundle_digest != ws.node_synced_resource_digest
            && let Some(ref node_id) = ws.assigned_node_id
            && let Ok(node_view) = lease.get_node(node_id).await
        {
            let ep = node_view.node.endpoint.trim();
            if !ep.is_empty()
                && !taskflow_proto::is_sim_endpoint(ep)
                && node_view.node.admin_status != NodeAdminStatus::Offline
                && node_view.node.health_status != NodeHealthStatus::Unreachable
                && s.transport.is_tunnel_connected(node_id).await
                && let Err(err) = crate::resource_sync::sync_workspace_resources_to_node(
                    lease,
                    &s.transport,
                    ws,
                    node_id,
                    ep,
                )
                .await
            {
                tracing::warn!(
                    workspace_id = %ws.workspace_id,
                    error = %err,
                    "pre-turn resources/sync failed; proceeding with turn"
                );
            }
        }
        if ws.shared_context_digest != ws.node_synced_shared_context_digest
            && let Some(ref node_id) = ws.assigned_node_id
            && let Ok(node_view) = lease.get_node(node_id).await
        {
            let ep = node_view.node.endpoint.trim();
            if !ep.is_empty()
                && !taskflow_proto::is_sim_endpoint(ep)
                && node_view.node.admin_status != NodeAdminStatus::Offline
                && node_view.node.health_status != NodeHealthStatus::Unreachable
                && s.transport.is_tunnel_connected(node_id).await
            {
                match s.git_handle.acquire() {
                    Ok(git_lease) => {
                        if let Err(err) = Box::pin(
                            crate::shared_context_sync::sync_workspace_shared_context_to_node(
                                lease,
                                Some(&*git_lease),
                                &s.transport,
                                ws,
                                node_id,
                                ep,
                            ),
                        )
                        .await
                        {
                            tracing::warn!(
                                workspace_id = %ws.workspace_id,
                                error = %err,
                                "pre-turn shared-context/sync failed; proceeding with turn"
                            );
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %ws.workspace_id,
                            error = %err,
                            "failed acquiring builtin-git lease for pre-turn shared-context/sync; proceeding with turn"
                        );
                    }
                }
            }
        }

        let (primary_sha, heads_map) = writable_data_repo_heads_from_workspace(ws, None);
        if primary_sha.is_some() || !heads_map.is_empty() {
            let _ = lease
                .backfill_draft_dispatched_data_heads_if_missing(
                    &ws.workspace_id,
                    &item.item_id,
                    primary_sha,
                    &heads_map,
                )
                .await;
        }

        if lease.is_workspace_post_turn_closure_in_flight(&ws_id)
            || lease
                .get_blocking_review_cycle(&ws_id)
                .await
                .ok()
                .flatten()
                .is_some()
        {
            return Err(AppHttpError(TaskFlowError::Conflict(
                "review evaluation or barrier active; retry or queue".into(),
            )));
        }

        let marked_running_seq = lease
            .mark_session_idle_item_running_seq(&ws_id, &item.item_id)
            .await
            .ok()
            .flatten();

        let idem =
            idempotency_key.unwrap_or_else(|| format!("turn-{}", uuid::Uuid::new_v4().simple()));
        let cmd = WorkspaceInputCommand {
            expected_epoch: ws.current_epoch,
            idempotency_key: idem,
            payload: WorkspaceInputPayload::SendTurn {
                session_key: session_key.clone(),
                item_id: Some(item.item_id.clone()),
                prompt: preflight.prompt_trimmed.clone(),
                model: preflight.req_model.clone(),
                thought_level: preflight.req_thought_level.clone(),
                attachments: preflight.attachments.clone(),
                system_context: main_system_context,
                turn_id: None,
                guard_auto_fix: None,
                review_auto_fix: None,
            },
        };
        let input_res: Result<WorkspaceInputAck, AppHttpError> =
            match crate::messages::request_external_wait::<_, Value>(
                &s.external,
                HOSTING_PROXY_INPUT,
                Destination::Component(ComponentRef::module("hosting-proxy")),
                ProxyInputMsg {
                    workspace_id: ws_id.clone(),
                    cmd,
                    skip_eval_gate_wait: true,
                    allow_review_supplement: false,
                    expected_review_cycle_id: None,
                },
                MessageOptions::default(),
            )
            .await
            {
                Ok(h) => match h.wait(Duration::from_secs(30)).await {
                    Ok(reply) => decode_reply::<WorkspaceInputAck>(reply).map_err(AppHttpError),
                    Err(e) => Err(AppHttpError(map_hub_err(e))),
                },
                Err(e) => Err(AppHttpError(map_hub_err(e))),
            };

        match input_res {
            Ok(ack) => {
                if ack.deduplicated {
                    if marked_running_seq.is_some() {
                        let _ = lease
                            .revert_running_item_to_session_idle_with_seq(
                                &ws_id,
                                &item.item_id,
                                marked_running_seq,
                            )
                            .await;
                    }
                    if let Some((prev_cfg, prev_exec)) = prev_idle_patch {
                        let _ = lease
                            .restore_session_idle_item_after_failed_turn(
                                &ws_id,
                                &item.item_id,
                                prev_cfg.clone(),
                                prev_exec.clone(),
                            )
                            .await;
                    }
                }
                return build_turn_submit_response(
                    lease,
                    ws_id,
                    task.task_id.clone(),
                    item.item_id.clone(),
                    session_key,
                    "SEND_TURN",
                    ws.current_epoch,
                )
                .await;
            }
            Err(AppHttpError(TaskFlowError::NotFound(_))) => {
                if marked_running_seq.is_some() {
                    let _ = lease
                        .revert_running_item_to_session_idle_with_seq(
                            &ws_id,
                            &item.item_id,
                            marked_running_seq,
                        )
                        .await;
                }
                fallback_execute_acp_turn(
                    s,
                    lease,
                    ws,
                    task,
                    item,
                    dispatch_guard,
                    did_pause_resume,
                )
                .await?;
                return build_turn_submit_response(
                    lease,
                    ws_id,
                    task.task_id.clone(),
                    item.item_id.clone(),
                    session_key,
                    "SEND_TURN",
                    ws.current_epoch,
                )
                .await;
            }
            Err(AppHttpError(TaskFlowError::Conflict(ref msg)))
            | Err(AppHttpError(TaskFlowError::EpochFenced(ref msg)))
                if is_recoverable_send_turn_conflict(msg) =>
            {
                if marked_running_seq.is_some() {
                    let _ = lease
                        .revert_running_item_to_session_idle_with_seq(
                            &ws_id,
                            &item.item_id,
                            marked_running_seq,
                        )
                        .await;
                }
                fallback_execute_acp_turn(
                    s,
                    lease,
                    ws,
                    task,
                    item,
                    dispatch_guard,
                    did_pause_resume,
                )
                .await?;
                return build_turn_submit_response(
                    lease,
                    ws_id,
                    task.task_id.clone(),
                    item.item_id.clone(),
                    session_key,
                    "SEND_TURN",
                    ws.current_epoch,
                )
                .await;
            }
            Err(e) => {
                if marked_running_seq.is_some() {
                    let _ = lease
                        .revert_running_item_to_session_idle_with_seq(
                            &ws_id,
                            &item.item_id,
                            marked_running_seq,
                        )
                        .await;
                }
                return Err(e);
            }
        }
    }

    let attempt = dispatch_next_runnable_item_unlocked(
        &s.repo_handle,
        Some(&s.git_handle),
        &s.transport,
        s.control_advertise_url.as_deref(),
        &ws_id,
        Some(item.item_id.as_str()),
        true,
    )
    .await
    .map_err(AppHttpError)?;
    if !matches!(attempt, DispatchAttempt::Dispatched) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace {ws_id} already has active item or is busy during dispatch"
        ))
        .into());
    }

    build_turn_submit_response(
        lease,
        ws_id,
        task.task_id.clone(),
        item.item_id.clone(),
        session_key,
        "DISPATCH_ITEM",
        ws.current_epoch,
    )
    .await
}

async fn build_turn_submit_response(
    lease: &TaskFlowRepo,
    ws_id: String,
    task_id: String,
    item_id: String,
    session_key: String,
    dispatched_action: &str,
    epoch: i64,
) -> Result<SubmitWorkspaceTurnResponse, AppHttpError> {
    let queued_turns = lease.list_workspace_queued_turns(&ws_id).await.ok();
    Ok(SubmitWorkspaceTurnResponse {
        workspace_id: ws_id,
        task_id,
        item_id,
        session_key,
        dispatched_action: dispatched_action.to_string(),
        epoch,
        queued_turn: None,
        queued_turns,
        fallback_reason: None,
        review_cycle: None,
        review_note_delivered_live: None,
    })
}

fn is_turn_busy_race_conflict(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("already has active item")
        || lower.contains("already executing")
        || lower.contains("busy")
        || lower.contains("active turn")
        || lower.contains("in progress")
        || lower.contains("migrating")
        || lower.contains("already has a turn running")
        || lower.contains("strict serial execution")
        || lower.contains("review evaluation")
        || lower.contains("barrier active")
        || is_transient_checkpoint_or_archive_conflict(msg)
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_turn_and_respond(
    s: &HttpState,
    lease: &TaskFlowRepo,
    ws_id: String,
    ws_status: WorkspaceStatus,
    epoch: i64,
    has_active_item: bool,
    session_key: String,
    agent_profile: String,
    permission_mode: AcpPermissionMode,
    prompt_trimmed: String,
    req_model: Option<String>,
    req_thought_level: Option<String>,
    target_node_id: Option<String>,
    attachments: Vec<TurnAttachmentRef>,
    idempotency_key: Option<String>,
    urgent: bool,
    fallback_reason: Option<String>,
    mut submit_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
) -> Result<SubmitWorkspaceTurnResponse, AppHttpError> {
    let (qt, _) = lease
        .enqueue_workspace_queued_turn(
            &ws_id,
            EnqueueWorkspaceQueuedTurnInput {
                session_key: session_key.clone(),
                agent_profile,
                permission_mode,
                prompt: prompt_trimmed,
                model: req_model,
                thought_level: req_thought_level,
                target_node_id,
                attachments,
                idempotency_key,
                urgent,
            },
        )
        .await?;
    // Release submit_guard before publishing WORKSPACE_SCHEDULABLE so AutoSchedulerHandler
    // does not miss an immediate wakeup via try_acquire_workspace_turn_submit_lock.
    let _ = submit_guard.take();
    if ws_status == WorkspaceStatus::Unbound {
        let _ = s.external.publish(
            WORKSPACE_SCHEDULABLE,
            Destination::Broadcast,
            WorkspaceSchedulableEvent {
                workspace_id: ws_id.clone(),
            },
            MessageOptions::default(),
            PublishPolicy::DropNewest,
        );
    } else if !has_active_item
        && matches!(ws_status, WorkspaceStatus::Idle | WorkspaceStatus::Active)
    {
        let _ = s.external.command(
            CONTROL_WORKSPACES_DISPATCH_NEXT,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceDispatchNextMsg {
                workspace_id: ws_id.clone(),
                preferred_item_id: None,
            },
            MessageOptions {
                lane_key: Some(format!("dispatch:{ws_id}")),
                ..Default::default()
            },
        );
    }
    let queued_turns = lease.list_workspace_queued_turns(&ws_id).await?;
    Ok(SubmitWorkspaceTurnResponse {
        workspace_id: ws_id,
        task_id: String::new(),
        item_id: String::new(),
        session_key,
        dispatched_action: "QUEUED".to_string(),
        epoch,
        queued_turn: Some(qt),
        queued_turns: Some(queued_turns),
        fallback_reason,
        review_cycle: None,
        review_note_delivered_live: None,
    })
}

pub(crate) enum SubmitReviewNoteOutcome {
    Responded(Box<SubmitWorkspaceTurnResponse>),
    Fallback(Option<String>),
}

#[allow(clippy::too_many_arguments)]
async fn try_append_review_note_for_submit(
    s: &HttpState,
    lease: &ServiceLease<TaskFlowRepo>,
    dispatch_guard: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ws_id: &str,
    rev_cyc: &taskflow_proto::WorkspaceReviewCycle,
    params: &NormalizedWorkspaceTurnParams,
    req: &SubmitWorkspaceTurnRequest,
    clean_idem: Option<&str>,
) -> Result<SubmitReviewNoteOutcome, AppHttpError> {
    let secrets = crate::review_orchestrator::load_workspace_redaction_secrets(lease, ws_id).await;
    let note = match crate::review_orchestrator::prepare_redacted_review_supplemental_note(
        &params.prompt_trimmed,
        params.attachments.clone(),
        rev_cyc.status,
        &secrets,
    ) {
        Ok(n) => n,
        Err(e) => {
            if !req.queue_if_busy {
                return Err(e.into());
            }
            return Ok(SubmitReviewNoteOutcome::Fallback(Some(format!(
                "无法转为评审补充信息（{e}），已加入提交队列"
            ))));
        }
    };
    let updated_cycle = match lease
        .append_review_cycle_supplemental_note(ws_id, &rev_cyc.cycle_id, note.clone())
        .await
    {
        Ok(c) => c,
        Err(e) => {
            if !req.queue_if_busy {
                return Err(e.into());
            }
            return Ok(SubmitReviewNoteOutcome::Fallback(Some(format!(
                "记录评审补充信息失败（{e}），已加入提交队列"
            ))));
        }
    };
    let live_target = crate::review_orchestrator::resolve_live_review_supplement_target(
        &params.initial_ws,
        &updated_cycle,
    );
    let expected_epoch = params.initial_ws.current_epoch;
    let cycle_id = rev_cyc.cycle_id.clone();
    let session_key = params.session_key.clone();
    let _ = dispatch_guard.take();
    let (final_cycle, delivered_live, _detail) = Box::pin(
        crate::review_orchestrator::deliver_review_supplemental_note_live(
            &s.external,
            &s.repo_handle,
            ws_id,
            expected_epoch,
            &cycle_id,
            &note,
            live_target,
            updated_cycle,
        ),
    )
    .await;
    let after_lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let queued_turns = after_lease.list_workspace_queued_turns(ws_id).await.ok();
    let item_id = final_cycle
        .current_review_item_id
        .clone()
        .or_else(|| final_cycle.current_remediate_item_id.clone())
        .unwrap_or_default();
    let resp = SubmitWorkspaceTurnResponse {
        workspace_id: ws_id.to_string(),
        task_id: String::new(),
        item_id,
        session_key,
        dispatched_action: "APPENDED_REVIEW_NOTE".to_string(),
        epoch: expected_epoch,
        queued_turn: None,
        queued_turns,
        fallback_reason: None,
        review_cycle: Some(final_cycle),
        review_note_delivered_live: Some(delivered_live),
    };
    if let Some(idem) = clean_idem {
        after_lease.record_recent_dispatched_turn_idem(ws_id, idem, &resp);
    }
    Ok(SubmitReviewNoteOutcome::Responded(Box::new(resp)))
}

#[allow(clippy::too_many_arguments)]
async fn execute_append_active_turn_for_submit(
    s: &HttpState,
    lease: ServiceLease<TaskFlowRepo>,
    mut dispatch_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    mut submit_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    ws_id: String,
    params: NormalizedWorkspaceTurnParams,
    req: SubmitWorkspaceTurnRequest,
    active_task_id: String,
    active_item_id: String,
    clean_idem: Option<String>,
    user_submitted_at: String,
) -> Result<SubmitWorkspaceTurnResponse, AppHttpError> {
    let expected_epoch = params.initial_ws.current_epoch;
    let idem_key = clean_idem
        .as_deref()
        .map(|k| format!("turn-append-{k}"))
        .unwrap_or_else(|| format!("turn-append-{}", uuid::Uuid::new_v4().simple()));
    let cmd = WorkspaceInputCommand {
        expected_epoch,
        idempotency_key: idem_key,
        payload: WorkspaceInputPayload::AppendTurn {
            session_key: params.session_key.clone(),
            item_id: Some(active_item_id.clone()),
            prompt: params.prompt_trimmed.clone(),
            attachments: params.attachments.clone(),
            turn_id: clean_idem.clone(),
            allow_review_context: false,
            review_cycle_id: None,
        },
    };
    let _ = dispatch_guard.take();
    drop(lease);
    let rpc_res = match crate::messages::request_external_wait::<_, Value>(
        &s.external,
        HOSTING_PROXY_INPUT,
        Destination::Component(ComponentRef::module("hosting-proxy")),
        ProxyInputMsg {
            workspace_id: ws_id.clone(),
            cmd,
            skip_eval_gate_wait: false,
            allow_review_supplement: false,
            expected_review_cycle_id: None,
        },
        MessageOptions::default(),
    )
    .await
    {
        Ok(h) => match h.wait(Duration::from_secs(22)).await {
            Ok(reply) => decode_reply::<WorkspaceInputAck>(reply),
            Err(e) => Err(map_hub_err(e)),
        },
        Err(e) => Err(map_hub_err(e)),
    };
    let reason = match rpc_res {
        Ok(ack) if ack.accepted => {
            let after_lease = s
                .repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let queued_turns = after_lease.list_workspace_queued_turns(&ws_id).await.ok();
            if let Err(err) = Box::pin(after_lease.auto_resolve_session_soft_todos_on_user_turn(
                &ws_id,
                &params.session_key,
                &user_submitted_at,
            ))
            .await
            {
                tracing::warn!(
                    workspace_id = %ws_id,
                    session_key = %params.session_key,
                    error = %err,
                    "auto_resolve_session_soft_todos_on_user_turn failed after APPENDED_ACTIVE"
                );
            }
            let resp = SubmitWorkspaceTurnResponse {
                workspace_id: ws_id.clone(),
                task_id: active_task_id,
                item_id: active_item_id,
                session_key: params.session_key,
                dispatched_action: "APPENDED_ACTIVE".to_string(),
                epoch: ack.epoch,
                queued_turn: None,
                queued_turns,
                fallback_reason: None,
                review_cycle: None,
                review_note_delivered_live: None,
            };
            if let Some(ref idem) = clean_idem {
                after_lease.record_recent_dispatched_turn_idem(&ws_id, idem, &resp);
            }
            return Ok(resp);
        }
        Ok(_) => "当前无法轮中追加，已加入提交队列待本轮结束后执行".to_string(),
        Err(err) if is_definitive_append_pre_execution_rejection(&err) => {
            map_append_turn_error_reason(&err.to_string(), false)
        }
        Err(err) => {
            return Err(err.into());
        }
    };
    if !req.queue_if_busy {
        return Err(TaskFlowError::Conflict(reason).into());
    }
    let after_lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (fb_dg, fb_eval_timed_out) = after_lease
        .acquire_workspace_dispatch_lock_after_review_eval(&ws_id, Duration::from_millis(3000))
        .await;
    let latest_ws = after_lease.get_workspace(&ws_id).await?;
    if latest_ws.status == WorkspaceStatus::Migrating {
        return Err(
            TaskFlowError::Conflict(format!("workspace {ws_id} is currently migrating")).into(),
        );
    }
    validate_acp_profile_for_queue_or_turn(
        &after_lease,
        req.target_node_id.as_deref(),
        latest_ws.assigned_node_id.as_deref(),
        &params.agent_profile,
    )
    .await?;
    if let Some(ref target_nid) = req.target_node_id
        && let Some(ref cur_nid) = latest_ws.assigned_node_id
        && target_nid != cur_nid
    {
        return Err(TaskFlowError::Conflict(format!(
            "cannot queue turn with cross-node target_node_id '{target_nid}' while workspace {ws_id} is hosted on '{cur_nid}'"
        ))
        .into());
    }
    let live_has_active = latest_ws.status != WorkspaceStatus::Paused
        && (fb_eval_timed_out
            || after_lease.is_workspace_post_turn_closure_in_flight(&ws_id)
            || after_lease
                .get_blocking_review_cycle(&ws_id)
                .await
                .ok()
                .flatten()
                .is_some()
            || after_lease
                .list_workspace_items(&ws_id)
                .await
                .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
                .unwrap_or(true));
    drop(fb_dg);
    Box::pin(enqueue_turn_and_respond(
        s,
        &after_lease,
        ws_id,
        latest_ws.status,
        latest_ws.current_epoch,
        live_has_active,
        params.session_key,
        params.agent_profile,
        params.permission_mode,
        params.prompt_trimmed,
        params.req_model,
        params.req_thought_level,
        req.target_node_id,
        params.attachments,
        req.idempotency_key,
        req.urgent,
        Some(reason),
        submit_guard.take(),
    ))
    .await
}

async fn find_active_controlled_subsession(
    repo: &TaskFlowRepo,
    ws_id: &str,
    session_key: &str,
) -> Result<Option<taskflow_proto::WorkspaceManagedSubsession>, TaskFlowError> {
    let clean_sk = sanitize_session_key(session_key);
    if clean_sk == "main" {
        return Ok(None);
    }
    Ok(repo
        .list_workspace_managed_subsessions(ws_id)
        .await?
        .into_iter()
        .find(|sub| {
            sanitize_session_key(&sub.session_key) == clean_sk
                && !matches!(
                    sub.status,
                    taskflow_proto::ManagedSubsessionStatus::Destroyed
                        | taskflow_proto::ManagedSubsessionStatus::Cancelled
                )
        }))
}

fn controlled_subsession_turn_conflict_message(session_key: &str) -> String {
    format!(
        "受控子会话「{session_key}」由 main 主会话统一编排与验收，禁止直接发起普通对话或排入执行队列；请切回 main 发送指令或通过子会话验收/返工流转"
    )
}

async fn submit_workspace_turn_inner(
    s: &HttpState,
    ws_id: String,
    req: SubmitWorkspaceTurnRequest,
) -> Result<SubmitWorkspaceTurnResponse, AppHttpError> {
    let user_submitted_at = chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let clean_idem = req
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string);
    if let Some(ref idem) = clean_idem
        && let Some(cached) = lease.lookup_recent_dispatched_turn_idem(&ws_id, idem)
    {
        return Ok(cached);
    }
    if (!req.prompt.trim().is_empty() || !req.attachments.is_empty())
        && let Ok(peek_ws) = lease.get_workspace(&ws_id).await
    {
        let peek_profile = resolve_effective_acp_profile(
            &lease,
            req.agent_profile.as_deref(),
            Some(&peek_ws),
            req.target_node_id
                .as_deref()
                .or(peek_ws.assigned_node_id.as_deref()),
        )
        .await;
        Box::pin(pre_heal_acp_profile_before_dispatch_lock(
            &lease,
            &s.transport,
            req.target_node_id.as_deref(),
            peek_ws.assigned_node_id.as_deref(),
            &peek_profile,
        ))
        .await;
    }
    let mut submit_guard = Some(lease.acquire_workspace_turn_submit_lock(&ws_id).await);
    if let Some(ref idem) = clean_idem
        && let Some(cached) = lease.lookup_recent_dispatched_turn_idem(&ws_id, idem)
    {
        return Ok(cached);
    }
    let (dg, eval_timed_out) = if !req.queue_if_busy && !req.append_if_active {
        lease
            .acquire_workspace_dispatch_lock_after_post_turn_closure(
                &ws_id,
                Duration::from_millis(3000),
            )
            .await
    } else {
        lease
            .acquire_workspace_dispatch_lock_after_review_eval(&ws_id, Duration::from_millis(3000))
            .await
    };
    let mut dispatch_guard = Some(dg);

    let mut params = Box::pin(normalize_workspace_turn_params(&lease, &ws_id, &req)).await?;
    if taskflow_proto::is_review_subsession_key(&params.session_key) {
        return Err(TaskFlowError::Conflict(format!(
            "只读评审会话「{}」禁止直接提交普通对话，请在归属会话中通过评审补充或评审操作流转",
            params.session_key
        ))
        .into());
    }
    let controlled_subsession =
        find_active_controlled_subsession(&lease, &ws_id, &params.session_key).await?;
    let controlled_err = controlled_subsession_turn_conflict_message(&params.session_key);
    if controlled_subsession.is_some() && !req.append_if_active {
        return Err(TaskFlowError::Conflict(controlled_err).into());
    }
    let mut append_fallback_reason: Option<String> = None;

    if let Some(ref idem) = clean_idem {
        let existing_queue = lease.list_workspace_queued_turns(&ws_id).await?;
        if let Some(existing_qt) = existing_queue
            .iter()
            .find(|q| q.idempotency_key.as_deref() == Some(idem.as_str()))
            .cloned()
        {
            let _ = dispatch_guard.take();
            return Ok(SubmitWorkspaceTurnResponse {
                workspace_id: ws_id,
                task_id: String::new(),
                item_id: String::new(),
                session_key: existing_qt.session_key.clone(),
                dispatched_action: "QUEUED".to_string(),
                epoch: params.initial_ws.current_epoch,
                queued_turn: Some(existing_qt),
                queued_turns: Some(existing_queue),
                fallback_reason: None,
                review_cycle: None,
                review_note_delivered_live: None,
            });
        }
    }

    if (req.append_if_active || req.queue_if_busy)
        && params.initial_ws.status != WorkspaceStatus::Migrating
    {
        let _ =
            find_blocking_item_healing_orphaned_single_turn(&lease, &ws_id, &mut params.initial_ws)
                .await?;
    }

    if req.append_if_active {
        if params.initial_ws.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {ws_id} is currently migrating"
            ))
            .into());
        }
        let blocking_review = lease.get_blocking_review_cycle(&ws_id).await?;
        let eval_in_flight = lease.is_review_eval_in_flight(&ws_id);
        let closure_in_flight = lease.is_pre_checkpoint_settlement_in_flight(&ws_id)
            || lease.is_post_commit_closure_in_flight(&ws_id);
        let review_eval_in_flight = eval_timed_out || eval_in_flight || closure_in_flight;
        let active_item = if params.initial_ws.status != WorkspaceStatus::Paused {
            lease
                .list_workspace_items(&ws_id)
                .await?
                .into_iter()
                .find(|it| it.is_blocking_serial_dispatch())
        } else {
            None
        };

        if let Some(ref rev_cyc) = blocking_review {
            if let Some(ref target_nid) = req.target_node_id
                && let Some(ref cur_nid) = params.initial_ws.assigned_node_id
                && target_nid != cur_nid
            {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot append with cross-node target_node_id '{target_nid}' while workspace {ws_id} is hosted on '{cur_nid}'"
                ))
                .into());
            }
            let active_sk = sanitize_session_key(&rev_cyc.source_session_key);
            let ineligible_reason = if matches!(
                params.initial_ws.status,
                WorkspaceStatus::Migrating | WorkspaceStatus::Paused | WorkspaceStatus::Blocked
            ) {
                Some(format!(
                    "当前工作区处于 {} 状态，暂无法追加评审补充信息，已加入提交队列待恢复后执行",
                    params.initial_ws.status.as_str()
                ))
            } else if active_sk != params.session_key {
                Some(format!(
                    "当前自动评审归属会话「{active_sk}」，暂不能直接将「{}」的输入追加为评审补充信息，已加入提交队列待释放后执行",
                    params.session_key
                ))
            } else {
                None
            };
            if let Some(reason) = ineligible_reason {
                if controlled_subsession.is_some() {
                    let msg = if active_sk != params.session_key {
                        controlled_err
                    } else {
                        format!(
                            "当前工作区处于 {} 状态，暂无法向受控子会话「{}」追加评审补充信息",
                            params.initial_ws.status.as_str(),
                            params.session_key
                        )
                    };
                    return Err(TaskFlowError::Conflict(msg).into());
                }
                if !req.queue_if_busy {
                    return Err(TaskFlowError::Conflict(reason).into());
                }
                append_fallback_reason = Some(reason);
            } else {
                match Box::pin(try_append_review_note_for_submit(
                    s,
                    &lease,
                    &mut dispatch_guard,
                    &ws_id,
                    rev_cyc,
                    &params,
                    &req,
                    clean_idem.as_deref(),
                ))
                .await?
                {
                    SubmitReviewNoteOutcome::Responded(resp) => return Ok(*resp),
                    SubmitReviewNoteOutcome::Fallback(reason) => {
                        if controlled_subsession.is_some() {
                            return Err(
                                TaskFlowError::Conflict(reason.unwrap_or(controlled_err)).into()
                            );
                        }
                        append_fallback_reason = reason;
                    }
                }
            }
        } else if controlled_subsession.is_some() {
            return Err(TaskFlowError::Conflict(controlled_err).into());
        } else if review_eval_in_flight {
            let reason = if !eval_timed_out && !eval_in_flight && closure_in_flight {
                "当前任务正在收尾提交状态，已加入提交队列待收尾通过后按序执行".to_string()
            } else {
                "当前工作区正在执行独立评审门禁评估，已加入提交队列待评估完成后处理".to_string()
            };
            if !req.queue_if_busy {
                return Err(TaskFlowError::Conflict(reason).into());
            }
            append_fallback_reason = Some(reason);
        } else if let Some(ref active) = active_item {
            if let Some(ref target_nid) = req.target_node_id
                && let Some(ref cur_nid) = params.initial_ws.assigned_node_id
                && target_nid != cur_nid
            {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot append with cross-node target_node_id '{target_nid}' while workspace {ws_id} is hosted on '{cur_nid}'"
                ))
                .into());
            }
            match check_append_active_eligibility_for_submit(
                &params.initial_ws,
                active,
                &params,
                &req,
            ) {
                Err(reason) => {
                    if !req.queue_if_busy {
                        return Err(TaskFlowError::Conflict(reason).into());
                    }
                    append_fallback_reason = Some(reason);
                }
                Ok(active) => {
                    let active_task_id = active.task_id.clone();
                    let active_item_id = active.item_id.clone();
                    return Box::pin(execute_append_active_turn_for_submit(
                        s,
                        lease,
                        dispatch_guard,
                        submit_guard,
                        ws_id,
                        params,
                        req,
                        active_task_id,
                        active_item_id,
                        clean_idem,
                        user_submitted_at,
                    ))
                    .await;
                }
            }
        }
    }

    if req.queue_if_busy {
        if params.initial_ws.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {ws_id} is currently migrating"
            ))
            .into());
        }
        let has_active_item = params.initial_ws.status != WorkspaceStatus::Paused
            && lease
                .list_workspace_items(&ws_id)
                .await?
                .into_iter()
                .any(|it| it.is_blocking_serial_dispatch());
        let has_blocking_review = lease.is_workspace_post_turn_closure_in_flight(&ws_id)
            || lease.get_blocking_review_cycle(&ws_id).await?.is_some();
        let has_existing_queue = has_blocking_review
            || lease.has_dispatching_workspace_queued_turn(&ws_id).await?
            || (!req.urgent
                && lease
                    .has_workspace_queued_turns(&ws_id, false, true)
                    .await?);
        if has_active_item || has_existing_queue {
            validate_acp_profile_for_queue_or_turn(
                &lease,
                req.target_node_id.as_deref(),
                params.initial_ws.assigned_node_id.as_deref(),
                &params.agent_profile,
            )
            .await?;
            if let Some(ref target_nid) = req.target_node_id
                && let Some(ref cur_nid) = params.initial_ws.assigned_node_id
                && target_nid != cur_nid
            {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot queue turn with cross-node target_node_id '{target_nid}' while workspace {ws_id} is hosted on '{cur_nid}'"
                ))
                .into());
            }
            let _ = dispatch_guard.take();
            return Box::pin(enqueue_turn_and_respond(
                s,
                &lease,
                ws_id,
                params.initial_ws.status,
                params.initial_ws.current_epoch,
                has_active_item || has_blocking_review,
                params.session_key,
                params.agent_profile,
                params.permission_mode,
                params.prompt_trimmed,
                params.req_model,
                params.req_thought_level,
                req.target_node_id,
                params.attachments,
                req.idempotency_key,
                req.urgent,
                append_fallback_reason,
                submit_guard.take(),
            ))
            .await;
        }
    }

    let snapshot_ws_status = params.initial_ws.status;
    let snapshot_epoch = params.initial_ws.current_epoch;
    let backup_params = if req.queue_if_busy {
        Some((
            params.session_key.clone(),
            params.agent_profile.clone(),
            params.permission_mode,
            params.prompt_trimmed.clone(),
            params.req_model.clone(),
            params.req_thought_level.clone(),
            params.attachments.clone(),
        ))
    } else {
        None
    };

    let preflight = match Box::pin(finish_workspace_turn_preflight(
        &lease,
        &s.transport,
        &ws_id,
        &req,
        params,
    ))
    .await
    {
        Ok(p) => p,
        Err(AppHttpError(TaskFlowError::Conflict(ref msg)))
            if req.queue_if_busy
                && (msg.contains("already has active item")
                    || msg.contains("migrating")
                    || msg.contains("active review cycle barrier")
                    || msg.contains("finalizing active task closure")
                    || msg.contains("queued turns waiting")) =>
        {
            if let Some((
                session_key,
                agent_profile,
                permission_mode,
                prompt_trimmed,
                req_model,
                req_thought_level,
                attachments,
            )) = backup_params
            {
                let latest_ws = lease.get_workspace(&ws_id).await?;
                if latest_ws.status == WorkspaceStatus::Migrating {
                    return Err(TaskFlowError::Conflict(format!(
                        "workspace {ws_id} is currently migrating"
                    ))
                    .into());
                }
                validate_acp_profile_for_queue_or_turn(
                    &lease,
                    req.target_node_id.as_deref(),
                    latest_ws.assigned_node_id.as_deref(),
                    &agent_profile,
                )
                .await?;
                if let Some(ref target_nid) = req.target_node_id
                    && let Some(ref cur_nid) = latest_ws.assigned_node_id
                    && target_nid != cur_nid
                {
                    return Err(TaskFlowError::Conflict(format!(
                            "cannot queue turn with cross-node target_node_id '{target_nid}' while workspace {ws_id} is hosted on '{cur_nid}'"
                        ))
                        .into());
                }
                let live_has_active = latest_ws.status != WorkspaceStatus::Paused
                    && (lease.is_workspace_post_turn_closure_in_flight(&ws_id)
                        || lease
                            .get_blocking_review_cycle(&ws_id)
                            .await
                            .ok()
                            .flatten()
                            .is_some()
                        || lease
                            .list_workspace_items(&ws_id)
                            .await
                            .map(|items| {
                                items.into_iter().any(|it| it.is_blocking_serial_dispatch())
                            })
                            .unwrap_or(true));
                let _ = dispatch_guard.take();
                return Box::pin(enqueue_turn_and_respond(
                    s,
                    &lease,
                    ws_id,
                    latest_ws.status,
                    latest_ws.current_epoch,
                    live_has_active,
                    session_key,
                    agent_profile,
                    permission_mode,
                    prompt_trimmed,
                    req_model,
                    req_thought_level,
                    req.target_node_id,
                    attachments,
                    req.idempotency_key,
                    req.urgent,
                    None,
                    submit_guard.take(),
                ))
                .await;
            }
            return Err(AppHttpError(TaskFlowError::Conflict(msg.clone())));
        }
        Err(e) => return Err(e),
    };

    let mut main_system_context = if preflight.session_key == "main" {
        Box::pin(
            crate::subsession_lifecycle::build_workspace_subsession_status_context(&lease, &ws_id),
        )
        .await
        .ok()
        .flatten()
    } else {
        None
    };

    let ws_pre = lease.get_workspace(&ws_id).await?;
    let needs_start_or_resume = ws_pre.status == WorkspaceStatus::Unbound
        || ws_pre.assigned_node_id.is_none()
        || matches!(
            ws_pre.status,
            WorkspaceStatus::Paused | WorkspaceStatus::Blocked
        )
        || preflight.target_change;

    if !needs_start_or_resume {
        let freshness = Box::pin(
            crate::shared_context_sync::ensure_workspace_freshness_before_turn(
                &lease,
                Some(&s.git_handle),
                &s.transport,
                &ws_id,
            ),
        )
        .await;
        if let Some(ref blocked) = freshness.blocked_reason {
            return Err(AppHttpError::from(TaskFlowError::Conflict(format!(
                "pre-turn freshness barrier blocked: {blocked}"
            ))));
        }
        if !freshness.warnings.is_empty() {
            tracing::warn!(
                workspace_id = %ws_id,
                warnings = ?freshness.warnings,
                "pre-turn freshness barrier completed with warnings"
            );
            main_system_context =
                crate::shared_context_sync::append_freshness_warnings_to_system_context(
                    main_system_context,
                    &freshness.warnings,
                );
        }
    }

    let (task, item, reused_idle, created_new, prev_state) =
        Box::pin(lease.ensure_session_turn_item_for_queued_turn(
            &ws_id,
            &preflight.session_key,
            &preflight.agent_profile,
            preflight.permission_mode,
            &preflight.prompt_trimmed,
            preflight.req_model.as_deref(),
            preflight.req_thought_level.as_deref(),
            &preflight.attachments,
            main_system_context.as_deref(),
            None,
        ))
        .await?;

    let prev_idle_patch = if reused_idle {
        Some((item.driver_config.clone(), item.exec_command.clone()))
    } else {
        None
    };

    let mut did_pause_resume = false;
    let mut updated_item = item;
    if reused_idle {
        let mut cfg = updated_item
            .acp_driver_config()
            .unwrap_or_else(taskflow_proto::AcpDriverConfig::default);
        apply_acp_driver_config_patch(
            &mut cfg,
            &preflight.agent_profile,
            &preflight.session_key,
            preflight.permission_mode,
            &preflight.prompt_trimmed,
            &preflight.attachments,
            main_system_context.clone(),
            preflight.req_model.as_deref(),
            preflight.req_thought_level.as_deref(),
        );
        updated_item = lease
            .patch_task_item(
                &updated_item.item_id,
                PatchTaskItemRequest {
                    driver_config: serde_json::to_value(&cfg).ok(),
                    exec_command: Some(preflight.prompt_trimmed.clone()),
                    ..Default::default()
                },
            )
            .await?;
        if needs_start_or_resume && updated_item.status == TaskItemStatus::SessionIdle {
            did_pause_resume = true;
            let _ = lease
                .apply_task_item_action(&updated_item.item_id, TaskItemAction::Pause, None)
                .await;
            if let Ok(resumed) = lease
                .apply_task_item_action(&updated_item.item_id, TaskItemAction::Resume, None)
                .await
            {
                updated_item = resumed;
            }
        }
    }
    let ws = lease.get_workspace(&ws_id).await?;
    match Box::pin(execute_prepared_workspace_turn(
        s,
        &lease,
        &ws,
        &task,
        &updated_item,
        reused_idle,
        needs_start_or_resume,
        &preflight,
        req.idempotency_key.clone(),
        main_system_context,
        &mut dispatch_guard,
        prev_idle_patch.as_ref(),
        &mut did_pause_resume,
    ))
    .await
    {
        Ok(resp) => {
            let _ = dispatch_guard.take();
            if resp.dispatched_action != "QUEUED"
                && let Err(err) = Box::pin(lease.auto_resolve_session_soft_todos_on_user_turn(
                    &ws_id,
                    &resp.session_key,
                    &user_submitted_at,
                ))
                .await
            {
                tracing::warn!(
                    workspace_id = %ws_id,
                    session_key = %resp.session_key,
                    error = %err,
                    "auto_resolve_session_soft_todos_on_user_turn failed after turn dispatch"
                );
            }
            if let Some(ref idem) = clean_idem {
                lease.record_recent_dispatched_turn_idem(&ws_id, idem, &resp);
            }
            Ok(resp)
        }
        Err(AppHttpError(TaskFlowError::Conflict(ref msg)))
            if req.queue_if_busy && is_turn_busy_race_conflict(msg) =>
        {
            if !reused_idle {
                let _ = lease
                    .rollback_queued_turn_item_prep(
                        &ws_id,
                        &updated_item.item_id,
                        created_new,
                        prev_state,
                    )
                    .await;
            } else if let Some((prev_cfg, prev_exec)) = prev_idle_patch {
                if did_pause_resume {
                    let _ = lease
                        .restore_session_idle_item_after_failed_turn(
                            &ws_id,
                            &updated_item.item_id,
                            prev_cfg,
                            prev_exec,
                        )
                        .await;
                } else {
                    let _ = lease
                        .patch_task_item(
                            &updated_item.item_id,
                            PatchTaskItemRequest {
                                driver_config: prev_cfg,
                                exec_command: Some(prev_exec),
                                ..Default::default()
                            },
                        )
                        .await;
                }
            }
            let latest_ws = lease.get_workspace(&ws_id).await.ok();
            let ws_status = latest_ws
                .as_ref()
                .map(|w| w.status)
                .unwrap_or(snapshot_ws_status);
            let epoch = latest_ws
                .as_ref()
                .map(|w| w.current_epoch)
                .unwrap_or(snapshot_epoch);
            if ws_status == WorkspaceStatus::Migrating {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace {ws_id} is currently migrating"
                ))
                .into());
            }
            if let Some(ref target_nid) = req.target_node_id
                && let Some(ref cur_nid) =
                    latest_ws.as_ref().and_then(|w| w.assigned_node_id.as_ref())
                && target_nid != *cur_nid
            {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot queue turn with cross-node target_node_id '{target_nid}' while workspace {ws_id} is hosted on '{cur_nid}'"
                ))
                .into());
            }
            let live_has_active = ws_status != WorkspaceStatus::Paused
                && (lease.is_workspace_post_turn_closure_in_flight(&ws_id)
                    || lease
                        .get_blocking_review_cycle(&ws_id)
                        .await
                        .ok()
                        .flatten()
                        .is_some()
                    || lease
                        .list_workspace_items(&ws_id)
                        .await
                        .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
                        .unwrap_or(true));
            let _ = dispatch_guard.take();
            Box::pin(enqueue_turn_and_respond(
                s,
                &lease,
                ws_id,
                ws_status,
                epoch,
                live_has_active,
                preflight.session_key,
                preflight.agent_profile,
                preflight.permission_mode,
                preflight.prompt_trimmed,
                preflight.req_model,
                preflight.req_thought_level,
                req.target_node_id,
                preflight.attachments,
                req.idempotency_key,
                req.urgent,
                None,
                submit_guard.take(),
            ))
            .await
        }
        Err(err) => {
            if !reused_idle {
                let _ = lease
                    .rollback_queued_turn_item_prep(
                        &ws_id,
                        &updated_item.item_id,
                        created_new,
                        prev_state,
                    )
                    .await;
            } else if let Some((prev_cfg, prev_exec)) = prev_idle_patch {
                if did_pause_resume {
                    let _ = lease
                        .restore_session_idle_item_after_failed_turn(
                            &ws_id,
                            &updated_item.item_id,
                            prev_cfg,
                            prev_exec,
                        )
                        .await;
                } else {
                    let _ = lease
                        .patch_task_item(
                            &updated_item.item_id,
                            PatchTaskItemRequest {
                                driver_config: prev_cfg,
                                exec_command: Some(prev_exec),
                                ..Default::default()
                            },
                        )
                        .await;
                }
            }
            Err(err)
        }
    }
}

async fn fallback_execute_acp_turn(
    s: &HttpState,
    lease: &TaskFlowRepo,
    ws: &Workspace,
    task: &WorkTask,
    updated_item: &TaskItem,
    dispatch_guard: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    did_pause_resume: &mut bool,
) -> Result<(), AppHttpError> {
    let Some(ref nid) = ws.assigned_node_id else {
        return Err(TaskFlowError::Conflict(format!(
            "workspace {} has no assigned node",
            ws.workspace_id
        ))
        .into());
    };
    let (primary_sha, heads_map) = writable_data_repo_heads_from_workspace(ws, None);
    if primary_sha.is_some() || !heads_map.is_empty() {
        let _ = lease
            .backfill_draft_dispatched_data_heads_if_missing(
                &ws.workspace_id,
                &updated_item.item_id,
                primary_sha,
                &heads_map,
            )
            .await;
    }
    let _nv = lease.get_node(nid).await?;
    let exec_path = format!("/agent/v1/workspaces/{}/items/execute", ws.workspace_id);
    let exec_req = ExecuteWorkspaceItemRequest {
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        task: task.clone(),
        item: updated_item.clone(),
    };
    let resp = s
        .transport
        .post_json(nid, &exec_path, &exec_req, Some(Duration::from_secs(30)))
        .await
        .map_err(|e| {
            e.into_taskflow_error(&format!("agent execute RPC node {nid} {exec_path} failed"))
        })?;
    if resp.status().is_success() {
        let _ = lease
            .mark_session_idle_item_running_seq(&ws.workspace_id, &updated_item.item_id)
            .await;
        return Ok(());
    }
    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        *did_pause_resume = true;
        let _ = lease
            .apply_task_item_action(&updated_item.item_id, TaskItemAction::Pause, None)
            .await;
        let _ = lease
            .apply_task_item_action(&updated_item.item_id, TaskItemAction::Resume, None)
            .await;
        let _ = dispatch_guard.take();
        let h = crate::messages::request_external_wait::<_, Value>(
            &s.external,
            CONTROL_WORKSPACES_ACTION,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceActionMsg {
                workspace_id: ws.workspace_id.clone(),
                req: WorkspaceActionRequest {
                    action: WorkspaceAction::Resume,
                    expected_version: None,
                    reason: Some("reactivate SessionIdle workspace on turn".into()),
                },
                preferred_item_id: Some(updated_item.item_id.clone()),
            },
            MessageOptions {
                lane_key: Some(format!("action:{}", ws.workspace_id)),
                ..Default::default()
            },
        )
        .await
        .map_err(map_hub_err)?;
        let reply = h
            .wait(WORKSPACE_START_RESUME_ACTION_WAIT_TIMEOUT)
            .await
            .map_err(map_hub_err)?;
        let _ws_out: Workspace = decode_reply(reply)?;
        return Ok(());
    }
    let status = resp.status();
    let body_bytes = resp.bytes().await.unwrap_or_default();
    Err(decode_agent_err(status, &body_bytes).await)
}

#[derive(Debug, Clone, Default, Deserialize)]
struct SessionHistoryQuery {
    #[serde(default)]
    coalesce_chunks: bool,
    #[serde(default)]
    max_turns: Option<usize>,
    #[serde(default)]
    before_seq: Option<u64>,
    #[serde(default)]
    before_cursor: Option<String>,
    #[serde(default)]
    compact_tools: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct HistoryCursorAnchor {
    source_tag: String,
    line_hash: u64,
    timestamp: String,
    seq: u64,
}

fn fnv1a_64(s: &str) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in s.as_bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn parse_history_cursor(raw: Option<&str>) -> Result<Option<HistoryCursorAnchor>, TaskFlowError> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let mut parts = s.splitn(5, '|');
    let ver = parts.next().unwrap_or("");
    let source_tag = parts.next().unwrap_or("");
    let hash_hex = parts.next().unwrap_or("");
    let timestamp = parts.next().unwrap_or("");
    let seq_str = parts.next().unwrap_or("");
    if ver != "v1" || source_tag.is_empty() || hash_hex.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "invalid before_cursor".into(),
        ));
    }
    let line_hash = u64::from_str_radix(hash_hex, 16)
        .map_err(|_| TaskFlowError::InvalidRequest("invalid before_cursor hash".into()))?;
    let seq = seq_str
        .parse::<u64>()
        .map_err(|_| TaskFlowError::InvalidRequest("invalid before_cursor seq".into()))?;
    Ok(Some(HistoryCursorAnchor {
        source_tag: source_tag.to_string(),
        line_hash,
        timestamp: timestamp.to_string(),
        seq,
    }))
}

fn encode_history_cursor(ev: &TrackedHistoryEvent) -> String {
    format!(
        "v1|{}|{:016x}|{}|{}",
        ev.source_tag,
        ev.earliest_line_hash,
        ev.earliest_timestamp,
        ev.raw_min_seq.unwrap_or(ev.rec.seq)
    )
}

#[derive(Debug, Clone, Copy)]
enum SourceCursorMode<'a> {
    None,
    IncludeAll,
    SkipUntilAnchor(&'a HistoryCursorAnchor),
    SkipAfterTimestamp(&'a HistoryCursorAnchor),
}

fn is_coalescable_session_chunk(kind: taskflow_proto::SessionUpdateKind) -> bool {
    matches!(
        kind,
        taskflow_proto::SessionUpdateKind::AgentMessageChunk
            | taskflow_proto::SessionUpdateKind::AgentThoughtChunk
    )
}

fn extract_session_chunk_text(payload: &Value) -> Option<&str> {
    payload
        .get("content")
        .and_then(|c| c.get("text"))
        .and_then(Value::as_str)
        .or_else(|| payload.get("text").and_then(Value::as_str))
}

fn set_session_chunk_text(payload: &mut Value, text: String) {
    if let Some(c) = payload.get_mut("content").and_then(Value::as_object_mut)
        && c.get("text").is_some_and(Value::is_string)
    {
        c.insert("text".to_string(), Value::String(text));
        return;
    }
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("text".to_string(), Value::String(text));
    }
}

fn truncate_chars_with_suffix(s: &str, max_chars: usize, suffix: &str) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max_chars).collect();
    out.push_str(suffix);
    out
}

fn is_terminal_tool_update_status(payload: &Value) -> Option<&'static str> {
    match payload
        .get("status")
        .and_then(Value::as_str)
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("failed") => Some("failed"),
        Some("error") => Some("error"),
        Some("completed") => Some("completed"),
        Some("cancelled") => Some("cancelled"),
        _ => None,
    }
}

fn slim_tool_raw_input(raw_input: &Value) -> Option<Value> {
    const KEEP_KEYS: &[&str] = &[
        "path",
        "file_path",
        "Path",
        "command",
        "CommandLine",
        "cmd",
        "query",
        "toolSummary",
        "Action",
        "Target",
        "repo_id",
        "scope",
    ];
    let obj = raw_input.as_object()?;
    let mut out = serde_json::Map::new();
    for key in KEEP_KEYS {
        if let Some(val) = obj.get(*key) {
            let slim_val = match val {
                Value::String(s) => Value::String(truncate_chars_with_suffix(s, 240, "…")),
                Value::Number(_) | Value::Bool(_) | Value::Null => val.clone(),
                _ => continue,
            };
            out.insert((*key).to_string(), slim_val);
        }
    }
    (!out.is_empty()).then_some(Value::Object(out))
}

fn compact_tool_content_value(val: &mut Value, max_chars: usize) {
    const COMPACT_SUFFIX: &str = "…[compacted]";
    match val {
        Value::String(s) => {
            if s.chars().count() > max_chars {
                *s = truncate_chars_with_suffix(s, max_chars, COMPACT_SUFFIX);
            }
        }
        Value::Array(items) => {
            let mut remaining = max_chars;
            let mut keep = Vec::new();
            for mut item in items.drain(..) {
                if remaining == 0 {
                    break;
                }
                if let Some(text) = item.get("text").and_then(Value::as_str).map(str::to_string) {
                    let count = text.chars().count();
                    if count > remaining {
                        if let Some(obj) = item.as_object_mut() {
                            obj.insert(
                                "text".to_string(),
                                Value::String(truncate_chars_with_suffix(
                                    &text,
                                    remaining,
                                    COMPACT_SUFFIX,
                                )),
                            );
                        }
                        remaining = 0;
                    } else {
                        remaining -= count;
                    }
                    keep.push(item);
                } else if let Some(inner_text) = item
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
                {
                    let count = inner_text.chars().count();
                    if count > remaining {
                        if let Some(inner) = item.get_mut("content").and_then(Value::as_object_mut)
                        {
                            inner.insert(
                                "text".to_string(),
                                Value::String(truncate_chars_with_suffix(
                                    &inner_text,
                                    remaining,
                                    COMPACT_SUFFIX,
                                )),
                            );
                        }
                        remaining = 0;
                    } else {
                        remaining -= count;
                    }
                    keep.push(item);
                } else if let Some(raw_str) = item.as_str().map(str::to_string) {
                    let count = raw_str.chars().count();
                    if count > remaining {
                        keep.push(Value::String(truncate_chars_with_suffix(
                            &raw_str,
                            remaining,
                            COMPACT_SUFFIX,
                        )));
                        remaining = 0;
                    } else {
                        remaining -= count;
                        keep.push(Value::String(raw_str));
                    }
                } else if let Some(item_obj) = item.as_object()
                    && (item_obj.get("type").and_then(Value::as_str) == Some("diff")
                        || item_obj.contains_key("oldText")
                        || item_obj.contains_key("newText"))
                {
                    let old_s = item_obj
                        .get("oldText")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let new_s = item_obj
                        .get("newText")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let old_len = old_s.chars().count();
                    let new_len = new_s.chars().count();
                    let mut slim = serde_json::Map::new();
                    slim.insert("type".to_string(), Value::String("diff".to_string()));
                    if let Some(p) = item_obj.get("path") {
                        slim.insert("path".to_string(), p.clone());
                    }
                    slim.insert("oldTextLen".to_string(), Value::from(old_len as u64));
                    slim.insert("newTextLen".to_string(), Value::from(new_len as u64));
                    slim.insert("compacted".to_string(), Value::Bool(true));
                    if max_chars > 512 && remaining > 0 {
                        let per_side = (remaining / 2).max(1);
                        if !old_s.is_empty() {
                            let c_old = truncate_chars_with_suffix(old_s, per_side, COMPACT_SUFFIX);
                            remaining = remaining.saturating_sub(c_old.chars().count());
                            slim.insert("oldText".to_string(), Value::String(c_old));
                        }
                        if !new_s.is_empty() && remaining > 0 {
                            let c_new = truncate_chars_with_suffix(new_s, per_side, COMPACT_SUFFIX);
                            remaining = remaining.saturating_sub(c_new.chars().count());
                            slim.insert("newText".to_string(), Value::String(c_new));
                        }
                    } else {
                        remaining = remaining.saturating_sub(64);
                    }
                    keep.push(Value::Object(slim));
                } else {
                    let s = serde_json::to_string(&item).unwrap_or_default();
                    let count = s.chars().count();
                    if count > remaining {
                        keep.push(Value::String(truncate_chars_with_suffix(
                            &s,
                            remaining,
                            COMPACT_SUFFIX,
                        )));
                        remaining = 0;
                    } else {
                        remaining -= count;
                        keep.push(item);
                    }
                }
            }
            *items = keep;
        }
        Value::Object(map) => {
            if let Some(t) = map.get("text").and_then(Value::as_str).map(str::to_string) {
                if t.chars().count() > max_chars {
                    map.insert(
                        "text".to_string(),
                        Value::String(truncate_chars_with_suffix(&t, max_chars, COMPACT_SUFFIX)),
                    );
                }
            } else {
                let s = serde_json::to_string(map).unwrap_or_default();
                if s.chars().count() > max_chars {
                    *val = Value::String(truncate_chars_with_suffix(&s, max_chars, COMPACT_SUFFIX));
                }
            }
        }
        _ => {}
    }
}

#[derive(Clone)]
struct TrackedHistoryEvent {
    rec: SessionUpdateRecord,
    raw_min_seq: Option<u64>,
    source_tag: String,
    earliest_line_hash: u64,
    earliest_timestamp: String,
}

impl TrackedHistoryEvent {
    #[cfg(test)]
    fn from_record(rec: SessionUpdateRecord) -> Self {
        let raw_min_seq = (rec.seq > 0).then_some(rec.seq);
        let earliest_timestamp = rec.timestamp.clone();
        Self {
            rec,
            raw_min_seq,
            source_tag: "live".to_string(),
            earliest_line_hash: 0,
            earliest_timestamp,
        }
    }

    fn from_parsed_line(rec: SessionUpdateRecord, source_tag: &str, line_hash: u64) -> Self {
        let raw_min_seq = (rec.seq > 0).then_some(rec.seq);
        let earliest_timestamp = rec.timestamp.clone();
        Self {
            rec,
            raw_min_seq,
            source_tag: source_tag.to_string(),
            earliest_line_hash: line_hash,
            earliest_timestamp,
        }
    }

    fn merge_raw_min_seq(&mut self, other: Option<u64>) {
        if let Some(s) = other.filter(|&s| s > 0) {
            self.raw_min_seq = Some(self.raw_min_seq.map_or(s, |m| m.min(s)));
        }
    }

    fn adopt_earlier_anchor(&mut self, source_tag: &str, line_hash: u64, timestamp: &str) {
        if line_hash != 0 {
            self.source_tag = source_tag.to_string();
            self.earliest_line_hash = line_hash;
            if !timestamp.is_empty() {
                self.earliest_timestamp = timestamp.to_string();
            }
        }
    }
}

fn is_empty_json_value(val: &Value) -> bool {
    match val {
        Value::Null => true,
        Value::String(s) => s.trim().is_empty(),
        Value::Array(arr) => arr.is_empty(),
        Value::Object(obj) => obj.is_empty(),
        _ => false,
    }
}

fn has_any_non_empty_content(content: Option<&Value>) -> bool {
    match content {
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::String(s)) => !s.trim().is_empty(),
        Some(Value::Object(obj)) => !obj.is_empty(),
        _ => false,
    }
}

fn has_non_empty_displayable_text_content(content: Option<&Value>) -> bool {
    match content {
        Some(Value::String(s)) => !s.trim().is_empty(),
        Some(Value::Object(obj)) => {
            obj.get("text")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
                || obj
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty())
        }
        Some(Value::Array(items)) => items.iter().any(|item| match item {
            Value::String(s) => !s.trim().is_empty(),
            Value::Object(obj) => {
                obj.get("text")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty())
                    || obj
                        .get("content")
                        .and_then(|c| c.get("text"))
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty())
            }
            _ => false,
        }),
        _ => false,
    }
}

fn compact_tool_events_for_history(
    mut events: Vec<TrackedHistoryEvent>,
) -> Vec<TrackedHistoryEvent> {
    use std::collections::{HashMap, HashSet};

    // Determine latest 2 distinct turn indices (preserving larger budgets for recent turns).
    let mut distinct_turns: Vec<u32> = Vec::new();
    for ev in &events {
        if ev.rec.turn_index > 0 && !distinct_turns.contains(&ev.rec.turn_index) {
            distinct_turns.push(ev.rec.turn_index);
        }
    }
    distinct_turns.sort_unstable();
    let recent_turns: HashSet<u32> = distinct_turns.into_iter().rev().take(2).collect();

    // Locate terminal ToolCallUpdate index for each (turn_index, toolCallId) and capture ToolCall metadata.
    let mut final_tool_ids: HashSet<(u32, String)> = HashSet::new();
    let mut call_meta_by_id: HashMap<(u32, String), serde_json::Map<String, Value>> =
        HashMap::new();
    for ev in &events {
        let Some(tid) = ev.rec.payload.get("toolCallId").and_then(Value::as_str) else {
            continue;
        };
        let key = (ev.rec.turn_index, tid.to_string());
        match ev.rec.kind {
            taskflow_proto::SessionUpdateKind::ToolCallUpdate => {
                if is_terminal_tool_update_status(&ev.rec.payload).is_some() {
                    final_tool_ids.insert(key);
                }
            }
            taskflow_proto::SessionUpdateKind::ToolCall => {
                if let Some(obj) = ev.rec.payload.as_object() {
                    call_meta_by_id.entry(key).or_insert_with(|| obj.clone());
                }
            }
            _ => {}
        }
    }

    type DroppedToolAnchor = (Option<u64>, String, u64, String, usize);
    let mut dropped_anchor_by_id: HashMap<(u32, String), DroppedToolAnchor> = HashMap::new();
    let record_dropped = |map: &mut HashMap<(u32, String), DroppedToolAnchor>,
                          key: (u32, String),
                          input_idx: usize,
                          ev: &TrackedHistoryEvent| {
        if ev.raw_min_seq.is_some() || ev.earliest_line_hash != 0 {
            map.entry(key)
                .and_modify(|entry| {
                    if let Some(s) = ev.raw_min_seq.filter(|&s| s > 0) {
                        entry.0 = Some(entry.0.map_or(s, |m| m.min(s)));
                    }
                    if entry.2 == 0 && ev.earliest_line_hash != 0 {
                        entry.1 = ev.source_tag.clone();
                        entry.2 = ev.earliest_line_hash;
                        entry.3 = ev.earliest_timestamp.clone();
                    }
                    entry.4 = entry.4.min(input_idx);
                })
                .or_insert_with(|| {
                    (
                        ev.raw_min_seq,
                        ev.source_tag.clone(),
                        ev.earliest_line_hash,
                        ev.earliest_timestamp.clone(),
                        input_idx,
                    )
                });
        }
    };

    fn push_tracked(
        out: &mut Vec<TrackedHistoryEvent>,
        max_emitted_seq: &mut u64,
        last_emitted_input_idx: &mut Option<usize>,
        input_idx: usize,
        ev: TrackedHistoryEvent,
    ) {
        *max_emitted_seq = (*max_emitted_seq).max(ev.rec.seq);
        *last_emitted_input_idx = Some(input_idx);
        out.push(ev);
    }

    let mut out = Vec::with_capacity(events.len());
    let mut max_emitted_seq: u64 = 0;
    let mut last_emitted_input_idx: Option<usize> = None;
    for (input_idx, mut ev) in events.drain(..).enumerate() {
        match ev.rec.kind {
            taskflow_proto::SessionUpdateKind::UserPrompt => {
                if let Some(obj) = ev.rec.payload.as_object_mut() {
                    for redundant in [
                        "available_models",
                        "available_thought_levels",
                        "available_providers",
                        "provider_descriptors",
                    ] {
                        obj.remove(redundant);
                    }
                }
                push_tracked(
                    &mut out,
                    &mut max_emitted_seq,
                    &mut last_emitted_input_idx,
                    input_idx,
                    ev,
                );
            }
            taskflow_proto::SessionUpdateKind::ToolCall => {
                if let Some(tid) = ev.rec.payload.get("toolCallId").and_then(Value::as_str) {
                    let key = (ev.rec.turn_index, tid.to_string());
                    if final_tool_ids.contains(&key) {
                        record_dropped(&mut dropped_anchor_by_id, key, input_idx, &ev);
                        continue;
                    }
                }
                if let Some(obj) = ev.rec.payload.as_object_mut()
                    && let Some(raw_in) = obj.get("rawInput")
                {
                    if let Some(slim) = slim_tool_raw_input(raw_in) {
                        obj.insert("rawInput".to_string(), slim);
                    } else {
                        obj.remove("rawInput");
                    }
                }
                push_tracked(
                    &mut out,
                    &mut max_emitted_seq,
                    &mut last_emitted_input_idx,
                    input_idx,
                    ev,
                );
            }
            taskflow_proto::SessionUpdateKind::ToolCallUpdate => {
                let Some(tid) = ev
                    .rec
                    .payload
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                else {
                    push_tracked(
                        &mut out,
                        &mut max_emitted_seq,
                        &mut last_emitted_input_idx,
                        input_idx,
                        ev,
                    );
                    continue;
                };
                let key = (ev.rec.turn_index, tid);
                let term_status = is_terminal_tool_update_status(&ev.rec.payload);
                if term_status.is_none() {
                    let st_lower = ev
                        .rec
                        .payload
                        .get("status")
                        .and_then(Value::as_str)
                        .map(|s| s.to_ascii_lowercase());
                    if matches!(st_lower.as_deref(), Some("in_progress" | "pending"))
                        && final_tool_ids.contains(&key)
                    {
                        record_dropped(&mut dropped_anchor_by_id, key, input_idx, &ev);
                        continue;
                    }
                    push_tracked(
                        &mut out,
                        &mut max_emitted_seq,
                        &mut last_emitted_input_idx,
                        input_idx,
                        ev,
                    );
                    continue;
                }
                if let Some((dropped_min, src_tag, lhash, ts, first_dropped_idx)) =
                    dropped_anchor_by_id.remove(&key)
                {
                    if let Some(dm) = dropped_min
                        && max_emitted_seq < dm
                    {
                        ev.merge_raw_min_seq(Some(dm));
                    }
                    if lhash != 0 && last_emitted_input_idx.is_none_or(|em| em < first_dropped_idx)
                    {
                        ev.adopt_earlier_anchor(&src_tag, lhash, &ts);
                    }
                }
                let is_failed = matches!(term_status, Some("failed" | "error"));
                let is_recent = recent_turns.contains(&ev.rec.turn_index);
                let output_budget = if is_failed {
                    2048usize
                } else if is_recent {
                    1536usize
                } else {
                    320usize
                };

                if let Some(obj) = ev.rec.payload.as_object_mut() {
                    if let Some(call_meta) = call_meta_by_id.get(&key) {
                        for mk in ["title", "name", "toolName", "kind", "locations"] {
                            let missing = obj.get(mk).is_none_or(|v| {
                                v.is_null()
                                    || v.as_str().is_some_and(|s| s.trim().is_empty())
                                    || v.as_array().is_some_and(Vec::is_empty)
                            });
                            if missing && let Some(mv) = call_meta.get(mk) {
                                obj.insert(mk.to_string(), mv.clone());
                            }
                        }
                    }
                    let slimmed_raw_in =
                        obj.get("rawInput")
                            .and_then(slim_tool_raw_input)
                            .or_else(|| {
                                call_meta_by_id
                                    .get(&key)
                                    .and_then(|cm| cm.get("rawInput"))
                                    .and_then(slim_tool_raw_input)
                            });
                    if let Some(slim) = slimmed_raw_in {
                        obj.insert("rawInput".to_string(), slim);
                    } else {
                        obj.remove("rawInput");
                    }
                    if let Some(content) = obj.get_mut("content") {
                        compact_tool_content_value(content, output_budget);
                    }
                    let should_compact_raw_output = if let Some(raw_out) = obj.get("rawOutput") {
                        if has_any_non_empty_content(obj.get("content"))
                            && is_empty_json_value(raw_out)
                        {
                            obj.remove("rawOutput");
                            false
                        } else if has_non_empty_displayable_text_content(obj.get("content")) {
                            match raw_out {
                                Value::String(_) => {
                                    obj.remove("rawOutput");
                                    false
                                }
                                Value::Object(ro)
                                    if ro.get("output").is_some_and(Value::is_string) =>
                                {
                                    let exit_code = ro
                                        .get("exit_code")
                                        .or_else(|| ro.get("exitCode"))
                                        .filter(|v| v.is_i64() || v.is_u64())
                                        .cloned();
                                    let has_other_keys = ro.keys().any(|k| {
                                        !matches!(k.as_str(), "output" | "exit_code" | "exitCode")
                                    });
                                    if let Some(code) = exit_code {
                                        obj.entry("exit_code".to_string()).or_insert(code);
                                    }
                                    if !has_other_keys {
                                        obj.remove("rawOutput");
                                        false
                                    } else {
                                        if let Some(Value::Object(ro_mut)) =
                                            obj.get_mut("rawOutput")
                                        {
                                            ro_mut.remove("output");
                                        }
                                        true
                                    }
                                }
                                _ => true,
                            }
                        } else {
                            true
                        }
                    } else {
                        false
                    };
                    if should_compact_raw_output && let Some(raw_out) = obj.get_mut("rawOutput") {
                        compact_tool_content_value(raw_out, output_budget);
                    }
                    if let Some(title) =
                        obj.get("title").and_then(Value::as_str).map(str::to_string)
                        && title.chars().count() > 240
                    {
                        obj.insert(
                            "title".to_string(),
                            Value::String(truncate_chars_with_suffix(&title, 240, "…")),
                        );
                    }
                }
                push_tracked(
                    &mut out,
                    &mut max_emitted_seq,
                    &mut last_emitted_input_idx,
                    input_idx,
                    ev,
                );
            }
            _ => push_tracked(
                &mut out,
                &mut max_emitted_seq,
                &mut last_emitted_input_idx,
                input_idx,
                ev,
            ),
        }
    }
    out
}

fn drain_prefix_tracking_max_seq(events: &mut Vec<TrackedHistoryEvent>, cut: usize) -> Option<u64> {
    let mut max_dropped: Option<u64> = None;
    for ev in events.drain(..cut) {
        let ev_max = ev.rec.seq.max(ev.raw_min_seq.unwrap_or(0));
        if ev_max > 0 {
            max_dropped = Some(max_dropped.map_or(ev_max, |m| m.max(ev_max)));
        }
    }
    max_dropped
}

fn events_have_seq_inversion(events: &[TrackedHistoryEvent]) -> bool {
    let mut prev = 0u64;
    for ev in events {
        let s = ev.rec.seq;
        if s == 0 {
            continue;
        }
        if prev > 0 && s < prev {
            return true;
        }
        prev = s;
    }
    false
}

fn compute_history_oldest_seq(
    events: &[TrackedHistoryEvent],
    truncated: bool,
    max_dropped_seq: Option<u64>,
    coalesce_chunks: bool,
    earliest_raw_seq: Option<u64>,
) -> Option<u64> {
    let first_min = events.iter().find_map(|e| {
        e.raw_min_seq
            .filter(|&s| s > 0)
            .or((e.rec.seq > 0).then_some(e.rec.seq))
    });
    if events_have_seq_inversion(events) {
        return first_min;
    }
    if truncated {
        match (first_min, max_dropped_seq.filter(|&d| d > 0)) {
            (Some(s), Some(d)) => Some(s.max(d.saturating_add(1))),
            (None, Some(d)) => Some(d.saturating_add(1)),
            (base, None) => base,
        }
    } else if coalesce_chunks {
        earliest_raw_seq.or(first_min)
    } else {
        first_min
    }
}

fn apply_max_turns_window(
    events: &mut Vec<TrackedHistoryEvent>,
    max_turns: usize,
) -> (bool, Option<u64>) {
    let mut seen_turns: std::collections::HashSet<u32> = std::collections::HashSet::new();
    let mut keep_start_idx: Option<usize> = None;
    for (idx, ev) in events.iter().enumerate().rev() {
        if ev.rec.turn_index > 0 && !seen_turns.contains(&ev.rec.turn_index) {
            if seen_turns.len() == max_turns {
                keep_start_idx = Some(idx + 1);
                break;
            }
            seen_turns.insert(ev.rec.turn_index);
        }
    }
    if let Some(cut) = keep_start_idx
        && cut > 0
    {
        return (true, drain_prefix_tracking_max_seq(events, cut));
    }
    (false, None)
}

fn coalesce_session_history_chunks(events: Vec<TrackedHistoryEvent>) -> Vec<TrackedHistoryEvent> {
    let mut out: Vec<TrackedHistoryEvent> = Vec::with_capacity(events.len());
    for ev in events {
        if is_coalescable_session_chunk(ev.rec.kind)
            && let Some(prev) = out.last_mut()
            && prev.rec.kind == ev.rec.kind
            && prev.rec.turn_index == ev.rec.turn_index
            && prev.rec.item_id == ev.rec.item_id
            && let (Some(prev_t), Some(cur_t)) = (
                extract_session_chunk_text(&prev.rec.payload),
                extract_session_chunk_text(&ev.rec.payload),
            )
        {
            let mut merged = String::with_capacity(prev_t.len() + cur_t.len());
            merged.push_str(prev_t);
            merged.push_str(cur_t);
            set_session_chunk_text(&mut prev.rec.payload, merged);
            prev.rec.seq = ev.rec.seq.max(prev.rec.seq);
            prev.merge_raw_min_seq(ev.raw_min_seq);
            if !ev.rec.timestamp.is_empty() {
                prev.rec.timestamp = ev.rec.timestamp;
            }
            continue;
        }
        out.push(ev);
    }
    out
}

#[cfg(test)]
fn parse_session_jsonl_tail_events(
    raw: &[u8],
    limit: usize,
    truncated_hdr: bool,
    max_events: usize,
    coalesce_chunks: bool,
    before_seq: Option<u64>,
) -> (Vec<TrackedHistoryEvent>, Option<u64>, bool) {
    let (ev, min_seq, hit_limit, _found) = parse_session_jsonl_tail_events_with_cursor(
        raw,
        limit,
        truncated_hdr,
        max_events,
        coalesce_chunks,
        before_seq,
        "live",
        SourceCursorMode::None,
    );
    (ev, min_seq, hit_limit)
}

#[allow(clippy::too_many_arguments)]
fn parse_session_jsonl_tail_events_with_cursor(
    raw: &[u8],
    limit: usize,
    truncated_hdr: bool,
    max_events: usize,
    coalesce_chunks: bool,
    before_seq: Option<u64>,
    source_tag: &str,
    cursor_mode: SourceCursorMode<'_>,
) -> (Vec<TrackedHistoryEvent>, Option<u64>, bool, bool) {
    const MAX_COALESCE_SCAN_LINES: usize = 20_000;
    if max_events == 0 {
        return (Vec::new(), None, false, false);
    }
    let mut is_trunc = truncated_hdr;
    let trimmed_raw = if raw.len() > limit {
        is_trunc = true;
        &raw[raw.len() - limit..]
    } else {
        raw
    };
    let slice = if is_trunc {
        match trimmed_raw.iter().position(|&b| b == b'\n') {
            Some(pos) => &trimmed_raw[pos + 1..],
            None => &[][..],
        }
    } else {
        trimmed_raw
    };
    let text = String::from_utf8_lossy(slice);
    let mut parsed: Vec<TrackedHistoryEvent> = Vec::new();
    let mut rev_chunks: Vec<String> = Vec::new();
    let mut scanned = 0usize;
    let mut min_raw_seq: Option<u64> = None;
    let mut hit_limit = false;
    let mut anchor_found = !matches!(cursor_mode, SourceCursorMode::SkipUntilAnchor(_));
    let mut passed_cursor = !matches!(cursor_mode, SourceCursorMode::SkipUntilAnchor(_));
    for line in text.rsplit('\n') {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let line_hash = fnv1a_64(trimmed);
        if !passed_cursor {
            if let SourceCursorMode::SkipUntilAnchor(anchor) = cursor_mode
                && line_hash == anchor.line_hash
            {
                anchor_found = true;
                passed_cursor = true;
            }
            continue;
        }
        if let Ok(mut rec) = serde_json::from_str::<SessionUpdateRecord>(trimmed) {
            match cursor_mode {
                SourceCursorMode::None => {
                    if let Some(limit_seq) = before_seq
                        && rec.seq >= limit_seq
                    {
                        continue;
                    }
                }
                SourceCursorMode::SkipAfterTimestamp(anchor) => {
                    if !anchor.timestamp.is_empty()
                        && !rec.timestamp.is_empty()
                        && (rec.timestamp > anchor.timestamp
                            || (rec.timestamp == anchor.timestamp && rec.seq == anchor.seq))
                    {
                        continue;
                    }
                }
                SourceCursorMode::IncludeAll | SourceCursorMode::SkipUntilAnchor(_) => {}
            }
            scanned += 1;
            if coalesce_chunks && scanned > MAX_COALESCE_SCAN_LINES {
                hit_limit = true;
                break;
            }
            let raw_ts = rec.timestamp.clone();
            taskflow_proto::compact_session_update_payload(rec.kind, &mut rec.payload);
            if coalesce_chunks
                && is_coalescable_session_chunk(rec.kind)
                && let Some(prev) = parsed.last_mut()
                && prev.rec.kind == rec.kind
                && prev.rec.turn_index == rec.turn_index
                && prev.rec.item_id == rec.item_id
                && extract_session_chunk_text(&prev.rec.payload).is_some()
                && let Some(cur_t) = extract_session_chunk_text(&rec.payload)
            {
                if rec.seq > 0 {
                    min_raw_seq = Some(min_raw_seq.map_or(rec.seq, |m| m.min(rec.seq)));
                    prev.merge_raw_min_seq(Some(rec.seq));
                }
                prev.adopt_earlier_anchor(source_tag, line_hash, &raw_ts);
                rev_chunks.push(cur_t.to_string());
                continue;
            }
            if !rev_chunks.is_empty()
                && let Some(prev) = parsed.last_mut()
                && let Some(tail_t) = extract_session_chunk_text(&prev.rec.payload)
            {
                let mut merged = String::new();
                for part in rev_chunks.drain(..).rev() {
                    merged.push_str(&part);
                }
                merged.push_str(tail_t);
                set_session_chunk_text(&mut prev.rec.payload, merged);
            }
            if parsed.len() >= max_events {
                hit_limit = true;
                break;
            }
            if rec.seq > 0 {
                min_raw_seq = Some(min_raw_seq.map_or(rec.seq, |m| m.min(rec.seq)));
            }
            parsed.push(TrackedHistoryEvent::from_parsed_line(
                rec, source_tag, line_hash,
            ));
        }
    }
    if !rev_chunks.is_empty()
        && let Some(prev) = parsed.last_mut()
        && let Some(tail_t) = extract_session_chunk_text(&prev.rec.payload)
    {
        let mut merged = String::new();
        for part in rev_chunks.drain(..).rev() {
            merged.push_str(&part);
        }
        merged.push_str(tail_t);
        set_session_chunk_text(&mut prev.rec.payload, merged);
    }
    parsed.reverse();
    (parsed, min_raw_seq, hit_limit, anchor_found)
}

async fn get_workspace_session_history(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, session_key)): Path<(String, String)>,
    Query(q): Query<SessionHistoryQuery>,
) -> Result<Json<WorkspaceSessionHistoryResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let clean_key = sanitize_session_key(&session_key);
    let meta_rel = format!(".taskflow/sessions/{clean_key}.meta.json");
    let jsonl_rel = format!(".taskflow/sessions/{clean_key}.jsonl");
    let (ws, node, can_live) = resolve_workspace_file_target(&s, &ws_id).await?;

    let mut source = WorkspaceFileSource::ControlGitSnapshot;
    let mut meta_bytes: Option<Vec<u8>> = None;
    let mut jsonl_bytes: Option<Vec<u8>> = None;

    const MAX_HISTORY_EVENTS: usize = 2000;
    const MAX_ARCHIVE_BACKFILL_CHUNKS: usize = 2;
    const HISTORY_TAIL_BYTES: usize = 8 * 1024 * 1024;
    const HISTORY_FALLBACK_TAIL_BYTES: usize = 32 * 1024 * 1024;
    let mut active_tail_truncated = false;
    let mut live_fetched_tail_limit: usize = 0;

    if can_live {
        if let Some(ref n) = node {
            let dl_path = format!("/agent/v1/workspaces/{}/files/download", ws.workspace_id);
            let mut got_live = false;
            // Read meta.json BEFORE .jsonl because the agent appends Turn N's JSONL events
            // (including TurnCompleted) before writing meta.json with turn_count = N.
            if let Ok(resp) = s
                .transport
                .get(
                    &n.node.node_id,
                    &dl_path,
                    &[
                        ("path", meta_rel.as_str()),
                        ("work_dir", ws.work_dir.as_str()),
                    ],
                    None,
                )
                .await
            {
                if resp.status().is_success() {
                    if let Ok(b) = resp.bytes().await {
                        meta_bytes = Some(b.to_vec());
                        got_live = true;
                    }
                }
            }
            for tail_limit in [HISTORY_TAIL_BYTES, HISTORY_FALLBACK_TAIL_BYTES] {
                let tail_limit_str = tail_limit.to_string();
                if let Ok(resp) = s
                    .transport
                    .get(
                        &n.node.node_id,
                        &dl_path,
                        &[
                            ("path", jsonl_rel.as_str()),
                            ("work_dir", ws.work_dir.as_str()),
                            ("tail_bytes", tail_limit_str.as_str()),
                        ],
                        None,
                    )
                    .await
                {
                    if resp.status().is_success() {
                        let has_trunc_hdr =
                            resp.headers().contains_key("x-taskflow-tail-truncated");
                        if let Ok(b) = resp.bytes().await {
                            live_fetched_tail_limit = tail_limit;
                            active_tail_truncated = has_trunc_hdr || b.len() > tail_limit;
                            let bytes_vec = b.to_vec();
                            let found_complete_line =
                                !active_tail_truncated || bytes_vec.contains(&b'\n');
                            jsonl_bytes = Some(bytes_vec);
                            got_live = true;
                            if found_complete_line {
                                break;
                            }
                        }
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }
            if got_live {
                source = WorkspaceFileSource::AgentLive;
            }
        }
    }

    if source != WorkspaceFileSource::AgentLive {
        if let Some(ref sha) = ws.head_commit_sha {
            if let Ok(gl) = s.git_handle.acquire() {
                if jsonl_bytes.is_none() {
                    jsonl_bytes = gl
                        .read_file_at_commit(&ws.workspace_id, sha, &jsonl_rel)
                        .await
                        .ok()
                        .flatten();
                }
                if meta_bytes.is_none() {
                    meta_bytes = gl
                        .read_file_at_commit(&ws.workspace_id, sha, &meta_rel)
                        .await
                        .ok()
                        .flatten();
                }
            }
        }
    }

    let coalesce_chunks = q.coalesce_chunks;
    let compact_tools = q.compact_tools;
    let load_event_cap = if compact_tools {
        MAX_HISTORY_EVENTS * 2
    } else {
        MAX_HISTORY_EVENTS
    };
    let cursor_anchor = parse_history_cursor(q.before_cursor.as_deref())?;
    let before_seq = if cursor_anchor.is_some() {
        None
    } else {
        q.before_seq
    };
    let skip_live_for_cursor = cursor_anchor
        .as_ref()
        .is_some_and(|c| c.source_tag != "live");
    let active_byte_truncated = active_tail_truncated;
    let cursor_for_live = cursor_anchor.clone();
    let (
        meta,
        mut events,
        mut active_tail_truncated,
        mut earliest_raw_seq,
        mut cursor_matched_live,
    ) = tokio::task::spawn_blocking(move || {
        let meta = meta_bytes.and_then(|b| serde_json::from_slice::<Value>(&b).ok());
        if skip_live_for_cursor {
            return (meta, Vec::new(), false, None, false);
        }
        let mut events = Vec::new();
        let mut out_truncated = false;
        let mut min_seq = None;
        let mut matched_live = cursor_for_live.is_none();
        let mode = match cursor_for_live.as_ref() {
            Some(a) => SourceCursorMode::SkipUntilAnchor(a),
            None => SourceCursorMode::None,
        };
        if let Some(raw) = jsonl_bytes {
            if source == WorkspaceFileSource::AgentLive {
                let tail_cap = live_fetched_tail_limit.max(HISTORY_TAIL_BYTES);
                let (mut ev, mut ms, mut hit_limit, found) =
                    parse_session_jsonl_tail_events_with_cursor(
                        &raw,
                        tail_cap,
                        active_tail_truncated,
                        load_event_cap,
                        coalesce_chunks,
                        before_seq,
                        "live",
                        mode,
                    );
                matched_live = found;
                if !found && let Some(ref a) = cursor_for_live {
                    let (ev_ts, ms_ts, hit_ts, _) = parse_session_jsonl_tail_events_with_cursor(
                        &raw,
                        tail_cap,
                        active_tail_truncated,
                        load_event_cap,
                        coalesce_chunks,
                        None,
                        "live",
                        SourceCursorMode::SkipAfterTimestamp(a),
                    );
                    ev = ev_ts;
                    ms = ms_ts;
                    hit_limit = hit_ts;
                }
                events = ev;
                min_seq = ms;
                out_truncated = active_tail_truncated || hit_limit;
            } else if raw.len() > HISTORY_TAIL_BYTES {
                let (ev, ms, hit_limit, found) = parse_session_jsonl_tail_events_with_cursor(
                    &raw,
                    HISTORY_TAIL_BYTES,
                    true,
                    load_event_cap,
                    coalesce_chunks,
                    before_seq,
                    "live",
                    mode,
                );
                if ev.len() < load_event_cap || !found {
                    let (mut ev2, mut ms2, mut hit_limit2, found2) =
                        parse_session_jsonl_tail_events_with_cursor(
                            &raw,
                            raw.len(),
                            false,
                            load_event_cap,
                            coalesce_chunks,
                            before_seq,
                            "live",
                            mode,
                        );
                    matched_live = found2;
                    if !found2 && let Some(ref a) = cursor_for_live {
                        let (ev_ts, ms_ts, hit_ts, _) = parse_session_jsonl_tail_events_with_cursor(
                            &raw,
                            raw.len(),
                            false,
                            load_event_cap,
                            coalesce_chunks,
                            None,
                            "live",
                            SourceCursorMode::SkipAfterTimestamp(a),
                        );
                        ev2 = ev_ts;
                        ms2 = ms_ts;
                        hit_limit2 = hit_ts;
                    }
                    events = ev2;
                    min_seq = ms2;
                    out_truncated = hit_limit2;
                } else {
                    matched_live = found;
                    events = ev;
                    min_seq = ms;
                    out_truncated = true || hit_limit;
                }
            } else {
                let (mut ev, mut ms, mut hit_limit, found) =
                    parse_session_jsonl_tail_events_with_cursor(
                        &raw,
                        raw.len(),
                        false,
                        load_event_cap,
                        coalesce_chunks,
                        before_seq,
                        "live",
                        mode,
                    );
                matched_live = found;
                if !found && let Some(ref a) = cursor_for_live {
                    let (ev_ts, ms_ts, hit_ts, _) = parse_session_jsonl_tail_events_with_cursor(
                        &raw,
                        raw.len(),
                        false,
                        load_event_cap,
                        coalesce_chunks,
                        None,
                        "live",
                        SourceCursorMode::SkipAfterTimestamp(a),
                    );
                    ev = ev_ts;
                    ms = ms_ts;
                    hit_limit = hit_ts;
                }
                events = ev;
                min_seq = ms;
                out_truncated = hit_limit;
            }
        }
        (meta, events, out_truncated, min_seq, matched_live)
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("parse session history task error: {e}")))?;

    if !skip_live_for_cursor
        && source == WorkspaceFileSource::AgentLive
        && active_byte_truncated
        && (events.len() < load_event_cap || !cursor_matched_live)
        && live_fetched_tail_limit < HISTORY_FALLBACK_TAIL_BYTES
        && let Some(ref n) = node
    {
        let dl_path = format!("/agent/v1/workspaces/{}/files/download", ws.workspace_id);
        let fallback_str = HISTORY_FALLBACK_TAIL_BYTES.to_string();
        if let Ok(resp) = s
            .transport
            .get(
                &n.node.node_id,
                &dl_path,
                &[
                    ("path", jsonl_rel.as_str()),
                    ("work_dir", ws.work_dir.as_str()),
                    ("tail_bytes", fallback_str.as_str()),
                ],
                None,
            )
            .await
            && resp.status().is_success()
        {
            let has_trunc_hdr = resp.headers().contains_key("x-taskflow-tail-truncated");
            if let Ok(b) = resp.bytes().await {
                let next_trunc = has_trunc_hdr || b.len() > HISTORY_FALLBACK_TAIL_BYTES;
                let raw = b.to_vec();
                let cursor_fb = cursor_anchor.clone();
                let (reparsed, reparsed_min_seq, reparsed_hit_limit, found_fb) =
                    tokio::task::spawn_blocking(move || {
                        let mode = match cursor_fb.as_ref() {
                            Some(a) => SourceCursorMode::SkipUntilAnchor(a),
                            None => SourceCursorMode::None,
                        };
                        let (mut ev, mut ms, mut hit, found) =
                            parse_session_jsonl_tail_events_with_cursor(
                                &raw,
                                HISTORY_FALLBACK_TAIL_BYTES,
                                next_trunc,
                                load_event_cap,
                                coalesce_chunks,
                                before_seq,
                                "live",
                                mode,
                            );
                        if !found && let Some(ref a) = cursor_fb {
                            let (ev_ts, ms_ts, hit_ts, _) =
                                parse_session_jsonl_tail_events_with_cursor(
                                    &raw,
                                    HISTORY_FALLBACK_TAIL_BYTES,
                                    next_trunc,
                                    load_event_cap,
                                    coalesce_chunks,
                                    None,
                                    "live",
                                    SourceCursorMode::SkipAfterTimestamp(a),
                                );
                            ev = ev_ts;
                            ms = ms_ts;
                            hit = hit_ts;
                        }
                        (ev, ms, hit, found)
                    })
                    .await
                    .map_err(|e| {
                        TaskFlowError::Internal(format!("reparse session history task error: {e}"))
                    })?;
                events = reparsed;
                earliest_raw_seq = reparsed_min_seq;
                active_tail_truncated = next_trunc || reparsed_hit_limit;
                cursor_matched_live = found_fb;
            }
        }
    }
    let _ = cursor_matched_live;

    let mut archive_has_more = false;
    if !active_tail_truncated && events.len() < load_event_cap {
        let mut archive_blobs: Vec<(String, Vec<u8>, bool)> = Vec::new();
        let target_arch_seq = cursor_anchor
            .as_ref()
            .filter(|c| c.source_tag != "live")
            .and_then(|c| taskflow_proto::parse_session_archive_filename(&c.source_tag))
            .map(|(_, s)| s);
        if source == WorkspaceFileSource::AgentLive {
            if let Some(ref n) = node {
                let tree_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
                let query = [
                    ("scope", "workspace"),
                    ("dir", ".taskflow/sessions"),
                    ("recursive", "false"),
                    ("include_hidden", "true"),
                    ("hide_ignored", "false"),
                    ("work_dir", ws.work_dir.as_str()),
                    ("limit", "200"),
                    ("offset", "0"),
                ];
                if let Ok(resp) = s
                    .transport
                    .get(
                        &n.node.node_id,
                        &tree_path,
                        &query,
                        Some(Duration::from_secs(3)),
                    )
                    .await
                    && resp.status().is_success()
                    && let Ok(tree) = resp.json::<WorkspaceFileTreeResponse>().await
                {
                    let mut arch_entries: Vec<(u32, String)> = tree
                        .entries
                        .into_iter()
                        .filter(|e| !e.is_dir)
                        .filter_map(|e| {
                            let seq = taskflow_proto::parse_session_archive_filename(&e.name)
                                .filter(|(base, _)| *base == clean_key)
                                .map(|(_, seq)| seq)?;
                            if let Some(tseq) = target_arch_seq
                                && seq > tseq
                            {
                                return None;
                            }
                            Some((seq, e.name))
                        })
                        .collect();
                    arch_entries.sort_by_key(|a| std::cmp::Reverse(a.0));
                    if arch_entries.len() > MAX_ARCHIVE_BACKFILL_CHUNKS {
                        archive_has_more = true;
                    }
                    let dl_path =
                        format!("/agent/v1/workspaces/{}/files/download", ws.workspace_id);
                    let tail_limit_str = HISTORY_TAIL_BYTES.to_string();
                    for (_, fname) in arch_entries.into_iter().take(MAX_ARCHIVE_BACKFILL_CHUNKS) {
                        let arch_rel = format!(".taskflow/sessions/{fname}");
                        if let Ok(resp) = s
                            .transport
                            .get(
                                &n.node.node_id,
                                &dl_path,
                                &[
                                    ("path", arch_rel.as_str()),
                                    ("work_dir", ws.work_dir.as_str()),
                                    ("tail_bytes", tail_limit_str.as_str()),
                                ],
                                Some(Duration::from_secs(5)),
                            )
                            .await
                            && resp.status().is_success()
                        {
                            let trunc = resp.headers().contains_key("x-taskflow-tail-truncated");
                            if let Ok(b) = resp.bytes().await {
                                archive_blobs.push((fname, b.to_vec(), trunc));
                            }
                        }
                    }
                }
            }
        } else if let Some(ref sha) = ws.head_commit_sha
            && let Ok(gl) = s.git_handle.acquire()
            && let Ok((entries, _, _)) = gl
                .list_dir_entries_at_commit(
                    &ws.workspace_id,
                    sha,
                    ".taskflow/sessions",
                    true,
                    200,
                    0,
                )
                .await
        {
            let mut arch_entries: Vec<(u32, String)> = entries
                .into_iter()
                .filter(|e| !e.is_dir)
                .filter_map(|e| {
                    let seq = taskflow_proto::parse_session_archive_filename(&e.name)
                        .filter(|(base, _)| *base == clean_key)
                        .map(|(_, seq)| seq)?;
                    if let Some(tseq) = target_arch_seq
                        && seq > tseq
                    {
                        return None;
                    }
                    Some((seq, e.name))
                })
                .collect();
            arch_entries.sort_by_key(|a| std::cmp::Reverse(a.0));
            if arch_entries.len() > MAX_ARCHIVE_BACKFILL_CHUNKS {
                archive_has_more = true;
            }
            for (_, fname) in arch_entries.into_iter().take(MAX_ARCHIVE_BACKFILL_CHUNKS) {
                let arch_rel = format!(".taskflow/sessions/{fname}");
                if let Ok(Some(bytes)) = gl
                    .read_file_at_commit(&ws.workspace_id, sha, &arch_rel)
                    .await
                {
                    archive_blobs.push((fname, bytes, false));
                }
            }
        }

        if !archive_blobs.is_empty() {
            let active_min_raw_seq = earliest_raw_seq;
            let cursor_arch = cursor_anchor.clone();
            let active_has_inversion = events_have_seq_inversion(&events);
            let (merged_events, merged_min_seq, merge_has_more) =
                tokio::task::spawn_blocking(move || {
                    let mut need = load_event_cap.saturating_sub(events.len());
                    let mut chunks_oldest_first: Vec<Vec<TrackedHistoryEvent>> = Vec::new();
                    let mut out_min_seq = active_min_raw_seq;
                    let mut more = false;
                    for (fname, raw, trunc) in archive_blobs {
                        if need == 0 {
                            more = true;
                            break;
                        }
                        let chunk_truncated = trunc || raw.len() > HISTORY_TAIL_BYTES;
                        let chunk_mode = match cursor_arch.as_ref() {
                            Some(a) if a.source_tag == fname => {
                                SourceCursorMode::SkipUntilAnchor(a)
                            }
                            Some(a) if a.source_tag != "live" => SourceCursorMode::IncludeAll,
                            Some(a) => SourceCursorMode::SkipAfterTimestamp(a),
                            None => SourceCursorMode::None,
                        };
                        let chunk_before_seq = if matches!(chunk_mode, SourceCursorMode::None) {
                            match (
                                before_seq,
                                out_min_seq
                                    .filter(|&s| s > 0 && coalesce_chunks && !active_has_inversion),
                            ) {
                                (Some(a), Some(b)) => Some(a.min(b)),
                                (Some(a), None) => Some(a),
                                (None, Some(b)) => Some(b),
                                (None, None) => None,
                            }
                        } else {
                            None
                        };
                        let (mut parsed, mut chunk_min, mut chunk_hit_limit, found_arch) =
                            parse_session_jsonl_tail_events_with_cursor(
                                &raw,
                                HISTORY_TAIL_BYTES,
                                trunc,
                                need,
                                coalesce_chunks,
                                chunk_before_seq,
                                &fname,
                                chunk_mode,
                            );
                        if !found_arch
                            && matches!(chunk_mode, SourceCursorMode::SkipUntilAnchor(_))
                            && let Some(ref a) = cursor_arch
                        {
                            let (p_ts, m_ts, h_ts, _) = parse_session_jsonl_tail_events_with_cursor(
                                &raw,
                                HISTORY_TAIL_BYTES,
                                trunc,
                                need,
                                coalesce_chunks,
                                None,
                                &fname,
                                SourceCursorMode::SkipAfterTimestamp(a),
                            );
                            parsed = p_ts;
                            chunk_min = m_ts;
                            chunk_hit_limit = h_ts;
                        }
                        if coalesce_chunks
                            && cursor_arch.is_none()
                            && !active_has_inversion
                            && let Some(act_min) = active_min_raw_seq
                            && act_min > 0
                        {
                            parsed.retain(|ev| ev.rec.seq == 0 || ev.rec.seq < act_min);
                        }
                        if !parsed.is_empty() {
                            if let Some(cm) = chunk_min
                                .filter(|&s| s > 0)
                                .into_iter()
                                .chain(parsed.iter().filter_map(|e| {
                                    e.raw_min_seq
                                        .filter(|&s| s > 0)
                                        .or((e.rec.seq > 0).then_some(e.rec.seq))
                                }))
                                .min()
                            {
                                out_min_seq = Some(out_min_seq.map_or(cm, |m| m.min(cm)));
                            }
                            need = need.saturating_sub(parsed.len());
                            chunks_oldest_first.push(parsed);
                        }
                        if chunk_truncated || chunk_hit_limit {
                            more = true;
                            break;
                        }
                    }
                    chunks_oldest_first.reverse();
                    let mut merged = Vec::with_capacity(load_event_cap.min(
                        chunks_oldest_first.iter().map(Vec::len).sum::<usize>() + events.len(),
                    ));
                    let mut seen_seq_keys = std::collections::HashSet::new();
                    for ev in chunks_oldest_first.into_iter().flatten().chain(events) {
                        if ev.rec.seq > 0 {
                            let dedup_key = (
                                ev.rec.seq,
                                ev.rec.turn_index,
                                ev.rec.item_id.clone(),
                                ev.rec.timestamp.clone(),
                                format!("{:?}", ev.rec.kind),
                            );
                            if !seen_seq_keys.insert(dedup_key) {
                                continue;
                            }
                        }
                        merged.push(ev);
                    }
                    let final_events = if coalesce_chunks {
                        coalesce_session_history_chunks(merged)
                    } else {
                        merged
                    };
                    (final_events, out_min_seq, more)
                })
                .await
                .map_err(|e| {
                    TaskFlowError::Internal(format!("merge archived session history error: {e}"))
                })?;
            events = merged_events;
            earliest_raw_seq = merged_min_seq;
            archive_has_more |= merge_has_more;
        }
    }

    // Also guard the boundary-coalescing bug when no archive chunks were merged or `compact_tools` / `max_turns` apply (Wave 3 hooks ready).
    let mut has_more = active_tail_truncated || archive_has_more;
    if q.compact_tools {
        events = compact_tool_events_for_history(events);
    }
    let mut trimmed_after_compact = false;
    let mut max_dropped_seq: Option<u64> = None;
    if events.len() > MAX_HISTORY_EVENTS {
        let drop_cnt = events.len() - MAX_HISTORY_EVENTS;
        if let Some(dm) = drain_prefix_tracking_max_seq(&mut events, drop_cnt) {
            max_dropped_seq = Some(max_dropped_seq.map_or(dm, |m| m.max(dm)));
        }
        has_more = true;
        trimmed_after_compact = true;
    }
    let mut truncated_by_max_turns = false;
    if let Some(raw_max_turns) = q.max_turns {
        let max_turns = raw_max_turns.clamp(1, 100);
        let (did_trunc, dropped_max) = apply_max_turns_window(&mut events, max_turns);
        if did_trunc {
            if let Some(dm) = dropped_max {
                max_dropped_seq = Some(max_dropped_seq.map_or(dm, |m| m.max(dm)));
            }
            has_more = true;
            truncated_by_max_turns = true;
        }
    }
    let oldest_seq = compute_history_oldest_seq(
        &events,
        truncated_by_max_turns || trimmed_after_compact,
        max_dropped_seq,
        coalesce_chunks,
        earliest_raw_seq,
    );
    let oldest_cursor = events
        .first()
        .filter(|e| e.earliest_line_hash != 0)
        .map(encode_history_cursor);
    let events: Vec<SessionUpdateRecord> = events.into_iter().map(|e| e.rec).collect();

    Ok(Json(WorkspaceSessionHistoryResponse {
        workspace_id: ws_id,
        session_key: clean_key,
        source,
        meta,
        events,
        has_more,
        oldest_seq,
        oldest_cursor,
    }))
}

async fn list_work_tasks(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<Vec<WorkTask>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_work_tasks(&ws_id).await?))
}

async fn create_work_task(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<CreateWorkTaskRequest>,
) -> Result<(StatusCode, Json<WorkTask>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok((
        StatusCode::CREATED,
        Json(lease.create_work_task(&ws_id, req).await?),
    ))
}

async fn patch_work_task(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    Json(req): Json<PatchWorkTaskRequest>,
) -> Result<Json<WorkTask>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.patch_work_task(&task_id, req).await?))
}

async fn delete_work_task(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.delete_work_task(&task_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_task_items(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((_ws_id, task_id)): Path<(String, String)>,
) -> Result<Json<Vec<TaskItem>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_task_items(&task_id).await?))
}

pub(crate) fn notify_task_item_created(s: &HttpState, ws: &Workspace) {
    notify_task_item_created_preferring(s, ws, None);
}

pub(crate) fn notify_task_item_created_preferring(
    s: &HttpState,
    ws: &Workspace,
    preferred_item_id: Option<String>,
) {
    let ws_id = ws.workspace_id.clone();
    if ws.status == WorkspaceStatus::Unbound {
        let _ = s.external.publish(
            WORKSPACE_SCHEDULABLE,
            Destination::Broadcast,
            WorkspaceSchedulableEvent {
                workspace_id: ws_id,
            },
            MessageOptions::default(),
            PublishPolicy::DropNewest,
        );
    } else if ws.status == WorkspaceStatus::Idle
        || (preferred_item_id.is_some()
            && matches!(
                ws.status,
                WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
            ))
    {
        if let Err(err) = s.external.command(
            CONTROL_WORKSPACES_DISPATCH_NEXT,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceDispatchNextMsg {
                workspace_id: ws_id.clone(),
                preferred_item_id,
            },
            MessageOptions {
                lane_key: Some(format!("dispatch:{ws_id}")),
                ..Default::default()
            },
        ) {
            tracing::warn!(
                workspace_id = %ws_id,
                error = %err,
                "failed sending CONTROL_WORKSPACES_DISPATCH_NEXT command"
            );
        }
    }
}

async fn create_task_item(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, task_id)): Path<(String, String)>,
    Json(req): Json<CreateTaskItemRequest>,
) -> Result<(StatusCode, Json<TaskItem>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let (item, ws) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let item = lease.create_task_item(&ws_id, &task_id, req).await?;
        let ws = lease.get_workspace(&ws_id).await.ok();
        (item, ws)
    };
    if let Some(ws) = ws {
        notify_task_item_created(&s, &ws);
    }
    Ok((StatusCode::CREATED, Json(item)))
}

async fn get_task_item(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(item_id): Path<String>,
) -> Result<Json<TaskItem>, AppHttpError> {
    if check_admin_auth(&s, &headers).is_err() && check_cluster_auth(&s, &headers).is_err() {
        return Err(TaskFlowError::Unauthorized("missing admin or cluster token".into()).into());
    }
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_task_item(&item_id).await?))
}

async fn patch_task_item(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(item_id): Path<String>,
    Json(req): Json<PatchTaskItemRequest>,
) -> Result<Json<TaskItem>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.patch_task_item(&item_id, req).await?))
}

async fn delete_task_item(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(item_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.delete_task_item(&item_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn post_item_action(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(item_id): Path<String>,
    Json(req): Json<TaskItemActionRequest>,
) -> Result<Json<TaskItem>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lane_ws_id = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_task_item(&item_id).await?.workspace_id
    };
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_ITEMS_ACTION,
        Destination::Component(ComponentRef::module("state-ledger")),
        TaskItemActionMsg { item_id, req },
        MessageOptions {
            lane_key: Some(format!("action:{lane_ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(20))
        .await
        .map_err(map_hub_err)?;
    let item: TaskItem = decode_reply(reply)?;
    Ok(Json(item))
}

async fn list_migrations(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<Vec<MigrationOrder>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_migrations(200).await?))
}

async fn get_migration(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
) -> Result<Json<MigrationOrder>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_migration(&order_id).await?))
}

// -----------------------------------------------------------------------------
// Internal Agent -> Control Callbacks
// -----------------------------------------------------------------------------

async fn post_heartbeat(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(req): Json<NodeHeartbeatRequest>,
) -> Result<Json<NodeHeartbeatResponse>, AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_NODES_HEARTBEAT,
        Destination::Component(ComponentRef::module("node-registry")),
        NodeHeartbeatMsg {
            node_id: node_id.clone(),
            req,
        },
        MessageOptions {
            lane_key: Some(node_id),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(20))
        .await
        .map_err(map_hub_err)?;
    let resp: NodeHeartbeatResponse = decode_reply(reply)?;
    Ok(Json(resp))
}

async fn post_commit_state(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<CommitWorkspaceStateRequest>,
) -> Result<(StatusCode, Json<AuthoritativeWorkspaceState>), AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    let export_snaps = req.data_repo_export_snapshots.clone();
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_STATE_COMMIT,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceStateCommitMsg {
            workspace_id: ws_id.clone(),
            req,
        },
        MessageOptions {
            lane_key: Some(ws_id.clone()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_hub_err)?;
    let state: AuthoritativeWorkspaceState = match decode_reply(reply) {
        Ok(st) => st,
        Err(err) => {
            if matches!(err, TaskFlowError::Conflict(_)) {
                s.self_inspection
                    .counters
                    .record_state_commit_409(&ws_id)
                    .await;
            }
            return Err(err.into());
        }
    };
    if !export_snaps.is_empty() {
        let repo_h = s.repo_handle.clone();
        let git_h = s.git_handle.clone();
        let transport = s.transport.clone();
        let up_ws = ws_id.clone();
        tokio::spawn(async move {
            if let Ok(lease) = repo_h.acquire() {
                crate::shared_context_sync::ingest_workspace_data_repo_export_snapshots(
                    &lease,
                    Some(&git_h),
                    &transport,
                    &up_ws,
                    export_snaps,
                )
                .await;
            }
        });
    }
    Ok((StatusCode::CREATED, Json(state)))
}

async fn post_report_workspace_status(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<ReportWorkspaceStatusRequest>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_WORKSPACES_REPORT,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceReportMsg {
            workspace_id: ws_id.clone(),
            req,
        },
        MessageOptions {
            lane_key: Some(ws_id),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_hub_err)?;
    let ws: Workspace = decode_reply(reply)?;
    Ok(Json(ws))
}

#[derive(Debug, Deserialize, Default)]
struct RecoveryContextQuery {
    node_id: Option<String>,
}

async fn get_recovery_context(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<RecoveryContextQuery>,
) -> Result<Json<WorkspaceRecoveryContextResponse>, AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    let (ws, target_node_id) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(&ws_id).await?;
        let target_node = q
            .node_id
            .as_deref()
            .or(ws.assigned_node_id.as_deref())
            .unwrap_or("")
            .to_string();
        (ws, target_node)
    };

    let is_assigned_requester = match (q.node_id.as_deref(), ws.assigned_node_id.as_deref()) {
        (Some(req_node), Some(assigned)) => req_node == assigned,
        _ => false,
    };
    let effective_adv = if !target_node_id.is_empty() {
        s.transport
            .resolve_control_base_for_node(s.control_advertise_url.as_deref(), &target_node_id)
            .await
    } else {
        s.control_advertise_url.clone()
    }
    .or_else(|| {
        extract_host_hint_from_headers(&headers).and_then(|h| normalize_tunnel_control_base_url(&h))
    });
    let (git_repo_url, git_base_ref, scoped_git_token) = match &ws.git_source {
        GitRepoSource::BuiltinManaged { base_ref } => {
            if let Ok(gl) = s.git_handle.acquire() {
                let _ = gl.ensure_repo(&ws.workspace_id).await;
                let url = gl.resolve_git_repo_url(&ws.workspace_id, effective_adv.as_deref());
                let tok = if is_assigned_requester {
                    let token_node = q
                        .node_id
                        .as_deref()
                        .or(ws.assigned_node_id.as_deref())
                        .unwrap_or("recovery");
                    Some(
                        gl.issue_scoped_token(&ws.workspace_id, token_node, ws.current_epoch, None)
                            .await,
                    )
                } else {
                    None
                };
                (url, base_ref.clone(), tok)
            } else {
                (String::new(), base_ref.clone(), None)
            }
        }
        GitRepoSource::External {
            repo_url, base_ref, ..
        } => {
            let tok = if is_assigned_requester {
                if let Ok(lease) = s.repo_handle.acquire() {
                    crate::resource_sync::resolve_external_git_token(&lease, &ws.git_source, None)
                        .await
                } else {
                    None
                }
            } else {
                None
            };
            (repo_url.clone(), base_ref.clone(), tok)
        }
    };

    let workspace_name = Some(ws.name.clone());
    let head_commit_sha = ws.head_commit_sha.clone();
    let context_revision = ws.context_revision;

    let (
        active_task,
        active_item,
        process_data_store,
        resolved_resources,
        resolved_shared_context,
        orchestrator_token,
        effective_gov,
        gov_policy_rev,
    ) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let target_item = if let Some(ref iid) = ws.active_item_id {
            lease.get_task_item(iid).await.ok()
        } else if ws.status == WorkspaceStatus::Idle {
            lease
                .list_workspace_items(&ws.workspace_id)
                .await
                .ok()
                .and_then(|items| {
                    items.into_iter().find(|it| {
                        it.is_multiturn_acp() && it.status == TaskItemStatus::SessionIdle
                    })
                })
        } else {
            None
        };
        let (active_task, active_item) = if let Some(it) = target_item {
            let t = lease.get_work_task(&it.task_id).await.ok();
            (t, Some(it))
        } else {
            (None, None)
        };
        let resolved_pds = if is_assigned_requester {
            crate::resource_sync::resolve_workspace_pds_for_agent(
                &lease,
                ws.process_data_store.as_ref(),
            )
            .await
        } else {
            ws.process_data_store.clone().map(|mut p| {
                let keep_opaque_cred = |v: Option<String>| {
                    v.and_then(|s| {
                        let t = s.trim();
                        t.starts_with("cred:").then(|| t.to_string())
                    })
                };
                p.credential_ref = keep_opaque_cred(p.credential_ref);
                for r in &mut p.repos {
                    r.credential_ref = keep_opaque_cred(r.credential_ref.take());
                }
                p
            })
        };
        let resolved_res = if is_assigned_requester && ws.resource_bundle_digest.is_some() {
            lease
                .build_workspace_resources_payload(&ws.workspace_id)
                .await
                .ok()
        } else {
            None
        };
        let resolved_shared = if is_assigned_requester && ws.shared_context_digest.is_some() {
            let git_opt = s.git_handle.acquire().ok();
            Box::pin(
                crate::shared_context_sync::resolve_workspace_shared_context_for_sync(
                    &lease,
                    git_opt.as_deref(),
                    &ws,
                ),
            )
            .await
            .ok()
        } else {
            None
        };
        let (effective_gov, gov_policy_rev) = if is_assigned_requester {
            let compiled = lease
                .compile_effective_governance_policy(&ws.workspace_id)
                .await?;
            let rev = compiled
                .as_ref()
                .map_or(ws.governance_policy_revision, |p| p.policy_revision);
            (compiled, rev)
        } else {
            (None, ws.governance_policy_revision)
        };
        let orch_tok =
            is_assigned_requester.then(|| lease.derive_orchestrator_token(&ws.workspace_id));
        (
            active_task,
            active_item,
            resolved_pds,
            resolved_res,
            resolved_shared,
            orch_tok,
            effective_gov,
            gov_policy_rev,
        )
    };

    let data_repo_exports = if let Ok(l) = s.repo_handle.acquire() {
        l.get_workspace_context_export_if_enabled(&ws.workspace_id)
            .await
            .ok()
            .flatten()
            .map(|p| p.data_repo_exports)
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    Ok(Json(WorkspaceRecoveryContextResponse {
        workspace_id: ws.workspace_id,
        assigned_node_id: ws.assigned_node_id,
        current_epoch: ws.current_epoch,
        instance_token: ws.instance_token,
        status: ws.status,
        git_repo_url,
        git_base_ref,
        scoped_git_token,
        workspace_name,
        head_commit_sha,
        context_revision,
        active_task,
        active_item,
        process_data_store,
        resolved_resources,
        resolved_shared_context,
        orchestrator_token,
        runtime_seq: ws.runtime_seq,
        common_goal: Some(ws.common_goal),
        retention_policy: Some(ws.retention_policy),
        context_manifest: ws.context_manifest,
        metadata_version: ws.metadata_version,
        governance_policy_revision: gov_policy_rev,
        effective_governance_policy: effective_gov,
        data_repo_exports,
    }))
}

async fn post_submit_proposals(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<SubmitProposalsRequest>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    let handle = crate::messages::request_external_wait::<_, Value>(
        &s.external,
        CONTROL_PROPOSALS_SUBMIT,
        Destination::Component(ComponentRef::module("state-ledger")),
        WorkspaceProposalsMsg {
            workspace_id: ws_id.clone(),
            epoch: req.epoch,
            instance_token: req.instance_token,
            interaction: req.interaction,
        },
        MessageOptions {
            lane_key: Some(ws_id),
            ..Default::default()
        },
    )
    .await
    .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_hub_err)?;
    let ws: Workspace = decode_reply(reply)?;
    Ok(Json(ws))
}

// ============================================================
// v2.2 Shared Resources & Credentials Handlers
// ============================================================

async fn list_credentials(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<CredentialListQuery>,
) -> Result<Json<Vec<CredentialSummary>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_credentials(&q).await?))
}

async fn create_credential(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateCredentialRequest>,
) -> Result<(StatusCode, Json<CredentialSummary>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let created = lease.create_credential(req).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn patch_credential(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(cred_id): Path<String>,
    Json(req): Json<PatchCredentialRequest>,
) -> Result<Json<CredentialSummary>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.patch_credential(&cred_id, req).await?))
}

async fn rotate_credential(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(cred_id): Path<String>,
    Json(req): Json<RotateCredentialRequest>,
) -> Result<Json<RotateCredentialResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (credential, affected_workspace_ids) = lease.rotate_credential(&cred_id, req).await?;
    drop(lease);
    let (dispatched_count, pending_sync_count) =
        crate::resource_sync::propagate_workspace_resource_updates_with_handle(
            &s.repo_handle,
            &s.transport,
            &affected_workspace_ids,
        )
        .await;
    Ok(Json(RotateCredentialResponse {
        credential,
        affected_workspace_ids,
        dispatched_count,
        pending_sync_count,
    }))
}

async fn get_credential_references(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(cred_id): Path<String>,
) -> Result<Json<CredentialReferencesResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_credential_references(&cred_id).await?))
}

async fn delete_credential(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(cred_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.delete_credential(&cred_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_shared_resources(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<SharedResourceListQuery>,
) -> Result<Json<Vec<SharedResource>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_shared_resources(&q).await?))
}

async fn create_shared_resource(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateSharedResourceRequest>,
) -> Result<(StatusCode, Json<SharedResourceMutationResponse>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (resource, affected_workspace_ids) = lease.create_shared_resource(req).await?;
    drop(lease);
    let (dispatched_count, pending_sync_count) =
        crate::resource_sync::propagate_workspace_resource_updates_with_handle(
            &s.repo_handle,
            &s.transport,
            &affected_workspace_ids,
        )
        .await;
    Ok((
        StatusCode::CREATED,
        Json(SharedResourceMutationResponse {
            resource,
            affected_workspace_ids,
            dispatched_count,
            pending_sync_count,
        }),
    ))
}

async fn patch_shared_resource(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(res_id): Path<String>,
    Json(req): Json<PatchSharedResourceRequest>,
) -> Result<Json<SharedResourceMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (resource, affected_workspace_ids) = lease.patch_shared_resource(&res_id, req).await?;
    drop(lease);
    let (dispatched_count, pending_sync_count) =
        crate::resource_sync::propagate_workspace_resource_updates_with_handle(
            &s.repo_handle,
            &s.transport,
            &affected_workspace_ids,
        )
        .await;
    Ok(Json(SharedResourceMutationResponse {
        resource,
        affected_workspace_ids,
        dispatched_count,
        pending_sync_count,
    }))
}

async fn get_shared_resource_references(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(res_id): Path<String>,
) -> Result<Json<SharedResourceReferencesResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_shared_resource_references(&res_id).await?))
}

async fn delete_shared_resource(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(res_id): Path<String>,
) -> Result<Json<DeleteSharedResourceResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let affected_workspace_ids = lease.delete_shared_resource(&res_id).await?;
    drop(lease);
    let (dispatched_count, pending_sync_count) =
        crate::resource_sync::propagate_workspace_resource_updates_with_handle(
            &s.repo_handle,
            &s.transport,
            &affected_workspace_ids,
        )
        .await;
    Ok(Json(DeleteSharedResourceResponse {
        deleted: true,
        resource_id: res_id,
        affected_workspace_ids,
        dispatched_count,
        pending_sync_count,
    }))
}

async fn get_workspace_resources(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<WorkspaceResourcesView>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_workspace_resources_view(&ws_id).await?))
}

async fn preview_workspace_resources(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<PreviewWorkspaceResourcesRequest>,
) -> Result<Json<WorkspaceResourcesView>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(
        lease
            .preview_workspace_resources(&ws_id, req.bindings)
            .await?,
    ))
}

async fn put_workspace_resources(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<PutWorkspaceResourcesRequest>,
) -> Result<Json<WorkspaceResourcesView>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.put_workspace_resources(&ws_id, req.bindings).await?;
    drop(lease);
    let (dispatched_count, _) =
        crate::resource_sync::propagate_workspace_resource_updates_with_handle(
            &s.repo_handle,
            &s.transport,
            std::slice::from_ref(&ws_id),
        )
        .await;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let mut view = lease.get_workspace_resources_view(&ws_id).await?;
    view.dispatched = dispatched_count > 0;
    Ok(Json(view))
}

async fn post_sync_workspace_resources(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<SyncWorkspaceResourcesApiRequest>>,
) -> Result<Json<WorkspaceResourcesView>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let force = body.map(|b| b.0.force).unwrap_or(false);
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    if matches!(
        ws.status,
        WorkspaceStatus::Unbound | WorkspaceStatus::Completed | WorkspaceStatus::Paused
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' in status {:?} cannot sync resources directly",
            ws.workspace_id, ws.status
        ))
        .into());
    }
    if matches!(ws.status, WorkspaceStatus::Active | WorkspaceStatus::Idle)
        && ws.assigned_node_id.is_some()
        && ws.process_data_store.as_ref().is_some_and(|p| p.enabled)
        && ws.active_data_dir.is_none()
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is initializing on node; shared resources will sync automatically once ready",
            ws.workspace_id
        ))
        .into());
    }
    if matches!(
        ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
    ) && !force
    {
        return Err(TaskFlowError::Conflict(
            "workspace is currently ACTIVE or AWAITING_INPUT; wait for next item/idle or confirm force=true"
                .into(),
        )
        .into());
    }
    let Some(ref node_id) = ws.assigned_node_id else {
        return Err(
            TaskFlowError::Conflict("workspace is not hosted on an assigned node".into()).into(),
        );
    };
    if ws.status == WorkspaceStatus::Migrating {
        return Err(TaskFlowError::Conflict(
            "workspace is migrating; wait for migration completion".into(),
        )
        .into());
    }
    let node_view = lease.get_node(node_id).await?;
    if node_view.node.admin_status == NodeAdminStatus::Offline
        || node_view.node.health_status == NodeHealthStatus::Unreachable
        || taskflow_proto::is_sim_endpoint(&node_view.node.endpoint)
        || !s.transport.is_tunnel_connected(node_id).await
    {
        return Err(TaskFlowError::Conflict(format!(
            "hosted node '{node_id}' is offline or unreachable"
        ))
        .into());
    }
    crate::resource_sync::sync_workspace_resources_to_node(
        &lease,
        &s.transport,
        &ws,
        node_id,
        &node_view.node.endpoint,
    )
    .await?;
    let mut view = lease.get_workspace_resources_view(&ws_id).await?;
    view.dispatched = true;
    Ok(Json(view))
}

#[derive(Debug, Deserialize)]
struct GovernanceProfileListQuery {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    q: Option<String>,
}

async fn list_governance_profiles(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<GovernanceProfileListQuery>,
) -> Result<Json<Vec<GovernanceProfile>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let profiles = lease
        .list_governance_profiles(query.category.as_deref(), query.enabled, query.q.as_deref())
        .await?;
    Ok(Json(profiles))
}

async fn create_governance_profile(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateGovernanceProfileRequest>,
) -> Result<(StatusCode, Json<GovernanceProfile>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let profile = lease.create_governance_profile(req).await?;
    Ok((StatusCode::CREATED, Json(profile)))
}

async fn get_governance_profile_detail(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(profile_id): Path<String>,
) -> Result<Json<GovernanceProfileDetailResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let detail = lease
        .get_governance_profile_detail(&profile_id)
        .await?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!("governance profile '{profile_id}' not found"))
        })?;
    Ok(Json(detail))
}

async fn update_governance_profile(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(profile_id): Path<String>,
    Json(raw_body): Json<serde_json::Value>,
) -> Result<Json<GovernanceProfileMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let explicit_null_auto_attach = raw_body
        .get("auto_attach_rules")
        .is_some_and(serde_json::Value::is_null);
    let mut req: UpdateGovernanceProfileRequest =
        serde_json::from_value(raw_body).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid governance profile update: {e}"))
        })?;
    if explicit_null_auto_attach && req.auto_attach_rules.is_none() {
        req.clear_auto_attach_rules = true;
    }
    let auto_sync = req.auto_sync;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (profile, follow_ws_ids, pinned_workspace_count) =
        lease.update_governance_profile(&profile_id, req).await?;
    if auto_sync && !follow_ws_ids.is_empty() {
        let _ = crate::resource_sync::propagate_workspace_resource_updates(
            &lease,
            &s.transport,
            &follow_ws_ids,
        )
        .await;
    }
    let synced_workspaces = if auto_sync && !follow_ws_ids.is_empty() {
        crate::resource_sync::broadcast_governance_policy_updates(
            &lease,
            &s.transport,
            &follow_ws_ids,
        )
        .await
    } else {
        follow_ws_ids
            .into_iter()
            .map(
                |workspace_id| taskflow_proto::GovernanceSyncWorkspaceResult {
                    workspace_id,
                    status: "PENDING_OFFLINE".to_string(),
                    detail: Some("auto_sync disabled".to_string()),
                },
            )
            .collect()
    };
    Ok(Json(GovernanceProfileMutationResponse {
        profile,
        synced_workspaces,
        pinned_workspace_count,
    }))
}

async fn toggle_governance_profile(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(profile_id): Path<String>,
    Json(req): Json<ToggleGovernanceProfileRequest>,
) -> Result<Json<GovernanceProfileMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let auto_sync = req.auto_sync;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (profile, affected_ws_ids, pinned_workspace_count) =
        lease.toggle_governance_profile(&profile_id, req).await?;
    if auto_sync && !affected_ws_ids.is_empty() {
        let _ = crate::resource_sync::propagate_workspace_resource_updates(
            &lease,
            &s.transport,
            &affected_ws_ids,
        )
        .await;
    }
    let synced_workspaces = if auto_sync && !affected_ws_ids.is_empty() {
        crate::resource_sync::broadcast_governance_policy_updates(
            &lease,
            &s.transport,
            &affected_ws_ids,
        )
        .await
    } else {
        affected_ws_ids
            .into_iter()
            .map(
                |workspace_id| taskflow_proto::GovernanceSyncWorkspaceResult {
                    workspace_id,
                    status: "PENDING_OFFLINE".to_string(),
                    detail: Some("auto_sync disabled".to_string()),
                },
            )
            .collect()
    };
    Ok(Json(GovernanceProfileMutationResponse {
        profile,
        synced_workspaces,
        pinned_workspace_count,
    }))
}

async fn delete_governance_profile(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(profile_id): Path<String>,
) -> Result<Response, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    match lease.delete_governance_profile(&profile_id).await? {
        taskflow_storage::DeleteGovernanceProfileOutcome::Deleted => {
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        taskflow_storage::DeleteGovernanceProfileOutcome::NotFound => Err(TaskFlowError::NotFound(
            format!("governance profile '{profile_id}' not found"),
        )
        .into()),
        taskflow_storage::DeleteGovernanceProfileOutcome::BuiltinProtected => Ok((
            StatusCode::CONFLICT,
            Json(json!({
                "code": "BUILTIN_PROFILE_PROTECTED",
                "message": format!(
                    "built-in governance profile '{}' cannot be deleted; disable it via toggle instead",
                    profile_id
                ),
            })),
        )
            .into_response()),
        taskflow_storage::DeleteGovernanceProfileOutcome::InUse(bound_workspaces) => Ok((
            StatusCode::CONFLICT,
            Json(json!({
                "code": "CONFLICT",
                "message": format!(
                    "governance profile '{}' is still bound by {} workspace(s)",
                    profile_id,
                    bound_workspaces.len()
                ),
                "bound_workspaces": bound_workspaces,
            })),
        )
            .into_response()),
    }
}

async fn promote_governance_lesson(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(profile_id): Path<String>,
    Json(req): Json<PromoteGovernanceLessonRequest>,
) -> Result<Json<PromoteGovernanceLessonResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let auto_sync = req.auto_sync;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    match lease.promote_governance_lesson(&profile_id, req).await? {
        taskflow_storage::PromoteGovernanceLessonOutcome::Preview(resp) => Ok(Json(resp)),
        taskflow_storage::PromoteGovernanceLessonOutcome::Applied(mut resp, follow_ws_ids) => {
            if auto_sync && !follow_ws_ids.is_empty() {
                resp.synced_workspaces = crate::resource_sync::broadcast_governance_policy_updates(
                    &lease,
                    &s.transport,
                    &follow_ws_ids,
                )
                .await;
            } else if !follow_ws_ids.is_empty() {
                resp.synced_workspaces = follow_ws_ids
                    .into_iter()
                    .map(
                        |workspace_id| taskflow_proto::GovernanceSyncWorkspaceResult {
                            workspace_id,
                            status: "PENDING_OFFLINE".to_string(),
                            detail: Some("auto_sync disabled".to_string()),
                        },
                    )
                    .collect();
            }
            Ok(Json(resp))
        }
    }
}

async fn preview_effective_governance(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<PreviewEffectiveGovernanceRequest>,
) -> Result<Json<PreviewEffectiveGovernanceResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.preview_effective_governance_policy(req).await?))
}

async fn get_workspace_governance(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<WorkspaceGovernanceResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_workspace_governance(&ws_id).await?))
}

enum PreflightProbeOutcome {
    Ok(PreflightToolsResponse),
    Unsupported,
    Failed(String),
}

async fn probe_workspace_governance_preflight(
    s: &HttpState,
    node_id: &str,
    effective_policy: &EffectiveGovernancePolicy,
    refresh: bool,
) -> PreflightProbeOutcome {
    if effective_policy.guard_rules.is_empty() {
        return PreflightProbeOutcome::Unsupported;
    }
    if !s.transport.is_tunnel_connected(node_id).await {
        return PreflightProbeOutcome::Failed("节点反向隧道当前未连接".to_string());
    }
    let req = PreflightToolsRequest {
        rules: effective_policy
            .guard_rules
            .iter()
            .map(|r| PreflightCommandCheckItem {
                id: r.rule_id.clone(),
                name: r.name.clone(),
                command: r.command.clone(),
                platforms: r.platforms.clone(),
                required_tools: r.required_tools.clone(),
            })
            .collect(),
        extra_tools: Vec::new(),
        refresh,
    };
    let resp = match s
        .transport
        .post_json(
            node_id,
            "/agent/v1/preflight/tools",
            &req,
            Some(Duration::from_secs(10)),
        )
        .await
    {
        Ok(r) => r,
        Err(err) => {
            return PreflightProbeOutcome::Failed(format!("调用节点预检接口失败：{err}"));
        }
    };
    let status = resp.status();
    if status == StatusCode::NOT_FOUND {
        return PreflightProbeOutcome::Unsupported;
    }
    if !status.is_success() {
        return PreflightProbeOutcome::Failed(format!("节点预检接口返回异常状态 HTTP {status}"));
    }
    match resp.json::<PreflightToolsResponse>().await {
        Ok(pf) => PreflightProbeOutcome::Ok(pf),
        Err(err) => PreflightProbeOutcome::Failed(format!("解析节点预检响应失败：{err}")),
    }
}

async fn probe_workspace_governance_marker_warnings(
    s: &HttpState,
    ws: &Workspace,
    node_id: &str,
    gov: &WorkspaceGovernanceResponse,
) -> Vec<taskflow_proto::GovernanceBindMarkerWarning> {
    use std::collections::BTreeSet;
    use taskflow_proto::{
        AgentVerifyPathItem, AgentVerifyPathKind, AgentVerifyPathsRequest,
        AgentVerifyPathsResponse, GovernanceBindMarkerWarning, GuardCwdScope,
    };

    let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) else {
        return Vec::new();
    };
    let Some(ref eff) = gov.effective_policy else {
        return Vec::new();
    };
    if eff.guard_rules.is_empty() || !s.transport.is_tunnel_connected(node_id).await {
        return Vec::new();
    }

    struct RuleMarkerProbe {
        rule_id: String,
        expected_markers: Vec<String>,
        probe_paths: BTreeSet<String>,
    }

    struct ProfileMarkerGroup {
        profile_name: String,
        rules: Vec<RuleMarkerProbe>,
    }

    let profile_names: BTreeMap<&str, &str> = gov
        .bindings
        .iter()
        .map(|b| (b.profile_id.as_str(), b.profile_name.as_str()))
        .collect();
    let is_multi = pds.is_multi_repo();
    if !is_multi && pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
        return Vec::new();
    }
    let writable_repos: Vec<(String, String)> = if is_multi {
        pds.effective_repos()
            .into_iter()
            .filter(|r| r.enabled && r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
            .filter_map(|r| {
                let mount = r
                    .effective_mount_path()
                    .replace('\\', "/")
                    .trim_matches('/')
                    .to_string();
                (!mount.is_empty()).then(|| (r.repo_id.clone(), mount))
            })
            .collect()
    } else {
        Vec::new()
    };
    if is_multi && writable_repos.is_empty() {
        return Vec::new();
    }

    let mut groups: BTreeMap<String, ProfileMarkerGroup> = BTreeMap::new();
    let mut root_pkg_json_paths: BTreeSet<String> = BTreeSet::new();
    let mut subdir_fe_pkg_json_paths: BTreeSet<String> = BTreeSet::new();
    for rule in &eff.guard_rules {
        if !rule.auto_run
            || !matches!(
                rule.cwd_scope,
                GuardCwdScope::DataRepo | GuardCwdScope::DataRoot
            )
        {
            continue;
        }
        let norm_markers = taskflow_proto::normalize_repo_marker_files(&rule.repo_marker_files);
        if norm_markers.is_empty() {
            continue;
        }
        let entry = groups
            .entry(rule.source_profile_id.clone())
            .or_insert_with(|| ProfileMarkerGroup {
                profile_name: profile_names
                    .get(rule.source_profile_id.as_str())
                    .copied()
                    .filter(|n| !n.trim().is_empty())
                    .unwrap_or(&rule.source_profile_id)
                    .to_string(),
                rules: Vec::new(),
            });
        let selector = rule
            .repo_selector
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "*");
        if rule.source_profile_id == "gov-frontend-web" {
            if is_multi {
                if rule.cwd_scope == GuardCwdScope::DataRoot {
                    root_pkg_json_paths.insert("package.json".to_string());
                    subdir_fe_pkg_json_paths.insert("frontend/package.json".to_string());
                } else {
                    for (repo_id, mount) in &writable_repos {
                        if selector.is_none_or(|sel| {
                            taskflow_proto::repo_selector_matches(sel, repo_id, mount)
                        }) {
                            root_pkg_json_paths.insert(format!("{mount}/package.json"));
                            subdir_fe_pkg_json_paths
                                .insert(format!("{mount}/frontend/package.json"));
                        }
                    }
                }
            } else {
                root_pkg_json_paths.insert("package.json".to_string());
                subdir_fe_pkg_json_paths.insert("frontend/package.json".to_string());
            }
        }
        let mut rule_probe_paths = BTreeSet::new();
        for marker in &norm_markers {
            if is_multi {
                if rule.cwd_scope == GuardCwdScope::DataRoot {
                    rule_probe_paths.insert(marker.clone());
                } else {
                    for (repo_id, mount) in &writable_repos {
                        if selector.is_none_or(|sel| {
                            taskflow_proto::repo_selector_matches(sel, repo_id, mount)
                        }) {
                            rule_probe_paths.insert(format!("{mount}/{marker}"));
                        }
                    }
                }
            } else {
                rule_probe_paths.insert(marker.clone());
            }
        }
        if let Some(existing) = entry.rules.iter_mut().find(|r| r.rule_id == rule.rule_id) {
            for marker in norm_markers {
                if !existing.expected_markers.contains(&marker) {
                    existing.expected_markers.push(marker);
                }
            }
            existing.probe_paths.extend(rule_probe_paths);
        } else {
            entry.rules.push(RuleMarkerProbe {
                rule_id: rule.rule_id.clone(),
                expected_markers: norm_markers,
                probe_paths: rule_probe_paths,
            });
        }
    }
    if groups.is_empty() {
        return Vec::new();
    }

    const MAX_PROBE_ITEMS: usize = 256;
    let mut all_paths: BTreeSet<String> = BTreeSet::new();
    let mut truncated = false;
    for g in groups.values() {
        for r in &g.rules {
            for p in &r.probe_paths {
                if all_paths.len() >= MAX_PROBE_ITEMS {
                    truncated = true;
                    break;
                }
                all_paths.insert(p.clone());
            }
            if truncated {
                break;
            }
        }
        if truncated {
            break;
        }
    }
    for p in &root_pkg_json_paths {
        if all_paths.len() >= MAX_PROBE_ITEMS {
            break;
        }
        all_paths.insert(p.clone());
    }
    for p in &subdir_fe_pkg_json_paths {
        if all_paths.len() >= MAX_PROBE_ITEMS {
            break;
        }
        all_paths.insert(p.clone());
    }
    if all_paths.is_empty() {
        // Every profile's repo_selector matched 0 writable repos; still send one sentinel probe to
        // preserve missing-$DATA exemption (`root unavailable`).
        if let Some((_, first_mount)) = writable_repos.first() {
            all_paths.insert(format!("{first_mount}/package.json"));
        } else {
            all_paths.insert("package.json".to_string());
        }
    }

    let req = AgentVerifyPathsRequest {
        work_dir: Some(ws.work_dir.clone()),
        items: all_paths
            .iter()
            .map(|p| AgentVerifyPathItem {
                path: p.clone(),
                kind: AgentVerifyPathKind::FileOrDir,
            })
            .collect(),
        scope_filter: Some("data".to_string()),
    };
    let rpc_path = format!(
        "/agent/v1/workspaces/{}/files/verify-paths",
        ws.workspace_id
    );
    let resp = match s
        .transport
        .post_json(node_id, &rpc_path, &req, Some(Duration::from_secs(5)))
        .await
    {
        Ok(r) if r.status().is_success() => r,
        _ => return Vec::new(),
    };
    let parsed: AgentVerifyPathsResponse = match resp.json().await {
        Ok(p) => p,
        Err(_) => return Vec::new(),
    };
    if parsed.results.is_empty()
        || parsed
            .results
            .iter()
            .all(|r| r.reason.as_deref() == Some("root unavailable"))
    {
        return Vec::new();
    }

    let matched_data_paths: BTreeSet<String> = parsed
        .results
        .into_iter()
        .filter(|r| r.exists && r.scope.as_deref() == Some("data"))
        .map(|r| r.path)
        .collect();
    let root_pkg_json_matched = root_pkg_json_paths
        .iter()
        .any(|p| matched_data_paths.contains(p));
    let subdir_fe_pkg_json_matched = subdir_fe_pkg_json_paths
        .iter()
        .any(|p| matched_data_paths.contains(p));

    let mut warnings = Vec::new();
    for (profile_id, g) in groups {
        let mut probed_rules_count = 0usize;
        let mut unmatched_rule_ids = Vec::new();
        let mut unmatched_markers = Vec::new();
        for rule in g.rules {
            if rule.probe_paths.iter().any(|p| !all_paths.contains(p)) {
                continue;
            }
            probed_rules_count += 1;
            if rule
                .probe_paths
                .iter()
                .any(|p| matched_data_paths.contains(p))
            {
                continue;
            }
            unmatched_rule_ids.push(rule.rule_id);
            for marker in rule.expected_markers {
                if !unmatched_markers.contains(&marker) {
                    unmatched_markers.push(marker);
                }
            }
        }
        if probed_rules_count == 0 || unmatched_rule_ids.is_empty() {
            continue;
        }
        let mut message = if unmatched_rule_ids.len() == probed_rules_count {
            format!(
                "数据目录未命中该规程全部 {} 条门禁规则的特征文件（{}），运行期将被 SKIPPED_NO_MATCH 跳过",
                unmatched_rule_ids.len(),
                unmatched_markers.join(", ")
            )
        } else {
            format!(
                "数据目录未命中该规程 {}/{} 条门禁规则（{}）的特征文件（{}），对应规则运行期将被 SKIPPED_NO_MATCH 跳过",
                unmatched_rule_ids.len(),
                probed_rules_count,
                unmatched_rule_ids.join(", "),
                unmatched_markers.join(", ")
            )
        };
        let suggested_profile_id = if profile_id == "gov-frontend-web" {
            if root_pkg_json_matched {
                message.push_str("；检测到 package.json，建议改绑 gov-node-web-project");
                Some("gov-node-web-project".to_string())
            } else if subdir_fe_pkg_json_matched {
                message.push_str(
                    "；检测到 frontend/package.json（非 TaskFlow 零构建布局），建议解绑 gov-frontend-web 并为前端子目录配置定制规程",
                );
                None
            } else {
                None
            }
        } else {
            None
        };
        warnings.push(GovernanceBindMarkerWarning {
            profile_id,
            profile_name: g.profile_name,
            rule_ids: unmatched_rule_ids,
            expected_markers: unmatched_markers,
            message,
            suggested_profile_id,
        });
    }
    warnings
}

async fn put_workspace_governance_bindings(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<PutWorkspaceGovernanceBindingsRequest>,
) -> Result<Json<PutWorkspaceGovernanceBindingsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let governance = lease
        .put_workspace_governance_bindings(&ws_id, &req.bindings)
        .await?;
    if req.sync_if_online {
        let _ = crate::resource_sync::propagate_workspace_resource_updates(
            &lease,
            &s.transport,
            std::slice::from_ref(&ws_id),
        )
        .await;
    }
    let sync_result = if req.sync_if_online {
        crate::resource_sync::broadcast_governance_policy_updates(
            &lease,
            &s.transport,
            std::slice::from_ref(&ws_id),
        )
        .await
        .into_iter()
        .next()
    } else {
        None
    };
    let mut preflight = None;
    let mut marker_warnings = Vec::new();
    if let Some(ref eff) = governance.effective_policy
        && !eff.guard_rules.is_empty()
        && let Ok(ws) = lease.get_workspace(&ws_id).await
        && !matches!(
            ws.status,
            WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
        )
        && ws.current_epoch > 0
        && let Some(ref node_id) = ws.assigned_node_id
        && let Ok(nv) = lease.get_node(node_id).await
    {
        let ep = nv.node.endpoint.trim();
        if !ep.is_empty()
            && !taskflow_proto::is_sim_endpoint(ep)
            && nv.node.admin_status == NodeAdminStatus::Online
            && nv.node.health_status == NodeHealthStatus::Healthy
        {
            if let PreflightProbeOutcome::Ok(pf) =
                probe_workspace_governance_preflight(&s, node_id, eff, false).await
            {
                preflight = Some(pf);
            }
            marker_warnings =
                probe_workspace_governance_marker_warnings(&s, &ws, node_id, &governance).await;
        }
    }
    Ok(Json(PutWorkspaceGovernanceBindingsResponse {
        governance,
        sync_result,
        preflight,
        marker_warnings,
    }))
}

async fn post_workspace_governance_apply_suggestion(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<taskflow_proto::ApplyWorkspaceGovernanceActionRequest>,
) -> Result<Json<taskflow_proto::ApplyWorkspaceGovernanceActionResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let action_kind = format!("{:?}", req.kind);
    let resp = crate::context_refresh::apply_workspace_governance_action(&s, &ws_id, req).await?;
    for w in &resp.warnings {
        s.self_inspection
            .counters
            .record_apply_suggestion_warning(&action_kind, w)
            .await;
    }
    Ok(Json(resp))
}

async fn post_run_workspace_guards(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<RunWorkspaceGuardsApiRequest>>,
) -> Result<Json<RunWorkspaceGuardsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let rule_ids = body.map(|b| b.0.rule_ids).unwrap_or_default();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    if matches!(
        ws.status,
        WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
    ) || ws.current_epoch <= 0
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' in status {:?} cannot execute guards remotely",
            ws.workspace_id, ws.status
        ))
        .into());
    }
    let Some(ref node_id) = ws.assigned_node_id else {
        return Err(
            TaskFlowError::Conflict("workspace has no assigned host node".to_string()).into(),
        );
    };
    let node_view = lease.get_node(node_id).await?;
    let ep = node_view.node.endpoint.trim();
    if ep.is_empty()
        || taskflow_proto::is_sim_endpoint(ep)
        || node_view.node.admin_status == NodeAdminStatus::Offline
        || node_view.node.health_status != NodeHealthStatus::Healthy
        || !s.transport.is_tunnel_connected(node_id).await
    {
        return Err(TaskFlowError::Conflict(format!(
            "host node '{}' is offline or unreachable",
            node_id
        ))
        .into());
    }
    let Some(effective_governance_policy) = lease
        .compile_effective_governance_policy(&ws.workspace_id)
        .await?
    else {
        return Ok(Json(RunWorkspaceGuardsResponse {
            workspace_id: ws.workspace_id,
            policy_revision: ws.governance_policy_revision,
            changed_files: Vec::new(),
            guard_runs: Vec::new(),
            total_duration_ms: 0,
        }));
    };
    let rule_ids_copy = rule_ids.clone();
    let agent_req = RunWorkspaceGuardsRequest {
        workspace_id: ws.workspace_id.clone(),
        epoch: ws.current_epoch.max(0) as u64,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        rule_ids,
        effective_governance_policy: Some(effective_governance_policy),
    };
    let url_path = format!("/agent/v1/workspaces/{}/guards/run", ws.workspace_id);
    let resp = s
        .transport
        .post_json(
            node_id,
            &url_path,
            &agent_req,
            Some(Duration::from_secs(
                taskflow_proto::GUARD_MANUAL_RUN_RPC_TIMEOUT_SECS,
            )),
        )
        .await
        .map_err(|e| e.into_taskflow_error("agent guards/run request failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read agent guards/run response: {e}")))?;
    if !status.is_success() {
        return Err(decode_agent_err(status, &bytes).await);
    }
    let parsed: RunWorkspaceGuardsResponse = serde_json::from_slice(&bytes)
        .map_err(|e| TaskFlowError::Internal(format!("decode guards/run response: {e}")))?;
    let executed_at = parsed
        .guard_runs
        .iter()
        .filter_map(|g| {
            let clean = g.executed_at.trim();
            if clean.is_empty() {
                None
            } else {
                Some((
                    chrono::DateTime::parse_from_rfc3339(clean)
                        .ok()
                        .map(|d| d.timestamp_nanos_opt().unwrap_or(0)),
                    clean,
                ))
            }
        })
        .max_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)))
        .map(|(_, s)| s)
        .unwrap_or("");
    if !parsed.guard_runs.is_empty() || rule_ids_copy.is_empty() {
        lease
            .record_manual_workspace_guard_runs(
                &ws.workspace_id,
                &parsed.guard_runs,
                &rule_ids_copy,
                executed_at,
            )
            .await?;
    }
    Ok(Json(parsed))
}

fn parse_trigger_reason_changed_lines(reasons: &[String]) -> u32 {
    let mut best = 0u32;
    for r in reasons {
        if let Some(idx) = r.find("changed_lines=") {
            let digits: String = r[idx + "changed_lines=".len()..]
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect();
            if let Ok(n) = digits.parse::<u32>() {
                best = best.max(n);
            }
        }
    }
    best
}

pub(crate) fn is_review_session_task_item(it: &taskflow_proto::TaskItem) -> bool {
    let outcome = it.structured_outcome.as_ref();
    if outcome
        .and_then(|v| v.get("is_review_session"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return true;
    }
    if outcome
        .and_then(|v| v.get("session_key"))
        .and_then(Value::as_str)
        .is_some_and(taskflow_proto::is_review_subsession_key)
    {
        return true;
    }
    if it
        .driver_config
        .as_ref()
        .and_then(|v| v.get("session_key"))
        .and_then(Value::as_str)
        .is_some_and(taskflow_proto::is_review_subsession_key)
    {
        return true;
    }
    it.acp_driver_config()
        .and_then(|c| c.session_key)
        .as_deref()
        .is_some_and(taskflow_proto::is_review_subsession_key)
}

fn detect_oversized_turn_soft_hint(
    items: &[taskflow_proto::TaskItem],
    latest_cycle: Option<&taskflow_proto::WorkspaceReviewCycle>,
) -> Option<String> {
    let latest_acp = items
        .iter()
        .filter(|it| {
            let status_ok = it.status == taskflow_proto::TaskItemStatus::Completed
                || (it.status == taskflow_proto::TaskItemStatus::SessionIdle
                    && it.is_multiturn_acp());
            let is_acp = it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent
                || it
                    .structured_outcome
                    .as_ref()
                    .and_then(|v| v.get("driver"))
                    .and_then(Value::as_str)
                    .is_some_and(|d| d.eq_ignore_ascii_case("ACP_AGENT"));
            let is_lifecycle_close = it.turn_harvest.is_none()
                && crate::subsession_lifecycle::is_session_lifecycle_close_outcome(
                    it.structured_outcome.as_ref(),
                );
            status_ok && is_acp && !is_review_session_task_item(it) && !is_lifecycle_close
        })
        .max_by(|a, b| {
            let ta = a
                .completed_at
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(a.updated_at.as_str());
            let tb = b
                .completed_at
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(b.updated_at.as_str());
            (ta, a.item_id.as_str()).cmp(&(tb, b.item_id.as_str()))
        });
    let turn_repos = latest_acp
        .and_then(|it| it.turn_harvest.as_ref())
        .map(|th| th.deliverables.data_repo_commits.len())
        .unwrap_or(0);
    let matched_cycle =
        latest_cycle.filter(|rc| latest_acp.is_none_or(|it| rc.source_item_id == it.item_id));
    let cycle_changed_repos = matched_cycle
        .map(|rc| {
            rc.review_target_commits
                .iter()
                .filter(|(k, v)| rc.review_base_commits.get(*k) != Some(*v))
                .count()
        })
        .unwrap_or(0);
    let repos = turn_repos.max(cycle_changed_repos);
    let lines = matched_cycle
        .map(|rc| parse_trigger_reason_changed_lines(&rc.trigger_reasons))
        .unwrap_or(0);
    if repos > 5 || lines > 2000 {
        Some(format!(
            "INFO：最近完成的跨仓轮次规模较大（约 {repos} 个变更仓 / {lines} 行变更，超过 5 仓 / 2000 行建议阈值），建议后续按仓或子任务拆轮推进以降低评审与回归成本。"
        ))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{
        serve_install_agent_ps1, serve_install_agent_sh, serve_uninstall_agent_ps1,
        serve_uninstall_agent_sh, serve_uninstall_control_ps1, serve_uninstall_control_sh,
        strip_cr,
    };
    use axum::body::to_bytes;
    use axum::http::{StatusCode, header};

    #[test]
    fn strip_cr_normalizes_crlf_to_lf() {
        assert_eq!(
            strip_cr(b"#!/usr/bin/env bash\r\nset -euo pipefail\r\necho ok\r\n"),
            b"#!/usr/bin/env bash\nset -euo pipefail\necho ok\n"
        );
    }

    #[tokio::test]
    async fn embedded_install_scripts_serve_expected_content() {
        let sh_resp = serve_install_agent_sh().await;
        assert_eq!(sh_resp.status(), StatusCode::OK);
        assert_eq!(
            sh_resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/x-shellscript; charset=utf-8")
        );
        let sh_bytes = to_bytes(sh_resp.into_body(), usize::MAX)
            .await
            .expect("read sh body");
        assert!(!sh_bytes.contains(&b'\r'), "agent.sh must use LF only");
        let sh_text = std::str::from_utf8(&sh_bytes).expect("utf-8 sh");
        assert!(sh_text.contains("--control-url"));
        assert!(sh_text.contains("--data-dir"));
        assert!(sh_text.contains("--cluster-token"));
        assert!(sh_text.contains("127.0.0.1:0"));
        assert!(sh_text.contains("tunnel://"));
        assert!(!sh_text.contains("--connect-mode"));
        assert!(!sh_text.contains("--listen-port"));
        assert!(!sh_text.contains("--advertise-endpoint"));

        let ps_resp = serve_install_agent_ps1().await;
        assert_eq!(ps_resp.status(), StatusCode::OK);
        assert_eq!(
            ps_resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; charset=utf-8")
        );
        let ps_bytes = to_bytes(ps_resp.into_body(), usize::MAX)
            .await
            .expect("read ps1 body");
        let ps_text = std::str::from_utf8(&ps_bytes).expect("utf-8 ps1");
        assert!(ps_text.contains("-ControlUrl"));
        assert!(ps_text.contains("$DataDir"));
        assert!(ps_text.contains("$ClusterToken"));
        assert!(ps_text.contains("127.0.0.1:0"));
        assert!(ps_text.contains("tunnel://"));
        assert!(!ps_text.contains("-ConnectMode"));
        assert!(!ps_text.contains("-ListenPort"));
        assert!(!ps_text.contains("-AdvertiseEndpoint"));
        assert!(
            ps_bytes.iter().all(|b| *b < 128),
            "ps1 must stay pure ASCII"
        );
    }

    #[tokio::test]
    async fn embedded_uninstall_scripts_serve_expected_content() {
        for (resp, label, must_have) in [
            (
                serve_uninstall_agent_sh().await,
                "uninstall-agent.sh",
                &["--purge", "--deregister"][..],
            ),
            (
                serve_uninstall_control_sh().await,
                "uninstall-control.sh",
                &["--purge", "--purge-config"][..],
            ),
        ] {
            assert_eq!(resp.status(), StatusCode::OK, "{label}");
            assert_eq!(
                resp.headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("text/x-shellscript; charset=utf-8"),
                "{label}"
            );
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            assert!(!bytes.contains(&b'\r'), "{label} must use LF only");
            let text = std::str::from_utf8(&bytes).unwrap();
            for pat in must_have {
                assert!(text.contains(pat), "{label} missing {pat}");
            }
        }

        for (resp, label, must_have) in [
            (
                serve_uninstall_agent_ps1().await,
                "uninstall-agent.ps1",
                &["-Purge", "-Deregister"][..],
            ),
            (
                serve_uninstall_control_ps1().await,
                "uninstall-control.ps1",
                &["-Purge", "$PurgeConfig"][..],
            ),
        ] {
            assert_eq!(resp.status(), StatusCode::OK, "{label}");
            assert_eq!(
                resp.headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("text/plain; charset=utf-8"),
                "{label}"
            );
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            assert!(
                bytes.iter().all(|b| *b < 128),
                "{label} must stay pure ASCII"
            );
            let text = std::str::from_utf8(&bytes).unwrap();
            for pat in must_have {
                assert!(text.contains(pat), "{label} missing {pat}");
            }
        }
    }

    #[test]
    fn format_chat_attachment_unavailable_reason_distinguishes_all_states() {
        use super::format_chat_attachment_unavailable_reason;
        use taskflow_proto::{
            GitRepoSource, HostInfo, InteractionTimeoutPolicy, NodeAdminStatus, NodeHealthStatus,
            TaskPriority, WorkerNode, WorkerNodeView, Workspace, WorkspaceRetentionPolicy,
            WorkspaceStatus,
        };

        let make_ws = |status: WorkspaceStatus, node_id: Option<&str>| Workspace {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-ATT-TEST".into(),
            name: "test".into(),
            work_dir: "WS-ATT-TEST".into(),
            owner_group: "core".into(),
            common_goal: "goal".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status,
            assigned_node_id: node_id.map(str::to_string),
            current_epoch: 1,
            instance_token: None,
            context_revision: 1,
            head_state_id: None,
            head_commit_sha: None,
            context_digest_sha256: None,
            process_data_store: None,
            active_data_dir: None,
            data_repo_branch: None,
            data_repo_head_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: Vec::new(),
            node_synced_commit_sha: None,
            resource_bundle_digest: None,
            node_synced_resource_digest: None,
            shared_context_digest: None,
            node_synced_shared_context_digest: None,
            default_acp_model: None,
            default_acp_thought_level: None,
            metadata_version: 1,
            context_manifest: None,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: String::new(),
            updated_at: String::new(),
            governance_policy_revision: 0,
            last_reviewed_commits: Default::default(),
            auto_review_override: None,
        };
        let make_node =
            |admin_status: NodeAdminStatus, health_status: NodeHealthStatus| WorkerNodeView {
                node: WorkerNode {
                    node_id: "node-1".into(),
                    name: "Node 1".into(),
                    endpoint: "http://127.0.0.1:8082".into(),
                    zone: "default".into(),
                    capability_tags: vec![],
                    max_slots: 4,
                    cpu_usage_pct: 1.0,
                    mem_usage_pct: 10.0,
                    disk_total_mb: 102400,
                    disk_used_mb: 1024,
                    admin_status,
                    health_status,
                    last_report_seq: 1,
                    last_heartbeat_at: None,
                    created_at: String::new(),
                    host_info: HostInfo::default(),
                },
                used_slots: 0,
                reserved_slots: 0,
                available_slots: 4,
                disk_free_mb: 101376,
                hosted_workspace_count: 1,
                busy_workspace_count: 0,
                connection_mode: taskflow_proto::NodeConnectionMode::Tunnel,
                tunnel_connected: true,
                tunnel_connected_at: None,
            };

        let migrating = make_ws(WorkspaceStatus::Migrating, Some("node-1"));
        assert!(
            format_chat_attachment_unavailable_reason(&migrating, None).contains("migrating"),
            "migrating workspace reason"
        );

        let unbound = make_ws(WorkspaceStatus::Unbound, None);
        assert!(
            format_chat_attachment_unavailable_reason(&unbound, None)
                .contains("not bound to a running node"),
            "unbound workspace reason"
        );

        let hosted = make_ws(WorkspaceStatus::Idle, Some("node-1"));
        let missing = format_chat_attachment_unavailable_reason(&hosted, None);
        assert!(
            missing.contains("node-1") && missing.contains("was not found or is offline"),
            "missing node reason: {missing}"
        );

        let offline = make_node(NodeAdminStatus::Offline, NodeHealthStatus::Healthy);
        let offline_msg = format_chat_attachment_unavailable_reason(&hosted, Some(&offline));
        assert!(
            offline_msg.contains("is not online") && offline_msg.contains("admin_status=OFFLINE"),
            "offline node reason: {offline_msg}"
        );

        let draining = make_node(NodeAdminStatus::Draining, NodeHealthStatus::Healthy);
        let draining_msg = format_chat_attachment_unavailable_reason(&hosted, Some(&draining));
        assert!(
            draining_msg.contains("is not online")
                && draining_msg.contains("admin_status=DRAINING"),
            "draining node reason: {draining_msg}"
        );

        let suspect = make_node(NodeAdminStatus::Online, NodeHealthStatus::Suspect);
        let suspect_msg = format_chat_attachment_unavailable_reason(&hosted, Some(&suspect));
        assert!(
            suspect_msg.contains("is unhealthy") && suspect_msg.contains("health_status=SUSPECT"),
            "suspect node reason: {suspect_msg}"
        );

        let unreachable = make_node(NodeAdminStatus::Online, NodeHealthStatus::Unreachable);
        let unreachable_msg =
            format_chat_attachment_unavailable_reason(&hosted, Some(&unreachable));
        assert!(
            unreachable_msg.contains("is unhealthy")
                && unreachable_msg.contains("health_status=UNREACHABLE"),
            "unreachable node reason: {unreachable_msg}"
        );

        let mut sim_node = make_node(NodeAdminStatus::Online, NodeHealthStatus::Healthy);
        sim_node.node.endpoint = "sim://node-1".into();
        sim_node.tunnel_connected = false;
        let sim_msg = format_chat_attachment_unavailable_reason(&hosted, Some(&sim_node));
        assert!(
            sim_msg.contains("simulated node (sim://)"),
            "sim node reason: {sim_msg}"
        );

        let mut tun_offline = make_node(NodeAdminStatus::Online, NodeHealthStatus::Healthy);
        tun_offline.node.endpoint = "tunnel://node-1".into();
        tun_offline.tunnel_connected = false;
        let tun_msg = format_chat_attachment_unavailable_reason(&hosted, Some(&tun_offline));
        assert!(
            tun_msg.contains("reverse tunnel is offline")
                && tun_msg.contains("health_status=HEALTHY"),
            "tunnel offline reason: {tun_msg}"
        );
    }

    #[test]
    fn validate_admin_create_node_request_enforces_tunnel_or_sim_endpoints() {
        use super::validate_admin_create_node_request;
        use taskflow_proto::CreateNodeRequest;

        let mk = |node_id: Option<&str>, endpoint: &str| CreateNodeRequest {
            node_id: node_id.map(str::to_string),
            name: "n".into(),
            endpoint: endpoint.into(),
            zone: "default".into(),
            capability_tags: vec![],
            max_slots: 2,
            disk_total_mb: 1000,
            disk_used_mb: 10,
            host_info: None,
        };

        let mut bad_http = mk(Some("n1"), "http://127.0.0.1:8081");
        assert!(validate_admin_create_node_request(&mut bad_http).is_err());

        let mut mismatch = mk(Some("n1"), "tunnel://n2");
        assert!(validate_admin_create_node_request(&mut mismatch).is_err());

        let mut infer = mk(Some("   "), "  TUNNEL://node-02  ");
        validate_admin_create_node_request(&mut infer).unwrap();
        assert_eq!(infer.node_id.as_deref(), Some("node-02"));
        assert_eq!(infer.endpoint, "tunnel://node-02");

        let mut sim = mk(Some("sim-1"), " sim://sim-1 ");
        validate_admin_create_node_request(&mut sim).unwrap();
        assert_eq!(sim.endpoint, "sim://sim-1");
    }

    #[test]
    fn harvest_audit_distinguishes_awaiting_review_and_readonly_zero_delta_drafts() {
        use std::collections::BTreeMap;
        use taskflow_proto::{
            DraftEntry, DraftSource, DraftStatus, DraftTriageStatus, ExecutionDriverMode, TaskItem,
            TaskItemStatus, TaskPriority, TaskStatus, WorkTask,
        };

        let mk_draft = |id: &str,
                        item_id: Option<&str>,
                        task_id: Option<&str>,
                        base_sha: Option<&str>,
                        deliv_sha: Option<&str>,
                        deliv_tag: Option<&str>| DraftEntry {
            draft_id: id.into(),
            raw_content: "r".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            status: DraftStatus::Dispatched,
            title: None,
            organized_summary: None,
            action_items: vec![],
            action_items_done: vec![],
            domain: None,
            kind: None,
            tags: vec![],
            priority: None,
            user_locked_fields: vec![],
            triage_status: DraftTriageStatus::Done,
            triage_provider: None,
            triage_error: None,
            triaged_at: None,
            matched_workspace_id: Some("ws-1".into()),
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            suggested_dispatch_mode: None,
            matched_catalog_rev: 1,
            match_stale: false,
            merged_from_ids: vec![],
            merged_into_draft_id: None,
            dispatched_mode: None,
            dispatched_workspace_id: Some("ws-1".into()),
            dispatched_task_id: task_id.map(str::to_string),
            dispatched_item_id: item_id.map(str::to_string),
            dispatched_session_key: Some("main".into()),
            dispatched_commit_sha: None,
            dispatched_data_repo_head_sha: base_sha.map(str::to_string),
            dispatched_data_repo_heads: Default::default(),
            dispatched_at: None,
            dispatch_history: vec![],
            completed_at: None,
            completed_by: None,
            resolution_summary: None,
            reopen_count: 0,
            followup_count: 0,
            last_review_status: None,
            last_review_note: None,
            last_reviewed_at: None,
            subsession_reclaim_status: None,
            subsession_reclaimed_at: None,
            subsession_destroyed_at: None,
            main_review_item_id: None,
            main_review_turn_id: None,
            main_review_summary: None,
            delivered_commit_sha: deliv_sha.map(str::to_string),
            delivered_commits: Default::default(),
            delivered_release_tag: deliv_tag.map(str::to_string),
            delivery_md_pending: false,
            delivery_sync_note: None,
            execution: None,
            submit_notice: None,
            origin: None,
            attachments: vec![],
            created_at: "2026-12-12T00:00:00Z".into(),
            updated_at: "2026-12-12T00:00:00Z".into(),
        };

        let mk_item = |id: &str, task_id: &str, status: TaskItemStatus| TaskItem {
            item_id: id.into(),
            task_id: task_id.into(),
            workspace_id: "ws-1".into(),
            step_index: 0,
            depends_on: vec![],
            name: id.into(),
            exec_type: "SHELL".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
            status,
            progress_pct: 100,
            structured_outcome: None,
            turn_harvest: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-12T00:00:00Z".into(),
            completed_at: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
        };

        let mk_task = |id: &str, status: TaskStatus| WorkTask {
            task_id: id.into(),
            workspace_id: "ws-1".into(),
            seq_order: 1,
            name: id.into(),
            goal_description: String::new(),
            priority: TaskPriority::P2,
            status,
            progress_pct: 100,
            task_params: serde_json::json!({}),
            created_at: "2026-12-12T00:00:00Z".into(),
            updated_at: "2026-12-12T00:00:00Z".into(),
            completed_at: None,
        };

        let items = vec![
            mk_item("ITM-RUN", "TSK-1", TaskItemStatus::Running),
            mk_item("ITM-PND", "TSK-1", TaskItemStatus::Pending),
            mk_item("ITM-FAIL", "TSK-1", TaskItemStatus::Failed),
            mk_item("ITM-DONE", "TSK-2", TaskItemStatus::Completed),
            {
                let mut idle = mk_item("ITM-IDLE", "TSK-3", TaskItemStatus::SessionIdle);
                idle.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
                idle
            },
            mk_item("ITM-PRE", "TSK-2", TaskItemStatus::SessionIdle),
        ];
        let tasks = vec![
            mk_task("TSK-1", TaskStatus::InProgress),
            mk_task("TSK-2", TaskStatus::Completed),
            mk_task("TSK-3", TaskStatus::InProgress),
            mk_task("TSK-4", TaskStatus::Completed),
        ];

        assert!(!super::is_dispatched_draft_awaiting_review(
            &mk_draft("D1", Some("ITM-RUN"), Some("TSK-1"), None, None, None),
            &items,
            &tasks
        ));
        assert!(!super::is_dispatched_draft_awaiting_review(
            &mk_draft("D2", Some("ITM-PND"), Some("TSK-1"), None, None, None),
            &items,
            &tasks
        ));
        assert!(!super::is_dispatched_draft_awaiting_review(
            &mk_draft("D3", Some("ITM-FAIL"), Some("TSK-1"), None, None, None),
            &items,
            &tasks
        ));
        assert!(!super::is_dispatched_draft_awaiting_review(
            &mk_draft("D4", Some("ITM-MISSING"), Some("TSK-4"), None, None, None),
            &items,
            &tasks
        ));
        // Deleted task with still-present item -> false (TARGET_DELETED)
        assert!(!super::is_dispatched_draft_awaiting_review(
            &mk_draft(
                "D4B",
                Some("ITM-DONE"),
                Some("TSK-DELETED"),
                None,
                None,
                None
            ),
            &items,
            &tasks
        ));
        // SingleTurn pre_checkpoint SessionIdle without outcome -> false
        assert!(!super::is_dispatched_draft_awaiting_review(
            &mk_draft("D4C", Some("ITM-PRE"), Some("TSK-2"), None, None, None),
            &items,
            &tasks
        ));
        // Empty-string item_id falls back to task_id
        assert!(super::is_dispatched_draft_awaiting_review(
            &mk_draft("D4D", Some(""), Some("TSK-4"), None, None, None),
            &items,
            &tasks
        ));
        assert!(super::is_dispatched_draft_awaiting_review(
            &mk_draft("D5", Some("ITM-DONE"), Some("TSK-2"), None, None, None),
            &items,
            &tasks
        ));
        assert!(super::is_dispatched_draft_awaiting_review(
            &mk_draft("D6", Some("ITM-IDLE"), Some("TSK-3"), None, None, None),
            &items,
            &tasks
        ));
        assert!(super::is_dispatched_draft_awaiting_review(
            &mk_draft("D7", None, Some("TSK-4"), None, None, None),
            &items,
            &tasks
        ));

        // Attention detection for FAILED / TARGET_DELETED
        assert!(super::is_dispatched_draft_attention(
            &mk_draft("A1", Some("ITM-FAIL"), Some("TSK-1"), None, None, None),
            &items,
            &tasks
        ));
        assert!(super::is_dispatched_draft_attention(
            &mk_draft("A2", Some("ITM-MISSING"), Some("TSK-4"), None, None, None),
            &items,
            &tasks
        ));
        assert!(super::is_dispatched_draft_attention(
            &mk_draft(
                "A3",
                Some("ITM-DONE"),
                Some("TSK-DELETED"),
                None,
                None,
                None
            ),
            &items,
            &tasks
        ));
        assert!(!super::is_dispatched_draft_attention(
            &mk_draft("A4", Some("ITM-DONE"), Some("TSK-2"), None, None, None),
            &items,
            &tasks
        ));

        let empty_heads = BTreeMap::new();
        // Same base SHA (including uppercase vs lowercase) & clean data repo -> false
        assert!(!super::draft_has_unsynced_data_delivery(
            &mk_draft("R1", Some("ITM-DONE"), None, Some("abc1234"), None, None),
            Some("ABC1234"),
            &empty_heads,
            false
        ));
        // Blank delivered_commit_sha does NOT suppress unsynced check
        assert!(super::draft_has_unsynced_data_delivery(
            &mk_draft(
                "R1B",
                Some("ITM-DONE"),
                None,
                Some("abc1234"),
                Some("   "),
                None
            ),
            Some("def5678"),
            &empty_heads,
            false
        ));
        // Same base SHA but dirty working tree -> needs Commit/Tag attention
        assert!(super::draft_has_unsynced_data_delivery(
            &mk_draft("R2", Some("ITM-DONE"), None, Some("abc1234"), None, None),
            Some("abc1234"),
            &empty_heads,
            true
        ));
        // Data repo advanced since dispatch -> needs Commit/Tag sync unless already synced
        assert!(super::draft_has_unsynced_data_delivery(
            &mk_draft("R3", Some("ITM-DONE"), None, Some("abc1234"), None, None),
            Some("def5678"),
            &empty_heads,
            false
        ));
        // Legacy None base SHA -> requires sync until synced
        assert!(super::draft_has_unsynced_data_delivery(
            &mk_draft("R4", Some("ITM-DONE"), None, None, None, None),
            Some("abc1234"),
            &empty_heads,
            false
        ));
        // Already synced commit or tag, or no data repo enabled -> false
        assert!(!super::draft_has_unsynced_data_delivery(
            &mk_draft("R5", Some("ITM-DONE"), None, None, Some("def5678"), None),
            Some("def5678"),
            &empty_heads,
            true
        ));
        assert!(!super::draft_has_unsynced_data_delivery(
            &mk_draft(
                "R6",
                Some("ITM-DONE"),
                None,
                None,
                None,
                Some("v0.2.0-rc.53")
            ),
            Some("def5678"),
            &empty_heads,
            true
        ));
        assert!(!super::draft_has_unsynced_data_delivery(
            &mk_draft("R7", Some("ITM-DONE"), None, Some("abc1234"), None, None),
            None,
            &empty_heads,
            true
        ));

        // outcome_integrity recency supersession & legacy missing-harvest non-escalation:
        use taskflow_proto::{HarvestAuditLevel, TurnHarvestRecord};
        // Case A: older PASS Completed must NOT supersede newer BLOCKED SessionIdle in same task!
        let mut old_pass = mk_item("ITM-OLD", "TSK-CHAT", TaskItemStatus::Completed);
        old_pass.updated_at = "2026-12-12T01:00:00Z".into();
        old_pass.structured_outcome = Some(serde_json::json!({"ok": true}));
        old_pass.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-CHAT".into()),
            goal_alignment: Some("PASS".into()),
            ..Default::default()
        });
        let mut new_blocked = mk_item("ITM-NEW", "TSK-CHAT", TaskItemStatus::SessionIdle);
        new_blocked.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        new_blocked.updated_at = "2026-12-12T02:00:00Z".into();
        new_blocked.structured_outcome = Some(serde_json::json!({"ok": true}));
        new_blocked.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-CHAT".into()),
            goal_alignment: Some("BLOCKED".into()),
            open_items: vec!["blocker".into()],
            ..Default::default()
        });
        let mut lvl_a = HarvestAuditLevel::Healthy;
        let chk_a = super::evaluate_outcome_integrity_check(
            &[old_pass.clone(), new_blocked],
            false,
            &mut lvl_a,
        );
        assert_eq!(lvl_a, HarvestAuditLevel::Drift);
        assert_eq!(chk_a.title, "轮次交付汇总");
        assert_eq!(chk_a.status, "WARN");
        assert!(chk_a.details.iter().any(|d| d.contains("ITM-NEW")));

        // Case B: newer clean PASS SessionIdle supersedes older BLOCKED item & older missing-harvest item
        let mut old_missing = mk_item("ITM-LEG", "TSK-CHAT", TaskItemStatus::Completed);
        old_missing.updated_at = "2026-12-11T00:00:00Z".into();
        old_missing.structured_outcome = Some(serde_json::json!({"response_preview": "legacy"}));
        let mut newer_pass = mk_item("ITM-CUR", "TSK-CHAT", TaskItemStatus::SessionIdle);
        newer_pass.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        newer_pass.updated_at = "2026-12-12T03:00:00Z".into();
        newer_pass.structured_outcome = Some(serde_json::json!({"ok": true}));
        newer_pass.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-CHAT".into()),
            goal_alignment: Some("PASS".into()),
            ..Default::default()
        });
        let mut lvl_b = HarvestAuditLevel::Healthy;
        let chk_b = super::evaluate_outcome_integrity_check(
            &[old_missing.clone(), newer_pass],
            false,
            &mut lvl_b,
        );
        assert_eq!(lvl_b, HarvestAuditLevel::Healthy);
        assert_eq!(chk_b.status, "OK");

        // Case C: legacy missing TurnHarvest (with structured_outcome) emits INFO without escalating level
        let mut lvl_c = HarvestAuditLevel::Healthy;
        let chk_c = super::evaluate_outcome_integrity_check(&[old_missing], false, &mut lvl_c);
        assert_eq!(lvl_c, HarvestAuditLevel::Healthy);
        assert_eq!(chk_c.status, "INFO");

        // Case D: P2/INFO open_items do not trigger WARN when p2_as_info=true
        let mut p2_only = mk_item("ITM-P2", "TSK-CHAT", TaskItemStatus::SessionIdle);
        p2_only.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        p2_only.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-CHAT".into()),
            goal_alignment: Some("PASS".into()),
            open_items: vec!["[P2] minor formatting nit".into()],
            ..Default::default()
        });
        let mut lvl_d = HarvestAuditLevel::Healthy;
        let chk_d = super::evaluate_outcome_integrity_check(&[p2_only], true, &mut lvl_d);
        assert_eq!(lvl_d, HarvestAuditLevel::Healthy);
        assert_eq!(chk_d.status, "OK");

        // Case D2: Clean PASS + LGTM turn carrying only non-technical approval deferral yields OK,
        // whereas PARTIAL or a technical open_item still escalates to ATTENTION/WARN.
        let mut approval_only = mk_item("ITM-APPROVAL", "TSK-CHAT", TaskItemStatus::SessionIdle);
        approval_only.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        approval_only.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-CHAT".into()),
            goal_alignment: Some("PASS".into()),
            review_verdict: Some("LGTM".into()),
            severity_counts: Some(taskflow_proto::ReviewSeverityCounts {
                p0: 0,
                p1: 0,
                p2: 0,
            }),
            open_items: vec!["Await user confirmation before committing/releasing".into()],
            ..Default::default()
        });
        let mut lvl_d2 = HarvestAuditLevel::Healthy;
        let chk_d2 = super::evaluate_outcome_integrity_check(&[approval_only], true, &mut lvl_d2);
        assert_eq!(lvl_d2, HarvestAuditLevel::Healthy);
        assert_eq!(chk_d2.status, "OK");

        let mut tech_gap = mk_item("ITM-TECH", "TSK-CHAT", TaskItemStatus::SessionIdle);
        tech_gap.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        tech_gap.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-CHAT".into()),
            goal_alignment: Some("PARTIAL".into()),
            open_items: vec!["Await user confirmation before committing/releasing".into()],
            ..Default::default()
        });
        let mut lvl_d3 = HarvestAuditLevel::Healthy;
        let chk_d3 = super::evaluate_outcome_integrity_check(&[tech_gap], true, &mut lvl_d3);
        assert_eq!(lvl_d3, HarvestAuditLevel::Attention);
        assert_eq!(chk_d3.status, "WARN");

        // P1-5: INTENTIONAL_CHANGE or None goal_alignment with NEEDS_FIX / BLOCKED / P0-P1 escalates
        let mut ic_needs_fix = mk_item("ITM-IC-FIX", "TSK-CHAT", TaskItemStatus::SessionIdle);
        ic_needs_fix.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        ic_needs_fix.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-CHAT".into()),
            goal_alignment: Some("INTENTIONAL_CHANGE".into()),
            review_verdict: Some("NEEDS_FIX".into()),
            ..Default::default()
        });
        let mut lvl_ic = HarvestAuditLevel::Healthy;
        let chk_ic = super::evaluate_outcome_integrity_check(&[ic_needs_fix], true, &mut lvl_ic);
        assert_eq!(lvl_ic, HarvestAuditLevel::Attention);
        assert_eq!(chk_ic.status, "WARN");

        let mut none_needs_fix = mk_item("ITM-NONE-FIX", "TSK-CHAT", TaskItemStatus::SessionIdle);
        none_needs_fix.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        none_needs_fix.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-CHAT".into()),
            goal_alignment: None,
            review_verdict: Some("NEEDS_FIX".into()),
            ..Default::default()
        });
        let mut lvl_nf = HarvestAuditLevel::Healthy;
        let chk_nf = super::evaluate_outcome_integrity_check(&[none_needs_fix], true, &mut lvl_nf);
        assert_eq!(lvl_nf, HarvestAuditLevel::Attention);
        assert_eq!(chk_nf.status, "WARN");

        // Completed drafts whose OWN item/harvest produced data changes and lack bound commit/tag
        // surface non-escalating INFO; doc-only completed drafts whose data SHA never advanced
        // are NOT flagged when later unrelated commits move workspace HEAD. Once bound, clears to OK.
        let mut items_with_data = items.clone();
        if let Some(done_it) = items_with_data
            .iter_mut()
            .find(|it| it.item_id == "ITM-DONE")
        {
            done_it.structured_outcome = Some(serde_json::json!({"data_repo_head_sha": "def5678"}));
        }
        let mut doc_it = mk_item("ITM-DOC", "TSK-DOC", TaskItemStatus::Completed);
        doc_it.structured_outcome = Some(serde_json::json!({"data_repo_head_sha": "abc1234"}));
        items_with_data.push(doc_it);
        let mut completed_doc_only = mk_draft(
            "DRF-COMP-DOC",
            Some("ITM-DOC"),
            Some("TSK-DOC"),
            Some("abc1234"),
            None,
            None,
        );
        completed_doc_only.status = taskflow_proto::DraftStatus::Completed;

        let mut completed_unsynced = mk_draft(
            "DRF-COMP-1",
            Some("ITM-DONE"),
            Some("TSK-2"),
            Some("abc1234"),
            None,
            None,
        );
        completed_unsynced.status = taskflow_proto::DraftStatus::Completed;
        let mut lvl_d = HarvestAuditLevel::Healthy;
        let (chk_d, pend_d, wait_d, _) = super::evaluate_draft_action_sync_check_with_readonly(
            &[completed_unsynced.clone(), completed_doc_only.clone()],
            &items_with_data,
            &tasks,
            Some("fff9999"),
            &empty_heads,
            false,
            &Default::default(),
            &mut lvl_d,
        );
        assert_eq!(lvl_d, HarvestAuditLevel::Healthy);
        assert_eq!(pend_d, 0);
        assert_eq!(wait_d, 0);
        assert_eq!(chk_d.status, "INFO");
        assert!(chk_d.details.iter().any(|d| d.contains("DRF-COMP-1")));
        assert!(!chk_d.details.iter().any(|d| d.contains("DRF-COMP-DOC")));

        // Coexistence with pending_md_flush reconciles summary count note with details.
        let mut md_flush_draft = completed_doc_only.clone();
        md_flush_draft.draft_id = "DRF-FLUSH-1".into();
        md_flush_draft.delivery_md_pending = true;
        let mut lvl_co = HarvestAuditLevel::Healthy;
        let (chk_co, _, _, _) = super::evaluate_draft_action_sync_check_with_readonly(
            &[completed_unsynced.clone(), md_flush_draft],
            &items_with_data,
            &tasks,
            Some("fff9999"),
            &empty_heads,
            false,
            &Default::default(),
            &mut lvl_co,
        );
        assert_eq!(lvl_co, HarvestAuditLevel::Attention);
        assert!(chk_co.summary.contains("1 个草案待回写 DRAFT.md"));
        assert!(
            chk_co
                .summary
                .contains("另有 1 个已结单草案未绑定交付 Commit/Tag")
        );

        completed_unsynced.delivered_commit_sha = Some("def5678".into());
        completed_unsynced.delivered_release_tag = Some("v0.2.0-rc.54".into());
        let mut lvl_e = HarvestAuditLevel::Healthy;
        let (chk_e, _, _, _) = super::evaluate_draft_action_sync_check_with_readonly(
            &[completed_unsynced],
            &items_with_data,
            &tasks,
            Some("fff9999"),
            &empty_heads,
            false,
            &Default::default(),
            &mut lvl_e,
        );
        assert_eq!(lvl_e, HarvestAuditLevel::Healthy);
        assert_eq!(chk_e.status, "OK");

        // Case E: legacy pre-v2.5 item missing structured_outcome & turn_harvest is superseded by
        // a newer Running multi-turn ACP item OR a newer PARTIAL SessionIdle item (no zombie DRIFT),
        // while standalone or Failed-only successor still escalates to DRIFT.
        let mut legacy_no_outcome =
            mk_item("ITM-LEGACY-NONE", "TSK-MAIN", TaskItemStatus::Completed);
        legacy_no_outcome.step_index = 1;
        legacy_no_outcome.updated_at = "2026-12-14T01:00:00Z".into();

        let mut active_multiturn = mk_item("ITM-ACTIVE", "TSK-MAIN", TaskItemStatus::Running);
        active_multiturn.step_index = 2;
        active_multiturn.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        active_multiturn.updated_at = "2026-12-16T02:00:00Z".into();
        let mut lvl_e1 = HarvestAuditLevel::Healthy;
        let chk_e1 = super::evaluate_outcome_integrity_check(
            &[legacy_no_outcome.clone(), active_multiturn],
            false,
            &mut lvl_e1,
        );
        assert_eq!(lvl_e1, HarvestAuditLevel::Healthy);
        assert_eq!(chk_e1.status, "OK");

        let mut newer_partial = mk_item("ITM-PARTIAL-CUR", "TSK-MAIN", TaskItemStatus::SessionIdle);
        newer_partial.step_index = 2;
        newer_partial.driver_config = Some(serde_json::json!({"session_mode": "MULTI_TURN"}));
        newer_partial.updated_at = "2026-12-16T03:00:00Z".into();
        newer_partial.structured_outcome = Some(serde_json::json!({"ok": true}));
        newer_partial.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-MAIN".into()),
            goal_alignment: Some("PARTIAL".into()),
            open_items: vec!["follow-up review".into()],
            ..Default::default()
        });
        let mut lvl_e2 = HarvestAuditLevel::Healthy;
        let chk_e2 = super::evaluate_outcome_integrity_check(
            &[legacy_no_outcome.clone(), newer_partial],
            false,
            &mut lvl_e2,
        );
        assert_eq!(lvl_e2, HarvestAuditLevel::Attention);
        assert!(chk_e2.details.iter().any(|d| d.contains("ITM-PARTIAL-CUR")));
        assert!(!chk_e2.details.iter().any(|d| d.contains("ITM-LEGACY-NONE")));

        let mut failed_successor = mk_item("ITM-FAIL-CUR", "TSK-MAIN", TaskItemStatus::Failed);
        failed_successor.step_index = 2;
        failed_successor.updated_at = "2026-12-16T04:00:00Z".into();
        let mut lvl_e3 = HarvestAuditLevel::Healthy;
        let chk_e3 = super::evaluate_outcome_integrity_check(
            &[legacy_no_outcome, failed_successor],
            false,
            &mut lvl_e3,
        );
        assert_eq!(lvl_e3, HarvestAuditLevel::Drift);
        assert!(chk_e3.details.iter().any(|d| d.contains("ITM-LEGACY-NONE")));

        // Case F: RESEARCH_QA completed draft mentioning pre-existing release_tag without advancing
        // commit SHA must NOT be flagged as unsynced delivery, unlike FEATURE/BUGFIX drafts.
        let mut research_it = mk_item("ITM-RES-QA", "TSK-RES", TaskItemStatus::Completed);
        research_it.structured_outcome = Some(serde_json::json!({"data_repo_head_sha": "b0f2b67"}));
        research_it.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-RES".into()),
            goal_alignment: Some("PASS".into()),
            change_kind: Some(taskflow_proto::TurnChangeKind::ResearchQa),
            deliverables: taskflow_proto::TurnHarvestDeliverables {
                data_repo_commit: Some("b0f2b67".into()),
                release_tag: Some("v0.2.0-rc.71".into()),
                ..Default::default()
            },
            ..Default::default()
        });
        let mut completed_research_draft = mk_draft(
            "DRF-RES-QA",
            Some("ITM-RES-QA"),
            Some("TSK-RES"),
            Some("b0f2b67"),
            None,
            None,
        );
        completed_research_draft.status = taskflow_proto::DraftStatus::Completed;
        let empty_ro = std::collections::HashSet::new();
        assert!(!super::completed_draft_has_unsynced_own_data_delivery(
            &completed_research_draft,
            std::slice::from_ref(&research_it),
            &empty_ro,
        ));
        research_it.turn_harvest.as_mut().unwrap().change_kind =
            Some(taskflow_proto::TurnChangeKind::Feature);
        assert!(super::completed_draft_has_unsynced_own_data_delivery(
            &completed_research_draft,
            &[research_it],
            &empty_ro,
        ));

        // Option A hardening: short SHA prefix matching 40-char baseline, Command/no-harvest
        // non-superseding, placeholder/prior-echo release tags, and AcpTurn item isolation.
        let mut short_prefix_it = mk_item("ITM-PREF", "TSK-PREF", TaskItemStatus::Completed);
        short_prefix_it.structured_outcome = Some(serde_json::json!({
            "data_repo_head_sha": "abcdef1",
            "data_repos_snapshot": [{"repo_id": "default", "head_sha": "abcdef1234567890abcdef1234567890abcdef12"}]
        }));
        let mut short_prefix_draft = mk_draft(
            "DRF-PREF",
            Some("ITM-PREF"),
            Some("TSK-PREF"),
            Some("abcdef1234567890abcdef1234567890abcdef12"),
            None,
            None,
        );
        short_prefix_draft.status = taskflow_proto::DraftStatus::Completed;
        assert!(
            !super::completed_draft_has_unsynced_own_data_delivery(
                &short_prefix_draft,
                &[short_prefix_it],
                &empty_ro,
            ),
            "7-char short SHA matching 40-char baseline and empty-heads snapshot must NOT trigger false unsynced delivery"
        );

        let mut placeholder_tag_it = mk_item("ITM-PL", "TSK-PL", TaskItemStatus::Completed);
        placeholder_tag_it.turn_harvest = Some(TurnHarvestRecord {
            scope: Some("TSK-PL".into()),
            goal_alignment: Some("PASS".into()),
            change_kind: Some(taskflow_proto::TurnChangeKind::Feature),
            deliverables: taskflow_proto::TurnHarvestDeliverables {
                release_tag: Some("unreleased (no tag)".into()),
                ..Default::default()
            },
            ..Default::default()
        });
        let mut placeholder_tag_draft = mk_draft(
            "DRF-PL",
            Some("ITM-PL"),
            Some("TSK-PL"),
            Some("11112222"),
            None,
            None,
        );
        placeholder_tag_draft.status = taskflow_proto::DraftStatus::Completed;
        assert!(!super::completed_draft_has_unsynced_own_data_delivery(
            &placeholder_tag_draft,
            &[placeholder_tag_it],
            &empty_ro,
        ));

        // Command successor OR AcpAgent successor missing turn_harvest must NOT supersede legacy item.
        let mut legacy2 = mk_item("ITM-LEG-2", "TSK-SUP", TaskItemStatus::Completed);
        legacy2.step_index = 1;
        legacy2.updated_at = "2026-12-14T01:00:00Z".into();
        let mut cmd_succ = mk_item("ITM-CMD-2", "TSK-SUP", TaskItemStatus::Completed);
        cmd_succ.driver_mode = taskflow_proto::ExecutionDriverMode::PtyConsole;
        cmd_succ.step_index = 2;
        cmd_succ.updated_at = "2026-12-16T01:00:00Z".into();
        cmd_succ.turn_harvest = Some(TurnHarvestRecord {
            goal_alignment: Some("PASS".into()),
            ..Default::default()
        });
        let mut lvl_cmd = HarvestAuditLevel::Healthy;
        let chk_cmd = super::evaluate_outcome_integrity_check(
            &[legacy2.clone(), cmd_succ],
            false,
            &mut lvl_cmd,
        );
        assert_eq!(lvl_cmd, HarvestAuditLevel::Drift);
        assert!(chk_cmd.details.iter().any(|d| d.contains("ITM-LEG-2")));

        let mut acp_no_harvest_succ = mk_item("ITM-ACP-NH", "TSK-SUP", TaskItemStatus::Completed);
        acp_no_harvest_succ.step_index = 2;
        acp_no_harvest_succ.structured_outcome = Some(serde_json::json!({"ok": true}));
        acp_no_harvest_succ.updated_at = "2026-12-16T02:00:00Z".into();
        let mut lvl_nh = HarvestAuditLevel::Healthy;
        let chk_nh = super::evaluate_outcome_integrity_check(
            &[legacy2, acp_no_harvest_succ.clone()],
            false,
            &mut lvl_nh,
        );
        assert_eq!(lvl_nh, HarvestAuditLevel::Drift);
        assert!(chk_nh.details.iter().any(|d| d.contains("ITM-LEG-2")));
        let mut lvl_nh_only = HarvestAuditLevel::Healthy;
        let chk_nh_only = super::evaluate_outcome_integrity_check(
            &[acp_no_harvest_succ],
            false,
            &mut lvl_nh_only,
        );
        assert_eq!(lvl_nh_only, HarvestAuditLevel::Healthy);
        assert_eq!(chk_nh_only.status, "INFO");
        assert!(chk_nh_only.details.iter().any(|d| d.contains("ITM-ACP-NH")));
    }

    #[test]
    fn recoverable_send_turn_conflict_matches_expected_reasons() {
        assert!(super::is_recoverable_send_turn_conflict(
            "active item ITM-92768CA0 does not match expected item ITM-F8C2B00A"
        ));
        assert!(super::is_recoverable_send_turn_conflict(
            "workspace WS-1 has no active MultiTurn ACP item"
        ));
        assert!(super::is_recoverable_send_turn_conflict(
            "workspace WS-1 is not currently hosted on node n1"
        ));
        assert!(super::is_recoverable_send_turn_conflict(
            "active item ITM-1 is not ACP_AGENT"
        ));

        assert!(!super::is_recoverable_send_turn_conflict(
            "workspace WS-1 already has a turn running"
        ));
        assert!(!super::is_recoverable_send_turn_conflict(
            "workspace WS-1 is paused or quiescing"
        ));
        assert!(!super::is_recoverable_send_turn_conflict(
            "epoch/token mismatch"
        ));
    }

    #[test]
    fn turn_busy_race_conflict_matches_review_eval_and_barrier() {
        assert!(super::is_turn_busy_race_conflict(
            "review evaluation or barrier active; retry or queue"
        ));
        assert!(super::is_turn_busy_race_conflict(
            "workspace WS-1 has Review Evaluation in flight"
        ));
        assert!(super::is_turn_busy_race_conflict(
            "Review BARRIER ACTIVE on WS-1"
        ));
        for msg in [
            "workspace WS-1 is draining pending SessionIdle data archive",
            "workspace WS-1 is finalizing checkpoint commit for item ITM-1",
            "workspace WS-1 timed out waiting for prior checkpoint commit",
            "workspace WS-1 timed out waiting for checkpoint commit lock",
        ] {
            assert!(super::is_transient_checkpoint_or_archive_conflict(msg));
            assert!(super::is_turn_busy_race_conflict(msg));
        }
        assert!(!super::is_transient_checkpoint_or_archive_conflict(
            "epoch/token mismatch"
        ));
        assert!(!super::is_transient_checkpoint_or_archive_conflict(
            "workspace WS-1 is paused or quiescing"
        ));
        assert!(!super::is_turn_busy_race_conflict("epoch/token mismatch"));
        assert!(!super::is_turn_busy_race_conflict(
            "workspace WS-1 is paused or quiescing"
        ));
    }

    #[test]
    fn workspace_input_and_dispatch_next_hub_wait_timeouts_match_agent_budgets() {
        use std::time::Duration;
        use taskflow_proto::WorkspaceInputPayload;

        assert_eq!(
            super::workspace_input_hub_wait_timeout(&WorkspaceInputPayload::SendTurn {
                session_key: "main".into(),
                item_id: None,
                prompt: "hi".into(),
                model: None,
                thought_level: None,
                attachments: Vec::new(),
                system_context: None,
                turn_id: None,
                guard_auto_fix: None,
                review_auto_fix: None,
            }),
            Duration::from_secs(30)
        );
        assert_eq!(
            super::workspace_input_hub_wait_timeout(&WorkspaceInputPayload::CloseSession {
                session_key: "sub-1".into(),
                purge: false,
                reclaim_record: None,
            }),
            Duration::from_secs(30)
        );
        assert_eq!(
            super::workspace_input_hub_wait_timeout(&WorkspaceInputPayload::CompleteSessionTurn {
                session_key: "main".into(),
                item_id: "ITM-1".into(),
            }),
            Duration::from_secs(30)
        );
        assert_eq!(
            super::workspace_input_hub_wait_timeout(&WorkspaceInputPayload::AppendTurn {
                session_key: "main".into(),
                item_id: None,
                prompt: "more".into(),
                attachments: Vec::new(),
                turn_id: None,
                allow_review_context: false,
                review_cycle_id: None,
            }),
            Duration::from_secs(22)
        );
        assert_eq!(
            super::workspace_input_hub_wait_timeout(&WorkspaceInputPayload::Interrupt {
                item_id: None,
            }),
            Duration::from_secs(15)
        );
        assert_eq!(
            super::workspace_input_hub_wait_timeout(&WorkspaceInputPayload::RawStdin {
                item_id: "ITM-1".into(),
                input_text: "y".into(),
                append_newline: true,
                close_stdin_eof: false,
            }),
            Duration::from_secs(15)
        );
        assert_eq!(
            super::DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT,
            Duration::from_secs(35)
        );
        assert!(super::DISPATCH_NEXT_QUEUED_TURN_HUB_WAIT_TIMEOUT > Duration::from_secs(30));
    }

    #[test]
    fn build_pds_rollback_gov_guard_handles_pds_toggle_auto_review_and_concurrent_bump() {
        use taskflow_proto::{AutoReviewMode, ProcessDataStoreConfig, WorkspaceAutoReviewOverride};
        use taskflow_storage::GovernanceRevRollbackGuard;

        let pds_enabled = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: "https://example.com/repo.git".into(),
            base_ref: "master".into(),
            ..Default::default()
        };
        let pds_enabled_new_url = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: "https://example.com/repo-v2.git".into(),
            base_ref: "master".into(),
            ..Default::default()
        };
        let auto_review_on = WorkspaceAutoReviewOverride {
            auto_review_mode: Some(AutoReviewMode::Adaptive),
            ..Default::default()
        };

        // 1. pds_enabled_changed == false (URL change while enabled), even with concurrent bump.
        assert_eq!(
            super::build_pds_rollback_gov_guard(
                Some(&pds_enabled),
                Some(&pds_enabled_new_url),
                None,
                None,
                5,
                6,
            ),
            None
        );

        // 2. Normal PDS toggle with matching +1 bump and unchanged auto_review_override.
        assert_eq!(
            super::build_pds_rollback_gov_guard(None, Some(&pds_enabled), None, None, 5, 6),
            Some(GovernanceRevRollbackGuard {
                pds_enabled_changed: true,
                expected_bumped_rev: 6,
                prev_rev: 5,
                allow_revert_to_prev: true,
            })
        );

        // 3. Combined PDS toggle + auto_review_override change -> must NOT allow revert.
        assert_eq!(
            super::build_pds_rollback_gov_guard(
                None,
                Some(&pds_enabled),
                None,
                Some(&auto_review_on),
                5,
                6,
            ),
            Some(GovernanceRevRollbackGuard {
                pds_enabled_changed: true,
                expected_bumped_rev: 6,
                prev_rev: 5,
                allow_revert_to_prev: false,
            })
        );

        // 4. Concurrent pre-patch bump (5 -> 7) -> must NOT allow revert.
        assert_eq!(
            super::build_pds_rollback_gov_guard(None, Some(&pds_enabled), None, None, 5, 7),
            Some(GovernanceRevRollbackGuard {
                pds_enabled_changed: true,
                expected_bumped_rev: 7,
                prev_rev: 5,
                allow_revert_to_prev: false,
            })
        );

        // 5. No active governance at patch time (0 -> 0) -> must NOT allow revert.
        assert_eq!(
            super::build_pds_rollback_gov_guard(None, Some(&pds_enabled), None, None, 0, 0),
            Some(GovernanceRevRollbackGuard {
                pds_enabled_changed: true,
                expected_bumped_rev: 0,
                prev_rev: 0,
                allow_revert_to_prev: false,
            })
        );
    }

    #[test]
    fn merge_data_repo_op_results_maintains_archive_warning_consistently() {
        use taskflow_proto::{
            DataRepoRuntimeState, DataStoreLayoutMode, ProcessDataStoreConfig, WorkspaceStatus,
        };
        let mk_res = |repo_id: &str,
                      status: &str,
                      pushed: bool,
                      updated: bool,
                      dirty: u32,
                      ahead: u32,
                      behind: u32,
                      msg: Option<&str>| {
            taskflow_proto::DataRepoOpResult {
                repo_id: repo_id.into(),
                mount_path: repo_id.into(),
                branch: "master".into(),
                head_commit_sha: "a".repeat(40),
                status: status.into(),
                updated,
                pushed_changes: pushed,
                dirty_count: dirty,
                ahead_count: ahead,
                behind_count: behind,
                message: msg.map(str::to_string),
            }
        };
        let mk_st = |repo_id: &str, warn: Option<&str>, dirty: u32| DataRepoRuntimeState {
            repo_id: repo_id.into(),
            mount_path: repo_id.into(),
            branch: Some("master".into()),
            head_sha: Some("1".repeat(40)),
            dirty_count: dirty,
            disk_used_mb: 5,
            archive_warning: warn.map(str::to_string),
        };
        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![],
            ..Default::default()
        };
        let mut ws = taskflow_proto::Workspace {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-OP-WARN".into(),
            name: "op warn test".into(),
            work_dir: "WS-OP-WARN".into(),
            owner_group: "core".into(),
            common_goal: "goal".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Idle,
            assigned_node_id: Some("node-1".into()),
            current_epoch: 1,
            instance_token: None,
            context_revision: 1,
            head_state_id: None,
            head_commit_sha: None,
            context_digest_sha256: None,
            process_data_store: None,
            active_data_dir: None,
            data_repo_branch: None,
            data_repo_head_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: Vec::new(),
            node_synced_commit_sha: None,
            resource_bundle_digest: None,
            node_synced_resource_digest: None,
            shared_context_digest: None,
            node_synced_shared_context_digest: None,
            default_acp_model: None,
            default_acp_thought_level: None,
            metadata_version: 1,
            context_manifest: None,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: String::new(),
            updated_at: String::new(),
            governance_policy_revision: 0,
            last_reviewed_commits: Default::default(),
            auto_review_override: None,
        };
        ws.data_repos_state = vec![
            mk_st("r-pushed", Some("old"), 2),
            mk_st("r-nochg-clean", Some("old"), 1),
            mk_st("r-nochg-dirty", Some("old"), 1),
            mk_st("r-nochg-ahead", Some("keep-nochg-ahead"), 0),
            mk_st("r-ff", Some("old"), 1),
            mk_st("r-ff-dirty", Some("keep-ff-dirty"), 1),
            mk_st("r-uptodate", Some("old"), 1),
            mk_st("r-uptodate-ahead", Some("keep-uptodate-ahead"), 0),
            mk_st("r-manual-skip", Some("keep-manual"), 0),
            mk_st("r-ro", Some("keep-ro"), 1),
            mk_st("r-fail", None, 0),
        ];
        let (merged, total_dirty) = super::merge_data_repo_op_results_into_states(
            &ws,
            &pds,
            &[
                mk_res("r-pushed", "PUSHED", true, true, 0, 0, 0, None),
                mk_res("r-nochg-clean", "NO_CHANGES", false, false, 0, 0, 0, None),
                mk_res("r-nochg-dirty", "NO_CHANGES", false, false, 2, 0, 0, None),
                mk_res("r-nochg-ahead", "NO_CHANGES", false, false, 0, 1, 0, None),
                mk_res("r-ff", "FAST_FORWARDED", false, true, 0, 0, 0, None),
                mk_res("r-ff-dirty", "FAST_FORWARDED", false, true, 1, 0, 0, None),
                mk_res(
                    "r-uptodate",
                    "ALREADY_UP_TO_DATE",
                    false,
                    false,
                    0,
                    0,
                    0,
                    None,
                ),
                mk_res(
                    "r-uptodate-ahead",
                    "ALREADY_UP_TO_DATE",
                    false,
                    false,
                    0,
                    1,
                    0,
                    None,
                ),
                mk_res(
                    "r-manual-skip",
                    "SKIPPED_MANUAL_PUSH_ONLY",
                    false,
                    false,
                    0,
                    0,
                    0,
                    Some("MANUAL_PUSH_ONLY: skipped push"),
                ),
                mk_res(
                    "r-ro",
                    "SKIPPED_READ_ONLY",
                    false,
                    false,
                    1,
                    0,
                    0,
                    Some("skip"),
                ),
                mk_res(
                    "r-fail",
                    "FAILED",
                    false,
                    false,
                    3,
                    0,
                    0,
                    Some("push rejected"),
                ),
                mk_res("r-new-err", "ERROR", false, false, 1, 0, 0, None),
            ],
        );
        let find = |id: &str| merged.iter().find(|s| s.repo_id == id).unwrap();
        assert_eq!(find("r-pushed").archive_warning, None);
        assert_eq!(find("r-nochg-clean").archive_warning, None);
        assert_eq!(
            find("r-nochg-dirty").archive_warning.as_deref(),
            Some("old")
        );
        assert_eq!(
            find("r-nochg-ahead").archive_warning.as_deref(),
            Some("keep-nochg-ahead")
        );
        assert_eq!(find("r-ff").archive_warning, None);
        assert_eq!(
            find("r-ff-dirty").archive_warning.as_deref(),
            Some("keep-ff-dirty")
        );
        assert_eq!(find("r-uptodate").archive_warning, None);
        assert_eq!(
            find("r-uptodate-ahead").archive_warning.as_deref(),
            Some("keep-uptodate-ahead")
        );
        assert_eq!(
            find("r-manual-skip").archive_warning.as_deref(),
            Some("keep-manual")
        );
        assert_eq!(find("r-ro").archive_warning.as_deref(), Some("keep-ro"));
        assert_eq!(
            find("r-fail").archive_warning.as_deref(),
            Some("push rejected")
        );
        assert_eq!(
            find("r-new-err").archive_warning.as_deref(),
            Some("data repo operation failed (ERROR)")
        );
        assert_eq!(total_dirty, 8);
    }

    #[test]
    fn check_append_active_eligibility_reports_archiving_single_turn_idle_reason() {
        use super::check_append_active_eligibility;
        use taskflow_proto::{
            AcpPermissionMode, ExecutionDriverMode, TaskItem, TaskItemStatus, WorkspaceStatus,
        };
        let ws = taskflow_proto::Workspace {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-ARCH".into(),
            name: "Arch WS".into(),
            work_dir: "WS-ARCH".into(),
            owner_group: "dev".into(),
            common_goal: "goal".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Idle,
            assigned_node_id: Some("n-1".into()),
            current_epoch: 1,
            instance_token: Some("tok-1".into()),
            context_revision: 1,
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
            default_acp_model: None,
            default_acp_thought_level: None,
            active_task_id: Some("TSK-1".into()),
            active_item_id: Some("ITM-SINGLE".into()),
            pending_interaction: None,
            last_error: None,
            runtime_seq: 10,
            metadata_version: 1,
            context_manifest: None,
            governance_policy_revision: 0,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            last_reviewed_commits: Default::default(),
            auto_review_override: None,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: "2026-12-22T00:00:00Z".into(),
            updated_at: "2026-12-22T00:00:00Z".into(),
        };
        let item = TaskItem {
            item_id: "ITM-SINGLE".into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-ARCH".into(),
            step_index: 1,
            depends_on: vec![],
            name: "Single Turn".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(serde_json::json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "SINGLE_TURN",
                "prompt": "work",
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
            status: TaskItemStatus::SessionIdle,
            progress_pct: 99,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-22T00:00:00Z".into(),
            completed_at: None,
        };
        let promoted = taskflow_proto::WorkspaceQueuedTurn {
            queue_id: "QTN-1".into(),
            workspace_id: "WS-ARCH".into(),
            session_key: "main".into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "continue".into(),
            model: None,
            thought_level: None,
            target_node_id: None,
            attachments: vec![],
            idempotency_key: None,
            urgent: true,
            sort_order: -10,
            status: taskflow_proto::WorkspaceQueuedTurnStatus::Queued,
            last_error: None,
            created_at: "2026-12-22T00:00:00Z".into(),
            updated_at: "2026-12-22T00:00:00Z".into(),
        };
        let err = check_append_active_eligibility(&ws, Some(&item), &promoted, None).unwrap_err();
        assert!(
            err.contains("正在等待状态提交与归档收尾（99%）"),
            "unexpected fallback reason: {err}"
        );
    }

    #[test]
    fn check_append_active_eligibility_allows_main_single_turn_and_blocks_isolated_or_automated() {
        use super::{
            NormalizedWorkspaceTurnParams, check_append_active_eligibility,
            check_append_active_eligibility_for_submit,
        };
        use taskflow_proto::{
            AcpPermissionMode, ExecutionDriverMode, SubmitWorkspaceTurnRequest, TaskItem,
            TaskItemStatus, Workspace, WorkspaceStatus,
        };

        let ws = Workspace {
            default_acp_profile: Some("agy".into()),
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-ST-APPEND".into(),
            name: "SingleTurn Append".into(),
            work_dir: "WS-ST-APPEND".into(),
            owner_group: "qa".into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Active,
            assigned_node_id: Some("node-a".into()),
            current_epoch: 1,
            instance_token: Some("tok-1".into()),
            context_revision: 1,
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
            default_acp_model: None,
            default_acp_thought_level: None,
            active_task_id: Some("TSK-1".into()),
            active_item_id: Some("ITM-ST".into()),
            pending_interaction: None,
            last_error: None,
            runtime_seq: 1,
            metadata_version: 1,
            context_manifest: None,
            governance_policy_revision: 0,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            last_reviewed_commits: Default::default(),
            auto_review_override: None,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: "2026-12-28T00:00:00Z".into(),
            updated_at: "2026-12-28T00:00:00Z".into(),
        };
        let mk_item = |driver_cfg: serde_json::Value| TaskItem {
            item_id: "ITM-ST".into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-ST-APPEND".into(),
            step_index: 1,
            depends_on: vec![],
            name: "Single Turn".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(driver_cfg),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
            status: TaskItemStatus::Running,
            progress_pct: 50,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-28T00:00:00Z".into(),
            completed_at: None,
        };
        let mk_promoted = |session_key: &str| taskflow_proto::WorkspaceQueuedTurn {
            queue_id: "QTN-ST".into(),
            workspace_id: "WS-ST-APPEND".into(),
            session_key: session_key.into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "follow-up".into(),
            model: None,
            thought_level: None,
            target_node_id: None,
            attachments: vec![],
            idempotency_key: None,
            urgent: false,
            sort_order: 1,
            status: taskflow_proto::WorkspaceQueuedTurnStatus::Queued,
            last_error: None,
            created_at: "2026-12-28T00:00:00Z".into(),
            updated_at: "2026-12-28T00:00:00Z".into(),
        };

        let main_item = mk_item(serde_json::json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": "SINGLE_TURN",
            "prompt": "work",
        }));
        let main_promoted = mk_promoted("main");
        assert!(
            check_append_active_eligibility(&ws, Some(&main_item), &main_promoted, None).is_ok(),
            "normal main SINGLE_TURN must allow queued promote APPEND_ACTIVE"
        );
        let submit_params = NormalizedWorkspaceTurnParams {
            session_key: "main".into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt_trimmed: "follow-up".into(),
            req_model: None,
            req_thought_level: None,
            attachments: vec![],
            initial_ws: ws.clone(),
        };
        let submit_req = SubmitWorkspaceTurnRequest {
            prompt: "follow-up".into(),
            session_key: Some("main".into()),
            agent_profile: Some("agy".into()),
            append_if_active: true,
            ..Default::default()
        };
        assert!(
            check_append_active_eligibility_for_submit(
                &ws,
                &main_item,
                &submit_params,
                &submit_req
            )
            .is_ok(),
            "normal main SINGLE_TURN must allow submit append_if_active"
        );

        for iso_sk in ["draft-abc123", "sub-001"] {
            let iso_item = mk_item(serde_json::json!({
                "agent_profile": "agy",
                "session_key": iso_sk,
                "session_mode": "SINGLE_TURN",
                "prompt": "isolated",
            }));
            let iso_promoted = mk_promoted(iso_sk);
            let err = check_append_active_eligibility(&ws, Some(&iso_item), &iso_promoted, None)
                .unwrap_err();
            assert!(
                err.contains("隔离单轮任务"),
                "isolated {iso_sk} SINGLE_TURN must be blocked, got: {err}"
            );
        }

        let guard_item = mk_item(serde_json::json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": "SINGLE_TURN",
            "prompt": "autofix",
            "guard_auto_fix": { "round": 1, "max_rounds": 2, "failed_rule_ids": ["rust-fmt"] },
        }));
        assert!(
            check_append_active_eligibility(&ws, Some(&guard_item), &main_promoted, None)
                .unwrap_err()
                .contains("门禁修复")
        );

        let turn_id_item = mk_item(serde_json::json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": "SINGLE_TURN",
            "prompt": "reclaim",
            "turn_id": "TRN-1",
        }));
        assert!(
            check_append_active_eligibility(&ws, Some(&turn_id_item), &main_promoted, None)
                .unwrap_err()
                .contains("自动化子会话验收/回收")
        );

        let raf_item = mk_item(serde_json::json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": "SINGLE_TURN",
            "prompt": "review fix",
            "review_auto_fix": { "cycle_id": "RCY-1", "round": 1, "max_rounds": 2 },
        }));
        assert!(
            check_append_active_eligibility(&ws, Some(&raf_item), &main_promoted, None)
                .unwrap_err()
                .contains("自动评审收口轮")
        );

        let blocking_cycle = taskflow_proto::WorkspaceReviewCycle {
            cycle_id: "RCY-BLK".into(),
            workspace_id: "WS-ST-APPEND".into(),
            source_kind: taskflow_proto::WorkspaceReviewSourceKind::WorkTask,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-ST".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: taskflow_proto::WorkspaceReviewCycleStatus::Reviewing,
            trigger_tier: taskflow_proto::ReviewTriggerTier::Tier1,
            trigger_reasons: vec![],
            review_base_commits: Default::default(),
            review_target_commits: Default::default(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: None,
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 2,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 3,
            last_verdict: None,
            last_p0_count: 0,
            last_p1_count: 0,
            last_p2_count: 0,
            initial_p0_count: 0,
            initial_p1_count: 0,
            initial_p2_count: 0,
            round_metrics: vec![],
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-28T00:00:00Z".into(),
            updated_at: "2026-12-28T00:00:00Z".into(),
            finished_at: None,
        };
        assert!(
            check_append_active_eligibility(
                &ws,
                Some(&main_item),
                &main_promoted,
                Some(&blocking_cycle),
            )
            .unwrap_err()
            .contains("自动评审事务屏障保护期")
        );
    }

    #[tokio::test]
    async fn prepare_workspace_turn_preflight_heals_orphaned_single_turn_session_idle() {
        use super::{
            AgentTransport, TaskFlowRepo, find_blocking_item_healing_orphaned_single_turn,
            prepare_workspace_turn_preflight,
        };
        use taskflow_proto::{
            CommitReason, CommitWorkspaceStateRequest, CreateNodeRequest, CreateTaskItemRequest,
            CreateWorkTaskRequest, CreateWorkspaceRequest, ExecutionDriverMode, GitRepoSource,
            HostInfo, InteractionTimeoutPolicy, MigrateWorkspaceRequest, MigrationMode,
            MigrationPhase, ReportWorkspaceStatusRequest, SubmitWorkspaceTurnRequest,
            TaskItemStatus, TaskPriority, WorkspaceRetentionPolicy, WorkspaceStatus,
        };

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected("tok".into());
        repo.upsert_node(CreateNodeRequest {
            node_id: Some("n-pre".into()),
            name: "n-pre".into(),
            endpoint: "sim://n-pre".into(),
            zone: "AZ-1".into(),
            capability_tags: vec!["acp:agy".into()],
            max_slots: 8,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo::default()),
        })
        .await
        .unwrap();
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("WS-PRE-HEAL".into()),
                    name: "Preflight Heal".into(),
                    owner_group: "dev".into(),
                    common_goal: "test".into(),
                    retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "main".into(),
                    },
                    default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 256,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: Some("n-pre".into()),
                    work_dir: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();
        let ord = repo
            .create_migration_order(
                &ws.workspace_id,
                &MigrateWorkspaceRequest {
                    target_node_id: Some("n-pre".into()),
                    mode: MigrationMode::ColdTakeover,
                    operator: "test".into(),
                    reason: "bind".into(),
                    force_takeover: false,
                },
            )
            .await
            .unwrap();
        let (ws, _) = repo
            .atomic_handover_epoch(
                &ws.workspace_id,
                &ord.order_id,
                Some("n-pre"),
                WorkspaceStatus::Idle,
            )
            .await
            .unwrap();
        repo.update_migration_phase(
            &ord.order_id,
            MigrationPhase::Succeeded,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let tok = ws.instance_token.clone().unwrap();
        let task = repo
            .create_work_task(
                &ws.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "Draft Tasks".into(),
                    goal_description: "test".into(),
                    priority: TaskPriority::P2,
                    task_params: serde_json::json!({}),
                },
            )
            .await
            .unwrap();
        let mk_orphan = |id: &str, step: u32| CreateTaskItemRequest {
            item_id: Some(id.into()),
            step_index: Some(step),
            depends_on: vec![],
            name: id.into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(serde_json::json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "SINGLE_TURN",
                "prompt": "work",
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
        };

        // Case 1: direct helper heals orphan and returns None.
        let it1 = repo
            .create_task_item(&ws.workspace_id, &task.task_id, mk_orphan("ITM-PRE-1", 1))
            .await
            .unwrap();
        repo.report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Idle),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(it1.item_id.clone()),
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                pending_interaction: None,
                clear_pending_interaction: true,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 1,
                pre_checkpoint: true,
            },
        )
        .await
        .unwrap();
        repo.commit_authoritative_state_with_item_applied(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: 1,
                instance_token: tok.clone(),
                git_branch: "main".into(),
                git_commit_sha: "a".repeat(40),
                context_digest_sha256: "b".repeat(64),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(it1.item_id.clone()),
                active_item_cursor: serde_json::json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("n-pre".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: None,
                item_progress_pct: None,
                structured_outcome: None,
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 2,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: vec![],
                turn_telemetry: None,
                diagnostic_snapshot: None,
                data_repo_export_snapshots: Vec::new(),
            },
        )
        .await
        .unwrap();
        let mut ws_mut = repo.get_workspace(&ws.workspace_id).await.unwrap();
        assert_eq!(
            repo.get_task_item(&it1.item_id).await.unwrap().status,
            TaskItemStatus::SessionIdle
        );
        let blocking =
            find_blocking_item_healing_orphaned_single_turn(&repo, &ws.workspace_id, &mut ws_mut)
                .await
                .unwrap();
        assert!(blocking.is_none());
        let it1_after = repo.get_task_item(&it1.item_id).await.unwrap();
        assert_eq!(it1_after.status, TaskItemStatus::Completed);
        assert_eq!(it1_after.progress_pct, 100);

        // Case 2: prepare_workspace_turn_preflight heals orphan instead of returning 409.
        let it2 = repo
            .create_task_item(&ws.workspace_id, &task.task_id, mk_orphan("ITM-PRE-2", 2))
            .await
            .unwrap();
        repo.report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Idle),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(it2.item_id.clone()),
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                pending_interaction: None,
                clear_pending_interaction: true,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 3,
                pre_checkpoint: true,
            },
        )
        .await
        .unwrap();
        repo.commit_authoritative_state_with_item_applied(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: 2,
                instance_token: tok,
                git_branch: "main".into(),
                git_commit_sha: "c".repeat(40),
                context_digest_sha256: "d".repeat(64),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(it2.item_id.clone()),
                active_item_cursor: serde_json::json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("n-pre".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: None,
                item_progress_pct: None,
                structured_outcome: None,
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 4,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: vec![],
                turn_telemetry: None,
                diagnostic_snapshot: None,
                data_repo_export_snapshots: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            repo.get_task_item(&it2.item_id).await.unwrap().status,
            TaskItemStatus::SessionIdle
        );
        let pre = prepare_workspace_turn_preflight(
            &repo,
            &transport,
            &ws.workspace_id,
            &SubmitWorkspaceTurnRequest {
                prompt: "draft dispatch".into(),
                session_key: Some("main".into()),
                ..Default::default()
            },
        )
        .await;
        if let Err(err) = pre {
            panic!("preflight must heal orphan: {}", err.0);
        }
        let it2_after = repo.get_task_item(&it2.item_id).await.unwrap();
        assert_eq!(it2_after.status, TaskItemStatus::Completed);
        assert_eq!(it2_after.progress_pct, 100);
    }

    #[test]
    fn compact_workspace_detail_items_pins_idle_and_exemption_and_slims_terminal_payloads() {
        use super::COMPACT_FIELD_MAX_BYTES;
        use serde_json::Value;
        use taskflow_proto::{
            ExecutionDriverMode, GitRepoSource, InteractionTimeoutPolicy, TaskItem, TaskItemStatus,
            TaskPriority, Workspace, WorkspaceRetentionPolicy, WorkspaceStatus,
        };
        let mk_item = |id: &str,
                       status: TaskItemStatus,
                       updated_at: &str,
                       sk: &str,
                       prompt_len: usize,
                       outcome: Option<Value>| {
            TaskItem {
                item_id: id.into(),
                task_id: "TSK-1".into(),
                workspace_id: "WS-COMPACT".into(),
                step_index: 1,
                depends_on: vec![],
                name: id.into(),
                exec_type: "ACP_REVIEW".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(serde_json::json!({
                    "session_key": sk,
                    "on_demand_pty": false,
                    "prompt": "中".repeat(prompt_len),
                })),
                exec_command: "长".repeat(prompt_len),
                quiesce_hook_cmd: None,
                env_overrides: std::collections::BTreeMap::new(),
                resumable: true,
                cross_platform: true,
                status,
                progress_pct: 100,
                structured_outcome: outcome,
                turn_harvest: None,
                guard_runs: vec![],
                outcome_acknowledged_at: None,
                superseded_by_item_id: None,
                outcome_ack_note: None,
                last_error: None,
                started_at: None,
                updated_at: updated_at.into(),
                completed_at: None,
            }
        };
        let ws = Workspace {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-COMPACT".into(),
            name: "Compact".into(),
            work_dir: "WS-COMPACT".into(),
            owner_group: "default".into(),
            common_goal: "goal".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 1024,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Idle,
            assigned_node_id: None,
            current_epoch: 0,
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
            last_reviewed_commits: std::collections::BTreeMap::new(),
            auto_review_override: None,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: "2026-12-01T00:00:00Z".into(),
            updated_at: "2026-12-01T00:00:00Z".into(),
        };

        let big_outcome = serde_json::json!({
            "review_exemption": { "reason": "docs-only" },
            "summary": "ok",
            "status": "PASSED",
            "session_key": "main",
            "turn_count": 7,
            "response_preview": "回".repeat(400),
            "huge_blob": "x".repeat(6000),
            "guard_runs": [{ "rule_id": "g1", "output_tail_redacted": "日".repeat(400) }],
        });
        let mut queued_item = mk_item(
            "ITM-QUEUED",
            TaskItemStatus::Ready,
            "2026-12-22T00:00:00Z",
            "main",
            400,
            None,
        );
        queued_item.depends_on = vec!["ITM-DEP-OLD".into()];
        let items = vec![
            mk_item(
                "ITM-DEP-OLD",
                TaskItemStatus::Completed,
                "2026-11-20T00:00:00Z",
                "main",
                400,
                None,
            ),
            mk_item(
                "ITM-IDLE",
                TaskItemStatus::SessionIdle,
                "2026-12-01T00:00:00Z",
                "main",
                400,
                None,
            ),
            mk_item(
                "ITM-EXEMPT",
                TaskItemStatus::Completed,
                "2026-12-02T00:00:00Z",
                "main",
                400,
                Some(big_outcome),
            ),
            mk_item(
                "ITM-OLD-1",
                TaskItemStatus::Completed,
                "2026-12-03T00:00:00Z",
                "main",
                400,
                None,
            ),
            mk_item(
                "ITM-OLD-2",
                TaskItemStatus::Skipped,
                "2026-12-04T00:00:00Z",
                "main",
                400,
                None,
            ),
            queued_item,
            mk_item(
                "ITM-NEW",
                TaskItemStatus::Completed,
                "2026-12-23T00:00:00Z",
                "main",
                400,
                None,
            ),
        ];

        let (kept, truncated) = super::compact_workspace_detail_items(
            &ws,
            items,
            &std::collections::BTreeMap::new(),
            None,
            &[],
            1,
        );
        assert!(truncated);
        let ids: Vec<&str> = kept.iter().map(|i| i.item_id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "ITM-DEP-OLD",
                "ITM-IDLE",
                "ITM-EXEMPT",
                "ITM-QUEUED",
                "ITM-NEW"
            ]
        );

        // Pinned terminal dependency is retained and slimmed; non-terminal SessionIdle/Ready stay untouched.
        assert!(kept[0].exec_command.ends_with('…'));
        assert!(kept[0].exec_command.len() <= COMPACT_FIELD_MAX_BYTES + 4);
        assert!(kept[1].exec_command.len() > COMPACT_FIELD_MAX_BYTES);
        assert!(kept[3].exec_command.len() > COMPACT_FIELD_MAX_BYTES);
        // Terminal exempt item keeps review_exemption & compacts huge_blob + prompt safely.
        assert!(kept[2].exec_command.ends_with('…'));
        assert!(kept[2].exec_command.len() <= COMPACT_FIELD_MAX_BYTES + 4);
        assert!(
            kept[2].driver_config.as_ref().unwrap()["prompt"]
                .as_str()
                .unwrap()
                .ends_with('…')
        );
        assert_eq!(
            kept[2].driver_config.as_ref().unwrap()["on_demand_pty"],
            serde_json::json!(false)
        );
        let out = kept[2].structured_outcome.as_ref().unwrap();
        assert_eq!(out["_compacted"], serde_json::json!(true));
        assert_eq!(out["review_exemption"]["reason"], "docs-only");
        assert_eq!(out["session_key"], "main");
        assert_eq!(out["turn_count"], 7);
        assert!(out["response_preview"].as_str().unwrap().ends_with('…'));
        assert!(out["response_preview"].as_str().unwrap().len() <= COMPACT_FIELD_MAX_BYTES + 4);
        assert!(out.get("huge_blob").is_none());
        assert!(
            out["guard_runs"][0]["output_tail_redacted"]
                .as_str()
                .unwrap()
                .ends_with('…')
        );
    }

    #[test]
    fn compact_tool_events_merges_pairs_slims_payloads_and_preserves_guard_progress() {
        use taskflow_proto::{SessionUpdateKind, SessionUpdateRecord};
        let long_out = "中文输出".repeat(600);
        let long_cmd = format!("cargo test {}", "--nocapture ".repeat(40));
        let mk =
            |seq: u64, turn_index: u32, kind: SessionUpdateKind, payload: serde_json::Value| {
                SessionUpdateRecord {
                    seq,
                    workspace_id: "WS-COMPACT".into(),
                    task_id: "TSK-1".into(),
                    item_id: "ITM-1".into(),
                    session_key: "main".into(),
                    turn_index,
                    kind,
                    payload,
                    timestamp: "2026-12-25T00:00:00Z".into(),
                }
            };
        let events = vec![
            // Older turn (T#1): completed pair + intermediate in_progress frame
            mk(
                1,
                1,
                SessionUpdateKind::ToolCall,
                serde_json::json!({
                    "toolCallId": "tc-1",
                    "title": "old read",
                    "kind": "read",
                    "locations": [{"path": "crates/a.rs"}],
                    "rawInput": {"path": "crates/a.rs", "extra_noise": "x".repeat(500)}
                }),
            ),
            mk(
                2,
                1,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({"toolCallId": "tc-1", "status": "in_progress"}),
            ),
            mk(
                3,
                1,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({
                    "toolCallId": "tc-1",
                    "status": "completed",
                    "content": [{"type": "text", "text": long_out}],
                    "rawOutput": {"dup": "should drop"},
                    "guard_progress": [{"rule_id": "rust-fmt", "status": "PASSED"}]
                }),
            ),
            // Recent turn (T#2): failed tool gets larger budget (2048)
            mk(
                4,
                2,
                SessionUpdateKind::ToolCall,
                serde_json::json!({"toolCallId": "tc-2", "title": "fail cmd"}),
            ),
            mk(
                5,
                2,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({
                    "toolCallId": "tc-2",
                    "status": "failed",
                    "rawInput": {"command": long_cmd, "unused": "drop"},
                    "content": long_out
                }),
            ),
            // Latest turn (T#3): recent completed tool gets 1536 budget and inherits rawInput when update carries noise-only keys
            mk(
                6,
                3,
                SessionUpdateKind::ToolCall,
                serde_json::json!({
                    "toolCallId": "tc-3",
                    "title": "recent ok",
                    "rawInput": {"path": "crates/b.rs", "noise": "y".repeat(300)}
                }),
            ),
            mk(
                7,
                3,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({
                    "toolCallId": "tc-3",
                    "status": "completed",
                    "rawInput": {"noise_only": "drop"},
                    "content": long_out
                }),
            ),
            // Diff-only content preserves rawOutput
            mk(
                8,
                3,
                SessionUpdateKind::ToolCall,
                serde_json::json!({"toolCallId": "tc-diff", "title": "edit file"}),
            ),
            mk(
                9,
                3,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({
                    "toolCallId": "tc-diff",
                    "status": "completed",
                    "content": [{"type": "diff", "path": "a.rs", "oldText": "1", "newText": "2"}],
                    "rawOutput": "Applied 1 edit to a.rs"
                }),
            ),
            // Text content + diagnostic rawOutput keeps extra keys and lifts exit_code
            mk(
                10,
                3,
                SessionUpdateKind::ToolCall,
                serde_json::json!({"toolCallId": "tc-sig", "title": "killed cmd"}),
            ),
            mk(
                11,
                3,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({
                    "toolCallId": "tc-sig",
                    "status": "failed",
                    "content": "killed output",
                    "rawOutput": {"output": "dup", "exit_code": 137, "signal": "SIGKILL"}
                }),
            ),
        ];

        let tracked: Vec<super::TrackedHistoryEvent> = events
            .into_iter()
            .map(super::TrackedHistoryEvent::from_record)
            .collect();
        let out_tracked = super::compact_tool_events_for_history(tracked);
        assert_eq!(out_tracked[0].raw_min_seq, Some(1));
        assert_eq!(out_tracked[1].raw_min_seq, Some(4));
        assert_eq!(out_tracked[2].raw_min_seq, Some(6));
        assert_eq!(out_tracked[3].raw_min_seq, Some(8));
        assert_eq!(out_tracked[4].raw_min_seq, Some(10));
        let out: Vec<SessionUpdateRecord> = out_tracked.into_iter().map(|e| e.rec).collect();
        assert_eq!(
            out.len(),
            5,
            "should merge all 5 pairs and drop in_progress"
        );

        // Older turn T#1: merged metadata + guard_progress preserved + 320 budget (opaque rawOutput object without output string kept)
        assert_eq!(out[0].payload["title"], "old read");
        assert_eq!(out[0].payload["kind"], "read");
        assert_eq!(out[0].payload["locations"][0]["path"], "crates/a.rs");
        assert_eq!(out[0].payload["rawInput"]["path"], "crates/a.rs");
        assert!(out[0].payload["rawInput"].get("extra_noise").is_none());
        assert_eq!(out[0].payload["rawOutput"]["dup"], "should drop");
        assert_eq!(out[0].payload["guard_progress"][0]["rule_id"], "rust-fmt");
        let t1_txt = out[0].payload["content"][0]["text"].as_str().unwrap();
        assert!(t1_txt.ends_with("…[compacted]"));
        assert!(t1_txt.chars().count() <= 320 + "…[compacted]".chars().count());

        // Failed tool T#2: 2048 budget + command slimmed to 240
        let t2_cmd = out[1].payload["rawInput"]["command"].as_str().unwrap();
        assert!(t2_cmd.chars().count() <= 241);
        assert!(out[1].payload["rawInput"].get("unused").is_none());
        let t2_txt = out[1].payload["content"].as_str().unwrap();
        assert!(t2_txt.ends_with("…[compacted]"));
        assert!(t2_txt.chars().count() <= 2048 + "…[compacted]".chars().count());

        // Recent completed T#3: 1536 budget and inherited slimmed rawInput from ToolCall despite noise-only keys
        assert_eq!(out[2].payload["rawInput"]["path"], "crates/b.rs");
        assert!(out[2].payload["rawInput"].get("noise").is_none());
        assert!(out[2].payload["rawInput"].get("noise_only").is_none());
        let t3_txt = out[2].payload["content"].as_str().unwrap();
        assert!(t3_txt.ends_with("…[compacted]"));
        assert!(t3_txt.chars().count() <= 1536 + "…[compacted]".chars().count());

        // Diff-only content preserves rawOutput
        assert_eq!(out[3].payload["rawOutput"], "Applied 1 edit to a.rs");

        // Diagnostic rawOutput preserves signal, lifts exit_code, drops duplicate output
        assert_eq!(out[4].payload["exit_code"], 137);
        assert_eq!(out[4].payload["rawOutput"]["signal"], "SIGKILL");
        assert!(out[4].payload["rawOutput"].get("output").is_none());
    }

    #[test]
    fn apply_max_turns_window_drops_leading_turn_zero_for_lossless_pagination() {
        use taskflow_proto::{SessionUpdateKind, SessionUpdateRecord};
        let mk = |seq: u64, turn_index: u32| {
            super::TrackedHistoryEvent::from_record(SessionUpdateRecord {
                seq,
                workspace_id: "WS-WIN".into(),
                task_id: "TSK-1".into(),
                item_id: "ITM-1".into(),
                session_key: "main".into(),
                turn_index,
                kind: SessionUpdateKind::AgentMessageChunk,
                payload: serde_json::json!({"text": format!("s{seq}")}),
                timestamp: "2026-12-25T00:00:00Z".into(),
            })
        };
        let mut events = vec![mk(1, 0), mk(2, 1), mk(3, 2), mk(4, 0), mk(5, 3), mk(6, 4)];
        assert_eq!(
            super::apply_max_turns_window(&mut events, 2),
            (true, Some(3))
        );
        let seqs: Vec<u64> = events.iter().map(|e| e.rec.seq).collect();
        assert_eq!(seqs, vec![4, 5, 6]);
        assert_eq!(events.first().unwrap().raw_min_seq, Some(4));
    }

    #[test]
    fn history_pagination_boundary_coalesced_chunk_and_merged_tool_has_no_duplicates() {
        use taskflow_proto::{SessionUpdateKind, SessionUpdateRecord};
        let mk_line =
            |seq: u64, turn_index: u32, kind: SessionUpdateKind, payload: serde_json::Value| {
                serde_json::to_string(&SessionUpdateRecord {
                    seq,
                    workspace_id: "WS-PAG".into(),
                    task_id: "TSK-1".into(),
                    item_id: format!("ITM-{turn_index}"),
                    session_key: "main".into(),
                    turn_index,
                    kind,
                    payload,
                    timestamp: "2026-12-25T00:00:00Z".into(),
                })
                .unwrap()
            };
        let jsonl = [
            mk_line(
                101,
                1,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t1a"}),
            ),
            mk_line(
                102,
                1,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t1b"}),
            ),
            mk_line(
                103,
                1,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t1c"}),
            ),
            mk_line(
                104,
                2,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t2a"}),
            ),
            mk_line(
                105,
                2,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t2b"}),
            ),
            mk_line(
                106,
                2,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t2c"}),
            ),
            mk_line(
                107,
                2,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t2d"}),
            ),
            mk_line(
                108,
                2,
                SessionUpdateKind::ToolCall,
                serde_json::json!({"toolCallId": "tc-2", "title": "t"}),
            ),
            mk_line(
                109,
                2,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({"toolCallId": "tc-2", "status": "completed", "content": "ok"}),
            ),
            mk_line(
                110,
                3,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t3a"}),
            ),
            mk_line(
                111,
                3,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "t3b"}),
            ),
        ]
        .join("\n");

        let (mut page1, _min1, hit1) = super::parse_session_jsonl_tail_events(
            jsonl.as_bytes(),
            jsonl.len(),
            false,
            5,
            true,
            None,
        );
        assert!(!hit1);
        page1 = super::compact_tool_events_for_history(page1);
        // Simulate drain cutting at the coalesced Turn 2 chunk (seq 104..=107, rec.seq == 107)
        page1.drain(..1);
        assert_eq!(page1[0].rec.seq, 107);
        assert_eq!(page1[0].raw_min_seq, Some(104));
        assert_eq!(page1[0].rec.payload["text"], "t2at2bt2ct2d");
        let oldest_seq = page1[0].raw_min_seq;
        assert_eq!(oldest_seq, Some(104));

        let (page2, _min2, _hit2) = super::parse_session_jsonl_tail_events(
            jsonl.as_bytes(),
            jsonl.len(),
            false,
            10,
            true,
            oldest_seq,
        );
        assert_eq!(page2.len(), 1);
        assert_eq!(page2[0].raw_min_seq, Some(101));
        assert_eq!(page2[0].rec.payload["text"], "t1at1bt1c");

        // Also test max_turns window starting at a merged ToolCall(200)/ToolCallUpdate(202)
        let jsonl2 = [
            mk_line(
                199,
                1,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "old"}),
            ),
            mk_line(
                200,
                2,
                SessionUpdateKind::ToolCall,
                serde_json::json!({"toolCallId": "tc-m", "title": "m"}),
            ),
            mk_line(
                201,
                2,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({"toolCallId": "tc-m", "status": "in_progress"}),
            ),
            mk_line(
                202,
                2,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({"toolCallId": "tc-m", "status": "completed", "content": "done"}),
            ),
        ]
        .join("\n");
        let (mut p_all, _, _) = super::parse_session_jsonl_tail_events(
            jsonl2.as_bytes(),
            jsonl2.len(),
            false,
            10,
            true,
            None,
        );
        p_all = super::compact_tool_events_for_history(p_all);
        assert_eq!(
            super::apply_max_turns_window(&mut p_all, 1),
            (true, Some(199))
        );
        assert_eq!(p_all[0].rec.seq, 202);
        assert_eq!(p_all[0].raw_min_seq, Some(200));
        let (p_prev, _, _) = super::parse_session_jsonl_tail_events(
            jsonl2.as_bytes(),
            jsonl2.len(),
            false,
            10,
            true,
            p_all[0].raw_min_seq,
        );
        assert_eq!(p_prev.len(), 1);
        assert_eq!(p_prev[0].rec.seq, 199);
    }

    #[test]
    fn history_pagination_interleaved_parallel_tools_does_not_drop_events() {
        use taskflow_proto::{SessionUpdateKind, SessionUpdateRecord};
        let mk_line =
            |seq: u64, turn_index: u32, kind: SessionUpdateKind, payload: serde_json::Value| {
                serde_json::to_string(&SessionUpdateRecord {
                    seq,
                    workspace_id: "WS-PAR".into(),
                    task_id: "TSK-1".into(),
                    item_id: format!("ITM-{turn_index}"),
                    session_key: "main".into(),
                    turn_index,
                    kind,
                    payload,
                    timestamp: "2026-12-25T00:00:00Z".into(),
                })
                .unwrap()
            };
        let jsonl = [
            mk_line(
                199,
                1,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "before"}),
            ),
            mk_line(
                200,
                2,
                SessionUpdateKind::ToolCall,
                serde_json::json!({"toolCallId": "tc-1", "title": "tool 1"}),
            ),
            mk_line(
                201,
                2,
                SessionUpdateKind::ToolCall,
                serde_json::json!({"toolCallId": "tc-2", "title": "tool 2"}),
            ),
            mk_line(
                202,
                2,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({"toolCallId": "tc-2", "status": "completed", "content": "tc2 done"}),
            ),
            mk_line(
                203,
                2,
                SessionUpdateKind::ToolCallUpdate,
                serde_json::json!({"toolCallId": "tc-1", "status": "completed", "content": "tc1 done"}),
            ),
            mk_line(
                204,
                2,
                SessionUpdateKind::AgentMessageChunk,
                serde_json::json!({"text": "after"}),
            ),
        ]
        .join("\n");

        let (raw_events, _, hit) = super::parse_session_jsonl_tail_events(
            jsonl.as_bytes(),
            jsonl.len(),
            false,
            10,
            true,
            None,
        );
        assert!(!hit);
        let mut page1 = super::compact_tool_events_for_history(raw_events);
        assert_eq!(page1.len(), 4);
        assert_eq!(page1[1].rec.seq, 202);
        assert_eq!(page1[1].raw_min_seq, Some(201));
        assert_eq!(page1[2].rec.seq, 203);
        assert_eq!(page1[2].raw_min_seq, Some(203));

        // Drain prefix dropping seq 199 and tc-2 (seq 202)
        let max_dropped = super::drain_prefix_tracking_max_seq(&mut page1, 2);
        assert_eq!(max_dropped, Some(202));
        let oldest_seq = super::compute_history_oldest_seq(&page1, true, max_dropped, true, None);
        assert_eq!(oldest_seq, Some(203));

        // Loading page 2 before_seq=203 must return BOTH seq 199 and tc-2 (seq 202)
        let (raw_p2, _, _) = super::parse_session_jsonl_tail_events(
            jsonl.as_bytes(),
            jsonl.len(),
            false,
            10,
            true,
            oldest_seq,
        );
        let page2 = super::compact_tool_events_for_history(raw_p2);
        assert_eq!(page2.len(), 3);
        assert_eq!(page2[0].rec.seq, 199);
        assert_eq!(page2[1].rec.seq, 200); // orphan ToolCall tc-1 retained in older page
        assert_eq!(page2[2].rec.seq, 202);
        assert_eq!(page2[2].rec.payload["content"], "tc2 done");

        // Defense-in-depth clamp: stale raw_min_seq < max_dropped_seq must clamp to max_dropped_seq + 1
        let synthetic = vec![super::TrackedHistoryEvent {
            rec: SessionUpdateRecord {
                seq: 205,
                workspace_id: "WS-PAR".into(),
                task_id: "TSK-1".into(),
                item_id: "ITM-2".into(),
                session_key: "main".into(),
                turn_index: 2,
                kind: SessionUpdateKind::AgentMessageChunk,
                payload: serde_json::json!({"text": "kept"}),
                timestamp: "2026-12-25T00:00:00Z".into(),
            },
            raw_min_seq: Some(190),
            source_tag: "live".into(),
            earliest_line_hash: 0,
            earliest_timestamp: "2026-12-25T00:00:00Z".into(),
        }];
        assert_eq!(
            super::compute_history_oldest_seq(&synthetic, true, Some(202), true, None),
            Some(203)
        );
    }

    #[test]
    fn history_cursor_pagination_and_compaction_handle_seq_wrap_diffs_and_user_models() {
        use serde_json::Value;
        use taskflow_proto::{SessionUpdateKind, SessionUpdateRecord};
        let mk_line = |seq: u64, turn: u32, kind: SessionUpdateKind, ts: &str, payload: Value| {
            let rec = SessionUpdateRecord {
                seq,
                workspace_id: "WS-WRAP".into(),
                task_id: "TSK-1".into(),
                item_id: "ITM-1".into(),
                session_key: "main".into(),
                turn_index: turn,
                kind,
                payload,
                timestamp: ts.into(),
            };
            serde_json::to_string(&rec).unwrap()
        };
        let raw = [
            mk_line(3030, 1, SessionUpdateKind::UserPrompt, "2026-12-28T06:00:00Z", serde_json::json!({"prompt": "p1", "available_models": [{"value": "m1"}], "current_model": "m1"})),
            mk_line(9187, 1, SessionUpdateKind::ToolCallUpdate, "2026-12-28T06:01:00Z", serde_json::json!({
                "toolCallId": "tc-diff",
                "status": "completed",
                "kind": "edit",
                "content": [{"type": "diff", "path": "a.go", "oldText": "x".repeat(4024), "newText": "y".repeat(3651)}]
            })),
            mk_line(3, 2, SessionUpdateKind::UserPrompt, "2026-12-28T08:00:00Z", serde_json::json!({"prompt": "p2", "available_models": [{"value": "m1"}]})),
            mk_line(4, 2, SessionUpdateKind::AgentMessageChunk, "2026-12-28T08:00:05Z", serde_json::json!({"text": "done2"})),
            mk_line(5, 3, SessionUpdateKind::UserPrompt, "2026-12-28T09:00:00Z", serde_json::json!({"prompt": "p3"})),
            mk_line(6, 3, SessionUpdateKind::AgentMessageChunk, "2026-12-28T09:00:05Z", serde_json::json!({"text": "done3"})),
        ]
        .join("\n");

        // Page 1: newest 2 events (turn 3)
        let (p1, _, hit1, _) = super::parse_session_jsonl_tail_events_with_cursor(
            raw.as_bytes(),
            raw.len(),
            false,
            2,
            true,
            None,
            "live",
            super::SourceCursorMode::None,
        );
        assert!(hit1);
        assert_eq!(p1.len(), 2);
        assert_eq!(p1[0].rec.seq, 5);
        let cur1 = super::encode_history_cursor(&p1[0]);
        let anchor1 = super::parse_history_cursor(Some(&cur1)).unwrap().unwrap();

        // Page 2: next 2 events across restarted seq wrap (turn 2: seq 3, 4)
        let (p2, _, hit2, found2) = super::parse_session_jsonl_tail_events_with_cursor(
            raw.as_bytes(),
            raw.len(),
            false,
            2,
            true,
            None,
            "live",
            super::SourceCursorMode::SkipUntilAnchor(&anchor1),
        );
        assert!(found2);
        assert!(hit2);
        assert_eq!(p2.iter().map(|e| e.rec.seq).collect::<Vec<_>>(), vec![3, 4]);
        let cur2 = super::encode_history_cursor(&p2[0]);
        let anchor2 = super::parse_history_cursor(Some(&cur2)).unwrap().unwrap();

        // Page 3: older pre-restart events (turn 1: seq 3030, 9187) with zero overlap
        let (p3, _, _, found3) = super::parse_session_jsonl_tail_events_with_cursor(
            raw.as_bytes(),
            raw.len(),
            false,
            2,
            true,
            None,
            "live",
            super::SourceCursorMode::SkipUntilAnchor(&anchor2),
        );
        assert!(found3);
        assert_eq!(
            p3.iter().map(|e| e.rec.seq).collect::<Vec<_>>(),
            vec![3030, 9187]
        );

        // Seq inversion oldest_seq must return oldest event seq (3030), not wrapped min (3)
        let mut combined = p3.clone();
        combined.extend(p2.clone());
        combined.extend(p1.clone());
        assert_eq!(
            super::compute_history_oldest_seq(&combined, false, None, true, Some(3)),
            Some(3030)
        );

        // Diff compaction for old turns & USER_PROMPT model list stripping
        let compacted = super::compact_tool_events_for_history(combined);
        let old_prompt = compacted.iter().find(|e| e.rec.seq == 3030).unwrap();
        assert!(old_prompt.rec.payload.get("available_models").is_none());
        assert_eq!(old_prompt.rec.payload["current_model"], "m1");
        let old_diff = compacted.iter().find(|e| e.rec.seq == 9187).unwrap();
        let diff_bytes = serde_json::to_string(&old_diff.rec.payload).unwrap().len();
        assert!(
            diff_bytes < 300,
            "old diff should compact < 300B, got {diff_bytes}"
        );
        assert_eq!(old_diff.rec.payload["content"][0]["path"], "a.go");
        assert_eq!(old_diff.rec.payload["content"][0]["oldTextLen"], 4024);
        assert_eq!(old_diff.rec.payload["content"][0]["newTextLen"], 3651);
        assert!(old_diff.rec.payload["content"][0].get("oldText").is_none());

        // When a page starts with a compacted (ToolCall + terminal ToolCallUpdate) pair,
        // oldest_cursor must adopt the dropped ToolCall's earlier line hash so page 2 emits zero orphan ToolCall.
        let pair_raw = [
            mk_line(
                1,
                1,
                SessionUpdateKind::UserPrompt,
                "2026-12-28T10:00:00Z",
                serde_json::json!({"prompt": "first"}),
            ),
            mk_line(
                2,
                1,
                SessionUpdateKind::ToolCall,
                "2026-12-28T10:00:01Z",
                serde_json::json!({"toolCallId": "tc-1", "title": "run"}),
            ),
            mk_line(
                3,
                1,
                SessionUpdateKind::ToolCallUpdate,
                "2026-12-28T10:00:02Z",
                serde_json::json!({"toolCallId": "tc-1", "status": "completed"}),
            ),
        ]
        .join("\n");
        let (pair_p1, _, _, _) = super::parse_session_jsonl_tail_events_with_cursor(
            pair_raw.as_bytes(),
            pair_raw.len(),
            false,
            2,
            true,
            None,
            "live",
            super::SourceCursorMode::None,
        );
        assert_eq!(pair_p1.len(), 2);
        let tc_hash = pair_p1[0].earliest_line_hash;
        let pair_compacted = super::compact_tool_events_for_history(pair_p1);
        assert_eq!(pair_compacted.len(), 1);
        assert_eq!(pair_compacted[0].earliest_line_hash, tc_hash);
        let pair_cur = super::encode_history_cursor(&pair_compacted[0]);
        let pair_anchor = super::parse_history_cursor(Some(&pair_cur))
            .unwrap()
            .unwrap();
        let (pair_p2, _, _, pair_found) = super::parse_session_jsonl_tail_events_with_cursor(
            pair_raw.as_bytes(),
            pair_raw.len(),
            false,
            2,
            true,
            None,
            "live",
            super::SourceCursorMode::SkipUntilAnchor(&pair_anchor),
        );
        assert!(pair_found);
        assert_eq!(
            pair_p2.iter().map(|e| e.rec.seq).collect::<Vec<_>>(),
            vec![1]
        );
    }

    #[test]
    fn slim_terminal_task_item_strips_heavy_review_and_snapshot_fields() {
        use taskflow_proto::{ExecutionDriverMode, TaskItem, TaskItemStatus};
        let it = TaskItem {
            item_id: "ITM-SLIM-1".into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-1".into(),
            step_index: 1,
            name: "review".into(),
            exec_type: "ACP_REVIEW".into(),
            exec_command: String::new(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: None,
            env_overrides: std::collections::BTreeMap::new(),
            depends_on: vec![],
            cross_platform: false,
            resumable: false,
            quiesce_hook_cmd: None,
            status: TaskItemStatus::Completed,
            progress_pct: 100,
            last_error: None,
            structured_outcome: Some(serde_json::json!({
                "summary": "ok",
                "review_report_raw": "R".repeat(500),
                "review_response_text": "T".repeat(500),
                "data_repos_snapshot": {"a": 1}
            })),
            guard_runs: vec![],
            turn_harvest: None,
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            started_at: None,
            completed_at: None,
            updated_at: "2026-12-28T00:00:00Z".into(),
        };
        let slimmed = super::slim_terminal_task_item(it);
        let out = slimmed.structured_outcome.unwrap();
        assert_eq!(out["summary"], "ok");
        assert!(out.get("review_report_raw").is_none());
        assert!(out.get("review_response_text").is_none());
        assert!(out.get("data_repos_snapshot").is_none());
    }

    #[test]
    fn detect_oversized_turn_soft_hint_respects_thresholds_and_cycle_correlation() {
        let mk_item = |id: &str, ts: &str, repos: usize| {
            let mut commits = std::collections::BTreeMap::new();
            for i in 0..repos {
                commits.insert(format!("repo-{i}"), format!("sha-{i}"));
            }
            let mut th = taskflow_proto::TurnHarvestRecord::default();
            th.deliverables.data_repo_commits = commits;
            taskflow_proto::TaskItem {
                item_id: id.into(),
                task_id: "TSK-1".into(),
                workspace_id: "WS-1".into(),
                step_index: 1,
                depends_on: vec![],
                name: id.into(),
                exec_type: "ACP".into(),
                driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
                driver_config: None,
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: std::collections::BTreeMap::new(),
                resumable: true,
                cross_platform: true,
                status: taskflow_proto::TaskItemStatus::Completed,
                progress_pct: 100,
                structured_outcome: Some(serde_json::json!({ "driver": "ACP_AGENT" })),
                turn_harvest: Some(th),
                guard_runs: vec![],
                outcome_acknowledged_at: None,
                superseded_by_item_id: None,
                outcome_ack_note: None,
                last_error: None,
                started_at: None,
                updated_at: ts.into(),
                completed_at: Some(ts.into()),
            }
        };
        let mk_cycle = |src_item: &str, changed_repos: usize, total_repos: usize, lines: u32| {
            let mut base = std::collections::BTreeMap::new();
            let mut target = std::collections::BTreeMap::new();
            for i in 0..total_repos {
                base.insert(format!("r-{i}"), "aaa".into());
                target.insert(
                    format!("r-{i}"),
                    if i < changed_repos { "bbb" } else { "aaa" }.into(),
                );
            }
            taskflow_proto::WorkspaceReviewCycle {
                cycle_id: "RCY-1".into(),
                workspace_id: "WS-1".into(),
                source_kind: taskflow_proto::WorkspaceReviewSourceKind::ConsoleMultiturn,
                source_task_id: "TSK-1".into(),
                source_item_id: src_item.into(),
                source_session_key: "main".into(),
                source_draft_id: None,
                status: taskflow_proto::WorkspaceReviewCycleStatus::Passed,
                trigger_tier: taskflow_proto::ReviewTriggerTier::Tier1,
                trigger_reasons: vec![format!("changed_lines={lines} >= 200")],
                review_base_commits: base,
                review_target_commits: target,
                dirty_fingerprint_before: None,
                current_review_item_id: None,
                current_review_session_key: None,
                current_remediate_item_id: None,
                remediate_round: 0,
                max_remediate_rounds: 2,
                total_auto_rounds_used: 0,
                max_total_auto_rounds: 4,
                last_verdict: None,
                last_p0_count: 0,
                last_p1_count: 0,
                last_p2_count: 0,
                initial_p0_count: 0,
                initial_p1_count: 0,
                initial_p2_count: 0,
                round_metrics: vec![],
                findings: vec![],
                escalation_reason: None,
                last_summary: None,
                supplemental_notes: vec![],
                finding_decisions: vec![],
                barrier_released: true,
                expected_epoch: 1,
                context_revision: 1,
                created_at: "2026-12-27T00:00:00Z".into(),
                updated_at: "2026-12-27T00:00:00Z".into(),
                finished_at: None,
            }
        };

        // Below thresholds (5 repos, 2000 lines, even if 8 total repos in target_commits).
        let it_ok = mk_item("ITM-1", "2026-12-27T01:00:00Z", 5);
        let cy_ok = mk_cycle("ITM-1", 5, 8, 2000);
        assert!(
            super::detect_oversized_turn_soft_hint(std::slice::from_ref(&it_ok), Some(&cy_ok))
                .is_none()
        );

        // Mismatched old review cycle must be ignored.
        let cy_stale = mk_cycle("ITM-OLD", 7, 7, 5000);
        assert!(super::detect_oversized_turn_soft_hint(&[it_ok], Some(&cy_stale)).is_none());

        // Turn repos > 5 triggers hint.
        let it_many = mk_item("ITM-2", "2026-12-27T02:00:00Z", 6);
        assert!(
            super::detect_oversized_turn_soft_hint(&[it_many], None)
                .unwrap()
                .contains("INFO")
        );

        // Matched review cycle lines > 2000 triggers hint.
        let it_lines = mk_item("ITM-3", "2026-12-27T03:00:00Z", 1);
        let cy_lines = mk_cycle("ITM-3", 1, 1, 2001);
        assert!(
            super::detect_oversized_turn_soft_hint(&[it_lines], Some(&cy_lines))
                .unwrap()
                .contains("2001")
        );

        // Multiturn SessionIdle source item must NOT be shadowed by a newer Completed review-* item.
        let mut it_idle_mt = mk_item("ITM-SRC-MT", "2026-12-27T04:00:00Z", 1);
        it_idle_mt.status = taskflow_proto::TaskItemStatus::SessionIdle;
        it_idle_mt.completed_at = None;
        it_idle_mt.driver_config = Some(serde_json::json!({
            "session_mode": "MULTI_TURN",
            "session_key": "main"
        }));
        let mut it_review = mk_item("ITM-REV-NEW", "2026-12-27T04:05:00Z", 0);
        it_review.structured_outcome = Some(serde_json::json!({
            "driver": "ACP_AGENT",
            "is_review_session": true,
            "session_key": "review-rcy1"
        }));
        let cy_mt = mk_cycle("ITM-SRC-MT", 1, 1, 2500);
        assert!(
            super::detect_oversized_turn_soft_hint(&[it_idle_mt, it_review], Some(&cy_mt))
                .unwrap()
                .contains("2500")
        );

        // Single-turn SessionIdle item must NOT be treated as a finished turn.
        let mut it_idle_st = mk_item("ITM-IDLE-ST", "2026-12-27T05:00:00Z", 7);
        it_idle_st.status = taskflow_proto::TaskItemStatus::SessionIdle;
        it_idle_st.completed_at = None;
        it_idle_st.driver_config = Some(serde_json::json!({
            "session_mode": "SINGLE_TURN",
            "session_key": "sub-1"
        }));
        assert!(super::detect_oversized_turn_soft_hint(&[it_idle_st], None).is_none());
    }

    #[test]
    fn context_manifest_readiness_flags_zero_features_as_info_and_accepts_routed_feature() {
        let empty_refreshed = taskflow_proto::WorkspaceContextManifest {
            last_refreshed_at: Some("2026-12-31T00:00:00Z".into()),
            feature_context_map: vec![],
            ..Default::default()
        };
        let chk_zero = super::build_context_manifest_readiness_check(Some(&empty_refreshed));
        assert_eq!(chk_zero.status, "INFO");
        assert!(
            chk_zero
                .summary
                .contains("尚未配置任何 T1 特性映射（0 项）")
        );

        let valid = taskflow_proto::WorkspaceContextManifest {
            last_refreshed_at: Some("2026-12-31T00:00:00Z".into()),
            feature_context_map: vec![taskflow_proto::FeatureContextEntry {
                feature_key: "core".into(),
                match_keywords: vec!["core".into()],
                ..Default::default()
            }],
            ..Default::default()
        };
        let chk_ok = super::build_context_manifest_readiness_check(Some(&valid));
        assert_eq!(chk_ok.status, "OK");
        assert!(chk_ok.summary.contains("已配置 1 项 T1 特性映射"));
    }

    #[test]
    fn focus_repo_env_overrides_hydration_and_delegation_yield_audit() {
        use taskflow_proto::{
            DataRepoConfig, DataStoreLayoutMode, ExecutionDriverMode, GitRepoSource,
            HarvestAuditLevel, HostedSessionSummary, HostedWorkspaceSnapshot,
            InteractionTimeoutPolicy, ManagedSubsessionStatus, ProcessDataStoreConfig, TaskItem,
            TaskItemStatus, TaskPriority, TurnHarvestRecord, Workspace, WorkspaceManagedSubsession,
            WorkspaceRetentionPolicy, WorkspaceStatus,
        };
        let ws = Workspace {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-1".into(),
            name: "ws".into(),
            work_dir: "WS-1".into(),
            owner_group: "core".into(),
            common_goal: "goal".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Idle,
            assigned_node_id: None,
            current_epoch: 1,
            instance_token: None,
            context_revision: 1,
            head_state_id: None,
            head_commit_sha: None,
            context_digest_sha256: None,
            process_data_store: Some(ProcessDataStoreConfig {
                enabled: true,
                layout_mode: DataStoreLayoutMode::MultiSubdir,
                repos: vec![
                    DataRepoConfig {
                        repo_id: "repo-a".into(),
                        mount_path: "/repo-a/".into(),
                        enabled: true,
                        ..Default::default()
                    },
                    DataRepoConfig {
                        repo_id: "repo-b".into(),
                        mount_path: ".".into(),
                        enabled: true,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            active_data_dir: None,
            data_repo_branch: None,
            data_repo_head_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: Vec::new(),
            node_synced_commit_sha: None,
            resource_bundle_digest: None,
            node_synced_resource_digest: None,
            shared_context_digest: None,
            node_synced_shared_context_digest: None,
            default_acp_model: None,
            default_acp_thought_level: None,
            metadata_version: 1,
            context_manifest: None,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: String::new(),
            updated_at: String::new(),
            governance_policy_revision: 0,
            last_reviewed_commits: Default::default(),
            auto_review_override: None,
        };
        let env_a = super::build_focus_repo_env_overrides(&ws, &["repo-a".into()]);
        assert_eq!(
            env_a.get("TASKFLOW_FOCUS_REPOS").map(String::as_str),
            Some("repo-a")
        );
        assert_eq!(
            env_a.get("TASKFLOW_FOCUS_REPO_MOUNTS").map(String::as_str),
            Some("repo-a")
        );
        // Root mount "." must omit TASKFLOW_FOCUS_REPO_MOUNTS
        let env_b = super::build_focus_repo_env_overrides(&ws, &["repo-b".into()]);
        assert!(!env_b.contains_key("TASKFLOW_FOCUS_REPO_MOUNTS"));

        let item = TaskItem {
            item_id: "ITM-S1".into(),
            task_id: "TSK-S1".into(),
            workspace_id: "WS-1".into(),
            step_index: 1,
            depends_on: vec![],
            name: "step".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(serde_json::json!({
                "agent_profile": "agy",
                "session_key": "sub-s1",
                "session_mode": "SINGLE_TURN",
                "model": "gemini-2.5-pro",
                "thought_level": "high",
                "prompt": "do"
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
            status: TaskItemStatus::Completed,
            progress_pct: 100,
            structured_outcome: None,
            turn_harvest: Some(TurnHarvestRecord {
                scope: Some("TSK-S1".into()),
                goal_alignment: Some("PARTIAL".into()),
                summary: "delegated".into(),
                source_kind: "STRUCTURED_BLOCK".into(),
                delegated_subsessions: vec!["SUB-1".into()],
                ..Default::default()
            }),
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: String::new(),
            completed_at: None,
        };
        let mut sub = WorkspaceManagedSubsession {
            subsession_id: "SUB-1".into(),
            workspace_id: "WS-1".into(),
            session_key: "sub-s1".into(),
            parent_session_key: "main".into(),
            title: "Sub".into(),
            goal: "Goal".into(),
            context_brief: "".into(),
            context_files: vec![],
            focus_repos: vec![],
            task_id: "TSK-S1".into(),
            item_id: "ITM-S1".into(),
            status: ManagedSubsessionStatus::Running,
            review_item_id: None,
            review_decision: None,
            review_note: None,
            rework_count: 0,
            created_at: "2027-01-01T00:00:00Z".into(),
            updated_at: "2027-01-01T00:00:00Z".into(),
            destroyed_at: None,
            agent_profile: None,
            model: None,
            thought_level: None,
            last_activity_at: None,
            live_turn_count: None,
            live_event_count: None,
        };
        let snap = HostedWorkspaceSnapshot {
            workspace_id: "WS-1".into(),
            node_id: "node-1".into(),
            epoch: 1,
            workspace_status: WorkspaceStatus::Active,
            local_context_revision: 1,
            active_task_id: Some("TSK-S1".into()),
            active_item_id: Some("ITM-S1".into()),
            active_stage_name: None,
            live_progress_pct: 50,
            driver_mode: Some(ExecutionDriverMode::AcpAgent),
            child_pid: None,
            oldest_buffered_seq: 1,
            latest_output_seq: 19,
            recent_output_tail: vec![],
            pending_interaction: None,
            items_runtime_summary: Default::default(),
            sessions: vec![HostedSessionSummary {
                session_key: "sub-s1".into(),
                agent_profile: "agy".into(),
                status: "RUNNING".into(),
                turn_count: 2,
                event_count: 19,
                last_activity_at: "2027-01-01T00:05:00Z".into(),
                ..Default::default()
            }],
            shared_facts_pending: None,
            last_activity_at: "2027-01-01T00:05:00Z".into(),
        };
        super::hydrate_managed_subsessions(
            std::slice::from_mut(&mut sub),
            std::slice::from_ref(&item),
            Some(&snap),
        );
        assert_eq!(sub.agent_profile.as_deref(), Some("agy"));
        assert_eq!(sub.model.as_deref(), Some("gemini-2.5-pro"));
        assert_eq!(sub.thought_level.as_deref(), Some("high"));
        assert_eq!(sub.live_turn_count, Some(2));
        assert_eq!(sub.live_event_count, Some(19));

        let mut main_item = item.clone();
        main_item.driver_config = Some(serde_json::json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": "MULTI_TURN",
            "prompt": "delegate"
        }));

        let mut lvl = HarvestAuditLevel::Healthy;
        let chk_ok = super::evaluate_outcome_integrity_check_with_drafts_and_subs(
            std::slice::from_ref(&main_item),
            &[],
            std::slice::from_ref(&sub),
            true,
            &mut lvl,
        );
        assert_eq!(chk_ok.status, "OK");

        // Non-main subsession referencing SUB-1 must NOT bypass harvest audit
        let mut lvl_sub = HarvestAuditLevel::Healthy;
        let chk_sub = super::evaluate_outcome_integrity_check_with_drafts_and_subs(
            std::slice::from_ref(&item),
            &[],
            std::slice::from_ref(&sub),
            true,
            &mut lvl_sub,
        );
        assert_ne!(chk_sub.status, "OK");

        // CANCELLED subsession must NOT qualify as valid delegation
        sub.status = ManagedSubsessionStatus::Cancelled;
        let mut lvl_cancel = HarvestAuditLevel::Healthy;
        let chk_cancel = super::evaluate_outcome_integrity_check_with_drafts_and_subs(
            std::slice::from_ref(&main_item),
            &[],
            std::slice::from_ref(&sub),
            true,
            &mut lvl_cancel,
        );
        assert_ne!(chk_cancel.status, "OK");

        // DESTROYED with review_decision=Cancel must NOT qualify as valid delegation
        sub.status = ManagedSubsessionStatus::Destroyed;
        sub.review_decision = Some(taskflow_proto::ManagedSubsessionReviewDecision::Cancel);
        let mut lvl_destroy_cancel = HarvestAuditLevel::Healthy;
        let chk_destroy_cancel = super::evaluate_outcome_integrity_check_with_drafts_and_subs(
            std::slice::from_ref(&main_item),
            &[],
            std::slice::from_ref(&sub),
            true,
            &mut lvl_destroy_cancel,
        );
        assert_ne!(chk_destroy_cancel.status, "OK");

        // Missing subsession must NOT qualify
        let mut lvl_missing = HarvestAuditLevel::Healthy;
        let chk_missing = super::evaluate_outcome_integrity_check_with_drafts_and_subs(
            std::slice::from_ref(&main_item),
            &[],
            &[],
            true,
            &mut lvl_missing,
        );
        assert_ne!(chk_missing.status, "OK");

        // Failed subsession must NOT qualify
        sub.status = ManagedSubsessionStatus::Failed;
        sub.review_decision = None;
        let mut lvl_fail = HarvestAuditLevel::Healthy;
        let chk_fail = super::evaluate_outcome_integrity_check_with_drafts_and_subs(
            std::slice::from_ref(&main_item),
            &[],
            std::slice::from_ref(&sub),
            true,
            &mut lvl_fail,
        );
        assert_ne!(chk_fail.status, "OK");
    }

    #[test]
    fn classify_managed_subsession_audit_suppresses_false_overdue_behind_review_barrier_or_sibling()
    {
        use taskflow_proto::{
            ExecutionDriverMode, ManagedSubsessionStatus, TaskItem, TaskItemStatus,
        };
        let now_utc = chrono::DateTime::parse_from_rfc3339("2027-01-02T07:30:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let old_ts = "2027-01-02T04:11:51Z".to_string();
        let mk_sub = |id: &str, status: ManagedSubsessionStatus| {
            taskflow_proto::WorkspaceManagedSubsession {
                subsession_id: id.into(),
                workspace_id: "WS-1".into(),
                session_key: format!("sub-{id}"),
                parent_session_key: "main".into(),
                title: id.into(),
                goal: "g".into(),
                context_brief: String::new(),
                context_files: vec![],
                focus_repos: vec![],
                task_id: format!("TSK-{id}"),
                item_id: format!("ITM-{id}"),
                status,
                review_item_id: None,
                review_decision: None,
                review_note: None,
                rework_count: 0,
                created_at: old_ts.clone(),
                updated_at: old_ts.clone(),
                destroyed_at: None,
                agent_profile: None,
                model: None,
                thought_level: None,
                last_activity_at: None,
                live_turn_count: None,
                live_event_count: None,
            }
        };
        let mk_item = |id: &str, status: TaskItemStatus| TaskItem {
            item_id: id.into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-1".into(),
            step_index: 1,
            depends_on: vec![],
            name: id.into(),
            exec_type: "ACP_AGENT".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
            status,
            progress_pct: 0,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: old_ts.clone(),
            completed_at: None,
        };
        let mk_cycle = |status: taskflow_proto::WorkspaceReviewCycleStatus,
                        barrier_released: bool| {
            taskflow_proto::WorkspaceReviewCycle {
                cycle_id: "RCY-1".into(),
                workspace_id: "WS-1".into(),
                source_kind: taskflow_proto::WorkspaceReviewSourceKind::WorkTask,
                source_task_id: "TSK-1".into(),
                source_item_id: "ITM-1".into(),
                source_session_key: "sub-1".into(),
                source_draft_id: None,
                status,
                trigger_tier: taskflow_proto::ReviewTriggerTier::Tier2,
                trigger_reasons: vec![],
                review_base_commits: Default::default(),
                review_target_commits: Default::default(),
                dirty_fingerprint_before: None,
                current_review_item_id: None,
                current_review_session_key: None,
                current_remediate_item_id: None,
                remediate_round: 0,
                max_remediate_rounds: 1,
                total_auto_rounds_used: 0,
                max_total_auto_rounds: 0,
                last_verdict: None,
                last_p0_count: 0,
                last_p1_count: 0,
                last_p2_count: 0,
                initial_p0_count: 0,
                initial_p1_count: 0,
                initial_p2_count: 0,
                round_metrics: vec![],
                findings: vec![],
                escalation_reason: None,
                last_summary: None,
                supplemental_notes: vec![],
                finding_decisions: vec![],
                barrier_released,
                expected_epoch: 1,
                context_revision: 1,
                created_at: old_ts.clone(),
                updated_at: old_ts.clone(),
                finished_at: None,
            }
        };

        let pending_sub = mk_sub("SUB-D", ManagedSubsessionStatus::PendingMainReview);

        // 1. Blocking AwaitingHuman review cycle suppresses false overdue WARN.
        let (overdue1, fresh1, _) = super::classify_managed_subsession_audit_lists(
            std::slice::from_ref(&pending_sub),
            &[],
            &[mk_cycle(
                taskflow_proto::WorkspaceReviewCycleStatus::AwaitingHuman,
                false,
            )],
            now_utc,
        );
        assert!(overdue1.is_empty());
        assert_eq!(fresh1.len(), 1);
        assert!(fresh1[0].contains("[等待评审屏障或活跃槽位释放]"));

        // 2. Running sibling subsession suppresses false overdue WARN.
        let running_sib = mk_sub("SUB-B2", ManagedSubsessionStatus::Running);
        let (overdue2, fresh2, _) = super::classify_managed_subsession_audit_lists(
            &[pending_sub.clone(), running_sib],
            &[],
            &[],
            now_utc,
        );
        assert!(overdue2.is_empty());
        assert_eq!(fresh2.len(), 1);
        assert!(fresh2[0].contains("[等待评审屏障或活跃槽位释放]"));

        // 3. No blocking review barrier, no active sibling, no active item -> real orphan still flagged.
        let (overdue3, fresh3, _) = super::classify_managed_subsession_audit_lists(
            std::slice::from_ref(&pending_sub),
            &[],
            &[mk_cycle(
                taskflow_proto::WorkspaceReviewCycleStatus::Passed,
                true,
            )],
            now_utc,
        );
        assert_eq!(overdue3.len(), 1);
        assert!(fresh3.is_empty());

        // 4. Reviewing subsession: active Running item -> fresh; idle -> overdue.
        let reviewing_sub = mk_sub("SUB-REV", ManagedSubsessionStatus::Reviewing);
        let (overdue4a, fresh4a, _) = super::classify_managed_subsession_audit_lists(
            std::slice::from_ref(&reviewing_sub),
            &[mk_item("ITM-RUN", TaskItemStatus::Running)],
            &[],
            now_utc,
        );
        assert!(overdue4a.is_empty());
        assert_eq!(fresh4a.len(), 1);
        assert!(fresh4a[0].contains("[主会话评审运行中]"));

        let (overdue4b, fresh4b, _) = super::classify_managed_subsession_audit_lists(
            std::slice::from_ref(&reviewing_sub),
            &[],
            &[],
            now_utc,
        );
        assert_eq!(overdue4b.len(), 1);
        assert!(fresh4b.is_empty());
    }
}
