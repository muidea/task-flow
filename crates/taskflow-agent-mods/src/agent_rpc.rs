use crate::{
    git_workspace::{GitWorkspaceService, InspectRepoGitStatusOpts},
    messages::{
        AGENT_PROFILE_OPTIONS_LANE_PREFIX, AGENT_PROFILES_REFRESH_LANE, AgentProfilesRefreshMsg,
        AgentTriageRunMsg, ContextRefreshAuditCancelMsg, ContextRefreshAuditStartMsg,
        ContextRefreshAuditStatusMsg, HeartbeatTriggerMsg, SelfInspectionAuditCancelMsg,
        SelfInspectionAuditStartMsg, SelfInspectionAuditStatusMsg, UpgradeQuiesceMsg,
        WorkspaceAcpProfileOptionsMsg, WorkspaceActionMsg, WorkspaceActivateMsg,
        WorkspaceExecuteItemMsg, WorkspaceFencedEvent, WorkspaceGcMsg,
        WorkspaceGitStatusObservedMsg, WorkspaceInputMsg, WorkspacePrefetchMsg,
        WorkspacePushDataRepoMsg, WorkspaceQuiesceMsg, WorkspaceRefreshDataRepoMsg,
        WorkspaceRunGuardsMsg, WorkspaceRuntimeQueryMsg, WorkspaceStreamSubscribeMsg,
        WorkspaceStreamSubscription, WorkspaceSyncDataRepoConfigMsg, WorkspaceSyncFilesMsg,
        WorkspaceSyncMetadataMsg, WorkspaceSyncResourcesMsg, WorkspaceSyncSharedContextMsg,
        WorkspacesSnapshotMsg, decode_reply,
    },
    session_supervisor::{
        AGENT_TRIAGE_RUN, AGENT_WORKSPACE_CONTEXT_REFRESH_AUDIT_CANCEL,
        AGENT_WORKSPACE_CONTEXT_REFRESH_AUDIT_START, AGENT_WORKSPACE_CONTEXT_REFRESH_AUDIT_STATUS,
        AGENT_WORKSPACE_DATA_CONFIG_SYNC, AGENT_WORKSPACE_DATA_PUSH, AGENT_WORKSPACE_DATA_REFRESH,
        AGENT_WORKSPACE_GIT_STATUS_OBSERVED, AGENT_WORKSPACE_INPUT, AGENT_WORKSPACE_METADATA_SYNC,
        AGENT_WORKSPACE_RUNTIME_QUERY, AGENT_WORKSPACE_SELF_INSPECTION_AUDIT_CANCEL,
        AGENT_WORKSPACE_SELF_INSPECTION_AUDIT_START, AGENT_WORKSPACE_SELF_INSPECTION_AUDIT_STATUS,
        AGENT_WORKSPACE_STREAM_SUB, AGENT_WORKSPACE_SYNC_FILES,
    },
};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use futures_util::stream::{Stream, try_unfold};
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::Value;
use std::{
    convert::Infallible,
    net::SocketAddr,
    num::NonZeroUsize,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use taskflow_proto::{
    ActivateWorkspaceRequest, ActivateWorkspaceResponse, AgentTriageRequest, AgentTriageResponse,
    AgentUpgradeRequest, AgentUpgradeResponse, AgentUpgradeStageRequest, AgentUpgradeStageResponse,
    AgentUpgradeStageStatus, AgentUploadChatAttachmentsRequest, AgentWorkspaceActionRequest,
    AgentWorkspaceActionResponse, AgentWorkspaceGitDiffFileRequest,
    AgentWorkspaceGitDiffFilesRequest, AgentWorkspaceGitStatusRequest, ApiErrorBody,
    CleanWorkspaceTmpResponse, ConsoleStreamEvent, DataRepoRole, DataRepoStatusSummary,
    DataRepoSyncPolicy, DataStoreLayoutMode, ExecuteWorkspaceItemRequest,
    ExecuteWorkspaceItemResponse, GcWorkspaceRequest, GcWorkspaceResponse, GitRepoScope,
    HostedWorkspaceReport, HostedWorkspaceSnapshot, HostingMode, NamedDataRepoStatusSummary,
    PrefetchWorkspaceRequest, PrefetchWorkspaceResponse, PreflightToolsRequest,
    PreflightToolsResponse, PushDataRepoRequest, PushDataRepoResponse, QuiesceWorkspaceRequest,
    QuiesceWorkspaceResponse, RefreshDataRepoRequest, RefreshDataRepoResponse,
    RefreshNodeProfilesRequest, RefreshNodeProfilesResponse, RunWorkspaceGuardsRequest,
    RunWorkspaceGuardsResponse, RuntimeSnapshotQuery, SyncDataRepoConfigRequest,
    SyncDataRepoConfigResponse, SyncWorkspaceFilesRequest, SyncWorkspaceFilesResponse,
    SyncWorkspaceMetadataRequest, SyncWorkspaceMetadataResponse, SyncWorkspaceResourcesRequest,
    SyncWorkspaceResourcesResponse, SyncWorkspaceSharedContextRequest,
    SyncWorkspaceSharedContextResponse, TaskFlowError, TaskFlowResult, UpdateRole,
    UploadChatAttachmentsResponse, WorkspaceAcpProfileOptionsRequest,
    WorkspaceAcpProfileOptionsResponse, WorkspaceAction, WorkspaceFileContentQuery,
    WorkspaceFileContentResponse, WorkspaceFileDownloadQuery, WorkspaceFileScope,
    WorkspaceFileSearchQuery, WorkspaceFileSearchResponse, WorkspaceFileSource,
    WorkspaceFileTreeQuery, WorkspaceFileTreeResponse, WorkspaceGitDiffFileResponse,
    WorkspaceGitDiffFilesResponse, WorkspaceGitStatusResponse, WorkspaceInputAck,
    WorkspaceInputCommand, WorkspaceInputPayload, WorkspaceStatus, WorkspaceTmpStatsResponse,
    normalize_and_validate_dir_path, normalize_and_validate_work_dir,
    normalize_and_validate_workspace_file_path, normalize_version_str,
    topics::{
        AGENT_HEARTBEAT_TRIGGER, AGENT_PREPARE_UPGRADE_QUIESCE, AGENT_PROFILES_REFRESH,
        AGENT_WORKSPACE_ACP_PROFILE_OPTIONS, AGENT_WORKSPACE_ACTION, AGENT_WORKSPACE_ACTIVATE,
        AGENT_WORKSPACE_FENCED, AGENT_WORKSPACE_GC, AGENT_WORKSPACE_ITEM_EXECUTE,
        AGENT_WORKSPACE_PREFETCH, AGENT_WORKSPACE_QUIESCE, AGENT_WORKSPACE_RUN_GUARDS,
        AGENT_WORKSPACE_SYNC_RESOURCES, AGENT_WORKSPACE_SYNC_SHARED_CONTEXT,
        AGENT_WORKSPACES_SNAPSHOT,
    },
    validate_workspace_id_segment,
};
use taskflow_updater::{
    DownloadOptions, RestartTrigger, build_direct_streaming_http_client_with_headers,
    is_valid_sha256_hex, predownload_and_stage_binary, prune_obsolete_staged_binaries,
    prune_old_entries_keep_latest_protected, stage_and_swap_binary, verify_cached_file_fast,
};
use tokio::{io::AsyncReadExt, net::TcpSocket};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Deserialize)]
pub struct AgentRpcConfig {
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
    #[serde(default = "default_update_state_dir")]
    pub update_state_dir: String,
    #[serde(default)]
    pub update_http_proxy: String,
    #[serde(default)]
    pub cluster_token: String,
    #[serde(default)]
    pub control_url: String,
    #[serde(default)]
    pub node_id: String,
    #[serde(default)]
    pub legacy_health_addr: Option<String>,
}

fn default_listen_addr() -> String {
    "127.0.0.1:0".to_string()
}

fn default_update_state_dir() -> String {
    "./data/update-state".to_string()
}

impl Default for AgentRpcConfig {
    fn default() -> Self {
        Self {
            listen_addr: default_listen_addr(),
            update_state_dir: default_update_state_dir(),
            update_http_proxy: String::new(),
            cluster_token: String::new(),
            control_url: String::new(),
            node_id: String::new(),
            legacy_health_addr: None,
        }
    }
}

fn validate_agent_package_url(control_url: &str, raw: &str) -> Result<String, TaskFlowError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.chars().any(char::is_whitespace)
        || trimmed.chars().any(char::is_control)
        || trimmed.contains("..")
        || trimmed.contains('\\')
        || trimmed.contains('?')
        || trimmed.contains('#')
    {
        return Err(TaskFlowError::InvalidRequest(
            "invalid update package_url".into(),
        ));
    }
    if !trimmed.starts_with("//") && trimmed.starts_with("/internal/v1/updates/packages/") {
        let resolved = resolve_control_relative_url(control_url, trimmed);
        if resolved.starts_with("http://") || resolved.starts_with("https://") {
            return Ok(resolved);
        }
        return Err(TaskFlowError::InvalidRequest(
            "cannot resolve relative package_url without valid control_url".into(),
        ));
    }
    if let (Ok(ctrl), Ok(target)) = (
        reqwest::Url::parse(control_url.trim()),
        reqwest::Url::parse(trimmed),
    ) && matches!(target.scheme(), "http" | "https")
        && target.scheme().eq_ignore_ascii_case(ctrl.scheme())
        && target.host_str() == ctrl.host_str()
        && target.port_or_known_default() == ctrl.port_or_known_default()
        && target.username().is_empty()
        && target.password().is_none()
        && target.path().starts_with("/internal/v1/updates/packages/")
        && target.query().is_none()
        && target.fragment().is_none()
    {
        return Ok(trimmed.to_string());
    }
    Err(TaskFlowError::InvalidRequest(
        "package_url must belong to control_url /internal/v1/updates/packages/".into(),
    ))
}

fn resolve_control_relative_url(control_url: &str, raw: &str) -> String {
    let trimmed = raw.trim();
    let is_control_rel_path = !trimmed.starts_with("//")
        && (trimmed.starts_with("/git/") || trimmed.starts_with("/internal/"));
    if is_control_rel_path && !control_url.trim().is_empty() {
        format!("{}{}", control_url.trim().trim_end_matches('/'), trimmed)
    } else {
        raw.to_string()
    }
}

pub fn agent_rpc_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("agent-rpc"));
    desc.requires = vec![
        ComponentRef::initiator("git-workspace"),
        ComponentRef::module("session-supervisor"),
    ];
    desc.execution = ExecutionPolicy::Concurrent {
        max_in_flight: NonZeroUsize::new(64).expect("non-zero"),
    };
    desc.failure = FailurePolicy::FailFast;
    desc
}

pub struct AgentRpcFactory {
    pub bound_addr: Arc<Mutex<Option<SocketAddr>>>,
    pub hosting_mode: HostingMode,
    pub service_name: Option<String>,
    pub restart_trigger: Arc<RestartTrigger>,
}

impl Default for AgentRpcFactory {
    fn default() -> Self {
        Self {
            bound_addr: Arc::new(Mutex::new(None)),
            hosting_mode: HostingMode::Manual,
            service_name: None,
            restart_trigger: Arc::new(RestartTrigger::new()),
        }
    }
}

impl AgentRpcFactory {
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

impl ModuleFactory for AgentRpcFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        agent_rpc_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let cfg: AgentRpcConfig = serde_json::from_value(config.clone())
            .map_err(|e| FrameworkError::InvalidConfig(format!("invalid agent-rpc config: {e}")))?;
        cfg.listen_addr.parse::<SocketAddr>().map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid listen_addr {}: {e}", cfg.listen_addr))
        })?;
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let cfg = if config.is_null() {
            AgentRpcConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid agent-rpc config: {e}"))
            })?
        };
        Ok(Box::new(AgentRpcModule {
            config: cfg,
            bound_addr: self.bound_addr.clone(),
            hosting_mode: self.hosting_mode,
            service_name: self.service_name.clone(),
            restart_trigger: self.restart_trigger.clone(),
            git_handle: None,
            ephemeral_listen_port: false,
            legacy_health_addr: None,
            socket: None,
            server_task: None,
            legacy_health_task: None,
            git_proxy_task: None,
            tunnel_task: None,
            shutdown_cancel: CancellationToken::new(),
        }))
    }
}

pub struct AgentRpcModule {
    config: AgentRpcConfig,
    bound_addr: Arc<Mutex<Option<SocketAddr>>>,
    hosting_mode: HostingMode,
    service_name: Option<String>,
    restart_trigger: Arc<RestartTrigger>,
    git_handle: Option<ServiceHandle<GitWorkspaceService>>,
    ephemeral_listen_port: bool,
    legacy_health_addr: Option<SocketAddr>,
    socket: Option<TcpSocket>,
    server_task: Option<TaskHandle>,
    legacy_health_task: Option<TaskHandle>,
    git_proxy_task: Option<TaskHandle>,
    tunnel_task: Option<TaskHandle>,
    shutdown_cancel: CancellationToken,
}

fn io_err(e: std::io::Error) -> FrameworkError {
    FrameworkError::InvalidConfig(e.to_string())
}

#[async_trait]
impl Lifecycle for AgentRpcModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let git = ctx.services.get::<GitWorkspaceService>(
            &ComponentRef::initiator("git-workspace"),
            "git-workspace",
        )?;
        self.git_handle = Some(git);
        let addr: SocketAddr = match self
            .config
            .listen_addr
            .parse::<SocketAddr>()
            .map_err(|e| FrameworkError::InvalidConfig(format!("bad listen_addr: {e}")))?
        {
            parsed if parsed.ip().is_loopback() => parsed,
            non_loopback => {
                tracing::warn!(
                    old_listen_addr = %non_loopback,
                    "non-loopback [modules.agent-rpc].listen_addr ignored in tunnel-only mode; binding 127.0.0.1:0"
                );
                if non_loopback.port() > 0 {
                    let compat = if non_loopback.is_ipv6() {
                        SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, non_loopback.port()))
                    } else {
                        SocketAddr::from(([127, 0, 0, 1], non_loopback.port()))
                    };
                    self.legacy_health_addr = Some(compat);
                }
                SocketAddr::from(([127, 0, 0, 1], 0))
            }
        };
        if self.legacy_health_addr.is_none()
            && let Some(raw_legacy) = self.config.legacy_health_addr.as_deref()
            && let Ok(parsed) = raw_legacy.trim().parse::<SocketAddr>()
            && parsed.ip().is_loopback()
            && parsed.port() > 0
        {
            self.legacy_health_addr = Some(parsed);
        }
        self.ephemeral_listen_port = addr.port() == 0;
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
        self.socket = Some(socket);
        Ok(())
    }

    async fn begin_shutdown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.shutdown_cancel.cancel();
        if let Some(task) = &self.tunnel_task {
            task.cancel();
        }
        if let Some(task) = &self.git_proxy_task {
            task.cancel();
        }
        if let Some(task) = &self.server_task {
            task.cancel();
        }
        if let Some(task) = &self.legacy_health_task {
            task.cancel();
        }
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(task) = &self.tunnel_task {
            let _ = task.wait_finished().await;
        }
        if let Some(task) = &self.git_proxy_task {
            let _ = task.wait_finished().await;
        }
        if let Some(task) = &self.server_task {
            let _ = task.wait_finished().await;
        }
        if let Some(task) = &self.legacy_health_task {
            let _ = task.wait_finished().await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.socket.take();
        self.server_task.take();
        self.legacy_health_task.take();
        self.git_proxy_task.take();
        self.tunnel_task.take();
        Ok(())
    }
}

#[async_trait]
impl Module for AgentRpcModule {
    fn descriptor(&self) -> ComponentDescriptor {
        agent_rpc_descriptor()
    }

    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let socket = self
            .socket
            .take()
            .ok_or_else(|| FrameworkError::InvalidConfig("agent-rpc socket missing".into()))?;
        let listener = socket.listen(256).map_err(io_err)?;
        let local_addr = listener.local_addr().map_err(io_err)?;
        let local_health_url = format!("http://{local_addr}/healthz");
        let state_dir = PathBuf::from(&self.config.update_state_dir);
        let state_dir_prune = state_dir.clone();
        drop(tokio::task::spawn_blocking(move || {
            prune_obsolete_staged_binaries(
                &state_dir_prune,
                "taskflow-agent",
                env!("CARGO_PKG_VERSION"),
            );
        }));
        let has_pending_verify = state_dir.join("pending-verify.json").exists();
        let write_health_url_file =
            self.config.update_state_dir != default_update_state_dir() || has_pending_verify;

        let control_url = self
            .config
            .control_url
            .trim()
            .trim_end_matches('/')
            .to_string();
        let node_id = self.config.node_id.trim().to_string();
        if control_url.is_empty() || node_id.is_empty() {
            return Err(FrameworkError::InvalidConfig(
                "agent-rpc requires non-empty control_url and node_id in tunnel-only mode".into(),
            ));
        }
        let external = ctx.event_hub.external();

        let rpc_state = AgentRpcState {
            external,
            git_handle: self.git_handle.clone().ok_or_else(|| {
                FrameworkError::InvalidConfig("agent-rpc git_handle missing".into())
            })?,
            hosting_mode: self.hosting_mode,
            service_name: self.service_name.clone(),
            restart_trigger: self.restart_trigger.clone(),
            update_state_dir: PathBuf::from(&self.config.update_state_dir),
            _legacy_update_http_proxy: (!self.config.update_http_proxy.trim().is_empty())
                .then(|| self.config.update_http_proxy.trim().to_string()),
            local_health_url: local_health_url.clone(),
            ephemeral_listen_port: self.ephemeral_listen_port,
            control_url: control_url.clone(),
            node_id: node_id.clone(),
            cluster_token: self.config.cluster_token.trim().to_string(),
            upgrade_in_progress: Arc::new(AtomicBool::new(false)),
            stage_state: Arc::new(Mutex::new(None)),
            stage_io_lock: Arc::new(tokio::sync::Mutex::new(())),
            shutdown_cancel: self.shutdown_cancel.clone(),
        };

        let tunnel_router = build_agent_tunnel_router(rpc_state.clone());
        let health_router = build_agent_health_router(rpc_state);

        let tunnel_handle = crate::agent_tunnel_client::AgentTunnelClientHandle::new();

        // Bind and configure the dedicated loopback-only BuiltinGit forwarder strictly BEFORE
        // spawning `tunnel_task` so the very first RPC arriving after HelloAck always sees
        // `builtin_git_tunnel` configured (symmetric with `begin_shutdown` stopping tunnel first).
        let git_proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(io_err)?;
        let git_proxy_addr = git_proxy_listener.local_addr().map_err(io_err)?;
        let local_git_secret = format!("tfgit_{}", uuid::Uuid::new_v4().simple());
        let git_proxy_router = build_local_builtin_git_proxy_router(LocalBuiltinGitProxyState {
            tunnel_handle: tunnel_handle.clone(),
            local_secret: local_git_secret.clone(),
        });
        if let Some(ref git_handle) = self.git_handle
            && let Ok(gl) = git_handle.acquire()
        {
            gl.configure_builtin_git_tunnel(
                control_url.clone(),
                format!("http://{git_proxy_addr}"),
                local_git_secret,
                tunnel_handle.clone(),
            );
        }
        self.git_proxy_task = Some(ctx.tasks.spawn(move |cancel| async move {
            axum::serve(git_proxy_listener, git_proxy_router)
                .with_graceful_shutdown(async move {
                    cancel.cancelled().await;
                })
                .await
                .map_err(|e| {
                    FrameworkError::InvalidConfig(format!("local builtin-git proxy error: {e}"))
                })
        })?);

        let tunnel_handle_loop = tunnel_handle;
        let tunnel_cfg = crate::agent_tunnel_client::AgentTunnelClientConfig {
            control_url: control_url.clone(),
            node_id: node_id.clone(),
            cluster_token: self.config.cluster_token.trim().to_string(),
            agent_version: env!("CARGO_PKG_VERSION").to_string(),
        };
        self.tunnel_task = Some(ctx.tasks.spawn(move |cancel| async move {
            crate::agent_tunnel_client::run_tunnel_client_loop_with_handle(
                tunnel_cfg,
                tunnel_router,
                tunnel_handle_loop,
                cancel,
            )
            .await;
            Ok(())
        })?);

        tracing::info!(
            addr = %local_addr,
            control_url = %control_url,
            node_id = %node_id,
            "agent loopback /healthz and outbound reverse tunnel active"
        );
        let shim_router = has_pending_verify.then(|| health_router.clone());
        self.server_task = Some(ctx.tasks.spawn(move |cancel| async move {
            axum::serve(listener, health_router)
                .with_graceful_shutdown(async move {
                    cancel.cancelled().await;
                })
                .await
                .map_err(|e| FrameworkError::InvalidConfig(format!("axum serve error: {e}")))
        })?);
        if let (Some(router), Some(compat_addr)) = (
            shim_router,
            self.legacy_health_addr
                .filter(|a| a.port() != local_addr.port()),
        ) {
            match tokio::net::TcpListener::bind(compat_addr).await {
                Ok(compat_listener) => {
                    tracing::info!(
                        compat_addr = %compat_addr,
                        "serving temporary loopback /healthz shim for legacy in-place upgrade watchdog"
                    );
                    self.legacy_health_task = Some(ctx.tasks.spawn(move |cancel| async move {
                        axum::serve(compat_listener, router)
                            .with_graceful_shutdown(async move {
                                tokio::select! {
                                    _ = cancel.cancelled() => {}
                                    _ = tokio::time::sleep(Duration::from_secs(60)) => {}
                                }
                            })
                            .await
                            .map_err(|e| {
                                FrameworkError::InvalidConfig(format!(
                                    "legacy healthz shim error: {e}"
                                ))
                            })
                    })?);
                }
                Err(err) => {
                    tracing::warn!(
                        compat_addr = %compat_addr,
                        error = %err,
                        "failed to bind temporary legacy /healthz shim; continuing"
                    );
                }
            }
        }
        if write_health_url_file {
            static HEALTH_TMP_SEQ: std::sync::atomic::AtomicU64 =
                std::sync::atomic::AtomicU64::new(0);
            let seq = HEALTH_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let health_url_file = state_dir.join("active-health-url.txt");
            if let Some(parent) = health_url_file.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let tmp_file = state_dir.join(format!(
                "active-health-url.{}.{}.tmp",
                std::process::id(),
                seq
            ));
            if std::fs::write(&tmp_file, format!("{local_health_url}\n")).is_ok() {
                let _ = std::fs::rename(&tmp_file, &health_url_file);
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct StageJobRuntime {
    job_id: String,
    sha256: String,
    status: AgentUpgradeStageStatus,
    downloaded_bytes: u64,
    total_bytes: u64,
    already_staged: bool,
    already_running_target: bool,
    message: String,
    cancel_token: CancellationToken,
}

impl StageJobRuntime {
    fn to_response(&self, accepted: bool) -> AgentUpgradeStageResponse {
        AgentUpgradeStageResponse {
            accepted,
            job_id: self.job_id.clone(),
            status: self.status,
            downloaded_bytes: self.downloaded_bytes,
            total_bytes: self.total_bytes,
            already_staged: self.already_staged,
            already_running_target: self.already_running_target,
            message: self.message.clone(),
        }
    }
}

struct StagePanicGuard {
    stage_state: Arc<Mutex<Option<StageJobRuntime>>>,
    job_id: String,
    armed: bool,
}

impl Drop for StagePanicGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(mut guard) = self.stage_state.lock()
            && let Some(cur) = guard.as_mut()
            && cur.job_id == self.job_id
            && cur.status == AgentUpgradeStageStatus::Downloading
        {
            cur.status = AgentUpgradeStageStatus::Failed;
            cur.message = "background pre-stage task terminated unexpectedly".to_string();
        }
    }
}

#[derive(Clone)]
struct AgentRpcState {
    external: ExternalEventHub,
    git_handle: ServiceHandle<GitWorkspaceService>,
    hosting_mode: HostingMode,
    service_name: Option<String>,
    restart_trigger: Arc<RestartTrigger>,
    update_state_dir: PathBuf,
    /// Preserved for `agent.toml` schema compatibility; LAN downloads from Control bypass external proxy.
    _legacy_update_http_proxy: Option<String>,
    local_health_url: String,
    ephemeral_listen_port: bool,
    control_url: String,
    node_id: String,
    cluster_token: String,
    upgrade_in_progress: Arc<AtomicBool>,
    stage_state: Arc<Mutex<Option<StageJobRuntime>>>,
    stage_io_lock: Arc<tokio::sync::Mutex<()>>,
    shutdown_cancel: CancellationToken,
}

fn build_agent_tunnel_router(rpc_state: AgentRpcState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/agent/v1/workspaces/prefetch", post(post_prefetch))
        .route("/agent/v1/workspaces/activate", post(post_activate))
        .route("/agent/v1/workspaces/gc", post(post_gc))
        .route("/agent/v1/workspaces/{ws_id}/quiesce", post(post_quiesce))
        .route("/agent/v1/workspaces/{ws_id}/action", post(post_action))
        .route(
            "/agent/v1/workspaces/{ws_id}/items/execute",
            post(post_execute_item),
        )
        .route("/agent/v1/workspaces/{ws_id}/runtime", get(get_runtime))
        .route(
            "/agent/v1/workspaces/{ws_id}/acp-profile-options",
            post(post_workspace_acp_profile_options),
        )
        .route("/agent/v1/workspaces/{ws_id}/stream", get(get_stream))
        .route("/agent/v1/workspaces/{ws_id}/input", post(post_input))
        .route(
            "/agent/v1/workspaces/{ws_id}/files/tree",
            get(get_workspace_files_tree),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/files/search",
            get(get_workspace_files_search),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/files/content",
            get(get_workspace_file_content),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/files/download",
            get(get_workspace_file_download),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/files/verify-paths",
            post(post_workspace_verify_paths),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/context-refresh/audit",
            post(post_workspace_context_refresh_audit),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/context-refresh/audit/{job_id}",
            get(get_workspace_context_refresh_audit),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/context-refresh/audit/{job_id}/cancel",
            post(post_workspace_context_refresh_audit_cancel),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/self-inspection/audit",
            post(post_workspace_self_inspection_audit),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/self-inspection/audit/{job_id}",
            get(get_workspace_self_inspection_audit),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/self-inspection/audit/{job_id}/cancel",
            post(post_workspace_self_inspection_audit_cancel),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/sync-files",
            post(post_sync_workspace_files),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/resources/sync",
            post(post_sync_workspace_resources),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/shared-context/sync",
            post(post_sync_workspace_shared_context),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/data-repo/push",
            post(post_push_data_repo),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/data-repo/refresh",
            post(post_refresh_data_repo),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/data-repo/config",
            post(post_sync_data_repo_config),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/metadata/sync",
            post(post_sync_workspace_metadata),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/guards/run",
            post(post_run_workspace_guards),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/tmp/stats",
            get(get_workspace_tmp_stats),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/tmp/clean",
            post(post_clean_workspace_tmp),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/git/compact",
            post(post_compact_workspace_git),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/chat-attachments",
            post(post_upload_chat_attachments).layer(DefaultBodyLimit::max(32 * 1024 * 1024)),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/git-status",
            post(post_workspace_git_status),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/git-diff/files",
            post(post_workspace_git_diff_files),
        )
        .route(
            "/agent/v1/workspaces/{ws_id}/git-diff/file",
            post(post_workspace_git_diff_file),
        )
        .route("/agent/v1/triage/run", post(post_triage_run))
        .route("/agent/v1/preflight/tools", post(post_preflight_tools))
        .route("/agent/v1/profiles/refresh", post(post_refresh_profiles))
        .route("/agent/v1/upgrade/stage", post(post_upgrade_stage))
        .route(
            "/agent/v1/upgrade/stage/{job_id}",
            get(get_upgrade_stage).delete(delete_upgrade_stage),
        )
        .route("/agent/v1/upgrade", post(post_upgrade))
        .with_state(rpc_state)
}

fn build_agent_health_router(rpc_state: AgentRpcState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .with_state(rpc_state)
}

#[derive(Clone)]
struct LocalBuiltinGitProxyState {
    tunnel_handle: crate::agent_tunnel_client::AgentTunnelClientHandle,
    local_secret: String,
}

fn build_local_builtin_git_proxy_router(state: LocalBuiltinGitProxyState) -> Router {
    Router::new()
        .route("/git/{ws_repo}/info/refs", get(proxy_local_builtin_git))
        .route(
            "/git/{ws_repo}/git-upload-pack",
            post(proxy_local_builtin_git),
        )
        .route(
            "/git/{ws_repo}/git-receive-pack",
            post(proxy_local_builtin_git),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(state)
}

async fn proxy_local_builtin_git(
    State(st): State<LocalBuiltinGitProxyState>,
    req: axum::extract::Request,
) -> Response {
    let secret_hdr = req
        .headers()
        .get("x-taskflow-local-git-secret")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !constant_time_eq(secret_hdr.as_bytes(), st.local_secret.as_bytes()) {
        return (
            axum::http::StatusCode::FORBIDDEN,
            "invalid local builtin-git secret",
        )
            .into_response();
    }
    let method = req.method().clone();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| req.uri().path().to_string());
    if !taskflow_proto::is_valid_builtin_git_tunnel_path(method.as_str(), &path_and_query) {
        return (
            axum::http::StatusCode::FORBIDDEN,
            "disallowed builtin-git path or method",
        )
            .into_response();
    }
    let Some(session) = st.tunnel_handle.active_builtin_git_session() else {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "builtin-git reverse tunnel is not connected",
        )
            .into_response();
    };
    let raw_headers: Vec<(String, String)> = req
        .headers()
        .iter()
        .filter(|(k, _)| {
            !k.as_str()
                .eq_ignore_ascii_case("x-taskflow-local-git-secret")
        })
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|val| (k.as_str().to_string(), val.to_string()))
        })
        .collect();
    let fwd_headers = taskflow_proto::filter_tunnel_headers(raw_headers);
    let body = req.into_body();
    let resp = match session
        .send_streaming_request(
            method.as_str(),
            &path_and_query,
            fwd_headers,
            body,
            Duration::from_secs(600),
        )
        .await
    {
        Ok(r) => r,
        Err(err) => {
            let safe_err = crate::git_workspace::sanitize_git_error_summary_with_secrets(
                &err,
                240,
                &[st.local_secret.as_str()],
            );
            return (
                axum::http::StatusCode::BAD_GATEWAY,
                format!("builtin-git reverse tunnel failed: {safe_err}"),
            )
                .into_response();
        }
    };
    let mut builder = Response::builder().status(resp.status);
    for (k, v) in taskflow_proto::filter_tunnel_headers(resp.headers) {
        if let (Ok(name), Ok(val)) = (
            axum::http::header::HeaderName::from_bytes(k.as_bytes()),
            axum::http::header::HeaderValue::from_str(&v),
        ) {
            builder = builder.header(name, val);
        }
    }
    let out_body = match resp.body {
        Some(stream) => Body::from_stream(stream),
        None => Body::empty(),
    };
    builder.body(out_body).unwrap_or_else(|_| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "failed building builtin-git proxy response",
        )
            .into_response()
    })
}

struct UpgradeFlightGuard {
    flag: Arc<AtomicBool>,
    armed: bool,
}

impl UpgradeFlightGuard {
    fn acquire(flag: Arc<AtomicBool>) -> Result<Self, TaskFlowError> {
        if flag
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(TaskFlowError::Conflict(
                "agent upgrade already in progress".into(),
            ));
        }
        Ok(Self { flag, armed: true })
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for UpgradeFlightGuard {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(false, Ordering::SeqCst);
        }
    }
}

struct RpcHttpError(TaskFlowError);

impl From<TaskFlowError> for RpcHttpError {
    fn from(value: TaskFlowError) -> Self {
        Self(value)
    }
}

impl IntoResponse for RpcHttpError {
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

fn verify_cluster_token(expected: &str, headers: &HeaderMap) -> Result<(), RpcHttpError> {
    if expected.is_empty() {
        return Ok(());
    }
    let provided = headers
        .get("X-TaskFlow-Cluster-Token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("");
    if !constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
        return Err(TaskFlowError::Unauthorized(
            "invalid or missing X-TaskFlow-Cluster-Token".into(),
        )
        .into());
    }
    Ok(())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff: u8 = (a.len() != b.len()) as u8;
    for i in 0..max_len {
        let ba = *a.get(i).unwrap_or(&0);
        let bb = *b.get(i).unwrap_or(&0);
        diff |= ba ^ bb;
    }
    diff == 0
}

fn map_err(e: FrameworkError) -> TaskFlowError {
    if matches!(e, FrameworkError::CanceledBeforeStart(_)) {
        return TaskFlowError::Conflict(format!(
            "workspace is busy with another operation; please retry shortly ({e})"
        ));
    }
    if matches!(e, FrameworkError::Indeterminate(_)) {
        return TaskFlowError::Internal(format!(
            "agent hub timeout ({e}): operation may still be running in background; check git/network speed or retry shortly"
        ));
    }
    TaskFlowError::Internal(format!("agent hub error: {e}"))
}

fn reject_if_upgrading(flag: &AtomicBool) -> Result<(), RpcHttpError> {
    if flag.load(Ordering::Acquire) {
        return Err(TaskFlowError::NodeBusy(
            "agent upgrade in progress; please retry after restart".into(),
        )
        .into());
    }
    Ok(())
}

fn reject_if_activating(
    git_handle: &ServiceHandle<GitWorkspaceService>,
    ws_id: &str,
) -> Result<(), RpcHttpError> {
    if let Ok(git) = git_handle.acquire()
        && git.is_workspace_activating(ws_id)
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace {ws_id} is initializing on node; please retry shortly"
        ))
        .into());
    }
    Ok(())
}

async fn healthz(State(s): State<AgentRpcState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "hosting_mode": s.hosting_mode.as_str(),
    }))
}

const AGENT_HUB_ADMISSION_TIMEOUT: Duration = Duration::from_secs(5);

fn request_agent_hub<'a, T, R>(
    external: &'a ExternalEventHub,
    topic: &'static str,
    destination: Destination,
    request: T,
    options: MessageOptions,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = FrameworkResult<RequestHandle<R>>> + Send + 'a>,
>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
{
    Box::pin(external.request_wait(
        topic,
        destination,
        request,
        options,
        AGENT_HUB_ADMISSION_TIMEOUT,
    ))
}

async fn post_prefetch(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    Json(mut req): Json<PrefetchWorkspaceRequest>,
) -> Result<Json<PrefetchWorkspaceResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    req.git_repo_url = resolve_control_relative_url(&s.control_url, &req.git_repo_url);
    let has_pds = req.process_data_store.as_ref().is_some_and(|c| c.enabled);
    let lane = req.workspace_id.clone();
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_PREFETCH,
        Destination::Component(ComponentRef::initiator("git-workspace")),
        WorkspacePrefetchMsg(req),
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let timeout = if has_pds {
        Duration::from_secs(1200)
    } else {
        Duration::from_secs(960)
    };
    let reply = handle.wait(timeout).await.map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_activate(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    Json(mut req): Json<ActivateWorkspaceRequest>,
) -> Result<Json<ActivateWorkspaceResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    reject_if_activating(&s.git_handle, &req.workspace_id)?;
    req.runtime_spec.git_repo_url =
        resolve_control_relative_url(&s.control_url, &req.runtime_spec.git_repo_url);
    if req
        .runtime_spec
        .orchestrator_api_url
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .is_empty()
        && !s.control_url.is_empty()
    {
        req.runtime_spec.orchestrator_api_url = Some(s.control_url.clone());
    }
    let has_pds = req
        .runtime_spec
        .process_data_store
        .as_ref()
        .is_some_and(|c| c.enabled);
    let lane = req.workspace_id.clone();
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_ACTIVATE,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceActivateMsg(req),
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let timeout = if has_pds {
        Duration::from_secs(1200)
    } else {
        Duration::from_secs(960)
    };
    let reply = handle.wait(timeout).await.map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_gc(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    Json(req): Json<GcWorkspaceRequest>,
) -> Result<Json<GcWorkspaceResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let lane = req.workspace_id.clone();
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_GC,
        Destination::Component(ComponentRef::initiator("git-workspace")),
        WorkspaceGcMsg(req),
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_err)?;
    let resp: GcWorkspaceResponse = decode_reply(reply)?;
    if resp.scheduled && !resp.skipped_newer_epoch {
        let ws_id = resp.workspace_id.clone();
        let _ = Box::pin(s.external.publish_wait(
            AGENT_WORKSPACE_FENCED,
            Destination::Component(ComponentRef::module("session-supervisor")),
            WorkspaceFencedEvent {
                workspace_id: ws_id.clone(),
                expected_epoch: Some(resp.expected_epoch),
            },
            MessageOptions {
                lane_key: Some(ws_id),
                ..Default::default()
            },
            Duration::from_secs(2),
        ))
        .await;
    }
    Ok(Json(resp))
}

async fn post_quiesce(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<QuiesceWorkspaceRequest>,
) -> Result<Json<QuiesceWorkspaceResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    req.workspace_id = ws_id.clone();
    req.git_repo_url = resolve_control_relative_url(&s.control_url, &req.git_repo_url);
    let timeout = Duration::from_secs(req.timeout_sec.saturating_add(10));
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_QUIESCE,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceQuiesceMsg(req),
        MessageOptions {
            lane_key: Some(ws_id),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle.wait(timeout).await.map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_action(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<AgentWorkspaceActionRequest>,
) -> Result<Json<AgentWorkspaceActionResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    if let Some(ref mut u) = req.git_repo_url {
        *u = resolve_control_relative_url(&s.control_url, u);
    }
    if matches!(req.action, WorkspaceAction::Start | WorkspaceAction::Resume) {
        reject_if_upgrading(&s.upgrade_in_progress)?;
    }
    reject_if_activating(&s.git_handle, &ws_id)?;
    let is_item_stop = req.keep_workspace_active;
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_ACTION,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceActionMsg {
            workspace_id: ws_id.clone(),
            req,
        },
        MessageOptions {
            lane_key: Some(ws_id),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let wait_timeout = if is_item_stop {
        Duration::from_secs(30)
    } else {
        Duration::from_secs(90)
    };
    let reply = handle.wait(wait_timeout).await.map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_execute_item(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(req): Json<ExecuteWorkspaceItemRequest>,
) -> Result<Json<ExecuteWorkspaceItemResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    reject_if_activating(&s.git_handle, &ws_id)?;
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_ITEM_EXECUTE,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceExecuteItemMsg {
            workspace_id: ws_id.clone(),
            req,
        },
        MessageOptions {
            lane_key: Some(ws_id),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn get_runtime(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<RuntimeSnapshotQuery>,
) -> Result<Json<HostedWorkspaceSnapshot>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_RUNTIME_QUERY,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceRuntimeQueryMsg {
            workspace_id: ws_id.clone(),
            tail_lines: q.tail_lines.clamp(1, 2000),
        },
        MessageOptions {
            lane_key: Some(format!("read:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

#[derive(Debug, Deserialize, Default)]
struct StreamQuery {
    since_seq: Option<u64>,
}

async fn get_stream(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<StreamQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_activating(&s.git_handle, &ws_id)?;
    let since_seq = q
        .since_seq
        .or_else(|| {
            headers
                .get("Last-Event-ID")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<u64>().ok())
        })
        .unwrap_or(0);

    let handle = request_agent_hub::<_, TaskFlowResult<WorkspaceStreamSubscription>>(
        &s.external,
        AGENT_WORKSPACE_STREAM_SUB,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceStreamSubscribeMsg {
            workspace_id: ws_id.clone(),
            since_seq,
        },
        MessageOptions {
            lane_key: Some(format!("read:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let sub_arc = handle.wait(Duration::from_secs(5)).await.map_err(map_err)?;
    let sub_res = Arc::try_unwrap(sub_arc)
        .map_err(|_| TaskFlowError::Internal("duplicate stream subscription handle".into()))?;
    let sub = sub_res?;

    let mut last_seq = since_seq;
    let mut initial = Vec::new();
    if let Some(notice) = sub.truncation_notice {
        if let Some(seq) = event_seq(&notice) {
            last_seq = last_seq.max(seq);
        }
        initial.push(Ok::<Event, Infallible>(to_sse_event(&notice)));
    }
    for ev in sub.backfill {
        if let Some(seq) = event_seq(&ev) {
            if seq <= last_seq {
                continue;
            }
            last_seq = seq;
        }
        initial.push(Ok(to_sse_event(&ev)));
    }

    let initial_stream = futures_util::stream::iter(initial);
    let rx = sub.rx;
    let live_stream =
        futures_util::stream::unfold((rx, last_seq), |(mut rx, mut seq_floor)| async move {
            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        if let Some(seq) = event_seq(&ev) {
                            if seq <= seq_floor {
                                continue;
                            }
                            seq_floor = seq;
                        }
                        return Some((Ok::<Event, Infallible>(to_sse_event(&ev)), (rx, seq_floor)));
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                }
            }
        });

    Ok(Sse::new(initial_stream.chain(live_stream))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

fn event_seq(ev: &ConsoleStreamEvent) -> Option<u64> {
    match ev {
        ConsoleStreamEvent::Output { chunk } => Some(chunk.seq),
        ConsoleStreamEvent::SessionUpdate { update } => Some(update.seq),
        ConsoleStreamEvent::SystemEvent { seq, .. } => Some(*seq),
        _ => None,
    }
}

fn to_sse_event(ev: &ConsoleStreamEvent) -> Event {
    let name = match ev {
        ConsoleStreamEvent::Output { .. } => "output",
        ConsoleStreamEvent::SessionUpdate { .. } => "session_update",
        ConsoleStreamEvent::StateChanged { .. } => "state_changed",
        ConsoleStreamEvent::AwaitingInput { .. } => "awaiting_input",
        ConsoleStreamEvent::ProposedItems { .. } => "proposed_items",
        ConsoleStreamEvent::SystemEvent { .. } => "system_event",
    };
    let json_data = serde_json::to_string(ev).unwrap_or_else(|_| "{}".to_string());
    let mut event = Event::default().event(name).data(json_data);
    if let Some(seq) = event_seq(ev) {
        event = event.id(seq.to_string());
    }
    event
}

async fn post_input(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(cmd): Json<WorkspaceInputCommand>,
) -> Result<Json<WorkspaceInputAck>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    reject_if_activating(&s.git_handle, &ws_id)?;
    let is_lifecycle_close = matches!(
        cmd.payload,
        WorkspaceInputPayload::CloseSession { .. }
            | WorkspaceInputPayload::CompleteSessionTurn { .. }
    );
    let is_append_turn = matches!(cmd.payload, WorkspaceInputPayload::AppendTurn { .. });
    let is_send_turn = matches!(cmd.payload, WorkspaceInputPayload::SendTurn { .. });
    // Isolate `AppendTurn` onto its own per-workspace lane so a mid-turn append waiting for
    // steering/ack never head-of-line blocks `Interrupt`, `AnswerInteraction`, or lifecycle actions.
    let lane_key = if is_lifecycle_close {
        format!("input-lifecycle:{ws_id}")
    } else if is_append_turn {
        format!("input-append:{ws_id}")
    } else {
        ws_id.clone()
    };
    let wait_timeout = if is_lifecycle_close || is_send_turn {
        Duration::from_secs(30)
    } else if is_append_turn {
        Duration::from_secs(14)
    } else {
        Duration::from_secs(15)
    };
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_INPUT,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceInputMsg {
            workspace_id: ws_id.clone(),
            cmd,
        },
        MessageOptions {
            lane_key: Some(lane_key),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle.wait(wait_timeout).await.map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

fn staged_binary_path(
    state_dir: &std::path::Path,
    target_version: &str,
) -> Result<PathBuf, TaskFlowError> {
    taskflow_updater::staged_binary_path(state_dir, "taskflow-agent", target_version)
        .map_err(TaskFlowError::InvalidRequest)
}

fn build_agent_package_client(cluster_token: &str) -> Result<reqwest::Client, TaskFlowError> {
    let mut headers = HeaderMap::new();
    let tok = cluster_token.trim();
    if !tok.is_empty()
        && let Ok(val) = reqwest::header::HeaderValue::from_str(tok)
    {
        headers.insert("X-TaskFlow-Cluster-Token", val);
    }
    build_direct_streaming_http_client_with_headers(
        concat!("TaskFlow-Agent/", env!("CARGO_PKG_VERSION")),
        Duration::from_secs(15),
        Duration::from_secs(45),
        headers,
    )
    .map_err(TaskFlowError::UpdateFailed)
}

fn trigger_staged_artifact_heartbeat(external: &ExternalEventHub) {
    let _ = external.publish(
        AGENT_HEARTBEAT_TRIGGER,
        Destination::Component(ComponentRef::module("heartbeat-reporter")),
        HeartbeatTriggerMsg,
        MessageOptions::default(),
        PublishPolicy::DropNewest,
    );
}

async fn check_staged_binary_valid(
    staged_path: PathBuf,
    expected_sha256: String,
) -> Result<Option<u64>, TaskFlowError> {
    tokio::task::spawn_blocking(move || -> Result<Option<u64>, TaskFlowError> {
        let valid = verify_cached_file_fast(&staged_path, &expected_sha256)
            .map_err(TaskFlowError::UpdateFailed)?;
        if !valid {
            return Ok(None);
        }
        let size = std::fs::metadata(&staged_path)
            .map(|m| m.len())
            .unwrap_or(0);
        Ok(Some(size))
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("verify staged binary task join error: {e}")))?
}

async fn download_and_finalize_stage<F>(
    http: &reqwest::Client,
    package_url: &str,
    state_dir: &std::path::Path,
    target_version: &str,
    expected_sha256: &str,
    expected_size: Option<u64>,
    on_progress: F,
) -> Result<(u64, bool), TaskFlowError>
where
    F: FnMut(u64, u64) + Send,
{
    let (_staged_path, size, already_staged) = predownload_and_stage_binary(
        http,
        package_url,
        state_dir,
        "taskflow-agent",
        target_version,
        expected_sha256,
        expected_size,
        DownloadOptions::default(),
        on_progress,
    )
    .await
    .map_err(|e| TaskFlowError::UpdateFailed(format!("download/verify agent package: {e}")))?;
    Ok((size, already_staged))
}

async fn post_upgrade_stage(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    Json(mut req): Json<AgentUpgradeStageRequest>,
) -> Result<(StatusCode, Json<AgentUpgradeStageResponse>), RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let staged_path = staged_binary_path(&s.update_state_dir, &req.target_version)?;
    if normalize_version_str(env!("CARGO_PKG_VERSION"))
        == normalize_version_str(&req.target_version)
    {
        return Ok((
            StatusCode::OK,
            Json(AgentUpgradeStageResponse {
                accepted: true,
                job_id: req.job_id,
                status: AgentUpgradeStageStatus::Staged,
                downloaded_bytes: 0,
                total_bytes: req.expected_size_bytes,
                already_staged: false,
                already_running_target: true,
                message: "agent already running target version".to_string(),
            }),
        ));
    }
    if req.sha256.trim().is_empty() {
        return Err(
            TaskFlowError::InvalidRequest("missing required sha256 checksum".into()).into(),
        );
    }
    if !is_valid_sha256_hex(&req.sha256) {
        return Err(TaskFlowError::InvalidRequest(
            "invalid required sha256 checksum format".into(),
        )
        .into());
    }
    req.package_url = validate_agent_package_url(&s.control_url, &req.package_url)?;

    {
        let st = s.stage_state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = st.as_ref()
            && cur.status == AgentUpgradeStageStatus::Downloading
        {
            if cur.job_id == req.job_id {
                return Ok((StatusCode::ACCEPTED, Json(cur.to_response(true))));
            }
            cur.cancel_token.cancel();
        }
    }

    if let Some(size) = check_staged_binary_valid(staged_path.clone(), req.sha256.clone()).await? {
        let mut st = s.stage_state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = st.as_ref()
            && cur.status == AgentUpgradeStageStatus::Downloading
            && !cur.cancel_token.is_cancelled()
            && cur.job_id != req.job_id
        {
            return Err(TaskFlowError::Conflict(format!(
                "another pre-stage job {} is already downloading",
                cur.job_id
            ))
            .into());
        }
        let rt = StageJobRuntime {
            job_id: req.job_id,
            sha256: req.sha256,
            status: AgentUpgradeStageStatus::Staged,
            downloaded_bytes: size,
            total_bytes: size,
            already_staged: true,
            already_running_target: false,
            message: "binary already pre-staged".to_string(),
            cancel_token: CancellationToken::new(),
        };
        let resp = rt.to_response(true);
        *st = Some(rt);
        drop(st);
        trigger_staged_artifact_heartbeat(&s.external);
        return Ok((StatusCode::OK, Json(resp)));
    }

    let http = build_agent_package_client(&s.cluster_token)?;
    let job_id_bg = req.job_id.clone();
    let expected_sha = req.sha256.clone();
    let job_cancel = s.shutdown_cancel.child_token();
    let initial_rt = StageJobRuntime {
        job_id: req.job_id.clone(),
        sha256: expected_sha.clone(),
        status: AgentUpgradeStageStatus::Downloading,
        downloaded_bytes: 0,
        total_bytes: req.expected_size_bytes,
        already_staged: false,
        already_running_target: false,
        message: "pre-staging agent package in background".to_string(),
        cancel_token: job_cancel.clone(),
    };
    let initial_resp = initial_rt.to_response(true);
    {
        let mut st = s.stage_state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = st.as_ref()
            && cur.status == AgentUpgradeStageStatus::Downloading
        {
            if cur.job_id == req.job_id {
                return Ok((StatusCode::ACCEPTED, Json(cur.to_response(true))));
            }
            cur.cancel_token.cancel();
        }
        *st = Some(initial_rt);
    }

    let stage_state_bg = s.stage_state.clone();
    let stage_io_lock = s.stage_io_lock.clone();
    let pkg_url_bg = req.package_url;
    let state_dir_bg = s.update_state_dir.clone();
    let target_ver_bg = req.target_version.clone();
    let external_bg = s.external.clone();
    let expected_size = (req.expected_size_bytes > 0).then_some(req.expected_size_bytes);
    tokio::spawn(async move {
        let mut panic_guard = StagePanicGuard {
            stage_state: stage_state_bg.clone(),
            job_id: job_id_bg.clone(),
            armed: true,
        };
        let io_guard = tokio::select! {
            biased;
            _ = job_cancel.cancelled() => {
                if let Ok(mut g) = stage_state_bg.lock()
                    && let Some(cur) = g.as_mut()
                    && cur.job_id == job_id_bg
                    && cur.status == AgentUpgradeStageStatus::Downloading
                {
                    cur.status = AgentUpgradeStageStatus::Failed;
                    cur.message = "pre-stage cancelled".to_string();
                }
                panic_guard.armed = false;
                return;
            }
            g = stage_io_lock.lock() => g,
        };

        let mut last_tick = std::time::Instant::now();
        let mut last_bytes = 0u64;
        let state_prog = stage_state_bg.clone();
        let jid_prog = job_id_bg.clone();
        let res = tokio::select! {
            biased;
            _ = job_cancel.cancelled() => Err(TaskFlowError::Conflict("pre-stage cancelled".into())),
            dl = download_and_finalize_stage(
                &http,
                &pkg_url_bg,
                &state_dir_bg,
                &target_ver_bg,
                &expected_sha,
                expected_size,
                move |done, total| {
                    let elapsed = last_tick.elapsed() >= Duration::from_millis(250);
                    let delta = done.saturating_sub(last_bytes) >= 512 * 1024;
                    if elapsed || delta || (total > 0 && done >= total) {
                        if let Ok(mut guard) = state_prog.try_lock()
                            && let Some(cur) = guard.as_mut()
                            && cur.job_id == jid_prog
                            && cur.status == AgentUpgradeStageStatus::Downloading
                        {
                            cur.downloaded_bytes = done;
                            cur.total_bytes = total;
                        }
                        last_tick = std::time::Instant::now();
                        last_bytes = done;
                    }
                },
            ) => dl,
        };
        drop(io_guard);

        let mut notify_hb = false;
        {
            let mut guard = stage_state_bg.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cur) = guard.as_mut()
                && cur.job_id == job_id_bg
            {
                match res {
                    Ok((written, already_staged)) => {
                        cur.status = AgentUpgradeStageStatus::Staged;
                        cur.downloaded_bytes = written;
                        cur.total_bytes = written;
                        cur.already_staged = already_staged;
                        cur.message = "binary pre-staged and verified".to_string();
                        notify_hb = true;
                    }
                    Err(err) => {
                        cur.status = AgentUpgradeStageStatus::Failed;
                        cur.message = err.to_string();
                    }
                }
            }
        }
        if notify_hb {
            trigger_staged_artifact_heartbeat(&external_bg);
        }
        panic_guard.armed = false;
    });

    Ok((StatusCode::ACCEPTED, Json(initial_resp)))
}

async fn delete_upgrade_stage(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(job_id): AxumPath<String>,
) -> Result<Json<Value>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let mut cancelled = false;
    let mut st = s.stage_state.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(cur) = st.as_mut()
        && cur.job_id == job_id
        && cur.status == AgentUpgradeStageStatus::Downloading
    {
        cur.cancel_token.cancel();
        cur.status = AgentUpgradeStageStatus::Failed;
        cur.message = "pre-stage cancelled".to_string();
        cancelled = true;
    }
    Ok(Json(serde_json::json!({
        "cancelled": cancelled,
        "job_id": job_id,
    })))
}

async fn get_upgrade_stage(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(job_id): AxumPath<String>,
) -> Result<Json<AgentUpgradeStageResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let st = s.stage_state.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(cur) = st.as_ref()
        && cur.job_id == job_id
    {
        return Ok(Json(cur.to_response(true)));
    }
    Err(TaskFlowError::NotFound(format!("pre-stage job {job_id} not found")).into())
}

async fn post_upgrade(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    Json(mut req): Json<AgentUpgradeRequest>,
) -> Result<(StatusCode, Json<AgentUpgradeResponse>), RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    if normalize_version_str(env!("CARGO_PKG_VERSION"))
        == normalize_version_str(&req.target_version)
    {
        return Ok((
            StatusCode::OK,
            Json(AgentUpgradeResponse {
                accepted: true,
                job_id: req.job_id,
                hosting_mode: s.hosting_mode,
                message: "agent already running target version".to_string(),
                already_at_target: true,
                reused_prestaged: false,
            }),
        ));
    }

    if !is_valid_sha256_hex(&req.sha256) {
        return Err(
            TaskFlowError::InvalidRequest("invalid or missing sha256 checksum".into()).into(),
        );
    }
    req.package_url = validate_agent_package_url(&s.control_url, &req.package_url)?;
    let staged_path = staged_binary_path(&s.update_state_dir, &req.target_version)?;
    let guard = UpgradeFlightGuard::acquire(s.upgrade_in_progress.clone())?;

    let activating_ids = s
        .git_handle
        .acquire()
        .map(|gl| gl.list_activating_workspace_ids())
        .unwrap_or_default();
    if !activating_ids.is_empty() {
        return Err(TaskFlowError::NodeBusy(format!(
            "agent still has {} initializing workspace(s): {}",
            activating_ids.len(),
            activating_ids.join(", ")
        ))
        .into());
    }

    let snapshot_handle = request_agent_hub::<_, Vec<HostedWorkspaceReport>>(
        &s.external,
        AGENT_WORKSPACES_SNAPSHOT,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspacesSnapshotMsg,
        MessageOptions {
            lane_key: Some("__snapshot__".into()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let hosted = snapshot_handle
        .wait(Duration::from_secs(3))
        .await
        .map_err(map_err)?;
    let busy_ids: Vec<&str> = hosted
        .iter()
        .filter(|h| {
            h.has_active_execution
                || matches!(
                    h.status,
                    WorkspaceStatus::Active
                        | WorkspaceStatus::AwaitingInput
                        | WorkspaceStatus::Migrating
                )
        })
        .map(|h| h.workspace_id.as_str())
        .collect();
    if !busy_ids.is_empty() {
        return Err(TaskFlowError::NodeBusy(format!(
            "agent still has {} actively executing/quiescing workspace(s): {}",
            busy_ids.len(),
            busy_ids.join(", ")
        ))
        .into());
    }

    // If a background pre-stage for the exact same sha256 is in flight, briefly await it (up to 30s).
    // Any still-running background pre-stage (same or different sha) is cancelled before acquiring `stage_io_lock`
    // so `.part.<sha12>` and `.staged` are never accessed concurrently.
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let in_flight_same = {
            let st = s.stage_state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cur) = st.as_ref()
                && cur.status == AgentUpgradeStageStatus::Downloading
            {
                if cur.sha256.eq_ignore_ascii_case(req.sha256.trim()) {
                    true
                } else {
                    cur.cancel_token.cancel();
                    false
                }
            } else {
                false
            }
        };
        if !in_flight_same || tokio::time::Instant::now() >= wait_deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    {
        let st = s.stage_state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = st.as_ref()
            && cur.status == AgentUpgradeStageStatus::Downloading
        {
            cur.cancel_token.cancel();
        }
    }

    let _stage_io_guard = s.stage_io_lock.lock().await;
    let reused_prestaged = check_staged_binary_valid(staged_path.clone(), req.sha256.clone())
        .await?
        .is_some();
    if !reused_prestaged {
        let http = build_agent_package_client(&s.cluster_token)?;
        let _ = download_and_finalize_stage(
            &http,
            &req.package_url,
            &s.update_state_dir,
            &req.target_version,
            &req.sha256,
            (req.expected_size_bytes > 0).then_some(req.expected_size_bytes),
            |_, _| {},
        )
        .await?;
    }

    // Always run live upgrade pre-quiesce even if the pre-download snapshot was empty,
    // so any in-flight activation that raced with UpgradeFlightGuard::acquire is caught.
    let q_handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_PREPARE_UPGRADE_QUIESCE,
        Destination::Component(ComponentRef::module("session-supervisor")),
        UpgradeQuiesceMsg,
        MessageOptions {
            lane_key: Some("__upgrade__".into()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let q_reply = q_handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    let _: Value = decode_reply(q_reply)?;

    let health_url_arg = if s.ephemeral_listen_port {
        String::new()
    } else {
        s.local_health_url.clone()
    };
    let staged_for_swap = staged_path.clone();
    let backup_dir = s.update_state_dir.join("backup");
    let state_dir_for_swap = s.update_state_dir.clone();
    let job_id_for_swap = req.job_id.clone();
    let target_ver_for_swap = req.target_version.clone();
    let hosting_mode_for_swap = s.hosting_mode;
    let service_name_for_swap = s.service_name.clone();
    let (backup_path, plan) = tokio::task::spawn_blocking(move || {
        stage_and_swap_binary(
            &staged_for_swap,
            &backup_dir,
            &state_dir_for_swap,
            &job_id_for_swap,
            UpdateRole::Agent,
            env!("CARGO_PKG_VERSION"),
            &target_ver_for_swap,
            hosting_mode_for_swap,
            &health_url_arg,
            service_name_for_swap.as_deref(),
        )
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("stage/swap join error: {e}")))?
    .map_err(|e| TaskFlowError::UpdateFailed(format!("stage/swap agent binary: {e}")))?;

    let backup_dir_prune = s.update_state_dir.join("backup");
    let _ = tokio::task::spawn_blocking(move || {
        prune_old_entries_keep_latest_protected(
            &backup_dir_prune,
            3,
            None,
            &[backup_path.as_path()],
        );
    })
    .await;

    let trigger = s.restart_trigger.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        trigger.trigger(plan);
    });
    guard.disarm();

    Ok((
        StatusCode::ACCEPTED,
        Json(AgentUpgradeResponse {
            accepted: true,
            job_id: req.job_id,
            hosting_mode: s.hosting_mode,
            message: "upgrade staged; restarting agent".to_string(),
            already_at_target: false,
            reused_prestaged,
        }),
    ))
}

#[derive(Deserialize)]
struct ContainerRepoManifest {
    #[serde(default)]
    repos: Vec<ContainerRepoEntry>,
}

#[derive(Deserialize)]
struct ContainerRepoEntry {
    repo_id: String,
    #[serde(default)]
    display_name: Option<String>,
    mount_path: String,
    #[serde(default)]
    git_repo_url: String,
    #[serde(default)]
    sync_policy: DataRepoSyncPolicy,
    #[serde(default)]
    role: DataRepoRole,
}

fn resolve_data_manifest_path(
    s: &AgentRpcState,
    ws_id: &str,
    work_dir: Option<&str>,
    data_root: &std::path::Path,
) -> PathBuf {
    if let Ok(git) = s.git_handle.acquire() {
        let ws_dir = git
            .resolve_existing_workspace_dir(ws_id, work_dir)
            .unwrap_or_else(|_| git.workspace_dir(ws_id, work_dir));
        let ws_manifest = ws_dir.join(".taskflow/data_repos.json");
        if ws_manifest.is_file() {
            return ws_manifest;
        }
    }
    data_root.join(".taskflow-data-repos.json")
}

async fn resolve_multi_repo_mount_in_agent(
    s: &AgentRpcState,
    ws_id: &str,
    work_dir: Option<&str>,
    raw_rid: &str,
    fallback_mount_path: Option<&str>,
) -> Result<(PathBuf, String, PathBuf), RpcHttpError> {
    let data_root = {
        let git = s
            .git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        git.resolve_existing_data_dir(ws_id, work_dir)?
    };
    let manifest_path = resolve_data_manifest_path(s, ws_id, work_dir, &data_root);
    let manifest_bytes = match tokio::fs::read(&manifest_path).await {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if let Some(clean_mount_arg) =
                fallback_mount_path.map(str::trim).filter(|v| !v.is_empty())
            {
                let (clean_mount, sub_root) = GitWorkspaceService::resolve_safe_subrepo_dir(
                    &data_root,
                    clean_mount_arg,
                    "mount_path",
                )?;
                return Ok((data_root, clean_mount, sub_root));
            }
            return Err(TaskFlowError::NotFound(format!(
                "multi-repo manifest unavailable for repo_id '{raw_rid}' in workspace '{ws_id}'"
            ))
            .into());
        }
        Err(e) => {
            return Err(TaskFlowError::Internal(format!(
                "read multi-repo manifest failed for repo_id '{raw_rid}' in workspace '{ws_id}': {e}"
            ))
            .into());
        }
    };
    let manifest = serde_json::from_slice::<ContainerRepoManifest>(&manifest_bytes)
        .map_err(|e| TaskFlowError::Internal(format!("parse multi-repo manifest failed: {e}")))?;
    let Some(entry) = manifest
        .repos
        .iter()
        .find(|r| r.repo_id.eq_ignore_ascii_case(raw_rid))
    else {
        return Err(TaskFlowError::NotFound(format!(
            "repo_id '{raw_rid}' not found in workspace '{ws_id}'"
        ))
        .into());
    };
    let (clean_mount, sub_root) =
        GitWorkspaceService::resolve_safe_subrepo_dir(&data_root, &entry.mount_path, "repo_id")?;
    Ok((data_root, clean_mount, sub_root))
}

async fn get_workspace_files_tree(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<WorkspaceFileTreeQuery>,
) -> Result<Json<WorkspaceFileTreeResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let safe_work_dir = q
        .work_dir
        .as_deref()
        .and_then(|raw| normalize_and_validate_work_dir(raw).ok());
    let git_handle = s.git_handle.clone();
    let ws_id_bg = ws_id.clone();
    let work_dir_q = safe_work_dir.clone();
    let include_hidden = q.include_hidden;
    let is_legacy_recursive = q.scope == WorkspaceFileScope::Workspace
        && q.dir.is_none()
        && q.recursive == Some(true)
        && q.hide_ignored != Some(true);

    if is_legacy_recursive {
        let (ws_dir, entries, truncated) = tokio::task::spawn_blocking(move || {
            let git = git_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            git.list_workspace_files_live(&ws_id_bg, work_dir_q.as_deref(), include_hidden)
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("list files task join error: {e}")))??;

        return Ok(Json(WorkspaceFileTreeResponse {
            workspace_id: ws_id.clone(),
            work_dir: safe_work_dir.unwrap_or(ws_id),
            scope: WorkspaceFileScope::Workspace,
            dir: String::new(),
            source: WorkspaceFileSource::AgentLive,
            can_live: true,
            node_id: None,
            epoch: 0,
            commit_sha: None,
            root_display_path: ws_dir.to_string_lossy().to_string(),
            notice: None,
            entries,
            truncated,
            total_in_dir: None,
            has_more: false,
            next_offset: None,
            data_repo_summary: None,
            data_layout_mode: DataStoreLayoutMode::default(),
            data_repo_summaries: Vec::new(),
        }));
    }

    let mut effective_dir_q = q.dir.clone();

    if q.scope == WorkspaceFileScope::Data
        && let Some(raw_rid) = q
            .repo_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    {
        let (_, clean_mount, sub_root) = resolve_multi_repo_mount_in_agent(
            &s,
            &ws_id,
            safe_work_dir.as_deref(),
            raw_rid,
            q.mount_path.as_deref(),
        )
        .await?;
        let req_clean_dir = normalize_and_validate_dir_path(q.dir.as_deref())
            .map_err(TaskFlowError::InvalidRequest)?;
        if req_clean_dir.is_empty() && !sub_root.join(".git").exists() {
            return Err(TaskFlowError::NotFound(format!(
                "sub-repository '{raw_rid}' is not cloned yet in workspace '{ws_id}'"
            ))
            .into());
        }
        let scoped_dir =
            if req_clean_dir.is_empty() || req_clean_dir.eq_ignore_ascii_case(&clean_mount) {
                clean_mount.clone()
            } else if req_clean_dir
                .to_ascii_lowercase()
                .starts_with(&format!("{}/", clean_mount.to_ascii_lowercase()))
            {
                let rest = &req_clean_dir[clean_mount.len() + 1..];
                format!("{clean_mount}/{rest}")
            } else {
                format!("{clean_mount}/{req_clean_dir}")
            };
        let validated_scoped = normalize_and_validate_dir_path(Some(&scoped_dir))
            .map_err(TaskFlowError::InvalidRequest)?;
        // Note (B-P1-1): resolve_safe_subrepo_dir above already verified `clean_mount` depth/segments/symlinks.
        // Do NOT re-run normalize_and_validate_repo_mount_path on `validated_scoped`, otherwise subdirs > 4 levels
        // deep fail with 400. list_scoped_dir_live / list_scoped_dir_recursive_live verify symlink safety per segment.
        effective_dir_q = Some(validated_scoped);
    }

    if q.recursive == Some(true) {
        let scope = q.scope;
        let dir_q = effective_dir_q.clone();
        let skip_ephemeral_and_vendor = q.hide_ignored.unwrap_or(scope == WorkspaceFileScope::Data);
        let bounded_limit = q.limit.unwrap_or(500).clamp(1, 5000);
        let (root_dir, clean_dir, entries, truncated) = tokio::task::spawn_blocking(move || {
            let git = git_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            git.list_scoped_dir_recursive_live(
                &ws_id_bg,
                work_dir_q.as_deref(),
                scope,
                dir_q.as_deref(),
                include_hidden,
                skip_ephemeral_and_vendor,
                bounded_limit,
            )
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("list scoped recursive join error: {e}")))??;

        return Ok(Json(WorkspaceFileTreeResponse {
            workspace_id: ws_id.clone(),
            work_dir: safe_work_dir.unwrap_or(ws_id),
            scope,
            dir: clean_dir,
            source: WorkspaceFileSource::AgentLive,
            can_live: true,
            node_id: None,
            epoch: 0,
            commit_sha: None,
            root_display_path: root_dir.to_string_lossy().to_string(),
            notice: None,
            entries,
            truncated,
            total_in_dir: None,
            has_more: false,
            next_offset: None,
            data_repo_summary: None,
            data_layout_mode: DataStoreLayoutMode::default(),
            data_repo_summaries: Vec::new(),
        }));
    }

    let scope = q.scope;
    let dir_q = effective_dir_q;
    let hide_ignored = q.hide_ignored.unwrap_or(scope == WorkspaceFileScope::Data);
    let limit = q.limit.unwrap_or(200);
    let offset = q.offset.unwrap_or(0);
    let listing = tokio::task::spawn_blocking(move || {
        let git = git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        git.list_scoped_dir_live(
            &ws_id_bg,
            work_dir_q.as_deref(),
            scope,
            dir_q.as_deref(),
            include_hidden,
            hide_ignored,
            limit,
            offset,
        )
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("list scoped dir join error: {e}")))??;

    let (data_repo_summary, data_layout_mode, data_repo_summaries) =
        if scope == WorkspaceFileScope::Data && listing.dir.is_empty() && offset == 0 {
            if let Ok(git) = s.git_handle.acquire() {
                let root = listing.root_display_path.clone();
                let manifest_path =
                    resolve_data_manifest_path(&s, &ws_id, safe_work_dir.as_deref(), &root);
                if let Ok(bytes) = tokio::fs::read(&manifest_path).await
                    && let Ok(manifest) = serde_json::from_slice::<ContainerRepoManifest>(&bytes)
                {
                    let mut summaries = Vec::with_capacity(manifest.repos.len());
                    for (idx, entry) in manifest.repos.into_iter().enumerate() {
                        let Ok((clean_mount, sub_dir)) =
                            GitWorkspaceService::resolve_safe_subrepo_dir(
                                &root,
                                &entry.mount_path,
                                &format!("manifest.repos[{idx}]"),
                            )
                        else {
                            continue;
                        };
                        let opts = InspectRepoGitStatusOpts {
                            workspace_id: ws_id.clone(),
                            scope: GitRepoScope::Data,
                            refresh_remote: false,
                            force_refresh: false,
                            expected_branch: None,
                            fallback_base_ref: None,
                            git_repo_url_for_auth: None,
                            scoped_git_token: None,
                            include_diff_stat: false,
                            include_diff_patch: false,
                            base_sha: None,
                        };
                        let st = git
                            .inspect_repo_git_status_for_repo(&sub_dir, &opts, Some(&entry.repo_id))
                            .await;
                        let disk_used_mb = git
                            .compute_dir_size_mb_bounded(
                                &sub_dir,
                                Duration::from_secs(60),
                                Duration::from_millis(800),
                            )
                            .await;
                        let url = if !entry.git_repo_url.trim().is_empty() {
                            entry.git_repo_url
                        } else {
                            st.remote_url.unwrap_or_default()
                        };
                        summaries.push(NamedDataRepoStatusSummary {
                            repo_id: entry.repo_id,
                            display_name: entry.display_name,
                            mount_path: clean_mount,
                            role: entry.role,
                            enabled: true,
                            summary: DataRepoStatusSummary {
                                enabled: true,
                                git_repo_url: url,
                                branch: st.branch.unwrap_or_else(|| "HEAD".to_string()),
                                head_sha: st.head_sha,
                                dirty_count: st.dirty_count,
                                disk_used_mb,
                                active_data_dir: Some(sub_dir.to_string_lossy().to_string()),
                                sync_policy: entry.sync_policy,
                                required_disk_mb: 0,
                                has_remote: Some(st.has_remote),
                                remote_ref: st.remote_ref,
                                remote_sha: st.remote_sha,
                                sync_state: Some(st.sync_state),
                                ahead_count: st.ahead_count,
                                behind_count: st.behind_count,
                            },
                        });
                    }
                    let primary = summaries
                        .iter()
                        .find(|r| r.role == DataRepoRole::Primary)
                        .or_else(|| summaries.first())
                        .map(|r| r.summary.clone());
                    (primary, DataStoreLayoutMode::MultiSubdir, summaries)
                } else if !root.join(".git").exists() {
                    (None, DataStoreLayoutMode::MultiSubdir, Vec::new())
                } else {
                    let opts = InspectRepoGitStatusOpts {
                        workspace_id: ws_id.clone(),
                        scope: GitRepoScope::Data,
                        refresh_remote: false,
                        force_refresh: false,
                        expected_branch: None,
                        fallback_base_ref: None,
                        git_repo_url_for_auth: None,
                        scoped_git_token: None,
                        include_diff_stat: false,
                        include_diff_patch: false,
                        base_sha: None,
                    };
                    let st = git.inspect_repo_git_status(&root, &opts).await;
                    let disk_used_mb = git
                        .compute_dir_size_mb_bounded(
                            &root,
                            Duration::from_secs(60),
                            Duration::from_millis(1200),
                        )
                        .await;
                    (
                        Some(DataRepoStatusSummary {
                            enabled: true,
                            git_repo_url: st.remote_url.unwrap_or_default(),
                            branch: st.branch.unwrap_or_else(|| "HEAD".to_string()),
                            head_sha: st.head_sha,
                            dirty_count: st.dirty_count,
                            disk_used_mb,
                            active_data_dir: Some(root.to_string_lossy().to_string()),
                            sync_policy: Default::default(),
                            required_disk_mb: 0,
                            has_remote: Some(st.has_remote),
                            remote_ref: st.remote_ref,
                            remote_sha: st.remote_sha,
                            sync_state: Some(st.sync_state),
                            ahead_count: st.ahead_count,
                            behind_count: st.behind_count,
                        }),
                        DataStoreLayoutMode::SingleRoot,
                        Vec::new(),
                    )
                }
            } else {
                (None, DataStoreLayoutMode::SingleRoot, Vec::new())
            }
        } else {
            (None, DataStoreLayoutMode::SingleRoot, Vec::new())
        };

    Ok(Json(WorkspaceFileTreeResponse {
        workspace_id: ws_id.clone(),
        work_dir: safe_work_dir.unwrap_or(ws_id),
        scope,
        dir: listing.dir,
        source: WorkspaceFileSource::AgentLive,
        can_live: true,
        node_id: None,
        epoch: 0,
        commit_sha: None,
        root_display_path: listing.root_display_path.to_string_lossy().to_string(),
        notice: None,
        entries: listing.entries,
        truncated: listing.truncated,
        total_in_dir: Some(listing.total_in_dir),
        has_more: listing.has_more,
        next_offset: listing.next_offset,
        data_repo_summary,
        data_layout_mode,
        data_repo_summaries,
    }))
}

async fn get_workspace_files_search(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<WorkspaceFileSearchQuery>,
) -> Result<Json<WorkspaceFileSearchResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let safe_work_dir = q
        .work_dir
        .as_deref()
        .and_then(|raw| normalize_and_validate_work_dir(raw).ok());
    let sub_prefix = if q.scope == WorkspaceFileScope::Data
        && let Some(raw_rid) = q
            .repo_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    {
        let (_, clean_mount, _) = resolve_multi_repo_mount_in_agent(
            &s,
            &ws_id,
            safe_work_dir.as_deref(),
            raw_rid,
            q.mount_path.as_deref(),
        )
        .await?;
        Some(clean_mount)
    } else {
        None
    };
    let git_handle = s.git_handle.clone();
    let hide_ignored = q
        .hide_ignored
        .unwrap_or(q.scope == WorkspaceFileScope::Data);
    let resp = tokio::task::spawn_blocking(move || {
        let git = git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        git.search_scoped_files_live_in_dir(
            &ws_id,
            safe_work_dir.as_deref(),
            q.scope,
            sub_prefix.as_deref(),
            &q.q,
            q.include_hidden,
            hide_ignored,
            q.limit.unwrap_or(100),
        )
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("search files task join error: {e}")))??;
    Ok(Json(resp))
}

async fn post_sync_workspace_files(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<SyncWorkspaceFilesRequest>,
) -> Result<Json<SyncWorkspaceFilesResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id.clone();
    req.git_repo_url = resolve_control_relative_url(&s.control_url, &req.git_repo_url);
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_SYNC_FILES,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceSyncFilesMsg(req),
        MessageOptions {
            lane_key: Some(format!("sync:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_sync_workspace_resources(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<SyncWorkspaceResourcesRequest>,
) -> Result<Json<SyncWorkspaceResourcesResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id.clone();
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_SYNC_RESOURCES,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceSyncResourcesMsg(req),
        MessageOptions {
            lane_key: Some(format!("sync:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_sync_workspace_shared_context(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<SyncWorkspaceSharedContextRequest>,
) -> Result<Json<SyncWorkspaceSharedContextResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id.clone();
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_SYNC_SHARED_CONTEXT,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceSyncSharedContextMsg(req),
        MessageOptions {
            lane_key: Some(format!("sync:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_push_data_repo(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<PushDataRepoRequest>,
) -> Result<Json<PushDataRepoResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id.clone();
    let lane_key = match req
        .repo_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(rid) => format!("data-repo:{ws_id}:{}", rid.to_ascii_lowercase()),
        None => format!("data-repo:{ws_id}"),
    };
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_DATA_PUSH,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspacePushDataRepoMsg(req),
        MessageOptions {
            lane_key: Some(lane_key),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(120))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_refresh_data_repo(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<RefreshDataRepoRequest>,
) -> Result<Json<RefreshDataRepoResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id.clone();
    let lane_key = match req
        .repo_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(rid) => format!("data-repo:{ws_id}:{}", rid.to_ascii_lowercase()),
        None => format!("data-repo:{ws_id}"),
    };
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_DATA_REFRESH,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceRefreshDataRepoMsg(req),
        MessageOptions {
            lane_key: Some(lane_key),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(120))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_sync_data_repo_config(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<SyncDataRepoConfigRequest>,
) -> Result<Json<SyncDataRepoConfigResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id.clone();
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_DATA_CONFIG_SYNC,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceSyncDataRepoConfigMsg(req),
        MessageOptions {
            lane_key: Some(format!("data-repo:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_sync_workspace_metadata(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<SyncWorkspaceMetadataRequest>,
) -> Result<Json<SyncWorkspaceMetadataResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id.clone();
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_METADATA_SYNC,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceSyncMetadataMsg(req),
        MessageOptions {
            lane_key: Some(format!("ws:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_run_workspace_guards(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<RunWorkspaceGuardsRequest>,
) -> Result<Json<RunWorkspaceGuardsResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id.clone();
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    struct CancelGuard(Option<tokio::sync::watch::Sender<bool>>);
    impl Drop for CancelGuard {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(true);
            }
        }
    }
    let mut cancel_guard = CancelGuard(Some(cancel_tx));
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_RUN_GUARDS,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceRunGuardsMsg {
            req,
            cancel_rx: Some(cancel_rx),
        },
        MessageOptions {
            lane_key: Some(format!("guards:{ws_id}")),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(
            taskflow_proto::GUARD_MANUAL_RUN_RPC_TIMEOUT_SECS,
        ))
        .await
        .map_err(map_err)?;
    cancel_guard.0 = None;
    Ok(Json(decode_reply(reply)?))
}

async fn post_preflight_tools(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    Json(req): Json<PreflightToolsRequest>,
) -> Result<Json<PreflightToolsResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let resp = crate::host_env::preflight_tools_request(
        crate::host_env::global_host_env(),
        &s.node_id,
        &req,
    )
    .await;
    Ok(Json(resp))
}

async fn post_refresh_profiles(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    req: Option<Json<RefreshNodeProfilesRequest>>,
) -> Result<Json<RefreshNodeProfilesResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let req = req.map(|Json(r)| r).unwrap_or_default();
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_PROFILES_REFRESH,
        Destination::Component(ComponentRef::module("session-supervisor")),
        AgentProfilesRefreshMsg { req },
        MessageOptions {
            lane_key: Some(AGENT_PROFILES_REFRESH_LANE.into()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(25))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_workspace_acp_profile_options(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(req): Json<WorkspaceAcpProfileOptionsRequest>,
) -> Result<Json<WorkspaceAcpProfileOptionsResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let clean_profile = req.agent_profile.trim().to_string();
    if clean_profile.is_empty() {
        return Err(RpcHttpError(TaskFlowError::InvalidRequest(
            "agent_profile cannot be empty".into(),
        )));
    }
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_ACP_PROFILE_OPTIONS,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspaceAcpProfileOptionsMsg {
            workspace_id: ws_id.clone(),
            req: WorkspaceAcpProfileOptionsRequest {
                agent_profile: clean_profile.clone(),
                force: req.force,
            },
        },
        MessageOptions {
            lane_key: Some(format!(
                "{AGENT_PROFILE_OPTIONS_LANE_PREFIX}{ws_id}:{}",
                clean_profile.to_ascii_lowercase()
            )),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(12))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

#[derive(Debug, Default, Deserialize)]
struct TmpScopeQuery {
    #[serde(default)]
    work_dir: Option<String>,
    #[serde(default)]
    include_caches: bool,
}

async fn get_workspace_tmp_stats(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<TmpScopeQuery>,
) -> Result<Json<WorkspaceTmpStatsResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let git_handle = s.git_handle.clone();
    let resp = tokio::task::spawn_blocking(move || {
        let git = git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        git.inspect_workspace_tmp_stats(&ws_id, q.work_dir.as_deref())
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("tmp stats task join error: {e}")))??;
    Ok(Json(resp))
}

async fn post_clean_workspace_tmp(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<TmpScopeQuery>,
) -> Result<Json<CleanWorkspaceTmpResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let git_handle = s.git_handle.clone();
    let resp = tokio::task::spawn_blocking(move || {
        let git = git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        git.clean_workspace_tmp_with_options(&ws_id, q.work_dir.as_deref(), q.include_caches)
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("tmp clean task join error: {e}")))??;
    Ok(Json(resp))
}

async fn post_compact_workspace_git(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<TmpScopeQuery>,
    body: Bytes,
) -> Result<Json<serde_json::Value>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let req: taskflow_proto::CompactWorkspaceGitRequest = if body.is_empty() {
        taskflow_proto::CompactWorkspaceGitRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid compact git request: {e}"))
        })?
    };
    let map_err = |e: modorch::FrameworkError| TaskFlowError::Internal(e.to_string());
    let snap_handle = request_agent_hub::<_, Vec<HostedWorkspaceReport>>(
        &s.external,
        AGENT_WORKSPACES_SNAPSHOT,
        Destination::Component(ComponentRef::module("session-supervisor")),
        WorkspacesSnapshotMsg,
        MessageOptions {
            lane_key: Some("__snapshot__".into()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let hosted = snap_handle
        .wait(Duration::from_secs(3))
        .await
        .map_err(map_err)?;
    if let Some(h) = hosted.iter().find(|h| h.workspace_id == ws_id)
        && (h.has_active_execution
            || matches!(
                h.status,
                WorkspaceStatus::Active
                    | WorkspaceStatus::AwaitingInput
                    | WorkspaceStatus::Migrating
            ))
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{ws_id}' is busy ({}); git compact requires idle state",
            h.status.as_str()
        ))
        .into());
    }
    let git_svc = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let outcome = git_svc
        .compact_workspace_git_repo_with_options(&ws_id, q.work_dir.as_deref(), &req)
        .await?;
    let freed_bytes = outcome.before_bytes.saturating_sub(outcome.after_bytes);
    Ok(Json(serde_json::json!({
        "workspace_id": ws_id,
        "before_bytes": outcome.before_bytes,
        "after_bytes": outcome.after_bytes,
        "freed_bytes": freed_bytes,
        "synced_commit_sha": outcome.synced_commit_sha,
    })))
}

async fn post_upload_chat_attachments(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<AgentUploadChatAttachmentsRequest>,
) -> Result<Json<UploadChatAttachmentsResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id;
    let git_handle = s.git_handle.clone();
    let resp = tokio::task::spawn_blocking(move || {
        let git = git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        git.save_chat_attachments(&req)
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("chat attachment save task join error: {e}")))??;
    Ok(Json(resp))
}

async fn resolve_scoped_multi_repo_file_path(
    s: &AgentRpcState,
    ws_id: &str,
    safe_work_dir: Option<&str>,
    scope: WorkspaceFileScope,
    repo_id: Option<&str>,
    mount_path: Option<&str>,
    raw_path: &str,
) -> Result<String, RpcHttpError> {
    if scope == WorkspaceFileScope::Data
        && let Some(raw_rid) = repo_id
            .map(str::trim)
            .filter(|v| !v.is_empty() && !v.eq_ignore_ascii_case("all"))
    {
        let (data_root, clean_mount, sub_root) =
            resolve_multi_repo_mount_in_agent(s, ws_id, safe_work_dir, raw_rid, mount_path).await?;
        let clean_req = normalize_and_validate_workspace_file_path(raw_path)
            .map_err(TaskFlowError::InvalidRequest)?;
        let mount_prefix_lower = format!("{}/", clean_mount.to_ascii_lowercase());
        if clean_req
            .to_ascii_lowercase()
            .starts_with(&mount_prefix_lower)
        {
            Ok(format!(
                "{clean_mount}/{}",
                &clean_req[clean_mount.len() + 1..]
            ))
        } else if sub_root.join(&clean_req).is_file() {
            Ok(format!("{clean_mount}/{clean_req}"))
        } else if data_root.join(&clean_req).exists() {
            Err(TaskFlowError::InvalidRequest(format!(
                "path '{clean_req}' is outside repository '{raw_rid}' ('{clean_mount}')"
            ))
            .into())
        } else {
            Ok(format!("{clean_mount}/{clean_req}"))
        }
    } else {
        Ok(raw_path.to_string())
    }
}

async fn get_workspace_file_content(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<WorkspaceFileContentQuery>,
) -> Result<Json<WorkspaceFileContentResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let safe_work_dir = q
        .work_dir
        .as_deref()
        .and_then(|raw| normalize_and_validate_work_dir(raw).ok());
    let effective_path = resolve_scoped_multi_repo_file_path(
        &s,
        &ws_id,
        safe_work_dir.as_deref(),
        q.scope,
        q.repo_id.as_deref(),
        q.mount_path.as_deref(),
        &q.path,
    )
    .await?;
    let git_handle = s.git_handle.clone();
    let resp = tokio::task::spawn_blocking(move || {
        let git = git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        git.read_scoped_file_preview_live(
            &ws_id,
            safe_work_dir.as_deref(),
            q.scope,
            &effective_path,
            q.mode.as_deref(),
            q.max_bytes,
        )
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("read preview task join error: {e}")))??;
    Ok(Json(resp))
}

async fn post_workspace_git_status(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<AgentWorkspaceGitStatusRequest>,
) -> Result<Json<WorkspaceGitStatusResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id;
    if let Some(ref mut u) = req.workspace_git_repo_url {
        *u = resolve_control_relative_url(&s.control_url, u);
    }
    let git = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let started_at = std::time::Instant::now();
    let resp = git.inspect_workspace_git_status(&req).await?;
    if req.scope.includes_data()
        && req
            .repo_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
    {
        let ws_id_obs = req.workspace_id.clone();
        let _ = s.external.publish(
            AGENT_WORKSPACE_GIT_STATUS_OBSERVED,
            Destination::Component(ComponentRef::module("session-supervisor")),
            WorkspaceGitStatusObservedMsg {
                workspace_id: ws_id_obs.clone(),
                started_at,
                layout_mode: resp.layout_mode,
                data_repo: resp.data_repo.clone(),
                data_repos: resp.data_repos.clone(),
            },
            MessageOptions {
                lane_key: Some(format!("git-observe:{ws_id_obs}")),
                ..Default::default()
            },
            PublishPolicy::DropNewest,
        );
    }
    Ok(Json(resp))
}

async fn post_workspace_git_diff_files(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<AgentWorkspaceGitDiffFilesRequest>,
) -> Result<Json<WorkspaceGitDiffFilesResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id;
    let git = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let resp = git.list_workspace_git_diff_files(&req).await?;
    Ok(Json(resp))
}

async fn post_workspace_git_diff_file(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(mut req): Json<AgentWorkspaceGitDiffFileRequest>,
) -> Result<Json<WorkspaceGitDiffFileResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    req.workspace_id = ws_id;
    let git = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let resp = git.get_workspace_git_diff_file(&req).await?;
    Ok(Json(resp))
}

async fn post_triage_run(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    Json(req): Json<AgentTriageRequest>,
) -> Result<Json<AgentTriageResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let lane_idx = req
        .draft_id
        .bytes()
        .fold(0u64, |acc, b| acc.wrapping_mul(31).wrapping_add(b as u64))
        % 4;
    let lane = format!("__triage_{lane_idx}__");
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_TRIAGE_RUN,
        Destination::Component(ComponentRef::module("session-supervisor")),
        AgentTriageRunMsg { req },
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(60))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_workspace_verify_paths(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(req): Json<taskflow_proto::AgentVerifyPathsRequest>,
) -> Result<Json<taskflow_proto::AgentVerifyPathsResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let safe_work_dir = req
        .work_dir
        .as_deref()
        .and_then(|raw| normalize_and_validate_work_dir(raw).ok());
    let git_handle = s.git_handle.clone();
    let items = req.items;
    let scope_filter = req.scope_filter;
    let resp = tokio::task::spawn_blocking(move || {
        let git = git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        git.verify_workspace_paths_with_scope(
            &ws_id,
            safe_work_dir.as_deref(),
            &items,
            scope_filter.as_deref(),
        )
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("verify-paths task join error: {e}")))??;
    Ok(Json(resp))
}

async fn post_workspace_context_refresh_audit(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(req): Json<taskflow_proto::AgentContextRefreshAuditStartRequest>,
) -> Result<
    (
        StatusCode,
        Json<taskflow_proto::AgentContextRefreshAuditStartResponse>,
    ),
    RpcHttpError,
> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let lane = format!("__context_refresh_{ws_id}__");
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_CONTEXT_REFRESH_AUDIT_START,
        Destination::Component(ComponentRef::module("session-supervisor")),
        ContextRefreshAuditStartMsg {
            workspace_id: ws_id,
            req,
        },
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_err)?;
    Ok((StatusCode::ACCEPTED, Json(decode_reply(reply)?)))
}

async fn get_workspace_context_refresh_audit(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath((ws_id, job_id)): AxumPath<(String, String)>,
) -> Result<Json<taskflow_proto::AgentContextRefreshAuditStatusResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let lane = format!("__context_refresh_{ws_id}__");
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_CONTEXT_REFRESH_AUDIT_STATUS,
        Destination::Component(ComponentRef::module("session-supervisor")),
        ContextRefreshAuditStatusMsg {
            workspace_id: ws_id,
            job_id,
        },
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_workspace_context_refresh_audit_cancel(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath((ws_id, job_id)): AxumPath<(String, String)>,
) -> Result<Json<taskflow_proto::AgentContextRefreshAuditStatusResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let lane = format!("__context_refresh_{ws_id}__");
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_CONTEXT_REFRESH_AUDIT_CANCEL,
        Destination::Component(ComponentRef::module("session-supervisor")),
        ContextRefreshAuditCancelMsg {
            workspace_id: ws_id,
            job_id,
        },
        MessageOptions {
            lane_key: Some(lane),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_workspace_self_inspection_audit(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(req): Json<taskflow_proto::AgentSelfInspectionAuditStartRequest>,
) -> Result<
    (
        StatusCode,
        Json<taskflow_proto::AgentSelfInspectionAuditStartResponse>,
    ),
    RpcHttpError,
> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    reject_if_upgrading(&s.upgrade_in_progress)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_SELF_INSPECTION_AUDIT_START,
        Destination::Component(ComponentRef::module("session-supervisor")),
        SelfInspectionAuditStartMsg {
            workspace_id: ws_id,
            req,
        },
        MessageOptions {
            lane_key: Some("__self_inspection__".to_string()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_err)?;
    Ok((StatusCode::ACCEPTED, Json(decode_reply(reply)?)))
}

async fn get_workspace_self_inspection_audit(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath((ws_id, job_id)): AxumPath<(String, String)>,
) -> Result<Json<taskflow_proto::AgentSelfInspectionAuditStatusResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_SELF_INSPECTION_AUDIT_STATUS,
        Destination::Component(ComponentRef::module("session-supervisor")),
        SelfInspectionAuditStatusMsg {
            workspace_id: ws_id,
            job_id,
        },
        MessageOptions {
            lane_key: Some("__self_inspection__".to_string()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_workspace_self_inspection_audit_cancel(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath((ws_id, job_id)): AxumPath<(String, String)>,
) -> Result<Json<taskflow_proto::AgentSelfInspectionAuditStatusResponse>, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let handle = request_agent_hub::<_, Value>(
        &s.external,
        AGENT_WORKSPACE_SELF_INSPECTION_AUDIT_CANCEL,
        Destination::Component(ComponentRef::module("session-supervisor")),
        SelfInspectionAuditCancelMsg {
            workspace_id: ws_id,
            job_id,
        },
        MessageOptions {
            lane_key: Some("__self_inspection__".to_string()),
            ..Default::default()
        },
    )
    .await
    .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn get_workspace_file_download(
    State(s): State<AgentRpcState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Query(q): Query<WorkspaceFileDownloadQuery>,
) -> Result<Response, RpcHttpError> {
    verify_cluster_token(&s.cluster_token, &headers)?;
    let ws_id = validate_workspace_id_segment(&ws_id)?;
    let safe_work_dir = q
        .work_dir
        .as_deref()
        .and_then(|raw| normalize_and_validate_work_dir(raw).ok());
    let effective_path = resolve_scoped_multi_repo_file_path(
        &s,
        &ws_id,
        safe_work_dir.as_deref(),
        q.scope,
        q.repo_id.as_deref(),
        q.mount_path.as_deref(),
        &q.path,
    )
    .await?;
    let git_handle = s.git_handle.clone();
    let tail_bytes = q.tail_bytes;
    let work_dir = q.work_dir.clone();
    let (std_file, content_disposition, mime_type, tail_truncated) =
        tokio::task::spawn_blocking(move || {
            let git = git_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let (mut std_file, content_disposition, mime_type) = git
                .open_scoped_file_for_download_live(
                    &ws_id,
                    work_dir.as_deref(),
                    q.scope,
                    &effective_path,
                )?;
            let mut truncated = false;
            if let Some(tail) = tail_bytes.filter(|&n| n > 0)
                && let Ok(meta) = std_file.metadata()
                && meta.len() > tail
            {
                use std::io::{Seek, SeekFrom};
                if std_file.seek(SeekFrom::Start(meta.len() - tail)).is_ok() {
                    truncated = true;
                }
            }
            Ok::<_, TaskFlowError>((std_file, content_disposition, mime_type, truncated))
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("open download task join error: {e}")))??;

    let file = tokio::fs::File::from_std(std_file);
    let stream = try_unfold(
        (file, vec![0u8; 64 * 1024]),
        |(mut file, mut buf)| async move {
            let n = file.read(&mut buf).await?;
            if n == 0 {
                Ok::<_, std::io::Error>(None)
            } else {
                Ok(Some((Bytes::copy_from_slice(&buf[..n]), (file, buf))))
            }
        },
    );

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime_type)
        .header(header::CONTENT_DISPOSITION, content_disposition)
        .header("X-Content-Type-Options", "nosniff")
        .header(header::CACHE_CONTROL, "no-store");
    if tail_truncated {
        builder = builder.header("X-TaskFlow-Tail-Truncated", "1");
    }
    builder
        .body(Body::from_stream(stream))
        .map_err(|e| TaskFlowError::Internal(format!("build download response failed: {e}")).into())
}

#[cfg(test)]
mod tests {
    use super::map_err;
    use modorch::FrameworkError;
    use taskflow_proto::TaskFlowError;

    #[test]
    fn map_err_converts_canceled_before_start_to_conflict() {
        let mapped = map_err(FrameworkError::CanceledBeforeStart(861));
        assert!(matches!(mapped, TaskFlowError::Conflict(_)));
        assert_eq!(mapped.http_status(), 409);
        assert!(mapped.to_string().contains("861"));

        let indet = map_err(FrameworkError::Indeterminate(862));
        assert!(matches!(indet, TaskFlowError::Internal(_)));
        assert_eq!(indet.http_status(), 500);
    }

    #[test]
    fn resolve_control_relative_url_prefixes_only_control_paths() {
        use super::resolve_control_relative_url;
        let ctrl = "http://192.168.1.10:8080";
        assert_eq!(
            resolve_control_relative_url(ctrl, "/git/WS-1.git"),
            "http://192.168.1.10:8080/git/WS-1.git"
        );
        assert_eq!(
            resolve_control_relative_url(
                ctrl,
                "/internal/v1/updates/packages/0.2.0/linux-x86_64/agent"
            ),
            "http://192.168.1.10:8080/internal/v1/updates/packages/0.2.0/linux-x86_64/agent"
        );
        // Unix local repo paths and scheme-relative URLs must never be mangled.
        assert_eq!(
            resolve_control_relative_url(ctrl, "/srv/git/proj.git"),
            "/srv/git/proj.git"
        );
        assert_eq!(
            resolve_control_relative_url(ctrl, "//evil.example/git/proj.git"),
            "//evil.example/git/proj.git"
        );
        assert_eq!(
            resolve_control_relative_url(ctrl, "https://github.com/org/repo.git"),
            "https://github.com/org/repo.git"
        );
    }

    #[tokio::test]
    async fn pending_verify_binds_legacy_loopback_healthz_shim_and_skips_when_absent() {
        use super::AgentRpcFactory;
        use crate::{GitWorkspaceFactory, SessionSupervisorFactory};
        use modorch::{ApplicationBuilder, ComponentRef, DependencyResolution, ShutdownOptions};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn http_get_status(addr: std::net::SocketAddr, path: &str) -> Result<u16, String> {
            let mut stream = tokio::net::TcpStream::connect(addr)
                .await
                .map_err(|e| e.to_string())?;
            let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
            stream
                .write_all(req.as_bytes())
                .await
                .map_err(|e| e.to_string())?;
            let mut buf = [0u8; 256];
            let n = stream.read(&mut buf).await.map_err(|e| e.to_string())?;
            let first = std::str::from_utf8(&buf[..n])
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("");
            first
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse::<u16>().ok())
                .ok_or_else(|| format!("bad HTTP response line: {first}"))
        }

        let probe_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let compat_port = probe_l.local_addr().unwrap().port();
        drop(probe_l);
        let compat_addr: std::net::SocketAddr = ([127, 0, 0, 1], compat_port).into();

        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws");
        let scratch_root = tmp.path().join("scratch");
        let state_with_pending = tmp.path().join("state-pending");
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&scratch_root).unwrap();
        std::fs::create_dir_all(&state_with_pending).unwrap();
        std::fs::write(state_with_pending.join("pending-verify.json"), b"{}").unwrap();

        let factory1 = AgentRpcFactory::default();
        let bound_slot1 = factory1.bound_addr.clone();
        let mut b1 = ApplicationBuilder::new("agent-shim-on");
        b1.register_initiator(GitWorkspaceFactory)
            .unwrap()
            .register_module(SessionSupervisorFactory)
            .unwrap()
            .register_module(factory1)
            .unwrap();
        let mut sel1 = modorch::ComponentSelection::new();
        sel1.configure(
            ComponentRef::initiator("git-workspace"),
            serde_json::json!({
                "workspace_root": ws_root,
                "scratch_root": scratch_root
            }),
        );
        sel1.configure(
            ComponentRef::module("session-supervisor"),
            serde_json::json!({
                "node_id": "shim-node",
                "control_url": "http://127.0.0.1:19999"
            }),
        );
        sel1.configure(
            ComponentRef::module("agent-rpc"),
            serde_json::json!({
                "listen_addr": "127.0.0.1:0",
                "legacy_health_addr": compat_addr.to_string(),
                "update_state_dir": state_with_pending,
                "control_url": "http://127.0.0.1:19999",
                "node_id": "shim-node"
            }),
        );
        let handle1 = b1
            .selection(sel1)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        let primary_addr1 = bound_slot1.lock().unwrap().unwrap();
        assert_eq!(http_get_status(primary_addr1, "/healthz").await, Ok(200));
        assert_eq!(
            http_get_status(primary_addr1, "/agent/v1/workspaces/WS-X/runtime").await,
            Ok(404)
        );
        assert_eq!(http_get_status(compat_addr, "/healthz").await, Ok(200));
        assert_eq!(
            http_get_status(compat_addr, "/agent/v1/workspaces/WS-X/runtime").await,
            Ok(404)
        );
        handle1
            .shutdown_checked(ShutdownOptions::default())
            .await
            .unwrap();

        // Without pending-verify.json, legacy_health_addr must NOT be bound.
        let probe_l2 = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let compat_port2 = probe_l2.local_addr().unwrap().port();
        drop(probe_l2);
        let compat_addr2: std::net::SocketAddr = ([127, 0, 0, 1], compat_port2).into();
        let state_no_pending = tmp.path().join("state-clean");
        std::fs::create_dir_all(&state_no_pending).unwrap();

        let factory2 = AgentRpcFactory::default();
        let bound_slot2 = factory2.bound_addr.clone();
        let mut b2 = ApplicationBuilder::new("agent-shim-off");
        b2.register_initiator(GitWorkspaceFactory)
            .unwrap()
            .register_module(SessionSupervisorFactory)
            .unwrap()
            .register_module(factory2)
            .unwrap();
        let mut sel2 = modorch::ComponentSelection::new();
        sel2.configure(
            ComponentRef::initiator("git-workspace"),
            serde_json::json!({
                "workspace_root": ws_root,
                "scratch_root": scratch_root
            }),
        );
        sel2.configure(
            ComponentRef::module("session-supervisor"),
            serde_json::json!({
                "node_id": "shim-node-2",
                "control_url": "http://127.0.0.1:19999"
            }),
        );
        sel2.configure(
            ComponentRef::module("agent-rpc"),
            serde_json::json!({
                "listen_addr": "127.0.0.1:0",
                "legacy_health_addr": compat_addr2.to_string(),
                "update_state_dir": state_no_pending,
                "control_url": "http://127.0.0.1:19999",
                "node_id": "shim-node-2"
            }),
        );
        let handle2 = b2
            .selection(sel2)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        let primary_addr2 = bound_slot2.lock().unwrap().unwrap();
        assert_eq!(http_get_status(primary_addr2, "/healthz").await, Ok(200));
        assert!(http_get_status(compat_addr2, "/healthz").await.is_err());
        handle2
            .shutdown_checked(ShutdownOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn upgrade_same_version_idempotent_and_prestage_routes_work_on_tunnel_only() {
        use super::{AgentRpcState, build_agent_health_router, build_agent_tunnel_router};
        use crate::{
            GitWorkspaceFactory, SessionSupervisorFactory, git_workspace::GitWorkspaceService,
        };
        use modorch::{
            ApplicationBuilder, ComponentConfig, ComponentDescriptor, ComponentRef,
            DependencyResolution, ExecutionPolicy, FailurePolicy, FrameworkResult, Lifecycle,
            Module, ModuleFactory, ServiceHandle, SetupContext, ShutdownContext, ShutdownOptions,
            prelude::async_trait,
        };
        use std::sync::{Arc, OnceLock};
        use taskflow_proto::{
            AgentUpgradeRequest, AgentUpgradeResponse, AgentUpgradeStageRequest,
            AgentUpgradeStageResponse, AgentUpgradeStageStatus, HostingMode,
        };
        use taskflow_updater::{RestartTrigger, sha256_bytes};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct GitSpyFactory(Arc<OnceLock<ServiceHandle<GitWorkspaceService>>>);
        struct GitSpyModule(Arc<OnceLock<ServiceHandle<GitWorkspaceService>>>);
        impl ModuleFactory for GitSpyFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                let mut d = ComponentDescriptor::new(ComponentRef::module("git-spy"));
                d.requires = vec![ComponentRef::initiator("git-workspace")];
                d.execution = ExecutionPolicy::Concurrent {
                    max_in_flight: std::num::NonZeroUsize::new(1).expect("non-zero"),
                };
                d.failure = FailurePolicy::FailFast;
                d
            }
            fn validate_config(&self, _c: &ComponentConfig) -> FrameworkResult<()> {
                Ok(())
            }
            fn create(&self, _c: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
                Ok(Box::new(GitSpyModule(self.0.clone())))
            }
        }
        #[async_trait]
        impl Lifecycle for GitSpyModule {
            async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
                let svc = ctx.services.get::<GitWorkspaceService>(
                    &ComponentRef::initiator("git-workspace"),
                    "git-workspace",
                )?;
                let _ = self.0.set(svc);
                Ok(())
            }
            async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
                Ok(())
            }
        }
        #[async_trait]
        impl Module for GitSpyModule {
            fn descriptor(&self) -> ComponentDescriptor {
                GitSpyFactory(self.0.clone()).descriptor()
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws");
        let scratch_root = tmp.path().join("scratch");
        let state_dir = tmp.path().join("upd-state");
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&scratch_root).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();

        let git_slot = Arc::new(OnceLock::new());
        let mut b = ApplicationBuilder::new("agent-rpc-v211-test");
        b.register_initiator(GitWorkspaceFactory)
            .unwrap()
            .register_module(SessionSupervisorFactory)
            .unwrap()
            .register_module(GitSpyFactory(git_slot.clone()))
            .unwrap();
        let mut sel = modorch::ComponentSelection::new();
        sel.configure(
            ComponentRef::initiator("git-workspace"),
            serde_json::json!({ "workspace_root": ws_root, "scratch_root": scratch_root }),
        );
        sel.configure(
            ComponentRef::module("session-supervisor"),
            serde_json::json!({ "node_id": "n-v211", "control_url": "http://127.0.0.1:19999" }),
        );
        sel.configure(ComponentRef::module("git-spy"), serde_json::json!({}));
        let handle = b
            .selection(sel)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        let git_svc = git_slot.get().expect("git handle captured").clone();

        // Spawn local package server supporting HEAD/GET for pre-stage download.
        let pkg_bytes = b"simulated-agent-v211-binary-payload".repeat(16);
        let pkg_sha = sha256_bytes(&pkg_bytes);
        let pkg_len = pkg_bytes.len();
        let pkg_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pkg_addr = pkg_listener.local_addr().unwrap();
        let pkg_bytes_srv = pkg_bytes.clone();
        let pkg_srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = pkg_listener.accept().await {
                let data = pkg_bytes_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req_txt = String::from_utf8_lossy(&buf[..n]);
                    let is_head = req_txt.starts_with("HEAD ");
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"{}\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        data.len(),
                        "test-etag"
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    if !is_head {
                        let _ = sock.write_all(&data).await;
                    }
                    let _ = sock.shutdown().await;
                });
            }
        });

        let trigger = std::sync::Arc::new(RestartTrigger::new());
        let state = AgentRpcState {
            external: handle.event_hub().external(),
            git_handle: git_svc,
            hosting_mode: HostingMode::Manual,
            service_name: None,
            restart_trigger: trigger,
            update_state_dir: state_dir.clone(),
            _legacy_update_http_proxy: Some("http://127.0.0.1:1".into()),
            local_health_url: "http://127.0.0.1:19090/healthz".into(),
            ephemeral_listen_port: false,
            control_url: format!("http://{pkg_addr}"),
            node_id: "n-v211".into(),
            cluster_token: "tok-v211".into(),
            upgrade_in_progress: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stage_state: std::sync::Arc::new(std::sync::Mutex::new(None)),
            stage_io_lock: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            shutdown_cancel: tokio_util::sync::CancellationToken::new(),
        };

        let tunnel_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tunnel_addr = tunnel_listener.local_addr().unwrap();
        let tunnel_router = build_agent_tunnel_router(state.clone());
        let tunnel_srv = tokio::spawn(async move {
            let _ = axum::serve(tunnel_listener, tunnel_router).await;
        });

        let health_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let health_addr = health_listener.local_addr().unwrap();
        let health_router = build_agent_health_router(state.clone());
        let health_srv = tokio::spawn(async move {
            let _ = axum::serve(health_listener, health_router).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        // 1. Same-version /agent/v1/upgrade returns 200 OK + already_at_target=true without restart.
        let same_resp = client
            .post(format!("http://{tunnel_addr}/agent/v1/upgrade"))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .json(&AgentUpgradeRequest {
                job_id: "UPD-SAME".into(),
                target_version: format!("v{}", env!("CARGO_PKG_VERSION")),
                package_url: "/internal/v1/updates/packages/x/linux-x86_64/agent".into(),
                sha256: pkg_sha.clone(),
                expected_size_bytes: pkg_len as u64,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(same_resp.status(), reqwest::StatusCode::OK);
        let parsed_same: AgentUpgradeResponse = same_resp.json().await.unwrap();
        assert!(parsed_same.already_at_target);

        // 2. health_router must return 404 for pre-stage routes (/healthz-only loopback invariant).
        let health_stage_resp = client
            .post(format!("http://{health_addr}/agent/v1/upgrade/stage"))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .json(&AgentUpgradeStageRequest {
                job_id: "UPD-STG-1".into(),
                target_version: "99.0.0".into(),
                package_url: "/internal/v1/updates/packages/99.0.0/linux-x86_64/agent".into(),
                sha256: pkg_sha.clone(),
                expected_size_bytes: pkg_len as u64,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(health_stage_resp.status(), reqwest::StatusCode::NOT_FOUND);

        // 3. First POST /agent/v1/upgrade/stage downloads despite invalid _legacy_update_http_proxy and reaches Staged.
        let stg_resp = client
            .post(format!("http://{tunnel_addr}/agent/v1/upgrade/stage"))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .json(&AgentUpgradeStageRequest {
                job_id: "UPD-STG-1".into(),
                target_version: "99.0.0".into(),
                package_url: "/internal/v1/updates/packages/99.0.0/linux-x86_64/agent".into(),
                sha256: pkg_sha.clone(),
                expected_size_bytes: pkg_len as u64,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(stg_resp.status(), reqwest::StatusCode::ACCEPTED);

        let mut final_stage = None;
        for _ in 0..40 {
            let poll = client
                .get(format!(
                    "http://{tunnel_addr}/agent/v1/upgrade/stage/UPD-STG-1"
                ))
                .header("X-TaskFlow-Cluster-Token", "tok-v211")
                .send()
                .await
                .unwrap();
            assert_eq!(poll.status(), reqwest::StatusCode::OK);
            let body: AgentUpgradeStageResponse = poll.json().await.unwrap();
            assert_ne!(
                body.status,
                AgentUpgradeStageStatus::Failed,
                "prestage failed unexpectedly: {}",
                body.message
            );
            if body.status == AgentUpgradeStageStatus::Staged {
                final_stage = Some(body);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let staged = final_stage.expect("prestage should reach Staged");
        assert_eq!(staged.downloaded_bytes, pkg_len as u64);

        // 4. Second POST /agent/v1/upgrade/stage reuses .staged file immediately (200 OK, already_staged=true).
        let stg_reuse = client
            .post(format!("http://{tunnel_addr}/agent/v1/upgrade/stage"))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .json(&AgentUpgradeStageRequest {
                job_id: "UPD-STG-2".into(),
                target_version: "99.0.0".into(),
                package_url: "/internal/v1/updates/packages/99.0.0/linux-x86_64/agent".into(),
                sha256: pkg_sha.clone(),
                expected_size_bytes: pkg_len as u64,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(stg_reuse.status(), reqwest::StatusCode::OK);
        let reused: AgentUpgradeStageResponse = stg_reuse.json().await.unwrap();
        assert!(reused.already_staged);

        // 5. Reject non-hex/UTF-8 sha256, SSRF package_url, and stage during upgrade_in_progress -> 409.
        let bad_sha_resp = client
            .post(format!("http://{tunnel_addr}/agent/v1/upgrade/stage"))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .json(&AgentUpgradeStageRequest {
                job_id: "UPD-BAD-SHA".into(),
                target_version: "99.0.1".into(),
                package_url: "/internal/v1/updates/packages/99.0.1/linux-x86_64/agent".into(),
                sha256: "0123456789a中".into(),
                expected_size_bytes: 100,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(bad_sha_resp.status(), reqwest::StatusCode::BAD_REQUEST);

        let ssrf_resp = client
            .post(format!("http://{tunnel_addr}/agent/v1/upgrade/stage"))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .json(&AgentUpgradeStageRequest {
                job_id: "UPD-SSRF".into(),
                target_version: "99.0.1".into(),
                package_url: "http://169.254.169.254/latest/meta-data/".into(),
                sha256: pkg_sha.clone(),
                expected_size_bytes: 100,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(ssrf_resp.status(), reqwest::StatusCode::BAD_REQUEST);

        state
            .upgrade_in_progress
            .store(true, std::sync::atomic::Ordering::Release);
        let busy_stage_resp = client
            .post(format!("http://{tunnel_addr}/agent/v1/upgrade/stage"))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .json(&AgentUpgradeStageRequest {
                job_id: "UPD-BUSY".into(),
                target_version: "99.0.1".into(),
                package_url: "/internal/v1/updates/packages/99.0.1/linux-x86_64/agent".into(),
                sha256: pkg_sha.clone(),
                expected_size_bytes: 100,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(busy_stage_resp.status(), reqwest::StatusCode::CONFLICT);
        state
            .upgrade_in_progress
            .store(false, std::sync::atomic::Ordering::Release);

        // 6. Retry with a new job_id while previous pre-stage is Downloading cancels prior without 409.
        {
            let mut st = state.stage_state.lock().unwrap();
            *st = Some(super::StageJobRuntime {
                job_id: "UPD-OLD-DL".into(),
                sha256: pkg_sha.clone(),
                status: AgentUpgradeStageStatus::Downloading,
                downloaded_bytes: 10,
                total_bytes: pkg_len as u64,
                already_staged: false,
                already_running_target: false,
                message: "downloading".into(),
                cancel_token: tokio_util::sync::CancellationToken::new(),
            });
        }
        let retry_stage_resp = client
            .post(format!("http://{tunnel_addr}/agent/v1/upgrade/stage"))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .json(&AgentUpgradeStageRequest {
                job_id: "UPD-RETRY-DL".into(),
                target_version: "99.0.0".into(),
                package_url: "/internal/v1/updates/packages/99.0.0/linux-x86_64/agent".into(),
                sha256: pkg_sha.clone(),
                expected_size_bytes: pkg_len as u64,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(retry_stage_resp.status(), reqwest::StatusCode::OK);

        // 7. DELETE /agent/v1/upgrade/stage/{job_id} cancels an active Downloading job cleanly.
        let cancel_tok = tokio_util::sync::CancellationToken::new();
        {
            let mut st = state.stage_state.lock().unwrap();
            *st = Some(super::StageJobRuntime {
                job_id: "UPD-DEL-CANCEL".into(),
                sha256: pkg_sha.clone(),
                status: AgentUpgradeStageStatus::Downloading,
                downloaded_bytes: 10,
                total_bytes: pkg_len as u64,
                already_staged: false,
                already_running_target: false,
                message: "downloading".into(),
                cancel_token: cancel_tok.clone(),
            });
        }
        let del_resp = client
            .delete(format!(
                "http://{tunnel_addr}/agent/v1/upgrade/stage/UPD-DEL-CANCEL"
            ))
            .header("X-TaskFlow-Cluster-Token", "tok-v211")
            .send()
            .await
            .unwrap();
        assert_eq!(del_resp.status(), reqwest::StatusCode::OK);
        let del_json: serde_json::Value = del_resp.json().await.unwrap();
        assert_eq!(del_json["cancelled"], true);
        assert!(cancel_tok.is_cancelled());

        tunnel_srv.abort();
        health_srv.abort();
        pkg_srv.abort();
        handle
            .shutdown_checked(ShutdownOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn activating_workspace_fast_fails_action_execute_and_input_with_conflict() {
        use super::{AgentRpcState, build_agent_tunnel_router};
        use crate::{GitWorkspaceFactory, git_workspace::GitWorkspaceService};
        use modorch::{
            ApplicationBuilder, ComponentConfig, ComponentDescriptor, ComponentRef,
            DependencyResolution, ExecutionPolicy, FailurePolicy, FrameworkResult, Lifecycle,
            Module, ModuleFactory, ServiceHandle, SetupContext, ShutdownContext, ShutdownOptions,
            prelude::async_trait,
        };
        use std::collections::BTreeMap;
        use std::sync::{Arc, OnceLock};
        use taskflow_proto::{
            AgentWorkspaceActionRequest, ApiErrorBody, ExecuteWorkspaceItemRequest,
            ExecutionDriverMode, HostingMode, TaskItem, TaskItemStatus, WorkTask, WorkspaceAction,
            WorkspaceInputCommand, WorkspaceInputPayload,
        };
        use taskflow_updater::RestartTrigger;

        struct GitSpyFactory(Arc<OnceLock<ServiceHandle<GitWorkspaceService>>>);
        struct GitSpyModule(Arc<OnceLock<ServiceHandle<GitWorkspaceService>>>);
        impl ModuleFactory for GitSpyFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                let mut d = ComponentDescriptor::new(ComponentRef::module("git-spy"));
                d.requires = vec![ComponentRef::initiator("git-workspace")];
                d.execution = ExecutionPolicy::Concurrent {
                    max_in_flight: std::num::NonZeroUsize::new(1).expect("non-zero"),
                };
                d.failure = FailurePolicy::FailFast;
                d
            }
            fn validate_config(&self, _c: &ComponentConfig) -> FrameworkResult<()> {
                Ok(())
            }
            fn create(&self, _c: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
                Ok(Box::new(GitSpyModule(self.0.clone())))
            }
        }
        #[async_trait]
        impl Lifecycle for GitSpyModule {
            async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
                let svc = ctx.services.get::<GitWorkspaceService>(
                    &ComponentRef::initiator("git-workspace"),
                    "git-workspace",
                )?;
                let _ = self.0.set(svc);
                Ok(())
            }
            async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
                Ok(())
            }
        }
        #[async_trait]
        impl Module for GitSpyModule {
            fn descriptor(&self) -> ComponentDescriptor {
                GitSpyFactory(self.0.clone()).descriptor()
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws");
        let scratch_root = tmp.path().join("scratch");
        let state_dir = tmp.path().join("upd-state");
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&scratch_root).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();

        // Intentionally omit SessionSupervisorFactory so requests that bypass
        // `reject_if_activating` hit the missing module and return 500 instead of 409.
        let git_slot = Arc::new(OnceLock::new());
        let mut b = ApplicationBuilder::new("agent-rpc-activating-fast-fail");
        b.register_initiator(GitWorkspaceFactory)
            .unwrap()
            .register_module(GitSpyFactory(git_slot.clone()))
            .unwrap();
        let mut sel = modorch::ComponentSelection::new();
        sel.configure(
            ComponentRef::initiator("git-workspace"),
            serde_json::json!({ "workspace_root": ws_root, "scratch_root": scratch_root }),
        );
        sel.configure(ComponentRef::module("git-spy"), serde_json::json!({}));
        let handle = b
            .selection(sel)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        let git_svc = git_slot.get().expect("git handle captured").clone();
        let state = AgentRpcState {
            external: handle.event_hub().external(),
            git_handle: git_svc.clone(),
            hosting_mode: HostingMode::Manual,
            service_name: None,
            restart_trigger: Arc::new(RestartTrigger::new()),
            update_state_dir: state_dir,
            _legacy_update_http_proxy: None,
            local_health_url: "http://127.0.0.1:19090/healthz".into(),
            ephemeral_listen_port: false,
            control_url: "http://127.0.0.1:19999".into(),
            node_id: "n-act".into(),
            cluster_token: "tok-act".into(),
            upgrade_in_progress: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stage_state: Arc::new(std::sync::Mutex::new(None)),
            stage_io_lock: Arc::new(tokio::sync::Mutex::new(())),
            shutdown_cancel: tokio_util::sync::CancellationToken::new(),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = build_agent_tunnel_router(state);
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let ws_id = "WS-ACT-RPC-1";
        let activating = git_svc.acquire().unwrap().activating_workspaces();
        activating.lock().unwrap().insert(ws_id.to_string(), 1);

        let now = "2026-12-20T00:00:00Z".to_string();
        let pause_req = AgentWorkspaceActionRequest {
            epoch: 1,
            instance_token: "inst-1".into(),
            action: WorkspaceAction::Pause,
            retention_policy: None,
            git_repo_url: None,
            scoped_git_token: None,
            process_data_store: None,
            action_version: None,
            keep_workspace_active: false,
            expected_item_id: None,
        };
        let resume_req = AgentWorkspaceActionRequest {
            action: WorkspaceAction::Resume,
            ..pause_req.clone()
        };
        let exec_req = ExecuteWorkspaceItemRequest {
            epoch: 1,
            instance_token: "inst-1".into(),
            task: WorkTask {
                task_id: "TSK-ACT-1".into(),
                workspace_id: ws_id.into(),
                seq_order: 1,
                name: "act-task".into(),
                goal_description: String::new(),
                priority: Default::default(),
                status: Default::default(),
                progress_pct: 0,
                task_params: serde_json::json!({}),
                created_at: now.clone(),
                updated_at: now.clone(),
                completed_at: None,
            },
            item: TaskItem {
                item_id: "ITM-ACT-1".into(),
                task_id: "TSK-ACT-1".into(),
                workspace_id: ws_id.into(),
                step_index: 1,
                depends_on: Vec::new(),
                name: "act-item".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::StructuredIpc,
                driver_config: None,
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
                status: TaskItemStatus::Running,
                progress_pct: 0,
                structured_outcome: None,
                turn_harvest: None,
                guard_runs: Vec::new(),
                outcome_acknowledged_at: None,
                superseded_by_item_id: None,
                outcome_ack_note: None,
                last_error: None,
                started_at: Some(now.clone()),
                updated_at: now,
                completed_at: None,
            },
        };
        let send_cmd = WorkspaceInputCommand {
            expected_epoch: 1,
            idempotency_key: "idem-send".into(),
            payload: WorkspaceInputPayload::SendTurn {
                session_key: "main".into(),
                item_id: None,
                prompt: "hello".into(),
                model: None,
                thought_level: None,
                attachments: Vec::new(),
                system_context: None,
                turn_id: None,
                guard_auto_fix: None,
                review_auto_fix: None,
            },
        };
        let append_cmd = WorkspaceInputCommand {
            expected_epoch: 1,
            idempotency_key: "idem-append".into(),
            payload: WorkspaceInputPayload::AppendTurn {
                session_key: "main".into(),
                item_id: None,
                prompt: "more".into(),
                attachments: Vec::new(),
                turn_id: None,
                allow_review_context: false,
                review_cycle_id: None,
            },
        };
        let make_activate_req = |target_ws: &str| taskflow_proto::ActivateWorkspaceRequest {
            workspace_id: target_ws.into(),
            new_epoch: 1,
            instance_token: "inst-1".into(),
            checkout_sha: None,
            expected_context_revision: None,
            expected_context_digest: None,
            source_branch: None,
            mode: taskflow_proto::MigrationMode::LiveCheckpoint,
            runtime_spec: taskflow_proto::WorkspaceRuntimeSpec {
                name: "act-ws".into(),
                work_dir: None,
                common_goal: "goal".into(),
                retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                git_repo_url: "https://example.com/repo.git".into(),
                git_base_ref: "main".into(),
                disk_quota_mb: 512,
                default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                active_task: None,
                active_item: None,
                completed_task_refs: BTreeMap::new(),
                process_data_store: None,
                expected_data_branch: None,
                expected_data_sha: None,
                expected_data_repos: Vec::new(),
                default_acp_profile: None,
                default_acp_model: None,
                default_acp_thought_level: None,
                orchestrator_api_url: None,
                orchestrator_token: None,
                context_manifest: None,
                metadata_version: 1,
                governance_policy_revision: 0,
                effective_governance_policy: None,
                data_repo_exports: Vec::new(),
            },
            scoped_git_token: None,
            resolved_resources: None,
            resolved_shared_context: None,
            initial_runtime_seq: 0,
        };

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let assert_activating_conflict = |resp: reqwest::Response| async move {
            assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
            let body: ApiErrorBody = resp.json().await.unwrap();
            assert_eq!(body.code, "ERR_CONFLICT");
            assert!(
                body.message
                    .contains("is initializing on node; please retry shortly"),
                "unexpected conflict message: {}",
                body.message
            );
        };

        for (label, resp) in [
            (
                "action-pause",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/{ws_id}/action"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&pause_req)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "action-resume",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/{ws_id}/action"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&resume_req)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "execute",
                client
                    .post(format!(
                        "http://{addr}/agent/v1/workspaces/{ws_id}/items/execute"
                    ))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&exec_req)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "input-send",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/{ws_id}/input"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&send_cmd)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "input-append",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/{ws_id}/input"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&append_cmd)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "activate",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/activate"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&make_activate_req(ws_id))
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "stream",
                client
                    .get(format!(
                        "http://{addr}/agent/v1/workspaces/{ws_id}/stream?since_seq=0"
                    ))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .send()
                    .await
                    .unwrap(),
            ),
        ] {
            let status = resp.status();
            assert_eq!(
                status,
                reqwest::StatusCode::CONFLICT,
                "{label} must fast-fail 409 while activating"
            );
            assert_activating_conflict(resp).await;
        }

        // Per-workspace isolation: another workspace is NOT rejected with 409.
        for (label, resp) in [
            (
                "other-input",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/WS-OTHER/input"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&send_cmd)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "other-activate",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/activate"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&make_activate_req("WS-OTHER"))
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "other-stream",
                client
                    .get(format!(
                        "http://{addr}/agent/v1/workspaces/WS-OTHER/stream?since_seq=0"
                    ))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .send()
                    .await
                    .unwrap(),
            ),
        ] {
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                "{label} must bypass reject_if_activating for another workspace"
            );
        }

        // Once activation completes, requests pass `reject_if_activating` and reach the hub (500).
        activating.lock().unwrap().remove(ws_id);
        for (label, resp) in [
            (
                "post-act-action",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/{ws_id}/action"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&resume_req)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "post-act-execute",
                client
                    .post(format!(
                        "http://{addr}/agent/v1/workspaces/{ws_id}/items/execute"
                    ))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&exec_req)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "post-act-input",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/{ws_id}/input"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&send_cmd)
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "post-act-activate",
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/activate"))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .json(&make_activate_req(ws_id))
                    .send()
                    .await
                    .unwrap(),
            ),
            (
                "post-act-stream",
                client
                    .get(format!(
                        "http://{addr}/agent/v1/workspaces/{ws_id}/stream?since_seq=0"
                    ))
                    .header("X-TaskFlow-Cluster-Token", "tok-act")
                    .send()
                    .await
                    .unwrap(),
            ),
        ] {
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                "{label} should bypass reject_if_activating after activation clears"
            );
        }

        srv.abort();
        handle
            .shutdown_checked(ShutdownOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn upgrade_rejects_initializing_and_quiescing_workspaces() {
        use super::{AgentRpcState, build_agent_tunnel_router};
        use crate::{GitWorkspaceFactory, git_workspace::GitWorkspaceService};
        use modorch::{
            ApplicationBuilder, ComponentConfig, ComponentDescriptor, ComponentRef,
            ComponentSelection, DependencyResolution, ExecutionPolicy, FailurePolicy,
            FrameworkResult, HandlerContext, HandlerRegistration, HandlerReply, Lifecycle,
            MessageEnvelope, Module, ModuleFactory, SerialHandler, ServiceHandle, SetupContext,
            ShutdownContext, ShutdownOptions, SubscriptionSpec, prelude::async_trait,
        };
        use std::sync::{Arc, OnceLock};
        use taskflow_proto::{
            AgentUpgradeRequest, ApiErrorBody, HostedWorkspaceReport, HostingMode, WorkspaceStatus,
            topics::AGENT_WORKSPACES_SNAPSHOT,
        };
        use taskflow_updater::RestartTrigger;

        struct GitSpyFactory(Arc<OnceLock<ServiceHandle<GitWorkspaceService>>>);
        struct GitSpyModule(Arc<OnceLock<ServiceHandle<GitWorkspaceService>>>);
        impl ModuleFactory for GitSpyFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                let mut d = ComponentDescriptor::new(ComponentRef::module("git-spy"));
                d.requires = vec![ComponentRef::initiator("git-workspace")];
                d.execution = ExecutionPolicy::Concurrent {
                    max_in_flight: std::num::NonZeroUsize::new(1).expect("non-zero"),
                };
                d.failure = FailurePolicy::FailFast;
                d
            }
            fn validate_config(&self, _c: &ComponentConfig) -> FrameworkResult<()> {
                Ok(())
            }
            fn create(&self, _c: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
                Ok(Box::new(GitSpyModule(self.0.clone())))
            }
        }
        #[async_trait]
        impl Lifecycle for GitSpyModule {
            async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
                let svc = ctx.services.get::<GitWorkspaceService>(
                    &ComponentRef::initiator("git-workspace"),
                    "git-workspace",
                )?;
                let _ = self.0.set(svc);
                Ok(())
            }
            async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
                Ok(())
            }
        }
        #[async_trait]
        impl Module for GitSpyModule {
            fn descriptor(&self) -> ComponentDescriptor {
                GitSpyFactory(self.0.clone()).descriptor()
            }
        }

        struct SnapStubFactory;
        struct SnapStubModule;
        struct SnapStubHandler;
        impl ModuleFactory for SnapStubFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                let mut d = ComponentDescriptor::new(ComponentRef::module("session-supervisor"));
                d.execution = ExecutionPolicy::Dynamic {
                    max_lanes: std::num::NonZeroUsize::new(4).expect("non-zero"),
                    idle_timeout: std::time::Duration::from_secs(60),
                };
                d.failure = FailurePolicy::FailFast;
                d
            }
            fn validate_config(&self, _c: &ComponentConfig) -> FrameworkResult<()> {
                Ok(())
            }
            fn create(&self, _c: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
                Ok(Box::new(SnapStubModule))
            }
        }
        #[async_trait]
        impl SerialHandler for SnapStubHandler {
            async fn handle(
                &mut self,
                _ctx: &HandlerContext,
                message: MessageEnvelope,
            ) -> FrameworkResult<HandlerReply> {
                if message.topic == AGENT_WORKSPACES_SNAPSHOT {
                    let reports = vec![HostedWorkspaceReport {
                        workspace_id: "WS-Q-UPG".into(),
                        epoch: 1,
                        instance_token: "tok-q".into(),
                        status: WorkspaceStatus::Idle,
                        has_active_execution: true,
                        ..Default::default()
                    }];
                    return Ok(Arc::new(reports));
                }
                Err(modorch::FrameworkError::ServiceUnavailable(
                    "unexpected topic".into(),
                ))
            }
        }
        #[async_trait]
        impl Lifecycle for SnapStubModule {
            async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
                Ok(())
            }
            async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
                Ok(())
            }
        }
        #[async_trait]
        impl Module for SnapStubModule {
            fn descriptor(&self) -> ComponentDescriptor {
                SnapStubFactory.descriptor()
            }
            fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
                let target = ComponentRef::module("session-supervisor");
                Ok(Some(HandlerRegistration::Dynamic {
                    max_lanes: std::num::NonZeroUsize::new(4).expect("non-zero"),
                    idle_timeout: std::time::Duration::from_secs(60),
                    factory: Box::new(|_lane| {
                        Ok(Box::new(SnapStubHandler) as Box<dyn SerialHandler>)
                    }),
                    subscriptions: vec![SubscriptionSpec::new(
                        1205,
                        target,
                        AGENT_WORKSPACES_SNAPSHOT,
                    )],
                }))
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws");
        let scratch_root = tmp.path().join("scratch");
        let state_dir = tmp.path().join("updates");
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&scratch_root).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();

        let spy_slot = Arc::new(OnceLock::new());
        let mut b = ApplicationBuilder::new("agent-upg-busy-test");
        b.register_initiator(GitWorkspaceFactory)
            .unwrap()
            .register_module(GitSpyFactory(spy_slot.clone()))
            .unwrap()
            .register_module(SnapStubFactory)
            .unwrap();
        let mut sel = ComponentSelection::new();
        sel.configure(
            ComponentRef::initiator("git-workspace"),
            serde_json::json!({ "workspace_root": ws_root, "scratch_root": scratch_root }),
        );
        sel.configure(ComponentRef::module("git-spy"), serde_json::json!({}));
        sel.configure(
            ComponentRef::module("session-supervisor"),
            serde_json::json!({}),
        );
        let handle = b
            .selection(sel)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        let git_svc = spy_slot.get().unwrap().clone();
        let activating = git_svc.acquire().unwrap().activating_workspaces();

        let state = AgentRpcState {
            external: handle.event_hub().external(),
            git_handle: git_svc,
            hosting_mode: HostingMode::Manual,
            service_name: None,
            restart_trigger: Arc::new(RestartTrigger::new()),
            update_state_dir: tmp.path().join("updates"),
            _legacy_update_http_proxy: None,
            local_health_url: "http://127.0.0.1:19090/healthz".into(),
            ephemeral_listen_port: false,
            control_url: "http://127.0.0.1:19080".into(),
            node_id: "n-upg-busy".into(),
            cluster_token: "tok-upg".into(),
            upgrade_in_progress: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stage_state: Arc::new(std::sync::Mutex::new(None)),
            stage_io_lock: Arc::new(tokio::sync::Mutex::new(())),
            shutdown_cancel: tokio_util::sync::CancellationToken::new(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, build_agent_tunnel_router(state)).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let req = AgentUpgradeRequest {
            job_id: "UPD-BUSY-1".into(),
            target_version: "99.0.0".into(),
            package_url: "/internal/v1/updates/packages/99.0.0/linux-x86_64/agent".into(),
            sha256: "a".repeat(64),
            expected_size_bytes: 16,
        };

        // 1. ActivatingWorkspaceGuard blocks /agent/v1/upgrade with 409 ERR_NODE_BUSY naming the workspace.
        let act_guard =
            crate::session_supervisor::ActivatingWorkspaceGuard::enter(&activating, "WS-INIT-UPG");
        let resp_init = client
            .post(format!("http://{addr}/agent/v1/upgrade"))
            .header("X-TaskFlow-Cluster-Token", "tok-upg")
            .json(&req)
            .send()
            .await
            .unwrap();
        assert_eq!(resp_init.status(), reqwest::StatusCode::CONFLICT);
        let err_init: ApiErrorBody = resp_init.json().await.unwrap();
        assert_eq!(err_init.code, "ERR_NODE_BUSY");
        assert!(
            err_init.message.contains("WS-INIT-UPG"),
            "unexpected init busy message: {}",
            err_init.message
        );
        drop(act_guard);

        // 2. Hosted report with has_active_execution=true (quiescing/active) blocks with 409 naming WS-Q-UPG.
        let resp_q = client
            .post(format!("http://{addr}/agent/v1/upgrade"))
            .header("X-TaskFlow-Cluster-Token", "tok-upg")
            .json(&req)
            .send()
            .await
            .unwrap();
        assert_eq!(resp_q.status(), reqwest::StatusCode::CONFLICT);
        let err_q: ApiErrorBody = resp_q.json().await.unwrap();
        assert_eq!(err_q.code, "ERR_NODE_BUSY");
        assert!(
            err_q.message.contains("WS-Q-UPG"),
            "unexpected quiescing busy message: {}",
            err_q.message
        );

        srv.abort();
        handle
            .shutdown_checked(ShutdownOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_prefetch_and_gc_on_fresh_dynamic_lane_never_hits_queue_full() {
        use super::*;
        use crate::git_workspace::GitWorkspaceFactory;
        use crate::session_supervisor::SessionSupervisorFactory;
        use std::sync::OnceLock;

        struct LocalGitSpyFactory(Arc<OnceLock<ServiceHandle<GitWorkspaceService>>>);
        struct LocalGitSpy(Arc<OnceLock<ServiceHandle<GitWorkspaceService>>>);

        impl ModuleFactory for LocalGitSpyFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                let mut d = ComponentDescriptor::new(ComponentRef::module("git-spy-lane"));
                d.requires = vec![ComponentRef::initiator("git-workspace")];
                d.execution = ExecutionPolicy::Concurrent {
                    max_in_flight: std::num::NonZeroUsize::new(1).expect("non-zero"),
                };
                d.failure = FailurePolicy::StopDependents;
                d
            }
            fn create(&self, _config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
                Ok(Box::new(LocalGitSpy(self.0.clone())))
            }
        }

        #[async_trait]
        impl Lifecycle for LocalGitSpy {
            async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
                let svc = ctx.services.get::<GitWorkspaceService>(
                    &ComponentRef::initiator("git-workspace"),
                    "git-workspace",
                )?;
                let _ = self.0.set(svc);
                Ok(())
            }
        }

        #[async_trait]
        impl Module for LocalGitSpy {
            fn descriptor(&self) -> ComponentDescriptor {
                LocalGitSpyFactory(self.0.clone()).descriptor()
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws");
        let scratch_root = tmp.path().join("scratch");
        let state_dir = tmp.path().join("state");
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&scratch_root).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();

        let spy_slot = Arc::new(OnceLock::new());
        let mut b = ApplicationBuilder::new("agent-fresh-lane-race-test");
        b.register_initiator(GitWorkspaceFactory)
            .unwrap()
            .register_module(SessionSupervisorFactory)
            .unwrap()
            .register_module(LocalGitSpyFactory(spy_slot.clone()))
            .unwrap();
        let mut sel = ComponentSelection::new();
        sel.configure(
            ComponentRef::initiator("git-workspace"),
            serde_json::json!({ "workspace_root": ws_root, "scratch_root": scratch_root }),
        );
        sel.configure(
            ComponentRef::module("session-supervisor"),
            serde_json::json!({
                "node_id": "n-lane-race",
                "control_url": "http://127.0.0.1:19999"
            }),
        );
        sel.configure(ComponentRef::module("git-spy-lane"), serde_json::json!({}));
        let handle = b
            .selection(sel)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        let git_svc = spy_slot.get().expect("git handle captured").clone();
        let state = AgentRpcState {
            external: handle.event_hub().external(),
            git_handle: git_svc,
            hosting_mode: HostingMode::Manual,
            service_name: None,
            restart_trigger: Arc::new(RestartTrigger::new()),
            update_state_dir: state_dir,
            _legacy_update_http_proxy: None,
            local_health_url: "http://127.0.0.1:19090/healthz".into(),
            ephemeral_listen_port: false,
            control_url: "http://127.0.0.1:19999".into(),
            node_id: "n-lane-race".into(),
            cluster_token: "tok-lane".into(),
            upgrade_in_progress: Arc::new(AtomicBool::new(false)),
            stage_state: Arc::new(Mutex::new(None)),
            stage_io_lock: Arc::new(tokio::sync::Mutex::new(())),
            shutdown_cancel: tokio_util::sync::CancellationToken::new(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = build_agent_tunnel_router(state);
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for idx in 0..20 {
            let ws_id = format!("WS-FRESH-LANE-{idx}");
            let gc_req = GcWorkspaceRequest {
                workspace_id: ws_id.clone(),
                work_dir: Some(ws_id.clone()),
                expected_epoch: 1,
                retain_secs: 0,
            };
            let pf_req = PrefetchWorkspaceRequest {
                workspace_id: ws_id.clone(),
                work_dir: Some(ws_id),
                git_repo_url: "http://127.0.0.1:1/nonexistent.git".into(),
                source_branch: "main".into(),
                target_sha: "0000000000000000000000000000000000000000".into(),
                scoped_git_token: None,
                process_data_store: None,
                target_data_branch: None,
                target_data_sha: None,
                target_data_repos: std::collections::BTreeMap::new(),
            };
            let (gc_res, pf_res) = tokio::join!(
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/gc"))
                    .header("X-TaskFlow-Cluster-Token", "tok-lane")
                    .json(&gc_req)
                    .send(),
                client
                    .post(format!("http://{addr}/agent/v1/workspaces/prefetch"))
                    .header("X-TaskFlow-Cluster-Token", "tok-lane")
                    .json(&pf_req)
                    .send()
            );
            let gc_body = gc_res.unwrap().text().await.unwrap();
            let pf_body = pf_res.unwrap().text().await.unwrap();
            assert!(
                !gc_body.contains("queue full") && !gc_body.contains("Backpressure"),
                "gc hit backpressure on fresh lane {idx}: {gc_body}"
            );
            assert!(
                !pf_body.contains("queue full") && !pf_body.contains("Backpressure"),
                "prefetch hit backpressure on fresh lane {idx}: {pf_body}"
            );
        }

        srv.abort();
        handle
            .shutdown_checked(ShutdownOptions::default())
            .await
            .unwrap();
    }
}
