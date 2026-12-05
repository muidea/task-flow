use crate::{
    builtin_git::BuiltinGitService,
    hosting_proxy::{
        ConsumeTicketMsg, HOSTING_PROXY_CONSUME_TICKET, HOSTING_PROXY_INPUT,
        HOSTING_PROXY_ISSUE_TICKET, HOSTING_PROXY_RUNTIME, HOSTING_PROXY_STREAM, IssueTicketMsg,
        ProxyInputMsg, ProxyRuntimeMsg, ProxyStreamMsg, ProxyStreamResponseSlot,
    },
    messages::{
        MigrationExecuteMsg, NodeHeartbeatMsg, NodePatchMsg, NodeRegisterMsg, RuntimeHealthSlot,
        TaskItemActionMsg, WorkspaceActionMsg, WorkspaceContextMutateMsg, WorkspaceCreateMsg,
        WorkspaceDeleteMsg, WorkspaceDispatchNextMsg, WorkspaceProposalsMsg, WorkspaceReportMsg,
        WorkspaceSchedulableEvent, WorkspaceStateCommitMsg, decode_reply, map_hub_err,
    },
    state_ledger::{
        CONTROL_WORKSPACES_CONTEXT_MUTATE, CONTROL_WORKSPACES_CREATE, CONTROL_WORKSPACES_DELETE,
        CONTROL_WORKSPACES_DISPATCH_NEXT,
    },
    update_coordinator::{UpdateCoordinator, UpdateCoordinatorConfig},
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    num::NonZeroUsize,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use taskflow_proto::{
    ApiErrorBody, AuthoritativeWorkspaceState, BatchNodeUpdateRequest, BatchNodeUpdateResponse,
    CommitWorkspaceStateRequest, ContextInspectorQuery, ContextInspectorResponse,
    CreateNodeRequest, CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceRequest,
    GcWorkspaceRequest, GitRepoSource, HostedWorkspaceSnapshot, HostingMode,
    MigrateWorkspaceRequest, MigrationOrder, NodeHeartbeatRequest, NodeHeartbeatResponse,
    PatchNodeRequest, PatchTaskItemRequest, PatchWorkTaskRequest, PatchWorkspaceRequest,
    ReleaseManifest, ReportWorkspaceStatusRequest, RuntimeSnapshotQuery, StreamTicketResponse,
    SubmitProposalsRequest, TaskFlowError, TaskItem, TaskItemActionRequest,
    TriggerControlUpdateRequest, TriggerNodeUpdateRequest, UpdateCheckRequest, UpdateJob,
    UpdateRole, UpdateStatusResponse, UpsertWorkspaceContextFilesRequest, WorkTask, WorkerNodeView,
    Workspace, WorkspaceActionRequest, WorkspaceContextFile, WorkspaceDetailResponse,
    WorkspaceInputAck, WorkspaceInputCommand, WorkspaceListQuery, WorkspaceRecoveryContextResponse,
    WorkspaceStatus,
    topics::{
        CONTROL_ITEMS_ACTION, CONTROL_NODES_HEARTBEAT, CONTROL_NODES_PATCH, CONTROL_NODES_REGISTER,
        CONTROL_PROPOSALS_SUBMIT, CONTROL_WORKSPACES_ACTION, CONTROL_WORKSPACES_REPORT,
        CONTROL_WORKSPACES_STATE_COMMIT, MIGRATION_EXECUTE, WORKSPACE_SCHEDULABLE,
    },
};
use taskflow_storage::TaskFlowRepo;
use taskflow_updater::RestartTrigger;
use tokio::net::TcpSocket;
use tower_http::{cors::CorsLayer, services::ServeDir};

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
            update: UpdateCoordinatorConfig::default(),
        }
    }
}

pub fn control_http_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("control-http"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
        ComponentRef::initiator("builtin-git"),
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
            server_task: None,
            update_timer: None,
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
    server_task: Option<TaskHandle>,
    update_timer: Option<TimerHandle>,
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
        if let Some(task) = &self.server_task {
            let _ = task.wait_finished().await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.socket.take();
        self.server_task.take();
        self.update_timer.take();
        self.repo_handle.take();
        self.git_handle.take();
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
        let external = ctx.event_hub.external();
        let runtime_health = self.runtime_health.clone();
        let frontend_dir = self.config.frontend_dir.clone();
        let local_addr = listener.local_addr().map_err(io_err)?;
        if let Ok(gl) = git_handle.acquire() {
            gl.set_default_http_port(local_addr.port());
        }
        let update_coord = self.update_coord.clone();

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
            int_http: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(10))
                .build()
                .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))?,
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
        let router = router.layer(CorsLayer::permissive());

        tracing::info!(
            addr = %local_addr,
            ui_mode,
            "control-http listening"
        );
        self.server_task = Some(ctx.tasks.spawn(move |cancel| async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    cancel.cancelled().await;
                })
                .await
                .map_err(|e| FrameworkError::InvalidConfig(format!("axum serve error: {e}")))
        })?);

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
                        if let Ok(lease) = repo_bg.acquire() {
                            if let Err(err) = coord.check_latest_release(&lease, None).await {
                                tracing::debug!(error = %err, "background GitHub release check failed");
                            }
                        }
                        Ok(())
                    })
                }),
            )?);
        }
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
struct HttpState {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    git_handle: ServiceHandle<BuiltinGitService>,
    external: ExternalEventHub,
    runtime_health: RuntimeHealthSlot,
    update_coord: Arc<UpdateCoordinator>,
    local_health_url: String,
    control_advertise_url: Option<String>,
    admin_api_token: String,
    cluster_token: String,
    int_http: reqwest::Client,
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
        .route("/api/v1/nodes", get(list_nodes).post(create_node_admin))
        .route(
            "/api/v1/nodes/{node_id}",
            patch(patch_node).delete(delete_node),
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
            "/api/v1/workspaces/{ws_id}/context/files",
            post(post_workspace_context_files)
                .delete(delete_workspace_context_file)
                .layer(DefaultBodyLimit::max(4 * 1024 * 1024)),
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
            "/api/v1/items/{item_id}",
            patch(patch_task_item).delete(delete_task_item),
        )
        .route("/api/v1/items/{item_id}/actions", post(post_item_action))
        .route("/api/v1/migrations", get(list_migrations))
        .route("/api/v1/migrations/{order_id}", get(get_migration))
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
            "/api/v1/updates/nodes/batch-apply",
            post(post_batch_apply_nodes),
        )
        .route("/api/v1/updates/jobs", get(get_update_jobs))
        // Install / Uninstall Scripts
        .route("/install/agent.sh", get(serve_install_agent_sh))
        .route("/install/agent.ps1", get(serve_install_agent_ps1))
        .route("/uninstall/agent.sh", get(serve_uninstall_agent_sh))
        .route("/uninstall/agent.ps1", get(serve_uninstall_agent_ps1))
        .route("/uninstall/control.sh", get(serve_uninstall_control_sh))
        .route("/uninstall/control.ps1", get(serve_uninstall_control_ps1))
        .route(
            "/internal/v1/updates/packages/{version}/{platform}/{role}",
            get(internal_download_package),
        )
        // Internal Agent -> Control routes
        .route("/internal/v1/nodes", post(create_node_internal))
        .route(
            "/internal/v1/nodes/{node_id}/heartbeat",
            post(post_heartbeat),
        )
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
        .merge(git_routes)
        .with_state(state)
}

struct AppHttpError(TaskFlowError);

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

fn check_admin_auth(s: &HttpState, headers: &HeaderMap) -> Result<(), AppHttpError> {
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
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(s.update_coord.get_status(&lease).await?))
}

async fn post_check_updates(
    State(s): State<HttpState>,
    headers: HeaderMap,
    req_opt: Option<Json<UpdateCheckRequest>>,
) -> Result<Json<ReleaseManifest>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let prerelease = req_opt.and_then(|j| j.0.prerelease);
    Ok(Json(
        s.update_coord
            .check_latest_release(&lease, prerelease)
            .await?,
    ))
}

async fn post_apply_control_update(
    State(s): State<HttpState>,
    headers: HeaderMap,
    req_opt: Option<Json<TriggerControlUpdateRequest>>,
) -> Result<(StatusCode, Json<UpdateJob>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let req = req_opt.map(|j| j.0).unwrap_or_default();
    let job = s
        .update_coord
        .apply_control_update(&lease, req, &s.local_health_url)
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
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let base_url = resolve_control_base_url(&headers, &s.local_health_url);
    let req = req_opt.map(|j| j.0).unwrap_or_default();
    let job = s
        .update_coord
        .apply_node_update(&lease, &node_id, req, &base_url)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn post_batch_apply_nodes(
    State(s): State<HttpState>,
    headers: HeaderMap,
    req_opt: Option<Json<BatchNodeUpdateRequest>>,
) -> Result<Json<BatchNodeUpdateResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let base_url = resolve_control_base_url(&headers, &s.local_health_url);
    let req = req_opt.map(|j| j.0).unwrap_or_default();
    Ok(Json(
        s.update_coord
            .batch_apply_node_updates(&lease, req, &base_url)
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

async fn internal_download_package(
    State(s): State<HttpState>,
    Path((version, platform, role_raw)): Path<(String, String, String)>,
) -> Result<Response, AppHttpError> {
    let role = UpdateRole::parse(&role_raw)
        .ok_or_else(|| TaskFlowError::InvalidRequest(format!("invalid role {role_raw}")))?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let pkg = s
        .update_coord
        .read_cached_package(&lease, &version, &platform, role)
        .await?;
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{}\"", pkg.filename),
            ),
            (
                header::HeaderName::from_static("x-taskflow-sha256"),
                pkg.sha256,
            ),
            (
                header::HeaderName::from_static("x-taskflow-version"),
                pkg.version,
            ),
        ],
        pkg.bytes,
    )
        .into_response())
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
    let overview = lease.get_overview(summary).await?;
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
    Ok(Json(lease.list_nodes().await?))
}

async fn create_node_admin(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateNodeRequest>,
) -> Result<(StatusCode, Json<WorkerNodeView>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    dispatch_register_node(&s, req).await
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
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_NODES_REGISTER,
            Destination::Component(ComponentRef::module("node-registry")),
            NodeRegisterMsg(req),
            MessageOptions {
                lane_key: Some(lane),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let node: WorkerNodeView = decode_reply(reply)?;
    Ok((StatusCode::CREATED, Json(node)))
}

async fn patch_node(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(req): Json<PatchNodeRequest>,
) -> Result<Json<WorkerNodeView>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let handle = s
        .external
        .request::<_, Value>(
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
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let node: WorkerNodeView = decode_reply(reply)?;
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

async fn get_workspace(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<WorkspaceDetailResponse>, AppHttpError> {
    if check_admin_auth(&s, &headers).is_err() && check_cluster_auth(&s, &headers).is_err() {
        return Err(TaskFlowError::Unauthorized("missing admin or cluster token".into()).into());
    }
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let workspace = lease.get_workspace(&ws_id).await?;
    let tasks = lease.list_work_tasks(&ws_id).await?;
    let items = lease.list_workspace_items(&ws_id).await?;
    let states = lease.list_workspace_states(&ws_id).await?;
    let migrations = lease.list_workspace_migrations(&ws_id, 50).await?;
    Ok(Json(WorkspaceDetailResponse {
        workspace,
        tasks,
        items,
        states,
        migrations,
    }))
}

async fn create_workspace(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateWorkspaceRequest>,
) -> Result<(StatusCode, Json<Workspace>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let idem = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let lane = req
        .workspace_id
        .clone()
        .or_else(|| idem.clone())
        .unwrap_or_else(|| req.name.clone());
    let handle = s
        .external
        .request::<_, Value>(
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
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let ws: Workspace = decode_reply(reply)?;
    Ok((StatusCode::CREATED, Json(ws)))
}

async fn patch_workspace(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<PatchWorkspaceRequest>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.patch_workspace(&ws_id, req).await?))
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

    let bound_node_endpoint = if let Some(ref node_id) = ws.assigned_node_id {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .get_node(node_id)
            .await
            .ok()
            .map(|n| n.node.endpoint.trim_end_matches('/').to_string())
            .filter(|ep| !ep.starts_with("sim://"))
    } else {
        None
    };

    let handle = s
        .external
        .request::<_, Value>(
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
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let _: Value = decode_reply(reply)?;

    // Stop active child process tree and clean active directory on bound Agent ONLY AFTER DB deletion succeeds.
    if let Some(ep) = bound_node_endpoint {
        let pause_req = serde_json::json!({
            "epoch": ws.current_epoch,
            "instance_token": ws.instance_token.clone().unwrap_or_default(),
            "action": "PAUSE"
        });
        let mut b1 = s
            .int_http
            .post(format!("{ep}/agent/v1/workspaces/{ws_id}/action"))
            .json(&pause_req);
        if !s.cluster_token.is_empty() {
            b1 = b1.header("X-TaskFlow-Cluster-Token", &s.cluster_token);
        }
        let _ = b1.send().await;

        let gc_req = GcWorkspaceRequest {
            workspace_id: ws_id,
            expected_epoch: ws.current_epoch,
            retain_secs: 0,
        };
        let mut b2 = s
            .int_http
            .post(format!("{ep}/agent/v1/workspaces/gc"))
            .json(&gc_req);
        if !s.cluster_token.is_empty() {
            b2 = b2.header("X-TaskFlow-Cluster-Token", &s.cluster_token);
        }
        let _ = b2.send().await;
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
) -> Result<ContextInspectorResponse, AppHttpError> {
    let (ws, states) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        (
            lease.get_workspace(&ws_id).await?,
            lease.list_workspace_states(&ws_id).await?,
        )
    };
    let last_purged = states
        .first()
        .map(|st| st.purged_ephemeral_count)
        .unwrap_or(0);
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
            for f in &files {
                if f.path.starts_with(".taskflow/outcomes/") && f.path.ends_with(".json") {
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
        build_context_inspector_response(&s, ws_id, q.file).await?,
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
    let handle = s
        .external
        .request::<_, Value>(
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
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let _ws: Workspace = decode_reply(reply)?;
    let selected =
        last_path.and_then(|p| taskflow_proto::normalize_and_validate_seed_path(&p).ok());
    Ok(Json(
        build_context_inspector_response(&s, ws_id, selected).await?,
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
    let handle = s
        .external
        .request::<_, Value>(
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
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let _ws: Workspace = decode_reply(reply)?;
    Ok(Json(
        build_context_inspector_response(&s, ws_id, None).await?,
    ))
}

async fn post_workspace_action(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<WorkspaceActionRequest>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_WORKSPACES_ACTION,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceActionMsg {
                workspace_id: ws_id.clone(),
                req,
            },
            MessageOptions {
                lane_key: Some(ws_id),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_hub_err)?;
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
    let handle = s
        .external
        .request::<_, Value>(
            MIGRATION_EXECUTE,
            Destination::Component(ComponentRef::module("migration-orchestrator")),
            MigrationExecuteMsg {
                workspace_id: ws_id.clone(),
                req,
            },
            MessageOptions {
                lane_key: Some(ws_id),
                ..Default::default()
            },
        )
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
    let handle = s
        .external
        .request::<_, Value>(
            HOSTING_PROXY_RUNTIME,
            Destination::Component(ComponentRef::module("hosting-proxy")),
            ProxyRuntimeMsg {
                workspace_id: ws_id,
                tail_lines: q.tail_lines,
            },
            MessageOptions::default(),
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_hub_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_stream_ticket(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<StreamTicketResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let handle = s
        .external
        .request::<_, Value>(
            HOSTING_PROXY_ISSUE_TICKET,
            Destination::Component(ComponentRef::module("hosting-proxy")),
            IssueTicketMsg {
                workspace_id: ws_id,
            },
            MessageOptions::default(),
        )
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

async fn get_workspace_stream(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Query(q): Query<ControlStreamQuery>,
) -> Result<Response, AppHttpError> {
    let ticket_ok = if let Some(ref ticket) = q.ticket {
        let h = s
            .external
            .request::<_, Value>(
                HOSTING_PROXY_CONSUME_TICKET,
                Destination::Component(ComponentRef::module("hosting-proxy")),
                ConsumeTicketMsg {
                    workspace_id: ws_id.clone(),
                    ticket: ticket.clone(),
                },
                MessageOptions::default(),
            )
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

    let handle = s
        .external
        .request::<_, ProxyStreamResponseSlot>(
            HOSTING_PROXY_STREAM,
            Destination::Component(ComponentRef::module("hosting-proxy")),
            ProxyStreamMsg {
                workspace_id: ws_id,
                since_seq,
                last_event_id,
            },
            MessageOptions::default(),
        )
        .map_err(map_hub_err)?;
    let slot = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_hub_err)?;
    let res = slot
        .result
        .lock()
        .unwrap()
        .take()
        .ok_or_else(|| TaskFlowError::Internal("empty stream proxy slot".into()))?;
    res.map_err(AppHttpError)
}

async fn post_workspace_input(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(cmd): Json<WorkspaceInputCommand>,
) -> Result<Json<WorkspaceInputAck>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let handle = s
        .external
        .request::<_, Value>(
            HOSTING_PROXY_INPUT,
            Destination::Component(ComponentRef::module("hosting-proxy")),
            ProxyInputMsg {
                workspace_id: ws_id,
                cmd,
            },
            MessageOptions::default(),
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_hub_err)?;
    Ok(Json(decode_reply(reply)?))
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
        } else if ws.status == WorkspaceStatus::Idle {
            let _ = s.external.command(
                CONTROL_WORKSPACES_DISPATCH_NEXT,
                Destination::Component(ComponentRef::module("state-ledger")),
                WorkspaceDispatchNextMsg {
                    workspace_id: ws_id.clone(),
                },
                MessageOptions {
                    lane_key: Some(ws_id),
                    ..Default::default()
                },
            );
        }
    }
    Ok((StatusCode::CREATED, Json(item)))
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
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_ITEMS_ACTION,
            Destination::Component(ComponentRef::module("state-ledger")),
            TaskItemActionMsg { item_id, req },
            MessageOptions {
                lane_key: Some(lane_ws_id),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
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
    let handle = s
        .external
        .request::<_, Value>(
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
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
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
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_WORKSPACES_STATE_COMMIT,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceStateCommitMsg {
                workspace_id: ws_id.clone(),
                req,
            },
            MessageOptions {
                lane_key: Some(ws_id),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let state: AuthoritativeWorkspaceState = decode_reply(reply)?;
    Ok((StatusCode::CREATED, Json(state)))
}

async fn post_report_workspace_status(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<ReportWorkspaceStatusRequest>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    let handle = s
        .external
        .request::<_, Value>(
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
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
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
    let (ws, agent_ep) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(&ws_id).await?;
        let target_node = q
            .node_id
            .as_deref()
            .or(ws.assigned_node_id.as_deref())
            .unwrap_or("");
        let ep = if !target_node.is_empty() {
            lease
                .get_node(target_node)
                .await
                .map(|n| n.node.endpoint)
                .unwrap_or_default()
        } else {
            String::new()
        };
        (ws, ep)
    };

    let (git_repo_url, git_base_ref, scoped_git_token) = match &ws.git_source {
        GitRepoSource::BuiltinManaged { base_ref } => {
            if let Ok(gl) = s.git_handle.acquire() {
                let _ = gl.ensure_repo(&ws.workspace_id).await;
                let url = gl.resolve_git_repo_url(
                    &ws.workspace_id,
                    s.control_advertise_url.as_deref(),
                    &agent_ep,
                );
                let token_node = q
                    .node_id
                    .as_deref()
                    .or(ws.assigned_node_id.as_deref())
                    .unwrap_or("recovery");
                let tok = gl
                    .issue_scoped_token(&ws.workspace_id, token_node, ws.current_epoch, None)
                    .await;
                (url, base_ref.clone(), Some(tok))
            } else {
                (String::new(), base_ref.clone(), None)
            }
        }
        GitRepoSource::External {
            repo_url, base_ref, ..
        } => (repo_url.clone(), base_ref.clone(), None),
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
    }))
}

async fn post_submit_proposals(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<SubmitProposalsRequest>,
) -> Result<Json<Workspace>, AppHttpError> {
    check_cluster_auth(&s, &headers)?;
    let handle = s
        .external
        .request::<_, Value>(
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
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let ws: Workspace = decode_reply(reply)?;
    Ok(Json(ws))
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
}
