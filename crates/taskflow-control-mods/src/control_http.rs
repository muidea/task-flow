use crate::{
    messages::{
        MigrationExecuteMsg, NodeHeartbeatMsg, NodePatchMsg, NodeRegisterMsg, RuntimeHealthSlot,
        TaskActionMsg, TaskCreateMsg, TaskDeleteMsg, TaskReportMsg, TaskStateCommitMsg,
        decode_reply, map_hub_err,
    },
    update_coordinator::{UpdateCoordinator, UpdateCoordinatorConfig},
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::Value;
use std::{
    net::SocketAddr,
    num::NonZeroUsize,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use taskflow_proto::{
    ApiErrorBody, AuthoritativeTaskState, BatchNodeUpdateRequest, BatchNodeUpdateResponse,
    CommitTaskStateRequest, CreateNodeRequest, CreateTaskRequest, HostingMode, MigrateTaskRequest,
    MigrationOrder, NodeHeartbeatRequest, NodeHeartbeatResponse, PatchNodeRequest, ReleaseManifest,
    ReportTaskStatusRequest, TaskActionRequest, TaskFlowError, TaskListQuery,
    TriggerControlUpdateRequest, TriggerNodeUpdateRequest, UpdateCheckRequest, UpdateJob,
    UpdateRole, UpdateStatusResponse, WorkTask, WorkerNodeView,
    topics::{
        CONTROL_NODES_HEARTBEAT, CONTROL_NODES_PATCH, CONTROL_NODES_REGISTER, CONTROL_TASKS_ACTION,
        CONTROL_TASKS_CREATE, CONTROL_TASKS_DELETE, CONTROL_TASKS_REPORT,
        CONTROL_TASKS_STATE_COMMIT, MIGRATION_EXECUTE,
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
            update: UpdateCoordinatorConfig::default(),
        }
    }
}

pub fn control_http_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("control-http"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
        ComponentRef::module("node-registry"),
        ComponentRef::module("state-ledger"),
        ComponentRef::module("migration-orchestrator"),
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
        let cfg = if config.is_null() {
            ControlHttpConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid control-http config: {e}"))
            })?
        };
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
        self.repo_handle = Some(repo);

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
        let external = ctx.event_hub.external();
        let runtime_health = self.runtime_health.clone();
        let frontend_dir = self.config.frontend_dir.clone();
        let local_addr = listener.local_addr().map_err(io_err)?;
        let update_coord = self.update_coord.clone();

        let state = HttpState {
            repo_handle: repo_handle.clone(),
            external,
            runtime_health,
            update_coord: update_coord.clone(),
            local_health_url: format!("http://127.0.0.1:{}/healthz", local_addr.port()),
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
    external: ExternalEventHub,
    runtime_health: RuntimeHealthSlot,
    update_coord: Arc<UpdateCoordinator>,
    local_health_url: String,
}

fn build_router(state: HttpState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/v1/overview", get(get_overview))
        .route("/api/v1/nodes", get(list_nodes).post(create_node))
        .route(
            "/api/v1/nodes/{node_id}",
            patch(patch_node).delete(delete_node),
        )
        .route("/api/v1/tasks", get(list_tasks).post(create_task))
        .route("/api/v1/tasks/{task_id}", get(get_task).delete(delete_task))
        .route("/api/v1/tasks/{task_id}/states", get(list_task_states))
        .route("/api/v1/tasks/{task_id}/actions", post(post_task_action))
        .route("/api/v1/tasks/{task_id}/migrate", post(post_migrate_task))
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
        .route(
            "/internal/v1/nodes/{node_id}/heartbeat",
            post(post_heartbeat),
        )
        .route(
            "/internal/v1/tasks/{task_id}/states",
            post(post_commit_state),
        )
        .route(
            "/internal/v1/tasks/{task_id}/report",
            post(post_report_task_status),
        )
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

async fn healthz() -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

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
) -> Result<Json<UpdateStatusResponse>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(s.update_coord.get_status(&lease).await?))
}

async fn post_check_updates(
    State(s): State<HttpState>,
    req_opt: Option<Json<UpdateCheckRequest>>,
) -> Result<Json<ReleaseManifest>, AppHttpError> {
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
    req_opt: Option<Json<TriggerControlUpdateRequest>>,
) -> Result<(StatusCode, Json<UpdateJob>), AppHttpError> {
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
    Query(q): Query<UpdateJobsQuery>,
) -> Result<Json<Vec<UpdateJob>>, AppHttpError> {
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

async fn get_overview(State(s): State<HttpState>) -> Result<Json<Value>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let summary = s.runtime_health.summary();
    let overview = lease.get_overview(summary).await?;
    Ok(Json(serde_json::to_value(overview).unwrap()))
}

async fn list_nodes(State(s): State<HttpState>) -> Result<Json<Vec<WorkerNodeView>>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_nodes().await?))
}

async fn create_node(
    State(s): State<HttpState>,
    Json(req): Json<CreateNodeRequest>,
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
    Path(node_id): Path<String>,
    Json(req): Json<PatchNodeRequest>,
) -> Result<Json<WorkerNodeView>, AppHttpError> {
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
    Path(node_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.delete_node(&node_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_tasks(
    State(s): State<HttpState>,
    Query(query): Query<TaskListQuery>,
) -> Result<Json<Vec<WorkTask>>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_tasks(&query).await?))
}

async fn get_task(
    State(s): State<HttpState>,
    Path(task_id): Path<String>,
) -> Result<Json<WorkTask>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_task(&task_id).await?))
}

async fn create_task(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateTaskRequest>,
) -> Result<(StatusCode, Json<WorkTask>), AppHttpError> {
    let idem = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let lane = req
        .task_id
        .clone()
        .or_else(|| idem.clone())
        .unwrap_or_else(|| req.name.clone());
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_TASKS_CREATE,
            Destination::Component(ComponentRef::module("state-ledger")),
            TaskCreateMsg {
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
    let task: WorkTask = decode_reply(reply)?;
    Ok((StatusCode::CREATED, Json(task)))
}

async fn delete_task(
    State(s): State<HttpState>,
    Path(task_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_TASKS_DELETE,
            Destination::Component(ComponentRef::module("state-ledger")),
            TaskDeleteMsg {
                task_id: task_id.clone(),
            },
            MessageOptions {
                lane_key: Some(task_id),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let _: Value = decode_reply(reply)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_task_states(
    State(s): State<HttpState>,
    Path(task_id): Path<String>,
) -> Result<Json<Vec<AuthoritativeTaskState>>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_task_states(&task_id).await?))
}

async fn post_task_action(
    State(s): State<HttpState>,
    Path(task_id): Path<String>,
    Json(req): Json<TaskActionRequest>,
) -> Result<Json<WorkTask>, AppHttpError> {
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_TASKS_ACTION,
            Destination::Component(ComponentRef::module("state-ledger")),
            TaskActionMsg {
                task_id: task_id.clone(),
                req,
            },
            MessageOptions {
                lane_key: Some(task_id),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(15))
        .await
        .map_err(map_hub_err)?;
    let task: WorkTask = decode_reply(reply)?;
    Ok(Json(task))
}

async fn post_migrate_task(
    State(s): State<HttpState>,
    Path(task_id): Path<String>,
    Json(req): Json<MigrateTaskRequest>,
) -> Result<(StatusCode, Json<MigrationOrder>), AppHttpError> {
    let handle = s
        .external
        .request::<_, Value>(
            MIGRATION_EXECUTE,
            Destination::Component(ComponentRef::module("migration-orchestrator")),
            MigrationExecuteMsg {
                task_id: task_id.clone(),
                req,
            },
            MessageOptions {
                lane_key: Some(task_id),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let order: MigrationOrder = decode_reply(reply)?;
    Ok((StatusCode::ACCEPTED, Json(order)))
}

async fn list_migrations(
    State(s): State<HttpState>,
) -> Result<Json<Vec<MigrationOrder>>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_migrations(200).await?))
}

async fn get_migration(
    State(s): State<HttpState>,
    Path(order_id): Path<String>,
) -> Result<Json<MigrationOrder>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_migration(&order_id).await?))
}

async fn post_heartbeat(
    State(s): State<HttpState>,
    Path(node_id): Path<String>,
    Json(req): Json<NodeHeartbeatRequest>,
) -> Result<Json<NodeHeartbeatResponse>, AppHttpError> {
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
    Path(task_id): Path<String>,
    Json(req): Json<CommitTaskStateRequest>,
) -> Result<(StatusCode, Json<AuthoritativeTaskState>), AppHttpError> {
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_TASKS_STATE_COMMIT,
            Destination::Component(ComponentRef::module("state-ledger")),
            TaskStateCommitMsg {
                task_id: task_id.clone(),
                req,
            },
            MessageOptions {
                lane_key: Some(task_id),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let state: AuthoritativeTaskState = decode_reply(reply)?;
    Ok((StatusCode::CREATED, Json(state)))
}

async fn post_report_task_status(
    State(s): State<HttpState>,
    Path(task_id): Path<String>,
    Json(req): Json<ReportTaskStatusRequest>,
) -> Result<Json<WorkTask>, AppHttpError> {
    let handle = s
        .external
        .request::<_, Value>(
            CONTROL_TASKS_REPORT,
            Destination::Component(ComponentRef::module("state-ledger")),
            TaskReportMsg {
                task_id: task_id.clone(),
                req,
            },
            MessageOptions {
                lane_key: Some(task_id),
                ..Default::default()
            },
        )
        .map_err(map_hub_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_hub_err)?;
    let task: WorkTask = decode_reply(reply)?;
    Ok(Json(task))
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
