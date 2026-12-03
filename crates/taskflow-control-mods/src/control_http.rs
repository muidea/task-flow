use crate::messages::{
    MigrationExecuteMsg, NodeHeartbeatMsg, NodePatchMsg, NodeRegisterMsg, RuntimeHealthSlot,
    TaskActionMsg, TaskCreateMsg, TaskDeleteMsg, TaskReportMsg, TaskStateCommitMsg, decode_reply,
    map_hub_err,
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::Value;
use std::{
    net::SocketAddr,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};
use taskflow_proto::{
    ApiErrorBody, AuthoritativeTaskState, CommitTaskStateRequest, CreateNodeRequest,
    CreateTaskRequest, MigrateTaskRequest, MigrationOrder, NodeHeartbeatRequest,
    NodeHeartbeatResponse, PatchNodeRequest, ReportTaskStatusRequest, TaskActionRequest,
    TaskFlowError, TaskListQuery, WorkTask, WorkerNodeView,
    topics::{
        CONTROL_NODES_HEARTBEAT, CONTROL_NODES_PATCH, CONTROL_NODES_REGISTER, CONTROL_TASKS_ACTION,
        CONTROL_TASKS_CREATE, CONTROL_TASKS_DELETE, CONTROL_TASKS_REPORT,
        CONTROL_TASKS_STATE_COMMIT, MIGRATION_EXECUTE,
    },
};
use taskflow_storage::TaskFlowRepo;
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
}

impl ControlHttpFactory {
    pub fn new(runtime_health: RuntimeHealthSlot) -> Self {
        Self {
            bound_addr: Arc::new(Mutex::new(None)),
            runtime_health,
        }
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
        Ok(Box::new(ControlHttpModule {
            config: cfg,
            bound_addr: self.bound_addr.clone(),
            runtime_health: self.runtime_health.clone(),
            socket: None,
            repo_handle: None,
            server_task: None,
        }))
    }
}

pub struct ControlHttpModule {
    config: ControlHttpConfig,
    bound_addr: Arc<Mutex<Option<SocketAddr>>>,
    runtime_health: RuntimeHealthSlot,
    socket: Option<TcpSocket>,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
    server_task: Option<TaskHandle>,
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
        if let Some(task) = &self.server_task {
            let _ = task.wait_finished().await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.socket.take();
        self.server_task.take();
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

        let state = HttpState {
            repo_handle,
            external,
            runtime_health,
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
            addr = %listener.local_addr().map_err(io_err)?,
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
        Ok(())
    }
}

#[derive(Clone)]
struct HttpState {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    external: ExternalEventHub,
    runtime_health: RuntimeHealthSlot,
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
    Json(serde_json::json!({ "status": "ok" }))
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
