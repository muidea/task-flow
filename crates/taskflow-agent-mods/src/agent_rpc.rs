use crate::messages::{
    AgentTaskActionMsg, TaskActivateMsg, TaskQuiesceMsg, TasksSnapshotMsg, WorkspaceGcMsg,
    WorkspacePrefetchMsg, decode_reply,
};
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::Value;
use std::{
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
    ActivateTaskRequest, ActivateTaskResponse, AgentTaskActionRequest, AgentTaskActionResponse,
    AgentUpgradeRequest, AgentUpgradeResponse, ApiErrorBody, GcWorkspaceRequest,
    GcWorkspaceResponse, HostingMode, PrefetchRequest, PrefetchResponse, QuiesceTaskRequest,
    QuiesceTaskResponse, RunningTaskReport, TaskFlowError, UpdateRole,
    topics::{
        AGENT_TASK_ACTION, AGENT_TASK_ACTIVATE, AGENT_TASK_QUIESCE, AGENT_TASKS_SNAPSHOT,
        AGENT_WORKSPACE_GC, AGENT_WORKSPACE_PREFETCH,
    },
};
use taskflow_updater::{RestartTrigger, download_and_verify, stage_and_swap_binary};
use tokio::net::TcpSocket;

#[derive(Debug, Clone, Deserialize)]
pub struct AgentRpcConfig {
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
    #[serde(default = "default_update_state_dir")]
    pub update_state_dir: String,
    #[serde(default)]
    pub update_http_proxy: String,
}

fn default_listen_addr() -> String {
    "0.0.0.0:8081".to_string()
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
        }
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
            socket: None,
            server_task: None,
        }))
    }
}

pub struct AgentRpcModule {
    config: AgentRpcConfig,
    bound_addr: Arc<Mutex<Option<SocketAddr>>>,
    hosting_mode: HostingMode,
    service_name: Option<String>,
    restart_trigger: Arc<RestartTrigger>,
    socket: Option<TcpSocket>,
    server_task: Option<TaskHandle>,
}

fn io_err(e: std::io::Error) -> FrameworkError {
    FrameworkError::InvalidConfig(e.to_string())
}

#[async_trait]
impl Lifecycle for AgentRpcModule {
    async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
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
        let local_health_url = if local_addr.ip().is_unspecified() {
            format!("http://127.0.0.1:{}/healthz", local_addr.port())
        } else {
            format!("http://{local_addr}/healthz")
        };
        let external = ctx.event_hub.external();

        let router = Router::new()
            .route("/healthz", get(healthz))
            .route("/agent/v1/workspaces/prefetch", post(post_prefetch))
            .route("/agent/v1/workspaces/gc", post(post_gc))
            .route("/agent/v1/tasks/quiesce", post(post_quiesce))
            .route("/agent/v1/tasks/activate", post(post_activate))
            .route("/agent/v1/tasks/action", post(post_action))
            .route("/agent/v1/upgrade", post(post_upgrade))
            .with_state(AgentRpcState {
                external,
                hosting_mode: self.hosting_mode,
                service_name: self.service_name.clone(),
                restart_trigger: self.restart_trigger.clone(),
                update_state_dir: PathBuf::from(&self.config.update_state_dir),
                update_http_proxy: (!self.config.update_http_proxy.trim().is_empty())
                    .then(|| self.config.update_http_proxy.trim().to_string()),
                local_health_url,
                upgrade_in_progress: Arc::new(AtomicBool::new(false)),
            });

        tracing::info!(addr = %local_addr, "agent-rpc listening");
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
struct AgentRpcState {
    external: ExternalEventHub,
    hosting_mode: HostingMode,
    service_name: Option<String>,
    restart_trigger: Arc<RestartTrigger>,
    update_state_dir: PathBuf,
    update_http_proxy: Option<String>,
    local_health_url: String,
    upgrade_in_progress: Arc<AtomicBool>,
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

fn map_err(e: FrameworkError) -> TaskFlowError {
    TaskFlowError::Internal(format!("agent hub error: {e}"))
}

async fn healthz(State(s): State<AgentRpcState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "hosting_mode": s.hosting_mode.as_str(),
    }))
}

async fn post_prefetch(
    State(s): State<AgentRpcState>,
    Json(req): Json<PrefetchRequest>,
) -> Result<Json<PrefetchResponse>, RpcHttpError> {
    let lane = req.task_id.clone();
    let handle = s
        .external
        .request::<_, Value>(
            AGENT_WORKSPACE_PREFETCH,
            Destination::Component(ComponentRef::initiator("git-workspace")),
            WorkspacePrefetchMsg(req),
            MessageOptions {
                lane_key: Some(lane),
                ..Default::default()
            },
        )
        .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(45))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_gc(
    State(s): State<AgentRpcState>,
    Json(req): Json<GcWorkspaceRequest>,
) -> Result<Json<GcWorkspaceResponse>, RpcHttpError> {
    let lane = req.task_id.clone();
    let handle = s
        .external
        .request::<_, Value>(
            AGENT_WORKSPACE_GC,
            Destination::Component(ComponentRef::initiator("git-workspace")),
            WorkspaceGcMsg(req),
            MessageOptions {
                lane_key: Some(lane),
                ..Default::default()
            },
        )
        .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(10))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_quiesce(
    State(s): State<AgentRpcState>,
    Json(req): Json<QuiesceTaskRequest>,
) -> Result<Json<QuiesceTaskResponse>, RpcHttpError> {
    let lane = req.task_id.clone();
    let timeout = Duration::from_secs(req.timeout_sec.saturating_add(10));
    let handle = s
        .external
        .request::<_, Value>(
            AGENT_TASK_QUIESCE,
            Destination::Component(ComponentRef::module("session-supervisor")),
            TaskQuiesceMsg(req),
            MessageOptions {
                lane_key: Some(lane),
                ..Default::default()
            },
        )
        .map_err(map_err)?;
    let reply = handle.wait(timeout).await.map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_activate(
    State(s): State<AgentRpcState>,
    Json(req): Json<ActivateTaskRequest>,
) -> Result<Json<ActivateTaskResponse>, RpcHttpError> {
    let lane = req.task_id.clone();
    let handle = s
        .external
        .request::<_, Value>(
            AGENT_TASK_ACTIVATE,
            Destination::Component(ComponentRef::module("session-supervisor")),
            TaskActivateMsg(req),
            MessageOptions {
                lane_key: Some(lane),
                ..Default::default()
            },
        )
        .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_action(
    State(s): State<AgentRpcState>,
    Json(req): Json<AgentTaskActionRequest>,
) -> Result<Json<AgentTaskActionResponse>, RpcHttpError> {
    let lane = req.task_id.clone();
    let handle = s
        .external
        .request::<_, Value>(
            AGENT_TASK_ACTION,
            Destination::Component(ComponentRef::module("session-supervisor")),
            AgentTaskActionMsg(req),
            MessageOptions {
                lane_key: Some(lane),
                ..Default::default()
            },
        )
        .map_err(map_err)?;
    let reply = handle
        .wait(Duration::from_secs(30))
        .await
        .map_err(map_err)?;
    Ok(Json(decode_reply(reply)?))
}

async fn post_upgrade(
    State(s): State<AgentRpcState>,
    Json(req): Json<AgentUpgradeRequest>,
) -> Result<(StatusCode, Json<AgentUpgradeResponse>), RpcHttpError> {
    let guard = UpgradeFlightGuard::acquire(s.upgrade_in_progress.clone())?;

    let snapshot_handle = s
        .external
        .request::<_, Vec<RunningTaskReport>>(
            AGENT_TASKS_SNAPSHOT,
            Destination::Component(ComponentRef::module("session-supervisor")),
            TasksSnapshotMsg,
            MessageOptions {
                lane_key: Some("__snapshot__".into()),
                ..Default::default()
            },
        )
        .map_err(map_err)?;
    let running_tasks = snapshot_handle
        .wait(Duration::from_secs(3))
        .await
        .map_err(map_err)?;
    if !running_tasks.is_empty() {
        return Err(TaskFlowError::NodeBusy(format!(
            "agent still hosts {} running task(s)",
            running_tasks.len()
        ))
        .into());
    }

    let mut client_builder = reqwest::Client::builder().timeout(Duration::from_secs(180));
    if let Some(ref proxy_url) = s.update_http_proxy {
        if let Ok(proxy) = reqwest::Proxy::all(proxy_url) {
            client_builder = client_builder.proxy(proxy);
        }
    } else {
        client_builder = client_builder.no_proxy();
    }
    let http = client_builder
        .build()
        .map_err(|e| TaskFlowError::UpdateFailed(format!("build download client failed: {e}")))?;

    let staged_name = if cfg!(windows) {
        format!("taskflow-agent-{}.exe.staged", req.target_version)
    } else {
        format!("taskflow-agent-{}.staged", req.target_version)
    };
    let staged_path = s.update_state_dir.join("staging").join(staged_name);
    download_and_verify(
        &http,
        &req.package_url,
        &staged_path,
        &req.sha256,
        (req.expected_size_bytes > 0).then_some(req.expected_size_bytes),
    )
    .await
    .map_err(|e| TaskFlowError::UpdateFailed(format!("download/verify agent package: {e}")))?;

    let (_backup_path, plan) = stage_and_swap_binary(
        &staged_path,
        &s.update_state_dir.join("backup"),
        &s.update_state_dir,
        &req.job_id,
        UpdateRole::Agent,
        env!("CARGO_PKG_VERSION"),
        &req.target_version,
        s.hosting_mode,
        &s.local_health_url,
        s.service_name.as_deref(),
    )
    .map_err(|e| TaskFlowError::UpdateFailed(format!("stage/swap agent binary: {e}")))?;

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
        }),
    ))
}
