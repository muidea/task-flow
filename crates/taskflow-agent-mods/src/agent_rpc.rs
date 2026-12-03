use crate::messages::{
    AgentTaskActionMsg, TaskActivateMsg, TaskQuiesceMsg, WorkspaceGcMsg, WorkspacePrefetchMsg,
    decode_reply,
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
    sync::{Arc, Mutex},
    time::Duration,
};
use taskflow_proto::{
    ActivateTaskRequest, ActivateTaskResponse, AgentTaskActionRequest, AgentTaskActionResponse,
    ApiErrorBody, GcWorkspaceRequest, GcWorkspaceResponse, PrefetchRequest, PrefetchResponse,
    QuiesceTaskRequest, QuiesceTaskResponse, TaskFlowError,
    topics::{
        AGENT_TASK_ACTION, AGENT_TASK_ACTIVATE, AGENT_TASK_QUIESCE, AGENT_WORKSPACE_GC,
        AGENT_WORKSPACE_PREFETCH,
    },
};
use tokio::net::TcpSocket;

#[derive(Debug, Clone, Deserialize)]
pub struct AgentRpcConfig {
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
}

fn default_listen_addr() -> String {
    "0.0.0.0:8081".to_string()
}

impl Default for AgentRpcConfig {
    fn default() -> Self {
        Self {
            listen_addr: default_listen_addr(),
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
}

impl Default for AgentRpcFactory {
    fn default() -> Self {
        Self {
            bound_addr: Arc::new(Mutex::new(None)),
        }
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
            socket: None,
            server_task: None,
        }))
    }
}

pub struct AgentRpcModule {
    config: AgentRpcConfig,
    bound_addr: Arc<Mutex<Option<SocketAddr>>>,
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
        let external = ctx.event_hub.external();

        let router = Router::new()
            .route("/healthz", get(healthz))
            .route("/agent/v1/workspaces/prefetch", post(post_prefetch))
            .route("/agent/v1/workspaces/gc", post(post_gc))
            .route("/agent/v1/tasks/quiesce", post(post_quiesce))
            .route("/agent/v1/tasks/activate", post(post_activate))
            .route("/agent/v1/tasks/action", post(post_action))
            .with_state(AgentRpcState { external });

        tracing::info!(addr = %listener.local_addr().map_err(io_err)?, "agent-rpc listening");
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

async fn healthz() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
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
