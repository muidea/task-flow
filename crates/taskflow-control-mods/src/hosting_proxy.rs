use crate::{
    agent_transport::AgentTransport, agent_tunnel::AgentTunnelHub, messages::reply_result,
};
use axum::{
    body::Body,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use modorch::{prelude::*, *};
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};
use taskflow_proto::{
    HostedWorkspaceSnapshot, InteractionPromptKind, PendingInteraction, StreamTicketResponse,
    TaskFlowError, TaskFlowResult, UpdateRole, WorkspaceInputAck, WorkspaceInputCommand,
    WorkspaceInputPayload, WorkspaceStatus,
};
use taskflow_storage::TaskFlowRepo;
use tokio::sync::RwLock;
use uuid::Uuid;

pub const HOSTING_PROXY_ISSUE_TICKET: &str = "control/hosting/ticket/issue/v1";
pub const HOSTING_PROXY_CONSUME_TICKET: &str = "control/hosting/ticket/consume/v1";
pub const HOSTING_PROXY_RUNTIME: &str = "control/hosting/runtime/v1";
pub const HOSTING_PROXY_INPUT: &str = "control/hosting/input/v1";
pub const HOSTING_PROXY_STREAM: &str = "control/hosting/stream/v1";

#[derive(Debug, Clone)]
pub struct IssueTicketMsg {
    pub workspace_id: String,
}

#[derive(Debug, Clone)]
pub struct ConsumeTicketMsg {
    pub workspace_id: String,
    pub ticket: String,
}

#[derive(Debug, Clone)]
pub struct ProxyRuntimeMsg {
    pub workspace_id: String,
    pub tail_lines: usize,
}

#[derive(Debug, Clone)]
pub struct ProxyInputMsg {
    pub workspace_id: String,
    pub cmd: WorkspaceInputCommand,
    pub skip_eval_gate_wait: bool,
    pub allow_review_supplement: bool,
    pub expected_review_cycle_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ProxyStreamMsg {
    pub workspace_id: String,
    pub since_seq: u64,
    pub last_event_id: Option<String>,
}

pub struct ProxyStreamResponseSlot {
    pub result: StdMutex<Option<TaskFlowResult<Response>>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HostingProxyConfig {
    #[serde(default = "default_ticket_ttl_secs")]
    pub ticket_ttl_secs: u64,
    #[serde(default)]
    pub cluster_token: String,
}

fn default_ticket_ttl_secs() -> u64 {
    30
}

impl Default for HostingProxyConfig {
    fn default() -> Self {
        Self {
            ticket_ttl_secs: default_ticket_ttl_secs(),
            cluster_token: String::new(),
        }
    }
}

pub fn hosting_proxy_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("hosting-proxy"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
        ComponentRef::initiator("agent-tunnel"),
        ComponentRef::module("node-registry"),
        ComponentRef::module("state-ledger"),
    ];
    desc.execution = ExecutionPolicy::Concurrent {
        max_in_flight: std::num::NonZeroUsize::new(128).expect("non-zero"),
    };
    desc.failure = FailurePolicy::Restart {
        max_attempts: 3,
        backoff: Duration::from_secs(1),
    };
    desc
}

pub struct HostingProxyFactory;

impl ModuleFactory for HostingProxyFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        hosting_proxy_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let _: HostingProxyConfig = serde_json::from_value(config.clone()).map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid hosting-proxy config: {e}"))
        })?;
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let cfg = if config.is_null() {
            HostingProxyConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid hosting-proxy config: {e}"))
            })?
        };
        Ok(Box::new(HostingProxyModule {
            config: cfg,
            service: None,
            repo_handle: None,
        }))
    }
}

pub struct HostingProxyModule {
    config: HostingProxyConfig,
    service: Option<Arc<HostingProxyService>>,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
}

#[async_trait]
impl Lifecycle for HostingProxyModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        let tunnel = ctx
            .services
            .get::<AgentTunnelHub>(&ComponentRef::initiator("agent-tunnel"), "agent-tunnel")?;
        let svc = HostingProxyService::new(self.config.clone(), tunnel)
            .map_err(FrameworkError::InvalidConfig)?;
        self.repo_handle = Some(repo);
        self.service = Some(Arc::new(svc));
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.repo_handle.take();
        self.service.take();
        Ok(())
    }
}

impl Module for HostingProxyModule {
    fn descriptor(&self) -> ComponentDescriptor {
        hosting_proxy_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let repo_handle = self.repo_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo handle missing".into())
        })?;
        let service = self.service.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("hosting-proxy service missing".into())
        })?;
        let target = ComponentRef::module("hosting-proxy");
        Ok(Some(HandlerRegistration::Concurrent {
            max_in_flight: std::num::NonZeroUsize::new(128).expect("non-zero"),
            handler: Arc::new(HostingProxyHandler {
                repo_handle,
                service,
            }),
            subscriptions: vec![
                SubscriptionSpec::new(500, target.clone(), HOSTING_PROXY_ISSUE_TICKET),
                SubscriptionSpec::new(501, target.clone(), HOSTING_PROXY_CONSUME_TICKET),
                SubscriptionSpec::new(502, target.clone(), HOSTING_PROXY_RUNTIME),
                SubscriptionSpec::new(503, target.clone(), HOSTING_PROXY_INPUT),
                SubscriptionSpec::new(504, target, HOSTING_PROXY_STREAM),
            ],
        }))
    }
}

struct HostingProxyHandler {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    service: Arc<HostingProxyService>,
}

#[async_trait]
impl ConcurrentHandler for HostingProxyHandler {
    async fn handle(
        &self,
        _ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let lease = self.repo_handle.acquire()?;
        match message.topic.as_str() {
            HOSTING_PROXY_ISSUE_TICKET => {
                let msg = message.payload::<IssueTicketMsg>()?;
                let (ticket, expires_in_secs) =
                    self.service.issue_stream_ticket(&msg.workspace_id).await;
                reply_result(Ok(StreamTicketResponse {
                    ticket,
                    expires_in_secs,
                }))
            }
            HOSTING_PROXY_CONSUME_TICKET => {
                let msg = message.payload::<ConsumeTicketMsg>()?;
                let ok = self
                    .service
                    .consume_stream_ticket(&msg.workspace_id, &msg.ticket)
                    .await;
                reply_result(Ok(ok))
            }
            HOSTING_PROXY_RUNTIME => {
                let msg = message.payload::<ProxyRuntimeMsg>()?;
                let res = self
                    .service
                    .get_runtime(&lease, &msg.workspace_id, msg.tail_lines)
                    .await;
                reply_result(res)
            }
            HOSTING_PROXY_INPUT => {
                let msg = message.payload::<ProxyInputMsg>()?;
                let res = self
                    .service
                    .submit_input_with_options(
                        &lease,
                        &msg.workspace_id,
                        msg.cmd.clone(),
                        msg.skip_eval_gate_wait,
                        msg.allow_review_supplement,
                        msg.expected_review_cycle_id.as_deref(),
                    )
                    .await;
                reply_result(res)
            }
            HOSTING_PROXY_STREAM => {
                let msg = message.payload::<ProxyStreamMsg>()?;
                let res = self
                    .service
                    .proxy_stream(
                        &lease,
                        &msg.workspace_id,
                        msg.since_seq,
                        msg.last_event_id.as_deref(),
                    )
                    .await;
                Ok(Arc::new(ProxyStreamResponseSlot {
                    result: StdMutex::new(Some(res)),
                }))
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}

#[derive(Debug, Clone)]
struct StreamTicketEntry {
    workspace_id: String,
    expires_at: DateTime<Utc>,
}

pub struct HostingProxyService {
    config: HostingProxyConfig,
    transport: AgentTransport,
    tickets: RwLock<HashMap<String, StreamTicketEntry>>,
}

impl HostingProxyService {
    pub fn new(
        config: HostingProxyConfig,
        tunnel_hub: ServiceHandle<AgentTunnelHub>,
    ) -> Result<Self, String> {
        let cluster_token = config.cluster_token.clone();
        Ok(Self {
            config,
            transport: AgentTransport::new(tunnel_hub, cluster_token),
            tickets: RwLock::new(HashMap::new()),
        })
    }

    pub async fn issue_stream_ticket(&self, workspace_id: &str) -> (String, u64) {
        const MAX_SSE_TICKETS: usize = 1024;
        let ttl = self.config.ticket_ttl_secs.max(5);
        let ticket = format!("sse_{}", Uuid::new_v4().simple());
        let expires_at = Utc::now() + ChronoDuration::seconds(ttl as i64);
        let mut guard = self.tickets.write().await;
        let now = Utc::now();
        guard.retain(|_, v| v.expires_at > now);
        while guard.len() >= MAX_SSE_TICKETS {
            let oldest_key = guard
                .iter()
                .min_by_key(|(_, v)| v.expires_at)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest_key {
                guard.remove(&k);
            } else {
                break;
            }
        }
        guard.insert(
            ticket.clone(),
            StreamTicketEntry {
                workspace_id: workspace_id.to_string(),
                expires_at,
            },
        );
        (ticket, ttl)
    }

    pub async fn consume_stream_ticket(&self, workspace_id: &str, ticket: &str) -> bool {
        let mut guard = self.tickets.write().await;
        let now = Utc::now();
        guard.retain(|_, v| v.expires_at > now);
        let matched_key = guard
            .keys()
            .find(|k| crate::constant_time_eq(k.as_bytes(), ticket.as_bytes()))
            .cloned();
        match matched_key.and_then(|k| guard.remove(&k)) {
            Some(entry) => entry.workspace_id == workspace_id && entry.expires_at > now,
            None => false,
        }
    }

    pub async fn get_runtime(
        &self,
        repo: &TaskFlowRepo,
        workspace_id: &str,
        tail_lines: usize,
    ) -> TaskFlowResult<HostedWorkspaceSnapshot> {
        let ws = repo.get_workspace(workspace_id).await?;
        let items = repo.list_workspace_items(workspace_id).await?;
        let db_summary: std::collections::BTreeMap<_, _> = items
            .iter()
            .map(|i| (i.item_id.clone(), (i.status, i.progress_pct)))
            .collect();

        if let Some(ref node_id) = ws.assigned_node_id {
            if ws.status != WorkspaceStatus::Unbound {
                if let Ok(node) = repo.get_node(node_id).await {
                    if !taskflow_proto::is_sim_endpoint(&node.node.endpoint) {
                        let tail_s = tail_lines.to_string();
                        if let Ok(resp) = self
                            .transport
                            .get(
                                node_id,
                                &format!("/agent/v1/workspaces/{workspace_id}/runtime"),
                                &[("tail_lines", &tail_s)],
                                None,
                            )
                            .await
                            && resp.status().is_success()
                            && let Ok(mut snap) = resp.json::<HostedWorkspaceSnapshot>().await
                            && snap.epoch == ws.current_epoch
                        {
                            for (k, v) in db_summary {
                                snap.items_runtime_summary.entry(k).or_insert(v);
                            }
                            return Ok(snap);
                        }
                    }
                }
            }
        }

        Ok(HostedWorkspaceSnapshot {
            workspace_id: ws.workspace_id,
            node_id: ws.assigned_node_id.unwrap_or_else(|| "pool".into()),
            epoch: ws.current_epoch,
            workspace_status: ws.status,
            local_context_revision: ws.context_revision,
            active_task_id: ws.active_task_id,
            active_item_id: ws.active_item_id,
            active_stage_name: None,
            live_progress_pct: 0,
            driver_mode: None,
            child_pid: None,
            oldest_buffered_seq: 1,
            latest_output_seq: 0,
            recent_output_tail: Vec::new(),
            pending_interaction: ws.pending_interaction,
            items_runtime_summary: db_summary,
            sessions: Vec::new(),
            shared_facts_pending: None,
            last_activity_at: ws.updated_at,
        })
    }

    pub async fn proxy_stream(
        &self,
        repo: &TaskFlowRepo,
        workspace_id: &str,
        since_seq: u64,
        last_event_id: Option<&str>,
    ) -> TaskFlowResult<Response> {
        let ws = repo.get_workspace(workspace_id).await?;
        let Some(ref node_id) = ws.assigned_node_id else {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is currently unbound"
            )));
        };
        let node = repo.get_node(node_id).await?;
        if taskflow_proto::is_sim_endpoint(&node.node.endpoint) {
            return Err(TaskFlowError::InvalidRequest(
                "simulated node does not support live SSE stream".into(),
            ));
        }

        let path = format!("/agent/v1/workspaces/{workspace_id}/stream");
        let since_s = since_seq.to_string();
        let mut extra_headers: Vec<(&str, &str)> = Vec::new();
        if let Some(id) = last_event_id {
            extra_headers.push(("Last-Event-ID", id));
        }

        let upstream = self
            .transport
            .get_stream(node_id, &path, &[("since_seq", &since_s)], &extra_headers)
            .await
            .map_err(|e| {
                TaskFlowError::GitSyncFailed(format!(
                    "upstream stream connect to node {node_id} failed: {e}"
                ))
            })?;
        let status = upstream.status();
        if !status.is_success() {
            let text = upstream.text().await.unwrap_or_default();
            if status == StatusCode::NOT_FOUND {
                return Err(TaskFlowError::NotFound(text));
            }
            if status == StatusCode::CONFLICT {
                return Err(TaskFlowError::Conflict(text));
            }
            return Err(TaskFlowError::GitSyncFailed(format!(
                "upstream stream returned {status}: {text}"
            )));
        }

        const MAX_UPSTREAM_SSE_BUF_BYTES: usize = 512 * 1024;
        const MAX_PENDING_REVIEW_SSE_FRAMES: usize = 32;
        let mut upstream_stream = upstream.into_bytes_stream();
        let mut review_rx = repo.subscribe_review_cycle_changes();
        let mut transition_rx = repo.subscribe_workspace_transition_changes();
        let ws_id_owned = workspace_id.to_string();
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(64);
        tokio::spawn(async move {
            use futures_util::StreamExt;
            let mut upstream_buf: Vec<u8> = Vec::new();
            let mut in_partial_frame = false;
            let mut review_rx_closed = false;
            let mut transition_rx_closed = false;
            let mut pending_injected: std::collections::VecDeque<axum::body::Bytes> =
                std::collections::VecDeque::new();
            loop {
                tokio::select! {
                    _ = tx.closed() => break,
                    maybe_chunk = upstream_stream.next() => {
                        match maybe_chunk {
                            Some(Ok(chunk)) => {
                                if !chunk.is_empty() {
                                    upstream_buf.extend_from_slice(&chunk);
                                }
                                if let Some(end) = find_last_sse_frame_end(&upstream_buf) {
                                    let to_send = upstream_buf.drain(..end).collect::<Vec<u8>>();
                                    in_partial_frame = false;
                                    if tx.send(Ok(axum::body::Bytes::from(to_send))).await.is_err() {
                                        break;
                                    }
                                    if upstream_buf.is_empty() {
                                        while let Some(inj) = pending_injected.pop_front() {
                                            if tx.send(Ok(inj)).await.is_err() {
                                                return;
                                            }
                                        }
                                    } else {
                                        in_partial_frame = true;
                                    }
                                } else if upstream_buf.len() > MAX_UPSTREAM_SSE_BUF_BYTES {
                                    let to_send = std::mem::take(&mut upstream_buf);
                                    in_partial_frame = true;
                                    if tx.send(Ok(axum::body::Bytes::from(to_send))).await.is_err() {
                                        break;
                                    }
                                } else if !upstream_buf.is_empty() {
                                    in_partial_frame = true;
                                }
                            }
                            Some(Err(err)) => {
                                let _ = tx.send(Err(err)).await;
                                break;
                            }
                            None => {
                                if !upstream_buf.is_empty() {
                                    let rest = std::mem::take(&mut upstream_buf);
                                    if tx.send(Ok(axum::body::Bytes::from(rest))).await.is_err() {
                                        break;
                                    }
                                }
                                break;
                            }
                        }
                    }
                    rev = review_rx.recv(), if !review_rx_closed => {
                        match rev {
                            Ok(notice) => {
                                if notice.workspace_id == ws_id_owned
                                    && let Some(frame) = format_review_cycle_sse_frame(notice)
                                {
                                    if upstream_buf.is_empty() && !in_partial_frame {
                                        if tx.send(Ok(frame)).await.is_err() {
                                            break;
                                        }
                                    } else {
                                        if pending_injected.len() >= MAX_PENDING_REVIEW_SSE_FRAMES {
                                            pending_injected.pop_front();
                                        }
                                        pending_injected.push_back(frame);
                                    }
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                review_rx_closed = true;
                            }
                        }
                    }
                    tr = transition_rx.recv(), if !transition_rx_closed => {
                        match tr {
                            Ok(notice) => {
                                if notice.workspace_id == ws_id_owned
                                    && let Some(frame) = format_workspace_transition_sse_frame(notice)
                                {
                                    if upstream_buf.is_empty() && !in_partial_frame {
                                        if tx.send(Ok(frame)).await.is_err() {
                                            break;
                                        }
                                    } else {
                                        if pending_injected.len() >= MAX_PENDING_REVIEW_SSE_FRAMES {
                                            pending_injected.pop_front();
                                        }
                                        pending_injected.push_back(frame);
                                    }
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                transition_rx_closed = true;
                            }
                        }
                    }
                }
            }
        });
        let body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("text/event-stream; charset=utf-8"),
        );
        headers.insert(
            header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("no-cache"),
        );
        headers.insert(
            header::CONNECTION,
            axum::http::HeaderValue::from_static("keep-alive"),
        );
        Ok((StatusCode::OK, headers, body).into_response())
    }

    pub async fn submit_input(
        &self,
        repo: &TaskFlowRepo,
        workspace_id: &str,
        cmd: WorkspaceInputCommand,
    ) -> TaskFlowResult<WorkspaceInputAck> {
        self.submit_input_with_options(repo, workspace_id, cmd, false, false, None)
            .await
    }

    pub async fn submit_input_with_options(
        &self,
        repo: &TaskFlowRepo,
        workspace_id: &str,
        cmd: WorkspaceInputCommand,
        skip_eval_gate_wait: bool,
        allow_review_supplement: bool,
        expected_review_cycle_id: Option<&str>,
    ) -> TaskFlowResult<WorkspaceInputAck> {
        let ws = repo.get_workspace(workspace_id).await?;
        if cmd.expected_epoch != ws.current_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} is at epoch {}, expected {}",
                ws.current_epoch, cmd.expected_epoch
            )));
        }
        let Some(ref node_id) = ws.assigned_node_id else {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is unbound"
            )));
        };
        if repo
            .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
            .await?
            .is_some()
        {
            return Err(TaskFlowError::NodeBusy(format!(
                "node {node_id} is upgrading; please retry shortly"
            )));
        }
        if !matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput | WorkspaceStatus::Idle
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is currently {} and has no live hosted session",
                ws.status.as_str()
            )));
        }

        let is_authorized_review_supplement = validate_authorized_review_supplement(
            repo,
            &ws,
            &cmd,
            allow_review_supplement,
            expected_review_cycle_id,
        )
        .await?;

        let target_review_sk = match &cmd.payload {
            WorkspaceInputPayload::SendTurn { session_key, .. }
            | WorkspaceInputPayload::AppendTurn { session_key, .. }
            | WorkspaceInputPayload::CloseSession { session_key, .. } => {
                Some(taskflow_proto::sanitize_session_key(session_key))
            }
            _ => None,
        };
        if !is_authorized_review_supplement
            && target_review_sk
                .as_deref()
                .is_some_and(taskflow_proto::is_review_subsession_key)
        {
            return Err(TaskFlowError::InvalidRequest(
                "independent read-only review subsession cannot be mutated via /input; use /review-cycles/:cycle_id/skip"
                    .into(),
            ));
        }

        let blocked_by_review_barrier = !is_authorized_review_supplement
            && matches!(
                cmd.payload,
                WorkspaceInputPayload::SendTurn { .. }
                    | WorkspaceInputPayload::AppendTurn { .. }
                    | WorkspaceInputPayload::RawStdin { .. }
                    | WorkspaceInputPayload::ApproveProposal { .. }
                    | WorkspaceInputPayload::CloseSession { .. }
            );
        if blocked_by_review_barrier {
            if !skip_eval_gate_wait {
                let _ = repo
                    .wait_workspace_post_turn_closure_clear(
                        workspace_id,
                        std::time::Duration::from_millis(3000),
                    )
                    .await;
                if repo.is_review_eval_in_flight(workspace_id) {
                    return Err(TaskFlowError::Conflict(format!(
                        "workspace {workspace_id} has active review cycle barrier"
                    )));
                }
                if repo.is_pre_checkpoint_settlement_in_flight(workspace_id)
                    || repo.is_post_commit_closure_in_flight(workspace_id)
                {
                    return Err(TaskFlowError::Conflict(format!(
                        "workspace {workspace_id} is finalizing active task closure before accepting input"
                    )));
                }
            }
            if repo
                .get_blocking_review_cycle(workspace_id)
                .await?
                .is_some()
            {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace {workspace_id} has active review cycle barrier"
                )));
            }
        }

        let mut created_item_ids = Vec::new();
        let mut restored_interaction: Option<PendingInteraction> = None;
        if let WorkspaceInputPayload::ApproveProposal {
            ref interaction_id,
            ref approved_proposal_keys,
        } = cmd.payload
        {
            if let Some(ref pi) = ws.pending_interaction
                && pi.interaction_id == *interaction_id
                && let InteractionPromptKind::ApproveProposedItems { ref proposed_items } =
                    pi.prompt_kind
            {
                let (created, deduplicated) = repo
                    .accept_proposed_items_idempotent(
                        workspace_id,
                        &pi.task_id,
                        Some(&cmd.idempotency_key),
                        proposed_items,
                        approved_proposal_keys,
                    )
                    .await?;
                created_item_ids = created.into_iter().map(|i| i.item_id).collect();
                if deduplicated {
                    return Ok(WorkspaceInputAck {
                        accepted: true,
                        deduplicated: true,
                        epoch: ws.current_epoch,
                        created_item_ids,
                    });
                }
                restored_interaction = Some(pi.clone());
            } else {
                if let Some(cached_ids) = repo
                    .lookup_proposed_items_idempotency(workspace_id, &cmd.idempotency_key)
                    .await?
                {
                    return Ok(WorkspaceInputAck {
                        accepted: true,
                        deduplicated: true,
                        epoch: ws.current_epoch,
                        created_item_ids: cached_ids,
                    });
                }
                return Err(TaskFlowError::Conflict(format!(
                    "workspace {workspace_id} has no matching pending proposal interaction {interaction_id}"
                )));
            }
        }

        let node = match repo.get_node(node_id).await {
            Ok(n) => n,
            Err(err) => {
                if let Some(ref pi) = restored_interaction {
                    let _ = repo
                        .compensate_proposed_items(
                            workspace_id,
                            Some(&cmd.idempotency_key),
                            &created_item_ids,
                            pi,
                        )
                        .await;
                }
                return Err(err);
            }
        };
        if taskflow_proto::is_sim_endpoint(&node.node.endpoint) {
            if matches!(cmd.payload, WorkspaceInputPayload::AppendTurn { .. }) {
                return Err(TaskFlowError::Conflict(
                    "ACP agent does not support mid-turn append on simulated node".into(),
                ));
            }
            return Ok(WorkspaceInputAck {
                accepted: true,
                deduplicated: false,
                epoch: ws.current_epoch,
                created_item_ids,
            });
        }

        let path = format!("/agent/v1/workspaces/{workspace_id}/input");
        let req_timeout = if matches!(cmd.payload, WorkspaceInputPayload::AppendTurn { .. }) {
            Some(Duration::from_secs(18))
        } else {
            None
        };
        let resp = match self
            .transport
            .post_json(node_id, &path, &cmd, req_timeout)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                if let Some(ref pi) = restored_interaction {
                    let _ = repo
                        .compensate_proposed_items(
                            workspace_id,
                            Some(&cmd.idempotency_key),
                            &created_item_ids,
                            pi,
                        )
                        .await;
                }
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "agent input RPC {path} on node {node_id} failed: {e}"
                )));
            }
        };
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            if let Some(ref pi) = restored_interaction {
                let _ = repo
                    .compensate_proposed_items(
                        workspace_id,
                        Some(&cmd.idempotency_key),
                        &created_item_ids,
                        pi,
                    )
                    .await;
            }
            if status == StatusCode::CONFLICT {
                return Err(classify_agent_input_conflict(&text));
            }
            if status == StatusCode::NOT_FOUND {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace {workspace_id} is not currently hosted on node {node_id} (status: {})",
                    ws.status.as_str()
                )));
            }
            if status == StatusCode::UNPROCESSABLE_ENTITY {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "agent input returned 422: {text}"
                )));
            }
            return Err(crate::messages::decode_agent_http_error(
                status,
                &text,
                format!("agent input returned {status}: {text}"),
            ));
        }
        let mut ack: WorkspaceInputAck = resp
            .json()
            .await
            .map_err(|e| TaskFlowError::Internal(format!("decode agent input ack: {e}")))?;
        ack.created_item_ids = created_item_ids;
        Ok(ack)
    }
}

pub(crate) fn find_last_sse_frame_end(buf: &[u8]) -> Option<usize> {
    let lf = if buf.len() >= 2 {
        (0..=buf.len() - 2)
            .rev()
            .find(|&i| &buf[i..i + 2] == b"\n\n")
            .map(|i| i + 2)
    } else {
        None
    };
    let crlf = if buf.len() >= 4 {
        (0..=buf.len() - 4)
            .rev()
            .find(|&i| &buf[i..i + 4] == b"\r\n\r\n")
            .map(|i| i + 4)
    } else {
        None
    };
    match (lf, crlf) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
    }
}

pub(crate) fn format_review_cycle_sse_frame(
    notice: taskflow_storage::ReviewCycleChangeNotice,
) -> Option<axum::body::Bytes> {
    let ev = taskflow_proto::ConsoleStreamEvent::StateChanged {
        workspace_id: notice.workspace_id,
        epoch: notice.epoch,
        workspace_status: notice.workspace_status,
        active_task_id: notice.active_task_id,
        active_item_id: notice.active_item_id,
        item_status: notice.item_status,
        progress_pct: notice.progress_pct,
        active_review_cycle: Some(Box::new(notice.cycle)),
        pending_transition: notice.pending_transition,
        transition_updated: false,
        context_revision: None,
        head_commit_sha: None,
        state_committed: false,
        subsessions_updated: false,
        timestamp: notice.timestamp,
    };
    let json_data = serde_json::to_string(&ev).ok()?;
    Some(axum::body::Bytes::from(format!(
        "event: state_changed\ndata: {json_data}\n\n"
    )))
}

pub(crate) fn format_workspace_transition_sse_frame(
    notice: taskflow_storage::WorkspaceTransitionNotice,
) -> Option<axum::body::Bytes> {
    let ev = taskflow_proto::ConsoleStreamEvent::StateChanged {
        workspace_id: notice.workspace_id,
        epoch: notice.epoch,
        workspace_status: notice.workspace_status,
        active_task_id: None,
        active_item_id: None,
        item_status: None,
        progress_pct: 0,
        active_review_cycle: None,
        pending_transition: notice.pending_transition,
        transition_updated: notice.transition_updated,
        context_revision: None,
        head_commit_sha: None,
        state_committed: false,
        subsessions_updated: notice.subsessions_updated,
        timestamp: notice.timestamp,
    };
    let json_data = serde_json::to_string(&ev).ok()?;
    Some(axum::body::Bytes::from(format!(
        "event: state_changed\ndata: {json_data}\n\n"
    )))
}

pub(crate) fn classify_agent_input_conflict(text: &str) -> TaskFlowError {
    if let Ok(api_err) = serde_json::from_str::<taskflow_proto::ApiErrorBody>(text) {
        let code = api_err.code.trim();
        if code == "ERR_CONFLICT" {
            let clean_msg = api_err
                .message
                .strip_prefix("conflict: ")
                .unwrap_or(&api_err.message)
                .to_string();
            return TaskFlowError::Conflict(clean_msg);
        }
        if code == "ERR_EPOCH_FENCED" {
            let clean_msg = api_err
                .message
                .strip_prefix("epoch fenced: ")
                .unwrap_or(&api_err.message)
                .to_string();
            return TaskFlowError::EpochFenced(clean_msg);
        }
    }
    TaskFlowError::EpochFenced(text.to_string())
}

async fn validate_authorized_review_supplement(
    repo: &TaskFlowRepo,
    ws: &taskflow_proto::Workspace,
    cmd: &WorkspaceInputCommand,
    allow_review_supplement: bool,
    expected_review_cycle_id: Option<&str>,
) -> TaskFlowResult<bool> {
    if !allow_review_supplement
        && matches!(
            cmd.payload,
            WorkspaceInputPayload::AppendTurn {
                allow_review_context: true,
                ..
            } | WorkspaceInputPayload::AppendTurn {
                review_cycle_id: Some(_),
                ..
            }
        )
    {
        return Err(TaskFlowError::InvalidRequest(
            "use /review-cycles/:cycle_id/notes to append supplemental review context".into(),
        ));
    }

    if !allow_review_supplement {
        return Ok(false);
    }

    let exp_cid = expected_review_cycle_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            TaskFlowError::InvalidRequest(
                "authorized review supplement requires expected_review_cycle_id".into(),
            )
        })?;
    let (session_key, item_id) = match &cmd.payload {
        WorkspaceInputPayload::AppendTurn {
            session_key,
            item_id,
            allow_review_context: true,
            review_cycle_id,
            ..
        } if review_cycle_id.as_deref() == Some(exp_cid) => {
            (session_key.as_str(), item_id.as_deref())
        }
        _ => {
            return Err(TaskFlowError::InvalidRequest(
                "authorized review supplement payload must match expected_review_cycle_id".into(),
            ));
        }
    };
    let cycle = repo.get_review_cycle(&ws.workspace_id, exp_cid).await?;
    let Some((live_sk, live_item_id, _)) =
        crate::review_orchestrator::resolve_live_review_supplement_target(ws, &cycle)
    else {
        return Err(TaskFlowError::Conflict(format!(
            "review cycle '{exp_cid}' is no longer in live review/remediation stage ({})",
            cycle.status.as_str()
        )));
    };
    if taskflow_proto::sanitize_session_key(session_key) != live_sk
        || item_id != Some(live_item_id.as_str())
    {
        return Err(TaskFlowError::Conflict(format!(
            "review supplement target does not match live cycle '{exp_cid}' target ({live_sk}/{live_item_id})"
        )));
    }
    if ws.active_item_id.as_deref() != Some(live_item_id.as_str()) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace active item '{}' does not match live review cycle '{exp_cid}' item '{live_item_id}'",
            ws.active_item_id.as_deref().unwrap_or("<none>")
        )));
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_agent_input_conflict_preserves_conflict_vs_epoch_fenced() {
        let conflict_body = serde_json::json!({
            "code": "ERR_CONFLICT",
            "message": "conflict: active item ITM-92768CA0 does not match expected item ITM-F8C2B00A"
        })
        .to_string();
        assert!(matches!(
            classify_agent_input_conflict(&conflict_body),
            TaskFlowError::Conflict(ref m)
                if m == "active item ITM-92768CA0 does not match expected item ITM-F8C2B00A"
        ));

        let fenced_body = serde_json::json!({
            "code": "ERR_EPOCH_FENCED",
            "message": "epoch fenced: workspace WS-1 epoch mismatch"
        })
        .to_string();
        assert!(matches!(
            classify_agent_input_conflict(&fenced_body),
            TaskFlowError::EpochFenced(ref m) if m == "workspace WS-1 epoch mismatch"
        ));

        assert!(matches!(
            classify_agent_input_conflict("raw conflict body"),
            TaskFlowError::EpochFenced(ref m) if m == "raw conflict body"
        ));
    }

    #[test]
    fn sse_frame_boundary_and_review_cycle_formatting() {
        assert_eq!(
            find_last_sse_frame_end(b"event: output\ndata: {\"a\":1}"),
            None
        );
        assert_eq!(
            find_last_sse_frame_end(b"event: output\ndata: 1\n\nevent: partial"),
            Some(23)
        );
        let crlf_sample = b"event: output\r\ndata: 1\r\n\r\n";
        assert_eq!(
            find_last_sse_frame_end(crlf_sample),
            Some(crlf_sample.len())
        );

        let cycle = taskflow_proto::WorkspaceReviewCycle {
            cycle_id: "RCY-SSE-1".into(),
            workspace_id: "WS-SSE-1".into(),
            source_kind: taskflow_proto::WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-1".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: taskflow_proto::WorkspaceReviewCycleStatus::Passed,
            trigger_tier: taskflow_proto::ReviewTriggerTier::Tier2,
            trigger_reasons: vec!["sensitive".into()],
            review_base_commits: std::collections::BTreeMap::new(),
            review_target_commits: std::collections::BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: None,
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 1,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 3,
            last_verdict: Some(taskflow_proto::ReviewVerdict::Lgtm),
            last_p0_count: 0,
            last_p1_count: 0,
            last_p2_count: 0,
            initial_p0_count: 0,
            initial_p1_count: 0,
            initial_p2_count: 0,
            round_metrics: Vec::new(),
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: true,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-17T00:00:00Z".into(),
            updated_at: "2026-12-17T00:00:00Z".into(),
            finished_at: Some("2026-12-17T00:01:00Z".into()),
        };
        let frame = format_review_cycle_sse_frame(taskflow_storage::ReviewCycleChangeNotice {
            workspace_id: "WS-SSE-1".into(),
            epoch: 2,
            workspace_status: taskflow_proto::WorkspaceStatus::Idle,
            active_task_id: None,
            active_item_id: Some("ITM-1".into()),
            item_status: Some(taskflow_proto::TaskItemStatus::SessionIdle),
            progress_pct: 100,
            cycle,
            pending_transition: None,
            timestamp: "2026-12-17T00:01:00Z".into(),
        })
        .expect("formatted SSE frame");
        let text = String::from_utf8(frame.to_vec()).unwrap();
        assert!(text.starts_with("event: state_changed\ndata: "));
        assert!(text.ends_with("\n\n"));
        assert!(!text.contains("\nid:"));
        assert!(text.contains("\"active_review_cycle\""));
        assert!(text.contains("\"RCY-SSE-1\""));
    }

    #[tokio::test]
    async fn submit_input_with_options_rejects_stale_or_mismatched_review_supplement_before_forwarding()
     {
        use taskflow_proto::{
            CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceRequest,
            ExecutionDriverMode, GitRepoSource, InteractionTimeoutPolicy, ReviewTriggerTier,
            ReviewVerdict, TaskPriority, WorkspaceRetentionPolicy, WorkspaceReviewCycle,
            WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind,
        };

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("ws-hp-rev".into()),
                    name: "HP Rev Test".into(),
                    owner_group: "default".into(),
                    common_goal: "Verify hosting_proxy pre-forward checks".into(),
                    retention_policy: WorkspaceRetentionPolicy::default(),
                    git_source: GitRepoSource::default(),
                    default_input_timeout: InteractionTimeoutPolicy::default(),
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 1024,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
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
        let task = repo
            .create_work_task(
                &ws.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "T".into(),
                    goal_description: "g".into(),
                    priority: TaskPriority::P2,
                    task_params: serde_json::json!({}),
                },
            )
            .await
            .unwrap();
        let rev_item = repo
            .create_task_item(
                &ws.workspace_id,
                &task.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "Rev".into(),
                    exec_type: "ACP_REVIEW".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: None,
                    exec_command: "review".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: std::collections::BTreeMap::new(),
                    resumable: false,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let other_item = repo
            .create_task_item(
                &ws.workspace_id,
                &task.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(2),
                    depends_on: vec![],
                    name: "Main".into(),
                    exec_type: "ACP_TURN".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: None,
                    exec_command: "main".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: std::collections::BTreeMap::new(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let mut ws = ws;
        ws.status = WorkspaceStatus::Active;
        ws.active_item_id = Some(other_item.item_id.clone());

        repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
            cycle_id: "RCY-HP-1".into(),
            workspace_id: ws.workspace_id.clone(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: task.task_id.clone(),
            source_item_id: other_item.item_id.clone(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Reviewing,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec!["sensitive".into()],
            review_base_commits: std::collections::BTreeMap::new(),
            review_target_commits: std::collections::BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: Some(rev_item.item_id.clone()),
            current_review_session_key: Some("review-hp-r1".into()),
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 1,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 3,
            last_verdict: None,
            last_p0_count: 0,
            last_p1_count: 0,
            last_p2_count: 0,
            initial_p0_count: 0,
            initial_p1_count: 0,
            initial_p2_count: 0,
            round_metrics: Vec::new(),
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: ws.current_epoch,
            context_revision: 1,
            created_at: "2026-12-19T05:00:00Z".into(),
            updated_at: "2026-12-19T05:00:00Z".into(),
            finished_at: None,
        })
        .await
        .unwrap();

        let mk_cmd =
            |sk: &str, iid: Option<String>, allow: bool, cid: Option<&str>| WorkspaceInputCommand {
                expected_epoch: ws.current_epoch,
                idempotency_key: format!("hp-{sk}-{allow}-{cid:?}"),
                payload: WorkspaceInputPayload::AppendTurn {
                    session_key: sk.into(),
                    item_id: iid,
                    prompt: "late note".into(),
                    attachments: vec![],
                    turn_id: Some("RVN-1".into()),
                    allow_review_context: allow,
                    review_cycle_id: cid.map(str::to_string),
                },
            };

        // 1. Unauthorized spoof rejected with InvalidRequest.
        let err_unauth = validate_authorized_review_supplement(
            &repo,
            &ws,
            &mk_cmd(
                "review-hp-r1",
                Some(rev_item.item_id.clone()),
                false,
                Some("RCY-HP-1"),
            ),
            false,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(err_unauth, TaskFlowError::InvalidRequest(_)));

        // 2. Authorized flag without expected_review_cycle_id rejected.
        let err_missing_cid = validate_authorized_review_supplement(
            &repo,
            &ws,
            &mk_cmd(
                "review-hp-r1",
                Some(rev_item.item_id.clone()),
                true,
                Some("RCY-HP-1"),
            ),
            true,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(err_missing_cid, TaskFlowError::InvalidRequest(_)));

        // 3. Target mismatch against live cycle rejected with Conflict.
        let err_mismatch = validate_authorized_review_supplement(
            &repo,
            &ws,
            &mk_cmd(
                "main",
                Some(other_item.item_id.clone()),
                true,
                Some("RCY-HP-1"),
            ),
            true,
            Some("RCY-HP-1"),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err_mismatch, TaskFlowError::Conflict(ref m) if m.contains("does not match live cycle")),
            "got {err_mismatch:?}"
        );

        // 4. Workspace active_item_id moved away from review item -> rejected with Conflict before forwarding.
        let err_active_moved = validate_authorized_review_supplement(
            &repo,
            &ws,
            &mk_cmd(
                "review-hp-r1",
                Some(rev_item.item_id.clone()),
                true,
                Some("RCY-HP-1"),
            ),
            true,
            Some("RCY-HP-1"),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err_active_moved, TaskFlowError::Conflict(ref m) if m.contains("workspace active item")),
            "got {err_active_moved:?}"
        );

        // 5. Matching active_item_id while REVIEWING passes pre-forward validation.
        ws.active_item_id = Some(rev_item.item_id.clone());
        let ok = validate_authorized_review_supplement(
            &repo,
            &ws,
            &mk_cmd(
                "review-hp-r1",
                Some(rev_item.item_id.clone()),
                true,
                Some("RCY-HP-1"),
            ),
            true,
            Some("RCY-HP-1"),
        )
        .await
        .unwrap();
        assert!(ok);

        // 6. Once cycle is terminal (PASSED), rejected with Conflict before forwarding.
        repo.complete_review_cycle_passed_and_advance_commits_with_summary(
            &ws.workspace_id,
            "RCY-HP-1",
            ReviewVerdict::Lgtm,
            0,
            0,
            0,
            vec![],
            Some("done"),
            &std::collections::BTreeMap::new(),
        )
        .await
        .unwrap();
        let err_terminal = validate_authorized_review_supplement(
            &repo,
            &ws,
            &mk_cmd(
                "review-hp-r1",
                Some(rev_item.item_id.clone()),
                true,
                Some("RCY-HP-1"),
            ),
            true,
            Some("RCY-HP-1"),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err_terminal, TaskFlowError::Conflict(ref m) if m.contains("no longer in live review/remediation stage")),
            "got {err_terminal:?}"
        );
    }
}
