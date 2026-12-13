use crate::messages::reply_result;
use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, StatusCode, header},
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
        let svc = HostingProxyService::new(cfg).map_err(FrameworkError::InvalidConfig)?;
        Ok(Box::new(HostingProxyModule {
            service: Arc::new(svc),
            repo_handle: None,
        }))
    }
}

pub struct HostingProxyModule {
    service: Arc<HostingProxyService>,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
}

#[async_trait]
impl Lifecycle for HostingProxyModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        self.repo_handle = Some(repo);
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.repo_handle.take();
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
        let target = ComponentRef::module("hosting-proxy");
        Ok(Some(HandlerRegistration::Concurrent {
            max_in_flight: std::num::NonZeroUsize::new(128).expect("non-zero"),
            handler: Arc::new(HostingProxyHandler {
                repo_handle,
                service: self.service.clone(),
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
                    .submit_input(&lease, &msg.workspace_id, msg.cmd.clone())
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
    http: reqwest::Client,
    stream_http: reqwest::Client,
    tickets: RwLock<HashMap<String, StreamTicketEntry>>,
}

impl HostingProxyService {
    pub fn new(config: HostingProxyConfig) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| e.to_string())?;
        let stream_http = reqwest::Client::builder()
            .no_proxy()
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            config,
            http,
            stream_http,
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
                    let ep = node.node.endpoint.trim_end_matches('/');
                    if !ep.starts_with("sim://") {
                        let url = format!(
                            "{ep}/agent/v1/workspaces/{workspace_id}/runtime?tail_lines={tail_lines}"
                        );
                        let mut builder = self.http.get(&url);
                        if !self.config.cluster_token.trim().is_empty() {
                            builder = builder.header(
                                "X-TaskFlow-Cluster-Token",
                                self.config.cluster_token.trim(),
                            );
                        }
                        if let Ok(resp) = builder.send().await {
                            if resp.status().is_success() {
                                if let Ok(mut snap) = resp.json::<HostedWorkspaceSnapshot>().await {
                                    if snap.epoch == ws.current_epoch {
                                        for (k, v) in db_summary {
                                            snap.items_runtime_summary.entry(k).or_insert(v);
                                        }
                                        return Ok(snap);
                                    }
                                }
                            }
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
        let ep = node.node.endpoint.trim_end_matches('/');
        if ep.starts_with("sim://") {
            return Err(TaskFlowError::InvalidRequest(
                "simulated node does not support live SSE stream".into(),
            ));
        }

        let url = format!("{ep}/agent/v1/workspaces/{workspace_id}/stream?since_seq={since_seq}");
        let mut builder = self.stream_http.get(&url);
        if let Some(id) = last_event_id {
            builder = builder.header("Last-Event-ID", id);
        }
        if !self.config.cluster_token.trim().is_empty() {
            builder = builder.header("X-TaskFlow-Cluster-Token", self.config.cluster_token.trim());
        }

        let upstream = builder.send().await.map_err(|e| {
            TaskFlowError::GitSyncFailed(format!("upstream stream connect to {url} failed: {e}"))
        })?;
        let status = upstream.status();
        if !status.is_success() {
            let text = upstream.text().await.unwrap_or_default();
            if status == StatusCode::NOT_FOUND {
                return Err(TaskFlowError::NotFound(text));
            }
            return Err(TaskFlowError::GitSyncFailed(format!(
                "upstream stream returned {status}: {text}"
            )));
        }

        let body = Body::from_stream(upstream.bytes_stream());
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream; charset=utf-8"),
        );
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
        Ok((StatusCode::OK, headers, body).into_response())
    }

    pub async fn submit_input(
        &self,
        repo: &TaskFlowRepo,
        workspace_id: &str,
        cmd: WorkspaceInputCommand,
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
            .get_active_update_job(UpdateRole::Agent, node_id)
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

        let mut created_item_ids = Vec::new();
        let mut restored_interaction: Option<PendingInteraction> = None;
        if let WorkspaceInputPayload::ApproveProposal {
            ref interaction_id,
            ref approved_proposal_keys,
        } = cmd.payload
        {
            if let Some(ref pi) = ws.pending_interaction {
                if pi.interaction_id == *interaction_id {
                    if let InteractionPromptKind::ApproveProposedItems { ref proposed_items } =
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
                    }
                }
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
        let ep = node.node.endpoint.trim_end_matches('/');
        if ep.starts_with("sim://") {
            return Ok(WorkspaceInputAck {
                accepted: true,
                deduplicated: false,
                epoch: ws.current_epoch,
                created_item_ids,
            });
        }

        let url = format!("{ep}/agent/v1/workspaces/{workspace_id}/input");
        let mut builder = self.http.post(&url).json(&cmd);
        if !self.config.cluster_token.trim().is_empty() {
            builder = builder.header("X-TaskFlow-Cluster-Token", self.config.cluster_token.trim());
        }
        let resp = match builder.send().await {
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
                    "agent input RPC {url} failed: {e}"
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
            return Err(TaskFlowError::InvalidRequest(format!(
                "agent input returned {status}: {text}"
            )));
        }
        let mut ack: WorkspaceInputAck = resp
            .json()
            .await
            .map_err(|e| TaskFlowError::Internal(format!("decode agent input ack: {e}")))?;
        ack.created_item_ids = created_item_ids;
        Ok(ack)
    }
}

fn classify_agent_input_conflict(text: &str) -> TaskFlowError {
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
}
