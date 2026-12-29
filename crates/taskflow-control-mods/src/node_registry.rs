use crate::{
    agent_transport::AgentTransport,
    agent_tunnel::AgentTunnelHub,
    builtin_git::BuiltinGitService,
    messages::{
        MigrationGcMsg, NodeHealthChangedEvent, NodeHeartbeatMsg, NodePatchMsg, NodeRegisterMsg,
        extract_payload, reply_result,
    },
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use taskflow_proto::{
    GitRepoSource, NodeAdminStatus, NodeHealthStatus, QuiesceWorkspaceRequest,
    QuiesceWorkspaceResponse, WorkspaceStatus,
    topics::{
        CONTROL_NODES_HEARTBEAT, CONTROL_NODES_PATCH, CONTROL_NODES_REGISTER, MIGRATION_GC,
        NODE_HEALTH_CHANGED,
    },
};
use taskflow_storage::TaskFlowRepo;

#[derive(Debug, Clone, Deserialize)]
pub struct NodeRegistryConfig {
    #[serde(default = "default_sweep_secs")]
    pub health_sweep_interval_secs: u64,
    #[serde(default = "default_suspect_secs")]
    pub suspect_after_secs: i64,
    #[serde(default = "default_unreachable_secs")]
    pub unreachable_after_secs: i64,
    #[serde(default)]
    pub cluster_token: String,
    #[serde(default)]
    pub control_advertise_url: Option<String>,
}

fn default_sweep_secs() -> u64 {
    5
}
fn default_suspect_secs() -> i64 {
    15
}
fn default_unreachable_secs() -> i64 {
    45
}

impl Default for NodeRegistryConfig {
    fn default() -> Self {
        Self {
            health_sweep_interval_secs: default_sweep_secs(),
            suspect_after_secs: default_suspect_secs(),
            unreachable_after_secs: default_unreachable_secs(),
            cluster_token: String::new(),
            control_advertise_url: None,
        }
    }
}

pub fn node_registry_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("node-registry"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
        ComponentRef::initiator("agent-tunnel"),
    ];
    desc.optional = vec![ComponentRef::initiator("builtin-git")];
    desc.execution = ExecutionPolicy::Partitioned {
        shards: NonZeroUsize::new(16).expect("non-zero"),
    };
    desc.failure = FailurePolicy::Restart {
        max_attempts: 3,
        backoff: Duration::from_secs(1),
    };
    desc
}

pub struct NodeRegistryFactory;

impl ModuleFactory for NodeRegistryFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        node_registry_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let cfg: NodeRegistryConfig = serde_json::from_value(config.clone()).map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid node-registry config: {e}"))
        })?;
        if cfg.health_sweep_interval_secs == 0 || cfg.suspect_after_secs <= 0 {
            return Err(FrameworkError::InvalidConfig(
                "invalid health sweep intervals".into(),
            ));
        }
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let cfg = if config.is_null() {
            NodeRegistryConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid node-registry config: {e}"))
            })?
        };
        Ok(Box::new(NodeRegistryModule {
            config: cfg,
            repo_handle: None,
            git_handle: None,
            tunnel_handle: None,
            tasks: None,
            sweep_timer: None,
        }))
    }
}

pub struct NodeRegistryModule {
    config: NodeRegistryConfig,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
    git_handle: Option<ServiceHandle<BuiltinGitService>>,
    tunnel_handle: Option<ServiceHandle<AgentTunnelHub>>,
    tasks: Option<TaskScheduler>,
    sweep_timer: Option<TimerHandle>,
}

#[async_trait]
impl Lifecycle for NodeRegistryModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        self.repo_handle = Some(repo);
        self.git_handle = ctx
            .services
            .get::<BuiltinGitService>(&ComponentRef::initiator("builtin-git"), "builtin-git")
            .ok();
        let tunnel = ctx
            .services
            .get::<AgentTunnelHub>(&ComponentRef::initiator("agent-tunnel"), "agent-tunnel")?;
        self.tunnel_handle = Some(tunnel);
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }

    async fn start(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let repo_handle = self.repo_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo handle missing".into())
        })?;
        let hub = ctx.event_hub.clone();
        let suspect = self.config.suspect_after_secs;
        let unreachable = self.config.unreachable_after_secs;
        let period = Duration::from_secs(self.config.health_sweep_interval_secs);

        let timer = ctx.tasks.interval(
            IntervalSpec {
                period,
                policy: TickPolicy::SkipIfRunning,
            },
            Arc::new(move |_| {
                let repo_handle = repo_handle.clone();
                let hub = hub.clone();
                Box::pin(async move {
                    let Ok(lease) = repo_handle.acquire() else {
                        return Ok(());
                    };
                    match lease.sweep_node_health(suspect, unreachable).await {
                        Ok(transitions) => {
                            for tr in transitions {
                                tracing::warn!(
                                    node_id = %tr.node_id,
                                    old = ?tr.old_health,
                                    new = ?tr.new_health,
                                    "node health transitioned"
                                );
                                let _ = hub.publish(
                                    NODE_HEALTH_CHANGED,
                                    Destination::Broadcast,
                                    NodeHealthChangedEvent {
                                        node_id: tr.node_id,
                                        old_health: tr.old_health,
                                        new_health: tr.new_health,
                                    },
                                    MessageOptions::default(),
                                    PublishPolicy::DropNewest,
                                );
                            }
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "node health sweep failed");
                        }
                    }
                    Ok(())
                })
            }),
        )?;
        self.sweep_timer = Some(timer);
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(timer) = self.sweep_timer.take() {
            timer.cancel();
            timer.wait().await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.repo_handle.take();
        self.git_handle.take();
        self.tunnel_handle.take();
        self.tasks.take();
        Ok(())
    }
}

#[async_trait]
impl Module for NodeRegistryModule {
    fn descriptor(&self) -> ComponentDescriptor {
        node_registry_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let repo_handle = self.repo_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo handle missing".into())
        })?;
        let tasks = self
            .tasks
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable("scheduler missing".into()))?;
        let tunnel_handle = self.tunnel_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("agent-tunnel handle missing".into())
        })?;
        let transport = AgentTransport::new(tunnel_handle, self.config.cluster_token.clone());
        let cfg = self.config.clone();
        let git_handle = self.git_handle.clone();
        let metadata_sync_tracker = Arc::new(std::sync::Mutex::new(MetadataSyncTracker::default()));
        let target = ComponentRef::module("node-registry");
        Ok(Some(HandlerRegistration::Partitioned {
            shards: NonZeroUsize::new(16).expect("non-zero"),
            factory: Box::new(move |_shard| {
                Ok(Box::new(NodeRegistryHandler {
                    repo_handle: repo_handle.clone(),
                    git_handle: git_handle.clone(),
                    tasks: tasks.clone(),
                    transport: transport.clone(),
                    config: cfg.clone(),
                    metadata_sync_tracker: metadata_sync_tracker.clone(),
                }) as Box<dyn SerialHandler>)
            }),
            subscriptions: vec![
                SubscriptionSpec::new(100, target.clone(), CONTROL_NODES_REGISTER),
                SubscriptionSpec::new(101, target.clone(), CONTROL_NODES_PATCH),
                SubscriptionSpec::new(102, target, CONTROL_NODES_HEARTBEAT),
            ],
        }))
    }
}

#[derive(Default)]
struct MetadataSyncTracker {
    inflight: std::collections::HashSet<String>,
    backoff: std::collections::HashMap<String, (std::time::Instant, u32)>,
}

struct MetadataSyncInflightGuard {
    tracker: Arc<std::sync::Mutex<MetadataSyncTracker>>,
    ws_id: String,
    succeeded: Option<bool>,
}

impl MetadataSyncInflightGuard {
    fn new(tracker: Arc<std::sync::Mutex<MetadataSyncTracker>>, ws_id: String) -> Self {
        Self {
            tracker,
            ws_id,
            succeeded: None,
        }
    }
}

impl Drop for MetadataSyncInflightGuard {
    fn drop(&mut self) {
        let mut g = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        g.inflight.remove(&self.ws_id);
        if self.succeeded == Some(true) {
            g.backoff.remove(&self.ws_id);
        } else {
            let failures = g
                .backoff
                .get(&self.ws_id)
                .map(|(_, f)| f.saturating_add(1))
                .unwrap_or(1);
            let cooldown_secs = std::cmp::min(30u64, 2u64 << failures.min(4));
            let retry_at =
                std::time::Instant::now() + std::time::Duration::from_secs(cooldown_secs);
            g.backoff.insert(self.ws_id.clone(), (retry_at, failures));
        }
    }
}

struct NodeRegistryHandler {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    git_handle: Option<ServiceHandle<BuiltinGitService>>,
    tasks: TaskScheduler,
    transport: AgentTransport,
    config: NodeRegistryConfig,
    metadata_sync_tracker: Arc<std::sync::Mutex<MetadataSyncTracker>>,
}

#[async_trait]
impl SerialHandler for NodeRegistryHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let lease = self.repo_handle.acquire()?;
        match message.topic.as_str() {
            CONTROL_NODES_REGISTER => {
                let msg = extract_payload::<NodeRegisterMsg>(&message)?;
                let ver = msg
                    .0
                    .host_info
                    .as_ref()
                    .map(|h| h.agent_version.clone())
                    .unwrap_or_default();
                let res = lease.upsert_node(msg.0.clone()).await;
                if res.is_ok() && !ver.is_empty() {
                    if let Some(ref nid) = msg.0.node_id {
                        let _ = lease.reconcile_restarted_agent_job(nid, &ver).await;
                    }
                }
                reply_result(res)
            }
            CONTROL_NODES_PATCH => {
                let msg = extract_payload::<NodePatchMsg>(&message)?;
                let res = lease
                    .patch_node_returning_active_workspaces(&msg.node_id, msg.req.clone())
                    .await;
                match res {
                    Ok((view, active_workspaces)) => {
                        if view.node.admin_status == NodeAdminStatus::Offline
                            && !active_workspaces.is_empty()
                        {
                            let reachable = !taskflow_proto::is_sim_endpoint(&view.node.endpoint)
                                && view.node.health_status != NodeHealthStatus::Unreachable
                                && self.transport.is_tunnel_connected(&view.node.node_id).await;
                            let repo_handle = self.repo_handle.clone();
                            let git_handle = self.git_handle.clone();
                            let transport = self.transport.clone();
                            let cfg = self.config.clone();
                            let offline_node_id = view.node.node_id.clone();
                            let mut pause_quiesce_guards: std::collections::HashMap<
                                String,
                                taskflow_storage::ControlPauseQuiescingGuard,
                            > = active_workspaces
                                .iter()
                                .map(|ws| {
                                    (
                                        ws.workspace_id.clone(),
                                        lease.enter_workspace_pause_quiescing(
                                            &view.node.node_id,
                                            &ws.workspace_id,
                                        ),
                                    )
                                })
                                .collect();
                            let _ = self.tasks.spawn(move |_cancel| async move {
                                let Ok(lease) = repo_handle.acquire() else {
                                    return Ok(());
                                };
                                let eff_ctrl_base = transport
                                    .resolve_control_base_for_node(
                                        cfg.control_advertise_url.as_deref(),
                                        &offline_node_id,
                                    )
                                    .await;
                                for ws in active_workspaces {
                                    if reachable {
                                        let (repo_url, tok) = match &ws.git_source {
                                            GitRepoSource::BuiltinManaged { .. } => {
                                                if let Some(ref gh) = git_handle {
                                                    if let Ok(gl) = gh.acquire() {
                                                        let url = gl.resolve_git_repo_url(
                                                            &ws.workspace_id,
                                                            eff_ctrl_base.as_deref(),
                                                        );
                                                        let tok = gl
                                                            .issue_scoped_token(
                                                                &ws.workspace_id,
                                                                &offline_node_id,
                                                                ws.current_epoch,
                                                                Some(300),
                                                            )
                                                            .await;
                                                        (url, Some(tok))
                                                    } else {
                                                        (String::new(), None)
                                                    }
                                                } else {
                                                    (String::new(), None)
                                                }
                                            }
                                            GitRepoSource::External { repo_url, .. } => {
                                                let ext_tok =
                                                    crate::resource_sync::resolve_external_git_token(
                                                        &lease,
                                                        &ws.git_source,
                                                        None,
                                                    )
                                                    .await;
                                                (repo_url.clone(), ext_tok)
                                            }
                                        };
                                        let resolved_pds =
                                            crate::resource_sync::resolve_workspace_pds_for_agent(
                                                &lease,
                                                ws.process_data_store.as_ref(),
                                            )
                                            .await;
                                        let q_req = QuiesceWorkspaceRequest {
                                            workspace_id: ws.workspace_id.clone(),
                                            work_dir: Some(ws.work_dir.clone()),
                                            epoch: ws.current_epoch,
                                            instance_token: ws
                                                .instance_token
                                                .clone()
                                                .unwrap_or_default(),
                                            retention_policy: ws.retention_policy.clone(),
                                            git_repo_url: repo_url,
                                            scoped_git_token: tok,
                                            timeout_sec: 15,
                                            reason: Some("node set to OFFLINE".into()),
                                            process_data_store: resolved_pds,
                                        };
                                        let path = format!(
                                            "/agent/v1/workspaces/{}/quiesce",
                                            ws.workspace_id
                                        );
                                        match transport
                                            .post_json(&offline_node_id, &path, &q_req, None)
                                            .await
                                        {
                                            Ok(resp) if resp.status().is_success() => {
                                                if let Ok(q_resp) =
                                                    resp.json::<QuiesceWorkspaceResponse>().await
                                                {
                                                    if !q_resp.sealed_data_repos.is_empty() {
                                                        let states: Vec<
                                                            taskflow_proto::DataRepoRuntimeState,
                                                        > = q_resp
                                                            .sealed_data_repos
                                                            .iter()
                                                            .map(|sr| {
                                                                let prev_disk = ws
                                                                    .data_repos_state
                                                                    .iter()
                                                                    .find(|s| {
                                                                        s.repo_id
                                                                            .eq_ignore_ascii_case(
                                                                                &sr.repo_id,
                                                                            )
                                                                    })
                                                                    .map(|s| s.disk_used_mb)
                                                                    .unwrap_or(0);
                                                                taskflow_proto::DataRepoRuntimeState {
                                                                    repo_id: sr.repo_id.clone(),
                                                                    mount_path: sr.mount_path.clone(),
                                                                    branch: sr.branch.clone(),
                                                                    head_sha: sr.commit_sha.clone(),
                                                                    dirty_count: 0,
                                                                    disk_used_mb: prev_disk,
                                                                    archive_warning: None,
                                                                }
                                                            })
                                                            .collect();
                                                        let _ = lease
                                                            .update_workspace_data_repos_state(
                                                                &ws.workspace_id,
                                                                None,
                                                                q_resp.data_repo_branch.as_deref(),
                                                                q_resp
                                                                    .final_data_commit_sha
                                                                    .as_deref(),
                                                                0,
                                                                ws.data_disk_used_mb,
                                                                Some(&states),
                                                            )
                                                            .await;
                                                    } else if q_resp.data_repo_branch.is_some()
                                                        || q_resp.final_data_commit_sha.is_some()
                                                    {
                                                        let _ = lease
                                                            .update_workspace_data_repo_state(
                                                                &ws.workspace_id,
                                                                None,
                                                                q_resp.data_repo_branch.as_deref(),
                                                                q_resp
                                                                    .final_data_commit_sha
                                                                    .as_deref(),
                                                                0,
                                                                ws.data_disk_used_mb,
                                                            )
                                                            .await;
                                                    }
                                                }
                                            }
                                            Ok(resp) => {
                                                let st = resp.status();
                                                let txt = resp.text().await.unwrap_or_default();
                                                tracing::warn!(
                                                    workspace_id = %ws.workspace_id,
                                                    status = %st,
                                                    error = %txt,
                                                    "graceful quiesce on node OFFLINE returned non-2xx"
                                                );
                                            }
                                            Err(err) => {
                                                tracing::warn!(
                                                    workspace_id = %ws.workspace_id,
                                                    error = %err,
                                                    "graceful quiesce on node OFFLINE failed"
                                                );
                                            }
                                        }
                                    }
                                    let _ = lease
                                        .set_workspace_status(
                                            &ws.workspace_id,
                                            WorkspaceStatus::Paused,
                                            Some("hosted node set to OFFLINE"),
                                        )
                                        .await;
                                    if let Some(ref gh) = git_handle
                                        && let Ok(gl) = gh.acquire()
                                        && let Ok(fresh_ws) =
                                            lease.get_workspace(&ws.workspace_id).await
                                    {
                                        if let Err(err) = crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
                                            &lease,
                                            &gl,
                                            &fresh_ws,
                                            None,
                                            crate::state_ledger::ReconcileTrigger::ReattachOrOffline,
                                        )
                                        .await
                                        {
                                            tracing::warn!(
                                                workspace_id = %ws.workspace_id,
                                                error = %err,
                                                "orphan BuiltinGit head reconcile failed after node OFFLINE quiesce"
                                            );
                                        }
                                    }
                                    pause_quiesce_guards.remove(&ws.workspace_id);
                                }
                                Ok(())
                            });
                        }
                        reply_result(Ok(view))
                    }
                    Err(e) => reply_result::<serde_json::Value>(Err(e)),
                }
            }
            CONTROL_NODES_HEARTBEAT => {
                let msg = extract_payload::<NodeHeartbeatMsg>(&message)?;
                let reported_ver = msg
                    .req
                    .host_info
                    .as_ref()
                    .map(|h| h.agent_version.clone())
                    .unwrap_or_default();
                let res = lease.record_heartbeat(&msg.node_id, msg.req.clone()).await;
                if res.is_ok() && !reported_ver.is_empty() {
                    let _ = lease
                        .reconcile_restarted_agent_job(&msg.node_id, &reported_ver)
                        .await;
                }
                match res {
                    Ok(outcome) => {
                        for gc in outcome.gc_targets {
                            let _ = ctx.event_hub.command(
                                MIGRATION_GC,
                                Destination::Component(ComponentRef::module(
                                    "migration-orchestrator",
                                )),
                                MigrationGcMsg(gc),
                                MessageOptions::default(),
                            );
                        }
                        if !outcome.resource_drift_workspace_ids.is_empty() {
                            let drift_ids = outcome.resource_drift_workspace_ids.clone();
                            let repo_handle = self.repo_handle.clone();
                            let transport = self.transport.clone();
                            let _ = self.tasks.spawn(move |_cancel| async move {
                                if let Ok(lease) = repo_handle.acquire() {
                                    let _ =
                                        crate::resource_sync::propagate_workspace_resource_updates(
                                            &lease, &transport, &drift_ids,
                                        )
                                        .await;
                                }
                                Ok(())
                            });
                        }
                        if !outcome.shared_context_drift_workspace_ids.is_empty() {
                            let drift_ids = outcome.shared_context_drift_workspace_ids.clone();
                            let repo_handle = self.repo_handle.clone();
                            let git_handle = self.git_handle.clone();
                            let transport = self.transport.clone();
                            let _ = self.tasks.spawn(move |_cancel| {
                                Box::pin(async move {
                                    if let Ok(lease) = repo_handle.acquire() {
                                        let _ = Box::pin(crate::shared_context_sync::propagate_workspace_shared_context_updates(
                                            &lease,
                                            git_handle.as_ref(),
                                            &transport,
                                            &drift_ids,
                                        ))
                                        .await;
                                    }
                                    Ok(())
                                })
                            });
                        }
                        if !outcome.metadata_drift_workspace_ids.is_empty() {
                            let candidates: std::collections::BTreeSet<String> = outcome
                                .metadata_drift_workspace_ids
                                .iter()
                                .cloned()
                                .collect();
                            let now_inst = std::time::Instant::now();
                            let mut to_sync = Vec::new();
                            {
                                let mut g = self
                                    .metadata_sync_tracker
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner());
                                for ws_id in candidates {
                                    if g.inflight.contains(&ws_id) {
                                        continue;
                                    }
                                    if g.backoff
                                        .get(&ws_id)
                                        .is_some_and(|(retry_at, _)| now_inst < *retry_at)
                                    {
                                        continue;
                                    }
                                    if g.inflight.insert(ws_id.clone()) {
                                        to_sync.push(ws_id);
                                    }
                                }
                            }
                            for ws_id in to_sync {
                                let guard = MetadataSyncInflightGuard::new(
                                    self.metadata_sync_tracker.clone(),
                                    ws_id.clone(),
                                );
                                let repo_handle = self.repo_handle.clone();
                                let transport = self.transport.clone();
                                let _ = self.tasks.spawn(move |_cancel| async move {
                                    let mut guard = guard;
                                    if let Ok(lease) = repo_handle.acquire() {
                                        let ok = crate::control_http::push_workspace_metadata_sync(
                                            &lease, &transport, &ws_id,
                                        )
                                        .await;
                                        guard.succeeded = Some(ok);
                                    }
                                    Ok(())
                                });
                            }
                        }
                        reply_result(Ok(outcome.response))
                    }
                    Err(e) => reply_result::<serde_json::Value>(Err(e)),
                }
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}
