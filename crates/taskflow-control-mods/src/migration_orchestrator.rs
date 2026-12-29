use crate::{
    agent_transport::AgentTransport,
    agent_tunnel::AgentTunnelHub,
    builtin_git::BuiltinGitService,
    messages::{
        MigrationExecuteMsg, MigrationGcMsg, WorkspaceDispatchNextMsg, WorkspaceHandoverMsg,
        decode_reply, extract_payload, reply_result,
    },
    state_ledger::CONTROL_WORKSPACES_DISPATCH_NEXT,
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};
use taskflow_proto::{
    ActivateWorkspaceRequest, ActivateWorkspaceResponse, DataRepoRuntimeState, DataRepoSyncPolicy,
    GcWorkspaceRequest, GitRepoSource, MigrationActionType, MigrationMode, MigrationOrder,
    MigrationPhase, NodeHealthStatus, PrefetchWorkspaceRequest, PushDataRepoRequest,
    PushDataRepoResponse, QuiesceWorkspaceRequest, QuiesceWorkspaceResponse, SealedDataRepoRef,
    TaskFlowError, TaskFlowResult, Workspace, WorkspaceRuntimeSpec, WorkspaceStatus,
    topics::{CONTROL_WORKSPACES_HANDOVER, MIGRATION_EXECUTE, MIGRATION_GC},
};
use taskflow_storage::{CompletedMigrationGc, TaskFlowRepo};

#[derive(Debug, Clone, Deserialize)]
pub struct MigrationOrchestratorConfig {
    #[serde(default = "default_quiesce_timeout_secs")]
    pub quiesce_timeout_secs: u64,
    #[serde(default = "default_gc_retain_secs")]
    pub gc_retain_secs: u64,
    #[serde(default = "default_wait_for_heartbeat")]
    pub wait_for_heartbeat: bool,
    #[serde(default = "default_activation_timeout_secs")]
    pub activation_timeout_secs: u64,
    #[serde(default)]
    pub control_advertise_url: Option<String>,
    #[serde(default)]
    pub cluster_token: String,
    #[serde(default)]
    pub git_scoped_token: Option<String>,
}

fn default_quiesce_timeout_secs() -> u64 {
    30
}
fn default_gc_retain_secs() -> u64 {
    1800
}
fn default_wait_for_heartbeat() -> bool {
    true
}
fn default_activation_timeout_secs() -> u64 {
    60
}

impl Default for MigrationOrchestratorConfig {
    fn default() -> Self {
        Self {
            quiesce_timeout_secs: default_quiesce_timeout_secs(),
            gc_retain_secs: default_gc_retain_secs(),
            wait_for_heartbeat: default_wait_for_heartbeat(),
            activation_timeout_secs: default_activation_timeout_secs(),
            control_advertise_url: None,
            cluster_token: String::new(),
            git_scoped_token: None,
        }
    }
}

pub fn migration_orchestrator_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("migration-orchestrator"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
        ComponentRef::initiator("builtin-git"),
        ComponentRef::initiator("agent-tunnel"),
        ComponentRef::module("node-registry"),
        ComponentRef::module("state-ledger"),
    ];
    desc.execution = ExecutionPolicy::Dynamic {
        max_lanes: NonZeroUsize::new(512).expect("non-zero"),
        idle_timeout: Duration::from_secs(600),
    };
    desc.failure = FailurePolicy::StopDependents;
    desc
}

pub struct MigrationOrchestratorFactory;

impl ModuleFactory for MigrationOrchestratorFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        migration_orchestrator_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let _: MigrationOrchestratorConfig =
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid migration-orchestrator config: {e}"))
            })?;
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let cfg = if config.is_null() {
            MigrationOrchestratorConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid migration-orchestrator config: {e}"))
            })?
        };
        Ok(Box::new(MigrationOrchestratorModule {
            config: cfg,
            repo_handle: None,
            git_handle: None,
            tunnel_handle: None,
            tasks: None,
        }))
    }
}

pub struct MigrationOrchestratorModule {
    config: MigrationOrchestratorConfig,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
    git_handle: Option<ServiceHandle<BuiltinGitService>>,
    tunnel_handle: Option<ServiceHandle<AgentTunnelHub>>,
    tasks: Option<TaskScheduler>,
}

#[async_trait]
impl Lifecycle for MigrationOrchestratorModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        let git = ctx
            .services
            .get::<BuiltinGitService>(&ComponentRef::initiator("builtin-git"), "builtin-git")?;
        let tunnel = ctx
            .services
            .get::<AgentTunnelHub>(&ComponentRef::initiator("agent-tunnel"), "agent-tunnel")?;
        self.repo_handle = Some(repo);
        self.git_handle = Some(git);
        self.tunnel_handle = Some(tunnel);
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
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
impl Module for MigrationOrchestratorModule {
    fn descriptor(&self) -> ComponentDescriptor {
        migration_orchestrator_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let repo_handle = self.repo_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo handle missing".into())
        })?;
        let git_handle = self.git_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("builtin-git handle missing".into())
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
        let target = ComponentRef::module("migration-orchestrator");
        Ok(Some(HandlerRegistration::Dynamic {
            max_lanes: NonZeroUsize::new(512).expect("non-zero"),
            idle_timeout: Duration::from_secs(600),
            factory: Box::new(move |_lane| {
                Ok(Box::new(MigrationOrchestratorHandler {
                    repo_handle: repo_handle.clone(),
                    git_handle: git_handle.clone(),
                    tasks: tasks.clone(),
                    transport: transport.clone(),
                    config: cfg.clone(),
                }) as Box<dyn SerialHandler>)
            }),
            subscriptions: vec![
                SubscriptionSpec::new(300, target.clone(), MIGRATION_EXECUTE),
                SubscriptionSpec::new(301, target, MIGRATION_GC),
            ],
        }))
    }

    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let Some(repo_handle) = self.repo_handle.clone() else {
            return Ok(());
        };
        let Some(git_handle) = self.git_handle.clone() else {
            return Ok(());
        };
        let Some(tunnel_handle) = self.tunnel_handle.clone() else {
            return Ok(());
        };
        let transport = AgentTransport::new(tunnel_handle, self.config.cluster_token.clone());
        let cfg = self.config.clone();
        let tasks_for_watch = ctx.tasks.clone();

        // Startup Reconciler: safely reconcile any non-terminal migration orders left across Control restarts.
        ctx.tasks.spawn(move |_cancel| async move {
            let Ok(lease) = repo_handle.acquire() else {
                return Ok(());
            };
            let Ok(orders) = lease.list_non_terminal_migrations().await else {
                return Ok(());
            };
            for ord in orders {
                tracing::warn!(
                    order_id = %ord.order_id,
                    workspace_id = %ord.workspace_id,
                    phase = ?ord.phase,
                    "Startup Reconciler recovering non-terminal migration order"
                );
                match ord.phase {
                    MigrationPhase::PreFetching | MigrationPhase::QuiescingSource => {
                        let _ = lease
                            .update_migration_phase(
                                &ord.order_id,
                                MigrationPhase::RolledBack,
                                None,
                                None,
                                None,
                                Some("rolled back unsealed migration during control startup"),
                            )
                            .await;
                        if let Ok(ws) = lease.get_workspace(&ord.workspace_id).await {
                            let restore = if ws.assigned_node_id.is_some() {
                                WorkspaceStatus::Paused
                            } else {
                                WorkspaceStatus::Unbound
                            };
                            let _ = lease
                                .set_workspace_status(
                                    &ord.workspace_id,
                                    restore,
                                    Some("recovered during control restart"),
                                )
                                .await;
                        }
                    }
                    MigrationPhase::ActivatingTarget => {
                        if let (Ok(mut ws), Some(ref target_id)) = (
                            lease.get_workspace(&ord.workspace_id).await,
                            ord.target_node_id.clone(),
                        ) {
                            let mut active_ord = ord.clone();
                            let _handover_act_guard =
                                (active_ord.action_type != MigrationActionType::Unbind).then(
                                    || lease.enter_workspace_activating(&active_ord.workspace_id),
                                );
                            if ws.current_epoch < active_ord.to_epoch
                                || ws.assigned_node_id.as_deref() != Some(target_id.as_str())
                            {
                                let has_runnable = lease
                                    .has_runnable_item_for_handover(&active_ord.workspace_id)
                                    .await
                                    .unwrap_or(false);
                                let target_status =
                                    if active_ord.action_type == MigrationActionType::Unbind {
                                        WorkspaceStatus::Unbound
                                    } else if has_runnable {
                                        WorkspaceStatus::Active
                                    } else {
                                        WorkspaceStatus::Idle
                                    };
                                match lease
                                    .atomic_handover_epoch(
                                        &active_ord.workspace_id,
                                        &active_ord.order_id,
                                        Some(target_id),
                                        target_status,
                                    )
                                    .await
                                {
                                    Ok((new_ws, new_ord)) => {
                                        ws = new_ws;
                                        active_ord = new_ord;
                                    }
                                    Err(err) => {
                                        let _ = lease
                                            .update_migration_phase(
                                                &active_ord.order_id,
                                                MigrationPhase::Failed,
                                                active_ord.sealed_context_revision,
                                                active_ord.sealed_commit_sha.as_deref(),
                                                active_ord.sealed_context_digest.as_deref(),
                                                Some(&format!("startup handover failed: {err}")),
                                            )
                                            .await;
                                        continue;
                                    }
                                }
                            }
                            let _ = Box::pin(activate_on_target(
                                &repo_handle,
                                &git_handle,
                                &tasks_for_watch,
                                &transport,
                                &cfg,
                                &ws,
                                &active_ord,
                                target_id,
                                None,
                            ))
                            .await;
                        } else {
                            let _ = lease
                                .update_migration_phase(
                                    &ord.order_id,
                                    MigrationPhase::Failed,
                                    None,
                                    None,
                                    None,
                                    Some("missing target during startup reconciliation"),
                                )
                                .await;
                        }
                    }
                    _ => {}
                }
            }
            Ok(())
        })?;

        Ok(())
    }
}

struct MigrationOrchestratorHandler {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    git_handle: ServiceHandle<BuiltinGitService>,
    tasks: TaskScheduler,
    transport: AgentTransport,
    config: MigrationOrchestratorConfig,
}

#[async_trait]
impl SerialHandler for MigrationOrchestratorHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let lease = self.repo_handle.acquire()?;
        match message.topic.as_str() {
            MIGRATION_EXECUTE => {
                let msg = extract_payload::<MigrationExecuteMsg>(&message)?;
                if let Some(ref target_id) = msg.req.target_node_id
                    && !target_id.trim().is_empty()
                    && let Ok(dst_view) = lease.get_node(target_id.trim()).await
                    && !self
                        .transport
                        .is_node_schedulable_transport(&dst_view.node)
                        .await
                {
                    return reply_result::<MigrationOrder>(Err(TaskFlowError::NodeNotSchedulable(
                        format!(
                            "target node '{}' reverse tunnel is offline",
                            dst_view.node.node_id
                        ),
                    )));
                }
                let order = match lease
                    .create_migration_order(&msg.workspace_id, &msg.req)
                    .await
                {
                    Ok(o) => o,
                    Err(e) => return reply_result::<MigrationOrder>(Err(e)),
                };

                let repo_handle = self.repo_handle.clone();
                let git_handle = self.git_handle.clone();
                let hub = ctx.event_hub.clone();
                let transport = self.transport.clone();
                let cfg = self.config.clone();
                let order_clone = order.clone();
                let force_takeover = msg.req.force_takeover;
                let preferred_item_id = msg.preferred_item_id.clone();
                let tasks = self.tasks.clone();

                if let Err(err) = self.tasks.spawn(move |_cancel| async move {
                    run_migration_workflow(
                        repo_handle,
                        git_handle,
                        hub,
                        tasks,
                        transport,
                        cfg,
                        order_clone,
                        force_takeover,
                        preferred_item_id,
                    )
                    .await;
                    Ok(())
                }) {
                    let _ = lease
                        .update_migration_phase(
                            &order.order_id,
                            MigrationPhase::Failed,
                            None,
                            None,
                            None,
                            Some(&format!("failed to schedule migration task: {err}")),
                        )
                        .await;
                    return reply_result::<MigrationOrder>(Err(TaskFlowError::Internal(
                        err.to_string(),
                    )));
                }

                reply_result(Ok(order))
            }
            MIGRATION_GC => {
                let msg = extract_payload::<MigrationGcMsg>(&message)?;
                let gc = msg.0.clone();
                let repo_handle = self.repo_handle.clone();
                let git_handle = self.git_handle.clone();
                let transport = self.transport.clone();
                let cfg = self.config.clone();
                let _ = self.tasks.spawn(move |_cancel| async move {
                    let _ = send_source_gc(&repo_handle, &git_handle, &transport, &cfg, &gc).await;
                    Ok(())
                });
                reply_result(Ok(serde_json::json!({ "scheduled": true })))
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn resolve_git_access(
    repo: &TaskFlowRepo,
    git_handle: &ServiceHandle<BuiltinGitService>,
    transport: &AgentTransport,
    ws: &Workspace,
    node_id: &str,
    epoch: i64,
    config: &MigrationOrchestratorConfig,
) -> (String, String, Option<String>) {
    match &ws.git_source {
        GitRepoSource::BuiltinManaged { base_ref } => {
            if let Ok(gl) = git_handle.acquire() {
                let _ = gl.ensure_repo(&ws.workspace_id).await;
                let eff_adv = transport
                    .resolve_control_base_for_node(config.control_advertise_url.as_deref(), node_id)
                    .await;
                let url = gl.resolve_git_repo_url(&ws.workspace_id, eff_adv.as_deref());
                let tok = gl
                    .issue_scoped_token(&ws.workspace_id, node_id, epoch, None)
                    .await;
                (url, base_ref.clone(), Some(tok))
            } else {
                (String::new(), base_ref.clone(), None)
            }
        }
        GitRepoSource::External {
            repo_url, base_ref, ..
        } => {
            let fallback = config
                .git_scoped_token
                .clone()
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    std::env::var("TASKFLOW_GIT_TOKEN")
                        .ok()
                        .filter(|s| !s.is_empty())
                });
            let tok =
                crate::resource_sync::resolve_external_git_token(repo, &ws.git_source, fallback)
                    .await;
            (repo_url.clone(), base_ref.clone(), tok)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_migration_workflow(
    repo_handle: ServiceHandle<TaskFlowRepo>,
    git_handle: ServiceHandle<BuiltinGitService>,
    hub: EventHub,
    tasks: TaskScheduler,
    transport: AgentTransport,
    config: MigrationOrchestratorConfig,
    order: MigrationOrder,
    force_takeover: bool,
    preferred_item_id: Option<String>,
) {
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };
    let Ok(mut ws_before) = lease.get_workspace(&order.workspace_id).await else {
        let _ = lease
            .update_migration_phase(
                &order.order_id,
                MigrationPhase::Failed,
                None,
                None,
                None,
                Some("workspace disappeared before migration started"),
            )
            .await;
        return;
    };
    let prev_status = ws_before.status;
    let is_cold = force_takeover || order.migration_mode == MigrationMode::ColdTakeover;

    let skips_source_quiesce = match order.action_type {
        MigrationActionType::Dispatch => true,
        MigrationActionType::Migrate | MigrationActionType::Unbind => {
            if is_cold {
                true
            } else if let Some(ref src_id) = order.source_node_id {
                let has_runtime = !matches!(
                    prev_status,
                    WorkspaceStatus::Unbound | WorkspaceStatus::Completed | WorkspaceStatus::Paused
                );
                if !has_runtime {
                    true
                } else {
                    match lease.get_node(src_id).await {
                        Ok(src_node) => {
                            let ep = src_node.node.endpoint.trim();
                            taskflow_proto::is_sim_endpoint(ep)
                                || src_node.node.health_status == NodeHealthStatus::Unreachable
                        }
                        Err(_) => true,
                    }
                }
            } else {
                true
            }
        }
    };
    if skips_source_quiesce && let Ok(gl) = git_handle.acquire() {
        match crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
            &lease,
            &gl,
            &ws_before,
            None,
            crate::state_ledger::ReconcileTrigger::ReattachOrOffline,
        )
        .await
        {
            Ok(Some(reconciled)) => ws_before = reconciled,
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_before.workspace_id,
                    order_id = %order.order_id,
                    error = %err,
                    "orphan BuiltinGit head reconcile failed before migration; continuing with current ledger"
                );
            }
        }
    }

    // Phase 1: PRE_FETCHING (uninterrupted source)
    if order.action_type == MigrationActionType::Migrate && !is_cold {
        if let (Some(target_id), Some(state_id)) = (
            order.target_node_id.as_deref(),
            ws_before.head_state_id.as_deref(),
        ) {
            if let (Ok(target_node), Ok(base_state)) = (
                lease.get_node(target_id).await,
                lease.get_state(state_id).await,
            ) {
                let ep = target_node.node.endpoint.trim();
                if !taskflow_proto::is_sim_endpoint(ep) {
                    let (repo_url, _, tok) = resolve_git_access(
                        &lease,
                        &git_handle,
                        &transport,
                        &ws_before,
                        target_id,
                        order.to_epoch,
                        &config,
                    )
                    .await;
                    let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(
                        &lease,
                        ws_before.process_data_store.as_ref(),
                    )
                    .await;
                    let target_data_repos: BTreeMap<String, (String, Option<String>)> =
                        if let Some(ref pds) = ws_before.process_data_store
                            && pds.enabled
                            && pds.is_multi_repo()
                        {
                            pds.effective_repos()
                                .into_iter()
                                .map(|r| {
                                    let st = ws_before
                                        .data_repos_state
                                        .iter()
                                        .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
                                    let br = st
                                        .and_then(|s| s.branch.clone())
                                        .filter(|b| !b.trim().is_empty())
                                        .unwrap_or_else(|| {
                                            r.effective_branch().unwrap_or_else(|| "main".into())
                                        });
                                    let sha = st.and_then(|s| s.head_sha.clone());
                                    (r.repo_id, (br, sha))
                                })
                                .collect()
                        } else {
                            BTreeMap::new()
                        };
                    let req = PrefetchWorkspaceRequest {
                        workspace_id: ws_before.workspace_id.clone(),
                        work_dir: Some(ws_before.work_dir.clone()),
                        git_repo_url: repo_url,
                        source_branch: base_state.git_branch.clone(),
                        target_sha: base_state.git_commit_sha.clone(),
                        scoped_git_token: tok,
                        process_data_store: resolved_pds,
                        target_data_branch: ws_before.data_repo_branch.clone(),
                        target_data_sha: ws_before.data_repo_head_sha.clone(),
                        target_data_repos,
                    };
                    if let Err(err) = agent_post_json::<_, Value>(
                        &transport,
                        target_id,
                        "/agent/v1/workspaces/prefetch",
                        &req,
                        Duration::from_secs(1230),
                    )
                    .await
                    {
                        let _ = lease
                            .update_migration_phase(
                                &order.order_id,
                                MigrationPhase::Failed,
                                None,
                                None,
                                None,
                                Some(&format!("PRE_FETCHING failed: {err}")),
                            )
                            .await;
                        return;
                    }
                }
            }
        }
    }

    // Phase 2: QUIESCING_SOURCE (skipped for ColdTakeover / Dispatch)
    let mut sealed_rev = ws_before.context_revision;
    let mut sealed_sha = ws_before.head_commit_sha.clone();
    let mut sealed_digest = ws_before.context_digest_sha256.clone();

    if matches!(
        order.action_type,
        MigrationActionType::Migrate | MigrationActionType::Unbind
    ) {
        let _ = lease
            .update_migration_phase(
                &order.order_id,
                MigrationPhase::QuiescingSource,
                None,
                None,
                None,
                None,
            )
            .await;
        let _ = lease
            .set_workspace_status(&order.workspace_id, WorkspaceStatus::Migrating, None)
            .await;

        if !is_cold {
            if let Some(ref src_id) = order.source_node_id {
                if let Ok(src_node) = lease.get_node(src_id).await {
                    let ep = src_node.node.endpoint.trim();
                    let reachable = !taskflow_proto::is_sim_endpoint(ep)
                        && src_node.node.health_status != NodeHealthStatus::Unreachable;
                    let has_runtime = !matches!(
                        prev_status,
                        WorkspaceStatus::Unbound
                            | WorkspaceStatus::Completed
                            | WorkspaceStatus::Paused
                    );
                    if reachable && has_runtime {
                        let (repo_url, _, tok) = resolve_git_access(
                            &lease,
                            &git_handle,
                            &transport,
                            &ws_before,
                            src_id,
                            ws_before.current_epoch,
                            &config,
                        )
                        .await;
                        let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(
                            &lease,
                            ws_before.process_data_store.as_ref(),
                        )
                        .await;
                        let q_req = QuiesceWorkspaceRequest {
                            workspace_id: ws_before.workspace_id.clone(),
                            work_dir: Some(ws_before.work_dir.clone()),
                            epoch: ws_before.current_epoch,
                            instance_token: ws_before.instance_token.clone().unwrap_or_default(),
                            retention_policy: ws_before.retention_policy.clone(),
                            git_repo_url: repo_url,
                            scoped_git_token: tok,
                            timeout_sec: config.quiesce_timeout_secs,
                            reason: Some(order.reason.clone()),
                            process_data_store: resolved_pds,
                        };
                        match agent_post_json::<_, QuiesceWorkspaceResponse>(
                            &transport,
                            src_id,
                            &format!("/agent/v1/workspaces/{}/quiesce", ws_before.workspace_id),
                            &q_req,
                            Duration::from_secs(config.quiesce_timeout_secs.saturating_add(30)),
                        )
                        .await
                        {
                            Ok(q_resp) => {
                                sealed_rev = q_resp.final_context_revision;
                                sealed_sha = Some(q_resp.final_commit_sha);
                                sealed_digest = Some(q_resp.context_digest_sha256);
                                if q_resp.final_state_id.is_none()
                                    && matches!(
                                        ws_before.git_source,
                                        GitRepoSource::BuiltinManaged { .. }
                                    )
                                    && let Ok(gl) = git_handle.acquire()
                                    && let Ok(fresh_ws) =
                                        lease.get_workspace(&order.workspace_id).await
                                    && fresh_ws.head_commit_sha.as_deref() != sealed_sha.as_deref()
                                {
                                    let branch = {
                                        let b = q_resp.git_branch.trim();
                                        if !b.is_empty() {
                                            b.to_string()
                                        } else {
                                            format!(
                                                "ws/{}/epoch-{}",
                                                fresh_ws.workspace_id, fresh_ws.current_epoch
                                            )
                                        }
                                    };
                                    match gl
                                        .inspect_orphan_branch_advance(
                                            &fresh_ws.workspace_id,
                                            &branch,
                                            fresh_ws.current_epoch,
                                            fresh_ws.head_commit_sha.as_deref(),
                                            fresh_ws.context_revision,
                                        )
                                        .await
                                    {
                                        Ok(Some(cand)) => {
                                            match lease
                                                .reconcile_orphan_builtin_git_head_during_migration(
                                                    &fresh_ws.workspace_id,
                                                    fresh_ws.current_epoch,
                                                    fresh_ws.head_commit_sha.as_deref(),
                                                    cand.context_revision,
                                                    &cand.git_branch,
                                                    &cand.commit_sha,
                                                    &cand.context_digest_sha256,
                                                    cand.commit_reason,
                                                )
                                                .await
                                            {
                                                Ok(_) => {
                                                    tracing::warn!(
                                                        workspace_id = %fresh_ws.workspace_id,
                                                        order_id = %order.order_id,
                                                        branch = %cand.git_branch,
                                                        prev_commit = ?fresh_ws.head_commit_sha,
                                                        prev_rev = fresh_ws.context_revision,
                                                        reconciled_commit = %cand.commit_sha,
                                                        reconciled_rev = cand.context_revision,
                                                        "reconciled orphaned BuiltinGit advance after quiesce returned final_state_id=None"
                                                    );
                                                }
                                                Err(err) => {
                                                    tracing::warn!(
                                                        workspace_id = %fresh_ws.workspace_id,
                                                        order_id = %order.order_id,
                                                        error = %err,
                                                        "migration-scoped orphan BuiltinGit reconcile failed after quiesce; continuing with sealed values"
                                                    );
                                                }
                                            }
                                        }
                                        Ok(None) => {}
                                        Err(err) => {
                                            tracing::warn!(
                                                workspace_id = %fresh_ws.workspace_id,
                                                order_id = %order.order_id,
                                                error = %err,
                                                "orphan BuiltinGit inspect failed after quiesce; continuing with sealed values"
                                            );
                                        }
                                    }
                                }
                                if !q_resp.sealed_data_repos.is_empty()
                                    || q_resp.data_repo_branch.is_some()
                                {
                                    let merged_states: Vec<DataRepoRuntimeState> = q_resp
                                        .sealed_data_repos
                                        .iter()
                                        .map(|sr| {
                                            let prev_st =
                                                ws_before.data_repos_state.iter().find(|s| {
                                                    s.repo_id.eq_ignore_ascii_case(&sr.repo_id)
                                                });
                                            DataRepoRuntimeState {
                                                repo_id: sr.repo_id.clone(),
                                                mount_path: sr.mount_path.clone(),
                                                branch: sr.branch.clone().or_else(|| {
                                                    prev_st.and_then(|p| p.branch.clone())
                                                }),
                                                head_sha: sr.commit_sha.clone().or_else(|| {
                                                    prev_st.and_then(|p| p.head_sha.clone())
                                                }),
                                                dirty_count: sr.dirty_count,
                                                disk_used_mb: prev_st
                                                    .map(|p| p.disk_used_mb)
                                                    .unwrap_or(0),
                                                archive_warning: if !sr.skipped_read_only
                                                    && matches!(
                                                        sr.sync_policy,
                                                        DataRepoSyncPolicy::AutoCommitPush
                                                            | DataRepoSyncPolicy::RequireCleanAndPush
                                                    ) {
                                                    None
                                                } else {
                                                    prev_st.and_then(|p| p.archive_warning.clone())
                                                },
                                            }
                                        })
                                        .collect();
                                    let merged_dirty_total = merged_states
                                        .iter()
                                        .fold(0u32, |acc, s| acc.saturating_add(s.dirty_count));
                                    let _ = lease
                                        .update_migration_data_repos_seal(
                                            &order.order_id,
                                            (!q_resp.sealed_data_repos.is_empty())
                                                .then_some(q_resp.sealed_data_repos.as_slice()),
                                            q_resp.data_repo_branch.as_deref(),
                                            q_resp.final_data_commit_sha.as_deref(),
                                            None,
                                        )
                                        .await;
                                    let _ = lease
                                        .update_workspace_data_repos_state(
                                            &order.workspace_id,
                                            None,
                                            q_resp.data_repo_branch.as_deref(),
                                            q_resp.final_data_commit_sha.as_deref(),
                                            merged_dirty_total,
                                            ws_before.data_disk_used_mb,
                                            (!merged_states.is_empty())
                                                .then_some(merged_states.as_slice()),
                                        )
                                        .await;
                                }
                            }
                            Err(err) => {
                                let _ = lease
                                    .set_workspace_status(
                                        &order.workspace_id,
                                        prev_status,
                                        Some(&err.to_string()),
                                    )
                                    .await;
                                let _ = lease
                                    .update_migration_phase(
                                        &order.order_id,
                                        MigrationPhase::RolledBack,
                                        None,
                                        None,
                                        None,
                                        Some(&format!("QUIESCING_SOURCE rolled back: {err}")),
                                    )
                                    .await;
                                return;
                            }
                        }
                    } else if reachable
                        && prev_status == WorkspaceStatus::Paused
                        && let Some(ref pds) = ws_before.process_data_store
                        && pds.enabled
                        && if pds.is_multi_repo() {
                            pds.effective_repos().iter().any(|r| {
                                !matches!(
                                    r.sync_policy,
                                    DataRepoSyncPolicy::ReadOnlyPull
                                        | DataRepoSyncPolicy::ManualPushOnly
                                )
                            })
                        } else {
                            !matches!(
                                pds.sync_policy,
                                DataRepoSyncPolicy::ManualPushOnly
                                    | DataRepoSyncPolicy::ReadOnlyPull
                            )
                        }
                    {
                        let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(
                            &lease,
                            Some(pds),
                        )
                        .await
                        .unwrap_or_else(|| pds.clone());
                        let push_req = PushDataRepoRequest {
                            workspace_id: ws_before.workspace_id.clone(),
                            work_dir: Some(ws_before.work_dir.clone()),
                            epoch: ws_before.current_epoch,
                            instance_token: ws_before.instance_token.clone().unwrap_or_default(),
                            process_data_store: resolved_pds,
                            message: Some(format!("pre-migrate paused flush ({})", order.reason)),
                            repo_id: None,
                            enforce_sync_policy: true,
                        };
                        match agent_post_json::<_, PushDataRepoResponse>(
                            &transport,
                            src_id,
                            &format!(
                                "/agent/v1/workspaces/{}/data-repo/push",
                                ws_before.workspace_id
                            ),
                            &push_req,
                            Duration::from_secs(150),
                        )
                        .await
                        {
                            Ok(push_resp) => {
                                let mut blocked_reasons: Vec<String> = Vec::new();
                                if pds.is_multi_repo() {
                                    for op in &push_resp.results {
                                        let pol = pds
                                            .effective_repos()
                                            .into_iter()
                                            .find(|r| r.repo_id.eq_ignore_ascii_case(&op.repo_id))
                                            .map(|r| r.sync_policy)
                                            .unwrap_or(DataRepoSyncPolicy::AutoCommitPush);
                                        let is_ro = pol == DataRepoSyncPolicy::ReadOnlyPull
                                            || op.status == "SKIPPED_READ_ONLY";
                                        let is_manual = pol == DataRepoSyncPolicy::ManualPushOnly
                                            || op.status == "SKIPPED_MANUAL_PUSH_ONLY";
                                        if matches!(op.status.as_str(), "FAILED" | "ERROR")
                                            || (!is_ro && !is_manual && op.dirty_count > 0)
                                        {
                                            let detail = op
                                                .message
                                                .as_deref()
                                                .filter(|m| !m.trim().is_empty())
                                                .unwrap_or(op.status.as_str());
                                            blocked_reasons.push(format!(
                                                "{} (dirty={}, status={}, {detail})",
                                                op.repo_id, op.dirty_count, op.status
                                            ));
                                        }
                                    }
                                    if blocked_reasons.is_empty() && push_resp.failed_count > 0 {
                                        blocked_reasons.push(format!(
                                            "{} repositories failed pre-migrate push",
                                            push_resp.failed_count
                                        ));
                                    }
                                } else if push_resp.failed_count > 0
                                    || (pds.sync_policy == DataRepoSyncPolicy::RequireCleanAndPush
                                        && push_resp.dirty_count > 0)
                                {
                                    blocked_reasons.push(format!(
                                        "failed_count={} dirty_count={}",
                                        push_resp.failed_count, push_resp.dirty_count
                                    ));
                                }
                                if !blocked_reasons.is_empty() {
                                    let err_msg = format!(
                                        "pre-migrate paused flush blocked migration: {}",
                                        blocked_reasons.join("; ")
                                    );
                                    let _ = lease
                                        .set_workspace_status(
                                            &order.workspace_id,
                                            prev_status,
                                            Some(&err_msg),
                                        )
                                        .await;
                                    let _ = lease
                                        .update_migration_phase(
                                            &order.order_id,
                                            MigrationPhase::RolledBack,
                                            None,
                                            None,
                                            None,
                                            Some(&format!(
                                                "QUIESCING_SOURCE rolled back: {err_msg}"
                                            )),
                                        )
                                        .await;
                                    return;
                                }
                                let sha_opt = (!push_resp.head_commit_sha.is_empty())
                                    .then_some(push_resp.head_commit_sha.as_str());
                                let mut sealed_repos: Vec<SealedDataRepoRef> = Vec::new();
                                let mut next_states: Vec<DataRepoRuntimeState> = Vec::new();
                                if pds.is_multi_repo() {
                                    for r in pds.effective_repos() {
                                        let prev_st = ws_before
                                            .data_repos_state
                                            .iter()
                                            .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
                                        if let Some(op) = push_resp.results.iter().find(|res| {
                                            res.repo_id.eq_ignore_ascii_case(&r.repo_id)
                                        }) {
                                            let is_ro = r.sync_policy
                                                == DataRepoSyncPolicy::ReadOnlyPull
                                                || op.status == "SKIPPED_READ_ONLY";
                                            let br_opt = (!op.branch.trim().is_empty())
                                                .then(|| op.branch.clone())
                                                .or_else(|| prev_st.and_then(|s| s.branch.clone()));
                                            let live_sha = (!op.head_commit_sha.trim().is_empty())
                                                .then(|| op.head_commit_sha.clone())
                                                .or_else(|| {
                                                    prev_st.and_then(|s| s.head_sha.clone())
                                                });
                                            let sealed_sha = if r.sync_policy
                                                == DataRepoSyncPolicy::ManualPushOnly
                                                && !op.pushed_changes
                                            {
                                                None
                                            } else {
                                                live_sha.clone()
                                            };
                                            sealed_repos.push(SealedDataRepoRef {
                                                repo_id: r.repo_id.clone(),
                                                mount_path: op.mount_path.clone(),
                                                branch: br_opt.clone(),
                                                commit_sha: sealed_sha,
                                                sync_policy: r.sync_policy,
                                                auto_committed: op.pushed_changes && !is_ro,
                                                skipped_read_only: is_ro,
                                                dirty_count: op.dirty_count,
                                            });
                                            next_states.push(DataRepoRuntimeState {
                                                repo_id: r.repo_id,
                                                mount_path: op.mount_path.clone(),
                                                branch: br_opt,
                                                head_sha: live_sha,
                                                dirty_count: op.dirty_count,
                                                disk_used_mb: prev_st
                                                    .map(|s| s.disk_used_mb)
                                                    .unwrap_or(0),
                                                archive_warning:
                                                    taskflow_proto::resolve_repo_op_archive_warning(
                                                        prev_st.and_then(|s| {
                                                            s.archive_warning.as_deref()
                                                        }),
                                                        op,
                                                    ),
                                            });
                                        } else {
                                            let is_ro =
                                                r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull;
                                            let br_opt = prev_st
                                                .and_then(|s| s.branch.clone())
                                                .or_else(|| r.effective_branch());
                                            let c_sha = prev_st.and_then(|s| s.head_sha.clone());
                                            let sealed_sha = if r.sync_policy
                                                == DataRepoSyncPolicy::ManualPushOnly
                                            {
                                                None
                                            } else {
                                                c_sha.clone()
                                            };
                                            sealed_repos.push(SealedDataRepoRef {
                                                repo_id: r.repo_id.clone(),
                                                mount_path: r.effective_mount_path(),
                                                branch: br_opt.clone(),
                                                commit_sha: sealed_sha,
                                                sync_policy: r.sync_policy,
                                                auto_committed: false,
                                                skipped_read_only: is_ro,
                                                dirty_count: prev_st
                                                    .map(|s| s.dirty_count)
                                                    .unwrap_or(0),
                                            });
                                            let mount_path = r.effective_mount_path();
                                            next_states.push(DataRepoRuntimeState {
                                                repo_id: r.repo_id,
                                                mount_path,
                                                branch: br_opt,
                                                head_sha: c_sha,
                                                dirty_count: prev_st
                                                    .map(|s| s.dirty_count)
                                                    .unwrap_or(0),
                                                disk_used_mb: prev_st
                                                    .map(|s| s.disk_used_mb)
                                                    .unwrap_or(0),
                                                archive_warning: prev_st
                                                    .and_then(|s| s.archive_warning.clone()),
                                            });
                                        }
                                    }
                                }
                                let _ = lease
                                    .update_migration_data_repos_seal(
                                        &order.order_id,
                                        (!sealed_repos.is_empty())
                                            .then_some(sealed_repos.as_slice()),
                                        Some(push_resp.data_repo_branch.as_str()),
                                        sha_opt,
                                        None,
                                    )
                                    .await;
                                let _ = lease
                                    .update_workspace_data_repos_state(
                                        &order.workspace_id,
                                        None,
                                        Some(push_resp.data_repo_branch.as_str()),
                                        sha_opt,
                                        push_resp.dirty_count,
                                        ws_before.data_disk_used_mb,
                                        (!next_states.is_empty()).then_some(next_states.as_slice()),
                                    )
                                    .await;
                            }
                            Err(TaskFlowError::NotFound(_)) => {
                                tracing::warn!(
                                    workspace_id = %ws_before.workspace_id,
                                    "paused source node had no local data_dir to flush; target will clone from remote"
                                );
                            }
                            Err(err) => {
                                let _ = lease
                                    .set_workspace_status(
                                        &order.workspace_id,
                                        prev_status,
                                        Some(&err.to_string()),
                                    )
                                    .await;
                                let _ = lease
                                    .update_migration_phase(
                                        &order.order_id,
                                        MigrationPhase::RolledBack,
                                        None,
                                        None,
                                        None,
                                        Some(&format!(
                                            "QUIESCING_SOURCE paused data push rolled back: {err}"
                                        )),
                                    )
                                    .await;
                                return;
                            }
                        }
                    }
                }
            }
        } else if ws_before
            .process_data_store
            .as_ref()
            .is_some_and(|p| p.enabled)
        {
            let _ = lease
                .update_migration_data_seal(
                    &order.order_id,
                    ws_before.data_repo_branch.as_deref(),
                    None,
                    Some("COLD_TAKEOVER: process data recovers from latest remote Git branch HEAD"),
                )
                .await;
        }
    } else {
        let _ = lease
            .set_workspace_status(&order.workspace_id, WorkspaceStatus::Migrating, None)
            .await;
    }

    let _ = lease
        .update_migration_phase(
            &order.order_id,
            MigrationPhase::ActivatingTarget,
            Some(sealed_rev),
            sealed_sha.as_deref(),
            sealed_digest.as_deref(),
            None,
        )
        .await;

    // Revoke previous epoch git tokens BEFORE activating target!
    if let Ok(gl) = git_handle.acquire() {
        gl.revoke_epoch_below(&order.workspace_id, order.to_epoch)
            .await;
    }

    // Phase 3: Atomic Epoch Handover in StateLedger
    let has_runnable = lease
        .has_runnable_item_for_handover(&order.workspace_id)
        .await
        .unwrap_or(false);
    let target_status = if order.action_type == MigrationActionType::Unbind {
        WorkspaceStatus::Unbound
    } else if has_runnable {
        WorkspaceStatus::Active
    } else {
        WorkspaceStatus::Idle
    };

    let _handover_act_guard = (order.action_type != MigrationActionType::Unbind)
        .then(|| lease.enter_workspace_activating(&order.workspace_id));
    let mut handover_res = Err(FrameworkError::NotReady);
    for attempt in 0..25 {
        let res = hub.request::<_, Value>(
            CONTROL_WORKSPACES_HANDOVER,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceHandoverMsg {
                workspace_id: order.workspace_id.clone(),
                order_id: order.order_id.clone(),
                target_node_id: order.target_node_id.clone(),
                target_status,
            },
            MessageOptions {
                lane_key: Some(order.workspace_id.clone()),
                ..Default::default()
            },
        );
        match res {
            Err(FrameworkError::Backpressure(_)) if attempt + 1 < 25 => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            other => {
                handover_res = other;
                break;
            }
        }
    }

    let (ws_after, updated_order) = match handover_res {
        Ok(handle) => match handle.wait(Duration::from_secs(30)).await {
            Ok(reply) => match decode_reply::<(Workspace, MigrationOrder)>(reply) {
                Ok(pair) => pair,
                Err(err) => {
                    let _ = lease
                        .update_migration_phase(
                            &order.order_id,
                            MigrationPhase::Failed,
                            Some(sealed_rev),
                            sealed_sha.as_deref(),
                            sealed_digest.as_deref(),
                            Some(&format!("epoch handover error: {err}")),
                        )
                        .await;
                    let _ = lease
                        .set_workspace_status(
                            &order.workspace_id,
                            WorkspaceStatus::Paused,
                            Some(&err.to_string()),
                        )
                        .await;
                    return;
                }
            },
            Err(err) => {
                let _ = lease
                    .update_migration_phase(
                        &order.order_id,
                        MigrationPhase::Failed,
                        Some(sealed_rev),
                        sealed_sha.as_deref(),
                        sealed_digest.as_deref(),
                        Some(&format!("handover wait failed: {err}")),
                    )
                    .await;
                return;
            }
        },
        Err(err) => {
            let _ = lease
                .update_migration_phase(
                    &order.order_id,
                    MigrationPhase::Failed,
                    Some(sealed_rev),
                    sealed_sha.as_deref(),
                    sealed_digest.as_deref(),
                    Some(&format!("handover dispatch failed: {err}")),
                )
                .await;
            return;
        }
    };

    if order.action_type == MigrationActionType::Unbind {
        let _ = lease
            .update_migration_phase(
                &updated_order.order_id,
                MigrationPhase::Succeeded,
                Some(sealed_rev),
                sealed_sha.as_deref(),
                sealed_digest.as_deref(),
                None,
            )
            .await;
        let gc = CompletedMigrationGc {
            order_id: updated_order.order_id,
            workspace_id: updated_order.workspace_id,
            source_node_id: updated_order.source_node_id,
            from_epoch: updated_order.from_epoch,
        };
        let _ = send_source_gc(&repo_handle, &git_handle, &transport, &config, &gc).await;
        return;
    }

    let Some(target_id) = updated_order.target_node_id.clone() else {
        return;
    };
    let activated_ok = Box::pin(activate_on_target(
        &repo_handle,
        &git_handle,
        &tasks,
        &transport,
        &config,
        &ws_after,
        &updated_order,
        &target_id,
        preferred_item_id.as_deref(),
    ))
    .await
    .is_ok();
    drop(_handover_act_guard);
    if activated_ok
        && lease
            .has_workspace_queued_turns(&ws_after.workspace_id, false, false)
            .await
            .unwrap_or(false)
    {
        let _ = hub.command(
            CONTROL_WORKSPACES_DISPATCH_NEXT,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceDispatchNextMsg {
                workspace_id: ws_after.workspace_id.clone(),
                preferred_item_id: None,
            },
            MessageOptions {
                lane_key: Some(format!("dispatch:{}", ws_after.workspace_id)),
                ..Default::default()
            },
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn activate_on_target(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: &ServiceHandle<BuiltinGitService>,
    tasks: &TaskScheduler,
    transport: &AgentTransport,
    config: &MigrationOrchestratorConfig,
    ws_after: &Workspace,
    updated_order: &MigrationOrder,
    target_id: &str,
    preferred_item_id: Option<&str>,
) -> TaskFlowResult<()> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let target_node = match lease.get_node(target_id).await {
        Ok(n) => n,
        Err(err) => {
            let _ = lease
                .update_migration_phase(
                    &updated_order.order_id,
                    MigrationPhase::Failed,
                    updated_order.sealed_context_revision,
                    updated_order.sealed_commit_sha.as_deref(),
                    updated_order.sealed_context_digest.as_deref(),
                    Some(&err.to_string()),
                )
                .await;
            let _ = lease
                .set_workspace_status(
                    &ws_after.workspace_id,
                    WorkspaceStatus::Paused,
                    Some(&err.to_string()),
                )
                .await;
            return Err(err);
        }
    };

    let ep = target_node.node.endpoint.trim().trim_end_matches('/');
    if taskflow_proto::is_sim_endpoint(ep) {
        if let Some(ref sha) = ws_after.head_commit_sha {
            let _ = lease
                .mark_workspace_node_synced(&ws_after.workspace_id, sha)
                .await;
        }
        let _ = lease
            .update_migration_phase(
                &updated_order.order_id,
                MigrationPhase::Succeeded,
                updated_order.sealed_context_revision,
                updated_order.sealed_commit_sha.as_deref(),
                updated_order.sealed_context_digest.as_deref(),
                None,
            )
            .await;
        return Ok(());
    }

    let (repo_url, base_ref, scoped_tok) = resolve_git_access(
        &lease,
        git_handle,
        transport,
        ws_after,
        target_id,
        ws_after.current_epoch,
        config,
    )
    .await;
    let resolved_ctrl_base = transport
        .resolve_control_base_for_node(config.control_advertise_url.as_deref(), target_id)
        .await;
    let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(
        &lease,
        ws_after.process_data_store.as_ref(),
    )
    .await;
    let resolved_resources = if ws_after.resource_bundle_digest.is_some() {
        lease
            .build_workspace_resources_payload(&ws_after.workspace_id)
            .await
            .ok()
    } else {
        None
    };
    let resolved_shared_context = if ws_after.shared_context_digest.is_some() {
        let git_opt = git_handle.acquire().ok();
        Box::pin(
            crate::shared_context_sync::resolve_workspace_shared_context_for_sync(
                &lease,
                git_opt.as_deref(),
                ws_after,
            ),
        )
        .await
        .ok()
    } else {
        None
    };

    let (active_task, active_item) = crate::state_ledger::resolve_activation_runnable_item(
        &lease,
        &ws_after.workspace_id,
        preferred_item_id,
    )
    .await;
    let active_item_id = active_item.as_ref().map(|i| i.item_id.clone());

    let source_branch = if updated_order.from_epoch > 0 {
        Some(format!(
            "ws/{}/epoch-{}",
            ws_after.workspace_id, updated_order.from_epoch
        ))
    } else {
        None
    };

    let mut completed_task_refs = std::collections::BTreeMap::new();
    if let Ok(all_tasks) = lease.list_work_tasks(&ws_after.workspace_id).await {
        for t in all_tasks {
            if t.status == taskflow_proto::TaskStatus::Completed {
                completed_task_refs.insert(
                    t.task_id.clone(),
                    format!(".taskflow/outcomes/{}.json", t.task_id),
                );
            }
        }
    }

    let is_cold_takeover = updated_order.migration_mode == MigrationMode::ColdTakeover;
    let expected_data_repos: Vec<SealedDataRepoRef> = if let Some(ref pds) =
        ws_after.process_data_store
        && pds.enabled
        && pds.is_multi_repo()
    {
        if !updated_order.sealed_data_repos.is_empty() {
            // Preserve READ_ONLY_PULL sealed commit SHAs too: the target agent attempts best-effort
            // checkout of the source pinned SHA (falling back to branch on error), while the
            // strict control-side SHA check below skips READ_ONLY_PULL mismatch failures.
            updated_order
                .sealed_data_repos
                .iter()
                .filter(|sr| {
                    !(is_cold_takeover
                        && sr.sync_policy == DataRepoSyncPolicy::ManualPushOnly
                        && !sr.auto_committed)
                })
                .cloned()
                .collect()
        } else if !is_cold_takeover {
            pds.effective_repos()
                .into_iter()
                .filter(|r| {
                    !matches!(
                        r.sync_policy,
                        DataRepoSyncPolicy::ReadOnlyPull | DataRepoSyncPolicy::ManualPushOnly
                    )
                })
                .filter_map(|r| {
                    let st = ws_after
                        .data_repos_state
                        .iter()
                        .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
                    let sha = st
                        .and_then(|s| s.head_sha.clone())
                        .filter(|s| !s.is_empty())?;
                    let mount_path = r.effective_mount_path();
                    let br = st
                        .and_then(|s| s.branch.clone())
                        .or_else(|| r.effective_branch());
                    Some(SealedDataRepoRef {
                        repo_id: r.repo_id,
                        mount_path,
                        branch: br,
                        commit_sha: Some(sha),
                        sync_policy: r.sync_policy,
                        auto_committed: false,
                        skipped_read_only: false,
                        dirty_count: st.map(|s| s.dirty_count).unwrap_or(0),
                    })
                })
                .collect()
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    let effective_gov = lease
        .compile_effective_governance_policy(&ws_after.workspace_id)
        .await?;
    let effective_gov_rev = effective_gov
        .as_ref()
        .map_or(ws_after.governance_policy_revision, |p| p.policy_revision);
    let act_req = ActivateWorkspaceRequest {
        workspace_id: ws_after.workspace_id.clone(),
        new_epoch: ws_after.current_epoch,
        instance_token: ws_after.instance_token.clone().unwrap_or_default(),
        checkout_sha: updated_order
            .sealed_commit_sha
            .clone()
            .or_else(|| ws_after.head_commit_sha.clone()),
        expected_context_revision: updated_order
            .sealed_context_revision
            .or(Some(ws_after.context_revision)),
        expected_context_digest: updated_order
            .sealed_context_digest
            .clone()
            .or_else(|| ws_after.context_digest_sha256.clone()),
        source_branch,
        mode: updated_order.migration_mode,
        runtime_spec: WorkspaceRuntimeSpec {
            name: ws_after.name.clone(),
            work_dir: Some(ws_after.work_dir.clone()),
            common_goal: ws_after.common_goal.clone(),
            retention_policy: ws_after.retention_policy.clone(),
            git_repo_url: repo_url,
            git_base_ref: base_ref,
            disk_quota_mb: ws_after.disk_quota_mb,
            default_input_timeout: ws_after.default_input_timeout.clone(),
            allow_auto_plan_mutation: ws_after.allow_auto_plan_mutation,
            active_task,
            active_item,
            completed_task_refs,
            process_data_store: resolved_pds,
            expected_data_branch: updated_order
                .sealed_data_branch
                .clone()
                .or_else(|| ws_after.data_repo_branch.clone()),
            expected_data_sha: if ws_after
                .process_data_store
                .as_ref()
                .is_some_and(|p| p.is_multi_repo())
            {
                None
            } else if is_cold_takeover
                || ws_after
                    .process_data_store
                    .as_ref()
                    .is_some_and(|p| p.sync_policy == DataRepoSyncPolicy::ManualPushOnly)
            {
                updated_order.sealed_data_commit_sha.clone()
            } else {
                updated_order
                    .sealed_data_commit_sha
                    .clone()
                    .or_else(|| ws_after.data_repo_head_sha.clone())
            },
            expected_data_repos: expected_data_repos.clone(),
            default_acp_profile: ws_after.default_acp_profile.clone(),
            default_acp_model: ws_after.default_acp_model.clone(),
            default_acp_thought_level: ws_after.default_acp_thought_level.clone(),
            orchestrator_api_url: resolved_ctrl_base,
            orchestrator_token: Some(lease.derive_orchestrator_token(&ws_after.workspace_id)),
            context_manifest: ws_after.context_manifest.clone(),
            metadata_version: ws_after.metadata_version,
            governance_policy_revision: effective_gov_rev,
            effective_governance_policy: effective_gov,
            data_repo_exports: lease
                .get_workspace_context_export_if_enabled(&ws_after.workspace_id)
                .await
                .ok()
                .flatten()
                .map(|p| p.data_repo_exports)
                .unwrap_or_default(),
        },
        scoped_git_token: scoped_tok,
        resolved_resources,
        resolved_shared_context,
        initial_runtime_seq: ws_after.runtime_seq,
    };

    let expected_data_sha_strict = if ws_after
        .process_data_store
        .as_ref()
        .is_some_and(|p| p.sync_policy == DataRepoSyncPolicy::ReadOnlyPull || p.is_multi_repo())
    {
        None
    } else {
        act_req.runtime_spec.expected_data_sha.clone()
    };

    let _act_guard = lease.enter_workspace_activating(&ws_after.workspace_id);
    match agent_post_json::<_, ActivateWorkspaceResponse>(
        transport,
        target_id,
        "/agent/v1/workspaces/activate",
        &act_req,
        Duration::from_secs(1230),
    )
    .await
    {
        Ok(act_resp) => {
            if let Some(ref exp_sha) = expected_data_sha_strict
                && !exp_sha.is_empty()
                && act_resp.checked_out_data_sha.as_deref() != Some(exp_sha.as_str())
            {
                let msg = format!(
                    "target node checked out data SHA {:?}, expected sealed SHA {exp_sha}",
                    act_resp.checked_out_data_sha
                );
                let _ = lease
                    .update_migration_phase(
                        &updated_order.order_id,
                        MigrationPhase::Failed,
                        updated_order.sealed_context_revision,
                        updated_order.sealed_commit_sha.as_deref(),
                        updated_order.sealed_context_digest.as_deref(),
                        Some(&msg),
                    )
                    .await;
                let _ = lease
                    .set_workspace_status(
                        &ws_after.workspace_id,
                        WorkspaceStatus::Paused,
                        Some(&msg),
                    )
                    .await;
                return Err(TaskFlowError::DigestMismatch(msg));
            }
            for exp in &expected_data_repos {
                if exp.skipped_read_only
                    || exp.sync_policy == DataRepoSyncPolicy::ReadOnlyPull
                    || (exp.sync_policy == DataRepoSyncPolicy::ManualPushOnly
                        && !exp.auto_committed)
                {
                    continue;
                }
                let Some(ref exp_sha) = exp.commit_sha else {
                    continue;
                };
                if exp_sha.is_empty() {
                    continue;
                }
                let actual_sha = act_resp
                    .data_repos_state
                    .iter()
                    .find(|s| s.repo_id.eq_ignore_ascii_case(&exp.repo_id))
                    .and_then(|s| s.head_sha.as_deref());
                if actual_sha != Some(exp_sha.as_str()) {
                    let msg = format!(
                        "target node checked out repo '{}' SHA {:?}, expected sealed SHA {exp_sha}",
                        exp.repo_id, actual_sha
                    );
                    let _ = lease
                        .update_migration_phase(
                            &updated_order.order_id,
                            MigrationPhase::Failed,
                            updated_order.sealed_context_revision,
                            updated_order.sealed_commit_sha.as_deref(),
                            updated_order.sealed_context_digest.as_deref(),
                            Some(&msg),
                        )
                        .await;
                    let _ = lease
                        .set_workspace_status(
                            &ws_after.workspace_id,
                            WorkspaceStatus::Paused,
                            Some(&msg),
                        )
                        .await;
                    return Err(TaskFlowError::DigestMismatch(msg));
                }
            }
            let _ = lease
                .mark_workspace_node_synced(&ws_after.workspace_id, &act_resp.checked_out_sha)
                .await;
            let _ = lease
                .mark_workspace_governance_synced(
                    &ws_after.workspace_id,
                    act_req.runtime_spec.governance_policy_revision,
                )
                .await;
            if let Some(ref res_payload) = act_req.resolved_resources {
                if let Err(err) = lease
                    .mark_workspace_resource_synced(
                        &ws_after.workspace_id,
                        act_req.new_epoch,
                        res_payload.bundle_digest.as_deref(),
                    )
                    .await
                {
                    tracing::warn!(
                        workspace_id = %ws_after.workspace_id,
                        epoch = act_req.new_epoch,
                        error = %err,
                        "failed persisting synced resource digest after activate"
                    );
                }
            } else if ws_after.resource_bundle_digest.is_some() {
                if let Err(err) = crate::resource_sync::sync_workspace_resources_to_node(
                    &lease, transport, ws_after, target_id, ep,
                )
                .await
                {
                    tracing::warn!(
                        workspace_id = %ws_after.workspace_id,
                        error = %err,
                        "post-activate resources/sync failed; heartbeat will retry"
                    );
                }
            }
            if let Some(ref sc_payload) = act_req.resolved_shared_context {
                if let Err(err) = lease
                    .mark_workspace_shared_context_synced(
                        &ws_after.workspace_id,
                        act_req.new_epoch,
                        sc_payload.bundle_digest.as_deref(),
                    )
                    .await
                {
                    tracing::warn!(
                        workspace_id = %ws_after.workspace_id,
                        epoch = act_req.new_epoch,
                        error = %err,
                        "failed persisting synced shared context digest after activate"
                    );
                }
            }
            let post_act_ws = lease.get_workspace(&ws_after.workspace_id).await.ok();
            if let Some(ref fresh_ws) = post_act_ws
                && crate::shared_context_sync::can_run_post_activate_shared_context_catchup(
                    fresh_ws,
                    target_id,
                    act_req.new_epoch,
                    &act_req.instance_token,
                    active_item_id.as_deref(),
                    act_resp.status,
                    false,
                )
            {
                match git_handle.acquire() {
                    Ok(git_lease) => {
                        if let Err(err) = Box::pin(
                            crate::shared_context_sync::sync_workspace_shared_context_to_node(
                                &lease,
                                Some(&*git_lease),
                                transport,
                                fresh_ws,
                                target_id,
                                ep,
                            ),
                        )
                        .await
                        {
                            tracing::warn!(
                                workspace_id = %fresh_ws.workspace_id,
                                error = %err,
                                "post-activate shared-context/sync failed; heartbeat will retry"
                            );
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %fresh_ws.workspace_id,
                            error = %err,
                            "failed acquiring builtin-git lease for post-activate shared-context/sync; heartbeat will retry"
                        );
                    }
                }
            }
            if act_resp.active_data_dir.is_some()
                || act_resp.checked_out_data_sha.is_some()
                || !act_resp.data_repos_state.is_empty()
            {
                let _ = lease
                    .update_workspace_data_repos_state(
                        &ws_after.workspace_id,
                        act_resp.active_data_dir.as_deref(),
                        act_resp.data_repo_branch.as_deref(),
                        act_resp.checked_out_data_sha.as_deref(),
                        act_resp.data_repo_dirty_count,
                        act_resp.data_disk_used_mb,
                        (!act_resp.data_repos_state.is_empty())
                            .then_some(act_resp.data_repos_state.as_slice()),
                    )
                    .await;
            }
            if let Some(iid) = active_item_id.as_deref() {
                let primary_sha = act_resp
                    .checked_out_data_sha
                    .as_deref()
                    .or(ws_after.data_repo_head_sha.as_deref());
                let mut heads_map: BTreeMap<String, String> = BTreeMap::new();
                let source_states = if !act_resp.data_repos_state.is_empty() {
                    &act_resp.data_repos_state
                } else {
                    &ws_after.data_repos_state
                };
                for st in source_states {
                    let is_ro = ws_after
                        .process_data_store
                        .as_ref()
                        .and_then(|p| {
                            p.effective_repos()
                                .into_iter()
                                .find(|r| r.repo_id.eq_ignore_ascii_case(&st.repo_id))
                        })
                        .is_some_and(|r| r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull);
                    if !is_ro
                        && let Some(ref sha) = st.head_sha
                        && !sha.trim().is_empty()
                    {
                        heads_map.insert(st.repo_id.clone(), sha.clone());
                    }
                }
                if primary_sha.is_some() || !heads_map.is_empty() {
                    let _ = lease
                        .sync_draft_dispatched_data_heads_on_first_start(
                            &ws_after.workspace_id,
                            iid,
                            primary_sha,
                            &heads_map,
                        )
                        .await;
                }
                if act_resp.status == WorkspaceStatus::Active {
                    let _ = lease
                        .mark_item_dispatched_running(
                            &ws_after.workspace_id,
                            iid,
                            act_req.new_epoch,
                        )
                        .await;
                }
            }
            if !config.wait_for_heartbeat {
                let _ = lease
                    .update_migration_phase(
                        &updated_order.order_id,
                        MigrationPhase::Succeeded,
                        updated_order.sealed_context_revision,
                        updated_order.sealed_commit_sha.as_deref(),
                        updated_order.sealed_context_digest.as_deref(),
                        None,
                    )
                    .await;
                if updated_order.action_type == MigrationActionType::Migrate {
                    let gc = CompletedMigrationGc {
                        order_id: updated_order.order_id.clone(),
                        workspace_id: updated_order.workspace_id.clone(),
                        source_node_id: updated_order.source_node_id.clone(),
                        from_epoch: updated_order.from_epoch,
                    };
                    let _ = send_source_gc(repo_handle, git_handle, transport, config, &gc).await;
                }
            } else {
                let watchdog_repo = repo_handle.clone();
                let order_id = updated_order.order_id.clone();
                let ws_id = updated_order.workspace_id.clone();
                let timeout_secs = config.activation_timeout_secs.max(5);
                let _ = tasks.delay(
                    Duration::from_secs(timeout_secs),
                    std::sync::Arc::new(move |_cancel| {
                        let repo = watchdog_repo.clone();
                        let order_id = order_id.clone();
                        let ws_id = ws_id.clone();
                        Box::pin(async move {
                            let Ok(lease) = repo.acquire() else {
                                return Ok(());
                            };
                            if let Ok(ord) = lease.get_migration(&order_id).await {
                                if ord.phase == MigrationPhase::ActivatingTarget {
                                    tracing::warn!(
                                        order_id = %order_id,
                                        workspace_id = %ws_id,
                                        timeout_secs,
                                        "Phase 4 target heartbeat timeout; marking order FAILED and workspace PAUSED"
                                    );
                                    let _ = lease
                                        .update_migration_phase(
                                            &order_id,
                                            MigrationPhase::Failed,
                                            ord.sealed_context_revision,
                                            ord.sealed_commit_sha.as_deref(),
                                            ord.sealed_context_digest.as_deref(),
                                            Some("Phase 4 target heartbeat timeout"),
                                        )
                                        .await;
                                    let _ = lease
                                        .set_workspace_status(
                                            &ws_id,
                                            WorkspaceStatus::Paused,
                                            Some("target heartbeat timeout after activation"),
                                        )
                                        .await;
                                }
                            }
                            Ok(())
                        })
                    }),
                );
            }
            Ok(())
        }
        Err(err) => {
            tracing::warn!(
                order_id = %updated_order.order_id,
                workspace_id = %ws_after.workspace_id,
                target_node_id = %target_id,
                error = %err,
                "activate_on_target failed"
            );
            let _ = lease
                .update_migration_phase(
                    &updated_order.order_id,
                    MigrationPhase::Failed,
                    updated_order.sealed_context_revision,
                    updated_order.sealed_commit_sha.as_deref(),
                    updated_order.sealed_context_digest.as_deref(),
                    Some(&format!("ACTIVATING_TARGET failed: {err}")),
                )
                .await;
            let _ = lease
                .set_workspace_status(
                    &ws_after.workspace_id,
                    WorkspaceStatus::Paused,
                    Some(&format!("target activation failed: {err}")),
                )
                .await;
            Err(err)
        }
    }
}

async fn send_source_gc(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: &ServiceHandle<BuiltinGitService>,
    transport: &AgentTransport,
    config: &MigrationOrchestratorConfig,
    gc: &CompletedMigrationGc,
) -> TaskFlowResult<()> {
    // Also prune stale epoch branches on builtin-git beyond the retention window.
    if let Ok(gl) = git_handle.acquire() {
        let _ = gl
            .prune_old_epochs(&gc.workspace_id, gc.from_epoch + 1)
            .await;
    }

    let Some(ref src_id) = gc.source_node_id else {
        return Ok(());
    };
    if gc.from_epoch <= 0 {
        return Ok(());
    }
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let node = lease.get_node(src_id).await?;
    if taskflow_proto::is_sim_endpoint(&node.node.endpoint)
        || node.node.health_status == NodeHealthStatus::Unreachable
    {
        return Ok(());
    }
    let req = GcWorkspaceRequest {
        workspace_id: gc.workspace_id.clone(),
        work_dir: lease
            .get_workspace(&gc.workspace_id)
            .await
            .ok()
            .map(|w| w.work_dir),
        expected_epoch: gc.from_epoch,
        retain_secs: config.gc_retain_secs,
    };
    let _: Value = agent_post_json(
        transport,
        src_id,
        "/agent/v1/workspaces/gc",
        &req,
        Duration::from_secs(30),
    )
    .await?;
    Ok(())
}

async fn agent_post_json<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
    transport: &AgentTransport,
    node_id: &str,
    path: &str,
    body: &Req,
    timeout: Duration,
) -> TaskFlowResult<Resp> {
    let res = transport
        .post_json(node_id, path, body, Some(timeout))
        .await
        .map_err(|e| {
            TaskFlowError::GitSyncFailed(format!(
                "agent request {path} on node {node_id} failed: {e}"
            ))
        })?;
    let status = res.status();
    if !status.is_success() {
        let text = res.text().await.unwrap_or_default();
        if serde_json::from_str::<taskflow_proto::ApiErrorBody>(&text).is_ok() {
            return Err(crate::messages::decode_agent_http_error(
                status,
                &text,
                format!("agent {path} returned {status}: {text}"),
            ));
        }
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(TaskFlowError::NotFound(format!(
                "agent {path} returned {status}: {text}"
            )));
        }
        return Err(TaskFlowError::GitSyncFailed(format!(
            "agent {path} returned {status}: {text}"
        )));
    }
    res.json::<Resp>()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("invalid agent JSON from {path}: {e}")))
}
