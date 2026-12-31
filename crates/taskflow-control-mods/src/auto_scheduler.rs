use crate::{
    agent_tunnel::AgentTunnelHub,
    messages::{
        MigrationExecuteMsg, NodeHealthChangedEvent, WorkspaceDispatchNextMsg,
        WorkspaceFlushDeliveryMdMsg, WorkspaceReclaimSubsessionsMsg, WorkspaceSchedulableEvent,
        extract_payload,
    },
    state_ledger::{
        CONTROL_WORKSPACES_DISPATCH_NEXT, CONTROL_WORKSPACES_FLUSH_DELIVERY_MD,
        CONTROL_WORKSPACES_RECLAIM_SUBSESSIONS,
    },
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use modorch::{prelude::*, *};
use serde::Deserialize;
use std::{collections::HashMap, sync::Arc};
use taskflow_proto::{
    ExecutionDriverMode, MigrateWorkspaceRequest, MigrationMode, NodeAdminStatus, NodeHealthStatus,
    UpdateRole, WorkerNode, WorkerNodeView, WorkspaceListQuery, WorkspaceStatus,
    topics::{MIGRATION_EXECUTE, NODE_HEALTH_CHANGED, WORKSPACE_SCHEDULABLE},
};
use taskflow_storage::{TaskFlowRepo, node_satisfies_process_data_store};

#[derive(Debug, Clone, Deserialize)]
pub struct AutoSchedulerConfig {
    #[serde(default = "default_scan_interval")]
    pub scan_interval_secs: u64,
    #[serde(default = "default_auto_rebalance")]
    pub auto_rebalance_on_unreachable: bool,
    #[serde(default = "default_timeout_cooldown")]
    pub timeout_cooldown_secs: i64,
}

fn default_scan_interval() -> u64 {
    5
}
fn default_auto_rebalance() -> bool {
    true
}
fn default_timeout_cooldown() -> i64 {
    300
}

impl Default for AutoSchedulerConfig {
    fn default() -> Self {
        Self {
            scan_interval_secs: default_scan_interval(),
            auto_rebalance_on_unreachable: default_auto_rebalance(),
            timeout_cooldown_secs: default_timeout_cooldown(),
        }
    }
}

pub fn auto_scheduler_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("auto-scheduler"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
        ComponentRef::initiator("agent-tunnel"),
    ];
    desc.optional = vec![
        ComponentRef::module("node-registry"),
        ComponentRef::module("migration-orchestrator"),
        ComponentRef::module("state-ledger"),
    ];
    desc.execution = ExecutionPolicy::Serial;
    desc
}

pub struct AutoSchedulerFactory;

impl ModuleFactory for AutoSchedulerFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        auto_scheduler_descriptor()
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let cfg = if config.is_null() {
            AutoSchedulerConfig::default()
        } else {
            serde_json::from_value(config.clone()).unwrap_or_default()
        };
        Ok(Box::new(AutoSchedulerModule {
            config: cfg,
            repo_handle: None,
            tunnel_handle: None,
            scan_timer: None,
        }))
    }
}

pub struct AutoSchedulerModule {
    config: AutoSchedulerConfig,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
    tunnel_handle: Option<ServiceHandle<AgentTunnelHub>>,
    scan_timer: Option<TimerHandle>,
}

#[async_trait]
impl Lifecycle for AutoSchedulerModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        let tunnel = ctx
            .services
            .get::<AgentTunnelHub>(&ComponentRef::initiator("agent-tunnel"), "agent-tunnel")?;
        self.repo_handle = Some(repo);
        self.tunnel_handle = Some(tunnel);
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(timer) = self.scan_timer.take() {
            timer.cancel();
            timer.wait().await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.repo_handle.take();
        self.tunnel_handle.take();
        Ok(())
    }
}

#[async_trait]
impl Module for AutoSchedulerModule {
    fn descriptor(&self) -> ComponentDescriptor {
        auto_scheduler_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let repo_handle = self.repo_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo handle missing".into())
        })?;
        let tunnel_handle = self.tunnel_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("agent-tunnel handle missing".into())
        })?;
        let target = ComponentRef::module("auto-scheduler");
        Ok(Some(HandlerRegistration::Serial {
            handler: Box::new(AutoSchedulerHandler {
                config: self.config.clone(),
                repo_handle,
                tunnel_handle,
                timeout_cooldowns: HashMap::new(),
                idle_dispatch_cooldowns: HashMap::new(),
            }),
            subscriptions: vec![
                SubscriptionSpec::new(400, target.clone(), WORKSPACE_SCHEDULABLE),
                SubscriptionSpec::new(401, target, NODE_HEALTH_CHANGED),
            ],
        }))
    }

    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let Some(repo_handle) = self.repo_handle.clone() else {
            return Ok(());
        };
        if self.config.scan_interval_secs == 0 {
            return Ok(());
        }
        let hub = ctx.event_hub.clone();
        let period = std::time::Duration::from_secs(self.config.scan_interval_secs.max(2));
        let subsession_reclaim_cooldowns = Arc::new(std::sync::Mutex::new(HashMap::<
            String,
            DateTime<Utc>,
        >::new()));
        let delivery_flush_cooldowns = Arc::new(std::sync::Mutex::new(HashMap::<
            String,
            DateTime<Utc>,
        >::new()));
        let last_consistency_audit = Arc::new(std::sync::Mutex::new(Option::<DateTime<Utc>>::None));
        let last_review_recover_ts = Arc::new(std::sync::atomic::AtomicI64::new(0));
        self.scan_timer = Some(ctx.tasks.interval(
            IntervalSpec {
                period,
                policy: TickPolicy::SkipIfRunning,
            },
            Arc::new(move |_cancel| {
                let repo_handle = repo_handle.clone();
                let hub = hub.clone();
                let reclaim_cooldowns = subsession_reclaim_cooldowns.clone();
                let delivery_cooldowns = delivery_flush_cooldowns.clone();
                let last_audit = last_consistency_audit.clone();
                let review_recover_ts = last_review_recover_ts.clone();
                Box::pin(async move {
                    let Ok(lease) = repo_handle.acquire() else {
                        return Ok(());
                    };
                    if let Ok(recovered) =
                        lease.recover_stale_dispatching_workspace_queued_turns(120).await
                        && recovered > 0
                    {
                        tracing::warn!(
                            recovered_queued_turns = recovered,
                            "recovered stale DISPATCHING workspace queued turns back to QUEUED during periodic scan"
                        );
                    }
                    let should_audit_consistency = {
                        let now = Utc::now();
                        let mut guard = last_audit.lock().unwrap_or_else(|e| e.into_inner());
                        let due = guard.is_none_or(|ts| now - ts >= ChronoDuration::seconds(30));
                        if due {
                            *guard = Some(now);
                        }
                        due
                    };
                    if should_audit_consistency {
                        match lease
                            .audit_and_reconcile_orphaned_draft_dispatches(true)
                            .await
                        {
                            Ok(report) if report.anomalies_repaired > 0 => {
                                tracing::warn!(
                                    event = "draft_dispatch_consistency_repaired",
                                    source = "auto_scheduler_periodic",
                                    checked = report.checked_undispatched_drafts,
                                    found = report.anomalies_found,
                                    repaired = report.anomalies_repaired,
                                    "periodic audit repaired orphaned draft dispatch(es)"
                                );
                            }
                            Ok(_) => {}
                            Err(err) => {
                                tracing::debug!(
                                    error = %err,
                                    "periodic draft dispatch consistency audit skipped"
                                );
                            }
                        }
                    }
                    if let Ok(unbound) = lease
                        .list_workspaces(&WorkspaceListQuery {
                            status: Some("UNBOUND".to_string()),
                            ..Default::default()
                        })
                        .await
                    {
                        for ws in unbound {
                            if !ws.portability_pending_creds.is_empty() {
                                continue;
                            }
                            let _ = hub.publish(
                                WORKSPACE_SCHEDULABLE,
                                Destination::Broadcast,
                                WorkspaceSchedulableEvent {
                                    workspace_id: ws.workspace_id,
                                },
                                MessageOptions::default(),
                                PublishPolicy::DropNewest,
                            );
                        }
                    }
                    // Also recover IDLE or stalled ACTIVE hosted workspaces that hold missed
                    // runnable items with 0 active serial-blocking items (e.g. after transient
                    // node outage, PENDING_SYNC, Conflict/Busy retry exhaustion, or Control restart).
                    for recovery_status in ["IDLE", "ACTIVE"] {
                        if let Ok(ws_list) = lease
                            .list_workspaces(&WorkspaceListQuery {
                                status: Some(recovery_status.to_string()),
                                ..Default::default()
                            })
                            .await
                        {
                            for ws in ws_list {
                                if !ws.portability_pending_creds.is_empty() {
                                    continue;
                                }
                                if ws.assigned_node_id.is_some()
                                    && !lease
                                        .is_workspace_post_turn_closure_in_flight(&ws.workspace_id)
                                    && lease
                                        .get_blocking_review_cycle(&ws.workspace_id)
                                        .await
                                        .ok()
                                        .flatten()
                                        .is_none()
                                {
                                    let _ = hub.publish(
                                        WORKSPACE_SCHEDULABLE,
                                        Destination::Broadcast,
                                        WorkspaceSchedulableEvent {
                                            workspace_id: ws.workspace_id,
                                        },
                                        MessageOptions::default(),
                                        PublishPolicy::DropNewest,
                                    );
                                }
                            }
                        }
                    }
                    // Periodically drive pending ephemeral `draft-*` sub-session main
                    // reclamation and physical cleanup across restarts/transient failures.
                    if let Ok(pending_ws_ids) =
                        lease.list_workspaces_with_pending_subsession_work().await
                        && !pending_ws_ids.is_empty()
                    {
                        let mut unblocked_ws_ids = Vec::with_capacity(pending_ws_ids.len());
                        for ws_id in pending_ws_ids {
                            if !lease.is_workspace_post_turn_closure_in_flight(&ws_id)
                                && lease
                                    .get_blocking_review_cycle(&ws_id)
                                    .await
                                    .ok()
                                    .flatten()
                                    .is_none()
                            {
                                unblocked_ws_ids.push(ws_id);
                            }
                        }
                        let now = Utc::now();
                        let to_dispatch: Vec<String> = {
                            let mut guard =
                                reclaim_cooldowns.lock().unwrap_or_else(|e| e.into_inner());
                            guard.retain(|_, until| *until > now);
                            let mut out = Vec::new();
                            for ws_id in unblocked_ws_ids {
                                if !guard.contains_key(&ws_id) {
                                    guard.insert(
                                        ws_id.clone(),
                                        now + ChronoDuration::seconds(
                                            IDLE_DISPATCH_RECOVERY_COOLDOWN_SECS,
                                        ),
                                    );
                                    out.push(ws_id);
                                }
                            }
                            out
                        };
                        for ws_id in to_dispatch {
                            let _ = hub.command(
                                CONTROL_WORKSPACES_RECLAIM_SUBSESSIONS,
                                Destination::Component(ComponentRef::module("state-ledger")),
                                WorkspaceReclaimSubsessionsMsg {
                                    workspace_id: ws_id.clone(),
                                    draft_ids: None,
                                    include_idle_acp_sessions: false,
                                    sweep_legacy_closed: false,
                                    destroy_only: false,
                                    wait_if_inflight: false,
                                },
                                MessageOptions {
                                    lane_key: Some(format!("reclaim:{ws_id}")),
                                    ..Default::default()
                                },
                            );
                        }
                    }
                    {
                        let now_ts = Utc::now().timestamp();
                        let prev_ts = review_recover_ts
                            .load(std::sync::atomic::Ordering::Relaxed);
                        if now_ts - prev_ts >= IDLE_DISPATCH_RECOVERY_COOLDOWN_SECS
                            && lease
                                .list_all_in_flight_review_cycles()
                                .await
                                .is_ok_and(|cycles| !cycles.is_empty())
                        {
                            review_recover_ts
                                .store(now_ts, std::sync::atomic::Ordering::Relaxed);
                            let _ = hub.command(
                                crate::state_ledger::CONTROL_WORKSPACES_RECOVER_REVIEW_CYCLES,
                                Destination::Component(ComponentRef::module("state-ledger")),
                                crate::messages::WorkspaceRecoverReviewCyclesMsg,
                                MessageOptions {
                                    lane_key: Some("review-recover".to_string()),
                                    ..Default::default()
                                },
                            );
                        }
                    }
                    if let Ok(flush_ws_ids) =
                        lease.list_workspaces_with_pending_delivery_md_flush().await
                        && !flush_ws_ids.is_empty()
                    {
                        let now = Utc::now();
                        let to_flush: Vec<String> = {
                            let mut guard =
                                delivery_cooldowns.lock().unwrap_or_else(|e| e.into_inner());
                            guard.retain(|_, until| *until > now);
                            let mut out = Vec::new();
                            for ws_id in flush_ws_ids {
                                if !guard.contains_key(&ws_id) {
                                    guard.insert(
                                        ws_id.clone(),
                                        now + ChronoDuration::seconds(
                                            IDLE_DISPATCH_RECOVERY_COOLDOWN_SECS,
                                        ),
                                    );
                                    out.push(ws_id);
                                }
                            }
                            out
                        };
                        for ws_id in to_flush {
                            let _ = hub.command(
                                CONTROL_WORKSPACES_FLUSH_DELIVERY_MD,
                                Destination::Component(ComponentRef::module("state-ledger")),
                                WorkspaceFlushDeliveryMdMsg {
                                    workspace_id: ws_id.clone(),
                                    draft_ids: None,
                                    mutation: None,
                                },
                                MessageOptions {
                                    lane_key: Some(format!("delivery-flush:{ws_id}")),
                                    ..Default::default()
                                },
                            );
                        }
                    }
                    Ok(())
                })
            }),
        )?);
        Ok(())
    }
}

struct AutoSchedulerHandler {
    config: AutoSchedulerConfig,
    repo_handle: ServiceHandle<TaskFlowRepo>,
    tunnel_handle: ServiceHandle<AgentTunnelHub>,
    timeout_cooldowns: HashMap<String, DateTime<Utc>>,
    idle_dispatch_cooldowns: HashMap<String, DateTime<Utc>>,
}

impl AutoSchedulerHandler {
    async fn is_node_schedulable_transport(&self, node: &WorkerNode) -> bool {
        if taskflow_proto::is_sim_endpoint(&node.endpoint) {
            return true;
        }
        let Ok(hub) = self.tunnel_handle.acquire() else {
            return false;
        };
        hub.is_connected(&node.node_id).await
    }

    async fn connected_tunnel_set(&self) -> std::collections::HashSet<String> {
        let Ok(hub) = self.tunnel_handle.acquire() else {
            return Default::default();
        };
        hub.snapshot_infos().await.into_keys().collect()
    }
}

const IDLE_DISPATCH_RECOVERY_COOLDOWN_SECS: i64 = 5;

#[async_trait]
impl SerialHandler for AutoSchedulerHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let lease = self.repo_handle.acquire()?;
        let now = Utc::now();
        self.timeout_cooldowns.retain(|_, until| *until > now);
        self.idle_dispatch_cooldowns.retain(|_, until| *until > now);

        match message.topic.as_str() {
            WORKSPACE_SCHEDULABLE => {
                let ev = extract_payload::<WorkspaceSchedulableEvent>(&message)?;
                let Some(_submit_guard) = lease
                    .try_acquire_workspace_turn_submit_lock(&ev.workspace_id)
                    .await
                else {
                    return Ok(Arc::new(()));
                };
                let Some(_dispatch_guard) = lease
                    .try_acquire_workspace_dispatch_lock(&ev.workspace_id)
                    .await
                else {
                    return Ok(Arc::new(()));
                };
                let Ok(ws) = lease.get_workspace(&ev.workspace_id).await else {
                    return Ok(Arc::new(()));
                };
                if !ws.portability_pending_creds.is_empty() {
                    return Ok(Arc::new(()));
                }
                if ws.last_error.as_deref() == Some("INTERACTION_TIMEOUT_PAUSED") {
                    self.timeout_cooldowns.insert(
                        ws.workspace_id.clone(),
                        now + ChronoDuration::seconds(self.config.timeout_cooldown_secs),
                    );
                    return Ok(Arc::new(()));
                }
                if self.timeout_cooldowns.contains_key(&ws.workspace_id) {
                    return Ok(Arc::new(()));
                }

                if matches!(ws.status, WorkspaceStatus::Idle | WorkspaceStatus::Active) {
                    if self.idle_dispatch_cooldowns.contains_key(&ws.workspace_id) {
                        return Ok(Arc::new(()));
                    }
                    let Some(ref node_id) = ws.assigned_node_id else {
                        return Ok(Arc::new(()));
                    };
                    let Ok(node_view) = lease.get_node(node_id).await else {
                        return Ok(Arc::new(()));
                    };
                    if node_view.node.admin_status != NodeAdminStatus::Online
                        || node_view.node.health_status != NodeHealthStatus::Healthy
                        || !self.is_node_schedulable_transport(&node_view.node).await
                    {
                        return Ok(Arc::new(()));
                    }
                    if lease
                        .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
                        .await
                        .ok()
                        .flatten()
                        .is_some()
                    {
                        return Ok(Arc::new(()));
                    }
                    if lease.is_workspace_post_turn_closure_in_flight(&ws.workspace_id)
                        || lease
                            .get_blocking_review_cycle(&ws.workspace_id)
                            .await
                            .ok()
                            .flatten()
                            .is_some()
                    {
                        return Ok(Arc::new(()));
                    }
                    if lease
                        .has_dispatching_workspace_queued_turn(&ws.workspace_id)
                        .await
                        .unwrap_or(false)
                    {
                        return Ok(Arc::new(()));
                    }
                    let preferred_item_id = if lease
                        .has_workspace_queued_turns(&ws.workspace_id, true, true)
                        .await
                        .unwrap_or(false)
                    {
                        None
                    } else {
                        match lease.next_auto_dispatchable_item(&ws.workspace_id).await {
                            Ok(Some((_, next_item))) => Some(next_item.item_id),
                            _ => {
                                if lease
                                    .has_workspace_queued_turns(&ws.workspace_id, false, true)
                                    .await
                                    .unwrap_or(false)
                                {
                                    None
                                } else {
                                    return Ok(Arc::new(()));
                                }
                            }
                        }
                    };
                    self.idle_dispatch_cooldowns.insert(
                        ws.workspace_id.clone(),
                        now + ChronoDuration::seconds(IDLE_DISPATCH_RECOVERY_COOLDOWN_SECS),
                    );
                    tracing::info!(
                        workspace_id = %ws.workspace_id,
                        status = ?ws.status,
                        node_id = %node_id,
                        item_id = ?preferred_item_id,
                        "auto-scheduler recovering missed runnable item or queued turn on hosted workspace"
                    );
                    let _ = ctx.event_hub.command(
                        CONTROL_WORKSPACES_DISPATCH_NEXT,
                        Destination::Component(ComponentRef::module("state-ledger")),
                        WorkspaceDispatchNextMsg {
                            workspace_id: ws.workspace_id.clone(),
                            preferred_item_id,
                        },
                        MessageOptions {
                            lane_key: Some(format!("dispatch:{}", ws.workspace_id)),
                            ..Default::default()
                        },
                    );
                    return Ok(Arc::new(()));
                }

                if ws.status != WorkspaceStatus::Unbound || !ws.portability_pending_creds.is_empty()
                {
                    return Ok(Arc::new(()));
                }
                let next_qt = lease
                    .peek_next_workspace_queued_turn(&ws.workspace_id)
                    .await
                    .ok()
                    .flatten();
                let (required_acp_profile, required_target_node_id) = if let Some(ref q) = next_qt
                    && q.urgent
                {
                    (Some(q.agent_profile.clone()), q.target_node_id.clone())
                } else if let Ok(Some((_, next_item))) =
                    lease.next_auto_dispatchable_item(&ws.workspace_id).await
                {
                    let prof = if next_item.driver_mode == ExecutionDriverMode::AcpAgent {
                        next_item.acp_driver_config().map(|c| c.agent_profile)
                    } else {
                        None
                    };
                    (prof, None)
                } else if let Some(q) = next_qt {
                    (Some(q.agent_profile), q.target_node_id)
                } else {
                    return Ok(Arc::new(()));
                };

                if let Ok(nodes) = lease.list_nodes().await {
                    let connected_tunnels = self.connected_tunnel_set().await;
                    let best = nodes
                        .into_iter()
                        .filter(|n| {
                            n.node.admin_status == NodeAdminStatus::Online
                                && n.node.health_status == NodeHealthStatus::Healthy
                                && (taskflow_proto::is_sim_endpoint(&n.node.endpoint)
                                    || connected_tunnels.contains(&n.node.node_id))
                                && n.available_slots >= ws.required_slots as i32
                                && n.disk_free_mb >= ws.disk_quota_mb as i64
                                && node_satisfies_process_data_store(
                                    n,
                                    ws.process_data_store.as_ref(),
                                )
                                .is_ok()
                                && required_acp_profile
                                    .as_deref()
                                    .is_none_or(|p| node_supports_acp_profile(n, p))
                                && required_target_node_id
                                    .as_deref()
                                    .is_none_or(|t| n.node.node_id == t)
                        })
                        .max_by_key(|n| {
                            let tag_hits = ws
                                .affinity_tags
                                .iter()
                                .filter(|t| n.node.capability_tags.contains(t))
                                .count();
                            (tag_hits, n.available_slots)
                        });
                    if let Some(target) = best {
                        let _ = ctx.event_hub.command(
                            MIGRATION_EXECUTE,
                            Destination::Component(ComponentRef::module("migration-orchestrator")),
                            MigrationExecuteMsg {
                                workspace_id: ws.workspace_id.clone(),
                                req: MigrateWorkspaceRequest {
                                    target_node_id: Some(target.node.node_id),
                                    mode: MigrationMode::LiveCheckpoint,
                                    operator: "auto-scheduler".into(),
                                    reason: "initial workspace scheduling".into(),
                                    force_takeover: false,
                                },
                                preferred_item_id: None,
                            },
                            MessageOptions {
                                lane_key: Some(ws.workspace_id),
                                ..Default::default()
                            },
                        );
                    }
                }
            }
            NODE_HEALTH_CHANGED => {
                let ev = extract_payload::<NodeHealthChangedEvent>(&message)?;
                if ev.new_health == NodeHealthStatus::Healthy {
                    if let Ok(hosted) = lease
                        .list_workspaces(&WorkspaceListQuery {
                            node_id: Some(ev.node_id.clone()),
                            ..Default::default()
                        })
                        .await
                    {
                        for ws in hosted {
                            if !matches!(ws.status, WorkspaceStatus::Idle | WorkspaceStatus::Active)
                                || !ws.portability_pending_creds.is_empty()
                            {
                                continue;
                            }
                            self.idle_dispatch_cooldowns.remove(&ws.workspace_id);
                            let _ = ctx.event_hub.publish(
                                WORKSPACE_SCHEDULABLE,
                                Destination::Broadcast,
                                WorkspaceSchedulableEvent {
                                    workspace_id: ws.workspace_id,
                                },
                                MessageOptions::default(),
                                PublishPolicy::DropNewest,
                            );
                        }
                    }
                    return Ok(Arc::new(()));
                }
                if !self.config.auto_rebalance_on_unreachable {
                    return Ok(Arc::new(()));
                }
                if ev.new_health == NodeHealthStatus::Unreachable {
                    let Ok(src_node) = lease.get_node(&ev.node_id).await else {
                        return Ok(Arc::new(()));
                    };
                    let src_os = TaskFlowRepo::normalize_os_family(&src_node.node.host_info);
                    if let Ok(hosted) = lease
                        .list_workspaces(&WorkspaceListQuery {
                            node_id: Some(ev.node_id.clone()),
                            ..Default::default()
                        })
                        .await
                    {
                        if let Ok(nodes) = lease.list_nodes().await {
                            let connected_tunnels = self.connected_tunnel_set().await;
                            for ws in hosted {
                                if !ws.portability_pending_creds.is_empty()
                                    || matches!(
                                        ws.status,
                                        WorkspaceStatus::Completed
                                            | WorkspaceStatus::Paused
                                            | WorkspaceStatus::Blocked
                                            | WorkspaceStatus::Unbound
                                            | WorkspaceStatus::Migrating
                                    )
                                {
                                    continue;
                                }
                                let items = lease
                                    .list_workspace_items(&ws.workspace_id)
                                    .await
                                    .unwrap_or_default();
                                let needs_same_os = items.iter().any(|i| {
                                    !i.status.is_satisfied_dependency() && !i.cross_platform
                                });
                                let mut required_acp_profile = items
                                    .iter()
                                    .find(|i| {
                                        !i.status.is_satisfied_dependency()
                                            && i.driver_mode == ExecutionDriverMode::AcpAgent
                                    })
                                    .and_then(|i| i.acp_driver_config().map(|c| c.agent_profile));
                                if required_acp_profile.is_none() {
                                    required_acp_profile = lease
                                        .peek_next_workspace_queued_turn(&ws.workspace_id)
                                        .await
                                        .ok()
                                        .flatten()
                                        .map(|q| q.agent_profile);
                                }

                                if let Some(target) = nodes
                                    .iter()
                                    .filter(|n| {
                                        let dst_os =
                                            TaskFlowRepo::normalize_os_family(&n.node.host_info);
                                        let os_ok = if needs_same_os {
                                            match (&src_os, &dst_os) {
                                                (Some(s), Some(d)) => s == d,
                                                _ => true,
                                            }
                                        } else {
                                            true
                                        };
                                        let acp_ok = required_acp_profile
                                            .as_deref()
                                            .is_none_or(|p| node_supports_acp_profile(n, p));
                                        os_ok
                                            && acp_ok
                                            && n.node.node_id != ev.node_id
                                            && n.node.admin_status == NodeAdminStatus::Online
                                            && n.node.health_status == NodeHealthStatus::Healthy
                                            && (taskflow_proto::is_sim_endpoint(&n.node.endpoint)
                                                || connected_tunnels.contains(&n.node.node_id))
                                            && n.available_slots >= ws.required_slots as i32
                                            && n.disk_free_mb >= ws.disk_quota_mb as i64
                                            && node_satisfies_process_data_store(
                                                n,
                                                ws.process_data_store.as_ref(),
                                            )
                                            .is_ok()
                                    })
                                    .max_by_key(|n| {
                                        let tag_hits = ws
                                            .affinity_tags
                                            .iter()
                                            .filter(|t| n.node.capability_tags.contains(t))
                                            .count();
                                        (tag_hits, n.available_slots)
                                    })
                                {
                                    let _ = ctx.event_hub.command(
                                        MIGRATION_EXECUTE,
                                        Destination::Component(ComponentRef::module(
                                            "migration-orchestrator",
                                        )),
                                        MigrationExecuteMsg {
                                            workspace_id: ws.workspace_id.clone(),
                                            req: MigrateWorkspaceRequest {
                                                target_node_id: Some(target.node.node_id.clone()),
                                                mode: MigrationMode::ColdTakeover,
                                                operator: "auto-scheduler".into(),
                                                reason: format!(
                                                    "Failover from unreachable node {}",
                                                    ev.node_id
                                                ),
                                                force_takeover: true,
                                            },
                                            preferred_item_id: None,
                                        },
                                        MessageOptions {
                                            lane_key: Some(ws.workspace_id.clone()),
                                            ..Default::default()
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(Arc::new(()))
    }
}

fn node_supports_acp_profile(node: &WorkerNodeView, profile_id: &str) -> bool {
    let required_tag = format!("acp:{profile_id}");
    node.node.capability_tags.contains(&required_tag)
        || node
            .node
            .host_info
            .agent_profiles
            .iter()
            .any(|ap| ap.id == profile_id && ap.available)
}
