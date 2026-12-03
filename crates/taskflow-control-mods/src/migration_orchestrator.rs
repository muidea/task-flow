use crate::messages::{
    MigrationExecuteMsg, MigrationGcMsg, TaskHandoverMsg, decode_reply, extract_payload,
    reply_result,
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::Value;
use std::{num::NonZeroUsize, time::Duration};
use taskflow_proto::{
    ActivateTaskRequest, ActivateTaskResponse, GcWorkspaceRequest, MigrationActionType,
    MigrationMode, MigrationOrder, MigrationPhase, NodeHealthStatus, PrefetchRequest,
    QuiesceTaskRequest, QuiesceTaskResponse, TaskFlowError, TaskFlowResult, TaskLifecycleStatus,
    TaskRuntimeSpec, WorkTask,
    topics::{CONTROL_TASKS_HANDOVER, MIGRATION_EXECUTE, MIGRATION_GC},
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
            git_scoped_token: None,
        }
    }
}

pub fn migration_orchestrator_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("migration-orchestrator"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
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
            tasks: None,
            http: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(45))
                .build()
                .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))?,
        }))
    }
}

pub struct MigrationOrchestratorModule {
    config: MigrationOrchestratorConfig,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
    tasks: Option<TaskScheduler>,
    http: reqwest::Client,
}

#[async_trait]
impl Lifecycle for MigrationOrchestratorModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        self.repo_handle = Some(repo);
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        // Active migrations run as managed tasks in ctx.tasks and drain cleanly before teardown.
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.repo_handle.take();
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
        let tasks = self
            .tasks
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable("scheduler missing".into()))?;
        let http = self.http.clone();
        let cfg = self.config.clone();
        let target = ComponentRef::module("migration-orchestrator");
        Ok(Some(HandlerRegistration::Dynamic {
            max_lanes: NonZeroUsize::new(512).expect("non-zero"),
            idle_timeout: Duration::from_secs(600),
            factory: Box::new(move |_lane| {
                Ok(Box::new(MigrationOrchestratorHandler {
                    repo_handle: repo_handle.clone(),
                    tasks: tasks.clone(),
                    http: http.clone(),
                    config: cfg.clone(),
                }) as Box<dyn SerialHandler>)
            }),
            subscriptions: vec![
                SubscriptionSpec::new(300, target.clone(), MIGRATION_EXECUTE),
                SubscriptionSpec::new(301, target, MIGRATION_GC),
            ],
        }))
    }
}

struct MigrationOrchestratorHandler {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    tasks: TaskScheduler,
    http: reqwest::Client,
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
                let order = match lease.create_migration_order(&msg.task_id, &msg.req).await {
                    Ok(o) => o,
                    Err(e) => return reply_result::<MigrationOrder>(Err(e)),
                };

                let repo_handle = self.repo_handle.clone();
                let hub = ctx.event_hub.clone();
                let http = self.http.clone();
                let cfg = self.config.clone();
                let order_clone = order.clone();
                let force_takeover = msg.req.force_takeover;

                let tasks = self.tasks.clone();
                if let Err(err) = self.tasks.spawn(move |_cancel| async move {
                    run_migration_workflow(
                        repo_handle,
                        hub,
                        tasks,
                        http,
                        cfg,
                        order_clone,
                        force_takeover,
                    )
                    .await;
                    Ok(())
                }) {
                    let _ = lease
                        .update_migration_phase(
                            &order.order_id,
                            MigrationPhase::Failed,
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
                let http = self.http.clone();
                let retain_secs = self.config.gc_retain_secs;
                let _ = self.tasks.spawn(move |_cancel| async move {
                    let _ = send_source_gc(&repo_handle, &http, &gc, retain_secs).await;
                    Ok(())
                });
                reply_result(Ok(serde_json::json!({ "scheduled": true })))
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}

async fn run_migration_workflow(
    repo_handle: ServiceHandle<TaskFlowRepo>,
    hub: EventHub,
    tasks: TaskScheduler,
    http: reqwest::Client,
    config: MigrationOrchestratorConfig,
    order: MigrationOrder,
    force_takeover: bool,
) {
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };
    let Ok(task_before) = lease.get_task(&order.task_id).await else {
        let _ = lease
            .update_migration_phase(
                &order.order_id,
                MigrationPhase::Failed,
                None,
                Some("task disappeared before migration started"),
            )
            .await;
        return;
    };
    let prev_status = task_before.status;
    let scoped_token = config
        .git_scoped_token
        .clone()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("TASKFLOW_GIT_TOKEN")
                .ok()
                .filter(|s| !s.is_empty())
        });

    // Phase 1: PRE_FETCHING (source task keeps running uninterrupted)
    if order.action_type == MigrationActionType::Migrate
        && order.migration_mode != MigrationMode::ColdRestart
    {
        if let (Some(target_id), Some(base_state_id)) = (
            order.target_node_id.as_deref(),
            order.base_state_id.as_deref(),
        ) {
            if let (Ok(target_node), Ok(base_state)) = (
                lease.get_node(target_id).await,
                lease.get_state(base_state_id).await,
            ) {
                let ep = target_node.node.endpoint.trim_end_matches('/');
                if !ep.starts_with("sim://") {
                    let req = PrefetchRequest {
                        task_id: task_before.task_id.clone(),
                        git_repo_url: task_before.git_repo_url.clone(),
                        source_branch: base_state.git_branch.clone(),
                        target_sha: base_state.git_commit_sha.clone(),
                        scoped_git_token: scoped_token.clone(),
                    };
                    if let Err(err) = agent_post_json::<_, Value>(
                        &http,
                        &format!("{ep}/agent/v1/workspaces/prefetch"),
                        &req,
                    )
                    .await
                    {
                        let _ = lease
                            .update_migration_phase(
                                &order.order_id,
                                MigrationPhase::Failed,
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

    // Phase 2: QUIESCING_SOURCE
    let mut final_state_id = order.base_state_id.clone();
    if matches!(
        order.action_type,
        MigrationActionType::Migrate | MigrationActionType::Unbind
    ) {
        let _ = lease
            .update_migration_phase(&order.order_id, MigrationPhase::QuiescingSource, None, None)
            .await;
        let _ = lease
            .set_task_status(&order.task_id, TaskLifecycleStatus::Migrating, None)
            .await;

        if let Some(ref src_id) = order.source_node_id {
            if let Ok(src_node) = lease.get_node(src_id).await {
                let ep = src_node.node.endpoint.trim_end_matches('/');
                let is_unreachable = src_node.node.health_status == NodeHealthStatus::Unreachable;
                let has_live_process = matches!(
                    prev_status,
                    TaskLifecycleStatus::Running | TaskLifecycleStatus::SessionIdle
                );
                if !ep.starts_with("sim://") && !is_unreachable && has_live_process {
                    let q_req = QuiesceTaskRequest {
                        task_id: task_before.task_id.clone(),
                        epoch: task_before.current_epoch,
                        instance_token: task_before.instance_token.clone().unwrap_or_default(),
                        timeout_sec: config.quiesce_timeout_secs,
                        reason: Some(order.reason.clone()),
                    };
                    match agent_post_json::<_, QuiesceTaskResponse>(
                        &http,
                        &format!("{ep}/agent/v1/tasks/quiesce"),
                        &q_req,
                    )
                    .await
                    {
                        Ok(q_resp) => {
                            if q_resp.final_state_id.is_some() {
                                final_state_id = q_resp.final_state_id;
                            } else if let Ok(latest) = lease.get_task(&order.task_id).await {
                                final_state_id = latest.head_state_id;
                            }
                        }
                        Err(err) => {
                            if !force_takeover {
                                let _ = lease
                                    .set_task_status(
                                        &order.task_id,
                                        prev_status,
                                        Some(&err.to_string()),
                                    )
                                    .await;
                                let _ = lease
                                    .update_migration_phase(
                                        &order.order_id,
                                        MigrationPhase::RolledBack,
                                        None,
                                        Some(&format!("QUIESCING_SOURCE rolled back: {err}")),
                                    )
                                    .await;
                                return;
                            }
                            tracing::warn!(
                                order_id = %order.order_id,
                                error = %err,
                                "source quiesce failed but force_takeover=true; proceeding with last authoritative state"
                            );
                        }
                    }
                }
            }
        }
    } else {
        // Initial DISPATCH
        let _ = lease
            .set_task_status(&order.task_id, TaskLifecycleStatus::Migrating, None)
            .await;
    }

    if let Some(ref fsid) = final_state_id {
        let _ = lease
            .update_migration_phase(
                &order.order_id,
                MigrationPhase::ActivatingTarget,
                Some(fsid),
                None,
            )
            .await;
    }

    // Phase 3: Atomic Epoch Handover in StateLedger + Target Activation
    let target_status = if order.action_type == MigrationActionType::Unbind {
        TaskLifecycleStatus::Pending
    } else if order.migration_mode == MigrationMode::WarmPause {
        TaskLifecycleStatus::Paused
    } else {
        TaskLifecycleStatus::Running
    };
    let reset_progress = order.migration_mode == MigrationMode::ColdRestart;

    let handover_res = hub.request::<_, Value>(
        CONTROL_TASKS_HANDOVER,
        Destination::Component(ComponentRef::module("state-ledger")),
        TaskHandoverMsg {
            task_id: order.task_id.clone(),
            order_id: order.order_id.clone(),
            target_node_id: order.target_node_id.clone(),
            target_status,
            reset_progress,
        },
        MessageOptions {
            lane_key: Some(order.task_id.clone()),
            ..Default::default()
        },
    );

    let (task_after, updated_order) = match handover_res {
        Ok(handle) => match handle.wait(Duration::from_secs(10)).await {
            Ok(reply) => match decode_reply::<(WorkTask, MigrationOrder)>(reply) {
                Ok(pair) => pair,
                Err(err) => {
                    let _ = lease
                        .update_migration_phase(
                            &order.order_id,
                            MigrationPhase::Failed,
                            final_state_id.as_deref(),
                            Some(&format!("epoch handover error: {err}")),
                        )
                        .await;
                    let _ = lease
                        .set_task_status(
                            &order.task_id,
                            TaskLifecycleStatus::Paused,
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
                        final_state_id.as_deref(),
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
                    final_state_id.as_deref(),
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
                final_state_id.as_deref(),
                None,
            )
            .await;
        let gc = CompletedMigrationGc {
            order_id: updated_order.order_id,
            task_id: updated_order.task_id,
            source_node_id: updated_order.source_node_id,
            from_epoch: updated_order.from_epoch,
        };
        let _ = send_source_gc(&repo_handle, &http, &gc, config.gc_retain_secs).await;
        return;
    }

    // Activate on target node.
    let Some(target_id) = updated_order.target_node_id.clone() else {
        return;
    };
    let target_node = match lease.get_node(&target_id).await {
        Ok(n) => n,
        Err(err) => {
            let _ = lease
                .update_migration_phase(
                    &updated_order.order_id,
                    MigrationPhase::Failed,
                    final_state_id.as_deref(),
                    Some(&err.to_string()),
                )
                .await;
            let _ = lease
                .set_task_status(
                    &task_after.task_id,
                    TaskLifecycleStatus::Paused,
                    Some(&err.to_string()),
                )
                .await;
            return;
        }
    };

    let ep = target_node.node.endpoint.trim_end_matches('/');
    if ep.starts_with("sim://") {
        let _ = lease
            .update_migration_phase(
                &updated_order.order_id,
                MigrationPhase::Succeeded,
                final_state_id.as_deref(),
                None,
            )
            .await;
        return;
    }

    let checkout_sha = if updated_order.migration_mode == MigrationMode::ColdRestart {
        None
    } else if let Some(ref fsid) = final_state_id {
        lease.get_state(fsid).await.ok().map(|s| s.git_commit_sha)
    } else {
        None
    };

    let act_req = ActivateTaskRequest {
        task_id: task_after.task_id.clone(),
        new_epoch: task_after.current_epoch,
        instance_token: task_after.instance_token.clone().unwrap_or_default(),
        checkout_sha,
        mode: updated_order.migration_mode,
        runtime_spec: TaskRuntimeSpec {
            name: task_after.name.clone(),
            exec_type: task_after.exec_type.as_str().to_string(),
            exec_command: task_after.exec_command.clone(),
            env_config: task_after.env_config.clone(),
            git_repo_url: task_after.git_repo_url.clone(),
            git_base_ref: task_after.git_base_ref.clone(),
            disk_quota_mb: task_after.disk_quota_mb,
        },
        scoped_git_token: scoped_token,
    };

    match agent_post_json::<_, ActivateTaskResponse>(
        &http,
        &format!("{ep}/agent/v1/tasks/activate"),
        &act_req,
    )
    .await
    {
        Ok(_) => {
            // Phase 4: For WARM_PAUSE (no process heartbeat) or when heartbeat wait is disabled,
            // close order immediately and trigger source GC. Otherwise wait for target's first heartbeat
            // with an explicit timeout watchdog so uq_active_migration_per_task never locks permanently.
            if updated_order.migration_mode == MigrationMode::WarmPause
                || !config.wait_for_heartbeat
            {
                let _ = lease
                    .update_migration_phase(
                        &updated_order.order_id,
                        MigrationPhase::Succeeded,
                        final_state_id.as_deref(),
                        None,
                    )
                    .await;
                if updated_order.action_type == MigrationActionType::Migrate {
                    let gc = CompletedMigrationGc {
                        order_id: updated_order.order_id,
                        task_id: updated_order.task_id,
                        source_node_id: updated_order.source_node_id,
                        from_epoch: updated_order.from_epoch,
                    };
                    let _ = send_source_gc(&repo_handle, &http, &gc, config.gc_retain_secs).await;
                }
            } else {
                let watchdog_repo = repo_handle.clone();
                let order_id = updated_order.order_id.clone();
                let task_id = updated_order.task_id.clone();
                let fsid = final_state_id.clone();
                let timeout_secs = config.activation_timeout_secs.max(5);
                let _ = tasks.delay(
                    Duration::from_secs(timeout_secs),
                    std::sync::Arc::new(move |_cancel| {
                        let repo = watchdog_repo.clone();
                        let order_id = order_id.clone();
                        let task_id = task_id.clone();
                        let fsid = fsid.clone();
                        Box::pin(async move {
                            let Ok(lease) = repo.acquire() else {
                                return Ok(());
                            };
                            if let Ok(ord) = lease.get_migration(&order_id).await {
                                if ord.phase == MigrationPhase::ActivatingTarget {
                                    tracing::warn!(
                                        order_id = %order_id,
                                        task_id = %task_id,
                                        timeout_secs,
                                        "Phase 4 target heartbeat timeout; marking order FAILED and task PAUSED"
                                    );
                                    let _ = lease
                                        .update_migration_phase(
                                            &order_id,
                                            MigrationPhase::Failed,
                                            fsid.as_deref(),
                                            Some("Phase 4 target heartbeat timeout"),
                                        )
                                        .await;
                                    let _ = lease
                                        .set_task_status(
                                            &task_id,
                                            TaskLifecycleStatus::Paused,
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
        }
        Err(err) => {
            // Per 5.3 Rollback Matrix: S_final is safe in Git, mark order FAILED and task PAUSED (zero data loss).
            let _ = lease
                .update_migration_phase(
                    &updated_order.order_id,
                    MigrationPhase::Failed,
                    final_state_id.as_deref(),
                    Some(&format!("ACTIVATING_TARGET failed: {err}")),
                )
                .await;
            let _ = lease
                .set_task_status(
                    &task_after.task_id,
                    TaskLifecycleStatus::Paused,
                    Some(&format!(
                        "target activation failed (S_final preserved): {err}"
                    )),
                )
                .await;
        }
    }
}

async fn send_source_gc(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    http: &reqwest::Client,
    gc: &CompletedMigrationGc,
    retain_secs: u64,
) -> TaskFlowResult<()> {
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
    let ep = node.node.endpoint.trim_end_matches('/');
    if ep.starts_with("sim://") || node.node.health_status == NodeHealthStatus::Unreachable {
        return Ok(());
    }
    let req = GcWorkspaceRequest {
        task_id: gc.task_id.clone(),
        obsolete_epoch: gc.from_epoch,
        retain_secs,
    };
    let _: Value = agent_post_json(http, &format!("{ep}/agent/v1/workspaces/gc"), &req).await?;
    Ok(())
}

async fn agent_post_json<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    url: &str,
    body: &Req,
) -> TaskFlowResult<Resp> {
    let res =
        http.post(url).json(body).send().await.map_err(|e| {
            TaskFlowError::GitSyncFailed(format!("agent request {url} failed: {e}"))
        })?;
    let status = res.status();
    if !status.is_success() {
        let text = res.text().await.unwrap_or_default();
        return Err(TaskFlowError::GitSyncFailed(format!(
            "agent {url} returned {status}: {text}"
        )));
    }
    res.json::<Resp>()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("invalid agent JSON from {url}: {e}")))
}
