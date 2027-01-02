use crate::{
    agent_transport::AgentTransport,
    agent_tunnel::AgentTunnelHub,
    builtin_git::BuiltinGitService,
    messages::{
        MigrationExecuteMsg, TaskItemActionMsg, WorkspaceActionMsg, WorkspaceContextMutateMsg,
        WorkspaceCreateMsg, WorkspaceDeleteMsg, WorkspaceDispatchNextMsg,
        WorkspaceFlushDeliveryMdMsg, WorkspaceFlushDeliveryMdResult, WorkspaceHandoverMsg,
        WorkspaceProposalsMsg, WorkspaceReattachIdleMsg, WorkspaceReclaimSubsessionsMsg,
        WorkspaceReportMsg, WorkspaceSchedulableEvent, WorkspaceStateCommitMsg,
        decode_agent_http_error, extract_payload, reply_result,
    },
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, ActivateWorkspaceRequest, ActivateWorkspaceResponse,
    AgentWorkspaceActionRequest, CommitReason, DraftDispatchMode, DraftStatus,
    EffectiveGovernancePolicy, ExecuteWorkspaceItemRequest, ExecutionDriverMode,
    GOVERNANCE_MAX_FIX_ROUNDS_LIMIT, GitRepoSource, GuardAutoFixMeta, GuardEnforcementMode,
    GuardRunEvidence, GuardRunStatus, MAX_QUEUED_TURN_PROMPT_BYTES, MigrateWorkspaceRequest,
    MigrationMode, NodeAdminStatus, NodeHealthStatus, PatchTaskItemRequest, SessionMode,
    SyncWorkspaceFilesRequest, SyncWorkspaceFilesResponse, TaskFlowError, TaskFlowResult,
    TaskItemAction, TaskItemStatus, TaskStatus, TurnAttachmentRef, UpdateRole, WorkspaceAction,
    WorkspaceInputAck, WorkspaceInputCommand, WorkspaceInputPayload, WorkspaceRuntimeSpec,
    WorkspaceStatus,
    topics::{
        CONTROL_ITEMS_ACTION, CONTROL_PROPOSALS_SUBMIT, CONTROL_WORKSPACES_ACTION,
        CONTROL_WORKSPACES_HANDOVER, CONTROL_WORKSPACES_REPORT, CONTROL_WORKSPACES_STATE_COMMIT,
        MIGRATION_EXECUTE, WORKSPACE_SCHEDULABLE,
    },
};
use taskflow_storage::{MAX_QUEUED_TURNS_PER_WORKSPACE, TaskFlowRepo, TaskItemRollbackSnapshot};

pub const CONTROL_WORKSPACES_CREATE: &str = "control/workspaces/create/v1";
pub const CONTROL_WORKSPACES_DELETE: &str = "control/workspaces/delete/v1";
pub const CONTROL_WORKSPACES_DISPATCH_NEXT: &str = "control/workspaces/dispatch-next/v1";
pub const CONTROL_WORKSPACES_CONTEXT_MUTATE: &str = "control/workspaces/context-mutate/v1";
pub const CONTROL_WORKSPACES_RECLAIM_SUBSESSIONS: &str =
    "control/workspaces/reclaim-subsessions/v1";
pub const CONTROL_WORKSPACES_FLUSH_DELIVERY_MD: &str = "control/workspaces/flush-delivery-md/v1";
pub const CONTROL_WORKSPACES_REATTACH_IDLE: &str = "control/workspaces/reattach-idle/v1";
pub const CONTROL_WORKSPACES_RECOVER_REVIEW_CYCLES: &str =
    "control/workspaces/recover-review-cycles/v1";
pub const CONTROL_WORKSPACES_REVIEW_CYCLE_ACTION: &str =
    "control/workspaces/review-cycle-action/v1";

static STATE_COMMIT_TEST_HOOKS_ENABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static STATE_COMMIT_EVAL_DONE_BY_WS: std::sync::OnceLock<Mutex<HashMap<String, (u64, i64)>>> =
    std::sync::OnceLock::new();

#[doc(hidden)]
pub fn enable_state_commit_test_hooks() {
    STATE_COMMIT_TEST_HOOKS_ENABLED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[doc(hidden)]
pub fn state_commit_eval_done_count_for_workspace(workspace_id: &str) -> u64 {
    STATE_COMMIT_TEST_HOOKS_ENABLED.store(true, std::sync::atomic::Ordering::SeqCst);
    STATE_COMMIT_EVAL_DONE_BY_WS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(workspace_id)
        .map(|(cnt, _)| *cnt)
        .unwrap_or(0)
}

#[doc(hidden)]
pub fn state_commit_eval_max_context_rev_for_workspace(workspace_id: &str) -> i64 {
    STATE_COMMIT_TEST_HOOKS_ENABLED.store(true, std::sync::atomic::Ordering::SeqCst);
    STATE_COMMIT_EVAL_DONE_BY_WS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(workspace_id)
        .map(|(_, rev)| *rev)
        .unwrap_or(0)
}

fn record_state_commit_eval_done(workspace_id: &str, context_revision: i64) {
    if !STATE_COMMIT_TEST_HOOKS_ENABLED.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    let mut guard = STATE_COMMIT_EVAL_DONE_BY_WS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if guard.len() >= 1024 && !guard.contains_key(workspace_id) {
        guard.clear();
    }
    let entry = guard.entry(workspace_id.to_string()).or_insert((0, 0));
    entry.0 = entry.0.saturating_add(1);
    entry.1 = entry.1.max(context_revision);
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct StateLedgerConfig {
    #[serde(default)]
    pub cluster_token: String,
    #[serde(default)]
    pub control_advertise_url: Option<String>,
}

pub fn state_ledger_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("state-ledger"));
    desc.requires = vec![
        ComponentRef::initiator("storage"),
        ComponentRef::initiator("agent-tunnel"),
    ];
    desc.optional = vec![ComponentRef::initiator("builtin-git")];
    desc.execution = ExecutionPolicy::Dynamic {
        max_lanes: NonZeroUsize::new(2048).expect("non-zero"),
        idle_timeout: Duration::from_secs(300),
    };
    desc.failure = FailurePolicy::StopDependents;
    desc
}

pub struct StateLedgerFactory;

impl ModuleFactory for StateLedgerFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        state_ledger_descriptor()
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let cfg = if config.is_null() {
            StateLedgerConfig::default()
        } else {
            serde_json::from_value(config.clone()).unwrap_or_default()
        };
        Ok(Box::new(StateLedgerModule {
            config: cfg,
            repo_handle: None,
            git_handle: None,
            tunnel_handle: None,
            tasks: None,
            deferred_dispatches: Arc::new(Mutex::new(HashMap::new())),
            pending_pause_cancels: Arc::new(Mutex::new(HashMap::new())),
            pending_idle_queue_retries: Arc::new(Mutex::new(std::collections::HashSet::new())),
            inflight_reclaims: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            dispatch_locks: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        }))
    }
}

type PendingPauseCancelMap = Arc<Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>>;
type PendingIdleQueueRetrySet = Arc<Mutex<std::collections::HashSet<String>>>;

struct RetrySlotGuard {
    set: PendingIdleQueueRetrySet,
    ws_id: String,
}

impl Drop for RetrySlotGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.set.lock() {
            guard.remove(&self.ws_id);
        }
    }
}

pub struct StateLedgerModule {
    config: StateLedgerConfig,
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
    git_handle: Option<ServiceHandle<BuiltinGitService>>,
    tunnel_handle: Option<ServiceHandle<AgentTunnelHub>>,
    tasks: Option<TaskScheduler>,
    deferred_dispatches: Arc<Mutex<HashMap<String, VecDeque<String>>>>,
    pending_pause_cancels: PendingPauseCancelMap,
    pending_idle_queue_retries: PendingIdleQueueRetrySet,
    inflight_reclaims: crate::subsession_lifecycle::WorkspaceReclaimLocks,
    dispatch_locks: WorkspaceDispatchLocks,
}

#[async_trait]
impl Lifecycle for StateLedgerModule {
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
impl Module for StateLedgerModule {
    fn descriptor(&self) -> ComponentDescriptor {
        state_ledger_descriptor()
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
        let git_handle = self.git_handle.clone();
        let deferred_dispatches = self.deferred_dispatches.clone();
        let pending_pause_cancels = self.pending_pause_cancels.clone();
        let pending_idle_queue_retries = self.pending_idle_queue_retries.clone();
        let inflight_reclaims = self.inflight_reclaims.clone();
        let dispatch_locks = self.dispatch_locks.clone();
        let cfg = self.config.clone();
        let target = ComponentRef::module("state-ledger");
        Ok(Some(HandlerRegistration::Dynamic {
            max_lanes: NonZeroUsize::new(2048).expect("non-zero"),
            idle_timeout: Duration::from_secs(300),
            factory: Box::new(move |_lane| {
                Ok(Box::new(StateLedgerHandler {
                    repo_handle: repo_handle.clone(),
                    git_handle: git_handle.clone(),
                    tasks: tasks.clone(),
                    deferred_dispatches: deferred_dispatches.clone(),
                    pending_pause_cancels: pending_pause_cancels.clone(),
                    pending_idle_queue_retries: pending_idle_queue_retries.clone(),
                    inflight_reclaims: inflight_reclaims.clone(),
                    dispatch_locks: dispatch_locks.clone(),
                    transport: transport.clone(),
                    config: cfg.clone(),
                }) as Box<dyn SerialHandler>)
            }),
            subscriptions: vec![
                SubscriptionSpec::new(200, target.clone(), CONTROL_WORKSPACES_CREATE),
                SubscriptionSpec::new(201, target.clone(), CONTROL_WORKSPACES_ACTION),
                SubscriptionSpec::new(202, target.clone(), CONTROL_WORKSPACES_STATE_COMMIT),
                SubscriptionSpec::new(203, target.clone(), CONTROL_WORKSPACES_HANDOVER),
                SubscriptionSpec::new(204, target.clone(), CONTROL_WORKSPACES_DELETE),
                SubscriptionSpec::new(205, target.clone(), CONTROL_WORKSPACES_REPORT),
                SubscriptionSpec::new(206, target.clone(), CONTROL_ITEMS_ACTION),
                SubscriptionSpec::new(207, target.clone(), CONTROL_PROPOSALS_SUBMIT),
                SubscriptionSpec::new(208, target.clone(), CONTROL_WORKSPACES_DISPATCH_NEXT),
                SubscriptionSpec::new(209, target.clone(), CONTROL_WORKSPACES_CONTEXT_MUTATE),
                SubscriptionSpec::new(210, target.clone(), CONTROL_WORKSPACES_RECLAIM_SUBSESSIONS),
                SubscriptionSpec::new(211, target.clone(), CONTROL_WORKSPACES_FLUSH_DELIVERY_MD),
                SubscriptionSpec::new(212, target.clone(), CONTROL_WORKSPACES_REATTACH_IDLE),
                SubscriptionSpec::new(
                    213,
                    target.clone(),
                    CONTROL_WORKSPACES_RECOVER_REVIEW_CYCLES,
                ),
                SubscriptionSpec::new(214, target, CONTROL_WORKSPACES_REVIEW_CYCLE_ACTION),
            ],
        }))
    }
}

type DeferredDispatchMap = Arc<Mutex<HashMap<String, VecDeque<String>>>>;
pub(crate) type WorkspaceDispatchLocks =
    Arc<tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>;

pub(crate) async fn acquire_workspace_dispatch_lock(
    locks: &WorkspaceDispatchLocks,
    workspace_id: &str,
) -> tokio::sync::OwnedMutexGuard<()> {
    let ws_lock = {
        let mut map = locks.lock().await;
        map.entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    };
    ws_lock.lock_owned().await
}

pub(crate) async fn acquire_repo_dispatch_lock(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    fallback: &WorkspaceDispatchLocks,
    workspace_id: &str,
) -> tokio::sync::OwnedMutexGuard<()> {
    if let Ok(lease) = repo_handle.acquire() {
        return lease.acquire_workspace_dispatch_lock(workspace_id).await;
    }
    acquire_workspace_dispatch_lock(fallback, workspace_id).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DispatchAttempt {
    Dispatched,
    IdleOrSkipped,
    Busy,
}

fn enqueue_deferred_dispatch_map(
    map: &DeferredDispatchMap,
    workspace_id: &str,
    item_id: String,
    front: bool,
) {
    if let Ok(mut guard) = map.lock() {
        let queue = guard.entry(workspace_id.to_string()).or_default();
        if !queue.iter().any(|existing| existing == &item_id) {
            if queue.len() >= 64 {
                if front {
                    queue.pop_back();
                } else {
                    queue.pop_front();
                }
            }
            if front {
                queue.push_front(item_id);
            } else {
                queue.push_back(item_id);
            }
        }
    }
}

struct StateLedgerHandler {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    git_handle: Option<ServiceHandle<BuiltinGitService>>,
    tasks: TaskScheduler,
    deferred_dispatches: DeferredDispatchMap,
    pending_pause_cancels: PendingPauseCancelMap,
    pending_idle_queue_retries: PendingIdleQueueRetrySet,
    inflight_reclaims: crate::subsession_lifecycle::WorkspaceReclaimLocks,
    dispatch_locks: WorkspaceDispatchLocks,
    transport: AgentTransport,
    config: StateLedgerConfig,
}

impl StateLedgerHandler {
    fn schedule_idle_queue_retry(&self, ws_id: String) {
        let inserted = self
            .pending_idle_queue_retries
            .lock()
            .is_ok_and(|mut set| set.insert(ws_id.clone()));
        if !inserted {
            return;
        }
        let slot_guard = RetrySlotGuard {
            set: self.pending_idle_queue_retries.clone(),
            ws_id: ws_id.clone(),
        };
        let repo_handle = self.repo_handle.clone();
        let git_handle = self.git_handle.clone();
        let dispatch_locks = self.dispatch_locks.clone();
        let transport = self.transport.clone();
        let advertise_url = self.config.control_advertise_url.clone();
        let _ = self.tasks.spawn(move |app_cancel| {
            Box::pin(async move {
                let _guard = slot_guard;
                const IDLE_QUEUE_RETRY_BACKOFF_MS: [u64; 5] = [1000, 2000, 4000, 8000, 15000];
                for backoff_ms in IDLE_QUEUE_RETRY_BACKOFF_MS {
                    tokio::select! {
                        _ = app_cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                    }
                    let should_retry = if let Ok(lease) = repo_handle.acquire() {
                        if lease
                            .get_workspace(&ws_id)
                            .await
                            .is_ok_and(|ws| ws.status == WorkspaceStatus::Idle)
                        {
                            let mut items =
                                lease.list_workspace_items(&ws_id).await.unwrap_or_default();
                            let has_single_turn_idle = items.iter().any(|it| {
                                it.is_blocking_serial_dispatch()
                                    && it.status == TaskItemStatus::SessionIdle
                                    && !it.is_multiturn_acp()
                            });
                            if has_single_turn_idle
                                && lease
                                    .heal_orphaned_single_turn_session_idle_items(&ws_id)
                                    .await
                                    .unwrap_or(0)
                                    > 0
                            {
                                items =
                                    lease.list_workspace_items(&ws_id).await.unwrap_or_default();
                            }
                            !items.into_iter().any(|it| it.is_blocking_serial_dispatch())
                                && !lease.is_workspace_post_turn_closure_in_flight(&ws_id)
                                && lease
                                    .get_blocking_review_cycle(&ws_id)
                                    .await
                                    .ok()
                                    .flatten()
                                    .is_none()
                                && lease
                                    .has_workspace_queued_turns(&ws_id, false, true)
                                    .await
                                    .unwrap_or(false)
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if !should_retry {
                        break;
                    }
                    let attempt_res = Box::pin(dispatch_next_runnable_item_inner(
                        &repo_handle,
                        git_handle.as_ref(),
                        &dispatch_locks,
                        &transport,
                        advertise_url.as_deref(),
                        &ws_id,
                        None,
                        false,
                    ))
                    .await;
                    if !matches!(attempt_res, Ok(DispatchAttempt::Busy)) {
                        break;
                    }
                }
                Ok(())
            })
        });
    }
    fn enqueue_deferred_dispatch(&self, workspace_id: &str, item_id: String) {
        enqueue_deferred_dispatch_map(&self.deferred_dispatches, workspace_id, item_id, false);
    }

    fn pop_deferred_dispatch(&self, workspace_id: &str) -> Option<String> {
        let mut guard = self.deferred_dispatches.lock().ok()?;
        let item_id = guard.get_mut(workspace_id)?.pop_front();
        if guard.get(workspace_id).is_some_and(VecDeque::is_empty) {
            guard.remove(workspace_id);
        }
        item_id
    }

    fn clear_deferred_dispatches(&self, workspace_id: &str) {
        if let Ok(mut guard) = self.deferred_dispatches.lock() {
            guard.remove(workspace_id);
        }
    }

    async fn handle_workspaces_create(
        &self,
        ctx: &HandlerContext,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceCreateMsg>(&message)?;
        let assigned_node = msg.req.assigned_node_id.clone();
        let seed_files = msg.req.seed_files.clone();
        let res = lease
            .create_workspace(msg.req.clone(), msg.idempotency_key.as_deref())
            .await;
        match res {
            Ok((mut ws, created)) => {
                if created {
                    if let GitRepoSource::BuiltinManaged { ref base_ref } = ws.git_source {
                        let Some(ref gh) = self.git_handle else {
                            let _ = lease.delete_workspace(&ws.workspace_id).await;
                            return reply_result::<serde_json::Value>(Err(
                                TaskFlowError::Internal("builtin-git service unavailable".into()),
                            ));
                        };
                        let gl = match gh.acquire() {
                            Ok(g) => g,
                            Err(err) => {
                                let _ = lease.delete_workspace(&ws.workspace_id).await;
                                return reply_result::<serde_json::Value>(Err(
                                    TaskFlowError::Internal(format!(
                                        "builtin-git acquire failed: {err}"
                                    )),
                                ));
                            }
                        };
                        if let Err(err) =
                            gl.ensure_repo_with_branch(&ws.workspace_id, base_ref).await
                        {
                            let _ = lease.delete_workspace(&ws.workspace_id).await;
                            return reply_result::<serde_json::Value>(Err(err));
                        }
                        if !seed_files.is_empty() {
                            let commit_msg = format!(
                                "init workspace {} with {} supplemental file(s)",
                                ws.workspace_id,
                                seed_files.len()
                            );
                            match gl
                                .commit_workspace_files(
                                    &ws.workspace_id,
                                    base_ref,
                                    None,
                                    0,
                                    1,
                                    &ws.common_goal,
                                    &ws.retention_policy,
                                    &seed_files,
                                    &[],
                                    &commit_msg,
                                )
                                .await
                            {
                                Ok(out) => {
                                    match lease
                                        .record_control_context_commit(
                                            &ws.workspace_id,
                                            0,
                                            out.context_revision,
                                            &out.git_branch,
                                            &out.commit_sha,
                                            &out.context_digest_sha256,
                                            CommitReason::Init,
                                        )
                                        .await
                                    {
                                        Ok(updated) => ws = updated,
                                        Err(err) => {
                                            let _ = gl.delete_repo(&ws.workspace_id).await;
                                            let _ = lease.delete_workspace(&ws.workspace_id).await;
                                            return reply_result::<serde_json::Value>(Err(err));
                                        }
                                    }
                                }
                                Err(err) => {
                                    let _ = gl.delete_repo(&ws.workspace_id).await;
                                    let _ = lease.delete_workspace(&ws.workspace_id).await;
                                    return reply_result::<serde_json::Value>(Err(err));
                                }
                            }
                        }
                    }
                    if let Some(target_node) = assigned_node {
                        let _ = ctx.event_hub.command(
                            MIGRATION_EXECUTE,
                            Destination::Component(ComponentRef::module("migration-orchestrator")),
                            MigrationExecuteMsg {
                                workspace_id: ws.workspace_id.clone(),
                                req: MigrateWorkspaceRequest {
                                    target_node_id: Some(target_node),
                                    mode: MigrationMode::LiveCheckpoint,
                                    operator: "system".into(),
                                    reason: "initial dispatch on create".into(),
                                    force_takeover: false,
                                },
                                preferred_item_id: None,
                            },
                            MessageOptions {
                                lane_key: Some(ws.workspace_id.clone()),
                                ..Default::default()
                            },
                        );
                    } else {
                        let _ = ctx.event_hub.publish(
                            WORKSPACE_SCHEDULABLE,
                            Destination::Broadcast,
                            WorkspaceSchedulableEvent {
                                workspace_id: ws.workspace_id.clone(),
                            },
                            MessageOptions::default(),
                            PublishPolicy::DropNewest,
                        );
                    }
                }
                reply_result(Ok(ws))
            }
            Err(e) => reply_result::<serde_json::Value>(Err(e)),
        }
    }

    async fn handle_workspaces_context_mutate(
        &self,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceContextMutateMsg>(&message)?;
        let ws = match lease.get_workspace(&msg.workspace_id).await {
            Ok(w) => w,
            Err(e) => return reply_result::<serde_json::Value>(Err(e)),
        };
        let base_ref = match &ws.git_source {
            GitRepoSource::BuiltinManaged { base_ref } => base_ref.clone(),
            GitRepoSource::External { .. } => {
                return reply_result::<serde_json::Value>(Err(TaskFlowError::InvalidRequest(
                    "supplemental context files can only be managed for BUILTIN_MANAGED workspaces"
                        .into(),
                )));
            }
        };
        if ws.assigned_node_id.is_some() || ws.status == WorkspaceStatus::Migrating {
            return reply_result::<serde_json::Value>(Err(TaskFlowError::Conflict(format!(
                "workspace {} is bound or migrating; unbind before editing supplemental context files",
                ws.workspace_id
            ))));
        }
        let Some(ref gh) = self.git_handle else {
            return reply_result::<serde_json::Value>(Err(TaskFlowError::Internal(
                "builtin-git service unavailable".into(),
            )));
        };
        let gl = match gh.acquire() {
            Ok(g) => g,
            Err(e) => {
                return reply_result::<serde_json::Value>(Err(TaskFlowError::Internal(
                    e.to_string(),
                )));
            }
        };
        let target_branch = lease
            .list_workspace_states(&ws.workspace_id)
            .await
            .ok()
            .and_then(|states| states.into_iter().next())
            .map(|s| s.git_branch)
            .filter(|b| !b.is_empty())
            .unwrap_or(base_ref);
        let mut ws = ws;
        let new_rev = ws.context_revision + 1;
        let prev_oid = ws.head_commit_sha.clone();
        let out = match gl
            .commit_workspace_files(
                &ws.workspace_id,
                &target_branch,
                prev_oid.as_deref(),
                ws.current_epoch,
                new_rev,
                &ws.common_goal,
                &ws.retention_policy,
                &msg.upserts,
                &msg.deletes,
                &msg.message,
            )
            .await
        {
            Ok(o) => o,
            Err(TaskFlowError::Conflict(ref err_msg))
                if err_msg.contains("concurrent branch advance") =>
            {
                match reconcile_orphan_builtin_git_head_if_needed(
                    &lease,
                    &gl,
                    &ws,
                    Some(&target_branch),
                    ReconcileTrigger::ReattachOrOffline,
                )
                .await
                {
                    Ok(Some(reconciled_ws)) => {
                        ws = reconciled_ws;
                        let retry_rev = ws.context_revision + 1;
                        let retry_prev = ws.head_commit_sha.clone();
                        match gl
                            .commit_workspace_files(
                                &ws.workspace_id,
                                &target_branch,
                                retry_prev.as_deref(),
                                ws.current_epoch,
                                retry_rev,
                                &ws.common_goal,
                                &ws.retention_policy,
                                &msg.upserts,
                                &msg.deletes,
                                &msg.message,
                            )
                            .await
                        {
                            Ok(o) => o,
                            Err(e) => return reply_result::<serde_json::Value>(Err(e)),
                        }
                    }
                    Ok(None) => {
                        return reply_result::<serde_json::Value>(Err(TaskFlowError::Conflict(
                            err_msg.clone(),
                        )));
                    }
                    Err(e) => return reply_result::<serde_json::Value>(Err(e)),
                }
            }
            Err(e) => return reply_result::<serde_json::Value>(Err(e)),
        };
        let reason = if ws.head_commit_sha.is_none() {
            CommitReason::Init
        } else {
            CommitReason::PeriodicSafepoint
        };
        let updated = lease
            .record_control_context_commit(
                &ws.workspace_id,
                ws.current_epoch,
                out.context_revision,
                &out.git_branch,
                &out.commit_sha,
                &out.context_digest_sha256,
                reason,
            )
            .await;
        if updated.is_err() {
            let _ = gl
                .rollback_branch_ref_if_matches(
                    &ws.workspace_id,
                    &out.git_branch,
                    &out.commit_sha,
                    out.parent_commit_sha.as_deref(),
                )
                .await;
        } else {
            let repo_handle = self.repo_handle.clone();
            let git_handle = self.git_handle.clone();
            let transport = self.transport.clone();
            let up_ws_id = ws.workspace_id.clone();
            tokio::spawn(async move {
                if let Ok(lease) = repo_handle.acquire() {
                    Box::pin(crate::shared_context_sync::on_upstream_workspace_committed(
                        &lease,
                        git_handle.as_ref(),
                        &transport,
                        &up_ws_id,
                    ))
                    .await;
                }
            });
        }
        reply_result(updated)
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_start_or_resume_workspace_rpc(
        &self,
        lease: &ServiceLease<TaskFlowRepo>,
        ws_before_status: WorkspaceStatus,
        updated: taskflow_proto::Workspace,
        node_id: &str,
        ep: &str,
        effective_adv: Option<&str>,
        repo_url: String,
        base_ref: String,
        scoped_tok: Option<String>,
        rpc_req: AgentWorkspaceActionRequest,
        action: WorkspaceAction,
        preferred_item_id: Option<&str>,
        start_rollback_items: &[TaskItemRollbackSnapshot],
    ) -> FrameworkResult<HandlerReply> {
        let ws_id = updated.workspace_id.clone();
        let advertise_url = self.config.control_advertise_url.clone();
        if let Ok(mut cancels) = self.pending_pause_cancels.lock()
            && let Some(prev_cancel) = cancels.remove(&ws_id)
        {
            let _ = prev_cancel.send(true);
        }
        let action_path = format!("/agent/v1/workspaces/{ws_id}/action");
        match self
            .transport
            .post_json(
                node_id,
                &action_path,
                &rpc_req,
                Some(Duration::from_secs(95)),
            )
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                if ws_before_status == WorkspaceStatus::Paused
                    || updated.governance_policy_revision > 0
                {
                    let _ = crate::control_http::push_workspace_metadata_sync(
                        lease,
                        &self.transport,
                        &ws_id,
                    )
                    .await;
                }
                let freshness = Box::pin(
                    crate::shared_context_sync::ensure_workspace_freshness_before_turn(
                        lease,
                        self.git_handle.as_ref(),
                        &self.transport,
                        &ws_id,
                    ),
                )
                .await;
                if let Some(ref blocked) = freshness.blocked_reason {
                    let err_msg = format!("pre-turn freshness barrier blocked: {blocked}");
                    tracing::warn!(
                        workspace_id = %ws_id,
                        action = ?action,
                        blocked_reason = %blocked,
                        "manual start/resume blocked by pre-turn freshness barrier; rolling back"
                    );
                    let _ = lease
                        .rollback_workspace_start_action(
                            &ws_id,
                            ws_before_status,
                            Some(node_id),
                            Some(updated.current_epoch),
                            updated.instance_token.as_deref(),
                            &err_msg,
                            start_rollback_items,
                        )
                        .await;
                    return reply_result::<taskflow_proto::Workspace>(Err(
                        TaskFlowError::Conflict(err_msg),
                    ));
                }
                if !freshness.warnings.is_empty() {
                    tracing::warn!(
                        workspace_id = %ws_id,
                        action = ?action,
                        warnings = ?freshness.warnings,
                        "manual start/resume pre-turn freshness barrier completed with warnings"
                    );
                }
                match Box::pin(dispatch_next_runnable_item_unlocked_with_freshness(
                    &self.repo_handle,
                    self.git_handle.as_ref(),
                    &self.transport,
                    advertise_url.as_deref(),
                    &ws_id,
                    preferred_item_id,
                    false,
                    Some(freshness),
                ))
                .await
                {
                    Ok(DispatchAttempt::Dispatched | DispatchAttempt::Busy) => {}
                    Ok(DispatchAttempt::IdleOrSkipped) => {
                        let _ = lease
                            .reconcile_idle_if_no_active_items(
                                &ws_id,
                                node_id,
                                updated.current_epoch,
                                updated.instance_token.as_deref(),
                            )
                            .await;
                    }
                    Err(err) => {
                        let _ = lease
                            .rollback_workspace_start_action(
                                &ws_id,
                                ws_before_status,
                                Some(node_id),
                                Some(updated.current_epoch),
                                updated.instance_token.as_deref(),
                                &err.to_string(),
                                start_rollback_items,
                            )
                            .await;
                        return reply_result::<taskflow_proto::Workspace>(Err(err));
                    }
                }
            }
            Ok(resp) if resp.status().as_u16() == 404 => {
                if let Err(err) = Box::pin(reactivate_fenced_workspace_with_rollback(
                    &self.repo_handle,
                    self.git_handle.as_ref(),
                    &self.transport,
                    effective_adv,
                    ep,
                    &ws_id,
                    node_id,
                    updated.current_epoch,
                    updated.instance_token.as_deref(),
                    repo_url,
                    base_ref,
                    scoped_tok,
                    preferred_item_id,
                    Some((ws_before_status, start_rollback_items)),
                ))
                .await
                {
                    return reply_result::<taskflow_proto::Workspace>(Err(err));
                }
                if preferred_item_id.is_none()
                    && lease
                        .has_workspace_queued_turns(&ws_id, false, false)
                        .await
                        .unwrap_or(false)
                {
                    let _ = Box::pin(dispatch_next_runnable_item_unlocked(
                        &self.repo_handle,
                        self.git_handle.as_ref(),
                        &self.transport,
                        advertise_url.as_deref(),
                        &ws_id,
                        None,
                        false,
                    ))
                    .await;
                }
            }
            Ok(resp) => {
                let st = resp.status();
                let body = resp.text().await.unwrap_or_default();
                let err_msg = format!("node {node_id} {action_path} returned {st}: {body}");
                let (decoded_err, stored_err) =
                    decode_agent_http_error_with_storage_msg(node_id, st, &body, err_msg.clone());
                tracing::warn!(
                    workspace_id = %ws_id,
                    action = ?action,
                    error = %err_msg,
                    "agent workspace start/resume action failed"
                );
                let _ = lease
                    .rollback_workspace_start_action(
                        &ws_id,
                        ws_before_status,
                        Some(node_id),
                        Some(updated.current_epoch),
                        updated.instance_token.as_deref(),
                        &stored_err,
                        start_rollback_items,
                    )
                    .await;
                return reply_result::<taskflow_proto::Workspace>(Err(decoded_err));
            }
            Err(e) => {
                let err_msg = format!("node {node_id} {action_path}: {e}");
                tracing::warn!(
                    workspace_id = %ws_id,
                    action = ?action,
                    error = %err_msg,
                    "agent workspace start/resume action failed"
                );
                let _ = lease
                    .rollback_workspace_start_action(
                        &ws_id,
                        ws_before_status,
                        Some(node_id),
                        Some(updated.current_epoch),
                        updated.instance_token.as_deref(),
                        &err_msg,
                        start_rollback_items,
                    )
                    .await;
                return reply_result::<taskflow_proto::Workspace>(Err(TaskFlowError::Conflict(
                    err_msg,
                )));
            }
        }
        let latest = lease.get_workspace(&ws_id).await.unwrap_or(updated);
        reply_result(Ok(latest))
    }

    async fn handle_workspaces_action(
        &self,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceActionMsg>(&message)?;
        let _dispatch_guard = if matches!(
            msg.req.action,
            WorkspaceAction::Start | WorkspaceAction::Resume
        ) {
            Some(
                lease
                    .acquire_workspace_dispatch_lock(&msg.workspace_id)
                    .await,
            )
        } else {
            None
        };
        let ws_before = match lease.get_workspace(&msg.workspace_id).await {
            Ok(w) => w,
            Err(e) => return reply_result::<serde_json::Value>(Err(e)),
        };
        let mut start_rollback_items: Vec<TaskItemRollbackSnapshot> = Vec::new();
        if matches!(
            msg.req.action,
            WorkspaceAction::Start | WorkspaceAction::Resume
        ) {
            if let Some(expected_ver) = msg.req.expected_version
                && ws_before.version != expected_ver
            {
                return reply_result::<taskflow_proto::Workspace>(Err(TaskFlowError::Conflict(
                    format!(
                        "optimistic lock mismatch for {}: expected {}, actual {}",
                        msg.workspace_id, expected_ver, ws_before.version
                    ),
                )));
            }
            if !ws_before.portability_pending_creds.is_empty() {
                let pending_list = ws_before
                    .portability_pending_creds
                    .iter()
                    .map(|c| {
                        if c.source_label.is_empty() {
                            format!("{} ({})", c.dep_key, c.usage_site)
                        } else {
                            format!("{} ({})", c.source_label, c.usage_site)
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                return reply_result::<taskflow_proto::Workspace>(Err(TaskFlowError::Conflict(
                    format!(
                        "workspace '{}' has unresolved portability credentials and cannot be started/resumed: {pending_list}",
                        msg.workspace_id
                    ),
                )));
            }
            if let Some(ref node_id) = ws_before.assigned_node_id {
                match lease
                    .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
                    .await
                {
                    Ok(Some(_)) => {
                        return reply_result::<taskflow_proto::Workspace>(Err(
                            TaskFlowError::NodeBusy(format!(
                                "node {node_id} is upgrading; please retry shortly"
                            )),
                        ));
                    }
                    Ok(None) => {}
                    Err(e) => {
                        return reply_result::<taskflow_proto::Workspace>(Err(e));
                    }
                }
                if let Ok(node_view) = lease.get_node(node_id).await
                    && !taskflow_proto::is_sim_endpoint(&node_view.node.endpoint)
                    && !self
                        .transport
                        .is_node_schedulable_transport(&node_view.node)
                        .await
                {
                    return reply_result::<taskflow_proto::Workspace>(Err(
                        TaskFlowError::NodeNotSchedulable(format!(
                            "node {node_id} reverse tunnel is offline; please wait for reconnection"
                        )),
                    ));
                }
            }
            if ws_before.status == WorkspaceStatus::Active
                && let Some(ref node_id) = ws_before.assigned_node_id
            {
                let items_opt = lease.list_workspace_items(&msg.workspace_id).await.ok();
                let mut has_active_item = items_opt
                    .as_ref()
                    .is_none_or(|items| items.iter().any(|it| it.is_blocking_serial_dispatch()));
                let has_single_turn_idle = items_opt.as_ref().is_some_and(|items| {
                    items.iter().any(|it| {
                        it.is_blocking_serial_dispatch()
                            && it.status == taskflow_proto::TaskItemStatus::SessionIdle
                            && !it.is_multiturn_acp()
                    })
                });
                if has_single_turn_idle
                    && lease
                        .heal_orphaned_single_turn_session_idle_items(&msg.workspace_id)
                        .await
                        .unwrap_or(0)
                        > 0
                {
                    has_active_item = lease
                        .list_workspace_items(&msg.workspace_id)
                        .await
                        .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
                        .unwrap_or(true);
                }
                if has_active_item {
                    return reply_result(Ok(ws_before));
                }
                match Box::pin(dispatch_next_runnable_item_unlocked(
                    &self.repo_handle,
                    self.git_handle.as_ref(),
                    &self.transport,
                    self.config.control_advertise_url.as_deref(),
                    &msg.workspace_id,
                    msg.preferred_item_id.as_deref(),
                    false,
                ))
                .await
                {
                    Ok(DispatchAttempt::Dispatched | DispatchAttempt::Busy) => {}
                    Ok(DispatchAttempt::IdleOrSkipped) => {
                        let _ = lease
                            .reconcile_idle_if_no_active_items(
                                &msg.workspace_id,
                                node_id,
                                ws_before.current_epoch,
                                ws_before.instance_token.as_deref(),
                            )
                            .await;
                    }
                    Err(err) => {
                        return reply_result::<taskflow_proto::Workspace>(Err(err));
                    }
                }
                let latest = lease
                    .get_workspace(&msg.workspace_id)
                    .await
                    .unwrap_or(ws_before);
                return reply_result(Ok(latest));
            }
            if matches!(
                ws_before.status,
                WorkspaceStatus::Blocked | WorkspaceStatus::Paused
            ) && let Ok(items) = lease.list_workspace_items(&msg.workspace_id).await
            {
                start_rollback_items = items
                    .into_iter()
                    .filter(|it| {
                        matches!(
                            it.status,
                            TaskItemStatus::Failed
                                | TaskItemStatus::Paused
                                | TaskItemStatus::Running
                                | TaskItemStatus::AwaitingInput
                                | TaskItemStatus::SessionIdle
                        )
                    })
                    .map(|it| TaskItemRollbackSnapshot {
                        item_id: it.item_id,
                        status: it.status,
                        last_error: it.last_error,
                        completed_at: it.completed_at,
                    })
                    .collect();
            }
        }
        let mut pause_quiesce_guard = if msg.req.action == WorkspaceAction::Pause {
            ws_before
                .assigned_node_id
                .as_deref()
                .map(|node_id| lease.enter_workspace_pause_quiescing(node_id, &msg.workspace_id))
        } else {
            None
        };
        let updated = match lease
            .apply_workspace_action(
                &msg.workspace_id,
                msg.req.action,
                msg.req.expected_version,
                None,
            )
            .await
        {
            Ok(w) => w,
            Err(e) => return reply_result::<serde_json::Value>(Err(e)),
        };

        if updated.status != WorkspaceStatus::Completed {
            if let Some(ref node_id) = ws_before.assigned_node_id {
                if let Ok(node_view) = lease.get_node(node_id).await {
                    let ep = node_view
                        .node
                        .endpoint
                        .trim()
                        .trim_end_matches('/')
                        .to_string();
                    if !taskflow_proto::is_sim_endpoint(&ep)
                        && node_view.node.health_status != NodeHealthStatus::Unreachable
                    {
                        let effective_adv = self
                            .transport
                            .resolve_control_base_for_node(
                                self.config.control_advertise_url.as_deref(),
                                node_id,
                            )
                            .await;
                        let (repo_url, base_ref, raw_tok) = resolve_git_activation_source_async(
                            self.git_handle.as_ref(),
                            &updated.git_source,
                            &updated.workspace_id,
                            node_id,
                            updated.current_epoch,
                            effective_adv.as_deref(),
                        )
                        .await;
                        let scoped_tok = crate::resource_sync::resolve_external_git_token(
                            &lease,
                            &updated.git_source,
                            raw_tok,
                        )
                        .await;
                        let resolved_pds = if msg.req.action == WorkspaceAction::Pause {
                            crate::resource_sync::resolve_workspace_pds_for_agent(
                                &lease,
                                updated.process_data_store.as_ref(),
                            )
                            .await
                        } else {
                            None
                        };
                        let rpc_req = AgentWorkspaceActionRequest {
                            epoch: updated.current_epoch,
                            instance_token: updated.instance_token.clone().unwrap_or_default(),
                            action: msg.req.action,
                            retention_policy: Some(updated.retention_policy.clone()),
                            git_repo_url: (!repo_url.is_empty()).then_some(repo_url.clone()),
                            scoped_git_token: scoped_tok.clone(),
                            process_data_store: resolved_pds,
                            action_version: Some(updated.version),
                            keep_workspace_active: false,
                            expected_item_id: None,
                        };
                        let ws_id = updated.workspace_id.clone();
                        let action = msg.req.action;
                        let preferred_item_id = msg.preferred_item_id.clone();

                        if matches!(action, WorkspaceAction::Start | WorkspaceAction::Resume) {
                            return Box::pin(self.execute_start_or_resume_workspace_rpc(
                                &lease,
                                ws_before.status,
                                updated,
                                node_id,
                                &ep,
                                effective_adv.as_deref(),
                                repo_url,
                                base_ref,
                                scoped_tok,
                                rpc_req,
                                action,
                                preferred_item_id.as_deref(),
                                &start_rollback_items,
                            ))
                            .await;
                        }

                        let transport = self.transport.clone();
                        let target_node_id = node_id.clone();
                        let repo_handle = self.repo_handle.clone();
                        let dispatch_locks = self.dispatch_locks.clone();
                        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
                        if let Ok(mut cancels) = self.pending_pause_cancels.lock()
                            && let Some(prev_cancel) = cancels.insert(ws_id.clone(), cancel_tx)
                        {
                            let _ = prev_cancel.send(true);
                        }
                        let pause_quiesce_guard = pause_quiesce_guard.take().unwrap_or_else(|| {
                            lease.enter_workspace_pause_quiescing(node_id, &ws_id)
                        });
                        let _ = self.tasks.spawn(move |_cancel| Box::pin(async move {
                                    let _pause_quiesce_guard = pause_quiesce_guard;
                                    if *cancel_rx.borrow() {
                                        return Ok(());
                                    }
                                    {
                                        // Wait for any in-flight item dispatch to finish sending /items/execute, then release
                                        // BEFORE sending Agent Pause RPC (Agent Pause calls back into StateLedger via
                                        // STATE_COMMIT, whereas Resume acquires dispatch_locks inside StateLedger — holding
                                        // _dispatch_guard across the Pause HTTP call would risk an AB-BA deadlock).
                                        let _dispatch_guard = acquire_repo_dispatch_lock(
                                            &repo_handle,
                                            &dispatch_locks,
                                            &ws_id,
                                        )
                                        .await;
                                    }
                                    if *cancel_rx.borrow() {
                                        return Ok(());
                                    }
                                    if let Ok(lease) = repo_handle.acquire()
                                        && let Ok(cur_ws) = lease.get_workspace(&ws_id).await
                                        && (cur_ws.status != WorkspaceStatus::Paused
                                            || cur_ws.current_epoch != rpc_req.epoch
                                            || cur_ws.instance_token.as_deref()
                                                != Some(rpc_req.instance_token.as_str()))
                                    {
                                        return Ok(());
                                    }
                                    let action_path = format!("/agent/v1/workspaces/{ws_id}/action");
                                    match transport
                                        .post_json(
                                            &target_node_id,
                                            &action_path,
                                            &rpc_req,
                                            Some(Duration::from_secs(95)),
                                        )
                                        .await
                                    {
                                        Ok(resp) if resp.status().is_success() => {}
                                        Ok(resp) => {
                                            let st = resp.status();
                                            let body = resp.text().await.unwrap_or_default();
                                            tracing::warn!(
                                                workspace_id = %ws_id,
                                                action = ?action,
                                                error = %format!("node {target_node_id} {action_path} returned {st}: {body}"),
                                                "async agent workspace action failed"
                                            );
                                        }
                                        Err(e) => {
                                            tracing::warn!(
                                                workspace_id = %ws_id,
                                                action = ?action,
                                                error = %format!("node {target_node_id} {action_path}: {e}"),
                                                "async agent workspace action failed"
                                            );
                                        }
                                    }
                                    Ok(())
                                }));
                    }
                }
            }
        }
        reply_result(Ok(updated))
    }

    async fn handle_items_action(
        &self,
        ctx: &HandlerContext,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<TaskItemActionMsg>(&message)?;
        let target_ws_id = lease
            .get_task_item(&msg.item_id)
            .await
            .ok()
            .map(|it| it.workspace_id);
        let _dispatch_guard = if let Some(ref ws_id) = target_ws_id {
            match tokio::time::timeout(
                Duration::from_secs(8),
                lease.acquire_workspace_dispatch_lock(ws_id),
            )
            .await
            {
                Ok(guard) => Some(guard),
                Err(_) => {
                    return reply_result::<taskflow_proto::TaskItem>(Err(TaskFlowError::Conflict(
                        format!("workspace {ws_id} dispatch is busy; please retry shortly"),
                    )));
                }
            }
        } else {
            None
        };

        let item_before = lease.get_task_item(&msg.item_id).await.ok();
        let ws_before = if let Some(ref it) = item_before {
            lease.get_workspace(&it.workspace_id).await.ok()
        } else {
            None
        };

        if let Some(ref ws) = ws_before
            && ws.status == WorkspaceStatus::Migrating
        {
            return reply_result::<taskflow_proto::TaskItem>(Err(TaskFlowError::Conflict(
                format!(
                    "cannot apply item action {:?} while workspace {} is MIGRATING",
                    msg.req.action, ws.workspace_id
                ),
            )));
        }

        if let Some(ref ws) = ws_before
            && ws.status == WorkspaceStatus::Paused
            && matches!(
                msg.req.action,
                TaskItemAction::Start | TaskItemAction::Resume | TaskItemAction::Retry
            )
        {
            return reply_result::<taskflow_proto::TaskItem>(Err(TaskFlowError::Conflict(
                format!(
                    "cannot apply item action {:?} while workspace {} is PAUSED; resume workspace first",
                    msg.req.action, ws.workspace_id
                ),
            )));
        }

        if matches!(
            msg.req.action,
            TaskItemAction::Start | TaskItemAction::Resume | TaskItemAction::Retry
        ) && let Some(ref node_id) = ws_before.as_ref().and_then(|w| w.assigned_node_id.as_ref())
        {
            match lease
                .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
                .await
            {
                Ok(Some(_)) => {
                    return reply_result::<taskflow_proto::TaskItem>(Err(TaskFlowError::NodeBusy(
                        format!("node {node_id} is upgrading; please retry shortly"),
                    )));
                }
                Ok(None) => {}
                Err(e) => {
                    return reply_result::<taskflow_proto::TaskItem>(Err(e));
                }
            }
        }

        if matches!(
            msg.req.action,
            TaskItemAction::Start | TaskItemAction::Resume
        ) && let Some(ref it) = item_before
            && it.status == TaskItemStatus::Running
            && let Some(ref ws) = ws_before
            && ws.status == WorkspaceStatus::Active
            && ws.active_item_id.as_deref() == Some(it.item_id.as_str())
            && let Some(ref node_id) = ws.assigned_node_id
        {
            let schedulable = match lease.get_node(node_id).await {
                Ok(nv) => {
                    nv.node.health_status != NodeHealthStatus::Unreachable
                        && self.transport.is_node_schedulable_transport(&nv.node).await
                }
                Err(e) => {
                    return reply_result::<taskflow_proto::TaskItem>(Err(e));
                }
            };
            if schedulable {
                return reply_result(Ok(it.clone()));
            }
            return reply_result::<taskflow_proto::TaskItem>(Err(
                TaskFlowError::NodeNotSchedulable(format!(
                    "node {node_id} is unreachable or tunnel offline; running item {} is not schedulable",
                    it.item_id
                )),
            ));
        }

        let was_blocking_item = item_before
            .as_ref()
            .is_some_and(|it| it.is_blocking_serial_dispatch());
        let should_stop_agent_run = was_blocking_item
            && matches!(msg.req.action, TaskItemAction::Pause | TaskItemAction::Skip);

        if should_stop_agent_run
            && let Some(ref ws) = ws_before
            && matches!(
                ws.status,
                WorkspaceStatus::Active
                    | WorkspaceStatus::AwaitingInput
                    | WorkspaceStatus::Idle
                    | WorkspaceStatus::Blocked
                    | WorkspaceStatus::Completed
            )
            && let Some(ref node_id) = ws.assigned_node_id
            && let Ok(node_view) = lease.get_node(node_id).await
            && !taskflow_proto::is_sim_endpoint(&node_view.node.endpoint)
        {
            match lease
                .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
                .await
            {
                Ok(Some(_)) => {
                    return reply_result::<taskflow_proto::TaskItem>(Err(TaskFlowError::NodeBusy(
                        format!("node {node_id} is upgrading; please retry shortly"),
                    )));
                }
                Ok(None) => {}
                Err(e) => {
                    return reply_result::<taskflow_proto::TaskItem>(Err(e));
                }
            }
            if node_view.node.health_status == NodeHealthStatus::Unreachable
                || !self
                    .transport
                    .is_node_schedulable_transport(&node_view.node)
                    .await
            {
                return reply_result::<taskflow_proto::TaskItem>(Err(
                    TaskFlowError::NodeNotSchedulable(format!(
                        "node {node_id} is unreachable or tunnel offline; cannot stop running item {}",
                        msg.item_id
                    )),
                ));
            }

            let rpc_req = AgentWorkspaceActionRequest {
                epoch: ws.current_epoch,
                instance_token: ws.instance_token.clone().unwrap_or_default(),
                action: WorkspaceAction::Pause,
                retention_policy: None,
                git_repo_url: None,
                scoped_git_token: None,
                process_data_store: None,
                action_version: None,
                keep_workspace_active: true,
                expected_item_id: Some(msg.item_id.clone()),
            };
            let action_path = format!("/agent/v1/workspaces/{}/action", ws.workspace_id);
            let rpc_res = self
                .transport
                .post_json(
                    node_id,
                    &action_path,
                    &rpc_req,
                    Some(Duration::from_secs(12)),
                )
                .await;
            match rpc_res {
                Ok(resp) if resp.status().is_success() => {}
                Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => {
                    tracing::warn!(
                        workspace_id = %ws.workspace_id,
                        item_id = %msg.item_id,
                        "agent workspace not hosted during pre-DB stop; proceeding"
                    );
                }
                Ok(resp) if resp.status() == reqwest::StatusCode::CONFLICT => {
                    let st = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    let lower = body.to_ascii_lowercase();
                    if lower.contains("epoch")
                        || lower.contains("fenced")
                        || lower.contains("not hosted")
                    {
                        tracing::warn!(
                            workspace_id = %ws.workspace_id,
                            item_id = %msg.item_id,
                            status = %st,
                            body = %body,
                            "agent reported stale/not-hosted conflict during pre-DB stop; proceeding"
                        );
                    } else {
                        return reply_result::<taskflow_proto::TaskItem>(Err(
                            TaskFlowError::Conflict(format!(
                                "node {node_id} refused item stop ({st}): {body}"
                            )),
                        ));
                    }
                }
                Ok(resp) => {
                    let st = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    return reply_result::<taskflow_proto::TaskItem>(Err(TaskFlowError::Conflict(
                        format!(
                            "failed to stop running item {} on node {node_id}: {st}: {body}",
                            msg.item_id
                        ),
                    )));
                }
                Err(e) => {
                    return reply_result::<taskflow_proto::TaskItem>(Err(TaskFlowError::Conflict(
                        format!(
                            "failed to stop running item {} on node {node_id}: {e}",
                            msg.item_id
                        ),
                    )));
                }
            }
        }

        let mut res = lease
            .apply_task_item_action(&msg.item_id, msg.req.action, msg.req.reason.as_deref())
            .await;
        let mut follow_up_dispatch_ws: Option<(String, WorkspaceStatus, Option<String>, bool)> =
            None;
        let mut skip_reconcile_info: Option<(String, String, Option<String>)> = None;
        let mut schedulable_ws_id: Option<String> = None;
        if let Ok(ref item) = res {
            if msg.req.action == TaskItemAction::Skip {
                let note = msg
                    .req
                    .reason
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("main review/reclaim turn was skipped");
                let _ = lease
                    .fail_main_subsession_reclaim(&item.workspace_id, &item.item_id, note)
                    .await;
                let _ = crate::subsession_lifecycle::rollback_reviewing_managed_subsessions_for_review_item(
                    &lease,
                    &item.workspace_id,
                    &item.item_id,
                    Some(note),
                )
                .await;
                skip_reconcile_info = Some((
                    item.workspace_id.clone(),
                    item.item_id.clone(),
                    msg.req.reason.clone(),
                ));
            }
            if let Ok(mut ws) = lease.get_workspace(&item.workspace_id).await {
                if matches!(
                    msg.req.action,
                    TaskItemAction::Start | TaskItemAction::Resume | TaskItemAction::Retry
                ) {
                    if matches!(
                        ws.status,
                        WorkspaceStatus::Active
                            | WorkspaceStatus::AwaitingInput
                            | WorkspaceStatus::Idle
                            | WorkspaceStatus::Blocked
                    ) {
                        let mut items = lease
                            .list_workspace_items(&ws.workspace_id)
                            .await
                            .unwrap_or_default();
                        let has_single_turn_idle = items.iter().any(|it| {
                            it.is_blocking_serial_dispatch()
                                && it.status == TaskItemStatus::SessionIdle
                                && !it.is_multiturn_acp()
                        });
                        if has_single_turn_idle
                            && lease
                                .heal_orphaned_single_turn_session_idle_items(&ws.workspace_id)
                                .await
                                .unwrap_or(0)
                                > 0
                        {
                            items = lease
                                .list_workspace_items(&ws.workspace_id)
                                .await
                                .unwrap_or_default();
                            ws = lease.get_workspace(&ws.workspace_id).await.unwrap_or(ws);
                        }
                        let blocking_cycle = lease
                            .get_blocking_review_cycle(&ws.workspace_id)
                            .await
                            .ok()
                            .flatten();
                        let allowed_for_review = blocking_cycle.as_ref().is_some_and(|c| {
                            is_item_allowed_for_blocking_review_cycle(c, &item.item_id)
                        });
                        let review_blocking = blocking_cycle.is_some() && !allowed_for_review;
                        let busy_now = ws.status == WorkspaceStatus::AwaitingInput
                            || review_blocking
                            || lease.is_pre_checkpoint_settlement_in_flight(&ws.workspace_id)
                            || (!allowed_for_review
                                && lease
                                    .is_workspace_post_turn_closure_in_flight(&ws.workspace_id))
                            || items.into_iter().any(|it| it.is_blocking_serial_dispatch());
                        if busy_now {
                            self.enqueue_deferred_dispatch(&ws.workspace_id, item.item_id.clone());
                        } else {
                            follow_up_dispatch_ws = Some((
                                ws.workspace_id.clone(),
                                ws.status,
                                Some(item.item_id.clone()),
                                true,
                            ));
                        }
                    } else if ws.status == WorkspaceStatus::Unbound {
                        schedulable_ws_id = Some(ws.workspace_id);
                    }
                } else if msg.req.action == TaskItemAction::Skip {
                    if matches!(
                        ws.status,
                        WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Blocked
                    ) {
                        let mut deferred_pref = None;
                        let has_urgent_queued = lease
                            .has_workspace_queued_turns(&ws.workspace_id, true, true)
                            .await
                            .unwrap_or(false);
                        if !has_urgent_queued {
                            while let Some(cand) = self.pop_deferred_dispatch(&ws.workspace_id) {
                                if lease.get_task_item(&cand).await.is_ok_and(|it| {
                                    matches!(
                                        it.status,
                                        TaskItemStatus::Pending | TaskItemStatus::Ready
                                    )
                                }) {
                                    deferred_pref = Some(cand);
                                    break;
                                }
                            }
                        }
                        follow_up_dispatch_ws =
                            Some((ws.workspace_id.clone(), ws.status, deferred_pref, false));
                    } else if ws.status == WorkspaceStatus::Unbound {
                        schedulable_ws_id = Some(ws.workspace_id);
                    }
                }
            }
        }
        drop(_dispatch_guard);
        if let Some((ws_id, _ws_status, pref_opt, only_preferred)) = follow_up_dispatch_ws.clone()
            && skip_reconcile_info.is_none()
        {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let repo_handle = self.repo_handle.clone();
            let git_handle = self.git_handle.clone();
            let dispatch_locks = self.dispatch_locks.clone();
            let transport = self.transport.clone();
            let advertise_url = self.config.control_advertise_url.clone();
            let deferred_dispatches = self.deferred_dispatches.clone();
            let inflight_reclaims = self.inflight_reclaims.clone();
            let ws_id_bg = ws_id.clone();
            let pref_opt_bg = pref_opt.clone();
            if self
                .tasks
                .spawn(move |_cancel| {
                    Box::pin(async move {
                        let d_res = Box::pin(dispatch_next_runnable_item_inner(
                            &repo_handle,
                            git_handle.as_ref(),
                            &dispatch_locks,
                            &transport,
                            advertise_url.as_deref(),
                            &ws_id_bg,
                            pref_opt_bg.as_deref(),
                            only_preferred,
                        ))
                        .await;
                        if let Some(pref_id) = pref_opt_bg
                            && matches!(
                                d_res,
                                Ok(DispatchAttempt::Busy) | Err(TaskFlowError::Conflict(_))
                            )
                        {
                            enqueue_deferred_dispatch_map(
                                &deferred_dispatches,
                                &ws_id_bg,
                                pref_id,
                                false,
                            );
                        }
                        let should_trigger_sub_review =
                            matches!(d_res, Err(ref err) if !matches!(err, TaskFlowError::Conflict(_)));
                        let _ = tx.send(d_res);
                        if should_trigger_sub_review
                            && let Ok(bg_lease) = repo_handle.acquire()
                            && bg_lease
                                .list_pending_review_managed_subsessions(&ws_id_bg)
                                .await
                                .is_ok_and(|v| !v.is_empty())
                        {
                            Box::pin(
                                crate::subsession_lifecycle::trigger_main_review_for_managed_subsessions(
                                    &repo_handle,
                                    git_handle.as_ref(),
                                    &transport,
                                    advertise_url.as_deref(),
                                    &inflight_reclaims,
                                    &dispatch_locks,
                                    &ws_id_bg,
                                ),
                            )
                            .await;
                        }
                        Ok(())
                    })
                })
                .is_ok()
            {
                match tokio::time::timeout(Duration::from_secs(12), rx).await {
                    Ok(Ok(Ok(DispatchAttempt::Dispatched)))
                    | Ok(Ok(Ok(DispatchAttempt::IdleOrSkipped))) => {
                        if let Ok(updated_it) = lease.get_task_item(&msg.item_id).await {
                            res = Ok(updated_it);
                        }
                    }
                    Ok(Ok(Ok(DispatchAttempt::Busy))) | Ok(Ok(Err(TaskFlowError::Conflict(_)))) => {
                    }
                    Ok(Ok(Err(err))) => {
                        return reply_result::<taskflow_proto::TaskItem>(Err(err));
                    }
                    Ok(Err(_)) | Err(_) => {
                        tracing::warn!(
                            workspace_id = %ws_id,
                            item_id = %msg.item_id,
                            "timed out waiting for immediate item dispatch; continuing in background state"
                        );
                    }
                }
            } else if let Some(pref_id) = pref_opt {
                enqueue_deferred_dispatch_map(&self.deferred_dispatches, &ws_id, pref_id, false);
            }
        } else if follow_up_dispatch_ws.is_some() || skip_reconcile_info.is_some() {
            let repo_handle = self.repo_handle.clone();
            let git_handle = self.git_handle.clone();
            let deferred_dispatches = self.deferred_dispatches.clone();
            let inflight_reclaims = self.inflight_reclaims.clone();
            let dispatch_locks = self.dispatch_locks.clone();
            let transport = self.transport.clone();
            let advertise_url = self.config.control_advertise_url.clone();
            let event_hub = ctx.event_hub.clone();
            let bg_schedulable_ws_id = schedulable_ws_id.clone();
            if self
                .tasks
                .spawn(move |_cancel| {
                    Box::pin(async move {
                        if let Some((ws_id, _ws_status, pref_opt, only_preferred)) =
                            follow_up_dispatch_ws
                        {
                            let d_res = Box::pin(dispatch_next_runnable_item_inner(
                                &repo_handle,
                                git_handle.as_ref(),
                                &dispatch_locks,
                                &transport,
                                advertise_url.as_deref(),
                                &ws_id,
                                pref_opt.as_deref(),
                                only_preferred,
                            ))
                            .await;
                            if let Some(pref_id) = pref_opt
                                && matches!(
                                    d_res,
                                    Ok(DispatchAttempt::Busy) | Err(TaskFlowError::Conflict(_))
                                )
                            {
                                enqueue_deferred_dispatch_map(
                                    &deferred_dispatches,
                                    &ws_id,
                                    pref_id,
                                    false,
                                );
                            }
                        }
                        if let Some((ws_id, skipped_item_id, skip_reason)) = skip_reconcile_info {
                            let _ = Box::pin(
                                crate::subsession_lifecycle::refresh_draft_handover_status_if_linked(
                                    &repo_handle,
                                    git_handle.as_ref(),
                                    &dispatch_locks,
                                    &transport,
                                    advertise_url.as_deref(),
                                    &ws_id,
                                    &skipped_item_id,
                                    TaskItemStatus::Skipped,
                                    None,
                                    skip_reason.as_deref(),
                                ),
                            )
                            .await;
                            Box::pin(
                                crate::subsession_lifecycle::handle_post_commit_subsession_lifecycle(
                                    &repo_handle,
                                    git_handle.as_ref(),
                                    &transport,
                                    advertise_url.as_deref(),
                                    &inflight_reclaims,
                                    &dispatch_locks,
                                    &ws_id,
                                    &skipped_item_id,
                                    TaskItemStatus::Skipped,
                                    None,
                                    skip_reason.as_deref(),
                                    false,
                                    false,
                                ),
                            )
                            .await;
                        }
                        if let Some(ws_id) = bg_schedulable_ws_id {
                            let _ = event_hub.publish(
                                WORKSPACE_SCHEDULABLE,
                                Destination::Broadcast,
                                WorkspaceSchedulableEvent {
                                    workspace_id: ws_id,
                                },
                                MessageOptions::default(),
                                PublishPolicy::DropNewest,
                            );
                        }
                        Ok(())
                    })
                })
                .is_err()
                && let Some(ws_id) = schedulable_ws_id
            {
                let _ = ctx.event_hub.publish(
                    WORKSPACE_SCHEDULABLE,
                    Destination::Broadcast,
                    WorkspaceSchedulableEvent {
                        workspace_id: ws_id,
                    },
                    MessageOptions::default(),
                    PublishPolicy::DropNewest,
                );
            }
        } else if let Some(ws_id) = schedulable_ws_id {
            let _ = ctx.event_hub.publish(
                WORKSPACE_SCHEDULABLE,
                Destination::Broadcast,
                WorkspaceSchedulableEvent {
                    workspace_id: ws_id,
                },
                MessageOptions::default(),
                PublishPolicy::DropNewest,
            );
        }
        reply_result(res)
    }

    async fn handle_workspaces_state_commit(
        &self,
        ctx: &HandlerContext,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceStateCommitMsg>(&message)?;
        let item_done = msg
            .req
            .item_status
            .is_some_and(|s| s.is_satisfied_dependency());
        let item_session_idle =
            msg.req.item_status == Some(taskflow_proto::TaskItemStatus::SessionIdle);
        let item_terminal_fail = msg
            .req
            .item_status
            .is_some_and(|s| matches!(s, TaskItemStatus::Failed | TaskItemStatus::Skipped));
        let was_explicitly_destroyed = msg
            .req
            .structured_outcome
            .as_ref()
            .and_then(|v| v.get("status"))
            .and_then(serde_json::Value::as_str)
            == Some("destroyed_session");
        let is_synthetic_session_close =
            crate::subsession_lifecycle::is_session_lifecycle_close_outcome(
                msg.req.structured_outcome.as_ref(),
            );
        // Acquire eval_gate_guard BEFORE committing terminal/SessionIdle state so concurrent
        // HTTP/Proxy callers cannot observe settled state while Stage 0/1 still needs to run,
        // and avoid holding it at all when neither Stage 0 nor Stage 1 is eligible.
        let (
            stage0_candidate,
            stage1_candidate,
            pre_commit_commits,
            mut eval_gate_guard,
            mut post_commit_closure_guard,
        ) = if item_done || item_session_idle || item_terminal_fail {
            let s0 = !was_explicitly_destroyed
                && !is_synthetic_session_close
                && is_multiturn_guard_autofix_candidate(
                    msg.req.trigger_item_id.as_deref(),
                    msg.req.item_status,
                    msg.req.commit_reason,
                    &msg.req.guard_runs,
                    msg.req.structured_outcome.as_ref(),
                    msg.req.item_error.as_deref(),
                );
            let mut pre_commits: Option<std::collections::BTreeMap<String, String>> = None;
            let s1 = if let Some(ref trigger_item_id) = msg.req.trigger_item_id {
                if let Ok(ws) = lease.get_workspace(&msg.workspace_id).await
                    && (msg.req.epoch == 0 || ws.current_epoch == msg.req.epoch)
                {
                    pre_commits = Some(crate::review_orchestrator::target_commits_from_snapshots(
                        &crate::review_orchestrator::fallback_snapshots_from_ws(&ws),
                    ));
                    if lease
                        .find_active_review_cycle_by_item(&msg.workspace_id, trigger_item_id)
                        .await
                        .ok()
                        .flatten()
                        .is_some()
                        || lease
                            .get_blocking_review_cycle(&msg.workspace_id)
                            .await
                            .ok()
                            .flatten()
                            .is_some()
                    {
                        true
                    } else {
                        crate::review_orchestrator::resolve_effective_review_policy(&lease, &ws)
                            .await
                            .map(|p| p.auto_review_mode != taskflow_proto::AutoReviewMode::Off)
                            .unwrap_or(false)
                    }
                } else {
                    false
                }
            } else {
                false
            };
            let guard = if s0 || s1 {
                Some(lease.acquire_review_eval_gate(&msg.workspace_id))
            } else {
                None
            };
            let closure_guard = if (item_done || item_session_idle)
                && !was_explicitly_destroyed
                && !is_synthetic_session_close
            {
                Some(lease.acquire_post_commit_closure_gate(&msg.workspace_id))
            } else {
                None
            };
            (s0, s1, pre_commits, guard, closure_guard)
        } else {
            (false, false, None, None, None)
        };
        let mut transition_guard = if stage0_candidate || stage1_candidate {
            Some(lease.acquire_workspace_transition_guard(
                &msg.workspace_id,
                taskflow_proto::WorkspacePendingTransition::EvaluatingReview,
            ))
        } else if (item_done || item_session_idle || item_terminal_fail)
            && !was_explicitly_destroyed
            && !is_synthetic_session_close
        {
            let next_kind = if lease
                .has_workspace_queued_turns(&msg.workspace_id, false, true)
                .await
                .unwrap_or(false)
            {
                Some(taskflow_proto::WorkspacePendingTransition::SwitchingTask)
            } else {
                lease
                    .next_auto_dispatchable_item_exec_type_assuming_settled(
                        &msg.workspace_id,
                        msg.req.trigger_item_id.as_deref(),
                        item_done,
                    )
                    .await
                    .ok()
                    .flatten()
                    .map(|exec_type| {
                        if exec_type == "ACP_REVIEW" {
                            taskflow_proto::WorkspacePendingTransition::PendingReview
                        } else {
                            taskflow_proto::WorkspacePendingTransition::SwitchingTask
                        }
                    })
            };
            next_kind.map(|k| lease.acquire_workspace_transition_guard(&msg.workspace_id, k))
        } else {
            None
        };
        let (res, item_update_applied) = match lease
            .commit_authoritative_state_with_item_applied(&msg.workspace_id, msg.req.clone())
            .await
        {
            Ok((st, applied)) => (Ok(st), applied),
            Err(err) => (Err(err), false),
        };
        let is_state_only_settlement_commit = msg.req.commit_reason
            != taskflow_proto::CommitReason::PeriodicSafepoint
            && msg.req.item_status.is_none()
            && msg.req.item_progress_pct.is_none()
            && msg.req.structured_outcome.is_none()
            && msg.req.item_error.is_none()
            && msg.req.guard_runs.is_empty();
        if res.is_ok()
            && (item_update_applied
                || is_state_only_settlement_commit
                || (msg.req.trigger_item_id.is_none()
                    && msg.req.commit_reason != taskflow_proto::CommitReason::PeriodicSafepoint))
        {
            lease.clear_pre_checkpoint_settlement_for_state_commit(
                &msg.workspace_id,
                msg.req.trigger_item_id.as_deref(),
                msg.req.epoch,
                msg.req.runtime_seq,
            );
        }
        let cleared_pre_checkpoint = res.is_ok()
            && (item_update_applied
                || is_state_only_settlement_commit
                || msg.req.trigger_item_id.is_none())
            && lease.clear_pre_checkpoint_transition(&msg.workspace_id);
        if res.is_err()
            || !item_update_applied
            || !(item_done || item_session_idle || item_terminal_fail)
        {
            drop(eval_gate_guard.take());
            drop(post_commit_closure_guard.take());
            if let Some(tg) = transition_guard.take() {
                drop(tg);
                lease
                    .emit_workspace_transition_snapshot(&msg.workspace_id)
                    .await;
            }
        } else if cleared_pre_checkpoint && transition_guard.is_none() {
            lease
                .emit_workspace_transition_snapshot(&msg.workspace_id)
                .await;
        }
        if res.is_ok()
            && item_update_applied
            && (item_done || item_session_idle || item_terminal_fail)
        {
            let mut reclaimed_main_review = false;
            let mut rolled_back_managed_review = false;
            if let Some(ref trigger_item_id) = msg.req.trigger_item_id {
                if item_done || item_session_idle {
                    let req_outcome = msg.req.structured_outcome.as_ref();
                    let (
                        summary,
                        reported_turn_id,
                        has_v25_harvest,
                        is_close_outcome,
                        mitem_updated_at,
                    ) = if let Some(val) = req_outcome {
                        let upd = lease
                            .get_task_item(trigger_item_id)
                            .await
                            .map(|it| it.updated_at)
                            .unwrap_or_default();
                        (
                            crate::subsession_lifecycle::extract_outcome_preview(Some(val)),
                            crate::subsession_lifecycle::extract_outcome_turn_id(Some(val)),
                            val.get("turn_harvest").is_some(),
                            crate::subsession_lifecycle::is_session_lifecycle_close_outcome(Some(
                                val,
                            )),
                            upd,
                        )
                    } else if let Ok(it) = lease.get_task_item(trigger_item_id).await
                        && let Some(val) = it.structured_outcome.as_ref()
                    {
                        (
                            crate::subsession_lifecycle::extract_outcome_preview(Some(val)),
                            crate::subsession_lifecycle::extract_outcome_turn_id(Some(val)),
                            val.get("turn_harvest").is_some(),
                            crate::subsession_lifecycle::is_session_lifecycle_close_outcome(Some(
                                val,
                            )),
                            it.updated_at,
                        )
                    } else {
                        (None, None, false, false, String::new())
                    };
                    if !(reported_turn_id.is_none() && is_close_outcome) {
                        if let Ok(reclaimed) = lease
                            .complete_main_subsession_reclaim(
                                &msg.workspace_id,
                                trigger_item_id,
                                reported_turn_id.as_deref(),
                                summary.as_deref(),
                            )
                            .await
                            && !reclaimed.is_empty()
                        {
                            reclaimed_main_review = true;
                        } else if req_outcome.is_some()
                            && !is_close_outcome
                            && reported_turn_id.is_none()
                            && !has_v25_harvest
                        {
                            let legacy_ids: Vec<String> = lease
                                .list_workspace_active_subsession_drafts(&msg.workspace_id)
                                .await
                                .unwrap_or_default()
                                .into_iter()
                                .filter(|d| {
                                    let time_eligible = (item_done
                                        && mitem_updated_at.as_str() >= d.updated_at.as_str())
                                        || (item_session_idle
                                            && mitem_updated_at.as_str() > d.updated_at.as_str());
                                    d.subsession_reclaim_status
                                        == Some(
                                            taskflow_proto::SubsessionReclaimStatus::MainReclaiming,
                                        )
                                        && d.main_review_item_id.as_deref()
                                            == Some(trigger_item_id.as_str())
                                        && time_eligible
                                })
                                .map(|d| d.draft_id)
                                .collect();
                            if !legacy_ids.is_empty()
                                && let Ok(reclaimed) = lease
                                    .complete_main_subsession_reclaim_for_draft_ids(
                                        &msg.workspace_id,
                                        trigger_item_id,
                                        &legacy_ids,
                                        summary.as_deref(),
                                    )
                                    .await
                                && !reclaimed.is_empty()
                            {
                                reclaimed_main_review = true;
                            }
                        }
                    }
                    if crate::subsession_lifecycle::rollback_reviewing_managed_subsessions_for_review_item(
                        &lease,
                        &msg.workspace_id,
                        trigger_item_id,
                        None,
                    )
                    .await
                    {
                        rolled_back_managed_review = true;
                    }
                } else if item_terminal_fail {
                    let note = msg
                        .req
                        .item_error
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("main review/reclaim turn failed or was skipped");
                    let _ = lease
                        .fail_main_subsession_reclaim(&msg.workspace_id, trigger_item_id, note)
                        .await;
                    if crate::subsession_lifecycle::rollback_reviewing_managed_subsessions_for_review_item(
                        &lease,
                        &msg.workspace_id,
                        trigger_item_id,
                        Some(note),
                    )
                    .await
                    {
                        rolled_back_managed_review = true;
                    }
                }
            }

            let mut deferred_pref = None;
            let has_urgent_queued = lease
                .has_workspace_queued_turns(&msg.workspace_id, true, true)
                .await
                .unwrap_or(false);
            if (item_done || item_session_idle) && !has_urgent_queued {
                while let Some(cand) = self.pop_deferred_dispatch(&msg.workspace_id) {
                    if lease.get_task_item(&cand).await.is_ok_and(|it| {
                        matches!(
                            it.status,
                            taskflow_proto::TaskItemStatus::Pending
                                | taskflow_proto::TaskItemStatus::Ready
                        )
                    }) {
                        deferred_pref = Some(cand);
                        break;
                    }
                }
            }
            let repo_handle = self.repo_handle.clone();
            let git_handle = self.git_handle.clone();
            let deferred_dispatches = self.deferred_dispatches.clone();
            let inflight_reclaims = self.inflight_reclaims.clone();
            let dispatch_locks = self.dispatch_locks.clone();
            let event_hub = ctx.event_hub.clone();
            let transport = self.transport.clone();
            let advertise_url = self.config.control_advertise_url.clone();
            let ws_id = msg.workspace_id.clone();
            let only_preferred = false;
            let req_item_status = msg.req.item_status;
            let req_trigger_item_id = msg.req.trigger_item_id.clone();
            let req_structured_outcome = msg.req.structured_outcome.clone();
            let req_item_error = msg.req.item_error.clone();
            let req_commit_reason = msg.req.commit_reason;
            let req_turn_changed_files = msg.req.turn_changed_files.clone();
            let req_data_repo_commit_sha = msg.req.data_repo_commit_sha.clone();
            let req_data_repos_snapshot = msg.req.data_repos_snapshot.clone();
            let req_guard_runs = msg.req.guard_runs.clone();
            let req_turn_harvest = msg
                .req
                .structured_outcome
                .as_ref()
                .and_then(|v| v.get("turn_harvest"))
                .and_then(|v| {
                    serde_json::from_value::<taskflow_proto::TurnHarvestRecord>(v.clone()).ok()
                });
            let req_epoch = msg.req.epoch;
            let req_context_revision = msg.req.context_revision;
            let req_runtime_seq = msg.req.runtime_seq;
            if !stage0_candidate {
                Box::pin(persist_state_commit_harvest_todo_if_eligible(
                    &lease,
                    &ws_id,
                    was_explicitly_destroyed,
                    is_synthetic_session_close,
                    req_commit_reason,
                    item_done,
                    item_session_idle,
                    req_item_status,
                    req_trigger_item_id.as_deref(),
                    req_context_revision,
                    req_structured_outcome.as_ref(),
                    req_turn_harvest.as_ref(),
                ))
                .await;
                Box::pin(persist_state_commit_handoff_drafts_if_eligible(
                    &lease,
                    &self.transport,
                    &ws_id,
                    was_explicitly_destroyed,
                    is_synthetic_session_close,
                    req_commit_reason,
                    item_done,
                    item_session_idle,
                    req_item_status,
                    req_trigger_item_id.as_deref(),
                    req_context_revision,
                    req_structured_outcome.as_ref(),
                    req_turn_harvest.as_ref(),
                ))
                .await;
            }
            let _ = self.tasks.spawn(move |_cancel| {
                Box::pin(async move {
                    // Stage 0: REQUIRED guard auto-fix on converged ConsoleMultiturn SessionIdle.
                    let mut guard_autofix_triggered = false;
                    if stage0_candidate && let Some(ref idle_item_id) = req_trigger_item_id {
                        guard_autofix_triggered = Box::pin(maybe_auto_fix_multiturn_guard_failure(
                            &repo_handle,
                            git_handle.as_ref(),
                            &dispatch_locks,
                            &transport,
                            advertise_url.as_deref(),
                            &ws_id,
                            idle_item_id,
                            req_epoch,
                            req_context_revision,
                            req_runtime_seq,
                            req_item_status,
                            req_commit_reason,
                            &req_guard_runs,
                            req_structured_outcome.as_ref(),
                            req_item_error.as_deref(),
                        ))
                        .await;
                    }

                    // Stage 1: Persistent v2.12 WorkspaceReviewCycle barrier & orchestrator
                    // runs BEFORE draining queued turns or non-review TaskItems.
                    let review_disposition = if guard_autofix_triggered {
                        crate::review_orchestrator::ReviewCommitDisposition::BarrierHolding
                    } else if stage1_candidate {
                        Box::pin(
                            crate::review_orchestrator::maybe_handle_state_commit_review_lifecycle(
                                &repo_handle,
                                git_handle.as_ref(),
                                &dispatch_locks,
                                &transport,
                                advertise_url.as_deref(),
                                crate::review_orchestrator::ReviewCommitContext {
                                    workspace_id: &ws_id,
                                    trigger_item_id: req_trigger_item_id.as_deref(),
                                    req_epoch,
                                    req_context_revision,
                                    req_runtime_seq,
                                    req_item_status,
                                    req_commit_reason,
                                    req_guard_runs: &req_guard_runs,
                                    req_structured_outcome: req_structured_outcome.as_ref(),
                                    req_turn_harvest: req_turn_harvest.as_ref(),
                                    req_item_error: req_item_error.as_deref(),
                                    req_turn_changed_files: &req_turn_changed_files,
                                    req_pre_commit_commits: pre_commit_commits.as_ref(),
                                },
                            ),
                        )
                        .await
                    } else {
                        crate::review_orchestrator::ReviewCommitDisposition::NotHandled
                    };
                    if stage0_candidate
                        && !guard_autofix_triggered
                        && let Ok(todo_lease) = repo_handle.acquire()
                    {
                        Box::pin(persist_state_commit_harvest_todo_if_eligible(
                            &todo_lease,
                            &ws_id,
                            was_explicitly_destroyed,
                            is_synthetic_session_close,
                            req_commit_reason,
                            item_done,
                            item_session_idle,
                            req_item_status,
                            req_trigger_item_id.as_deref(),
                            req_context_revision,
                            req_structured_outcome.as_ref(),
                            req_turn_harvest.as_ref(),
                        ))
                        .await;
                        Box::pin(persist_state_commit_handoff_drafts_if_eligible(
                            &todo_lease,
                            &transport,
                            &ws_id,
                            was_explicitly_destroyed,
                            is_synthetic_session_close,
                            req_commit_reason,
                            item_done,
                            item_session_idle,
                            req_item_status,
                            req_trigger_item_id.as_deref(),
                            req_context_revision,
                            req_structured_outcome.as_ref(),
                            req_turn_harvest.as_ref(),
                        ))
                        .await;
                    }
                    drop(eval_gate_guard.take());
                    if !guard_autofix_triggered
                        && review_disposition
                            != crate::review_orchestrator::ReviewCommitDisposition::BarrierHolding
                        && let Some(ref tg) = transition_guard
                    {
                        tg.set_kind(taskflow_proto::WorkspacePendingTransition::SwitchingTask);
                    }
                    let ws_id_done = ws_id.clone();
                    let repo_for_sc = repo_handle.clone();
                    let git_for_sc = git_handle.clone();
                    let transport_for_sc = transport.clone();

                    Box::pin(finish_state_commit_post_review(StateCommitPostReviewArgs {
                        repo_handle,
                        git_handle,
                        deferred_dispatches,
                        inflight_reclaims,
                        dispatch_locks,
                        event_hub,
                        transport,
                        advertise_url,
                        ws_id,
                        only_preferred,
                        deferred_pref,
                        item_done,
                        item_session_idle,
                        was_explicitly_destroyed,
                        is_synthetic_session_close,
                        reclaimed_main_review,
                        rolled_back_managed_review,
                        guard_autofix_triggered,
                        review_disposition,
                        req_item_status,
                        req_trigger_item_id,
                        req_structured_outcome,
                        req_item_error,
                        req_commit_reason,
                        req_turn_changed_files,
                        req_data_repo_commit_sha,
                        req_data_repos_snapshot,
                        transition_guard: transition_guard.take(),
                        post_commit_closure_guard: post_commit_closure_guard.take(),
                    }))
                    .await;
                    Box::pin(run_post_state_commit_shared_context_sync(
                        repo_for_sc,
                        git_for_sc,
                        transport_for_sc,
                        ws_id_done.clone(),
                        "STATE_COMMIT",
                    ))
                    .await;
                    record_state_commit_eval_done(&ws_id_done, req_context_revision);
                    Ok(())
                })
            });
        } else if res.is_ok() {
            let repo_handle = self.repo_handle.clone();
            let git_handle = self.git_handle.clone();
            let transport = self.transport.clone();
            let ws_id = msg.workspace_id.clone();
            let _ = self.tasks.spawn(move |_cancel| {
                Box::pin(async move {
                    run_post_state_commit_shared_context_sync(
                        repo_handle,
                        git_handle,
                        transport,
                        ws_id,
                        "non-terminal STATE_COMMIT",
                    )
                    .await;
                    Ok(())
                })
            });
        }
        reply_result(res)
    }

    async fn handle_workspaces_handover(
        &self,
        ctx: &HandlerContext,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceHandoverMsg>(&message)?;
        let res = lease
            .atomic_handover_epoch(
                &msg.workspace_id,
                &msg.order_id,
                msg.target_node_id.as_deref(),
                msg.target_status,
            )
            .await;
        if res.is_ok()
            && matches!(
                msg.target_status,
                WorkspaceStatus::Idle | WorkspaceStatus::Completed
            )
        {
            let _ = ctx.event_hub.command(
                CONTROL_WORKSPACES_FLUSH_DELIVERY_MD,
                Destination::Component(ComponentRef::module("state-ledger")),
                WorkspaceFlushDeliveryMdMsg {
                    workspace_id: msg.workspace_id.clone(),
                    draft_ids: None,
                    mutation: None,
                },
                MessageOptions {
                    lane_key: Some(format!("delivery-flush:{}", msg.workspace_id)),
                    ..Default::default()
                },
            );
        }
        reply_result(res)
    }

    async fn handle_workspaces_delete(
        &self,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceDeleteMsg>(&message)?;
        let res = lease.delete_workspace(&msg.workspace_id).await;
        if res.is_ok() {
            self.clear_deferred_dispatches(&msg.workspace_id);
            self.dispatch_locks.lock().await.remove(&msg.workspace_id);
            self.inflight_reclaims
                .lock()
                .await
                .remove(&msg.workspace_id);
            if let Some(ref gh) = self.git_handle {
                if let Ok(gl) = gh.acquire() {
                    let _ = gl.delete_repo(&msg.workspace_id).await;
                }
            }
            return reply_result(Ok(serde_json::json!({ "deleted": true })));
        }
        reply_result::<serde_json::Value>(Err(res.unwrap_err()))
    }

    async fn handle_workspaces_report(
        &self,
        ctx: &HandlerContext,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceReportMsg>(&message)?;
        let timeout_unbind = msg.req.last_error.as_deref() == Some("INTERACTION_TIMEOUT_PAUSED");
        let mut pre_marked_kind: Option<taskflow_proto::WorkspacePendingTransition> = None;
        let mut marked_pre_checkpoint_settlement = false;
        if msg.req.pre_checkpoint
            && let Ok(pre_ws) = lease.get_workspace(&msg.workspace_id).await
            && pre_ws.current_epoch == msg.req.epoch
            && (msg.req.runtime_seq == 0 || msg.req.runtime_seq >= pre_ws.runtime_seq)
            && pre_ws.instance_token.as_deref() == Some(msg.req.instance_token.as_str())
            && !matches!(
                pre_ws.status,
                WorkspaceStatus::Completed
                    | WorkspaceStatus::Paused
                    | WorkspaceStatus::Migrating
                    | WorkspaceStatus::Unbound
            )
            && !matches!(
                msg.req.status,
                Some(
                    WorkspaceStatus::Active
                        | WorkspaceStatus::AwaitingInput
                        | WorkspaceStatus::Paused
                        | WorkspaceStatus::Migrating
                        | WorkspaceStatus::Completed
                        | WorkspaceStatus::Unbound
                )
            )
        {
            marked_pre_checkpoint_settlement = lease.mark_pre_checkpoint_settlement(
                &msg.workspace_id,
                msg.req.active_item_id.as_deref(),
                msg.req.epoch,
                msg.req.runtime_seq,
                Duration::from_secs(45),
            );
            if marked_pre_checkpoint_settlement && msg.req.status == Some(WorkspaceStatus::Idle) {
                let assume_satisfied = msg
                    .req
                    .item_status
                    .is_some_and(|s| s.is_satisfied_dependency());
                pre_marked_kind = if let Some(cycle) = lease
                    .get_blocking_review_cycle(&msg.workspace_id)
                    .await
                    .ok()
                    .flatten()
                {
                    taskflow_proto::WorkspacePendingTransition::from_blocking_review_cycle(&cycle)
                        .or(Some(
                            taskflow_proto::WorkspacePendingTransition::EvaluatingReview,
                        ))
                } else if crate::review_orchestrator::resolve_effective_review_policy(
                    &lease, &pre_ws,
                )
                .await
                .is_ok_and(|p| p.auto_review_mode != taskflow_proto::AutoReviewMode::Off)
                {
                    Some(taskflow_proto::WorkspacePendingTransition::EvaluatingReview)
                } else if lease
                    .has_workspace_queued_turns(&msg.workspace_id, false, true)
                    .await
                    .unwrap_or(false)
                {
                    Some(taskflow_proto::WorkspacePendingTransition::SwitchingTask)
                } else {
                    lease
                        .next_auto_dispatchable_item_exec_type_assuming_settled(
                            &msg.workspace_id,
                            msg.req.active_item_id.as_deref(),
                            assume_satisfied,
                        )
                        .await
                        .ok()
                        .flatten()
                        .map(|exec_type| {
                            if exec_type == "ACP_REVIEW" {
                                taskflow_proto::WorkspacePendingTransition::PendingReview
                            } else {
                                taskflow_proto::WorkspacePendingTransition::SwitchingTask
                            }
                        })
                };
                if let Some(kind) = pre_marked_kind {
                    lease.mark_pre_checkpoint_transition(
                        &msg.workspace_id,
                        kind,
                        Duration::from_secs(12),
                    );
                }
            }
        }
        let res = lease
            .report_workspace_status_checked(&msg.workspace_id, msg.req.clone())
            .await;
        if let Ok((ref ws, true)) = res {
            if timeout_unbind && ws.assigned_node_id.is_some() {
                let _ = ctx.event_hub.command(
                    MIGRATION_EXECUTE,
                    Destination::Component(ComponentRef::module("migration-orchestrator")),
                    MigrationExecuteMsg {
                        workspace_id: ws.workspace_id.clone(),
                        req: MigrateWorkspaceRequest {
                            target_node_id: None,
                            mode: MigrationMode::LiveCheckpoint,
                            operator: "system".into(),
                            reason: "interaction timeout unbind".into(),
                            force_takeover: false,
                        },
                        preferred_item_id: None,
                    },
                    MessageOptions {
                        lane_key: Some(ws.workspace_id.clone()),
                        ..Default::default()
                    },
                );
            }
            if msg.req.pre_checkpoint && ws.status == WorkspaceStatus::Idle {
                if pre_marked_kind.is_some() {
                    lease
                        .emit_workspace_transition_snapshot(&ws.workspace_id)
                        .await;
                }
            } else if ws.status != WorkspaceStatus::Idle || pre_marked_kind.is_some() {
                lease.clear_pre_checkpoint_transition(&ws.workspace_id);
            }
            if !msg.req.pre_checkpoint
                && let (Some(item_id), Some(st)) =
                    (msg.req.active_item_id.clone(), msg.req.item_status)
                && matches!(
                    st,
                    TaskItemStatus::Completed | TaskItemStatus::Failed | TaskItemStatus::Skipped
                )
            {
                let repo_handle = self.repo_handle.clone();
                let git_handle = self.git_handle.clone();
                let inflight_reclaims = self.inflight_reclaims.clone();
                let dispatch_locks = self.dispatch_locks.clone();
                let transport = self.transport.clone();
                let advertise_url = self.config.control_advertise_url.clone();
                let ws_id = ws.workspace_id.clone();
                let last_error = msg.req.last_error.clone();
                let _ = self.tasks.spawn(move |_cancel| {
                    Box::pin(async move {
                        crate::subsession_lifecycle::handle_report_item_status_subsession_lifecycle(
                                &repo_handle,
                                git_handle.as_ref(),
                                &transport,
                                advertise_url.as_deref(),
                                &inflight_reclaims,
                                &dispatch_locks,
                                &ws_id,
                                &item_id,
                                st,
                                last_error.as_deref(),
                            )
                            .await;
                        Ok(())
                    })
                });
            }
            if !msg.req.pre_checkpoint
                && ws.status == WorkspaceStatus::Idle
                && !lease.is_workspace_post_turn_closure_in_flight(&ws.workspace_id)
                && lease
                    .get_blocking_review_cycle(&ws.workspace_id)
                    .await
                    .ok()
                    .flatten()
                    .is_none()
                && lease
                    .has_workspace_queued_turns(&ws.workspace_id, false, false)
                    .await
                    .unwrap_or(false)
            {
                let repo_handle = self.repo_handle.clone();
                let git_handle = self.git_handle.clone();
                let dispatch_locks = self.dispatch_locks.clone();
                let transport = self.transport.clone();
                let advertise_url = self.config.control_advertise_url.clone();
                let ws_id = ws.workspace_id.clone();
                let _ = self.tasks.spawn(move |_cancel| {
                    Box::pin(async move {
                        let _ = dispatch_next_runnable_item(
                            &repo_handle,
                            git_handle.as_ref(),
                            &dispatch_locks,
                            &transport,
                            advertise_url.as_deref(),
                            &ws_id,
                            None,
                        )
                        .await;
                        Ok(())
                    })
                });
            }
        } else {
            if marked_pre_checkpoint_settlement {
                lease.clear_pre_checkpoint_settlement_if_matching(
                    &msg.workspace_id,
                    msg.req.active_item_id.as_deref(),
                    Some(msg.req.runtime_seq),
                );
            }
            if pre_marked_kind.is_some() {
                lease.clear_pre_checkpoint_transition(&msg.workspace_id);
            }
        }
        reply_result(res.map(|(ws, _)| ws))
    }

    async fn handle_workspaces_reclaim_subsessions(
        &self,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceReclaimSubsessionsMsg>(&message)?;
        let res = Box::pin(
            crate::subsession_lifecycle::reclaim_workspace_subsessions_inner(
                &self.repo_handle,
                self.git_handle.as_ref(),
                &self.transport,
                self.config.control_advertise_url.as_deref(),
                &self.inflight_reclaims,
                &self.dispatch_locks,
                (*msg).clone(),
            ),
        )
        .await;
        reply_result(res)
    }

    async fn handle_workspaces_flush_delivery_md(
        &self,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceFlushDeliveryMdMsg>(&message)?;
        let res = Box::pin(
            crate::subsession_lifecycle::flush_pending_delivery_markdown_for_workspace(
                &self.repo_handle,
                self.git_handle.as_ref(),
                &self.transport,
                self.config.control_advertise_url.as_deref(),
                &self.dispatch_locks,
                &msg.workspace_id,
                msg.draft_ids.as_deref(),
                msg.mutation.as_ref(),
            ),
        )
        .await
        .map(
            |(updated_ids, flushed_ids, deferred)| WorkspaceFlushDeliveryMdResult {
                updated_ids,
                flushed_ids,
                deferred,
            },
        );
        reply_result(res)
    }

    async fn handle_workspaces_dispatch_next(
        &self,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceDispatchNextMsg>(&message)?;
        if let Some(ref pref_id) = msg.preferred_item_id {
            let ws_opt = lease.get_workspace(&msg.workspace_id).await.ok();
            let ws_awaiting_input = ws_opt
                .as_ref()
                .is_some_and(|ws| ws.status == WorkspaceStatus::AwaitingInput);
            let ws_paused = ws_opt
                .as_ref()
                .is_some_and(|ws| ws.status == WorkspaceStatus::Paused);
            let mut items = lease
                .list_workspace_items(&msg.workspace_id)
                .await
                .unwrap_or_default();
            if !ws_paused
                && items.iter().any(|it| {
                    it.is_blocking_serial_dispatch()
                        && it.status == TaskItemStatus::SessionIdle
                        && !it.is_multiturn_acp()
                })
                && lease
                    .heal_orphaned_single_turn_session_idle_items(&msg.workspace_id)
                    .await
                    .unwrap_or(0)
                    > 0
            {
                items = lease
                    .list_workspace_items(&msg.workspace_id)
                    .await
                    .unwrap_or_default();
            }
            if items.iter().any(|it| {
                it.item_id == *pref_id
                    && matches!(
                        it.status,
                        TaskItemStatus::Running
                            | TaskItemStatus::AwaitingInput
                            | TaskItemStatus::SessionIdle
                            | TaskItemStatus::Completed
                    )
            }) {
                return reply_result(Ok(serde_json::json!({
                    "dispatched": true,
                    "deferred": false
                })));
            }
            let blocking_cycle = lease
                .get_blocking_review_cycle(&msg.workspace_id)
                .await
                .ok()
                .flatten();
            let allowed_for_review = blocking_cycle
                .as_ref()
                .is_some_and(|c| is_item_allowed_for_blocking_review_cycle(c, pref_id));
            let review_blocking = blocking_cycle.is_some() && !allowed_for_review;
            let settlement_blocking =
                lease.is_pre_checkpoint_settlement_in_flight(&msg.workspace_id);
            let closure_blocking = blocking_cycle.is_none()
                && lease.is_workspace_post_turn_closure_in_flight(&msg.workspace_id);
            let busy_now = ws_awaiting_input
                || review_blocking
                || settlement_blocking
                || closure_blocking
                || items.into_iter().any(|it| it.is_blocking_serial_dispatch());
            if busy_now {
                self.enqueue_deferred_dispatch(&msg.workspace_id, pref_id.clone());
                return reply_result(Ok(serde_json::json!({
                    "dispatched": false,
                    "deferred": true
                })));
            }
        }
        let only_preferred_for_dispatch = if let Some(ref pref_id) = msg.preferred_item_id {
            lease
                .get_blocking_review_cycle(&msg.workspace_id)
                .await
                .ok()
                .flatten()
                .is_some_and(|c| is_item_allowed_for_blocking_review_cycle(&c, pref_id))
        } else {
            false
        };
        let res = Box::pin(dispatch_next_runnable_item_inner(
            &self.repo_handle,
            self.git_handle.as_ref(),
            &self.dispatch_locks,
            &self.transport,
            self.config.control_advertise_url.as_deref(),
            &msg.workspace_id,
            msg.preferred_item_id.as_deref(),
            only_preferred_for_dispatch,
        ))
        .await;
        if res.is_err()
            && lease
                .list_pending_review_managed_subsessions(&msg.workspace_id)
                .await
                .is_ok_and(|v| !v.is_empty())
        {
            let repo_handle = self.repo_handle.clone();
            let git_handle = self.git_handle.clone();
            let transport = self.transport.clone();
            let advertise_url = self.config.control_advertise_url.clone();
            let inflight_reclaims = self.inflight_reclaims.clone();
            let dispatch_locks = self.dispatch_locks.clone();
            let ws_id = msg.workspace_id.clone();
            let _ = self.tasks.spawn(move |_cancel| {
                Box::pin(async move {
                    crate::subsession_lifecycle::trigger_main_review_for_managed_subsessions(
                        &repo_handle,
                        git_handle.as_ref(),
                        &transport,
                        advertise_url.as_deref(),
                        &inflight_reclaims,
                        &dispatch_locks,
                        &ws_id,
                    )
                    .await;
                    Ok(())
                })
            });
        }
        if let Some(ref pref_id) = msg.preferred_item_id
            && matches!(
                res,
                Ok(DispatchAttempt::Busy) | Err(TaskFlowError::Conflict(_))
            )
        {
            if lease.get_task_item(pref_id).await.is_ok_and(|it| {
                matches!(
                    it.status,
                    TaskItemStatus::Running
                        | TaskItemStatus::AwaitingInput
                        | TaskItemStatus::SessionIdle
                        | TaskItemStatus::Completed
                )
            }) {
                return reply_result(Ok(serde_json::json!({
                    "dispatched": true,
                    "deferred": false
                })));
            }
            self.enqueue_deferred_dispatch(&msg.workspace_id, pref_id.clone());
            return reply_result(Ok(serde_json::json!({
                "dispatched": false,
                "deferred": true
            })));
        }
        if msg.preferred_item_id.is_none() && matches!(res, Ok(DispatchAttempt::Busy)) {
            let ws_idle_and_queued = lease
                .get_workspace(&msg.workspace_id)
                .await
                .is_ok_and(|ws| ws.status == WorkspaceStatus::Idle)
                && !lease
                    .list_workspace_items(&msg.workspace_id)
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .any(|it| it.is_blocking_serial_dispatch())
                && !lease.is_workspace_post_turn_closure_in_flight(&msg.workspace_id)
                && lease
                    .get_blocking_review_cycle(&msg.workspace_id)
                    .await
                    .ok()
                    .flatten()
                    .is_none()
                && lease
                    .has_workspace_queued_turns(&msg.workspace_id, false, true)
                    .await
                    .unwrap_or(false);
            if ws_idle_and_queued {
                self.schedule_idle_queue_retry(msg.workspace_id.clone());
            }
        }
        reply_result(res.map(|attempt| {
            serde_json::json!({
                "dispatched": attempt == DispatchAttempt::Dispatched
            })
        }))
    }

    async fn handle_proposals_submit(
        &self,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceProposalsMsg>(&message)?;
        let res = lease
            .submit_proposals(
                &msg.workspace_id,
                msg.epoch,
                &msg.instance_token,
                &msg.interaction,
            )
            .await;
        reply_result(res)
    }

    async fn handle_workspaces_reattach_idle(
        &self,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<WorkspaceReattachIdleMsg>(&message)?;
        let res = Box::pin(reattach_workspace_idle_on_agent(
            &self.repo_handle,
            self.git_handle.as_ref(),
            &self.dispatch_locks,
            &self.transport,
            self.config.control_advertise_url.as_deref(),
            &msg.workspace_id,
        ))
        .await;
        reply_result(res)
    }

    async fn handle_workspaces_recover_review_cycles(
        &self,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let _msg = extract_payload::<crate::messages::WorkspaceRecoverReviewCyclesMsg>(&message)?;
        drop(lease);
        Box::pin(crate::review_orchestrator::recover_stalled_review_cycles(
            &self.repo_handle,
            self.git_handle.as_ref(),
            &self.dispatch_locks,
            &self.transport,
            self.config.control_advertise_url.as_deref(),
            Some(&self.inflight_reclaims),
        ))
        .await;
        reply_result(Ok(serde_json::json!({ "ok": true })))
    }

    async fn handle_workspaces_review_cycle_action(
        &self,
        lease: ServiceLease<TaskFlowRepo>,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = extract_payload::<crate::messages::WorkspaceReviewCycleActionMsg>(&message)?;
        drop(lease);
        let res = match msg.kind.clone() {
            crate::messages::WorkspaceReviewCycleActionKind::Skip {
                reason,
                advance_baseline,
            } => {
                let action = "SKIPPED".to_string();
                Box::pin(crate::review_orchestrator::skip_review_cycle(
                    &self.repo_handle,
                    self.git_handle.as_ref(),
                    &self.dispatch_locks,
                    &self.transport,
                    self.config.control_advertise_url.as_deref(),
                    Some(&self.inflight_reclaims),
                    &msg.workspace_id,
                    &msg.cycle_id,
                    reason.as_deref(),
                    advance_baseline,
                ))
                .await
                .map(|(cycle, dispatched_next, baseline_advanced)| {
                    taskflow_proto::ReviewCycleActionResponse {
                        workspace_id: msg.workspace_id.clone(),
                        cycle,
                        action,
                        dispatched_next,
                        baseline_advanced,
                    }
                })
            }
            crate::messages::WorkspaceReviewCycleActionKind::Remediate { scope, user_note } => {
                let action = "REMEDIATING".to_string();
                Box::pin(crate::review_orchestrator::manual_remediate_review_cycle(
                    &self.repo_handle,
                    self.git_handle.as_ref(),
                    &self.dispatch_locks,
                    &self.transport,
                    self.config.control_advertise_url.as_deref(),
                    &msg.workspace_id,
                    &msg.cycle_id,
                    scope,
                    user_note.as_deref(),
                ))
                .await
                .map(|(cycle, dispatched_next)| {
                    taskflow_proto::ReviewCycleActionResponse {
                        workspace_id: msg.workspace_id.clone(),
                        cycle,
                        action,
                        dispatched_next,
                        baseline_advanced: false,
                    }
                })
            }
            crate::messages::WorkspaceReviewCycleActionKind::RetryReview { user_note } => {
                Box::pin(crate::review_orchestrator::manual_retry_review_cycle(
                    &self.repo_handle,
                    self.git_handle.as_ref(),
                    &self.dispatch_locks,
                    &self.transport,
                    self.config.control_advertise_url.as_deref(),
                    &msg.workspace_id,
                    &msg.cycle_id,
                    user_note.as_deref(),
                ))
                .await
                .map(|(cycle, dispatched_next)| {
                    let action = match cycle.status {
                        taskflow_proto::WorkspaceReviewCycleStatus::Reverifying => {
                            "REVERIFYING".to_string()
                        }
                        taskflow_proto::WorkspaceReviewCycleStatus::Reviewing => {
                            "REVIEWING".to_string()
                        }
                        other => other.as_str().to_string(),
                    };
                    taskflow_proto::ReviewCycleActionResponse {
                        workspace_id: msg.workspace_id.clone(),
                        cycle,
                        action,
                        dispatched_next,
                        baseline_advanced: false,
                    }
                })
            }
            crate::messages::WorkspaceReviewCycleActionKind::ReleaseQueue => {
                let action = "RELEASED_QUEUE".to_string();
                Box::pin(crate::review_orchestrator::release_review_cycle_queue(
                    &self.repo_handle,
                    self.git_handle.as_ref(),
                    &self.dispatch_locks,
                    &self.transport,
                    self.config.control_advertise_url.as_deref(),
                    Some(&self.inflight_reclaims),
                    &msg.workspace_id,
                    &msg.cycle_id,
                ))
                .await
                .map(|(cycle, dispatched_next)| {
                    taskflow_proto::ReviewCycleActionResponse {
                        workspace_id: msg.workspace_id.clone(),
                        cycle,
                        action,
                        dispatched_next,
                        baseline_advanced: false,
                    }
                })
            }
        };
        reply_result(res)
    }
}

#[async_trait]
impl SerialHandler for StateLedgerHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let lease = self.repo_handle.acquire()?;
        match message.topic.as_str() {
            CONTROL_WORKSPACES_CREATE => {
                Box::pin(self.handle_workspaces_create(ctx, lease, message)).await
            }
            CONTROL_WORKSPACES_CONTEXT_MUTATE => {
                Box::pin(self.handle_workspaces_context_mutate(lease, message)).await
            }
            CONTROL_WORKSPACES_ACTION => {
                Box::pin(self.handle_workspaces_action(lease, message)).await
            }
            CONTROL_ITEMS_ACTION => Box::pin(self.handle_items_action(ctx, lease, message)).await,
            CONTROL_WORKSPACES_STATE_COMMIT => {
                Box::pin(self.handle_workspaces_state_commit(ctx, lease, message)).await
            }
            CONTROL_WORKSPACES_HANDOVER => {
                Box::pin(self.handle_workspaces_handover(ctx, lease, message)).await
            }
            CONTROL_WORKSPACES_DELETE => {
                Box::pin(self.handle_workspaces_delete(lease, message)).await
            }
            CONTROL_WORKSPACES_REPORT => {
                Box::pin(self.handle_workspaces_report(ctx, lease, message)).await
            }
            CONTROL_WORKSPACES_RECLAIM_SUBSESSIONS => {
                drop(lease);
                Box::pin(self.handle_workspaces_reclaim_subsessions(message)).await
            }
            CONTROL_WORKSPACES_FLUSH_DELIVERY_MD => {
                drop(lease);
                Box::pin(self.handle_workspaces_flush_delivery_md(message)).await
            }
            CONTROL_WORKSPACES_DISPATCH_NEXT => {
                Box::pin(self.handle_workspaces_dispatch_next(lease, message)).await
            }
            CONTROL_PROPOSALS_SUBMIT => {
                Box::pin(self.handle_proposals_submit(lease, message)).await
            }
            CONTROL_WORKSPACES_REATTACH_IDLE => {
                drop(lease);
                Box::pin(self.handle_workspaces_reattach_idle(message)).await
            }
            CONTROL_WORKSPACES_RECOVER_REVIEW_CYCLES => {
                Box::pin(self.handle_workspaces_recover_review_cycles(lease, message)).await
            }
            CONTROL_WORKSPACES_REVIEW_CYCLE_ACTION => {
                Box::pin(self.handle_workspaces_review_cycle_action(lease, message)).await
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}

struct StateCommitPostReviewArgs {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    git_handle: Option<ServiceHandle<BuiltinGitService>>,
    deferred_dispatches: DeferredDispatchMap,
    inflight_reclaims: crate::subsession_lifecycle::WorkspaceReclaimLocks,
    dispatch_locks: WorkspaceDispatchLocks,
    event_hub: EventHub,
    transport: AgentTransport,
    advertise_url: Option<String>,
    ws_id: String,
    only_preferred: bool,
    deferred_pref: Option<String>,
    item_done: bool,
    item_session_idle: bool,
    was_explicitly_destroyed: bool,
    is_synthetic_session_close: bool,
    reclaimed_main_review: bool,
    rolled_back_managed_review: bool,
    guard_autofix_triggered: bool,
    review_disposition: crate::review_orchestrator::ReviewCommitDisposition,
    req_item_status: Option<TaskItemStatus>,
    req_trigger_item_id: Option<String>,
    req_structured_outcome: Option<serde_json::Value>,
    req_item_error: Option<String>,
    req_commit_reason: CommitReason,
    req_turn_changed_files: Vec<String>,
    req_data_repo_commit_sha: Option<String>,
    req_data_repos_snapshot: Vec<taskflow_proto::DataRepoAnchor>,
    transition_guard: Option<taskflow_storage::WorkspaceTransitionGuard>,
    post_commit_closure_guard: Option<taskflow_storage::PostCommitClosureGateGuard>,
}

async fn finish_state_commit_post_review(args: StateCommitPostReviewArgs) {
    let StateCommitPostReviewArgs {
        repo_handle,
        git_handle,
        deferred_dispatches,
        inflight_reclaims,
        dispatch_locks,
        event_hub,
        transport,
        advertise_url,
        ws_id,
        only_preferred,
        deferred_pref,
        item_done,
        item_session_idle,
        was_explicitly_destroyed,
        is_synthetic_session_close,
        reclaimed_main_review,
        rolled_back_managed_review,
        guard_autofix_triggered,
        review_disposition,
        req_item_status,
        req_trigger_item_id,
        req_structured_outcome,
        req_item_error,
        req_commit_reason,
        req_turn_changed_files,
        req_data_repo_commit_sha,
        req_data_repos_snapshot,
        mut transition_guard,
        mut post_commit_closure_guard,
    } = args;

    // Stage 1.5: Legacy WorkTask draft auto-review fallback (when v2.12 did not handle).
    let mut triggered_followup = guard_autofix_triggered;
    if !guard_autofix_triggered
        && review_disposition == crate::review_orchestrator::ReviewCommitDisposition::NotHandled
        && !was_explicitly_destroyed
        && req_item_status == Some(TaskItemStatus::Completed)
        && let Some(ref completed_item_id) = req_trigger_item_id
    {
        triggered_followup = Box::pin(maybe_auto_review_and_followup_draft(
            &repo_handle,
            git_handle.as_ref(),
            &deferred_dispatches,
            &dispatch_locks,
            &transport,
            advertise_url.as_deref(),
            &ws_id,
            completed_item_id,
            &mut post_commit_closure_guard,
        ))
        .await;
    }

    let commit_reason_eligible = (req_commit_reason == taskflow_proto::CommitReason::TaskOutcome
        && item_done)
        || (req_commit_reason == taskflow_proto::CommitReason::IdleSuspend && item_session_idle);
    let review_holding =
        review_disposition == crate::review_orchestrator::ReviewCommitDisposition::BarrierHolding;
    if !review_holding
        && !was_explicitly_destroyed
        && !triggered_followup
        && !is_synthetic_session_close
        && commit_reason_eligible
        && let Some(ref trigger_item_id) = req_trigger_item_id
    {
        let _ = Box::pin(
            crate::subsession_lifecycle::apply_auto_draft_delivery_bindings_in_db(
                &repo_handle,
                &ws_id,
                trigger_item_id,
                reclaimed_main_review,
                req_data_repo_commit_sha.as_deref(),
                &req_data_repos_snapshot,
                req_structured_outcome.as_ref(),
            ),
        )
        .await;
    }

    drop(post_commit_closure_guard.take());

    // Stage 2: Drain queued turns / runnable items ONLY when review barrier is clear.
    let barrier_released =
        review_disposition == crate::review_orchestrator::ReviewCommitDisposition::BarrierReleased;
    let mut stage2_failed = false;
    if !guard_autofix_triggered
        && review_disposition != crate::review_orchestrator::ReviewCommitDisposition::BarrierHolding
        && !triggered_followup
        && (item_done || item_session_idle || deferred_pref.is_some() || barrier_released)
    {
        const CONFLICT_BACKOFF_MS: [u64; 4] = [150, 350, 700, 1200];
        let mut attempt = 0usize;
        let res = loop {
            let attempt_res = Box::pin(dispatch_next_runnable_item_inner(
                &repo_handle,
                git_handle.as_ref(),
                &dispatch_locks,
                &transport,
                advertise_url.as_deref(),
                &ws_id,
                deferred_pref.as_deref(),
                only_preferred,
            ))
            .await;
            if (item_done || item_session_idle || barrier_released)
                && matches!(
                    attempt_res,
                    Ok(DispatchAttempt::Busy) | Err(TaskFlowError::Conflict(_))
                )
                && let Some(&backoff_ms) = CONFLICT_BACKOFF_MS.get(attempt)
            {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                continue;
            }
            break attempt_res;
        };
        stage2_failed = res.is_err();
        if let Some(pref_id) = deferred_pref
            && matches!(
                res,
                Ok(DispatchAttempt::Busy) | Err(TaskFlowError::Conflict(_))
            )
        {
            enqueue_deferred_dispatch_map(&deferred_dispatches, &ws_id, pref_id, true);
        }
        if barrier_released {
            let has_pending_sub = if let Ok(lease) = repo_handle.acquire() {
                lease
                    .list_workspaces_with_pending_subsession_work()
                    .await
                    .map(|ws_ids| ws_ids.iter().any(|id| id == &ws_id))
                    .unwrap_or(false)
            } else {
                false
            };
            if has_pending_sub {
                let _ = Box::pin(
                    crate::subsession_lifecycle::reclaim_workspace_subsessions_inner(
                        &repo_handle,
                        git_handle.as_ref(),
                        &transport,
                        advertise_url.as_deref(),
                        &inflight_reclaims,
                        &dispatch_locks,
                        crate::messages::WorkspaceReclaimSubsessionsMsg {
                            workspace_id: ws_id.clone(),
                            draft_ids: None,
                            include_idle_acp_sessions: false,
                            sweep_legacy_closed: false,
                            destroy_only: false,
                            wait_if_inflight: false,
                        },
                    ),
                )
                .await;
            }
        }
    } else if let Some(pref_id) = deferred_pref {
        enqueue_deferred_dispatch_map(&deferred_dispatches, &ws_id, pref_id, true);
    }
    if let Some(tg) = transition_guard.take() {
        drop(tg);
        if let Ok(tr_lease) = repo_handle.acquire() {
            tr_lease.emit_workspace_transition_snapshot(&ws_id).await;
        }
    }
    if !review_holding {
        let _ = Box::pin(
            crate::subsession_lifecycle::refresh_draft_handover_status_if_linked(
                &repo_handle,
                git_handle.as_ref(),
                &dispatch_locks,
                &transport,
                advertise_url.as_deref(),
                &ws_id,
                req_trigger_item_id.as_deref().unwrap_or(""),
                req_item_status.unwrap_or(TaskItemStatus::Completed),
                req_structured_outcome.as_ref(),
                req_item_error.as_deref(),
            ),
        )
        .await;
    }
    if barrier_released && let Some(ref rev_item_id) = req_trigger_item_id {
        Box::pin(replay_deferred_draft_handover_on_review_pass(
            &repo_handle,
            git_handle.as_ref(),
            &dispatch_locks,
            &transport,
            advertise_url.as_deref(),
            Some(&inflight_reclaims),
            &ws_id,
            rev_item_id,
            reclaimed_main_review,
        ))
        .await;
    }
    let can_flush_delivery_md = if let Ok(lease) = repo_handle.acquire() {
        let ws_idle = lease
            .get_workspace(&ws_id)
            .await
            .map(|w| {
                !matches!(
                    w.status,
                    WorkspaceStatus::Active
                        | WorkspaceStatus::AwaitingInput
                        | WorkspaceStatus::Migrating
                )
            })
            .unwrap_or(false);
        let has_blocking = if ws_idle {
            lease
                .list_workspace_items(&ws_id)
                .await
                .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
                .unwrap_or(true)
        } else {
            true
        };
        ws_idle && !has_blocking
    } else {
        false
    };
    let should_trigger_turn_completed =
        req_trigger_item_id.is_some() && !is_synthetic_session_close && commit_reason_eligible;
    let should_trigger_idle_milestone = can_flush_delivery_md && (item_done || item_session_idle);
    if can_flush_delivery_md {
        let _ = event_hub.command(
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
    if review_holding
        && !was_explicitly_destroyed
        && let (Some(st), Some(trigger_item_id)) = (req_item_status, req_trigger_item_id.as_ref())
        && matches!(
            st,
            TaskItemStatus::Completed | TaskItemStatus::Failed | TaskItemStatus::Skipped
        )
        && let Ok(lease) = repo_handle.acquire()
        && let Ok(Some(sub)) = lease
            .find_managed_subsession_by_item_id(&ws_id, trigger_item_id)
            .await
        && matches!(
            sub.status,
            taskflow_proto::ManagedSubsessionStatus::Pending
                | taskflow_proto::ManagedSubsessionStatus::Running
                | taskflow_proto::ManagedSubsessionStatus::ReworkRequested
                | taskflow_proto::ManagedSubsessionStatus::Failed
        )
        && lease
            .promote_managed_subsession_to_pending_review(
                &ws_id,
                &sub.subsession_id,
                trigger_item_id,
                req_item_error.as_deref(),
            )
            .await
            .unwrap_or(false)
    {
        lease.emit_workspace_subsessions_updated(&ws_id).await;
    }
    if !triggered_followup
        && !review_holding
        && let (Some(st), Some(trigger_item_id)) = (req_item_status, req_trigger_item_id.as_ref())
    {
        Box::pin(
            crate::subsession_lifecycle::handle_post_commit_subsession_lifecycle(
                &repo_handle,
                git_handle.as_ref(),
                &transport,
                advertise_url.as_deref(),
                &inflight_reclaims,
                &dispatch_locks,
                &ws_id,
                trigger_item_id,
                st,
                req_structured_outcome.as_ref(),
                req_item_error.as_deref(),
                reclaimed_main_review,
                rolled_back_managed_review,
            ),
        )
        .await;
    }
    if stage2_failed
        && !review_holding
        && let Ok(lease) = repo_handle.acquire()
        && lease
            .list_pending_review_managed_subsessions(&ws_id)
            .await
            .is_ok_and(|v| !v.is_empty())
    {
        Box::pin(
            crate::subsession_lifecycle::trigger_main_review_for_managed_subsessions(
                &repo_handle,
                git_handle.as_ref(),
                &transport,
                advertise_url.as_deref(),
                &inflight_reclaims,
                &dispatch_locks,
                &ws_id,
            ),
        )
        .await;
    }
    if should_trigger_turn_completed || should_trigger_idle_milestone {
        let repo_handle_cal = repo_handle.clone();
        let git_handle_cal = git_handle.clone();
        let transport_cal = transport.clone();
        let ws_id_cal = ws_id.clone();
        let item_id_cal = req_trigger_item_id.clone();
        let outcome_cal = req_structured_outcome.clone();
        let changed_files_cal = if !req_turn_changed_files.is_empty() {
            req_turn_changed_files.clone()
        } else {
            req_structured_outcome
                .as_ref()
                .and_then(|v| v.get("turn_changed_files"))
                .and_then(serde_json::Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(serde_json::Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default()
        };
        tokio::spawn(Box::pin(async move {
            if should_trigger_turn_completed {
                let turn_id = outcome_cal
                    .as_ref()
                    .and_then(|v| v.get("turn_id"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string);
                let mut harvest = outcome_cal
                    .as_ref()
                    .and_then(|v| v.get("turn_harvest"))
                    .and_then(|hv| {
                        serde_json::from_value::<taskflow_proto::TurnHarvestRecord>(hv.clone()).ok()
                    });
                if harvest.is_none()
                    && let (Some(iid), Ok(l)) = (item_id_cal.as_deref(), repo_handle_cal.acquire())
                    && let Ok(it) = l.get_task_item(iid).await
                {
                    harvest = it.turn_harvest;
                }
                let _ = crate::context_refresh::maybe_auto_calibrate_workspace_context(
                    &repo_handle_cal,
                    git_handle_cal.as_ref(),
                    &transport_cal,
                    &ws_id_cal,
                    crate::context_refresh::AutoCalibrateTrigger::TurnCompleted {
                        item_id: item_id_cal,
                        turn_id,
                        harvest: harvest.map(Box::new),
                        changed_files: changed_files_cal,
                    },
                )
                .await;
            }
            if should_trigger_idle_milestone {
                let _ = crate::context_refresh::maybe_auto_calibrate_workspace_context(
                    &repo_handle_cal,
                    git_handle_cal.as_ref(),
                    &transport_cal,
                    &ws_id_cal,
                    crate::context_refresh::AutoCalibrateTrigger::WorkspaceIdleMilestone,
                )
                .await;
            }
        }));
    }
}

pub(crate) async fn resolve_git_activation_source_async(
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    git_source: &GitRepoSource,
    workspace_id: &str,
    node_id: &str,
    epoch: i64,
    control_advertise_url: Option<&str>,
) -> (String, String, Option<String>) {
    match git_source {
        GitRepoSource::BuiltinManaged { base_ref } => {
            if let Some(gh) = git_handle {
                if let Ok(gl) = gh.acquire() {
                    let url = gl.resolve_git_repo_url(workspace_id, control_advertise_url);
                    let tok = gl
                        .issue_scoped_token(workspace_id, node_id, epoch, None)
                        .await;
                    return (url, base_ref.clone(), Some(tok));
                }
            }
            (String::new(), base_ref.clone(), None)
        }
        GitRepoSource::External {
            repo_url, base_ref, ..
        } => (repo_url.clone(), base_ref.clone(), None),
    }
}

pub(crate) async fn sync_pending_workspace_edits_if_needed(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ws: &taskflow_proto::Workspace,
    node_endpoint: &str,
) {
    if taskflow_proto::is_sim_endpoint(node_endpoint) {
        return;
    }
    let Some(ref target_sha) = ws.head_commit_sha else {
        return;
    };
    if ws.node_synced_commit_sha.as_deref() == Some(target_sha.as_str()) {
        return;
    }
    let GitRepoSource::BuiltinManaged { .. } = ws.git_source else {
        return;
    };
    let Some(ref node_id) = ws.assigned_node_id else {
        return;
    };
    if !transport.is_tunnel_connected(node_id).await {
        return;
    }
    let Some(gh) = git_handle else {
        return;
    };
    let Ok(gl) = gh.acquire() else {
        return;
    };
    let effective_adv = transport
        .resolve_control_base_for_node(control_advertise_url, node_id)
        .await;
    let repo_url = gl.resolve_git_repo_url(&ws.workspace_id, effective_adv.as_deref());
    let scoped_tok = gl
        .issue_scoped_token(&ws.workspace_id, node_id, ws.current_epoch, Some(300))
        .await;
    let sync_req = SyncWorkspaceFilesRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        git_repo_url: repo_url,
        scoped_git_token: Some(scoped_tok),
        target_commit_sha: target_sha.clone(),
        target_context_revision: ws.context_revision,
        changed_paths: Vec::new(),
        force_overwrite: false,
    };
    let sync_path = format!("/agent/v1/workspaces/{}/sync-files", ws.workspace_id);
    match transport
        .post_json(node_id, &sync_path, &sync_req, None)
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(sync_resp) = resp.json::<SyncWorkspaceFilesResponse>().await
                && sync_resp.conflict_paths.is_empty()
                && let Ok(lease) = repo_handle.acquire()
            {
                let _ = lease
                    .mark_workspace_node_synced(&ws.workspace_id, &sync_resp.synced_commit_sha)
                    .await;
            }
        }
        Ok(resp) => {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                status = %resp.status(),
                "auto-dispatch of pending control edits skipped due to node response"
            );
        }
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                error = %err,
                "auto-dispatch of pending control edits failed"
            );
        }
    }
}

pub(crate) async fn sync_pending_workspace_resources_if_needed(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    transport: &AgentTransport,
    ws: &taskflow_proto::Workspace,
    node_endpoint: &str,
) {
    let ep = node_endpoint.trim();
    if ep.is_empty() || taskflow_proto::is_sim_endpoint(ep) {
        return;
    }
    let Some(ref node_id) = ws.assigned_node_id else {
        return;
    };
    if !transport.is_tunnel_connected(node_id).await {
        return;
    }
    if ws.resource_bundle_digest == ws.node_synced_resource_digest {
        return;
    }
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };
    if let Err(err) =
        crate::resource_sync::sync_workspace_resources_to_node(&lease, transport, ws, node_id, ep)
            .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            error = %err,
            "auto-dispatch of pending workspace shared resources before next item failed"
        );
    }
}

async fn run_post_state_commit_shared_context_sync(
    repo_handle: ServiceHandle<TaskFlowRepo>,
    git_handle: Option<ServiceHandle<BuiltinGitService>>,
    transport: AgentTransport,
    ws_id: String,
    log_ctx: &'static str,
) {
    match repo_handle.acquire() {
        Ok(sc_lease) => {
            if sc_lease.take_shared_binding_cold_recompute(&ws_id) {
                let _ = Box::pin(
                    crate::shared_context_sync::recompute_and_propagate_shared_context_updates(
                        &sc_lease,
                        git_handle.as_ref(),
                        &transport,
                        std::slice::from_ref(&ws_id),
                    ),
                )
                .await;
            }
            Box::pin(crate::shared_context_sync::on_upstream_workspace_committed(
                &sc_lease,
                git_handle.as_ref(),
                &transport,
                &ws_id,
            ))
            .await;
            if let Ok(cur_ws) = sc_lease.get_workspace(&ws_id).await
                && matches!(
                    cur_ws.status,
                    WorkspaceStatus::Idle | WorkspaceStatus::Blocked
                )
                && cur_ws.shared_context_digest != cur_ws.node_synced_shared_context_digest
            {
                let _ = Box::pin(
                    crate::shared_context_sync::propagate_workspace_shared_context_updates(
                        &sc_lease,
                        git_handle.as_ref(),
                        &transport,
                        std::slice::from_ref(&ws_id),
                    ),
                )
                .await;
            }
        }
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws_id,
                phase = log_ctx,
                error = %err,
                "failed acquiring repo lease for post-commit shared-context check"
            );
        }
    }
}

pub(crate) async fn sync_pending_workspace_shared_context_if_needed(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    ws: &taskflow_proto::Workspace,
    node_endpoint: &str,
) {
    let ep = node_endpoint.trim();
    if ep.is_empty() || taskflow_proto::is_sim_endpoint(ep) {
        return;
    }
    let Some(ref node_id) = ws.assigned_node_id else {
        return;
    };
    if !transport.is_tunnel_connected(node_id).await {
        return;
    }
    if ws.shared_context_digest == ws.node_synced_shared_context_digest {
        return;
    }
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };
    let git_lease = match git_handle {
        Some(gh) => match gh.acquire() {
            Ok(lease) => Some(lease),
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws.workspace_id,
                    error = %err,
                    "failed acquiring builtin-git lease before next item shared-context/sync; skipping"
                );
                return;
            }
        },
        None => None,
    };
    if let Err(err) = Box::pin(
        crate::shared_context_sync::sync_workspace_shared_context_to_node(
            &lease,
            git_lease.as_deref(),
            transport,
            ws,
            node_id,
            ep,
        ),
    )
    .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            error = %err,
            "auto-dispatch of pending workspace shared context before next item failed"
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_next_runnable_item(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    preferred_item_id: Option<&str>,
) -> Result<(), TaskFlowError> {
    dispatch_next_runnable_item_inner(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        workspace_id,
        preferred_item_id,
        false,
    )
    .await
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_next_runnable_item_inner(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    preferred_item_id: Option<&str>,
    only_preferred: bool,
) -> Result<DispatchAttempt, TaskFlowError> {
    let _dispatch_guard =
        acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
    dispatch_next_runnable_item_unlocked(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        workspace_id,
        preferred_item_id,
        only_preferred,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_next_runnable_item_unlocked(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    preferred_item_id: Option<&str>,
    only_preferred: bool,
) -> Result<DispatchAttempt, TaskFlowError> {
    Box::pin(dispatch_next_runnable_item_unlocked_with_freshness(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        workspace_id,
        preferred_item_id,
        only_preferred,
        None,
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_next_runnable_item_unlocked_with_freshness(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    preferred_item_id: Option<&str>,
    only_preferred: bool,
    precomputed_freshness: Option<crate::shared_context_sync::PreTurnFreshnessOutcome>,
) -> Result<DispatchAttempt, TaskFlowError> {
    let Ok(lease) = repo_handle.acquire() else {
        return Ok(DispatchAttempt::IdleOrSkipped);
    };
    let Ok(ws) = lease.get_workspace(workspace_id).await else {
        return Ok(DispatchAttempt::IdleOrSkipped);
    };
    if !matches!(
        ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Blocked
    ) {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    let Some(ref node_id) = ws.assigned_node_id else {
        return Ok(DispatchAttempt::IdleOrSkipped);
    };
    if lease
        .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
        .await
        .ok()
        .flatten()
        .is_some()
    {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    let Ok(node) = lease.get_node(node_id).await else {
        return Ok(DispatchAttempt::IdleOrSkipped);
    };
    if node.node.health_status != NodeHealthStatus::Healthy {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    if !transport.is_node_schedulable_transport(&node.node).await {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    if lease.is_pre_checkpoint_settlement_in_flight(workspace_id) {
        return Ok(DispatchAttempt::Busy);
    }
    let blocking_review = lease
        .get_blocking_review_cycle(workspace_id)
        .await
        .ok()
        .flatten();
    if let Some(ref cycle) = blocking_review {
        let allowed = only_preferred
            && preferred_item_id
                .is_some_and(|pid| is_item_allowed_for_blocking_review_cycle(cycle, pid));
        if !allowed {
            return Ok(DispatchAttempt::Busy);
        }
    } else if lease.is_workspace_post_turn_closure_in_flight(workspace_id) {
        return Ok(DispatchAttempt::Busy);
    }
    let is_dispatching_review_item = blocking_review.as_ref().is_some_and(|c| {
        only_preferred
            && preferred_item_id.is_some_and(|pid| c.current_review_item_id.as_deref() == Some(pid))
    });
    let mut has_running_or_awaiting = false;
    let mut has_single_turn_idle = false;
    match lease.list_workspace_items(workspace_id).await {
        Ok(items) => {
            for it in &items {
                if it.is_blocking_serial_dispatch() {
                    has_running_or_awaiting = true;
                    if it.status == TaskItemStatus::SessionIdle && !it.is_multiturn_acp() {
                        has_single_turn_idle = true;
                    }
                }
            }
        }
        Err(_) => has_running_or_awaiting = true,
    }
    if has_running_or_awaiting
        && has_single_turn_idle
        && lease
            .heal_orphaned_single_turn_session_idle_items(workspace_id)
            .await
            .unwrap_or(0)
            > 0
    {
        has_running_or_awaiting = lease
            .list_workspace_items(workspace_id)
            .await
            .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
            .unwrap_or(true);
    }
    if has_running_or_awaiting {
        return Ok(DispatchAttempt::Busy);
    }
    if !is_dispatching_review_item {
        Box::pin(sync_pending_workspace_edits_if_needed(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            &ws,
            &node.node.endpoint,
        ))
        .await;
    }
    Box::pin(sync_pending_workspace_resources_if_needed(
        repo_handle,
        transport,
        &ws,
        &node.node.endpoint,
    ))
    .await;
    Box::pin(sync_pending_workspace_shared_context_if_needed(
        repo_handle,
        git_handle,
        transport,
        &ws,
        &node.node.endpoint,
    ))
    .await;
    let Ok(fresh_ws) = lease.get_workspace(workspace_id).await else {
        return Ok(DispatchAttempt::IdleOrSkipped);
    };
    if !matches!(
        fresh_ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Blocked
    ) || fresh_ws.assigned_node_id.as_deref() != Some(node_id)
        || fresh_ws.current_epoch != ws.current_epoch
        || fresh_ws.instance_token != ws.instance_token
    {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    if lease.is_pre_checkpoint_settlement_in_flight(workspace_id) {
        return Ok(DispatchAttempt::Busy);
    }
    let post_blocking_review = lease
        .get_blocking_review_cycle(workspace_id)
        .await
        .ok()
        .flatten();
    if let Some(ref cycle) = post_blocking_review {
        let allowed = only_preferred
            && preferred_item_id
                .is_some_and(|pid| is_item_allowed_for_blocking_review_cycle(cycle, pid));
        if !allowed {
            return Ok(DispatchAttempt::Busy);
        }
    } else if lease.is_workspace_post_turn_closure_in_flight(workspace_id) {
        return Ok(DispatchAttempt::Busy);
    }
    let post_has_blocking_item = lease
        .list_workspace_items(workspace_id)
        .await
        .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
        .unwrap_or(true);
    if post_has_blocking_item {
        return Ok(DispatchAttempt::Busy);
    }
    let ep = node.node.endpoint.trim_end_matches('/').to_string();
    if taskflow_proto::is_sim_endpoint(&ep) {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    if !only_preferred
        && preferred_item_id.is_none()
        && matches!(
            fresh_ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::Idle
        )
        && lease
            .has_workspace_queued_turns(workspace_id, true, true)
            .await
            .unwrap_or(false)
    {
        let attempt = Box::pin(dispatch_next_queued_turn_unlocked(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            &lease,
            &fresh_ws,
            node_id,
            &ep,
            true,
        ))
        .await?;
        if matches!(attempt, DispatchAttempt::Dispatched | DispatchAttempt::Busy) {
            return Ok(attempt);
        }
    }
    if !only_preferred
        && preferred_item_id.is_none()
        && lease
            .has_dispatching_workspace_queued_turn(workspace_id)
            .await
            .unwrap_or(false)
    {
        return Ok(DispatchAttempt::Busy);
    }
    let next_candidate = if preferred_item_id.is_some() {
        lease
            .next_runnable_item_preferring(workspace_id, preferred_item_id)
            .await
            .ok()
            .flatten()
    } else {
        lease
            .next_auto_dispatchable_item(workspace_id)
            .await
            .ok()
            .flatten()
    };
    let Some((task, mut item)) = next_candidate else {
        if !only_preferred
            && matches!(
                fresh_ws.status,
                WorkspaceStatus::Active | WorkspaceStatus::Idle
            )
            && lease
                .has_workspace_queued_turns(workspace_id, false, true)
                .await
                .unwrap_or(false)
        {
            return Box::pin(dispatch_next_queued_turn_unlocked(
                repo_handle,
                git_handle,
                transport,
                control_advertise_url,
                &lease,
                &fresh_ws,
                node_id,
                &ep,
                false,
            ))
            .await;
        }
        return Ok(DispatchAttempt::IdleOrSkipped);
    };
    if only_preferred && preferred_item_id.is_some_and(|pref_id| item.item_id.as_str() != pref_id) {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    if preferred_item_id.is_some_and(|pref_id| item.item_id.as_str() != pref_id)
        && !item.is_auto_dispatch_enabled()
    {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    if !only_preferred {
        let managed_subs = lease
            .list_workspace_managed_subsessions(workspace_id)
            .await
            .unwrap_or_default();
        let mut has_failed_unreviewed_sub = false;
        for sub in managed_subs {
            if matches!(
                sub.status,
                taskflow_proto::ManagedSubsessionStatus::Accepted
                    | taskflow_proto::ManagedSubsessionStatus::Cancelled
                    | taskflow_proto::ManagedSubsessionStatus::Destroyed
            ) {
                continue;
            }
            if item.item_id == sub.item_id
                || sub.review_item_id.as_deref() == Some(item.item_id.as_str())
            {
                continue;
            }
            if lease
                .get_task_item(&sub.item_id)
                .await
                .is_ok_and(|it| it.status == TaskItemStatus::Failed)
            {
                has_failed_unreviewed_sub = true;
                break;
            }
        }
        if has_failed_unreviewed_sub {
            tracing::info!(
                workspace_id = %workspace_id,
                next_item_id = %item.item_id,
                "deferring auto-dispatch of next item until main reviews failed managed subsession"
            );
            return Ok(DispatchAttempt::IdleOrSkipped);
        }
    }
    if !is_dispatching_review_item {
        let freshness = match precomputed_freshness {
            Some(f) => f,
            None => {
                Box::pin(
                    crate::shared_context_sync::ensure_workspace_freshness_before_turn(
                        &lease,
                        git_handle,
                        transport,
                        workspace_id,
                    ),
                )
                .await
            }
        };
        if let Some(ref blocked) = freshness.blocked_reason {
            let warn_msg = format!("pre-turn freshness barrier blocked: {blocked}");
            let _ = lease
                .set_task_item_dispatch_warning(workspace_id, &item.item_id, Some(&warn_msg))
                .await;
            tracing::warn!(
                workspace_id = %workspace_id,
                item_id = %item.item_id,
                blocked_reason = %blocked,
                "runnable item dispatch deferred by pre-turn freshness barrier"
            );
            return Ok(DispatchAttempt::IdleOrSkipped);
        }
        if !freshness.warnings.is_empty() && item.driver_mode == ExecutionDriverMode::AcpAgent {
            let mut cfg = item
                .acp_driver_config()
                .unwrap_or_else(taskflow_proto::AcpDriverConfig::default);
            if !cfg
                .system_context
                .as_deref()
                .unwrap_or("")
                .contains("[Shared Sync Warning]")
            {
                cfg.system_context =
                    crate::shared_context_sync::append_freshness_warnings_to_system_context(
                        cfg.system_context,
                        &freshness.warnings,
                    );
                if let Ok(val) = serde_json::to_value(&cfg) {
                    item.driver_config = Some(val);
                }
            }
        }
    }
    sync_item_data_heads_before_execute(&lease, &fresh_ws, &item.item_id).await;
    let req = ExecuteWorkspaceItemRequest {
        epoch: fresh_ws.current_epoch,
        instance_token: fresh_ws.instance_token.clone().unwrap_or_default(),
        task,
        item,
    };
    let exec_path = format!("/agent/v1/workspaces/{workspace_id}/items/execute");
    match transport
        .post_json(node_id, &exec_path, &req, Some(Duration::from_secs(30)))
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let marked_running = lease
                .mark_item_dispatched_running_with_options(
                    workspace_id,
                    &req.item.item_id,
                    fresh_ws.current_epoch,
                    true,
                )
                .await
                .unwrap_or(false);
            if marked_running
                && let Ok(Some(sub)) = lease
                    .find_managed_subsession_by_item_id(workspace_id, &req.item.item_id)
                    .await
                && lease
                    .mark_managed_subsession_running(workspace_id, &sub.subsession_id)
                    .await
                    .unwrap_or(false)
            {
                lease.emit_workspace_subsessions_updated(workspace_id).await;
            }
            Ok(DispatchAttempt::Dispatched)
        }
        Ok(resp) if resp.status().as_u16() == 404 => {
            let effective_adv = transport
                .resolve_control_base_for_node(control_advertise_url, node_id)
                .await;
            let (repo_url, base_ref, scoped_tok) = resolve_git_activation_source_async(
                git_handle,
                &fresh_ws.git_source,
                workspace_id,
                node_id,
                fresh_ws.current_epoch,
                effective_adv.as_deref(),
            )
            .await;
            let reactivated = Box::pin(reactivate_fenced_workspace(
                repo_handle,
                git_handle,
                transport,
                effective_adv.as_deref(),
                &ep,
                workspace_id,
                node_id,
                fresh_ws.current_epoch,
                fresh_ws.instance_token.as_deref(),
                repo_url,
                base_ref,
                scoped_tok,
                preferred_item_id,
            ))
            .await?;
            if !reactivated {
                return Ok(DispatchAttempt::IdleOrSkipped);
            }
            if only_preferred {
                let target_id = preferred_item_id.unwrap_or(&req.item.item_id);
                let started = lease.get_task_item(target_id).await.is_ok_and(|it| {
                    matches!(
                        it.status,
                        TaskItemStatus::Running
                            | TaskItemStatus::AwaitingInput
                            | TaskItemStatus::SessionIdle
                            | TaskItemStatus::Completed
                    )
                });
                return Ok(if started {
                    DispatchAttempt::Dispatched
                } else {
                    DispatchAttempt::Busy
                });
            }
            Ok(DispatchAttempt::Dispatched)
        }
        Ok(resp) => {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let err_msg = format!("node {node_id} {exec_path} returned {st}: {body}");
            let (decoded_err, stored_err) =
                decode_agent_http_error_with_storage_msg(node_id, st, &body, err_msg);
            let is_permanent_4xx =
                st.is_client_error() && !matches!(st.as_u16(), 404 | 408 | 409 | 429);
            let is_review_like = is_dispatching_review_item
                || req.item.exec_type == "ACP_REVIEW"
                || req
                    .item
                    .acp_driver_config()
                    .is_some_and(|c| c.review_auto_fix.is_some());
            if is_permanent_4xx && !is_review_like {
                let marked_failed = lease
                    .mark_item_dispatch_failed(
                        workspace_id,
                        &req.item.item_id,
                        fresh_ws.current_epoch,
                        &stored_err,
                    )
                    .await
                    .unwrap_or(false);
                if marked_failed
                    && let Ok(Some(sub)) = lease
                        .find_managed_subsession_by_item_id(workspace_id, &req.item.item_id)
                        .await
                    && matches!(
                        sub.status,
                        taskflow_proto::ManagedSubsessionStatus::Pending
                            | taskflow_proto::ManagedSubsessionStatus::Running
                            | taskflow_proto::ManagedSubsessionStatus::ReworkRequested
                            | taskflow_proto::ManagedSubsessionStatus::Failed
                    )
                    && lease
                        .promote_managed_subsession_to_pending_review(
                            workspace_id,
                            &sub.subsession_id,
                            &req.item.item_id,
                            Some(&stored_err),
                        )
                        .await
                        .unwrap_or(false)
                {
                    lease.emit_workspace_subsessions_updated(workspace_id).await;
                }
            }
            tracing::warn!(
                workspace_id = %workspace_id,
                item_id = %req.item.item_id,
                is_permanent_4xx,
                error = %stored_err,
                "failed dispatching next runnable TaskItem to agent"
            );
            Err(decoded_err)
        }
        Err(err) => {
            let err_msg = format!("node {node_id} {exec_path}: {err}");
            tracing::warn!(
                workspace_id = %workspace_id,
                error = %err,
                "failed dispatching next runnable TaskItem to agent"
            );
            Err(TaskFlowError::Conflict(err_msg))
        }
    }
}

pub(crate) fn is_transient_checkpoint_or_archive_conflict(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("draining pending sessionidle data archive")
        || lower.contains("finalizing checkpoint commit")
        || lower.contains("timed out waiting for prior checkpoint commit")
        || lower.contains("timed out waiting for checkpoint commit lock")
}

pub(crate) fn is_recoverable_send_turn_conflict(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("no active")
        || lower.contains("not hosted")
        || lower.contains("not currently hosted")
        || lower.contains("does not match expected item")
        || lower.contains("is not acp_agent")
}

pub(crate) fn is_recoverable_agent_input_status(status: reqwest::StatusCode, body: &str) -> bool {
    if status == reqwest::StatusCode::NOT_FOUND {
        return true;
    }
    if status == reqwest::StatusCode::CONFLICT {
        let classified = crate::hosting_proxy::classify_agent_input_conflict(body);
        return matches!(
            classified,
            TaskFlowError::Conflict(ref msg) | TaskFlowError::EpochFenced(ref msg)
                if is_recoverable_send_turn_conflict(msg)
        );
    }
    false
}

pub(crate) async fn post_execute_item_rpc(
    transport: &AgentTransport,
    node_id: &str,
    workspace_id: &str,
    epoch: i64,
    instance_token: Option<&str>,
    task: taskflow_proto::WorkTask,
    item: taskflow_proto::TaskItem,
) -> Result<crate::agent_transport::AgentHttpResponse, crate::agent_transport::AgentTransportError>
{
    let exec_path = format!("/agent/v1/workspaces/{workspace_id}/items/execute");
    let exec_req = ExecuteWorkspaceItemRequest {
        epoch,
        instance_token: instance_token.unwrap_or_default().to_string(),
        task,
        item,
    };
    transport
        .post_json(
            node_id,
            &exec_path,
            &exec_req,
            Some(Duration::from_secs(30)),
        )
        .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_acp_driver_config_patch(
    cfg: &mut AcpDriverConfig,
    agent_profile: &str,
    session_key: &str,
    permission_mode: AcpPermissionMode,
    prompt: &str,
    attachments: &[TurnAttachmentRef],
    system_context: Option<String>,
    model: Option<&str>,
    thought_level: Option<&str>,
) {
    cfg.agent_profile = agent_profile.to_string();
    cfg.session_key = Some(session_key.to_string());
    cfg.permission_mode = permission_mode;
    cfg.prompt = prompt.to_string();
    cfg.attachments = attachments.to_vec();
    cfg.system_context = system_context;
    cfg.turn_id = None;
    cfg.guard_auto_fix = None;
    cfg.review_auto_fix = None;
    if let Some(m) = model {
        cfg.model = Some(m.to_string());
        if m.to_ascii_lowercase().contains("orchestrator") && thought_level.is_none() {
            cfg.thought_level = None;
        }
    }
    if let Some(tl) = thought_level {
        cfg.thought_level = Some(tl.to_string());
    }
}

async fn sync_item_data_heads_before_execute(
    lease: &TaskFlowRepo,
    fresh_ws: &taskflow_proto::Workspace,
    item_id: &str,
) {
    let mut heads_map = std::collections::BTreeMap::new();
    for st in &fresh_ws.data_repos_state {
        let is_ro = fresh_ws
            .process_data_store
            .as_ref()
            .and_then(|p| {
                p.effective_repos()
                    .into_iter()
                    .find(|r| r.repo_id.eq_ignore_ascii_case(&st.repo_id))
            })
            .is_some_and(|r| r.sync_policy == taskflow_proto::DataRepoSyncPolicy::ReadOnlyPull);
        if !is_ro
            && let Some(ref sha) = st.head_sha
            && !sha.trim().is_empty()
        {
            heads_map.insert(st.repo_id.clone(), sha.clone());
        }
    }
    if fresh_ws.data_repo_head_sha.is_some() || !heads_map.is_empty() {
        let _ = lease
            .sync_draft_dispatched_data_heads_on_first_start(
                &fresh_ws.workspace_id,
                item_id,
                fresh_ws.data_repo_head_sha.as_deref(),
                &heads_map,
            )
            .await;
    }
}

async fn restore_idle_item_after_failed_queued_turn(
    lease: &TaskFlowRepo,
    item_id: &str,
    prev_cfg: Option<serde_json::Value>,
    prev_exec: String,
) {
    let _ = lease
        .patch_task_item(
            item_id,
            PatchTaskItemRequest {
                driver_config: prev_cfg,
                exec_command: Some(prev_exec),
                ..Default::default()
            },
        )
        .await;
}

#[allow(clippy::too_many_arguments)]
async fn persist_state_commit_harvest_todo_if_eligible(
    lease: &TaskFlowRepo,
    ws_id: &str,
    was_explicitly_destroyed: bool,
    is_synthetic_session_close: bool,
    commit_reason: taskflow_proto::CommitReason,
    item_done: bool,
    item_session_idle: bool,
    item_status: Option<TaskItemStatus>,
    trigger_item_id: Option<&str>,
    context_revision: i64,
    structured_outcome: Option<&serde_json::Value>,
    turn_harvest: Option<&taskflow_proto::TurnHarvestRecord>,
) {
    if was_explicitly_destroyed || is_synthetic_session_close {
        return;
    }
    let aborted_stop_reason = structured_outcome
        .and_then(|v| v.get("stop_reason"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .is_some_and(|s| s.eq_ignore_ascii_case("cancelled") || s.eq_ignore_ascii_case("error"));
    if aborted_stop_reason {
        return;
    }
    if !((commit_reason == taskflow_proto::CommitReason::TaskOutcome && item_done)
        || (commit_reason == taskflow_proto::CommitReason::IdleSuspend && item_session_idle))
    {
        return;
    }
    if matches!(
        item_status,
        Some(TaskItemStatus::Failed | TaskItemStatus::Skipped)
    ) {
        return;
    }
    let Some(notice) = turn_harvest.and_then(|h| h.needs_human_action.as_ref()) else {
        return;
    };
    if !notice.kind.is_soft_auto_resolvable() {
        return;
    }
    let Some(trigger_item_id) = trigger_item_id else {
        return;
    };
    let Ok(item_rec) = lease.get_task_item(trigger_item_id).await else {
        return;
    };
    let acp_cfg = item_rec.acp_driver_config();
    let session_key = taskflow_proto::sanitize_session_key(
        acp_cfg
            .as_ref()
            .and_then(|c| c.session_key.as_deref())
            .unwrap_or("main"),
    );
    let skip_todo = taskflow_proto::is_review_subsession_key(&session_key)
        || acp_cfg
            .as_ref()
            .is_some_and(|c| c.guard_auto_fix.is_some() || c.review_auto_fix.is_some());
    if skip_todo {
        return;
    }
    let turn_index = structured_outcome
        .and_then(|v| v.get("turn_index").or_else(|| v.get("turn_count")))
        .and_then(serde_json::Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let dedup_key = if let Some(tidx) = turn_index {
        format!("harvest:{trigger_item_id}:{tidx}")
    } else if let Some(tid) = structured_outcome
        .and_then(|v| v.get("turn_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        format!("harvest:{trigger_item_id}:{tid}")
    } else {
        format!("harvest:{trigger_item_id}:rev-{context_revision}")
    };
    let (red_title, red_summary, red_options) = Box::pin(crate::todos_http::redact_todo_fields(
        lease,
        ws_id,
        &notice.title,
        &notice.summary,
        &notice.options,
    ))
    .await;
    if red_title.is_empty() {
        return;
    }
    let input = taskflow_storage::CreateWorkspaceTodoInput {
        workspace_id: ws_id.to_string(),
        kind: notice.kind,
        priority: notice.priority.unwrap_or(taskflow_proto::TaskPriority::P1),
        title: red_title,
        summary: red_summary,
        options: red_options,
        session_key,
        task_id: Some(item_rec.task_id),
        item_id: Some(item_rec.item_id),
        turn_index,
        draft_id: None,
        dedup_key,
        created_by: taskflow_proto::TodoCreatedBy::TurnHarvest,
    };
    if let Err(err) = lease.create_or_dedup_workspace_todo(input).await {
        tracing::warn!(
            workspace_id = %ws_id,
            item_id = %trigger_item_id,
            error = %err,
            "failed to persist harvest needs_human_action todo"
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn persist_state_commit_handoff_drafts_if_eligible(
    lease: &TaskFlowRepo,
    transport: &AgentTransport,
    ws_id: &str,
    was_explicitly_destroyed: bool,
    is_synthetic_session_close: bool,
    commit_reason: taskflow_proto::CommitReason,
    item_done: bool,
    item_session_idle: bool,
    item_status: Option<TaskItemStatus>,
    trigger_item_id: Option<&str>,
    context_revision: i64,
    structured_outcome: Option<&serde_json::Value>,
    turn_harvest: Option<&taskflow_proto::TurnHarvestRecord>,
) {
    use sha2::{Digest, Sha256};

    if was_explicitly_destroyed || is_synthetic_session_close {
        return;
    }
    let aborted_stop_reason = structured_outcome
        .and_then(|v| v.get("stop_reason"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .is_some_and(|s| s.eq_ignore_ascii_case("cancelled") || s.eq_ignore_ascii_case("error"));
    if aborted_stop_reason {
        return;
    }
    if !((commit_reason == taskflow_proto::CommitReason::TaskOutcome && item_done)
        || (commit_reason == taskflow_proto::CommitReason::IdleSuspend && item_session_idle))
    {
        return;
    }
    if matches!(
        item_status,
        Some(TaskItemStatus::Failed | TaskItemStatus::Skipped)
    ) {
        return;
    }
    let Some(items) = turn_harvest
        .map(|h| h.handoff_drafts.as_slice())
        .filter(|s| !s.is_empty())
    else {
        return;
    };
    let Some(trigger_item_id) = trigger_item_id else {
        return;
    };
    let Ok(item_rec) = lease.get_task_item(trigger_item_id).await else {
        return;
    };
    let acp_cfg = item_rec.acp_driver_config();
    let session_key = taskflow_proto::sanitize_session_key(
        acp_cfg
            .as_ref()
            .and_then(|c| c.session_key.as_deref())
            .unwrap_or("main"),
    );
    let skip_handoff = taskflow_proto::is_review_subsession_key(&session_key)
        || acp_cfg
            .as_ref()
            .is_some_and(|c| c.guard_auto_fix.is_some() || c.review_auto_fix.is_some());
    if skip_handoff {
        return;
    }
    let turn_index = structured_outcome
        .and_then(|v| v.get("turn_index").or_else(|| v.get("turn_count")))
        .and_then(serde_json::Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let turn_key = if let Some(tidx) = turn_index {
        format!("t{tidx}")
    } else if let Some(tid) = structured_outcome
        .and_then(|v| v.get("turn_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        tid.to_string()
    } else {
        format!("rev-{context_revision}")
    };

    for item in items
        .iter()
        .filter(|it| {
            !it.title.trim().is_empty()
                && !it.summary.trim().is_empty()
                && !it.reason_outside_workspace.trim().is_empty()
        })
        .take(taskflow_proto::MAX_HANDOFF_DRAFTS_PER_TURN)
    {
        let mut hasher = Sha256::new();
        hasher.update(item.title.trim().as_bytes());
        hasher.update(b"\0");
        hasher.update(item.reason_outside_workspace.trim().as_bytes());
        let digest: String = hasher
            .finalize()
            .iter()
            .take(6)
            .map(|b| format!("{b:02x}"))
            .collect();
        let external_ref = format!("handoff:{trigger_item_id}:{turn_key}:{digest}");
        let params = crate::draft_http::HandoffDraftCreateParams {
            origin_workspace_id: ws_id.to_string(),
            source_channel: "TURN_HARVEST",
            external_ref,
            title: item.title.clone(),
            summary: item.summary.clone(),
            reason_outside_workspace: item.reason_outside_workspace.clone(),
            target_workspace_hint: item.target_workspace_hint.clone(),
            action_items: item.action_items.clone(),
            priority: item.priority,
            kind: item.kind,
            tags: vec![],
            task_id: Some(item_rec.task_id.clone()),
            item_id: Some(item_rec.item_id.clone()),
            session_key: Some(session_key.clone()),
            turn_index,
            source_open_item: None,
        };
        match crate::draft_http::create_workspace_handoff_draft_core(lease, params).await {
            Ok((draft, created, triage_hint)) => {
                if created {
                    transport
                        .notify_draft_triage_enqueue(&draft.draft_id, triage_hint.as_deref())
                        .await;
                }
            }
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_id,
                    item_id = %trigger_item_id,
                    title = %item.title,
                    error = %err,
                    "skipped harvest cross-workspace handoff draft"
                );
            }
        }
    }
}

async fn auto_resolve_todos_for_dispatched_queued_turn(
    lease: &TaskFlowRepo,
    workspace_id: &str,
    qt: &taskflow_proto::WorkspaceQueuedTurn,
) {
    if let Err(err) = lease
        .auto_resolve_session_soft_todos_on_user_turn(workspace_id, &qt.session_key, &qt.created_at)
        .await
    {
        tracing::warn!(
            workspace_id = %workspace_id,
            queue_id = %qt.queue_id,
            error = %err,
            "auto_resolve_session_soft_todos_on_user_turn failed after queued turn dispatch"
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_reused_idle_queued_turn(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    lease: &TaskFlowRepo,
    fresh_ws: &taskflow_proto::Workspace,
    node_id: &str,
    ep: &str,
    qt: &taskflow_proto::WorkspaceQueuedTurn,
    task: taskflow_proto::WorkTask,
    item: taskflow_proto::TaskItem,
    main_system_context: Option<String>,
) -> Result<Option<DispatchAttempt>, TaskFlowError> {
    let workspace_id = &fresh_ws.workspace_id;
    let prev_cfg = item.driver_config.clone();
    let prev_exec = item.exec_command.clone();
    let mut cfg = item.acp_driver_config().unwrap_or_default();
    apply_acp_driver_config_patch(
        &mut cfg,
        &qt.agent_profile,
        &qt.session_key,
        qt.permission_mode,
        &qt.prompt,
        &qt.attachments,
        main_system_context.clone(),
        qt.model.as_deref(),
        qt.thought_level.as_deref(),
    );
    let updated_item = match lease
        .patch_task_item(
            &item.item_id,
            PatchTaskItemRequest {
                driver_config: serde_json::to_value(&cfg).ok(),
                exec_command: Some(qt.prompt.clone()),
                ..Default::default()
            },
        )
        .await
    {
        Ok(it) => it,
        Err(err) => {
            let _ = lease
                .release_workspace_queued_turn(&qt.queue_id, Some(&err.to_string()))
                .await;
            return Err(err);
        }
    };

    let (primary_sha, heads_map) =
        crate::control_http::writable_data_repo_heads_from_workspace(fresh_ws, None);
    if primary_sha.is_some() || !heads_map.is_empty() {
        let _ = lease
            .backfill_draft_dispatched_data_heads_if_missing(
                workspace_id,
                &updated_item.item_id,
                primary_sha,
                &heads_map,
            )
            .await;
    }
    let marked_running_seq = lease
        .mark_session_idle_item_running_seq(workspace_id, &updated_item.item_id)
        .await
        .ok()
        .flatten();

    let idem = qt
        .idempotency_key
        .clone()
        .unwrap_or_else(|| format!("qturn-{}", qt.queue_id));
    let cmd = WorkspaceInputCommand {
        expected_epoch: fresh_ws.current_epoch,
        idempotency_key: idem,
        payload: WorkspaceInputPayload::SendTurn {
            session_key: qt.session_key.clone(),
            item_id: Some(updated_item.item_id.clone()),
            prompt: qt.prompt.clone(),
            model: qt.model.clone(),
            thought_level: qt.thought_level.clone(),
            attachments: qt.attachments.clone(),
            system_context: main_system_context,
            turn_id: None,
            guard_auto_fix: None,
            review_auto_fix: None,
        },
    };
    let input_path = format!("/agent/v1/workspaces/{workspace_id}/input");
    let mut permanent_failed = false;
    let need_fallback = match transport
        .post_json(node_id, &input_path, &cmd, Some(Duration::from_secs(30)))
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let ack: Option<WorkspaceInputAck> = resp.json().await.ok();
            if ack.as_ref().is_some_and(|a| a.deduplicated) {
                if marked_running_seq.is_some() {
                    let _ = lease
                        .revert_running_item_to_session_idle_with_seq(
                            workspace_id,
                            &updated_item.item_id,
                            marked_running_seq,
                        )
                        .await;
                }
                restore_idle_item_after_failed_queued_turn(
                    lease,
                    &updated_item.item_id,
                    prev_cfg.clone(),
                    prev_exec.clone(),
                )
                .await;
                let _ = lease.complete_workspace_queued_turn(&qt.queue_id).await;
                permanent_failed = true;
                false
            } else {
                let _ = lease.complete_workspace_queued_turn(&qt.queue_id).await;
                Box::pin(auto_resolve_todos_for_dispatched_queued_turn(
                    lease,
                    workspace_id,
                    qt,
                ))
                .await;
                return Ok(Some(DispatchAttempt::Dispatched));
            }
        }
        Ok(resp) => {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            if is_recoverable_agent_input_status(st, &body) {
                true
            } else if st.as_u16() == 409 {
                if marked_running_seq.is_some() {
                    let _ = lease
                        .revert_running_item_to_session_idle_with_seq(
                            workspace_id,
                            &updated_item.item_id,
                            marked_running_seq,
                        )
                        .await;
                }
                restore_idle_item_after_failed_queued_turn(
                    lease,
                    &updated_item.item_id,
                    prev_cfg,
                    prev_exec,
                )
                .await;
                let err_msg = format!("node {node_id} {input_path} returned {st}: {body}");
                let (_decoded_err, stored_err) =
                    decode_agent_http_error_with_storage_msg(node_id, st, &body, err_msg);
                let release_err = if is_transient_checkpoint_or_archive_conflict(&stored_err) {
                    None
                } else {
                    Some(stored_err.as_str())
                };
                let _ = lease
                    .release_workspace_queued_turn(&qt.queue_id, release_err)
                    .await;
                return Ok(Some(DispatchAttempt::Busy));
            } else {
                if marked_running_seq.is_some() {
                    let _ = lease
                        .revert_running_item_to_session_idle_with_seq(
                            workspace_id,
                            &updated_item.item_id,
                            marked_running_seq,
                        )
                        .await;
                }
                restore_idle_item_after_failed_queued_turn(
                    lease,
                    &updated_item.item_id,
                    prev_cfg.clone(),
                    prev_exec.clone(),
                )
                .await;
                let err_msg = format!("node {node_id} {input_path} returned {st}: {body}");
                let (decoded_err, stored_err) =
                    decode_agent_http_error_with_storage_msg(node_id, st, &body, err_msg);
                let is_permanent_4xx =
                    st.is_client_error() && !matches!(st.as_u16(), 404 | 408 | 409 | 429);
                if is_permanent_4xx {
                    let _ = lease
                        .fail_workspace_queued_turn(&qt.queue_id, &stored_err)
                        .await;
                    permanent_failed = true;
                    false
                } else {
                    let _ = lease
                        .release_workspace_queued_turn(&qt.queue_id, Some(&stored_err))
                        .await;
                    return Err(decoded_err);
                }
            }
        }
        Err(err) => {
            if marked_running_seq.is_some() {
                let _ = lease
                    .revert_running_item_to_session_idle_with_seq(
                        workspace_id,
                        &updated_item.item_id,
                        marked_running_seq,
                    )
                    .await;
            }
            restore_idle_item_after_failed_queued_turn(
                lease,
                &updated_item.item_id,
                prev_cfg,
                prev_exec,
            )
            .await;
            let err_msg = format!("node {node_id} {input_path}: {err}");
            let _ = lease
                .release_workspace_queued_turn(&qt.queue_id, Some(&err_msg))
                .await;
            return Err(TaskFlowError::GitSyncFailed(err_msg));
        }
    };

    if permanent_failed {
        return Ok(None);
    }

    if need_fallback {
        if marked_running_seq.is_some() {
            let _ = lease
                .revert_running_item_to_session_idle_with_seq(
                    workspace_id,
                    &updated_item.item_id,
                    marked_running_seq,
                )
                .await;
        }
        let exec_path = format!("/agent/v1/workspaces/{workspace_id}/items/execute");
        let exec_req = ExecuteWorkspaceItemRequest {
            epoch: fresh_ws.current_epoch,
            instance_token: fresh_ws.instance_token.clone().unwrap_or_default(),
            task,
            item: updated_item.clone(),
        };
        match transport
            .post_json(
                node_id,
                &exec_path,
                &exec_req,
                Some(Duration::from_secs(30)),
            )
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                let _ = lease
                    .mark_session_idle_item_running_seq(workspace_id, &updated_item.item_id)
                    .await;
                let _ = lease.complete_workspace_queued_turn(&qt.queue_id).await;
                Box::pin(auto_resolve_todos_for_dispatched_queued_turn(
                    lease,
                    workspace_id,
                    qt,
                ))
                .await;
                return Ok(Some(DispatchAttempt::Dispatched));
            }
            Ok(resp) if resp.status().as_u16() == 404 => {
                let _ = lease
                    .apply_task_item_action(&updated_item.item_id, TaskItemAction::Pause, None)
                    .await;
                let _ = lease
                    .apply_task_item_action(&updated_item.item_id, TaskItemAction::Resume, None)
                    .await;
                let effective_adv = transport
                    .resolve_control_base_for_node(control_advertise_url, node_id)
                    .await;
                let (repo_url, base_ref, scoped_tok) = resolve_git_activation_source_async(
                    git_handle,
                    &fresh_ws.git_source,
                    workspace_id,
                    node_id,
                    fresh_ws.current_epoch,
                    effective_adv.as_deref(),
                )
                .await;
                match Box::pin(reactivate_fenced_workspace(
                    repo_handle,
                    git_handle,
                    transport,
                    effective_adv.as_deref(),
                    ep,
                    workspace_id,
                    node_id,
                    fresh_ws.current_epoch,
                    fresh_ws.instance_token.as_deref(),
                    repo_url,
                    base_ref,
                    scoped_tok,
                    Some(updated_item.item_id.as_str()),
                ))
                .await
                {
                    Ok(true) => {
                        let verified_started = lease
                            .get_task_item(&updated_item.item_id)
                            .await
                            .ok()
                            .is_some_and(|it| {
                                matches!(
                                    it.status,
                                    TaskItemStatus::Running
                                        | TaskItemStatus::AwaitingInput
                                        | TaskItemStatus::SessionIdle
                                        | TaskItemStatus::Completed
                                        | TaskItemStatus::Failed
                                )
                            });
                        if verified_started {
                            let _ = lease.complete_workspace_queued_turn(&qt.queue_id).await;
                            Box::pin(auto_resolve_todos_for_dispatched_queued_turn(
                                lease,
                                workspace_id,
                                qt,
                            ))
                            .await;
                            return Ok(Some(DispatchAttempt::Dispatched));
                        }
                        let _ = lease
                            .restore_session_idle_item_after_failed_turn(
                                workspace_id,
                                &updated_item.item_id,
                                prev_cfg,
                                prev_exec,
                            )
                            .await;
                        let _ = lease
                            .release_workspace_queued_turn(
                                &qt.queue_id,
                                Some("reactivation dispatched another item"),
                            )
                            .await;
                        return Ok(Some(DispatchAttempt::Busy));
                    }
                    Ok(false) => {
                        let _ = lease
                            .restore_session_idle_item_after_failed_turn(
                                workspace_id,
                                &updated_item.item_id,
                                prev_cfg,
                                prev_exec,
                            )
                            .await;
                        let _ = lease
                            .release_workspace_queued_turn(&qt.queue_id, None)
                            .await;
                        return Ok(Some(DispatchAttempt::IdleOrSkipped));
                    }
                    Err(err) => {
                        let _ = lease
                            .restore_session_idle_item_after_failed_turn(
                                workspace_id,
                                &updated_item.item_id,
                                prev_cfg,
                                prev_exec,
                            )
                            .await;
                        let _ = lease
                            .release_workspace_queued_turn(&qt.queue_id, Some(&err.to_string()))
                            .await;
                        return Err(err);
                    }
                }
            }
            Ok(resp) => {
                let st = resp.status();
                let body = resp.text().await.unwrap_or_default();
                let err_msg = format!("node {node_id} {exec_path} returned {st}: {body}");
                let (decoded_err, stored_err) =
                    decode_agent_http_error_with_storage_msg(node_id, st, &body, err_msg);
                restore_idle_item_after_failed_queued_turn(
                    lease,
                    &updated_item.item_id,
                    prev_cfg,
                    prev_exec,
                )
                .await;
                let is_permanent_4xx =
                    st.is_client_error() && !matches!(st.as_u16(), 404 | 408 | 409 | 429);
                if is_permanent_4xx {
                    let _ = lease
                        .fail_workspace_queued_turn(&qt.queue_id, &stored_err)
                        .await;
                    return Ok(None);
                }
                let release_err = if st.as_u16() == 409
                    && is_transient_checkpoint_or_archive_conflict(&stored_err)
                {
                    None
                } else {
                    Some(stored_err.as_str())
                };
                let _ = lease
                    .release_workspace_queued_turn(&qt.queue_id, release_err)
                    .await;
                if st.as_u16() == 409 {
                    return Ok(Some(DispatchAttempt::Busy));
                }
                return Err(decoded_err);
            }
            Err(err) => {
                let err_msg = format!("node {node_id} {exec_path}: {err}");
                restore_idle_item_after_failed_queued_turn(
                    lease,
                    &updated_item.item_id,
                    prev_cfg,
                    prev_exec,
                )
                .await;
                let _ = lease
                    .release_workspace_queued_turn(&qt.queue_id, Some(&err_msg))
                    .await;
                return Err(TaskFlowError::Conflict(err_msg));
            }
        }
    }
    Ok(Some(DispatchAttempt::IdleOrSkipped))
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_fresh_queued_turn(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    lease: &TaskFlowRepo,
    fresh_ws: &taskflow_proto::Workspace,
    node_id: &str,
    ep: &str,
    qt: &taskflow_proto::WorkspaceQueuedTurn,
    task: taskflow_proto::WorkTask,
    item: taskflow_proto::TaskItem,
    created_new: bool,
    prev_state: Option<taskflow_storage::QueuedTurnItemPrevState>,
) -> Result<Option<DispatchAttempt>, TaskFlowError> {
    let workspace_id = &fresh_ws.workspace_id;
    sync_item_data_heads_before_execute(lease, fresh_ws, &item.item_id).await;
    let exec_req = ExecuteWorkspaceItemRequest {
        epoch: fresh_ws.current_epoch,
        instance_token: fresh_ws.instance_token.clone().unwrap_or_default(),
        task,
        item: item.clone(),
    };
    let exec_path = format!("/agent/v1/workspaces/{workspace_id}/items/execute");
    match transport
        .post_json(
            node_id,
            &exec_path,
            &exec_req,
            Some(Duration::from_secs(30)),
        )
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let _ = lease
                .mark_item_dispatched_running(workspace_id, &item.item_id, fresh_ws.current_epoch)
                .await;
            let _ = lease.complete_workspace_queued_turn(&qt.queue_id).await;
            Box::pin(auto_resolve_todos_for_dispatched_queued_turn(
                lease,
                workspace_id,
                qt,
            ))
            .await;
            Ok(Some(DispatchAttempt::Dispatched))
        }
        Ok(resp) if resp.status().as_u16() == 404 => {
            let effective_adv = transport
                .resolve_control_base_for_node(control_advertise_url, node_id)
                .await;
            let (repo_url, base_ref, scoped_tok) = resolve_git_activation_source_async(
                git_handle,
                &fresh_ws.git_source,
                workspace_id,
                node_id,
                fresh_ws.current_epoch,
                effective_adv.as_deref(),
            )
            .await;
            match Box::pin(reactivate_fenced_workspace(
                repo_handle,
                git_handle,
                transport,
                effective_adv.as_deref(),
                ep,
                workspace_id,
                node_id,
                fresh_ws.current_epoch,
                fresh_ws.instance_token.as_deref(),
                repo_url,
                base_ref,
                scoped_tok,
                Some(item.item_id.as_str()),
            ))
            .await
            {
                Ok(true) => {
                    let verified_started = lease
                        .get_task_item(&item.item_id)
                        .await
                        .ok()
                        .is_some_and(|it| {
                            matches!(
                                it.status,
                                TaskItemStatus::Running
                                    | TaskItemStatus::AwaitingInput
                                    | TaskItemStatus::SessionIdle
                                    | TaskItemStatus::Completed
                                    | TaskItemStatus::Failed
                            )
                        });
                    if verified_started {
                        let _ = lease.complete_workspace_queued_turn(&qt.queue_id).await;
                        Box::pin(auto_resolve_todos_for_dispatched_queued_turn(
                            lease,
                            workspace_id,
                            qt,
                        ))
                        .await;
                        return Ok(Some(DispatchAttempt::Dispatched));
                    }
                    let _ = lease
                        .rollback_queued_turn_item_prep(
                            workspace_id,
                            &item.item_id,
                            created_new,
                            prev_state,
                        )
                        .await;
                    let _ = lease
                        .release_workspace_queued_turn(
                            &qt.queue_id,
                            Some("reactivation dispatched another item"),
                        )
                        .await;
                    Ok(Some(DispatchAttempt::Busy))
                }
                Ok(false) => {
                    let _ = lease
                        .rollback_queued_turn_item_prep(
                            workspace_id,
                            &item.item_id,
                            created_new,
                            prev_state,
                        )
                        .await;
                    let _ = lease
                        .release_workspace_queued_turn(&qt.queue_id, None)
                        .await;
                    Ok(Some(DispatchAttempt::IdleOrSkipped))
                }
                Err(err) => {
                    let _ = lease
                        .rollback_queued_turn_item_prep(
                            workspace_id,
                            &item.item_id,
                            created_new,
                            prev_state,
                        )
                        .await;
                    let _ = lease
                        .release_workspace_queued_turn(&qt.queue_id, Some(&err.to_string()))
                        .await;
                    Err(err)
                }
            }
        }
        Ok(resp) => {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let err_msg = format!("node {node_id} {exec_path} returned {st}: {body}");
            let (decoded_err, stored_err) =
                decode_agent_http_error_with_storage_msg(node_id, st, &body, err_msg);
            let _ = lease
                .rollback_queued_turn_item_prep(
                    workspace_id,
                    &item.item_id,
                    created_new,
                    prev_state,
                )
                .await;
            let is_permanent_4xx =
                st.is_client_error() && !matches!(st.as_u16(), 404 | 408 | 409 | 429);
            if is_permanent_4xx {
                let _ = lease
                    .fail_workspace_queued_turn(&qt.queue_id, &stored_err)
                    .await;
                return Ok(None);
            }
            let release_err =
                if st.as_u16() == 409 && is_transient_checkpoint_or_archive_conflict(&stored_err) {
                    None
                } else {
                    Some(stored_err.as_str())
                };
            let _ = lease
                .release_workspace_queued_turn(&qt.queue_id, release_err)
                .await;
            if st.as_u16() == 409 {
                return Ok(Some(DispatchAttempt::Busy));
            }
            Err(decoded_err)
        }
        Err(err) => {
            let err_msg = format!("node {node_id} {exec_path}: {err}");
            let _ = lease
                .rollback_queued_turn_item_prep(
                    workspace_id,
                    &item.item_id,
                    created_new,
                    prev_state,
                )
                .await;
            let _ = lease
                .release_workspace_queued_turn(&qt.queue_id, Some(&err_msg))
                .await;
            Err(TaskFlowError::Conflict(err_msg))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_next_queued_turn_unlocked(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    lease: &TaskFlowRepo,
    fresh_ws: &taskflow_proto::Workspace,
    node_id: &str,
    ep: &str,
    urgent_only: bool,
) -> Result<DispatchAttempt, TaskFlowError> {
    let workspace_id = &fresh_ws.workspace_id;
    if !matches!(
        fresh_ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::Idle
    ) || taskflow_proto::is_sim_endpoint(ep)
    {
        return Ok(DispatchAttempt::IdleOrSkipped);
    }
    if lease.is_workspace_post_turn_closure_in_flight(workspace_id)
        || lease
            .get_blocking_review_cycle(workspace_id)
            .await?
            .is_some()
        || lease
            .list_workspace_items(workspace_id)
            .await
            .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
            .unwrap_or(true)
    {
        return Ok(DispatchAttempt::Busy);
    }

    let mut freshness_checked = false;
    let mut freshness_warnings: Vec<String> = Vec::new();
    for _ in 0..MAX_QUEUED_TURNS_PER_WORKSPACE {
        if lease.is_workspace_post_turn_closure_in_flight(workspace_id)
            || lease
                .get_blocking_review_cycle(workspace_id)
                .await?
                .is_some()
            || lease
                .list_workspace_items(workspace_id)
                .await
                .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
                .unwrap_or(true)
        {
            return Ok(DispatchAttempt::Busy);
        }
        let Some(qt) = lease
            .claim_next_workspace_queued_turn(workspace_id, urgent_only)
            .await?
        else {
            if lease
                .has_dispatching_workspace_queued_turn(workspace_id)
                .await
                .unwrap_or(false)
            {
                return Ok(DispatchAttempt::Busy);
            }
            return Ok(DispatchAttempt::IdleOrSkipped);
        };

        if let Some(ref target_node) = qt.target_node_id
            && target_node != node_id
        {
            let err_msg = format!(
                "queued turn target_node_id '{target_node}' does not match current node '{node_id}'"
            );
            let _ = lease
                .fail_workspace_queued_turn(&qt.queue_id, &err_msg)
                .await;
            continue;
        }

        if !freshness_checked {
            freshness_checked = true;
            let freshness = Box::pin(
                crate::shared_context_sync::ensure_workspace_freshness_before_turn(
                    lease,
                    git_handle,
                    transport,
                    workspace_id,
                ),
            )
            .await;
            if let Some(ref blocked) = freshness.blocked_reason {
                let reason = format!("pre-turn freshness barrier blocked: {blocked}");
                tracing::warn!(
                    workspace_id = %workspace_id,
                    queue_id = %qt.queue_id,
                    blocked_reason = %blocked,
                    "queued-turn deferred by pre-turn freshness barrier"
                );
                let _ = lease
                    .release_workspace_queued_turn(&qt.queue_id, Some(&reason))
                    .await;
                return Ok(DispatchAttempt::IdleOrSkipped);
            }
            if !freshness.warnings.is_empty() {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    queue_id = %qt.queue_id,
                    warnings = ?freshness.warnings,
                    "queued-turn pre-turn freshness barrier completed with warnings"
                );
                freshness_warnings = freshness.warnings;
            }
        }

        let main_system_context = if qt.session_key == "main" {
            crate::subsession_lifecycle::build_workspace_subsession_status_context(
                lease,
                workspace_id,
            )
            .await
            .ok()
            .flatten()
        } else {
            None
        };
        let main_system_context =
            crate::shared_context_sync::append_freshness_warnings_to_system_context(
                main_system_context,
                &freshness_warnings,
            );

        let (task, item, reused_idle, created_new, prev_state) = match lease
            .ensure_session_turn_item_for_queued_turn(
                workspace_id,
                &qt.session_key,
                &qt.agent_profile,
                qt.permission_mode,
                &qt.prompt,
                qt.model.as_deref(),
                qt.thought_level.as_deref(),
                &qt.attachments,
                main_system_context.as_deref(),
                None,
            )
            .await
        {
            Ok(res) => res,
            Err(err) => {
                let _ = lease
                    .release_workspace_queued_turn(&qt.queue_id, Some(&err.to_string()))
                    .await;
                return Err(err);
            }
        };

        let outcome = if reused_idle {
            Box::pin(dispatch_reused_idle_queued_turn(
                repo_handle,
                git_handle,
                transport,
                control_advertise_url,
                lease,
                fresh_ws,
                node_id,
                ep,
                &qt,
                task,
                item,
                main_system_context,
            ))
            .await?
        } else {
            Box::pin(dispatch_fresh_queued_turn(
                repo_handle,
                git_handle,
                transport,
                control_advertise_url,
                lease,
                fresh_ws,
                node_id,
                ep,
                &qt,
                task,
                item,
                created_new,
                prev_state,
            ))
            .await?
        };
        if let Some(attempt) = outcome {
            return Ok(attempt);
        }
    }
    Ok(DispatchAttempt::IdleOrSkipped)
}

pub(crate) fn is_item_allowed_for_blocking_review_cycle(
    cycle: &taskflow_proto::WorkspaceReviewCycle,
    item_id: &str,
) -> bool {
    (matches!(
        cycle.status,
        taskflow_proto::WorkspaceReviewCycleStatus::Reviewing
            | taskflow_proto::WorkspaceReviewCycleStatus::Reverifying
    ) && cycle.current_review_item_id.as_deref() == Some(item_id))
        || (cycle.status == taskflow_proto::WorkspaceReviewCycleStatus::Remediating
            && cycle.current_remediate_item_id.as_deref() == Some(item_id))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn replay_deferred_post_commit_for_review_cycle_source(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: Option<&crate::subsession_lifecycle::WorkspaceReclaimLocks>,
    ws_id: &str,
    source_item_id: &str,
    reclaimed_main_review: bool,
) {
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };
    let Ok(src_item) = lease.get_task_item(source_item_id).await else {
        return;
    };
    let Ok(fresh_ws) = lease.get_workspace(ws_id).await else {
        return;
    };
    let deferred_anchors: Vec<taskflow_proto::DataRepoAnchor> = fresh_ws
        .process_data_store
        .as_ref()
        .filter(|p| p.enabled)
        .map(|pds| {
            pds.effective_repos()
                .into_iter()
                .filter(|r| r.enabled)
                .map(|r| {
                    let st_opt = fresh_ws
                        .data_repos_state
                        .iter()
                        .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
                    let sha = st_opt.and_then(|s| s.head_sha.clone());
                    let branch = st_opt
                        .and_then(|s| s.branch.clone())
                        .filter(|b| !b.trim().is_empty())
                        .unwrap_or_else(|| r.base_ref.clone());
                    taskflow_proto::DataRepoAnchor {
                        repo_id: r.repo_id,
                        mount_path: r.mount_path,
                        git_repo_url: r.git_repo_url,
                        branch,
                        head_sha: sha,
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    let _ = Box::pin(
        crate::subsession_lifecycle::apply_auto_draft_delivery_bindings_in_db(
            repo_handle,
            ws_id,
            &src_item.item_id,
            reclaimed_main_review,
            fresh_ws.data_repo_head_sha.as_deref(),
            &deferred_anchors,
            src_item.structured_outcome.as_ref(),
        ),
    )
    .await;
    let _ = Box::pin(
        crate::subsession_lifecycle::refresh_draft_handover_status_if_linked(
            repo_handle,
            git_handle,
            dispatch_locks,
            transport,
            control_advertise_url,
            ws_id,
            &src_item.item_id,
            src_item.status,
            src_item.structured_outcome.as_ref(),
            src_item.last_error.as_deref(),
        ),
    )
    .await;
    if let Some(reclaims) = inflight_reclaims {
        Box::pin(
            crate::subsession_lifecycle::handle_post_commit_subsession_lifecycle(
                repo_handle,
                git_handle,
                transport,
                control_advertise_url,
                reclaims,
                dispatch_locks,
                ws_id,
                &src_item.item_id,
                src_item.status,
                src_item.structured_outcome.as_ref(),
                src_item.last_error.as_deref(),
                reclaimed_main_review,
                false,
            ),
        )
        .await;
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn replay_deferred_draft_handover_on_review_pass(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: Option<&crate::subsession_lifecycle::WorkspaceReclaimLocks>,
    ws_id: &str,
    rev_item_id: &str,
    reclaimed_main_review: bool,
) {
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };
    let Ok(cycles) = lease.list_workspace_review_cycles(ws_id, 5).await else {
        return;
    };
    let Some(released_cyc) = cycles.into_iter().find(|c| {
        matches!(
            c.status,
            taskflow_proto::WorkspaceReviewCycleStatus::Passed
                | taskflow_proto::WorkspaceReviewCycleStatus::Failed
        ) && (c.current_review_item_id.as_deref() == Some(rev_item_id)
            || c.current_remediate_item_id.as_deref() == Some(rev_item_id))
    }) else {
        return;
    };
    drop(lease);
    Box::pin(replay_deferred_post_commit_for_review_cycle_source(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        inflight_reclaims,
        ws_id,
        &released_cyc.source_item_id,
        reclaimed_main_review,
    ))
    .await;
}

pub(crate) async fn resolve_activation_runnable_item(
    lease: &TaskFlowRepo,
    workspace_id: &str,
    preferred_item_id: Option<&str>,
) -> (
    Option<taskflow_proto::WorkTask>,
    Option<taskflow_proto::TaskItem>,
) {
    let blocking_review = lease
        .get_blocking_review_cycle(workspace_id)
        .await
        .ok()
        .flatten();
    let preferred_is_guard_autofix = if blocking_review.is_none()
        && let Some(pid) = preferred_item_id
    {
        lease.get_task_item(pid).await.ok().is_some_and(|it| {
            it.workspace_id == workspace_id
                && it.status == TaskItemStatus::Ready
                && it.is_multiturn_acp()
                && it
                    .acp_driver_config()
                    .is_some_and(|cfg| cfg.guard_auto_fix.is_some())
        })
    } else {
        false
    };
    let preferred_allowed_during_review = blocking_review.as_ref().is_some_and(|cycle| {
        preferred_item_id.is_some_and(|pid| is_item_allowed_for_blocking_review_cycle(cycle, pid))
    }) || preferred_is_guard_autofix;
    if lease.is_pre_checkpoint_settlement_in_flight(workspace_id) {
        return (None, None);
    }
    let review_eval_in_flight = lease.is_workspace_post_turn_closure_in_flight(workspace_id);
    if review_eval_in_flight && !preferred_allowed_during_review {
        return (None, None);
    }
    let candidate = if let Some(pref_id) = preferred_item_id
        && let Ok(Some((t, i))) = lease
            .next_runnable_item_preferring(workspace_id, Some(pref_id))
            .await
        && (i.item_id == pref_id || i.is_auto_dispatch_enabled())
    {
        Some((t, i))
    } else {
        match lease.next_auto_dispatchable_item(workspace_id).await {
            Ok(Some((t, i))) => Some((t, i)),
            _ => None,
        }
    };
    let Some((t, i)) = candidate else {
        return (None, None);
    };
    if review_eval_in_flight && preferred_item_id != Some(i.item_id.as_str()) {
        return (None, None);
    }
    if let Some(ref cycle) = blocking_review
        && !is_item_allowed_for_blocking_review_cycle(cycle, &i.item_id)
    {
        return (None, None);
    }
    (Some(t), Some(i))
}

#[allow(clippy::too_many_arguments)]
async fn build_activate_workspace_request(
    lease: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    ws: &taskflow_proto::Workspace,
    control_advertise_url: Option<&str>,
    git_repo_url: String,
    git_base_ref: String,
    scoped_git_token: Option<String>,
    active_task: Option<taskflow_proto::WorkTask>,
    active_item: Option<taskflow_proto::TaskItem>,
) -> TaskFlowResult<ActivateWorkspaceRequest> {
    let mut completed_task_refs = std::collections::BTreeMap::new();
    if let Ok(all_tasks) = lease.list_work_tasks(&ws.workspace_id).await {
        for t in all_tasks {
            if t.status == TaskStatus::Completed {
                completed_task_refs.insert(
                    t.task_id.clone(),
                    format!(".taskflow/outcomes/{}.json", t.task_id),
                );
            }
        }
    }
    let source_branch = if ws.current_epoch > 0 {
        Some(format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch))
    } else {
        None
    };
    let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(
        lease,
        ws.process_data_store.as_ref(),
    )
    .await;
    let resolved_resources = if ws.resource_bundle_digest.is_some() {
        lease
            .build_workspace_resources_payload(&ws.workspace_id)
            .await
            .ok()
    } else {
        None
    };
    let resolved_shared_context = if ws.shared_context_digest.is_some() {
        let git_opt = git_handle.and_then(|gh| gh.acquire().ok());
        Box::pin(
            crate::shared_context_sync::resolve_workspace_shared_context_for_sync(
                lease,
                git_opt.as_deref(),
                ws,
            ),
        )
        .await
        .ok()
    } else {
        None
    };
    let effective_scoped_tok =
        crate::resource_sync::resolve_external_git_token(lease, &ws.git_source, scoped_git_token)
            .await;
    let effective_governance_policy = lease
        .compile_effective_governance_policy(&ws.workspace_id)
        .await?;
    let effective_gov_rev = effective_governance_policy
        .as_ref()
        .map_or(ws.governance_policy_revision, |p| p.policy_revision);
    Ok(ActivateWorkspaceRequest {
        workspace_id: ws.workspace_id.clone(),
        new_epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        checkout_sha: ws.head_commit_sha.clone(),
        expected_context_revision: Some(ws.context_revision),
        expected_context_digest: ws.context_digest_sha256.clone(),
        source_branch,
        mode: MigrationMode::LiveCheckpoint,
        runtime_spec: WorkspaceRuntimeSpec {
            name: ws.name.clone(),
            work_dir: Some(ws.work_dir.clone()),
            common_goal: ws.common_goal.clone(),
            retention_policy: ws.retention_policy.clone(),
            git_repo_url,
            git_base_ref,
            disk_quota_mb: ws.disk_quota_mb,
            default_input_timeout: ws.default_input_timeout.clone(),
            allow_auto_plan_mutation: ws.allow_auto_plan_mutation,
            active_task,
            active_item,
            completed_task_refs,
            process_data_store: resolved_pds,
            expected_data_branch: ws
                .process_data_store
                .as_ref()
                .and_then(|p| p.effective_branch())
                .or_else(|| ws.data_repo_branch.clone()),
            expected_data_sha: None,
            expected_data_repos: Vec::new(),
            default_acp_profile: ws.default_acp_profile.clone(),
            default_acp_model: ws.default_acp_model.clone(),
            default_acp_thought_level: ws.default_acp_thought_level.clone(),
            orchestrator_api_url: control_advertise_url
                .map(str::trim)
                .filter(|u| !u.is_empty())
                .map(|u| u.trim_end_matches('/').to_string()),
            orchestrator_token: Some(lease.derive_orchestrator_token(&ws.workspace_id)),
            context_manifest: ws.context_manifest.clone(),
            metadata_version: ws.metadata_version,
            governance_policy_revision: effective_gov_rev,
            effective_governance_policy,
            data_repo_exports: lease
                .get_workspace_context_export_if_enabled(&ws.workspace_id)
                .await
                .ok()
                .flatten()
                .map(|p| p.data_repo_exports)
                .unwrap_or_default(),
        },
        scoped_git_token: effective_scoped_tok,
        resolved_resources,
        resolved_shared_context,
        initial_runtime_seq: ws.runtime_seq,
    })
}

#[allow(clippy::too_many_arguments)]
async fn persist_activate_workspace_response(
    lease: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    node_id: &str,
    ep: &str,
    ws: &taskflow_proto::Workspace,
    act_req: &ActivateWorkspaceRequest,
    act_resp: &ActivateWorkspaceResponse,
    active_item_id: Option<&str>,
) {
    if !act_resp.checked_out_sha.trim().is_empty()
        && ws.node_synced_commit_sha.as_deref() != Some(act_resp.checked_out_sha.as_str())
    {
        let _ = lease
            .mark_workspace_node_synced(&ws.workspace_id, &act_resp.checked_out_sha)
            .await;
    }
    let _ = lease
        .mark_workspace_governance_synced(
            &ws.workspace_id,
            act_req.runtime_spec.governance_policy_revision,
        )
        .await;
    if let Some(ref res_payload) = act_req.resolved_resources {
        if let Err(err) = lease
            .mark_workspace_resource_synced(
                &ws.workspace_id,
                act_req.new_epoch,
                res_payload.bundle_digest.as_deref(),
            )
            .await
        {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                epoch = act_req.new_epoch,
                error = %err,
                "failed persisting synced resource digest after reactivation"
            );
        }
    } else if ws.resource_bundle_digest.is_some() {
        if let Err(err) = crate::resource_sync::sync_workspace_resources_to_node(
            lease, transport, ws, node_id, ep,
        )
        .await
        {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                error = %err,
                "post-reactivate resources/sync failed; heartbeat will retry"
            );
        }
    }
    if let Some(ref sc_payload) = act_req.resolved_shared_context {
        if let Err(err) = lease
            .mark_workspace_shared_context_synced(
                &ws.workspace_id,
                act_req.new_epoch,
                sc_payload.bundle_digest.as_deref(),
            )
            .await
        {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                epoch = act_req.new_epoch,
                error = %err,
                "failed persisting synced shared context digest after reactivation"
            );
        }
    }
    let post_act_ws = lease.get_workspace(&ws.workspace_id).await.ok();
    if let Some(ref fresh_ws) = post_act_ws
        && crate::shared_context_sync::can_run_post_activate_shared_context_catchup(
            fresh_ws,
            node_id,
            act_req.new_epoch,
            &act_req.instance_token,
            active_item_id,
            act_resp.status,
            true,
        )
    {
        let git_lease = match git_handle {
            Some(gh) => match gh.acquire() {
                Ok(lease) => Some(lease),
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %fresh_ws.workspace_id,
                        error = %err,
                        "failed acquiring builtin-git lease for post-reactivate shared-context/sync; heartbeat will retry"
                    );
                    None
                }
            },
            None => None,
        };
        let can_sync = git_handle.is_none() || git_lease.is_some();
        if can_sync
            && let Err(err) = Box::pin(
                crate::shared_context_sync::sync_workspace_shared_context_to_node(
                    lease,
                    git_lease.as_deref(),
                    transport,
                    fresh_ws,
                    node_id,
                    ep,
                ),
            )
            .await
        {
            tracing::warn!(
                workspace_id = %fresh_ws.workspace_id,
                error = %err,
                "post-reactivate shared-context/sync failed; heartbeat will retry"
            );
        }
    }
    if act_resp.active_data_dir.is_some()
        || act_resp.checked_out_data_sha.is_some()
        || !act_resp.data_repos_state.is_empty()
    {
        let _ = lease
            .update_workspace_data_repos_state(
                &ws.workspace_id,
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
    if let Some(iid) = active_item_id {
        let (ws_primary, heads_map) = crate::control_http::writable_data_repo_heads_from_workspace(
            ws,
            Some(&act_resp.data_repos_state),
        );
        let primary_sha = act_resp
            .checked_out_data_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(ws_primary);
        if primary_sha.is_some() || !heads_map.is_empty() {
            let _ = lease
                .backfill_draft_dispatched_data_heads_if_missing(
                    &ws.workspace_id,
                    iid,
                    primary_sha,
                    &heads_map,
                )
                .await;
        }
    }
}

/// Lazily re-attaches a hosted workspace onto its assigned online agent without starting or
/// dispatching any task item, so live console SSE streams recover transparently after an agent
/// restart discarded warm reattach (for example due to a git HEAD mismatch).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReconcileTrigger {
    ReattachOrOffline,
    ConcurrentWriteRetry,
}

const CONCURRENT_RECONCILE_MIN_COMMIT_AGE_SECS: i64 = 10;

#[allow(clippy::too_many_arguments)]
pub(crate) async fn reconcile_orphan_builtin_git_head_if_needed(
    lease: &TaskFlowRepo,
    git: &BuiltinGitService,
    ws: &taskflow_proto::Workspace,
    branch_override: Option<&str>,
    trigger: ReconcileTrigger,
) -> TaskFlowResult<Option<taskflow_proto::Workspace>> {
    let GitRepoSource::BuiltinManaged { ref base_ref } = ws.git_source else {
        return Ok(None);
    };
    if ws.status == WorkspaceStatus::Migrating {
        return Ok(None);
    }
    let branch = match branch_override.map(str::trim).filter(|s| !s.is_empty()) {
        Some(b) => b.to_string(),
        None if ws.current_epoch > 0 => {
            format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch)
        }
        None => lease
            .list_workspace_states(&ws.workspace_id)
            .await
            .ok()
            .and_then(|states| states.into_iter().next())
            .map(|st| st.git_branch)
            .filter(|b| !b.is_empty())
            .unwrap_or_else(|| base_ref.clone()),
    };
    let Some(cand) = git
        .inspect_orphan_branch_advance(
            &ws.workspace_id,
            &branch,
            ws.current_epoch,
            ws.head_commit_sha.as_deref(),
            ws.context_revision,
        )
        .await?
    else {
        return Ok(None);
    };
    if trigger == ReconcileTrigger::ConcurrentWriteRetry {
        let commit_age_secs = cand
            .commit_timestamp_unix
            .map(|ts| chrono::Utc::now().timestamp().saturating_sub(ts))
            .unwrap_or(0);
        if (matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
        ) || matches!(
            cand.commit_reason,
            CommitReason::TaskOutcome | CommitReason::IdleSuspend
        )) && commit_age_secs < CONCURRENT_RECONCILE_MIN_COMMIT_AGE_SECS
        {
            tracing::debug!(
                workspace_id = %ws.workspace_id,
                branch = %cand.git_branch,
                status = ?ws.status,
                commit_sha = %cand.commit_sha,
                commit_reason = %cand.commit_reason.as_str(),
                commit_age_secs,
                min_age_secs = CONCURRENT_RECONCILE_MIN_COMMIT_AGE_SECS,
                "deferring orphan BuiltinGit reconcile while Agent POST /states may still be in flight"
            );
            return Ok(None);
        }
    }
    match lease
        .reconcile_orphan_builtin_git_head(
            &ws.workspace_id,
            ws.current_epoch,
            ws.head_commit_sha.as_deref(),
            cand.context_revision,
            &cand.git_branch,
            &cand.commit_sha,
            &cand.context_digest_sha256,
            cand.commit_reason,
        )
        .await
    {
        Ok(updated) => {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                branch = %cand.git_branch,
                prev_commit = ?ws.head_commit_sha,
                prev_rev = ws.context_revision,
                reconciled_commit = %cand.commit_sha,
                reconciled_rev = cand.context_revision,
                commits_ahead = cand.commits_ahead,
                commit_reason = %cand.commit_reason.as_str(),
                "reconciled orphaned BuiltinGit branch advance into authoritative state ledger"
            );
            Ok(Some(updated))
        }
        Err(TaskFlowError::Conflict(_)) => Ok(Some(lease.get_workspace(&ws.workspace_id).await?)),
        Err(e) => Err(e),
    }
}

async fn reattach_workspace_idle_on_agent(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    _dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
) -> Result<bool, TaskFlowError> {
    let Ok(lease) = repo_handle.acquire() else {
        return Err(TaskFlowError::Internal(
            "storage repo handle unavailable".into(),
        ));
    };
    let ws_preflight = lease.get_workspace(workspace_id).await?;
    if !matches!(
        ws_preflight.status,
        WorkspaceStatus::Idle
            | WorkspaceStatus::Active
            | WorkspaceStatus::AwaitingInput
            | WorkspaceStatus::Blocked
    ) || ws_preflight.current_epoch <= 0
        || ws_preflight.assigned_node_id.is_none()
    {
        return Ok(false);
    }
    if lease.is_workspace_activating_on_node(workspace_id, ws_preflight.assigned_node_id.as_deref())
        || lease.has_inflight_migration(workspace_id).await?
    {
        return Ok(false);
    }

    let _ws_guard = lease.acquire_workspace_dispatch_lock(workspace_id).await;
    let mut ws = lease.get_workspace(workspace_id).await?;
    if !matches!(
        ws.status,
        WorkspaceStatus::Idle
            | WorkspaceStatus::Active
            | WorkspaceStatus::AwaitingInput
            | WorkspaceStatus::Blocked
    ) || ws.current_epoch <= 0
    {
        return Ok(false);
    }
    let Some(node_id_owned) = ws.assigned_node_id.clone() else {
        return Ok(false);
    };
    let node_id = node_id_owned.as_str();
    if lease.is_workspace_activating_on_node(workspace_id, Some(node_id))
        || lease.has_inflight_migration(workspace_id).await?
    {
        return Ok(false);
    }
    if lease
        .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
        .await?
        .is_some()
    {
        return Ok(false);
    }
    let Ok(node_view) = lease.get_node(node_id).await else {
        return Ok(false);
    };
    if !transport.is_node_live_reachable(&node_view.node).await {
        return Ok(false);
    }
    let ep = node_view.node.endpoint.trim_end_matches('/').to_string();

    let effective_adv = transport
        .resolve_control_base_for_node(control_advertise_url, node_id)
        .await;
    let (git_repo_url, git_base_ref, scoped_git_token) = resolve_git_activation_source_async(
        git_handle,
        &ws.git_source,
        &ws.workspace_id,
        node_id,
        ws.current_epoch,
        effective_adv.as_deref(),
    )
    .await;
    if let Some(gh) = git_handle
        && let Ok(gl) = gh.acquire()
    {
        match reconcile_orphan_builtin_git_head_if_needed(
            &lease,
            &gl,
            &ws,
            None,
            ReconcileTrigger::ReattachOrOffline,
        )
        .await
        {
            Ok(Some(reconciled)) => ws = reconciled,
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws.workspace_id,
                    error = %err,
                    "orphan BuiltinGit head check failed before idle reattach; continuing with current ledger"
                );
            }
        }
    }
    let act_req = Box::pin(build_activate_workspace_request(
        &lease,
        git_handle,
        &ws,
        effective_adv.as_deref(),
        git_repo_url,
        git_base_ref,
        scoped_git_token,
        None,
        None,
    ))
    .await?;

    let _act_guard = lease.enter_workspace_activating(&ws.workspace_id);
    let act_timeout = if ws.process_data_store.as_ref().is_some_and(|p| p.enabled) {
        Duration::from_secs(1230)
    } else {
        Duration::from_secs(990)
    };
    let act_path = "/agent/v1/workspaces/activate";
    match transport
        .post_json(node_id, act_path, &act_req, Some(act_timeout))
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(act_resp) = resp.json::<ActivateWorkspaceResponse>().await {
                Box::pin(persist_activate_workspace_response(
                    &lease, git_handle, transport, node_id, &ep, &ws, &act_req, &act_resp, None,
                ))
                .await;
            }
            let _ = lease
                .reconcile_idle_if_no_active_items(
                    &ws.workspace_id,
                    node_id,
                    ws.current_epoch,
                    ws.instance_token.as_deref(),
                )
                .await;
            tracing::info!(
                workspace_id = %ws.workspace_id,
                node_id = %node_id,
                epoch = ws.current_epoch,
                "lazily re-attached idle workspace on agent for live stream"
            );
            Ok(true)
        }
        Ok(resp) => {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                node_id = %node_id,
                status = %st,
                body = %body,
                "lazy workspace re-attach on agent returned non-success"
            );
            if st != reqwest::StatusCode::CONFLICT
                && st != reqwest::StatusCode::SERVICE_UNAVAILABLE
                && ws.process_data_store.as_ref().is_some_and(|p| p.enabled)
                && ws.active_data_dir.is_none()
            {
                let err_msg =
                    format!("reactivate workspace node {node_id} {act_path} returned {st}: {body}");
                let (_decoded_err, stored_err) =
                    decode_agent_http_error_with_storage_msg(node_id, st, &body, err_msg);
                if let Ok(cur_ws) = lease.get_workspace(&ws.workspace_id).await
                    && cur_ws.assigned_node_id.as_deref() == Some(node_id)
                    && cur_ws.current_epoch == ws.current_epoch
                    && cur_ws.active_data_dir.is_none()
                    && matches!(
                        cur_ws.status,
                        WorkspaceStatus::Active | WorkspaceStatus::Idle
                    )
                {
                    let _ = lease
                        .set_workspace_status(
                            &ws.workspace_id,
                            WorkspaceStatus::Paused,
                            Some(&stored_err),
                        )
                        .await;
                }
            }
            Ok(false)
        }
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                node_id = %node_id,
                error = %err,
                "lazy workspace re-attach request to agent failed"
            );
            Ok(false)
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn reactivate_fenced_workspace(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ep: &str,
    workspace_id: &str,
    expected_node_id: &str,
    expected_epoch: i64,
    expected_instance_token: Option<&str>,
    git_repo_url: String,
    git_base_ref: String,
    scoped_git_token: Option<String>,
    preferred_item_id: Option<&str>,
) -> Result<bool, TaskFlowError> {
    reactivate_fenced_workspace_with_rollback(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        ep,
        workspace_id,
        expected_node_id,
        expected_epoch,
        expected_instance_token,
        git_repo_url,
        git_base_ref,
        scoped_git_token,
        preferred_item_id,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn reactivate_fenced_workspace_with_rollback(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ep: &str,
    workspace_id: &str,
    expected_node_id: &str,
    expected_epoch: i64,
    expected_instance_token: Option<&str>,
    git_repo_url: String,
    git_base_ref: String,
    scoped_git_token: Option<String>,
    preferred_item_id: Option<&str>,
    explicit_rollback: Option<(WorkspaceStatus, &[TaskItemRollbackSnapshot])>,
) -> Result<bool, TaskFlowError> {
    let Ok(lease) = repo_handle.acquire() else {
        return Err(TaskFlowError::Internal(
            "storage repo handle unavailable".into(),
        ));
    };
    let mut ws = lease.get_workspace(workspace_id).await?;
    if !matches!(
        ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Blocked
    ) || ws.assigned_node_id.as_deref() != Some(expected_node_id)
        || ws.current_epoch != expected_epoch
        || expected_instance_token.is_some_and(|tok| ws.instance_token.as_deref() != Some(tok))
    {
        return Ok(false);
    }
    if let Some(gh) = git_handle
        && let Ok(gl) = gh.acquire()
    {
        match reconcile_orphan_builtin_git_head_if_needed(
            &lease,
            &gl,
            &ws,
            None,
            ReconcileTrigger::ReattachOrOffline,
        )
        .await
        {
            Ok(Some(reconciled)) => ws = reconciled,
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws.workspace_id,
                    error = %err,
                    "orphan BuiltinGit head check failed before fenced reactivation; continuing with current ledger"
                );
            }
        }
    }
    let (active_task, active_item) =
        resolve_activation_runnable_item(&lease, workspace_id, preferred_item_id).await;
    let active_item_id = active_item.as_ref().map(|i| i.item_id.clone());
    let has_active_item = active_item.is_some();
    let effective_adv = transport
        .resolve_control_base_for_node(control_advertise_url, expected_node_id)
        .await;
    let act_req = Box::pin(build_activate_workspace_request(
        &lease,
        git_handle,
        &ws,
        effective_adv.as_deref(),
        git_repo_url,
        git_base_ref,
        scoped_git_token,
        active_task,
        active_item,
    ))
    .await?;

    let _act_guard = lease.enter_workspace_activating(workspace_id);
    let act_path = "/agent/v1/workspaces/activate";
    match transport
        .post_json(
            expected_node_id,
            act_path,
            &act_req,
            Some(Duration::from_secs(1230)),
        )
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(act_resp) = resp.json::<ActivateWorkspaceResponse>().await {
                Box::pin(persist_activate_workspace_response(
                    &lease,
                    git_handle,
                    transport,
                    expected_node_id,
                    ep,
                    &ws,
                    &act_req,
                    &act_resp,
                    active_item_id.as_deref(),
                ))
                .await;
                tracing::info!(
                    workspace_id = %workspace_id,
                    epoch = act_resp.epoch,
                    status = ?act_resp.status,
                    "re-activated fenced workspace on resume"
                );
            } else {
                tracing::info!(
                    workspace_id = %workspace_id,
                    "re-activated fenced workspace on resume"
                );
            }
            if let Some(ref iid) = active_item_id {
                let _ = lease
                    .mark_item_dispatched_running_with_options(
                        workspace_id,
                        iid,
                        expected_epoch,
                        true,
                    )
                    .await;
            }
            if !has_active_item
                && let Ok(cur_ws) = lease.get_workspace(workspace_id).await
                && matches!(
                    cur_ws.status,
                    WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Blocked
                )
                && cur_ws.assigned_node_id.as_deref() == Some(expected_node_id)
                && cur_ws.current_epoch == expected_epoch
                && expected_instance_token
                    .is_none_or(|tok| cur_ws.instance_token.as_deref() == Some(tok))
            {
                let _ = lease
                    .set_workspace_status(workspace_id, WorkspaceStatus::Idle, None)
                    .await;
            }
            Ok(true)
        }
        Ok(resp) => {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let err_msg = format!(
                "reactivate workspace node {expected_node_id} {act_path} returned {st}: {body}"
            );
            let (decoded_err, stored_err) = decode_agent_http_error_with_storage_msg(
                expected_node_id,
                st,
                &body,
                err_msg.clone(),
            );
            tracing::warn!(workspace_id = %workspace_id, error = %err_msg, "failed to reactivate fenced workspace on resume");
            let (restore_status, restore_items) = match explicit_rollback {
                Some((restore_st, items)) => (restore_st, items),
                None => (
                    if ws.status == WorkspaceStatus::Paused {
                        WorkspaceStatus::Paused
                    } else {
                        WorkspaceStatus::Blocked
                    },
                    &[][..],
                ),
            };
            let _ = lease
                .rollback_workspace_start_action(
                    workspace_id,
                    restore_status,
                    Some(expected_node_id),
                    Some(expected_epoch),
                    expected_instance_token,
                    &stored_err,
                    restore_items,
                )
                .await;
            Err(decoded_err)
        }
        Err(e) => {
            let err_msg = format!("reactivate workspace node {expected_node_id} {act_path}: {e}");
            tracing::warn!(workspace_id = %workspace_id, error = %err_msg, "failed to reactivate fenced workspace on resume");
            let (restore_status, restore_items) = match explicit_rollback {
                Some((restore_st, items)) => (restore_st, items),
                None => (
                    if ws.status == WorkspaceStatus::Paused {
                        WorkspaceStatus::Paused
                    } else {
                        WorkspaceStatus::Blocked
                    },
                    &[][..],
                ),
            };
            let _ = lease
                .rollback_workspace_start_action(
                    workspace_id,
                    restore_status,
                    Some(expected_node_id),
                    Some(expected_epoch),
                    expected_instance_token,
                    &err_msg,
                    restore_items,
                )
                .await;
            Err(TaskFlowError::Conflict(err_msg))
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn maybe_auto_review_and_followup_draft(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    deferred_dispatches: &DeferredDispatchMap,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    completed_item_id: &str,
    post_commit_closure_guard: &mut Option<taskflow_storage::PostCommitClosureGateGuard>,
) -> bool {
    let Ok(lease) = repo_handle.acquire() else {
        return false;
    };
    let Ok(Some(draft)) = lease
        .find_dispatched_draft_by_item(workspace_id, completed_item_id)
        .await
    else {
        return false;
    };
    if draft.status != DraftStatus::Dispatched
        || draft.dispatched_mode != Some(DraftDispatchMode::WorkTask)
    {
        return false;
    }
    let Ok(settings) = lease.get_draft_triage_settings().await else {
        return false;
    };
    if !settings.auto_review_enabled {
        return false;
    }
    let Ok(completed_item) = lease.get_task_item(completed_item_id).await else {
        return false;
    };
    if completed_item.status != TaskItemStatus::Completed {
        return false;
    }

    let ws_opt = lease.get_workspace(workspace_id).await.ok();
    let compiled_governance_policy = lease
        .compile_effective_governance_policy(workspace_id)
        .await
        .ok()
        .flatten();
    let effective_review_policy = compiled_governance_policy
        .as_ref()
        .map(|p| p.review_policy.clone());

    let (common_goal, t0_charter_excerpt, diff_stat_summary) = if settings.mode
        == taskflow_proto::DraftTriageMode::LlmApi
    {
        let common_goal = ws_opt
            .as_ref()
            .map(|w| w.common_goal.clone())
            .filter(|s| !s.trim().is_empty());
        let mut t0_buf = String::new();
        if let Some(ref ws) = ws_opt
            && let GitRepoSource::BuiltinManaged { .. } = ws.git_source
            && let Some(ref head_sha) = ws.head_commit_sha
            && let Some(gh) = git_handle
            && let Ok(gl) = gh.acquire()
        {
            let effective_manifest = ws.context_manifest.clone().unwrap_or_default();
            for rel in effective_manifest.tier0_charter_files.iter().take(2) {
                if let Ok(Some(bytes)) = gl.read_file_at_commit(workspace_id, head_sha, rel).await {
                    let text = String::from_utf8_lossy(&bytes);
                    let clean = text.trim();
                    if !clean.is_empty() {
                        if !t0_buf.is_empty() {
                            t0_buf.push_str("\n---\n");
                        }
                        let take = clean.chars().take(1200).collect::<String>();
                        t0_buf.push_str(&format!("[{rel}]\n{take}"));
                        if t0_buf.chars().count() >= 1500 {
                            break;
                        }
                    }
                }
            }
        }
        let t0_charter_excerpt = if t0_buf.is_empty() {
            None
        } else {
            Some(t0_buf.chars().take(1500).collect())
        };
        let diff_stat_summary = if let Some(ref ws) = ws_opt
            && !matches!(
                ws.status,
                WorkspaceStatus::Unbound | WorkspaceStatus::Migrating
            )
            && let Some(ref node_id) = ws.assigned_node_id
            && let Ok(node) = lease.get_node(node_id).await
            && node.node.admin_status == taskflow_proto::NodeAdminStatus::Online
            && node.node.health_status == taskflow_proto::NodeHealthStatus::Healthy
            && !node.node.endpoint.trim().is_empty()
            && !taskflow_proto::is_sim_endpoint(&node.node.endpoint)
            && transport.is_node_live_reachable(&node.node).await
            && let Some(gh) = git_handle
        {
            let sanitize_sha = |raw: Option<&str>| -> Option<String> {
                raw.map(str::trim)
                    .filter(|s| {
                        (7..=40).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_hexdigit())
                    })
                    .map(|s| s.to_ascii_lowercase())
            };
            let pds_enabled = ws.process_data_store.as_ref().is_some_and(|p| p.enabled);
            let ws_review_base_sha = sanitize_sha(draft.dispatched_commit_sha.as_deref());
            let data_review_base_sha = if pds_enabled {
                sanitize_sha(draft.dispatched_data_repo_head_sha.as_deref())
            } else {
                None
            };
            let data_base_shas_json = if pds_enabled && !draft.dispatched_data_repo_heads.is_empty()
            {
                let mut map = std::collections::BTreeMap::new();
                for (k, v) in &draft.dispatched_data_repo_heads {
                    if let Some(clean_v) = sanitize_sha(Some(v.as_str())) {
                        map.insert(k.clone(), clean_v);
                    }
                }
                (!map.is_empty())
                    .then(|| serde_json::to_string(&map).ok())
                    .flatten()
            } else {
                None
            };
            crate::control_http::fetch_live_workspace_git_status(
                repo_handle,
                gh,
                transport,
                control_advertise_url,
                ws,
                &node,
                &taskflow_proto::WorkspaceGitStatusQuery {
                    refresh_remote: false,
                    scope: if pds_enabled {
                        taskflow_proto::GitStatusScopeFilter::All
                    } else {
                        taskflow_proto::GitStatusScopeFilter::Workspace
                    },
                    force: false,
                    include_diff_stat: true,
                    include_diff_patch: false,
                    base_sha: None,
                    workspace_base_sha: ws_review_base_sha,
                    data_base_sha: data_review_base_sha,
                    repo_id: None,
                    data_base_shas: data_base_shas_json,
                },
                std::time::Duration::from_secs(6),
            )
            .await
            .ok()
            .and_then(|res| compose_auto_review_diff_stat_summary(&res))
        } else {
            None
        };
        (common_goal, t0_charter_excerpt, diff_stat_summary)
    } else {
        (
            ws_opt
                .as_ref()
                .map(|w| w.common_goal.clone())
                .filter(|s| !s.trim().is_empty()),
            None,
            None,
        )
    };

    let managed_subsessions = lease
        .list_workspace_managed_subsessions(workspace_id)
        .await
        .unwrap_or_default();
    let evidence = crate::draft_triage::AutoReviewEvidence {
        turn_harvest: completed_item.turn_harvest.clone(),
        diff_stat_summary,
        t0_charter_excerpt,
        common_goal,
        guard_runs: completed_item.guard_runs.clone(),
        effective_review_policy: effective_review_policy.clone(),
        prior_auto_followup_count: draft.followup_count,
        managed_subsessions,
    };

    let verdict = crate::draft_triage::review_completed_draft_execution(
        &lease,
        &draft,
        &completed_item,
        &settings,
        Some(&evidence),
    )
    .await;

    if verdict.passed {
        let _ = lease
            .record_draft_review_result(
                &draft.draft_id,
                completed_item_id,
                "PASSED",
                Some(&verdict.summary),
            )
            .await;
        return false;
    }

    if verdict.awaiting_human_action {
        let _ = lease
            .record_draft_review_result(
                &draft.draft_id,
                completed_item_id,
                "AWAITING_HUMAN_ACTION",
                Some(&verdict.summary),
            )
            .await;
        return false;
    }

    let max_rounds = if let Some(ref rp) = effective_review_policy {
        settings
            .auto_review_max_followups
            .min(u32::from(rp.max_fix_rounds))
    } else {
        settings.auto_review_max_followups.clamp(1, 3)
    };
    if draft.followup_count >= max_rounds {
        let note = format!(
            "已达自动补充上限（{} 轮），仍检测到可能遗漏：{}",
            max_rounds, verdict.summary
        );
        let _ = lease
            .record_draft_review_result(
                &draft.draft_id,
                completed_item_id,
                "GAPS_FOUND",
                Some(&note),
            )
            .await;
        return false;
    }

    // Re-verify the draft is still pointing at the exact same completed item before creating a
    // follow-up, avoiding races with concurrent manual acceptance, reopen, or manual follow-up.
    let Ok(latest_draft) = lease.get_draft(&draft.draft_id).await else {
        return false;
    };
    if latest_draft.status != DraftStatus::Dispatched
        || latest_draft.dispatched_item_id.as_deref() != Some(completed_item_id)
    {
        return false;
    }

    let note = format!("[{}] {}", verdict.provider, verdict.summary);
    match crate::draft_http::create_draft_followup_item(
        &lease,
        crate::draft_http::DraftFollowupParams {
            draft_id: &draft.draft_id,
            expected_item_id: Some(completed_item_id),
            instruction: verdict.followup_instruction.as_deref(),
            include_unchecked_action_items: verdict
                .followup_instruction
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty(),
            agent_profile_override: None,
            trigger_immediately: true,
            review_status: Some("AUTO_FOLLOWUP_TRIGGERED"),
            review_note: Some(&note),
        },
    )
    .await
    {
        Ok(created) => {
            tracing::info!(
                draft_id = %draft.draft_id,
                workspace_id = %workspace_id,
                new_item_id = %created.item_id,
                followup_round = created.followup_round,
                provider = %verdict.provider,
                "auto-review detected execution gaps; triggered follow-up execution"
            );
            drop(post_commit_closure_guard.take());
            let dispatch_res = dispatch_next_runnable_item_inner(
                repo_handle,
                git_handle,
                dispatch_locks,
                transport,
                control_advertise_url,
                workspace_id,
                Some(&created.item_id),
                false,
            )
            .await;
            if matches!(
                dispatch_res,
                Ok(DispatchAttempt::Busy) | Err(TaskFlowError::Conflict(_))
            ) {
                enqueue_deferred_dispatch_map(
                    deferred_dispatches,
                    workspace_id,
                    created.item_id,
                    false,
                );
            }
            true
        }
        Err(err) => {
            tracing::warn!(
                draft_id = %draft.draft_id,
                workspace_id = %workspace_id,
                error = %err,
                "auto-review failed to create follow-up execution item"
            );
            let _ = lease
                .record_draft_review_result(
                    &draft.draft_id,
                    completed_item_id,
                    "GAPS_FOUND",
                    Some(&format!(
                        "自动补充创建失败（{err}）；核验结论：{}",
                        verdict.summary
                    )),
                )
                .await;
            false
        }
    }
}

const AUTO_REVIEW_DIFF_STAT_MAX_BYTES: usize = 4096;
const PREFLIGHT_MISSING_DEP_MARKER: &str = "[PREFLIGHT_MISSING_DEPENDENCY]";
const MULTITURN_AUTOFIX_TAIL_MAX_CHARS: usize = 600;

fn strip_ansi_and_control_chars(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    for c in chars.by_ref() {
                        if ('@'..='~').contains(&c) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    while let Some(c) = chars.next() {
                        if c == '\x07' {
                            break;
                        }
                        if c == '\x1b' && chars.peek().copied() == Some('\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            }
            continue;
        }
        if ch == '\n' || ch == '\t' || !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

fn clip_guard_output_preview(raw: &str, max_chars: usize) -> String {
    let cleaned = strip_ansi_and_control_chars(raw);
    let trimmed = cleaned.trim();
    if max_chars == 0 {
        return String::new();
    }
    let total_chars = trimmed.chars().count();
    if total_chars <= max_chars {
        return trimmed.to_string();
    }
    if max_chars < 40 {
        return trimmed.chars().take(max_chars).collect();
    }
    let max_marker_chars = format!("\n... (省略 {total_chars} 字符) ...\n")
        .chars()
        .count();
    let content_budget = max_chars.saturating_sub(max_marker_chars);
    if content_budget < 2 {
        return trimmed.chars().take(max_chars).collect();
    }
    let head_chars = (content_budget * 6) / 10;
    let tail_chars = content_budget.saturating_sub(head_chars);
    let head_end = trimmed
        .char_indices()
        .nth(head_chars)
        .map(|(idx, _)| idx)
        .unwrap_or(trimmed.len());
    let tail_start = if tail_chars == 0 {
        trimmed.len()
    } else {
        trimmed
            .char_indices()
            .rev()
            .nth(tail_chars - 1)
            .map(|(idx, _)| idx)
            .unwrap_or(0)
    };
    if tail_start <= head_end {
        return trimmed.to_string();
    }
    let omitted = total_chars.saturating_sub(head_chars + tail_chars);
    format!(
        "{}\n... (省略 {omitted} 字符) ...\n{}",
        &trimmed[..head_end],
        &trimmed[tail_start..]
    )
}

fn is_preflight_missing_guard_evidence(g: &GuardRunEvidence) -> bool {
    g.output_tail_redacted
        .trim_start()
        .starts_with(PREFLIGHT_MISSING_DEP_MARKER)
        && (g.status == GuardRunStatus::Error || matches!(g.exit_code, Some(127) | Some(9009)))
}

fn is_cancelled_guard_evidence(g: &GuardRunEvidence) -> bool {
    g.status == GuardRunStatus::Error
        && g.output_tail_redacted
            .trim_start()
            .starts_with("[CANCELLED]")
}

fn is_infra_non_code_guard_failure(g: &GuardRunEvidence) -> bool {
    if g.status == taskflow_proto::GuardRunStatus::TimedOut {
        return true;
    }
    let tail_low = g.output_tail_redacted.to_ascii_lowercase();
    tail_low.contains("[missing_tool:")
        || (tail_low.contains("spawnsync") && tail_low.contains("enoent"))
}

pub(crate) fn filter_actionable_required_guard_failures<'a>(
    guard_runs: &'a [GuardRunEvidence],
    policy: &EffectiveGovernancePolicy,
) -> Vec<&'a GuardRunEvidence> {
    let active_required_ids: HashSet<String> = policy
        .guard_rules
        .iter()
        .filter(|r| r.enforcement == GuardEnforcementMode::Required)
        .map(|r| r.rule_id.trim().to_ascii_lowercase())
        .filter(|id| !id.is_empty())
        .collect();

    guard_runs
        .iter()
        .filter(|g| {
            if g.enforcement != GuardEnforcementMode::Required
                || !g.status.is_failure()
                || is_preflight_missing_guard_evidence(g)
                || is_cancelled_guard_evidence(g)
                || !active_required_ids.contains(&g.rule_id.trim().to_ascii_lowercase())
            {
                return false;
            }
            if is_infra_non_code_guard_failure(g) {
                tracing::info!(
                    rule_id = %g.rule_id,
                    status = ?g.status,
                    "skipping GuardAutoFix for non-code infrastructure failure (timeout or missing tool)"
                );
                return false;
            }
            true
        })
        .collect()
}

fn build_multiturn_guard_autofix_prompt(
    round: u8,
    max_rounds: u8,
    failures: &[&GuardRunEvidence],
) -> String {
    const MAX_FAILURES_SHOWN: usize = 6;
    let mut selected: Vec<&GuardRunEvidence> =
        Vec::with_capacity(failures.len().min(MAX_FAILURES_SHOWN));
    let mut selected_indices = vec![false; failures.len()];
    let mut seen_rule_ids = HashSet::new();
    for (idx, g) in failures.iter().enumerate() {
        if selected.len() >= MAX_FAILURES_SHOWN {
            break;
        }
        let key = g.rule_id.trim().to_ascii_lowercase();
        if seen_rule_ids.insert(key) {
            selected.push(*g);
            selected_indices[idx] = true;
        }
    }
    for (idx, g) in failures.iter().enumerate() {
        if selected.len() >= MAX_FAILURES_SHOWN {
            break;
        }
        if !selected_indices[idx] {
            selected.push(*g);
            selected_indices[idx] = true;
        }
    }

    let mut lines = Vec::new();
    for g in &selected {
        let exit_desc = g
            .exit_code
            .map(|c| c.to_string())
            .unwrap_or_else(|| "none".to_string());
        let repo_note = g
            .repo_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|rid| format!(" [repo: {rid}]"))
            .unwrap_or_default();
        let matched_note = if g.matched_files.is_empty() {
            String::new()
        } else {
            let extra = g.matched_files.len().saturating_sub(6);
            let mut joined = g
                .matched_files
                .iter()
                .take(6)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            if extra > 0 {
                joined.push_str(&format!(" (+{extra} more)"));
            }
            format!(" [matched: {joined}]")
        };
        let tail_preview =
            clip_guard_output_preview(&g.output_tail_redacted, MULTITURN_AUTOFIX_TAIL_MAX_CHARS);
        if tail_preview.is_empty() {
            lines.push(format!(
                "- `{}` ({}, status={}, exit={}){repo_note}{matched_note}",
                g.rule_id,
                g.rule_name,
                g.status.as_str(),
                exit_desc
            ));
        } else {
            let indented_tail = tail_preview.replace('\n', "\n    ");
            lines.push(format!(
                "- `{}` ({}, status={}, exit={}){repo_note}{matched_note}\n  tail: {}",
                g.rule_id,
                g.rule_name,
                g.status.as_str(),
                exit_desc,
                indented_tail
            ));
        }
    }
    if failures.len() > selected.len() {
        lines.push(format!(
            "- ... 另有 {} 条失败门禁已省略（仅展示前 {} 条，优先覆盖不同规则）。",
            failures.len() - selected.len(),
            selected.len()
        ));
    }
    let prompt = format!(
        "[TaskFlow 门禁自动修复 {round}/{max_rounds}]\n\
         上一轮执行后，平台托管 Guard Runner 检测到 {} 条 REQUIRED 客观门禁未通过。请仅针对以下失败项完成最小必要修复并实跑验证，切勿扩大改动范围或引入额外重构：\n{}",
        failures.len(),
        lines.join("\n")
    );
    truncate_utf8_bytes_with_suffix(&prompt, MAX_QUEUED_TURN_PROMPT_BYTES, "\n... (truncated)")
}

fn extract_multiturn_autofix_pre_guard_runs(
    req_guard_runs: &[GuardRunEvidence],
    req_structured_outcome: Option<&serde_json::Value>,
) -> Vec<GuardRunEvidence> {
    if !req_guard_runs.is_empty() {
        req_guard_runs.to_vec()
    } else if let Some(gv) = req_structured_outcome.and_then(|v| v.get("guard_runs"))
        && gv.is_array()
    {
        serde_json::from_value::<Vec<GuardRunEvidence>>(gv.clone()).unwrap_or_default()
    } else {
        Vec::new()
    }
}

pub(crate) fn is_multiturn_guard_autofix_candidate(
    req_trigger_item_id: Option<&str>,
    req_item_status: Option<TaskItemStatus>,
    req_commit_reason: CommitReason,
    req_guard_runs: &[GuardRunEvidence],
    req_structured_outcome: Option<&serde_json::Value>,
    req_item_error: Option<&str>,
) -> bool {
    if req_trigger_item_id.is_none()
        || req_item_status != Some(TaskItemStatus::SessionIdle)
        || req_commit_reason != CommitReason::IdleSuspend
    {
        return false;
    }
    if crate::subsession_lifecycle::is_session_lifecycle_close_outcome(req_structured_outcome) {
        return false;
    }
    if req_item_error.map(str::trim).is_some_and(|s| !s.is_empty()) {
        return false;
    }
    let Some(outcome_val) = req_structured_outcome else {
        return false;
    };
    if outcome_val
        .get("driver")
        .and_then(serde_json::Value::as_str)
        != Some("ACP_AGENT")
    {
        return false;
    }
    let stop_reason_lower = outcome_val
        .get("stop_reason")
        .and_then(serde_json::Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if matches!(stop_reason_lower.as_str(), "cancelled" | "error") {
        return false;
    }
    if outcome_val
        .get("error")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .is_some_and(|s| !s.is_empty())
    {
        return false;
    }

    let pre_guard_runs =
        extract_multiturn_autofix_pre_guard_runs(req_guard_runs, req_structured_outcome);
    pre_guard_runs.iter().any(|g| {
        g.enforcement == GuardEnforcementMode::Required
            && g.status.is_failure()
            && !is_preflight_missing_guard_evidence(g)
            && !is_cancelled_guard_evidence(g)
    })
}

#[allow(clippy::too_many_arguments)]
async fn fallback_reactivate_guard_autofix_item(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    node_id: &str,
    item_id: &str,
    prep_snap: &taskflow_storage::SessionIdleAutofixPrepareSnapshot,
    in_active_remediation: bool,
) -> bool {
    let mut reactivate_ok = false;
    let mut paused_for_reactivate = false;
    let prepared = if let Ok(lease) = repo_handle.acquire() {
        match lease.get_task_item(item_id).await {
            Ok(it)
                if matches!(
                    it.status,
                    TaskItemStatus::AwaitingInput | TaskItemStatus::SessionIdle
                ) =>
            {
                tracing::info!(
                    workspace_id = %workspace_id,
                    item_id = %item_id,
                    item_status = ?it.status,
                    "skipping guard auto-fix Pause/Resume reactivation because item already advanced"
                );
                reactivate_ok = true;
                None
            }
            Ok(it) if it.status != TaskItemStatus::Running => None,
            Err(_) => None,
            Ok(_) => {
                if let Ok(node_view) = lease.get_node(node_id).await
                    && lease
                        .apply_task_item_action(item_id, TaskItemAction::Pause, None)
                        .await
                        .is_ok()
                {
                    paused_for_reactivate = true;
                    if lease
                        .apply_task_item_action(item_id, TaskItemAction::Resume, None)
                        .await
                        .is_ok()
                        && let Ok(fresh_ws) = lease.get_workspace(workspace_id).await
                    {
                        Some((fresh_ws, node_view.node.endpoint))
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
        }
    } else {
        None
    };

    if let Some((fresh_ws, ep)) = prepared {
        let effective_adv = transport
            .resolve_control_base_for_node(control_advertise_url, node_id)
            .await;
        let (repo_url, base_ref, scoped_tok) = resolve_git_activation_source_async(
            git_handle,
            &fresh_ws.git_source,
            workspace_id,
            node_id,
            fresh_ws.current_epoch,
            effective_adv.as_deref(),
        )
        .await;
        if let Ok(true) = Box::pin(reactivate_fenced_workspace(
            repo_handle,
            git_handle,
            transport,
            effective_adv.as_deref(),
            &ep,
            workspace_id,
            node_id,
            fresh_ws.current_epoch,
            fresh_ws.instance_token.as_deref(),
            repo_url,
            base_ref,
            scoped_tok,
            Some(item_id),
        ))
        .await
            && let Ok(lease) = repo_handle.acquire()
            && lease.get_task_item(item_id).await.ok().is_some_and(|it| {
                matches!(
                    it.status,
                    TaskItemStatus::Running
                        | TaskItemStatus::AwaitingInput
                        | TaskItemStatus::SessionIdle
                )
            })
        {
            reactivate_ok = true;
        }
    }

    if reactivate_ok {
        if in_active_remediation && let Ok(upd_lease) = repo_handle.acquire() {
            let _ = upd_lease
                .record_guard_autofix_round_on_active_review_cycle(workspace_id)
                .await;
        }
        return true;
    }

    if let Ok(rb_lease) = repo_handle.acquire() {
        let reverted = if paused_for_reactivate {
            rb_lease
                .revert_autofix_item_after_reactivate_failure(workspace_id, item_id, prep_snap)
                .await
        } else {
            rb_lease
                .revert_guard_autofix_item_to_session_idle(workspace_id, item_id, prep_snap)
                .await
        };
        if matches!(reverted, Ok(false))
            && rb_lease
                .get_task_item(item_id)
                .await
                .ok()
                .is_some_and(|it| {
                    if paused_for_reactivate {
                        matches!(
                            it.status,
                            TaskItemStatus::Running
                                | TaskItemStatus::AwaitingInput
                                | TaskItemStatus::SessionIdle
                        )
                    } else {
                        matches!(
                            it.status,
                            TaskItemStatus::AwaitingInput | TaskItemStatus::SessionIdle
                        )
                    }
                })
        {
            if paused_for_reactivate
                && let Err(err) = rb_lease
                    .heal_blocked_workspace_after_live_reactivate(workspace_id, item_id)
                    .await
            {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    item_id = %item_id,
                    error = %err,
                    "heal_blocked_workspace_after_live_reactivate failed while skipping guard autofix rollback"
                );
            }
            tracing::warn!(
                workspace_id = %workspace_id,
                item_id = %item_id,
                "skipping guard auto-fix reactivation rollback because item already reached live or idle state"
            );
            if in_active_remediation {
                let _ = rb_lease
                    .record_guard_autofix_round_on_active_review_cycle(workspace_id)
                    .await;
            }
            return true;
        }
    }
    false
}

async fn revert_guard_autofix_or_keep_live(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    workspace_id: &str,
    item_id: &str,
    prep_snap: &taskflow_storage::SessionIdleAutofixPrepareSnapshot,
    in_active_remediation: bool,
) -> bool {
    let Ok(rb_lease) = repo_handle.acquire() else {
        return false;
    };
    let reverted = rb_lease
        .revert_guard_autofix_item_to_session_idle(workspace_id, item_id, prep_snap)
        .await;
    if matches!(reverted, Ok(false))
        && rb_lease
            .get_task_item(item_id)
            .await
            .ok()
            .is_some_and(|it| {
                matches!(
                    it.status,
                    TaskItemStatus::AwaitingInput | TaskItemStatus::SessionIdle
                )
            })
    {
        tracing::warn!(
            workspace_id = %workspace_id,
            item_id = %item_id,
            "skipping guard auto-fix rollback because item already reached live or idle state"
        );
        if in_active_remediation {
            let _ = rb_lease
                .record_guard_autofix_round_on_active_review_cycle(workspace_id)
                .await;
        }
        return true;
    }
    false
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn maybe_auto_fix_multiturn_guard_failure(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    idle_item_id: &str,
    req_epoch: i64,
    req_context_revision: i64,
    req_runtime_seq: u64,
    req_item_status: Option<TaskItemStatus>,
    req_commit_reason: CommitReason,
    req_guard_runs: &[GuardRunEvidence],
    req_structured_outcome: Option<&serde_json::Value>,
    req_item_error: Option<&str>,
) -> bool {
    if !is_multiturn_guard_autofix_candidate(
        Some(idle_item_id),
        req_item_status,
        req_commit_reason,
        req_guard_runs,
        req_structured_outcome,
        req_item_error,
    ) {
        return false;
    }
    let Some(outcome_val) = req_structured_outcome else {
        return false;
    };
    let pre_guard_runs =
        extract_multiturn_autofix_pre_guard_runs(req_guard_runs, req_structured_outcome);

    let _dispatch_guard =
        acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;

    let Ok(lease) = repo_handle.acquire() else {
        return false;
    };
    let Ok(ws) = lease.get_workspace(workspace_id).await else {
        return false;
    };
    if ws.current_epoch != req_epoch
        || ws.context_revision != req_context_revision
        || (req_runtime_seq > 0 && req_runtime_seq < ws.runtime_seq)
    {
        return false;
    }
    if !matches!(ws.status, WorkspaceStatus::Idle | WorkspaceStatus::Active) {
        return false;
    }
    let Some(ref node_id) = ws.assigned_node_id else {
        return false;
    };
    if lease
        .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
        .await
        .ok()
        .flatten()
        .is_some()
    {
        return false;
    }
    let Ok(node) = lease.get_node(node_id).await else {
        return false;
    };
    if node.node.admin_status != NodeAdminStatus::Online
        || node.node.health_status != NodeHealthStatus::Healthy
        || !transport.is_node_schedulable_transport(&node.node).await
        || taskflow_proto::is_sim_endpoint(&node.node.endpoint)
    {
        return false;
    }
    let blocking_review = lease
        .get_blocking_review_cycle(workspace_id)
        .await
        .ok()
        .flatten();
    let in_active_remediation = blocking_review.as_ref().is_some_and(|c| {
        c.status == taskflow_proto::WorkspaceReviewCycleStatus::Remediating
            && c.current_remediate_item_id.as_deref() == Some(idle_item_id)
    });
    if blocking_review.is_some() && !in_active_remediation {
        return false;
    }
    let has_blocking = lease
        .list_workspace_items(workspace_id)
        .await
        .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
        .unwrap_or(true);
    if has_blocking {
        return false;
    }
    if !in_active_remediation
        && (lease
            .has_dispatching_workspace_queued_turn(workspace_id)
            .await
            .unwrap_or(true)
            || lease
                .has_workspace_queued_turns(workspace_id, false, true)
                .await
                .unwrap_or(true))
    {
        return false;
    }
    let Ok(item) = lease.get_task_item(idle_item_id).await else {
        return false;
    };
    if item.workspace_id != workspace_id
        || item.status != TaskItemStatus::SessionIdle
        || item.driver_mode != ExecutionDriverMode::AcpAgent
        || !item.is_multiturn_acp()
    {
        return false;
    }
    let reported_turn_count = outcome_val
        .get("turn_count")
        .and_then(serde_json::Value::as_u64)
        .and_then(|v| u32::try_from(v).ok());
    let db_turn_count = item
        .structured_outcome
        .as_ref()
        .and_then(|v| v.get("turn_count"))
        .and_then(serde_json::Value::as_u64)
        .and_then(|v| u32::try_from(v).ok());
    if let (Some(rep_tc), Some(db_tc)) = (reported_turn_count, db_turn_count)
        && rep_tc != db_tc
    {
        return false;
    }

    let Ok(Some(policy)) = lease
        .compile_effective_governance_policy(workspace_id)
        .await
    else {
        return false;
    };
    if policy.review_policy.max_fix_rounds == 0 {
        return false;
    }
    let max_rounds = policy
        .review_policy
        .max_fix_rounds
        .min(GOVERNANCE_MAX_FIX_ROUNDS_LIMIT);
    let actionable = filter_actionable_required_guard_failures(&pre_guard_runs, &policy);
    if actionable.is_empty() {
        return false;
    }

    let outcome_meta = outcome_val
        .get("guard_auto_fix")
        .and_then(|v| serde_json::from_value::<GuardAutoFixMeta>(v.clone()).ok());
    let mut cfg = item.acp_driver_config().unwrap_or_default();
    let cfg_meta = cfg.guard_auto_fix.clone();
    if let (Some(tc), Some(cm)) = (reported_turn_count, cfg_meta.as_ref())
        && cm.source_turn_count == Some(tc)
    {
        return false;
    }
    let current_round = outcome_meta
        .as_ref()
        .map(|m| m.round)
        .unwrap_or(0)
        .max(cfg_meta.as_ref().map(|m| m.round).unwrap_or(0));
    if current_round >= max_rounds {
        tracing::info!(
            workspace_id = %workspace_id,
            item_id = %idle_item_id,
            current_round,
            max_rounds,
            "multiturn guard auto-fix circuit breaker reached; skipping follow-up"
        );
        return false;
    }
    if let Some(ref cyc) = blocking_review
        && in_active_remediation
        && cyc.max_total_auto_rounds > 0
        && cyc.total_auto_rounds_used >= cyc.max_total_auto_rounds
    {
        tracing::info!(
            workspace_id = %workspace_id,
            item_id = %idle_item_id,
            cycle_id = %cyc.cycle_id,
            used = cyc.total_auto_rounds_used,
            max = cyc.max_total_auto_rounds,
            "5A shared auto-fix budget exhausted during review remediation; deferring to Stage 1"
        );
        return false;
    }
    let next_round = current_round.saturating_add(1);
    let session_key = outcome_val
        .get("session_key")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            cfg.session_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("main")
        .to_string();

    let mut failed_rule_ids = Vec::new();
    let mut seen_ids = HashSet::new();
    for g in &actionable {
        let clean_id = g.rule_id.trim();
        if !clean_id.is_empty()
            && seen_ids.insert(clean_id.to_ascii_lowercase())
            && failed_rule_ids.len() < 6
        {
            failed_rule_ids.push(clean_id.to_string());
        }
    }
    let auto_fix_meta = GuardAutoFixMeta {
        round: next_round,
        max_rounds,
        failed_rule_ids,
        source_turn_count: reported_turn_count,
    };
    let autofix_prompt = build_multiturn_guard_autofix_prompt(next_round, max_rounds, &actionable);

    cfg.session_key = Some(session_key.clone());
    cfg.session_mode = SessionMode::MultiTurn;
    cfg.prompt = autofix_prompt.clone();
    cfg.attachments = Vec::new();
    cfg.system_context = None;
    cfg.turn_id = None;
    cfg.guard_auto_fix = Some(auto_fix_meta.clone());
    cfg.review_auto_fix = None;

    let Ok(next_cfg_json) = serde_json::to_string(&cfg) else {
        return false;
    };
    let prep_snap = match lease
        .prepare_session_idle_item_for_guard_autofix(
            workspace_id,
            &item.item_id,
            req_epoch,
            req_context_revision,
            req_runtime_seq,
            &next_cfg_json,
            &autofix_prompt,
        )
        .await
    {
        Ok(Some(snap)) => snap,
        Ok(None) => return false,
        Err(err) => {
            tracing::warn!(
                workspace_id = %workspace_id,
                item_id = %item.item_id,
                error = %err,
                "failed to prepare ACP item for multiturn guard auto-fix dispatch"
            );
            return false;
        }
    };
    let fallback_task = lease.get_work_task(&item.task_id).await.ok();
    let fallback_item = lease.get_task_item(&item.item_id).await.ok();
    // Release DB lease before awaiting agent HTTP/tunnel RPC so graceful storage shutdown is never stalled.
    drop(lease);

    let attempt_nonce = uuid::Uuid::new_v4().simple().to_string();
    let cmd = WorkspaceInputCommand {
        expected_epoch: ws.current_epoch,
        idempotency_key: format!(
            "guard-autofix-{workspace_id}-{}-{session_key}-rev{req_context_revision}-t{}-r{next_round}-{}",
            item.item_id,
            reported_turn_count.unwrap_or(0),
            &attempt_nonce[..12]
        ),
        payload: WorkspaceInputPayload::SendTurn {
            session_key: session_key.clone(),
            item_id: Some(item.item_id.clone()),
            prompt: autofix_prompt,
            model: cfg.model.clone(),
            thought_level: cfg.thought_level.clone(),
            attachments: Vec::new(),
            system_context: None,
            turn_id: None,
            guard_auto_fix: Some(auto_fix_meta.clone()),
            review_auto_fix: None,
        },
    };
    let input_path = format!("/agent/v1/workspaces/{workspace_id}/input");
    match transport
        .post_json(node_id, &input_path, &cmd, Some(Duration::from_secs(30)))
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let ack: Option<WorkspaceInputAck> = resp.json().await.ok();
            if ack.as_ref().is_some_and(|a| a.deduplicated) {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    item_id = %item.item_id,
                    session_key = %session_key,
                    round = next_round,
                    context_revision = req_context_revision,
                    "agent unexpectedly reported deduplicated for attempt-scoped guard auto-fix SendTurn; reverting instead of hanging"
                );
                return revert_guard_autofix_or_keep_live(
                    repo_handle,
                    workspace_id,
                    &item.item_id,
                    &prep_snap,
                    in_active_remediation,
                )
                .await;
            }
            if in_active_remediation && let Ok(upd_lease) = repo_handle.acquire() {
                let _ = upd_lease
                    .record_guard_autofix_round_on_active_review_cycle(workspace_id)
                    .await;
            }
            tracing::info!(
                workspace_id = %workspace_id,
                item_id = %item.item_id,
                session_key = %session_key,
                round = next_round,
                max_rounds,
                rules = ?auto_fix_meta.failed_rule_ids,
                "triggered multiturn REQUIRED guard auto-fix turn"
            );
            true
        }
        Ok(resp) => {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            if is_recoverable_agent_input_status(st, &body)
                && let (Some(ftask), Some(fitem)) = (fallback_task, fallback_item)
            {
                match post_execute_item_rpc(
                    transport,
                    node_id,
                    workspace_id,
                    ws.current_epoch,
                    ws.instance_token.as_deref(),
                    ftask,
                    fitem,
                )
                .await
                {
                    Ok(exec_resp) if exec_resp.status().is_success() => {
                        if in_active_remediation && let Ok(upd_lease) = repo_handle.acquire() {
                            let _ = upd_lease
                                .record_guard_autofix_round_on_active_review_cycle(workspace_id)
                                .await;
                        }
                        tracing::info!(
                            workspace_id = %workspace_id,
                            item_id = %item.item_id,
                            session_key = %session_key,
                            round = next_round,
                            max_rounds,
                            rules = ?auto_fix_meta.failed_rule_ids,
                            "triggered multiturn REQUIRED guard auto-fix turn via items/execute fallback"
                        );
                        return true;
                    }
                    Ok(exec_resp) if exec_resp.status().as_u16() == 404 => {
                        if Box::pin(fallback_reactivate_guard_autofix_item(
                            repo_handle,
                            git_handle,
                            transport,
                            control_advertise_url,
                            workspace_id,
                            node_id,
                            &item.item_id,
                            &prep_snap,
                            in_active_remediation,
                        ))
                        .await
                        {
                            tracing::info!(
                                workspace_id = %workspace_id,
                                item_id = %item.item_id,
                                session_key = %session_key,
                                round = next_round,
                                max_rounds,
                                rules = ?auto_fix_meta.failed_rule_ids,
                                "triggered multiturn REQUIRED guard auto-fix turn via 404 reactivation fallback"
                            );
                            return true;
                        }
                        tracing::warn!(
                            workspace_id = %workspace_id,
                            item_id = %item.item_id,
                            input_status = %st,
                            "multiturn guard auto-fix 404 reactivation fallback failed; rolled back"
                        );
                        return false;
                    }
                    Ok(exec_resp) => {
                        let est = exec_resp.status();
                        let ebody = exec_resp.text().await.unwrap_or_default();
                        tracing::warn!(
                            workspace_id = %workspace_id,
                            item_id = %item.item_id,
                            input_status = %st,
                            exec_status = %est,
                            exec_body = %ebody,
                            "multiturn guard auto-fix items/execute fallback failed; rolling back"
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %workspace_id,
                            item_id = %item.item_id,
                            input_status = %st,
                            error = %err,
                            "multiturn guard auto-fix items/execute fallback transport failed; rolling back"
                        );
                    }
                }
            } else {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    item_id = %item.item_id,
                    status = %st,
                    body = %body,
                    "agent rejected multiturn guard auto-fix SendTurn; rolled back item state and evidence"
                );
            }
            revert_guard_autofix_or_keep_live(
                repo_handle,
                workspace_id,
                &item.item_id,
                &prep_snap,
                in_active_remediation,
            )
            .await
        }
        Err(err) => {
            tracing::warn!(
                workspace_id = %workspace_id,
                item_id = %item.item_id,
                error = %err,
                "multiturn guard auto-fix SendTurn transport failed; rolled back item state and evidence"
            );
            revert_guard_autofix_or_keep_live(
                repo_handle,
                workspace_id,
                &item.item_id,
                &prep_snap,
                in_active_remediation,
            )
            .await
        }
    }
}

pub(crate) fn truncate_utf8_bytes_with_suffix(
    input: &str,
    max_bytes: usize,
    suffix: &str,
) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let budget = max_bytes.saturating_sub(suffix.len());
    let mut cut = 0usize;
    for (idx, ch) in input.char_indices() {
        let next = idx + ch.len_utf8();
        if next > budget {
            break;
        }
        cut = next;
    }
    let mut out = input[..cut].to_string();
    out.push_str(suffix);
    out
}

fn compose_auto_review_diff_stat_summary(
    res: &taskflow_proto::WorkspaceGitStatusResponse,
) -> Option<String> {
    let data_summary = res
        .data_repo
        .diff_stat_summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            truncate_utf8_bytes_with_suffix(s, AUTO_REVIEW_DIFF_STAT_MAX_BYTES, "\n... (truncated)")
        })
        .or_else(|| {
            if res.data_repos.is_empty() {
                return None;
            }
            let parts: Vec<String> = res
                .data_repos
                .iter()
                .filter(|nr| nr.sync_policy != taskflow_proto::DataRepoSyncPolicy::ReadOnlyPull)
                .filter_map(|nr| {
                    nr.status
                        .diff_stat_summary
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|s| format!("-- {} ({}) --\n{s}", nr.repo_id, nr.mount_path))
                })
                .collect();
            if parts.is_empty() {
                None
            } else {
                Some(truncate_utf8_bytes_with_suffix(
                    &parts.join("\n\n"),
                    AUTO_REVIEW_DIFF_STAT_MAX_BYTES,
                    "\n... (truncated)",
                ))
            }
        });
    let ws_summary = res
        .workspace_repo
        .diff_stat_summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            truncate_utf8_bytes_with_suffix(s, AUTO_REVIEW_DIFF_STAT_MAX_BYTES, "\n... (truncated)")
        });
    match (data_summary, ws_summary) {
        (Some(d), Some(w)) => Some(format!("[Data Repo]\n{d}\n\n[Workspace Repo]\n{w}")),
        (Some(d), None) => Some(d),
        (None, Some(w)) => Some(w),
        (None, None) => None,
    }
}

fn decode_agent_http_error_with_storage_msg(
    node_id: &str,
    status: reqwest::StatusCode,
    body: &str,
    raw_fallback: String,
) -> (TaskFlowError, String) {
    let decoded = decode_agent_http_error(status, body, raw_fallback);
    let stored = format!("node {node_id} ({}): {decoded}", status.as_u16());
    (decoded, stored)
}

#[cfg(test)]
mod tests {
    use super::{WorkspaceDispatchLocks, acquire_workspace_dispatch_lock};
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    #[tokio::test]
    async fn workspace_dispatch_lock_serializes_same_workspace_and_allows_parallel_other_workspaces()
     {
        let locks: WorkspaceDispatchLocks = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let same_ws_active = Arc::new(AtomicUsize::new(0));
        let same_ws_peak = Arc::new(AtomicUsize::new(0));
        let cross_ws_overlap = Arc::new(AtomicUsize::new(0));
        let other_active = Arc::new(AtomicUsize::new(0));

        let mut joins = Vec::new();
        for i in 0..6 {
            let locks_c = locks.clone();
            let same_active = same_ws_active.clone();
            let same_peak = same_ws_peak.clone();
            let other_active_c = other_active.clone();
            let overlap_c = cross_ws_overlap.clone();
            let ws_id = if i % 2 == 0 { "WS-SAME" } else { "WS-OTHER" };
            joins.push(tokio::spawn(async move {
                let _guard = acquire_workspace_dispatch_lock(&locks_c, ws_id).await;
                if ws_id == "WS-SAME" {
                    let cur = same_active.fetch_add(1, Ordering::SeqCst) + 1;
                    same_peak.fetch_max(cur, Ordering::SeqCst);
                    if other_active_c.load(Ordering::SeqCst) > 0 {
                        overlap_c.fetch_add(1, Ordering::SeqCst);
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    same_active.fetch_sub(1, Ordering::SeqCst);
                } else {
                    other_active_c.fetch_add(1, Ordering::SeqCst);
                    if same_active.load(Ordering::SeqCst) > 0 {
                        overlap_c.fetch_add(1, Ordering::SeqCst);
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    other_active_c.fetch_sub(1, Ordering::SeqCst);
                }
            }));
        }
        for j in joins {
            j.await.unwrap();
        }

        assert_eq!(
            same_ws_peak.load(Ordering::SeqCst),
            1,
            "same-workspace dispatch critical sections must never overlap"
        );
        assert!(
            cross_ws_overlap.load(Ordering::SeqCst) > 0,
            "different workspaces must still be able to dispatch in parallel"
        );
    }

    fn mk_git_status_for_summary(diff: Option<&str>) -> taskflow_proto::RepoGitStatus {
        let mut st = taskflow_proto::RepoGitStatus::disabled(taskflow_proto::GitRepoScope::Data);
        st.enabled = true;
        st.is_git_repo = true;
        st.diff_stat_summary = diff.map(str::to_string);
        st
    }

    #[test]
    fn compose_auto_review_diff_stat_summary_prefers_agent_aggregated_and_filters_readonly() {
        let mut res = taskflow_proto::WorkspaceGitStatusResponse {
            workspace_id: "WS-1".into(),
            node_id: None,
            checked_at: "2026-12-13T00:00:00Z".into(),
            workspace_repo: mk_git_status_for_summary(Some(" README.md | 2 +-")),
            data_repo: mk_git_status_for_summary(Some("=== [api] diff ===\n api.rs | 4 ++")),
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            data_repos: vec![taskflow_proto::NamedRepoGitStatus {
                repo_id: "api".into(),
                display_name: None,
                mount_path: "services/api".into(),
                role: taskflow_proto::DataRepoRole::Primary,
                sync_policy: taskflow_proto::DataRepoSyncPolicy::ManualPushOnly,
                enabled: true,
                status: mk_git_status_for_summary(Some("ignored fallback")),
            }],
        };

        let preferred = super::compose_auto_review_diff_stat_summary(&res).unwrap();
        assert!(preferred.contains("=== [api] diff ==="));
        assert!(!preferred.contains("ignored fallback"));
        assert!(preferred.contains("[Workspace Repo]\nREADME.md | 2 +-"));

        // When aggregated data_repo diff is empty/None, fall back to writable data_repos only.
        res.data_repo.diff_stat_summary = Some("   ".into());
        res.data_repos = vec![
            taskflow_proto::NamedRepoGitStatus {
                repo_id: "shared-lib".into(),
                display_name: None,
                mount_path: "libs/shared-lib".into(),
                role: taskflow_proto::DataRepoRole::Dependency,
                sync_policy: taskflow_proto::DataRepoSyncPolicy::ReadOnlyPull,
                enabled: true,
                status: mk_git_status_for_summary(Some("should be excluded")),
            },
            taskflow_proto::NamedRepoGitStatus {
                repo_id: "empty-repo".into(),
                display_name: None,
                mount_path: "services/empty".into(),
                role: taskflow_proto::DataRepoRole::Component,
                sync_policy: taskflow_proto::DataRepoSyncPolicy::ManualPushOnly,
                enabled: true,
                status: mk_git_status_for_summary(Some("  \n ")),
            },
            taskflow_proto::NamedRepoGitStatus {
                repo_id: "api".into(),
                display_name: None,
                mount_path: "services/api".into(),
                role: taskflow_proto::DataRepoRole::Primary,
                sync_policy: taskflow_proto::DataRepoSyncPolicy::ManualPushOnly,
                enabled: true,
                status: mk_git_status_for_summary(Some("src/main.rs | 8 ++++")),
            },
        ];
        res.workspace_repo.diff_stat_summary = None;

        let fallback = super::compose_auto_review_diff_stat_summary(&res).unwrap();
        assert!(fallback.contains("-- api (services/api) --\nsrc/main.rs | 8 ++++"));
        assert!(!fallback.contains("shared-lib"));
        assert!(!fallback.contains("empty-repo"));
    }

    #[test]
    fn compose_auto_review_diff_stat_summary_truncates_utf8_safely_within_4096_bytes() {
        let huge_cjk = "中文变更说明 ".repeat(800);
        assert!(huge_cjk.len() > super::AUTO_REVIEW_DIFF_STAT_MAX_BYTES);
        let res = taskflow_proto::WorkspaceGitStatusResponse {
            workspace_id: "WS-2".into(),
            node_id: None,
            checked_at: "2026-12-13T00:00:00Z".into(),
            workspace_repo: mk_git_status_for_summary(None),
            data_repo: mk_git_status_for_summary(None),
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            data_repos: vec![taskflow_proto::NamedRepoGitStatus {
                repo_id: "web".into(),
                display_name: None,
                mount_path: "apps/web".into(),
                role: taskflow_proto::DataRepoRole::Primary,
                sync_policy: taskflow_proto::DataRepoSyncPolicy::AutoCommitPush,
                enabled: true,
                status: mk_git_status_for_summary(Some(&huge_cjk)),
            }],
        };

        let out = super::compose_auto_review_diff_stat_summary(&res).unwrap();
        assert!(out.len() <= super::AUTO_REVIEW_DIFF_STAT_MAX_BYTES);
        assert!(out.ends_with("\n... (truncated)"));
    }

    fn mk_guard_run(
        rule_id: &str,
        enforcement: taskflow_proto::GuardEnforcementMode,
        status: taskflow_proto::GuardRunStatus,
        exit_code: Option<i32>,
        matched_files: Vec<&str>,
        tail: &str,
    ) -> taskflow_proto::GuardRunEvidence {
        taskflow_proto::GuardRunEvidence {
            rule_id: rule_id.to_string(),
            rule_name: format!("Name {rule_id}"),
            source_profile_slug: "prof".to_string(),
            enforcement,
            status,
            exit_code,
            duration_ms: 15,
            matched_files: matched_files.into_iter().map(String::from).collect(),
            repo_id: None,
            output_tail_redacted: tail.to_string(),
            executed_at: "2026-12-17T00:00:00Z".to_string(),
            rule_fingerprint: None,
            skip_reason: None,
        }
    }

    #[test]
    fn filter_actionable_required_guard_failures_skips_infra_timeouts_and_missing_tools() {
        use taskflow_proto::{
            EffectiveGovernancePolicy, EffectiveGuardRule, GovernanceReviewPolicy, GuardCwdScope,
            GuardEnforcementMode, GuardRunStatus,
        };
        let policy = EffectiveGovernancePolicy {
            workspace_id: "WS-INFRA".into(),
            policy_revision: 1,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "[T0 Policy]".into(),
            source_profiles: Vec::new(),
            profile_rules: Vec::new(),
            charter_rules: Vec::new(),
            preflight_checklist: Vec::new(),
            review_policy: GovernanceReviewPolicy::default(),
            materializations: Vec::new(),
            guard_rules: vec![EffectiveGuardRule {
                rule_id: "node-pkg-test".into(),
                name: "Node Test".into(),
                source_profile_id: "p1".into(),
                source_profile_slug: "node-web-project".into(),
                file_globs: Vec::new(),
                cwd_scope: GuardCwdScope::DataRepo,
                repo_selector: None,
                repo_marker_files: vec!["package.json".into()],
                command: "node -e ...".into(),
                enforcement: GuardEnforcementMode::Required,
                auto_run: true,
                timeout_secs: 180,
                platforms: Vec::new(),
                required_tools: vec!["node".into()],
                covers_rule_tags: Vec::new(),
            }],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let runs = vec![
            mk_guard_run(
                "node-pkg-test",
                GuardEnforcementMode::Required,
                GuardRunStatus::TimedOut,
                Some(1),
                vec![],
                "exceeded 300s",
            ),
            mk_guard_run(
                "node-pkg-test",
                GuardEnforcementMode::Required,
                GuardRunStatus::Failed,
                Some(1),
                vec![],
                "[MISSING_TOOL: yarn] lockfile requires yarn on PATH",
            ),
            mk_guard_run(
                "node-pkg-test",
                GuardEnforcementMode::Required,
                GuardRunStatus::Failed,
                Some(1),
                vec![],
                "spawnSync yarn ENOENT",
            ),
            mk_guard_run(
                "node-pkg-test",
                GuardEnforcementMode::Required,
                GuardRunStatus::Failed,
                Some(1),
                vec![],
                "AssertionError: expected 1 === 2",
            ),
        ];
        let actionable = super::filter_actionable_required_guard_failures(&runs, &policy);
        assert_eq!(actionable.len(), 1);
        assert!(
            actionable[0]
                .output_tail_redacted
                .contains("AssertionError")
        );
    }

    #[test]
    fn filter_actionable_required_guard_failures_excludes_advisory_preflight_and_stale_rules() {
        use taskflow_proto::{
            EffectiveGovernancePolicy, EffectiveGuardRule, GovernanceReviewPolicy, GuardCwdScope,
            GuardEnforcementMode, GuardRunStatus,
        };

        let policy = EffectiveGovernancePolicy {
            workspace_id: "WS-F".into(),
            policy_revision: 1,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "[T0 Policy]".into(),
            source_profiles: Vec::new(),
            profile_rules: Vec::new(),
            charter_rules: Vec::new(),
            preflight_checklist: Vec::new(),
            review_policy: GovernanceReviewPolicy::default(),
            guard_rules: vec![
                EffectiveGuardRule {
                    rule_id: "rust-clippy".into(),
                    name: "Clippy".into(),
                    source_profile_id: "p1".into(),
                    source_profile_slug: "rust".into(),
                    file_globs: Vec::new(),
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: Vec::new(),
                    command: "cargo clippy".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: Vec::new(),
                    required_tools: Vec::new(),
                    covers_rule_tags: Vec::new(),
                },
                EffectiveGuardRule {
                    rule_id: "downgraded-rule".into(),
                    name: "Downgraded".into(),
                    source_profile_id: "p1".into(),
                    source_profile_slug: "rust".into(),
                    file_globs: Vec::new(),
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: Vec::new(),
                    command: "cargo test".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: Vec::new(),
                    required_tools: Vec::new(),
                    covers_rule_tags: Vec::new(),
                },
                EffectiveGuardRule {
                    rule_id: "missing-tool-rule".into(),
                    name: "Missing Tool".into(),
                    source_profile_id: "p1".into(),
                    source_profile_slug: "rust".into(),
                    file_globs: Vec::new(),
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: Vec::new(),
                    command: "node --check".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: Vec::new(),
                    required_tools: Vec::new(),
                    covers_rule_tags: Vec::new(),
                },
            ],
            materializations: Vec::new(),
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };

        let runs = vec![
            mk_guard_run(
                "rust-clippy",
                GuardEnforcementMode::Required,
                GuardRunStatus::Failed,
                Some(101),
                vec!["crates/a.rs"],
                "error: unused variable",
            ),
            mk_guard_run(
                "rust-fmt",
                GuardEnforcementMode::Required,
                GuardRunStatus::Passed,
                Some(0),
                vec![],
                "",
            ),
            mk_guard_run(
                "downgraded-rule",
                GuardEnforcementMode::Required,
                GuardRunStatus::Failed,
                Some(1),
                vec![],
                "was required when run, now advisory in policy",
            ),
            mk_guard_run(
                "removed-rule",
                GuardEnforcementMode::Required,
                GuardRunStatus::TimedOut,
                None,
                vec![],
                "no longer in active policy",
            ),
            mk_guard_run(
                "missing-tool-rule",
                GuardEnforcementMode::Required,
                GuardRunStatus::Error,
                Some(127),
                vec![],
                "[PREFLIGHT_MISSING_DEPENDENCY] command node not found",
            ),
            mk_guard_run(
                "rust-lib-unit",
                GuardEnforcementMode::Advisory,
                GuardRunStatus::Failed,
                Some(101),
                vec![],
                "unit test failure",
            ),
        ];

        let actionable = super::filter_actionable_required_guard_failures(&runs, &policy);
        assert_eq!(actionable.len(), 1);
        assert_eq!(actionable[0].rule_id, "rust-clippy");

        // Substring mention in real test output must NOT suppress REQUIRED failure, while
        // leading [CANCELLED] error must be excluded.
        let mut substring_mention = mk_guard_run(
            "rust-clippy",
            GuardEnforcementMode::Required,
            GuardRunStatus::Failed,
            Some(101),
            vec!["crates/b.rs"],
            "test failed: output mentioned [PREFLIGHT_MISSING_DEPENDENCY] in assertion",
        );
        let cancelled_err = mk_guard_run(
            "rust-clippy",
            GuardEnforcementMode::Required,
            GuardRunStatus::Error,
            None,
            vec![],
            "[CANCELLED]\nguard execution cancelled",
        );
        substring_mention.repo_id = Some("repo-sub".to_string());
        let edge_cases = vec![substring_mention, cancelled_err];
        let actionable_edges =
            super::filter_actionable_required_guard_failures(&edge_cases, &policy);
        assert_eq!(actionable_edges.len(), 1);
        assert_eq!(actionable_edges[0].status, GuardRunStatus::Failed);
    }

    #[test]
    fn build_multiturn_guard_autofix_prompt_formats_header_and_respects_bounds() {
        use taskflow_proto::{GuardEnforcementMode, GuardRunStatus, MAX_QUEUED_TURN_PROMPT_BYTES};

        let huge_tail = format!(
            "HEAD_MARKER {}\n{} TAIL_MARKER",
            "a".repeat(200),
            "中".repeat(2000)
        );
        let g1 = mk_guard_run(
            "rust-clippy",
            GuardEnforcementMode::Required,
            GuardRunStatus::Failed,
            Some(101),
            vec!["src/lib.rs", "src/main.rs"],
            &huge_tail,
        );
        let failures = vec![&g1];
        let prompt = super::build_multiturn_guard_autofix_prompt(1, 2, &failures);

        assert!(prompt.starts_with("[TaskFlow 门禁自动修复 1/2]"));
        assert!(prompt.contains("1 条 REQUIRED 客观门禁未通过"));
        assert!(prompt.contains("`rust-clippy` (Name rust-clippy, status=FAILED, exit=101)"));
        assert!(prompt.contains("[matched: src/lib.rs, src/main.rs]"));
        assert!(prompt.contains("HEAD_MARKER"));
        assert!(prompt.contains("TAIL_MARKER"));
        assert!(prompt.contains("... (省略"));
        assert!(prompt.len() <= MAX_QUEUED_TURN_PROMPT_BYTES);
    }

    #[test]
    fn clip_and_prompt_handle_multisubdir_distinct_rules_omission_and_strict_bounds() {
        use taskflow_proto::{GuardEnforcementMode, GuardRunStatus};

        // Clip boundary regression: lengths right over max_chars (601..617) must never overshoot,
        // max_chars < 40 must truncate rather than return verbatim, and ANSI must be stripped.
        for len in 601usize..=620 {
            let input = "x".repeat(len);
            let clipped = super::clip_guard_output_preview(&input, 600);
            assert!(
                clipped.chars().count() <= 600,
                "len={len} clipped to {} chars > 600",
                clipped.chars().count()
            );
        }
        let tiny = super::clip_guard_output_preview("abcdef0123456789abcdef0123456789", 20);
        assert_eq!(tiny.chars().count(), 20);
        let ansi_raw = "\x1b[31merror[E0308]\x1b[0m\r\n  --> src/lib.rs:1:1\x07";
        let ansi_clean = super::clip_guard_output_preview(ansi_raw, 200);
        assert!(!ansi_clean.contains('\x1b'));
        assert!(!ansi_clean.contains('\r'));
        assert!(ansi_clean.contains("error[E0308]"));

        // MultiSubdir with 6 sub-repos failing rule-a plus 1 sub-repo failing rule-b:
        // distinct-rule prioritization must ensure rule-b is shown and repo_id + overflow note appear.
        let mut owned = Vec::new();
        for idx in 1..=6 {
            let mut ev = mk_guard_run(
                "rule-a",
                GuardEnforcementMode::Required,
                GuardRunStatus::Failed,
                Some(1),
                vec![
                    "f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs", "f6.rs", "f7.rs",
                ],
                "fail a",
            );
            ev.repo_id = Some(format!("repo-{idx}"));
            owned.push(ev);
        }
        let mut ev_b = mk_guard_run(
            "rule-b",
            GuardEnforcementMode::Required,
            GuardRunStatus::Failed,
            Some(2),
            vec![],
            "fail b",
        );
        ev_b.repo_id = Some("repo-b".into());
        owned.push(ev_b);

        let refs: Vec<&_> = owned.iter().collect();
        let prompt = super::build_multiturn_guard_autofix_prompt(1, 3, &refs);
        assert!(prompt.contains("7 条 REQUIRED 客观门禁未通过"));
        assert!(prompt.contains("`rule-b`"));
        assert!(prompt.contains("[repo: repo-1]"));
        assert!(prompt.contains("[repo: repo-b]"));
        assert!(prompt.contains("(+1 more)"));
        assert!(prompt.contains("另有 1 条失败门禁已省略"));
    }

    #[test]
    fn is_multiturn_guard_autofix_candidate_filters_clean_and_non_actionable_commits() {
        use serde_json::json;
        use taskflow_proto::{CommitReason, GuardEnforcementMode, GuardRunStatus, TaskItemStatus};

        let acp_outcome = json!({
            "driver": "ACP_AGENT",
            "stop_reason": "end_turn",
            "turn_count": 1
        });
        let req_fail = mk_guard_run(
            "rust-clippy",
            GuardEnforcementMode::Required,
            GuardRunStatus::Failed,
            Some(101),
            vec!["src/lib.rs"],
            "clippy err",
        );
        let req_passed = mk_guard_run(
            "rust-clippy",
            GuardEnforcementMode::Required,
            GuardRunStatus::Passed,
            Some(0),
            vec![],
            "",
        );
        let advisory_fail = mk_guard_run(
            "rust-unit",
            GuardEnforcementMode::Advisory,
            GuardRunStatus::Failed,
            Some(1),
            vec![],
            "adv err",
        );
        let preflight_fail = mk_guard_run(
            "missing-tool",
            GuardEnforcementMode::Required,
            GuardRunStatus::Error,
            Some(127),
            vec![],
            "[PREFLIGHT_MISSING_DEPENDENCY] missing tool",
        );
        let cancelled_fail = mk_guard_run(
            "cancelled",
            GuardEnforcementMode::Required,
            GuardRunStatus::Error,
            None,
            vec![],
            "[CANCELLED]\nguard execution cancelled",
        );

        // Clean SessionIdle (empty or Passed guards) -> false.
        assert!(!super::is_multiturn_guard_autofix_candidate(
            Some("ITM-1"),
            Some(TaskItemStatus::SessionIdle),
            CommitReason::IdleSuspend,
            &[],
            Some(&acp_outcome),
            None,
        ));
        assert!(!super::is_multiturn_guard_autofix_candidate(
            Some("ITM-1"),
            Some(TaskItemStatus::SessionIdle),
            CommitReason::IdleSuspend,
            &[req_passed],
            Some(&acp_outcome),
            None,
        ));

        // Required non-preflight non-cancelled failure -> true.
        assert!(super::is_multiturn_guard_autofix_candidate(
            Some("ITM-1"),
            Some(TaskItemStatus::SessionIdle),
            CommitReason::IdleSuspend,
            std::slice::from_ref(&req_fail),
            Some(&acp_outcome),
            None,
        ));

        // Advisory, preflight missing, and [CANCELLED] -> false.
        assert!(!super::is_multiturn_guard_autofix_candidate(
            Some("ITM-1"),
            Some(TaskItemStatus::SessionIdle),
            CommitReason::IdleSuspend,
            &[advisory_fail, preflight_fail, cancelled_fail],
            Some(&acp_outcome),
            None,
        ));

        // destroyed_session synthetic close outcome -> false even with req_fail.
        let destroyed_outcome = json!({
            "driver": "ACP_AGENT",
            "status": "destroyed_session",
            "stop_reason": "end_turn"
        });
        assert!(!super::is_multiturn_guard_autofix_candidate(
            Some("ITM-1"),
            Some(TaskItemStatus::SessionIdle),
            CommitReason::IdleSuspend,
            &[req_fail],
            Some(&destroyed_outcome),
            None,
        ));
    }

    #[test]
    fn decode_agent_http_error_with_storage_msg_strips_raw_json_and_deduplicates_prefix() {
        let body = serde_json::json!({
            "code": "ERR_CONFLICT",
            "message": "conflict: workspace is busy with another operation; please retry shortly (operation 2454 canceled before execution)"
        })
        .to_string();
        let (decoded, stored) = super::decode_agent_http_error_with_storage_msg(
            "n1",
            reqwest::StatusCode::CONFLICT,
            &body,
            format!("node n1 /agent/v1/workspaces/WS-1/action returned 409 Conflict: {body}"),
        );
        assert!(matches!(
            decoded,
            taskflow_proto::TaskFlowError::Conflict(_)
        ));
        assert!(stored.contains("node n1 (409)"));
        assert!(stored.contains("workspace is busy with another operation"));
        assert!(
            !stored.contains("{\"code\""),
            "stored message must not contain raw JSON: {stored}"
        );
        assert!(
            !stored.contains("conflict: conflict:"),
            "stored message must not duplicate conflict prefix: {stored}"
        );

        let (plain_decoded, plain_stored) = super::decode_agent_http_error_with_storage_msg(
            "n2",
            reqwest::StatusCode::BAD_GATEWAY,
            "upstream gateway reset",
            "node n2 /agent/v1/workspaces/WS-1/action returned 502 Bad Gateway: upstream gateway reset".into(),
        );
        assert!(matches!(
            plain_decoded,
            taskflow_proto::TaskFlowError::Internal(_)
        ));
        assert_eq!(plain_decoded.http_status(), 500);
        assert!(plain_stored.contains("node n2 (502)"));
        assert!(plain_stored.contains("upstream gateway reset"));
    }
}
