use crate::{
    git_workspace::GitWorkspaceService,
    messages::{
        AgentTaskActionMsg, HeartbeatTriggerMsg, TaskActivateMsg, TaskFencedEvent, TaskQuiesceMsg,
        WorkspaceGcMsg, reply_result,
    },
};
use chrono::Utc;
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};
use taskflow_proto::{
    ActivateTaskRequest, ActivateTaskResponse, AgentTaskActionResponse, CommitReason,
    CommitTaskStateRequest, GcWorkspaceRequest, MigrationMode, QuiesceTaskResponse,
    ReportTaskStatusRequest, RunningTaskReport, RuntimeLockFile, TaskAction, TaskFlowError,
    TaskFlowResult, TaskLifecycleStatus, TaskRuntimeSpec,
    topics::{
        AGENT_HEARTBEAT_TRIGGER, AGENT_TASK_ACTION, AGENT_TASK_ACTIVATE, AGENT_TASK_FENCED,
        AGENT_TASK_QUIESCE, AGENT_TASKS_SNAPSHOT, AGENT_WORKSPACE_GC,
    },
};
use tokio::{
    process::{Child, Command},
    sync::{RwLock, oneshot},
};

#[derive(Debug, Clone, Deserialize)]
pub struct SessionSupervisorConfig {
    #[serde(default = "default_node_id")]
    pub node_id: String,
    #[serde(default = "default_control_url")]
    pub control_url: String,
    #[serde(default = "default_safepoint_interval_secs")]
    pub safepoint_interval_secs: u64,
    #[serde(default = "default_max_local_retries")]
    pub max_local_retries: u32,
    #[serde(default = "default_gc_retain_secs")]
    pub gc_retain_secs: u64,
}

fn default_node_id() -> String {
    "node-01".to_string()
}
fn default_control_url() -> String {
    "http://127.0.0.1:8080".to_string()
}
fn default_safepoint_interval_secs() -> u64 {
    10
}
fn default_max_local_retries() -> u32 {
    2
}
fn default_gc_retain_secs() -> u64 {
    1800
}

impl Default for SessionSupervisorConfig {
    fn default() -> Self {
        Self {
            node_id: default_node_id(),
            control_url: default_control_url(),
            safepoint_interval_secs: default_safepoint_interval_secs(),
            max_local_retries: default_max_local_retries(),
            gc_retain_secs: default_gc_retain_secs(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum StopReason {
    Quiesce,
    Fenced,
}

struct ManagedSession {
    task_id: String,
    epoch: i64,
    state_seq: Arc<AtomicI64>,
    instance_token: String,
    git_repo_url: String,
    scoped_git_token: Option<String>,
    workspace_dir: PathBuf,
    local_head_sha: Arc<RwLock<String>>,
    process_state: TaskLifecycleStatus,
    child_pid: Option<u32>,
    stop_tx: Option<oneshot::Sender<StopReason>>,
    exit_rx: Option<oneshot::Receiver<Option<i32>>>,
}

pub fn session_supervisor_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("session-supervisor"));
    desc.requires = vec![ComponentRef::initiator("git-workspace")];
    desc.execution = ExecutionPolicy::Dynamic {
        max_lanes: NonZeroUsize::new(128).expect("non-zero"),
        idle_timeout: Duration::from_secs(600),
    };
    desc.failure = FailurePolicy::StopDependents;
    desc
}

pub struct SessionSupervisorFactory;

impl ModuleFactory for SessionSupervisorFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        session_supervisor_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let cfg: SessionSupervisorConfig = serde_json::from_value(config.clone()).map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid session-supervisor config: {e}"))
        })?;
        if cfg.node_id.trim().is_empty() || cfg.control_url.trim().is_empty() {
            return Err(FrameworkError::InvalidConfig(
                "node_id and control_url cannot be empty".into(),
            ));
        }
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let cfg = if config.is_null() {
            SessionSupervisorConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid session-supervisor config: {e}"))
            })?
        };
        Ok(Box::new(SessionSupervisorModule {
            config: cfg,
            git_handle: None,
            tasks: None,
            sessions: Arc::new(RwLock::new(HashMap::new())),
            http: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(15))
                .build()
                .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))?,
        }))
    }
}

pub struct SessionSupervisorModule {
    config: SessionSupervisorConfig,
    git_handle: Option<ServiceHandle<GitWorkspaceService>>,
    tasks: Option<TaskScheduler>,
    sessions: Arc<RwLock<HashMap<String, ManagedSession>>>,
    http: reqwest::Client,
}

#[async_trait]
impl Lifecycle for SessionSupervisorModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let git = ctx.services.get::<GitWorkspaceService>(
            &ComponentRef::initiator("git-workspace"),
            "git-workspace",
        )?;
        self.git_handle = Some(git);
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }

    async fn quiesce(&mut self, ctx: &ShutdownContext) -> FrameworkResult<()> {
        // Inspected Shutdown: checkpoint & push all running sessions before teardown!
        let git_handle = match ctx
            .services
            .get::<GitWorkspaceService>(&ComponentRef::initiator("git-workspace"), "git-workspace")
        {
            Ok(h) => h,
            Err(_) => return Ok(()),
        };
        let Ok(git_lease) = git_handle.acquire() else {
            return Ok(());
        };
        let task_ids: Vec<String> = self.sessions.read().await.keys().cloned().collect();
        for task_id in task_ids {
            let _ = quiesce_session_inner(
                &self.sessions,
                &git_lease,
                &self.http,
                &self.config,
                &task_id,
                None,
                None,
                10,
                CommitReason::NodeQuiesce,
            )
            .await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.git_handle.take();
        self.tasks.take();
        Ok(())
    }
}

#[async_trait]
impl Module for SessionSupervisorModule {
    fn descriptor(&self) -> ComponentDescriptor {
        session_supervisor_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let git_handle = self.git_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("git-workspace service handle missing".into())
        })?;
        let tasks = self
            .tasks
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable("scheduler missing".into()))?;
        let sessions = self.sessions.clone();
        let http = self.http.clone();
        let cfg = self.config.clone();
        let target = ComponentRef::module("session-supervisor");

        Ok(Some(HandlerRegistration::Dynamic {
            max_lanes: NonZeroUsize::new(128).expect("non-zero"),
            idle_timeout: Duration::from_secs(600),
            factory: Box::new(move |_lane| {
                Ok(Box::new(SessionSupervisorHandler {
                    git_handle: git_handle.clone(),
                    tasks: tasks.clone(),
                    sessions: sessions.clone(),
                    http: http.clone(),
                    config: cfg.clone(),
                }) as Box<dyn SerialHandler>)
            }),
            subscriptions: vec![
                SubscriptionSpec::new(1200, target.clone(), AGENT_TASK_ACTIVATE),
                SubscriptionSpec::new(1201, target.clone(), AGENT_TASK_QUIESCE),
                SubscriptionSpec::new(1202, target.clone(), AGENT_TASK_FENCED),
                SubscriptionSpec::new(1203, target.clone(), AGENT_TASK_ACTION),
                SubscriptionSpec::new(1204, target, AGENT_TASKS_SNAPSHOT),
            ],
        }))
    }
}

struct SessionSupervisorHandler {
    git_handle: ServiceHandle<GitWorkspaceService>,
    tasks: TaskScheduler,
    sessions: Arc<RwLock<HashMap<String, ManagedSession>>>,
    http: reqwest::Client,
    config: SessionSupervisorConfig,
}

#[async_trait]
impl SerialHandler for SessionSupervisorHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let git_lease = self.git_handle.acquire()?;
        match message.topic.as_str() {
            AGENT_TASK_ACTIVATE => {
                let msg = message.payload::<TaskActivateMsg>()?;
                let res = activate_session(
                    &self.sessions,
                    &self.git_handle,
                    &git_lease,
                    &self.tasks,
                    &self.http,
                    &ctx.event_hub,
                    &self.config,
                    &msg.0,
                )
                .await;
                if res.is_ok() {
                    let _ = ctx.event_hub.publish(
                        AGENT_HEARTBEAT_TRIGGER,
                        Destination::Broadcast,
                        HeartbeatTriggerMsg,
                        MessageOptions::default(),
                        PublishPolicy::DropNewest,
                    );
                }
                reply_result(res)
            }
            AGENT_TASK_QUIESCE => {
                let msg = message.payload::<TaskQuiesceMsg>()?;
                let res = quiesce_session_inner(
                    &self.sessions,
                    &git_lease,
                    &self.http,
                    &self.config,
                    &msg.0.task_id,
                    Some(msg.0.epoch),
                    Some(msg.0.instance_token.as_str()),
                    msg.0.timeout_sec,
                    CommitReason::PreMigrateFinal,
                )
                .await;
                reply_result(res)
            }
            AGENT_TASK_FENCED => {
                let ev = message.payload::<TaskFencedEvent>()?;
                fence_kill_session(&self.sessions, &ev.task_id).await;
                Ok(Arc::new(()))
            }
            AGENT_TASK_ACTION => {
                let msg = message.payload::<AgentTaskActionMsg>()?;
                let req = &msg.0;
                let res = match req.action {
                    TaskAction::Pause => {
                        let q = quiesce_session_inner(
                            &self.sessions,
                            &git_lease,
                            &self.http,
                            &self.config,
                            &req.task_id,
                            Some(req.epoch),
                            Some(req.instance_token.as_str()),
                            15,
                            CommitReason::PeriodicSafepoint,
                        )
                        .await;
                        q.map(|r| AgentTaskActionResponse {
                            task_id: r.task_id,
                            status: TaskLifecycleStatus::Paused,
                            commit_sha: Some(r.final_commit_sha),
                        })
                    }
                    TaskAction::Resume | TaskAction::Retry | TaskAction::Start => {
                        if let Some(ref head_sha) = req.head_commit_sha {
                            let _ = git_lease
                                .reset_clean(&req.task_id, req.epoch, head_sha)
                                .await;
                        }
                        if let Some(ref spec) = req.runtime_spec {
                            let act_req = ActivateTaskRequest {
                                task_id: req.task_id.clone(),
                                new_epoch: req.epoch,
                                instance_token: req.instance_token.clone(),
                                checkout_sha: req.head_commit_sha.clone(),
                                mode: MigrationMode::LiveCheckpoint,
                                runtime_spec: spec.clone(),
                                scoped_git_token: req.scoped_git_token.clone(),
                            };
                            let act = activate_session(
                                &self.sessions,
                                &self.git_handle,
                                &git_lease,
                                &self.tasks,
                                &self.http,
                                &ctx.event_hub,
                                &self.config,
                                &act_req,
                            )
                            .await;
                            if act.is_ok() {
                                let _ = ctx.event_hub.publish(
                                    AGENT_HEARTBEAT_TRIGGER,
                                    Destination::Broadcast,
                                    HeartbeatTriggerMsg,
                                    MessageOptions::default(),
                                    PublishPolicy::DropNewest,
                                );
                            }
                            act.map(|a| AgentTaskActionResponse {
                                task_id: a.task_id,
                                status: a.status,
                                commit_sha: Some(a.checked_out_sha),
                            })
                        } else {
                            Ok(AgentTaskActionResponse {
                                task_id: req.task_id.clone(),
                                status: TaskLifecycleStatus::Running,
                                commit_sha: req.head_commit_sha.clone(),
                            })
                        }
                    }
                };
                reply_result(res)
            }
            AGENT_TASKS_SNAPSHOT => {
                let guard = self.sessions.read().await;
                let mut reports = Vec::with_capacity(guard.len());
                for s in guard.values() {
                    let sha = s.local_head_sha.read().await.clone();
                    reports.push(RunningTaskReport {
                        task_id: s.task_id.clone(),
                        epoch: s.epoch,
                        instance_token: s.instance_token.clone(),
                        process_state: s.process_state,
                        local_head_sha: Some(sha),
                    });
                }
                Ok(Arc::new(reports))
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn activate_session(
    sessions: &Arc<RwLock<HashMap<String, ManagedSession>>>,
    git_handle: &ServiceHandle<GitWorkspaceService>,
    git: &ServiceLease<GitWorkspaceService>,
    tasks: &TaskScheduler,
    http: &reqwest::Client,
    hub: &EventHub,
    config: &SessionSupervisorConfig,
    req: &ActivateTaskRequest,
) -> TaskFlowResult<ActivateTaskResponse> {
    if req.runtime_spec.exec_type.eq_ignore_ascii_case("CONTAINER") {
        return Err(TaskFlowError::InvalidRequest(
            "CONTAINER exec_type requires docker runtime executor (not enabled on this agent)"
                .into(),
        ));
    }

    // Stop any previous local process for this task_id if still lingering.
    fence_kill_session(sessions, &req.task_id).await;

    let checkout = git
        .checkout(
            &req.task_id,
            &req.runtime_spec.git_repo_url,
            req.new_epoch,
            req.checkout_sha.as_deref(),
            &req.runtime_spec.git_base_ref,
            req.mode,
            req.scoped_git_token.as_deref(),
        )
        .await?;

    let mut initial_seq = checkout
        .existing_state
        .as_ref()
        .map(|s| s.state_seq)
        .unwrap_or(0);
    let mut initial_progress = checkout
        .existing_state
        .as_ref()
        .map(|s| s.progress_pct)
        .unwrap_or(0);
    let mut initial_stage = checkout
        .existing_state
        .as_ref()
        .map(|s| s.stage_name.clone())
        .unwrap_or_else(|| "init".to_string());
    let mut initial_cursor = checkout
        .existing_state
        .as_ref()
        .map(|s| s.session_cursor.clone())
        .unwrap_or_else(|| json!({}));

    if req.mode == MigrationMode::ColdRestart {
        initial_seq = 0;
        initial_progress = 0;
        initial_stage = "cold_restart_init".to_string();
        initial_cursor = json!({});
    }

    if req.mode == MigrationMode::WarmPause {
        let lock = RuntimeLockFile {
            task_id: req.task_id.clone(),
            epoch: req.new_epoch,
            instance_token: req.instance_token.clone(),
            pid: None,
            started_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        };
        let _ = tokio::fs::write(
            checkout.workspace_dir.join(".taskflow/runtime.lock"),
            serde_json::to_vec_pretty(&lock).unwrap_or_default(),
        )
        .await;

        let next_seq = initial_seq + 1;
        let commit_out = git
            .commit_push(
                &req.task_id,
                req.new_epoch,
                next_seq,
                initial_progress,
                &initial_stage,
                initial_cursor,
                CommitReason::Init,
                &req.runtime_spec.git_repo_url,
                req.scoped_git_token.as_deref(),
            )
            .await?;
        let _ = post_authoritative_state(
            http,
            &config.control_url,
            &config.node_id,
            &req.task_id,
            req.new_epoch,
            next_seq,
            &req.instance_token,
            CommitReason::Init,
            &commit_out,
        )
        .await;

        return Ok(ActivateTaskResponse {
            task_id: req.task_id.clone(),
            epoch: req.new_epoch,
            git_branch: commit_out.git_branch,
            checked_out_sha: commit_out.git_commit_sha,
            status: TaskLifecycleStatus::Paused,
            pid: None,
        });
    }

    // Initial authoritative state commit for this epoch BEFORE spawning child process
    // so there is no race with the child writing .taskflow/state.json.
    let init_seq = initial_seq + 1;
    let init_push = git
        .commit_push(
            &req.task_id,
            req.new_epoch,
            init_seq,
            initial_progress,
            &initial_stage,
            initial_cursor.clone(),
            CommitReason::Init,
            &req.runtime_spec.git_repo_url,
            req.scoped_git_token.as_deref(),
        )
        .await?;
    let _ = post_authoritative_state(
        http,
        &config.control_url,
        &config.node_id,
        &req.task_id,
        req.new_epoch,
        init_seq,
        &req.instance_token,
        CommitReason::Init,
        &init_push,
    )
    .await;

    let mut child = spawn_worker_child(
        &checkout.workspace_dir,
        &req.task_id,
        req.new_epoch,
        &req.instance_token,
        initial_progress,
        &initial_cursor,
        &req.runtime_spec,
    )?;
    let pid = child.id();

    let lock = RuntimeLockFile {
        task_id: req.task_id.clone(),
        epoch: req.new_epoch,
        instance_token: req.instance_token.clone(),
        pid,
        started_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    };
    let _ = tokio::fs::write(
        checkout.workspace_dir.join(".taskflow/runtime.lock"),
        serde_json::to_vec_pretty(&lock).unwrap_or_default(),
    )
    .await;

    let (stop_tx, mut stop_rx) = oneshot::channel::<StopReason>();
    let (exit_tx, exit_rx) = oneshot::channel::<Option<i32>>();
    let seq_counter = Arc::new(AtomicI64::new(init_seq));
    let head_sha_cell = Arc::new(RwLock::new(init_push.git_commit_sha.clone()));

    {
        let mut map = sessions.write().await;
        map.insert(
            req.task_id.clone(),
            ManagedSession {
                task_id: req.task_id.clone(),
                epoch: req.new_epoch,
                state_seq: seq_counter.clone(),
                instance_token: req.instance_token.clone(),
                git_repo_url: req.runtime_spec.git_repo_url.clone(),
                scoped_git_token: req.scoped_git_token.clone(),
                workspace_dir: checkout.workspace_dir.clone(),
                local_head_sha: head_sha_cell.clone(),
                process_state: TaskLifecycleStatus::Running,
                child_pid: pid,
                stop_tx: Some(stop_tx),
                exit_rx: Some(exit_rx),
            },
        );
    }

    let sessions_clone = sessions.clone();
    let git_handle_clone = git_handle.clone();
    let hub_clone = hub.clone();
    let task_id = req.task_id.clone();
    let epoch = req.new_epoch;
    let instance_token = req.instance_token.clone();
    let runtime_spec = req.runtime_spec.clone();
    let scoped_git_token = req.scoped_git_token.clone();
    let workspace_dir = checkout.workspace_dir.clone();
    let control_url = config.control_url.clone();
    let node_id = config.node_id.clone();
    let max_local_retries = config.max_local_retries;
    let gc_retain_secs = config.gc_retain_secs;
    let http_clone = http.clone();
    let safepoint_period = Duration::from_secs(config.safepoint_interval_secs.max(2));
    let disk_quota_bytes = (req.runtime_spec.disk_quota_mb as u64) * 1024 * 1024;

    tasks
        .spawn(move |app_cancel| async move {
            let mut ticker = tokio::time::interval(safepoint_period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            let mut retries_used: u32 = 0;

            loop {
                tokio::select! {
                    _ = app_cancel.cancelled() => {
                        if let Some(p) = child.id() {
                            send_sigterm_group(p).await;
                        }
                        if tokio::time::timeout(Duration::from_secs(3), child.wait())
                            .await
                            .is_err()
                        {
                            if let Some(p) = child.id() {
                                send_sigkill_group(p).await;
                            }
                            let _ = child.kill().await;
                            let _ = child.wait().await;
                        }
                        let _ = exit_tx.send(None);
                        break;
                    }
                    reason = &mut stop_rx => {
                        match reason {
                            Ok(StopReason::Fenced) => {
                                if let Some(p) = child.id() {
                                    send_sigkill_group(p).await;
                                }
                                let _ = child.kill().await;
                                let status = child.wait().await.ok().and_then(|s| s.code());
                                let _ = exit_tx.send(status);
                            }
                            Ok(StopReason::Quiesce) | Err(_) => {
                                if let Some(p) = child.id() {
                                    send_sigusr1_if_caught(p).await;
                                    tokio::time::sleep(Duration::from_millis(120)).await;
                                    send_sigterm_group(p).await;
                                }
                                let code = match tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
                                    Ok(Ok(st)) => st.code(),
                                    _ => {
                                        if let Some(p) = child.id() {
                                            send_sigkill_group(p).await;
                                        }
                                        let _ = child.kill().await;
                                        child.wait().await.ok().and_then(|s| s.code())
                                    }
                                };
                                let _ = exit_tx.send(code);
                            }
                        }
                        break;
                    }
                    status = child.wait() => {
                        let code = status.ok().and_then(|s| s.code());
                        if code == Some(0) {
                            let is_active = {
                                let map = sessions_clone.read().await;
                                map.get(&task_id).is_some_and(|s| s.epoch == epoch && s.instance_token == instance_token)
                            };
                            if is_active {
                                let seq = seq_counter.fetch_add(1, Ordering::SeqCst) + 1;
                                if let Ok(git_lease) = git_handle_clone.acquire() {
                                    if let Ok(out) = git_lease
                                        .commit_push(
                                            &task_id,
                                            epoch,
                                            seq,
                                            100,
                                            "completed",
                                            json!({}),
                                            CommitReason::FinalComplete,
                                            &runtime_spec.git_repo_url,
                                            scoped_git_token.as_deref(),
                                        )
                                        .await
                                    {
                                        *head_sha_cell.write().await = out.git_commit_sha.clone();
                                        let _ = post_authoritative_state(
                                            &http_clone,
                                            &control_url,
                                            &node_id,
                                            &task_id,
                                            epoch,
                                            seq,
                                            &instance_token,
                                            CommitReason::FinalComplete,
                                            &out,
                                        )
                                        .await;
                                        let _ = hub_clone.command(
                                            AGENT_WORKSPACE_GC,
                                            Destination::Component(ComponentRef::initiator("git-workspace")),
                                            WorkspaceGcMsg(GcWorkspaceRequest {
                                                task_id: task_id.clone(),
                                                obsolete_epoch: epoch,
                                                retain_secs: gc_retain_secs,
                                            }),
                                            MessageOptions {
                                                lane_key: Some(task_id.clone()),
                                                ..Default::default()
                                            },
                                        );
                                    }
                                }
                            }
                            sessions_clone.write().await.remove(&task_id);
                            let _ = exit_tx.send(code);
                            break;
                        } else {
                            // Abnormal exit: try bounded local retries from last authoritative SHA, else report FAILED.
                            if retries_used < max_local_retries {
                                retries_used += 1;
                                tracing::warn!(
                                    task_id = %task_id,
                                    epoch,
                                    exit_code = ?code,
                                    retry = retries_used,
                                    "worker exited abnormally; attempting local retry"
                                );
                                let head_sha = head_sha_cell.read().await.clone();
                                if let Ok(git_lease) = git_handle_clone.acquire() {
                                    let _ = git_lease.reset_clean(&task_id, epoch, &head_sha).await;
                                }
                                match spawn_worker_child(
                                    &workspace_dir,
                                    &task_id,
                                    epoch,
                                    &instance_token,
                                    initial_progress,
                                    &initial_cursor,
                                    &runtime_spec,
                                ) {
                                    Ok(new_child) => {
                                        let new_pid = new_child.id();
                                        child = new_child;
                                        let mut map = sessions_clone.write().await;
                                        if let Some(s) = map.get_mut(&task_id) {
                                            s.child_pid = new_pid;
                                        }
                                        continue;
                                    }
                                    Err(err) => {
                                        tracing::error!(task_id = %task_id, error = %err, "respawn failed");
                                    }
                                }
                            }

                            let err_msg = format!(
                                "process exited with code {:?} after {} local retries",
                                code, retries_used
                            );
                            let _ = post_report_status(
                                &http_clone,
                                &control_url,
                                &task_id,
                                ReportTaskStatusRequest {
                                    epoch,
                                    instance_token: instance_token.clone(),
                                    status: Some(TaskLifecycleStatus::Failed),
                                    last_error: Some(err_msg),
                                    disk_quota_exceeded: false,
                                },
                            )
                            .await;
                            sessions_clone.write().await.remove(&task_id);
                            let _ = exit_tx.send(code);
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let still_owned = {
                            let map = sessions_clone.read().await;
                            map.get(&task_id).is_some_and(|s| s.epoch == epoch && s.instance_token == instance_token)
                        };
                        if !still_owned {
                            continue;
                        }
                        if let Some(p) = child.id() {
                            send_sigusr1_if_caught(p).await;
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        let seq = seq_counter.fetch_add(1, Ordering::SeqCst) + 1;
                        if let Ok(git_lease) = git_handle_clone.acquire() {
                            if let Ok(out) = git_lease
                                .commit_push(
                                    &task_id,
                                    epoch,
                                    seq,
                                    0,
                                    "running",
                                    json!({}),
                                    CommitReason::PeriodicSafepoint,
                                    &runtime_spec.git_repo_url,
                                    scoped_git_token.as_deref(),
                                )
                                .await
                            {
                                *head_sha_cell.write().await = out.git_commit_sha.clone();
                                let _ = post_authoritative_state(
                                    &http_clone,
                                    &control_url,
                                    &node_id,
                                    &task_id,
                                    epoch,
                                    seq,
                                    &instance_token,
                                    CommitReason::PeriodicSafepoint,
                                    &out,
                                )
                                .await;

                                let used_bytes = out
                                    .workspace_stats
                                    .get("total_bytes")
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(0);
                                if used_bytes > disk_quota_bytes {
                                    let warn_msg = format!(
                                        "workspace disk quota exceeded: {} bytes > {} bytes",
                                        used_bytes, disk_quota_bytes
                                    );
                                    tracing::warn!(task_id = %task_id, "{warn_msg}");
                                    let _ = post_report_status(
                                        &http_clone,
                                        &control_url,
                                        &task_id,
                                        ReportTaskStatusRequest {
                                            epoch,
                                            instance_token: instance_token.clone(),
                                            status: None,
                                            last_error: Some(warn_msg),
                                            disk_quota_exceeded: true,
                                        },
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                }
            }
            Ok(())
        })
        .map_err(|e| TaskFlowError::Internal(format!("failed spawning process monitor: {e}")))?;

    Ok(ActivateTaskResponse {
        task_id: req.task_id.clone(),
        epoch: req.new_epoch,
        git_branch: init_push.git_branch,
        checked_out_sha: init_push.git_commit_sha,
        status: TaskLifecycleStatus::Running,
        pid,
    })
}

fn spawn_worker_child(
    workspace_dir: &Path,
    task_id: &str,
    epoch: i64,
    instance_token: &str,
    initial_progress: u8,
    initial_cursor: &serde_json::Value,
    runtime_spec: &TaskRuntimeSpec,
) -> TaskFlowResult<Child> {
    let log_path = workspace_dir.join(".taskflow/session.log");
    let stdout_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map_err(|e| {
            TaskFlowError::Internal(format!("open session log {:?} failed: {e}", log_path))
        })?;
    let stderr_file = stdout_file
        .try_clone()
        .map_err(|e| TaskFlowError::Internal(format!("clone log handle failed: {e}")))?;

    #[cfg(unix)]
    let mut cmd = {
        let mut c = Command::new("sh");
        c.arg("-c").arg(&runtime_spec.exec_command);
        c
    };
    #[cfg(windows)]
    let mut cmd = {
        let mut c = Command::new("cmd");
        c.args(["/C", &runtime_spec.exec_command]);
        c
    };

    cmd.current_dir(workspace_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file))
        .env("TASKFLOW_TASK_ID", task_id)
        .env("TASKFLOW_EPOCH", epoch.to_string())
        .env("TASKFLOW_INSTANCE_TOKEN", instance_token)
        .env(
            "TASKFLOW_STATE_FILE",
            workspace_dir.join(".taskflow/state.json"),
        )
        .env("TASKFLOW_PROGRESS_PCT", initial_progress.to_string())
        .env("TASKFLOW_SESSION_CURSOR", initial_cursor.to_string());

    #[cfg(unix)]
    cmd.process_group(0);

    if let Some(obj) = runtime_spec.env_config.as_object() {
        for (k, v) in obj {
            let val_str = match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            cmd.env(k, val_str);
        }
    }

    cmd.spawn().map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed spawning task command '{}': {e}",
            runtime_spec.exec_command
        ))
    })
}

#[allow(clippy::too_many_arguments)]
async fn quiesce_session_inner(
    sessions: &Arc<RwLock<HashMap<String, ManagedSession>>>,
    git: &ServiceLease<GitWorkspaceService>,
    http: &reqwest::Client,
    config: &SessionSupervisorConfig,
    task_id: &str,
    expected_epoch: Option<i64>,
    expected_token: Option<&str>,
    timeout_sec: u64,
    commit_reason: CommitReason,
) -> TaskFlowResult<QuiesceTaskResponse> {
    let session = {
        let mut map = sessions.write().await;
        let Some(existing) = map.get(task_id) else {
            return Err(TaskFlowError::NotFound(format!(
                "task {task_id} not active on node {}",
                config.node_id
            )));
        };
        if let Some(ep) = expected_epoch {
            if existing.epoch != ep {
                return Err(TaskFlowError::EpochFenced(format!(
                    "agent session epoch {} != requested {}",
                    existing.epoch, ep
                )));
            }
        }
        if let Some(tok) = expected_token {
            if !tok.is_empty() && existing.instance_token != tok {
                return Err(TaskFlowError::EpochFenced(
                    "agent instance_token mismatch".into(),
                ));
            }
        }
        map.remove(task_id).unwrap()
    };

    if let Some(stop_tx) = session.stop_tx {
        let _ = stop_tx.send(StopReason::Quiesce);
    }
    if let Some(exit_rx) = session.exit_rx {
        let _ = tokio::time::timeout(Duration::from_secs(timeout_sec.max(2)), exit_rx).await;
    }

    let next_seq = session.state_seq.fetch_add(1, Ordering::SeqCst) + 1;
    let out = git
        .commit_push(
            &session.task_id,
            session.epoch,
            next_seq,
            0,
            "quiesced",
            json!({}),
            commit_reason,
            &session.git_repo_url,
            session.scoped_git_token.as_deref(),
        )
        .await?;

    let state_id = post_authoritative_state(
        http,
        &config.control_url,
        &config.node_id,
        &session.task_id,
        session.epoch,
        next_seq,
        &session.instance_token,
        commit_reason,
        &out,
    )
    .await?;

    let _ = tokio::fs::remove_file(session.workspace_dir.join(".taskflow/runtime.lock")).await;

    Ok(QuiesceTaskResponse {
        task_id: session.task_id,
        epoch: session.epoch,
        final_commit_sha: out.git_commit_sha,
        final_state_id: state_id,
        state_seq: next_seq,
        progress_pct: out.state_file.progress_pct,
        stage_name: out.state_file.stage_name,
    })
}

async fn fence_kill_session(
    sessions: &Arc<RwLock<HashMap<String, ManagedSession>>>,
    task_id: &str,
) {
    let removed = sessions.write().await.remove(task_id);
    if let Some(session) = removed {
        if let Some(stop_tx) = session.stop_tx {
            let _ = stop_tx.send(StopReason::Fenced);
        }
        if let Some(pid) = session.child_pid {
            send_sigkill_group(pid).await;
        }
        if let Some(exit_rx) = session.exit_rx {
            let _ = tokio::time::timeout(Duration::from_secs(2), exit_rx).await;
        }
    }
}

#[cfg(unix)]
async fn send_signal_group(pid: u32, signal: &str) {
    let pgid = format!("-{pid}");
    // `--` prevents `/usr/bin/kill` from parsing the negative PGID as CLI flags.
    let _ = Command::new("kill")
        .args(["-s", signal, "--", &pgid])
        .output()
        .await;
}

/// Checks whether `pid` explicitly catches `SIGUSR1` (signal 10 -> bit 9 in `SigCgt`)
/// so un-trapped workers are not terminated by safepoint notifications.
#[cfg(target_os = "linux")]
fn process_catches_sigusr1(pid: u32) -> bool {
    let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
        return false;
    };
    let Some(hex) = status
        .lines()
        .find_map(|line| line.strip_prefix("SigCgt:"))
        .map(str::trim)
    else {
        return false;
    };
    u64::from_str_radix(hex, 16).is_ok_and(|mask| (mask & (1u64 << 9)) != 0)
}

async fn send_sigusr1_if_caught(pid: u32) {
    #[cfg(target_os = "linux")]
    {
        if process_catches_sigusr1(pid) {
            let _ = Command::new("kill")
                .args(["-s", "USR1", &pid.to_string()])
                .output()
                .await;
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
    }
}

async fn send_sigterm_group(pid: u32) {
    #[cfg(unix)]
    send_signal_group(pid, "TERM").await;
    #[cfg(windows)]
    {
        let _ = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T"])
            .output()
            .await;
    }
}

async fn send_sigkill_group(pid: u32) {
    #[cfg(unix)]
    send_signal_group(pid, "KILL").await;
    #[cfg(windows)]
    {
        let _ = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .output()
            .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn post_authoritative_state(
    http: &reqwest::Client,
    control_url: &str,
    node_id: &str,
    task_id: &str,
    epoch: i64,
    state_seq: i64,
    instance_token: &str,
    commit_reason: CommitReason,
    out: &crate::git_workspace::CommitPushOutput,
) -> TaskFlowResult<Option<String>> {
    let url = format!(
        "{}/internal/v1/tasks/{}/states",
        control_url.trim_end_matches('/'),
        task_id
    );
    let body = CommitTaskStateRequest {
        epoch,
        state_seq,
        instance_token: instance_token.to_string(),
        git_branch: out.git_branch.clone(),
        git_commit_sha: out.git_commit_sha.clone(),
        stage_name: out.state_file.stage_name.clone(),
        progress_pct: out.state_file.progress_pct,
        session_cursor: out.state_file.session_cursor.clone(),
        workspace_stats: out.workspace_stats.clone(),
        committed_by_node: Some(node_id.to_string()),
        commit_reason,
    };
    let resp = http
        .post(&url)
        .json(&body)
        .send()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("post state to {url} failed: {e}")))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if status.as_u16() == 409 {
            return Err(TaskFlowError::EpochFenced(text));
        }
        return Err(TaskFlowError::Internal(format!(
            "control rejected state ({status}): {text}"
        )));
    }
    let val: serde_json::Value = resp.json().await.unwrap_or_default();
    Ok(val
        .get("state_id")
        .and_then(|v| v.as_str())
        .map(str::to_string))
}

async fn post_report_status(
    http: &reqwest::Client,
    control_url: &str,
    task_id: &str,
    body: ReportTaskStatusRequest,
) -> TaskFlowResult<()> {
    let url = format!(
        "{}/internal/v1/tasks/{}/report",
        control_url.trim_end_matches('/'),
        task_id
    );
    let resp = http
        .post(&url)
        .json(&body)
        .send()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("post report to {url} failed: {e}")))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(TaskFlowError::Internal(format!(
            "control rejected status report ({status}): {text}"
        )));
    }
    Ok(())
}
