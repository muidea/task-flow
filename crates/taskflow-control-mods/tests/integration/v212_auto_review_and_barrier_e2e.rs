#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use axum::{
    Json, Router,
    extract::{Path as AxumPath, State as AxumState},
    http::StatusCode,
    routing::{get, post},
};
use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use taskflow_agent_mods::agent_tunnel_client::{AgentTunnelClientConfig, run_tunnel_client_loop};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    AcpPermissionMode, ActivateWorkspaceRequest, ActivateWorkspaceResponse,
    AgentWorkspaceActionRequest, AgentWorkspaceActionResponse, AutoRemediateMode, AutoReviewMode,
    CommitReason, CommitWorkspaceStateRequest, CreateGovernanceProfileRequest,
    CreateTaskItemRequest, CreateWorkspaceRequest, ExecuteWorkspaceItemRequest,
    ExecutionDriverMode, GitRemoteSyncState, GitRepoScope, GitRepoSource, GitStatusSource,
    GovernanceGuardRule, GovernanceProfile, GovernanceProfileCategory, GovernanceProfileSpec,
    GovernanceReviewPolicy, GuardCwdScope, GuardEnforcementMode, GuardRunEvidence, GuardRunStatus,
    HostedWorkspaceSnapshot, ListWorkspaceQueuedTurnsResponse, ListWorkspaceReviewCyclesResponse,
    NodeConnectionMode, NodeHealthStatus, NodeHeartbeatRequest,
    PromoteWorkspaceQueuedTurnDeliveryMode, PromoteWorkspaceQueuedTurnRequest,
    PromoteWorkspaceQueuedTurnResponse, RemediateReviewCycleRequest, RepoGitStatus,
    ReportWorkspaceStatusRequest, RetryReviewCycleRequest, ReviewCycleActionResponse,
    ReviewTriggerTier, ReviewVerdict, SessionMode, SkipReviewCycleRequest,
    SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, TaskItem, TaskItemAction,
    TaskItemActionRequest, TaskItemStatus, TaskPriority, WorkerNodeView, Workspace,
    WorkspaceAction, WorkspaceActionRequest, WorkspaceAutoReviewOverride, WorkspaceDetailResponse,
    WorkspaceGitStatusResponse, WorkspaceGovernanceBindingInput, WorkspaceInputAck,
    WorkspaceInputCommand, WorkspaceInputPayload, WorkspaceRetentionPolicy, WorkspaceReviewCycle,
    WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind, WorkspaceStatus,
};
use taskflow_storage::{StorageFactory, TaskFlowRepo};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

fn toml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn no_proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap()
}

async fn start_control(root: &Path, scan_secs: u64) -> (ApplicationHandle, String, String) {
    taskflow_control_mods::review_orchestrator::enable_review_test_hooks();
    taskflow_control_mods::state_ledger::enable_state_commit_test_hooks();
    let db_path = root.join("control.db");
    let git_dir = root.join("git-repos");
    let upd_cache = root.join("updates/cache");
    let upd_backup = root.join("updates/backup");
    let upd_state = root.join("updates/state");
    std::fs::create_dir_all(&git_dir).unwrap();
    std::fs::create_dir_all(&upd_cache).unwrap();
    std::fs::create_dir_all(&upd_backup).unwrap();
    std::fs::create_dir_all(&upd_state).unwrap();

    let db_url = format!("sqlite://{}", toml_path(&db_path));
    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-v212-e2e"

[initiators.storage]
enabled = true
[initiators.storage.config]
database_url = "{}"

[initiators.builtin-git]
enabled = true
[initiators.builtin-git.config]
repos_dir = "{}"
keep_recent_epochs = 2
default_token_ttl_secs = 3600

[initiators.agent-tunnel]
enabled = true

[modules.node-registry]
enabled = true
[modules.node-registry.config]
health_sweep_interval_secs = 2
suspect_after_secs = 15
unreachable_after_secs = 45

[modules.state-ledger]
enabled = true

[modules.hosting-proxy]
enabled = true

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = false

[modules.auto-scheduler]
enabled = true
[modules.auto-scheduler.config]
scan_interval_secs = {}

[modules.control-http]
enabled = true
[modules.control-http.config]
listen_addr = "127.0.0.1:0"
enable_ui = false
update_cache_dir = "{}"
update_backup_dir = "{}"
update_state_dir = "{}"
update_check_interval_secs = 0

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 15
"#,
        db_url,
        toml_path(&git_dir),
        scan_secs,
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v212-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v212-e2e");
    builder
        .register_initiator(StorageFactory)
        .unwrap()
        .register_initiator(BuiltinGitFactory)
        .unwrap()
        .register_initiator(AgentTunnelFactory)
        .unwrap()
        .register_module(NodeRegistryFactory)
        .unwrap()
        .register_module(StateLedgerFactory)
        .unwrap()
        .register_module(HostingProxyFactory)
        .unwrap()
        .register_module(MigrationOrchestratorFactory)
        .unwrap()
        .register_module(AutoSchedulerFactory)
        .unwrap()
        .register_module(http_factory)
        .unwrap();

    let handle = builder
        .selection(comp.selection().unwrap())
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(512, 128)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    runtime_health.attach(handle.clone());
    let addr = bound.lock().unwrap().unwrap();
    (handle, format!("http://{addr}"), db_url)
}

#[derive(Clone)]
struct MockGitSnapshot {
    head_sha: String,
    dirty_fingerprint: String,
    diff_stat_summary: Option<String>,
    cargo_manifest_version_bump_only: Option<bool>,
}

impl Default for MockGitSnapshot {
    fn default() -> Self {
        Self {
            head_sha: "a".repeat(40),
            dirty_fingerprint: "fp-initial".to_string(),
            diff_stat_summary: None,
            cargo_manifest_version_bump_only: None,
        }
    }
}

type PurgeHeadOverride = Arc<Mutex<Option<(String, Option<String>)>>>;
type ResourcesSyncGate = Arc<Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>>;

#[derive(Clone, Default)]
struct MockAgentState {
    activated_items: Arc<Mutex<Vec<Option<taskflow_proto::TaskItem>>>>,
    executed_items: Arc<Mutex<Vec<ExecuteWorkspaceItemRequest>>>,
    send_turns: Arc<Mutex<Vec<Value>>>,
    append_turns: Arc<Mutex<Vec<Value>>>,
    reject_append_turn: Arc<std::sync::atomic::AtomicBool>,
    send_turn_idempotency_keys: Arc<Mutex<Vec<String>>>,
    close_sessions: Arc<Mutex<Vec<(String, bool)>>>,
    interrupts: Arc<Mutex<Vec<Option<String>>>>,
    git_snapshot: Arc<Mutex<MockGitSnapshot>>,
    git_status_delay_ms: Arc<Mutex<u64>>,
    git_status_error_once: Arc<Mutex<Option<StatusCode>>>,
    git_status_omit_fingerprint_once: Arc<Mutex<bool>>,
    git_status_gate: ResourcesSyncGate,
    input_error_once: Arc<Mutex<Option<(StatusCode, Value)>>>,
    execute_error_once: Arc<Mutex<Option<(StatusCode, Value)>>>,
    input_deduplicated_once: Arc<Mutex<bool>>,
    activate_status_transition_once: Arc<Mutex<Option<(TaskItemStatus, WorkspaceStatus)>>>,
    activate_error_after_report_once: Arc<Mutex<Option<StatusCode>>>,
    activate_error_sent_count: Arc<AtomicUsize>,
    control_base_url: Arc<Mutex<Option<String>>>,
    http_client: Arc<Mutex<Option<reqwest::Client>>>,
    purge_advance_head_once: PurgeHeadOverride,
    resources_sync_gate: ResourcesSyncGate,
}

impl MockAgentState {
    fn set_git(&self, head_sha: &str, fp: &str, diff_stat: Option<&str>) {
        self.set_git_with_cargo_bump(head_sha, fp, diff_stat, None);
    }

    fn set_git_with_cargo_bump(
        &self,
        head_sha: &str,
        fp: &str,
        diff_stat: Option<&str>,
        cargo_bump_only: Option<bool>,
    ) {
        let mut g = self.git_snapshot.lock().unwrap();
        g.head_sha = head_sha.to_string();
        g.dirty_fingerprint = fp.to_string();
        g.diff_stat_summary = diff_stat.map(str::to_string);
        g.cargo_manifest_version_bump_only = cargo_bump_only;
    }

    fn executed_review_items(&self) -> Vec<ExecuteWorkspaceItemRequest> {
        self.executed_items
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.item.exec_type == "ACP_REVIEW")
            .cloned()
            .collect()
    }

    fn send_turn_prompts(&self) -> Vec<String> {
        self.send_turns
            .lock()
            .unwrap()
            .iter()
            .filter_map(|v| v.get("prompt").and_then(Value::as_str).map(str::to_string))
            .collect()
    }
}

struct MockTunnelGuard {
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl MockTunnelGuard {
    async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        }
    }
}

impl Drop for MockTunnelGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn spawn_mock_agent_tunnel(
    client: &reqwest::Client,
    ctrl_url: &str,
    node_id: &str,
) -> (MockAgentState, MockTunnelGuard) {
    let state = MockAgentState::default();
    *state.control_base_url.lock().unwrap() = Some(ctrl_url.to_string());
    *state.http_client.lock().unwrap() = Some(client.clone());
    let rt_node_id = node_id.to_string();

    async fn handle_activate(
        AxumState(st): AxumState<MockAgentState>,
        Json(req): Json<ActivateWorkspaceRequest>,
    ) -> axum::response::Response {
        use axum::response::IntoResponse;
        st.activated_items
            .lock()
            .unwrap()
            .push(req.runtime_spec.active_item.clone());
        let transition_opt = st.activate_status_transition_once.lock().unwrap().take();
        let err_after_opt = st.activate_error_after_report_once.lock().unwrap().take();
        let ctrl_opt = st.control_base_url.lock().unwrap().clone();
        let http_opt = st.http_client.lock().unwrap().clone();
        if let Some((item_st, ws_st)) = transition_opt
            && let Some(ref ai) = req.runtime_spec.active_item
            && let (Some(ctrl), Some(http)) = (ctrl_opt, http_opt)
        {
            let _ = http
                .post(format!(
                    "{ctrl}/internal/v1/workspaces/{}/report",
                    req.workspace_id
                ))
                .json(&ReportWorkspaceStatusRequest {
                    epoch: req.new_epoch,
                    instance_token: req.instance_token.clone(),
                    status: Some(ws_st),
                    active_task_id: Some(ai.task_id.clone()),
                    active_item_id: Some(ai.item_id.clone()),
                    item_status: Some(item_st),
                    item_progress_pct: Some(50),
                    pending_interaction: None,
                    clear_pending_interaction: false,
                    last_error: None,
                    disk_quota_exceeded: false,
                    runtime_seq: req.initial_runtime_seq.saturating_add(1),
                    pre_checkpoint: false,
                })
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
        }
        if let Some(err_st) = err_after_opt {
            st.activate_error_sent_count.fetch_add(1, Ordering::SeqCst);
            return (
                err_st,
                "injected activate error after live transition".to_string(),
            )
                .into_response();
        }
        let initial_status = if req.runtime_spec.active_item.is_some() {
            WorkspaceStatus::Active
        } else {
            WorkspaceStatus::Idle
        };
        Json(ActivateWorkspaceResponse {
            workspace_id: req.workspace_id,
            epoch: req.new_epoch,
            git_branch: req.source_branch.unwrap_or_else(|| "master".into()),
            checked_out_sha: req.checkout_sha.unwrap_or_else(|| "a".repeat(40)),
            context_digest_sha256: req
                .expected_context_digest
                .unwrap_or_else(|| "b".repeat(64)),
            context_revision: req.expected_context_revision.unwrap_or(1),
            status: initial_status,
            pid: None,
            active_data_dir: None,
            data_repo_branch: None,
            checked_out_data_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: Vec::new(),
        })
        .into_response()
    }

    async fn handle_action(
        AxumPath(ws_id): AxumPath<String>,
        Json(req): Json<AgentWorkspaceActionRequest>,
    ) -> Json<AgentWorkspaceActionResponse> {
        let target_status = if req.action == WorkspaceAction::Pause {
            WorkspaceStatus::Paused
        } else {
            WorkspaceStatus::Idle
        };
        Json(AgentWorkspaceActionResponse {
            workspace_id: ws_id,
            status: target_status,
            commit_sha: Some("deadbeef".into()),
            context_digest_sha256: None,
        })
    }

    async fn handle_execute(
        AxumState(st): AxumState<MockAgentState>,
        AxumPath(_ws_id): AxumPath<String>,
        Json(req): Json<ExecuteWorkspaceItemRequest>,
    ) -> (StatusCode, Json<Value>) {
        if let Some((status, body)) = st.execute_error_once.lock().unwrap().take() {
            return (status, Json(body));
        }
        st.executed_items.lock().unwrap().push(req);
        (StatusCode::ACCEPTED, Json(json!({ "accepted": true })))
    }

    async fn handle_input(
        AxumState(st): AxumState<MockAgentState>,
        AxumPath(_ws_id): AxumPath<String>,
        Json(cmd): Json<WorkspaceInputCommand>,
    ) -> (StatusCode, Json<Value>) {
        let is_send_turn = matches!(cmd.payload, WorkspaceInputPayload::SendTurn { .. });
        if is_send_turn {
            st.send_turn_idempotency_keys
                .lock()
                .unwrap()
                .push(cmd.idempotency_key.clone());
        }
        match cmd.payload {
            WorkspaceInputPayload::SendTurn {
                session_key,
                item_id,
                prompt,
                guard_auto_fix,
                review_auto_fix,
                ..
            } => {
                st.send_turns.lock().unwrap().push(json!({
                    "session_key": session_key,
                    "item_id": item_id,
                    "prompt": prompt,
                    "guard_auto_fix": guard_auto_fix,
                    "review_auto_fix": review_auto_fix,
                }));
            }
            WorkspaceInputPayload::AppendTurn {
                session_key,
                item_id,
                prompt,
                allow_review_context,
                review_cycle_id,
                ..
            } => {
                if st.reject_append_turn.load(Ordering::SeqCst) {
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({
                            "code": "CONFLICT",
                            "message": "ACP agent does not support mid-turn append"
                        })),
                    );
                }
                st.append_turns.lock().unwrap().push(json!({
                    "session_key": session_key,
                    "item_id": item_id,
                    "prompt": prompt,
                    "allow_review_context": allow_review_context,
                    "review_cycle_id": review_cycle_id,
                }));
            }
            WorkspaceInputPayload::CloseSession {
                session_key, purge, ..
            } => {
                st.close_sessions.lock().unwrap().push((session_key, purge));
                if purge
                    && let Some((next_sha, next_fp_opt)) =
                        st.purge_advance_head_once.lock().unwrap().take()
                {
                    let mut g = st.git_snapshot.lock().unwrap();
                    g.head_sha = next_sha;
                    if let Some(fp) = next_fp_opt {
                        g.dirty_fingerprint = fp;
                    }
                }
            }
            WorkspaceInputPayload::Interrupt { item_id } => {
                st.interrupts.lock().unwrap().push(item_id);
            }
            _ => {}
        }
        if is_send_turn && let Some((status, body)) = st.input_error_once.lock().unwrap().take() {
            return (status, Json(body));
        }
        let deduplicated = if is_send_turn {
            std::mem::take(&mut *st.input_deduplicated_once.lock().unwrap())
        } else {
            false
        };
        (
            StatusCode::OK,
            Json(
                serde_json::to_value(WorkspaceInputAck {
                    accepted: true,
                    deduplicated,
                    epoch: cmd.expected_epoch,
                    created_item_ids: Vec::new(),
                })
                .unwrap(),
            ),
        )
    }

    async fn handle_git_status(
        AxumState(st): AxumState<MockAgentState>,
        AxumPath(ws_id): AxumPath<String>,
        _body: Json<Value>,
    ) -> axum::response::Response {
        use axum::response::IntoResponse;
        let gate = st.git_status_gate.lock().unwrap().take();
        if let Some((started, release)) = gate {
            started.notify_one();
            release.notified().await;
        }
        let delay_ms = *st.git_status_delay_ms.lock().unwrap();
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        if let Some(err_status) = st.git_status_error_once.lock().unwrap().take() {
            return (
                err_status,
                Json(json!({ "error": "mock git status failed" })),
            )
                .into_response();
        }
        let omit_fp = std::mem::take(&mut *st.git_status_omit_fingerprint_once.lock().unwrap());
        let g = st.git_snapshot.lock().unwrap().clone();
        let ws_repo = RepoGitStatus {
            scope: GitRepoScope::Workspace,
            enabled: true,
            is_git_repo: true,
            source: GitStatusSource::AgentLive,
            local_path: Some(format!("/tmp/{ws_id}")),
            branch: Some("master".into()),
            detached_head: false,
            head_sha: Some(g.head_sha),
            has_uncommitted_changes: false,
            dirty_count: 0,
            staged_count: 0,
            unstaged_count: 0,
            untracked_count: 0,
            conflicted_count: 0,
            filtered_runtime_count: 0,
            dirty_sample: vec![],
            has_remote: false,
            remote_name: None,
            remote_url: None,
            remote_ref: None,
            remote_sha: None,
            sync_state: GitRemoteSyncState::InSync,
            ahead_count: Some(0),
            behind_count: Some(0),
            remote_checked_live: false,
            remote_checked_at: None,
            diff_stat_summary: g.diff_stat_summary,
            diff_patch_preview: None,
            dirty_fingerprint: if omit_fp {
                None
            } else {
                Some(g.dirty_fingerprint)
            },
            cargo_manifest_version_bump_only: g.cargo_manifest_version_bump_only,
            per_file_prod_lines: Default::default(),
            error: None,
        };
        (
            StatusCode::OK,
            Json(WorkspaceGitStatusResponse {
                workspace_id: ws_id,
                node_id: Some("mock-node".into()),
                checked_at: "2026-12-17T00:00:00Z".into(),
                workspace_repo: ws_repo,
                data_repo: RepoGitStatus::disabled(GitRepoScope::Data),
                layout_mode: Default::default(),
                data_repos: vec![],
            }),
        )
            .into_response()
    }

    let handle_runtime = move |AxumPath(ws_id): AxumPath<String>| {
        let nid = rt_node_id.clone();
        async move {
            Json(HostedWorkspaceSnapshot {
                workspace_id: ws_id,
                node_id: nid,
                epoch: 1,
                workspace_status: WorkspaceStatus::Idle,
                local_context_revision: 1,
                active_task_id: None,
                active_item_id: None,
                active_stage_name: None,
                live_progress_pct: 0,
                driver_mode: Some(ExecutionDriverMode::AcpAgent),
                child_pid: None,
                oldest_buffered_seq: 0,
                latest_output_seq: 0,
                recent_output_tail: Vec::new(),
                pending_interaction: None,
                items_runtime_summary: Default::default(),
                sessions: Vec::new(),
                shared_facts_pending: None,
                last_activity_at: "2026-12-17T00:00:00Z".to_string(),
            })
        }
    };

    async fn handle_stream(AxumPath(_ws_id): AxumPath<String>) -> axum::response::Response {
        use axum::response::IntoResponse;
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(4);
        let _ = tx.try_send(Ok(axum::body::Bytes::from_static(b": connected\n\n")));
        tokio::spawn(async move {
            tokio::select! {
                _ = tx.closed() => {}
                _ = tokio::time::sleep(Duration::from_secs(30)) => {}
            }
        });
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("text/event-stream; charset=utf-8"),
        );
        (
            StatusCode::OK,
            headers,
            axum::body::Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx)),
        )
            .into_response()
    }

    async fn handle_resources_sync(
        AxumState(st): AxumState<MockAgentState>,
        Json(req): Json<taskflow_proto::SyncWorkspaceResourcesRequest>,
    ) -> Json<taskflow_proto::SyncWorkspaceResourcesResponse> {
        let gate = st.resources_sync_gate.lock().unwrap().take();
        if let Some((started, release)) = gate {
            started.notify_one();
            release.notified().await;
        }
        Json(taskflow_proto::SyncWorkspaceResourcesResponse {
            workspace_id: req.workspace_id,
            epoch: req.epoch,
            synced_resource_digest: req.payload.bundle_digest,
            materialized_files: Vec::new(),
            redactor_rule_count: 0,
        })
    }

    let app = Router::new()
        .route("/agent/v1/workspaces/activate", post(handle_activate))
        .route("/agent/v1/workspaces/{ws_id}/action", post(handle_action))
        .route(
            "/agent/v1/workspaces/{ws_id}/items/execute",
            post(handle_execute),
        )
        .route("/agent/v1/workspaces/{ws_id}/input", post(handle_input))
        .route(
            "/agent/v1/workspaces/{ws_id}/resources/sync",
            post(handle_resources_sync),
        )
        .route("/agent/v1/workspaces/{ws_id}/stream", get(handle_stream))
        .route(
            "/agent/v1/workspaces/{ws_id}/git-status",
            post(handle_git_status),
        )
        .route("/agent/v1/workspaces/{ws_id}/runtime", get(handle_runtime))
        .with_state(state.clone());

    client
        .post(format!("{ctrl_url}/api/v1/nodes"))
        .json(&json!({
            "node_id": node_id,
            "name": "Mock v2.12 Agent",
            "endpoint": format!("tunnel://{node_id}"),
            "zone": "AZ-1",
            "capability_tags": ["Process", "acp:agy"],
            "max_slots": 8,
            "disk_total_mb": 50000,
            "disk_used_mb": 1000
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    client
        .post(format!("{ctrl_url}/internal/v1/nodes/{node_id}/heartbeat"))
        .json(&NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: Vec::new(),
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let cancel = CancellationToken::new();
    let cfg = AgentTunnelClientConfig {
        control_url: ctrl_url.to_string(),
        node_id: node_id.to_string(),
        cluster_token: String::new(),
        agent_version: "0.2.0-test".to_string(),
    };
    let cancel_child = cancel.clone();
    let task = tokio::spawn(async move {
        run_tunnel_client_loop(cfg, app, cancel_child).await;
    });

    for _ in 0..80 {
        let nodes: Vec<WorkerNodeView> = client
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if nodes.iter().any(|n| {
            n.node.node_id == node_id
                && n.connection_mode == NodeConnectionMode::Tunnel
                && n.tunnel_connected
                && n.node.health_status == NodeHealthStatus::Healthy
        }) {
            return (
                state,
                MockTunnelGuard {
                    cancel,
                    task: Some(task),
                },
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("mock tunnel agent {node_id} did not connect");
}

async fn get_detail(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
) -> WorkspaceDetailResponse {
    client
        .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn wait_for_running_item(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
    exec_type_filter: Option<&str>,
) -> (WorkspaceDetailResponse, taskflow_proto::TaskItem) {
    for _ in 0..100 {
        let detail = get_detail(client, ctrl_url, ws_id).await;
        if let Some(it) = detail.items.iter().find(|it| {
            it.status == TaskItemStatus::Running
                && exec_type_filter.is_none_or(|et| it.exec_type == et)
        }) {
            let item = it.clone();
            return (detail, item);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for Running item in {ws_id} (filter={exec_type_filter:?})");
}

async fn wait_for_cycle_status(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
    expected: WorkspaceReviewCycleStatus,
) -> WorkspaceReviewCycle {
    for _ in 0..240 {
        let resp: ListWorkspaceReviewCyclesResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{ws_id}/review-cycles"
            ))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(c) = resp
            .review_cycles
            .into_iter()
            .find(|c| c.status == expected)
        {
            return c;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for review cycle status {expected:?} in {ws_id}");
}

async fn wait_for_review_recovery_cycle_scan(cycle_id: &str, before: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    while tokio::time::Instant::now() < deadline {
        if taskflow_control_mods::review_orchestrator::review_recovery_cycle_scan_count(cycle_id)
            > before
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for recover_stalled_review_cycles to scan {cycle_id} (before={before})"
    );
}

async fn wait_for_state_commit_eval_rev(ws_id: &str, target_rev: i64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    while tokio::time::Instant::now() < deadline {
        if taskflow_control_mods::state_ledger::state_commit_eval_max_context_rev_for_workspace(
            ws_id,
        ) >= target_rev
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for state_commit eval max_context_rev >= {target_rev} in {ws_id}");
}

async fn wait_for_new_review_exec(
    st: &MockAgentState,
    before_len: usize,
) -> ExecuteWorkspaceItemRequest {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    while tokio::time::Instant::now() < deadline {
        let execs = st.executed_review_items();
        if execs.len() > before_len {
            return execs.last().cloned().unwrap();
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for new ACP_REVIEW execution (before_len={before_len})");
}

#[allow(clippy::too_many_arguments)]
async fn commit_item_state_with_flags_and_files(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
    item_id: &str,
    task_id: &str,
    commit_reason: CommitReason,
    item_status: TaskItemStatus,
    git_commit_sha: &str,
    structured_outcome: Option<Value>,
    guard_runs: Vec<GuardRunEvidence>,
    runtime_seq_override: Option<u64>,
    item_status_already_reported: bool,
    turn_changed_files: Vec<String>,
) -> i64 {
    let detail = get_detail(client, ctrl_url, ws_id).await;
    let ws = detail.workspace;
    let target_rev = ws.context_revision + 1;
    let runtime_seq = runtime_seq_override.unwrap_or(ws.runtime_seq + 1);
    client
        .post(format!("{ctrl_url}/internal/v1/workspaces/{ws_id}/states"))
        .json(&CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: target_rev,
            instance_token: ws.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: git_commit_sha.to_string(),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(task_id.to_string()),
            trigger_item_id: Some(item_id.to_string()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: ws.assigned_node_id.clone(),
            commit_reason,
            item_status: Some(item_status),
            item_progress_pct: Some(100),
            structured_outcome,
            guard_runs,
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq,
            item_status_already_reported,
            turn_changed_files,
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    target_rev
}

#[allow(clippy::too_many_arguments)]
async fn commit_item_state_with_flags(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
    item_id: &str,
    task_id: &str,
    commit_reason: CommitReason,
    item_status: TaskItemStatus,
    git_commit_sha: &str,
    structured_outcome: Option<Value>,
    guard_runs: Vec<GuardRunEvidence>,
    runtime_seq_override: Option<u64>,
    item_status_already_reported: bool,
) -> i64 {
    commit_item_state_with_flags_and_files(
        client,
        ctrl_url,
        ws_id,
        item_id,
        task_id,
        commit_reason,
        item_status,
        git_commit_sha,
        structured_outcome,
        guard_runs,
        runtime_seq_override,
        item_status_already_reported,
        Vec::new(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn commit_item_state(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
    item_id: &str,
    task_id: &str,
    commit_reason: CommitReason,
    item_status: TaskItemStatus,
    git_commit_sha: &str,
    structured_outcome: Option<Value>,
    guard_runs: Vec<GuardRunEvidence>,
) -> i64 {
    commit_item_state_with_flags(
        client,
        ctrl_url,
        ws_id,
        item_id,
        task_id,
        commit_reason,
        item_status,
        git_commit_sha,
        structured_outcome,
        guard_runs,
        None,
        false,
    )
    .await
}

async fn create_ws_with_override(
    client: &reqwest::Client,
    ctrl_url: &str,
    name: &str,
    mode: AutoReviewMode,
    gov_bindings: Vec<WorkspaceGovernanceBindingInput>,
) -> Workspace {
    client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: None,
            name: name.into(),
            owner_group: "qa".into(),
            common_goal: "verify v2.12 auto review barrier".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: gov_bindings,
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: Some(WorkspaceAutoReviewOverride {
                auto_review_mode: Some(mode),
                auto_remediate_mode: Some(AutoRemediateMode::BlockingOnly),
                review_model: None,
                review_thought_level: None,
                max_review_fix_rounds: None,
                max_total_auto_rounds: None,
                ..Default::default()
            }),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_barrier_blocks_queue_and_drains_after_passed_lgtm() {
    Box::pin(v212_e2e_barrier_blocks_queue_and_drains_after_passed_lgtm_inner()).await;
}

async fn v212_e2e_barrier_blocks_queue_and_drains_after_passed_lgtm_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 2).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-1").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Barrier LGTM",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "1".repeat(40);
    st.set_git(
        &sha1,
        "fp-turn1",
        Some(" crates/core/src/engine.rs | 150 ++++++++++\n 1 file changed, 150 insertions(+)"),
    );

    // 1. Start main turn 1
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement core feature".into(),
            target_node_id: Some("node-v212-1".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, main_item) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;

    // 2. Enqueue a waiting user prompt BEFORE turn 1 finishes (to verify barrier anti-queue-cutting)
    let q_resp: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "SECRET_QUEUED_PROMPT_NEVER_LEAK".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_resp.dispatched_action, "QUEUED");
    let queue_id = q_resp.queued_turn.unwrap().queue_id;

    // 3. Commit main turn 1 -> Stage 1 Trigger Gate locks REVIEWING before Stage 2 queue drain!
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_item.item_id,
        &main_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;

    let cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev_item) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // Verify ReadOnly isolation & zero queued prompt leakage
    let rev_execs = st.executed_review_items();
    assert_eq!(rev_execs.len(), 1);
    let rev_cfg = rev_execs[0].item.acp_driver_config().unwrap();
    assert_eq!(rev_cfg.permission_mode, AcpPermissionMode::ReadOnly);
    assert!(
        rev_cfg
            .session_key
            .as_deref()
            .unwrap()
            .starts_with("review-")
    );
    assert!(!rev_cfg.prompt.contains("SECRET_QUEUED_PROMPT_NEVER_LEAK"));

    // Queued turn must STILL be queued while review holds barrier
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !st.send_turn_prompts()
            .iter()
            .any(|p| p.contains("SECRET_QUEUED_PROMPT_NEVER_LEAK"))
    );
    let q_list: ListWorkspaceQueuedTurnsResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_list.queued_turns.len(), 1);

    // PinOnly keeps queued turn untouched as PROMOTED; InterruptActive without cancel_review_cycle
    // returns PROMOTED_FALLBACK_QUEUED without interrupting review or leaking the queued prompt.
    let prom_pin: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{queue_id}/promote",
            ws.workspace_id
        ))
        .json(&PromoteWorkspaceQueuedTurnRequest {
            interrupt_active: false,
            delivery_mode: Some(PromoteWorkspaceQueuedTurnDeliveryMode::PinOnly),
            cancel_review_cycle: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prom_pin.action, "PROMOTED");

    let prom: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{queue_id}/promote",
            ws.workspace_id
        ))
        .json(&PromoteWorkspaceQueuedTurnRequest {
            interrupt_active: true,
            delivery_mode: Some(PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive),
            cancel_review_cycle: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prom.action, "PROMOTED_FALLBACK_QUEUED");

    // Cross-session AppendActive must also reject cleanly as PROMOTED_FALLBACK_QUEUED
    let q_other_sess: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "other session note must stay queued".into(),
            session_key: Some("other-sub".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let q_other_id = q_other_sess.queued_turn.unwrap().queue_id;
    let prom_cross: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_other_id}/promote",
            ws.workspace_id
        ))
        .json(&PromoteWorkspaceQueuedTurnRequest {
            interrupt_active: false,
            delivery_mode: Some(PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive),
            cancel_review_cycle: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prom_cross.action, "PROMOTED_FALLBACK_QUEUED");
    client
        .delete(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_other_id}",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // 4. Complete review-* item with LGTM -> PASSED -> last_reviewed_commits advances -> queued turn dispatches!
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_item.item_id,
        &rev_item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"clean\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;

    let passed = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    assert_eq!(passed.cycle_id, cyc.cycle_id);
    assert_eq!(passed.last_verdict, Some(ReviewVerdict::Lgtm));

    for _ in 0..80 {
        if st
            .send_turn_prompts()
            .iter()
            .any(|p| p == "SECRET_QUEUED_PROMPT_NEVER_LEAK")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        st.send_turn_prompts()
            .iter()
            .any(|p| p == "SECRET_QUEUED_PROMPT_NEVER_LEAK"),
        "waiting queued turn should auto-dispatch after PASSED"
    );
    let closed = st.close_sessions.lock().unwrap().clone();
    assert!(
        closed
            .iter()
            .any(|(sk, purge)| sk.starts_with("review-") && *purge),
        "review-* subsession must be purged with purge=true"
    );
    let det_after = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_after
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha1.as_str())
    );
    assert!(det_after.active_review_cycle.is_none());

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_cumulative_diff_and_dirty_fingerprint_violation() {
    Box::pin(v212_e2e_cumulative_diff_and_dirty_fingerprint_violation_inner()).await;
}

async fn v212_e2e_cumulative_diff_and_dirty_fingerprint_violation_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 60).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-2").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Cumulative + Violation",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    // Small Tier-1 turn -> skipped in ON_RISKY
    let sha1 = "2".repeat(40);
    st.set_git(
        &sha1,
        "fp-small",
        Some(" crates/core/src/a.rs | 25 ++++\n crates/core/src/b.rs | 10 ++\n 2 files changed, 35 insertions(+)"),
    );
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "small tweak".into(),
            target_node_id: Some("node-v212-2".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, item1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &item1.item_id,
        &item1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let cyc_list: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        cyc_list.review_cycles.is_empty(),
        "Tier1 in ON_RISKY must skip and accumulate"
    );

    // Second turn pushes cumulative diff past 120 lines -> triggers Tier2
    let sha2 = "3".repeat(40);
    st.set_git(
        &sha2,
        "fp-before-review",
        Some(" crates/core/src/a.rs | 140 ++++++++\n 1 file changed, 140 insertions(+)"),
    );
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "larger follow-up".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, item2) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &item2.item_id,
        &item2.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 2 })),
        vec![],
    )
    .await;
    let cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    assert_eq!(cyc.trigger_tier, ReviewTriggerTier::Tier2);
    let (_, rev_item) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // Mutate dirty_fingerprint during review -> READ_ONLY_REVIEW_VIOLATION -> FAILED + commits unadvanced
    st.set_git(
        &sha2,
        "fp-mutated-dirty",
        Some(" crates/core/src/a.rs | 140 ++++++++\n 1 file changed, 140 insertions(+)"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_item.item_id,
        &rev_item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"clean\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    let failed = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Failed,
    )
    .await;
    assert!(
        failed
            .escalation_reason
            .as_deref()
            .unwrap_or("")
            .contains("READ_ONLY_REVIEW_VIOLATION")
    );
    let det = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert!(det.workspace.last_reviewed_commits.is_empty());

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_auto_remediate_reverify_passed_and_human_escape_hatches() {
    Box::pin(v212_e2e_auto_remediate_reverify_passed_and_human_escape_hatches_inner()).await;
}

async fn v212_e2e_auto_remediate_reverify_passed_and_human_escape_hatches_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 60).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-3").await;

    // Adaptive workspace tests NEEDS_FIX -> REMEDIATING -> REVERIFYING -> PASSED while queue waits
    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Auto Remediate",
        AutoReviewMode::Adaptive,
        vec![],
    )
    .await;
    let sha1 = "4".repeat(40);
    st.set_git(
        &sha1,
        "fp-rem-1",
        Some(" crates/a/src/lib.rs | 40 +++\n crates/a/src/b.rs | 5 +\n 2 files changed, 45 insertions(+)"),
    );

    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "add endpoint".into(),
            target_node_id: Some("node-v212-3".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, main_item) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    let q_resp: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "queued-after-remediate".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_resp.dispatched_action, "QUEUED");

    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_item.item_id,
        &main_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let (_, rev1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // Review r1 returns deterministic P1 -> auto-dispatches review_auto_fix SendTurn!
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev1.item_id,
        &rev1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 race\",\"findings\":[{\"id\":\"F-01\",\"severity\":\"P1\",\"category\":\"CONCURRENCY\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":12,\"title\":\"Fix lock\",\"evidence\":\"lock held across await\",\"fix_hint\":\"drop lock before await\",\"needs_human_decision\":false}]}"
        })),
        vec![],
    )
    .await;

    let rem_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    assert_eq!(rem_cyc.remediate_round, 1);
    assert_eq!(rem_cyc.total_auto_rounds_used, 1);
    for _ in 0..80 {
        if st
            .send_turns
            .lock()
            .unwrap()
            .iter()
            .any(|v| v.get("review_auto_fix").is_some_and(|m| !m.is_null()))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !st.send_turn_prompts()
            .iter()
            .any(|p| p == "queued-after-remediate")
    );
    assert!(
        st.send_turns
            .lock()
            .unwrap()
            .iter()
            .any(|v| v.get("review_auto_fix").is_some_and(|m| !m.is_null())),
        "remediation turn must carry review_auto_fix metadata"
    );

    // Remediation finishes -> transitions to REVERIFYING!
    let sha2 = "5".repeat(40);
    st.set_git(
        &sha2,
        "fp-rem-2",
        Some(" crates/a/src/lib.rs | 42 +++\n 1 file changed, 42 insertions(+)"),
    );
    let (_, rem_item) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rem_item.item_id,
        &rem_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 2 })),
        vec![],
    )
    .await;

    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let (_, rev2) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev2.item_id,
        &rev2.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"fixed\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    for _ in 0..80 {
        if st
            .send_turn_prompts()
            .iter()
            .any(|p| p == "queued-after-remediate")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        st.send_turn_prompts()
            .iter()
            .any(|p| p == "queued-after-remediate")
    );

    // Finish queued-after-remediate into AWAITING_HUMAN and exercise release-queue + manual remediate
    let (_, q_item) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    let q_wait: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "queued-release-queue".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let q_wait_id = q_wait.queued_turn.unwrap().queue_id;

    let sha3 = "6".repeat(40);
    st.set_git(
        &sha3,
        "fp-ah-1",
        Some(" crates/a/src/lib.rs | 130 ++++++\n 1 file changed, 130 insertions(+)"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &q_item.item_id,
        &q_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha3,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 3 })),
        vec![],
    )
    .await;
    let (_, rev3) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev3.item_id,
        &rev3.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha3,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"BLOCKED\",\"summary\":\"needs design decision\",\"findings\":[{\"id\":\"F-09\",\"severity\":\"P1\",\"category\":\"CONTRACT_DRIFT\",\"file\":\"crates/a/src/lib.rs\",\"title\":\"Design choice\",\"evidence\":\"two options\",\"fix_hint\":\"choose A or B\",\"needs_human_decision\":true}]}"
        })),
        vec![],
    )
    .await;
    let ah_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(!ah_cyc.barrier_released);

    // Promote without cancel_review_cycle fails back safely
    let prom_denied: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_wait_id}/promote",
            ws.workspace_id
        ))
        .json(&PromoteWorkspaceQueuedTurnRequest {
            interrupt_active: true,
            delivery_mode: Some(PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive),
            cancel_review_cycle: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prom_denied.action, "PROMOTED_FALLBACK_QUEUED");

    // Release queue preserves AWAITING_HUMAN + commits at sha2 + dispatches queued-release-queue!
    let rel_resp: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/release-queue",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rel_resp.action, "RELEASED_QUEUE");
    assert_eq!(
        rel_resp.cycle.status,
        WorkspaceReviewCycleStatus::AwaitingHuman
    );
    assert!(rel_resp.cycle.barrier_released);
    assert!(rel_resp.dispatched_next);
    let det_rel = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_rel
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha2.as_str())
    );

    // Finish queued-release-queue and verify manual remediate on AWAITING_HUMAN cycle works once idle
    let (_, q_run) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    st.set_git(&sha3, "fp-ah-2", None);
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &q_run.item_id,
        &q_run.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha3,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 4 })),
        vec![],
    )
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let rem_manual: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/remediate",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RemediateReviewCycleRequest {
            scope: Some(AutoRemediateMode::BlockingOnly),
            user_note: Some("apply option A".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rem_manual.action, "REMEDIATING");
    assert_eq!(
        rem_manual.cycle.status,
        WorkspaceReviewCycleStatus::Remediating
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_skip_promote_cancel_shared_5a_budget_and_crash_recovery() {
    Box::pin(v212_e2e_skip_promote_cancel_shared_5a_budget_and_crash_recovery_inner()).await;
}

async fn v212_e2e_skip_promote_cancel_shared_5a_budget_and_crash_recovery_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 60).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-4").await;

    // 1. Test /skip & InterruptActive + cancel_review_cycle=true
    let ws1 = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Skip Escape",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "7".repeat(40);
    st.set_git(
        &sha1,
        "fp-skip",
        Some(" crates/a/src/lib.rs | 130 ++++++\n 1 file changed, 130 insertions(+)"),
    );
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "risky change".into(),
            target_node_id: Some("node-v212-4".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws1.workspace_id, None).await;
    let q_skip: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "queued-after-skip".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _q_skip_id = q_skip.queued_turn.unwrap().queue_id;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let cyc_skip = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let skip_resp: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/skip",
            ws1.workspace_id, cyc_skip.cycle_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        skip_resp.cycle.status,
        WorkspaceReviewCycleStatus::CancelledByUser
    );
    assert!(skip_resp.dispatched_next);
    assert!(!st.interrupts.lock().unwrap().is_empty());
    let det_s1 = get_detail(&client, &ctrl_url, &ws1.workspace_id).await;
    assert!(
        det_s1.workspace.last_reviewed_commits.is_empty(),
        "skip must NOT advance last_reviewed_commits"
    );

    // 2. Test 5A shared budget: governance profile with REQUIRED guard + max_fix_rounds=2 + max_total_auto_rounds=2
    let prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .json(&CreateGovernanceProfileRequest {
            slug: "v212-shared-5a-budget".into(),
            name: "Shared 5A Budget".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "qa".into(),
            tags: vec![],
            description: "Tests 5A shared auto round limit".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: true,
                    auto_review_mode: AutoReviewMode::OnRisky,
                    auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                    max_review_fix_rounds: 1,
                    max_total_auto_rounds: 2,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "unit-check".into(),
                    name: "Unit Check".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "echo fail".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 15,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ws2: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "WS Shared 5A".into(),
            owner_group: "qa".into(),
            common_goal: "verify 5A".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: prof.profile_id.clone(),
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let sha2 = "8".repeat(40);
    st.set_git(
        &sha2,
        "fp-5a",
        Some(" crates/a/src/lib.rs | 150 ++++++\n 1 file changed, 150 insertions(+)"),
    );
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws2.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "start 5a".into(),
            target_node_id: Some("node-v212-4".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, w2_m) = wait_for_running_item(&client, &ctrl_url, &ws2.workspace_id, None).await;
    // Queue Q_5A so we prove guard auto-fix during REMEDIATING does NOT yield to queued turns!
    let q_5a: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws2.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "queued-during-5a".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let q_5a_id = q_5a.queued_turn.unwrap().queue_id;

    commit_item_state(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        &w2_m.item_id,
        &w2_m.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let (_, w2_rev) =
        wait_for_running_item(&client, &ctrl_url, &ws2.workspace_id, Some("ACP_REVIEW")).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        &w2_rev.item_id,
        &w2_rev.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 bug\",\"findings\":[{\"id\":\"F-01\",\"severity\":\"P1\",\"category\":\"CORRECTNESS\",\"file\":\"crates/a/src/lib.rs\",\"title\":\"Fix bug\",\"evidence\":\"bad branch\",\"fix_hint\":\"fix condition\",\"needs_human_decision\":false}]}"
        })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    let (_, w2_rem) = wait_for_running_item(&client, &ctrl_url, &ws2.workspace_id, None).await;

    // Remediation commits SessionIdle with failing REQUIRED guard -> guard autofix runs WITHOUT yielding!
    let fail_guard = GuardRunEvidence {
        rule_id: "unit-check".into(),
        rule_name: "Unit Check".into(),
        enforcement: GuardEnforcementMode::Required,
        status: GuardRunStatus::Failed,
        exit_code: Some(1),
        duration_ms: 10,
        output_tail_redacted: "assertion failed".into(),
        matched_files: vec!["crates/a/src/lib.rs".into()],
        source_profile_slug: prof.slug.clone(),
        repo_id: None,
        executed_at: "2026-12-17T00:00:00Z".into(),
        rule_fingerprint: None,
        skip_reason: None,
    };
    commit_item_state(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        &w2_rem.item_id,
        &w2_rem.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 2, "guard_runs": [fail_guard.clone()] })),
        vec![fail_guard.clone()],
    )
    .await;

    // Wait for total_auto_rounds_used == 2 (1 review fix + 1 guard autofix) and Q_5A still NOT dispatched
    for _ in 0..80 {
        let resp: ListWorkspaceReviewCyclesResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                ws2.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if resp
            .active_review_cycle
            .as_ref()
            .is_some_and(|c| c.total_auto_rounds_used == 2)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !st.send_turn_prompts()
            .iter()
            .any(|p| p == "queued-during-5a")
    );

    // Second guard failure exhausts 5A budget (2/2) -> escalates to AWAITING_HUMAN!
    commit_item_state(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        &w2_rem.item_id,
        &w2_rem.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 3,
            "guard_auto_fix": { "round": 1, "max_rounds": 2, "failed_rule_ids": ["unit-check"], "source_turn_count": 2 },
            "guard_runs": [fail_guard.clone()]
        })),
        vec![fail_guard],
    )
    .await;
    let cyc_5a_ah = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(cyc_5a_ah.total_auto_rounds_used, 2);

    // Promote InterruptActive + cancel_review_cycle=true clears AWAITING_HUMAN barrier & dispatches Q_5A!
    let prom_cancel: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_5a_id}/promote",
            ws2.workspace_id
        ))
        .json(&PromoteWorkspaceQueuedTurnRequest {
            interrupt_active: true,
            delivery_mode: Some(PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive),
            cancel_review_cycle: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prom_cancel.action, "PROMOTED_AND_DISPATCHED");

    // 3. Test restart/crash self-healing: shut down, seed stale PENDING_REVIEW row (>180s), start Control 2 -> recovers to AWAITING_HUMAN
    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;

    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let old_ts = "2020-01-01T00:00:00Z".to_string();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-STALE-1".into(),
        workspace_id: ws1.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: m1.task_id.clone(),
        source_item_id: m1.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::PendingReview,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["stale test".into()],
        review_base_commits: BTreeMap::new(),
        review_target_commits: BTreeMap::new(),
        dirty_fingerprint_before: None,
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_summary: None,
        supplemental_notes: vec![],
        finding_decisions: vec![],
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 0,
        initial_p2_count: 0,
        round_metrics: Vec::new(),
        findings: vec![],
        escalation_reason: None,
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 1,
        created_at: old_ts.clone(),
        updated_at: old_ts,
        finished_at: None,
    })
    .await
    .unwrap();
    repo.close().await;

    let (handle2, ctrl_url2, _) = start_control(tmp.path(), 1).await;
    let recovered = wait_for_cycle_status(
        &client,
        &ctrl_url2,
        &ws1.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(recovered.cycle_id, "RCY-STALE-1");
    assert!(!recovered.barrier_released);

    let _ = handle2.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_remediation_hardening_guards_input_barrier_and_sse() {
    Box::pin(v212_e2e_remediation_hardening_guards_input_barrier_and_sse_inner()).await;
}

async fn v212_e2e_remediation_hardening_guards_input_barrier_and_sse_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 5).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-h").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-hardening",
        AutoReviewMode::Adaptive,
        vec![],
    )
    .await;
    let sha1 = "e".repeat(40);
    st.set_git(&sha1, "fp-h-1", None);

    let sub: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "bump Cargo.toml".into(),
            target_node_id: Some("node-v212-h".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(matches!(
        sub.dispatched_action.as_str(),
        "START_OR_RESUME" | "SEND_TURN"
    ));

    let (_, main_it) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    // P1-10: Cargo.toml matches default/policy sensitive glob so must trigger Tier2 review instead of skipping as release bump.
    st.set_git(
        &sha1,
        "fp-h-1",
        Some(" Cargo.toml | 2 +-\n 1 file changed, 1 insertion(+), 1 deletion(-)\n"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_it.item_id,
        &main_it.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;

    let cyc_rev = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let rev_item_id = cyc_rev.current_review_item_id.clone().unwrap();
    let (_, rev_it) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    assert_eq!(rev_it.item_id, rev_item_id);

    // P0-5: POST /input rejecting direct mutation of review-* sessions & rejecting main mutation during active barrier.
    let detail_during_rev = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    let ep_during_rev = detail_during_rev.workspace.current_epoch;
    let r_send_rev = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: ep_during_rev,
            idempotency_key: "bad-send-rev-1".into(),
            payload: WorkspaceInputPayload::SendTurn {
                session_key: cyc_rev.current_review_session_key.clone().unwrap(),
                item_id: Some(rev_item_id.clone()),
                prompt: "hijack".into(),
                model: None,
                thought_level: None,
                attachments: vec![],
                system_context: None,
                turn_id: None,
                guard_auto_fix: None,
                review_auto_fix: None,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_send_rev.status(), StatusCode::BAD_REQUEST);

    let r_purge_rev = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: ep_during_rev,
            idempotency_key: "bad-purge-rev-1".into(),
            payload: WorkspaceInputPayload::CloseSession {
                session_key: cyc_rev.current_review_session_key.clone().unwrap(),
                purge: true,
                reclaim_record: None,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_purge_rev.status(), StatusCode::BAD_REQUEST);

    let r_append_barrier = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: ep_during_rev,
            idempotency_key: "bad-append-barrier-1".into(),
            payload: WorkspaceInputPayload::AppendTurn {
                session_key: "main".into(),
                item_id: Some(main_it.item_id.clone()),
                prompt: "bypass barrier".into(),
                attachments: vec![],
                turn_id: None,
                allow_review_context: false,
                review_cycle_id: None,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_append_barrier.status(), StatusCode::CONFLICT);

    // P0-3: NEEDS_FIX with empty findings MUST escalate to AwaitingHuman, NOT mark Passed.
    let empty_needs_fix = "```taskflow-review\n{\"verdict\":\"NEEDS_FIX\",\"summary\":\"needs manual check\",\"findings\":[]}\n```";
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_it.item_id,
        &rev_it.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": empty_needs_fix })),
        vec![],
    )
    .await;

    let ah_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(ah_cyc.cycle_id, cyc_rev.cycle_id);
    assert!(!ah_cyc.barrier_released);

    // P2-5: /remediate rejects scope=OFF and empty filtered findings with no user_note.
    let r_off = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/remediate",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RemediateReviewCycleRequest {
            scope: Some(AutoRemediateMode::Off),
            user_note: Some("note".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_off.status(), StatusCode::BAD_REQUEST);

    let r_empty = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/remediate",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RemediateReviewCycleRequest {
            scope: Some(AutoRemediateMode::BlockingOnly),
            user_note: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_empty.status(), StatusCode::BAD_REQUEST);

    // P1-13: GET /stream receives multiplexed state_changed SSE frame containing active_review_cycle on transition.
    let mut sse_resp = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream?since_seq=0",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let first_chunk = tokio::time::timeout(Duration::from_secs(5), sse_resp.chunk())
        .await
        .expect("initial SSE keepalive timeout")
        .unwrap()
        .unwrap();
    let first_text = String::from_utf8_lossy(&first_chunk);
    assert!(first_text.contains("connected"));

    // P0-6: Release barrier -> start busy main turn -> verify /remediate rejects busy workspace (409).
    let rel_resp: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/release-queue",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(rel_resp.cycle.barrier_released);

    // Consume multiplexed state_changed SSE frame from release-queue transition!
    let mut sse_collected = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(Some(chunk))) =
            tokio::time::timeout(Duration::from_secs(2), sse_resp.chunk()).await
        {
            sse_collected.push_str(&String::from_utf8_lossy(&chunk));
            if sse_collected.contains("\"active_review_cycle\"")
                && sse_collected.contains("\"barrier_released\":true")
            {
                break;
            }
        }
    }
    assert!(
        sse_collected.contains("event: state_changed")
            && sse_collected.contains("\"active_review_cycle\"")
            && sse_collected.contains(&ah_cyc.cycle_id),
        "expected multiplexed state_changed SSE with active_review_cycle, got: {sse_collected}"
    );
    drop(sse_resp);

    // Now start a running turn on `main` and confirm /remediate on released AWAITING_HUMAN returns 409 Conflict when workspace is busy!
    let sub_busy: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "busy work".into(),
            target_node_id: Some("node-v212-h".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(matches!(
        sub_busy.dispatched_action.as_str(),
        "START_OR_RESUME" | "SEND_TURN"
    ));
    let _ = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;

    let r_busy_rem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/remediate",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RemediateReviewCycleRequest {
            scope: Some(AutoRemediateMode::BlockingOnly),
            user_note: Some("try while busy".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_busy_rem.status(), StatusCode::CONFLICT);

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_rapid_session_idle_turn_submit_no_abba_deadlock_or_spurious_409() {
    Box::pin(v212_e2e_rapid_session_idle_turn_submit_no_abba_deadlock_or_spurious_409_inner())
        .await;
}

async fn v212_e2e_rapid_session_idle_turn_submit_no_abba_deadlock_or_spurious_409_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 2).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-abba").await;

    // 1. AutoReviewMode::Off -> immediate POST /turns (no queue_if_busy) right after SessionIdle
    // must NEVER raise spurious review_eval_gates 409 Conflict across consecutive turns.
    let ws_off = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Off Fast Submit",
        AutoReviewMode::Off,
        vec![],
    )
    .await;
    let sub1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_off.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "off turn 1".into(),
            target_node_id: Some("node-v212-abba".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, off_item) = wait_for_running_item(&client, &ctrl_url, &ws_off.workspace_id, None).await;

    for round in 2..=3u32 {
        commit_item_state(
            &client,
            &ctrl_url,
            &ws_off.workspace_id,
            &off_item.item_id,
            &sub1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &"1".repeat(40),
            Some(json!({ "status": "ok", "turn_count": round - 1 })),
            vec![],
        )
        .await;
        // Intentionally zero sleep between SessionIdle commit and POST /turns without queue_if_busy!
        let next_resp = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/turns",
                ws_off.workspace_id
            ))
            .json(&SubmitWorkspaceTurnRequest {
                prompt: format!("off turn {round}"),
                ..Default::default()
            })
            .send()
            .await
            .unwrap();
        let next_status = next_resp.status();
        let next_body = next_resp.text().await.unwrap();
        assert!(
            next_status.is_success(),
            "AutoReviewMode::Off rapid turn {round} must not hit 409: status={next_status} body={next_body}"
        );
        let next_parsed: SubmitWorkspaceTurnResponse = serde_json::from_str(&next_body).unwrap();
        assert_eq!(next_parsed.dispatched_action, "SEND_TURN");
    }

    // 2. AutoReviewMode::OnRisky with a 180ms slow git-status while review_orchestrator holds eval_gate
    // and contends on workspace_dispatch_lock for a zero-change QA turn -> immediate POST /turns
    // must wait for eval_gate (>= 120ms, proving zero TOCTOU) and break AB-BA cleanly (< 2000ms)
    // instead of deadlocking at 1500ms with 409.
    *st.git_status_delay_ms.lock().unwrap() = 180;
    let same_sha = "2".repeat(40);
    st.set_git(&same_sha, "fp-qa-clean", None);

    let ws_auto = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Auto ABBA",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;

    let t_auto_1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_auto.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "read-only question".into(),
            target_node_id: Some("node-v212-abba".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, auto_item) =
        wait_for_running_item(&client, &ctrl_url, &ws_auto.workspace_id, None).await;

    // Wait briefly isn't needed: commit clean zero-change ResearchQa outcome and immediately POST /turns.
    commit_item_state(
        &client,
        &ctrl_url,
        &ws_auto.workspace_id,
        &auto_item.item_id,
        &t_auto_1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &same_sha,
        Some(json!({
            "status": "ok",
            "driver": "ACP_AGENT",
            "turn_count": 1,
            "turn_harvest": {
                "scope": auto_item.item_id,
                "goal_alignment": "PASS",
                "change_kind": "RESEARCH_QA",
                "summary": "QA only",
                "deliverables": {
                    "workspace_docs": [],
                    "data_repo_commit": same_sha,
                    "release_tag": null
                },
                "verification": ["checked"],
                "open_items": [],
                "review_verdict": "LGTM",
                "severity_counts": { "p0": 0, "p1": 0, "p2": 0 }
            }
        })),
        vec![],
    )
    .await;

    let started = std::time::Instant::now();
    let t_auto_2_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_auto.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "follow-up question after QA".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let elapsed = started.elapsed();
    let t_auto_2_status = t_auto_2_resp.status();
    let t_auto_2_body = t_auto_2_resp.text().await.unwrap();
    assert!(
        t_auto_2_status.is_success(),
        "AutoReviewMode::OnRisky QA rapid turn 2 failed (status={t_auto_2_status} elapsed={elapsed:?} body={t_auto_2_body})"
    );
    assert!(
        elapsed >= Duration::from_millis(120),
        "expected POST /turns to observe pre-commit eval_gate and wait for 180ms git-status RPC, only took {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_millis(2000),
        "AB-BA waiter should settle promptly once git-status completes, took {elapsed:?}"
    );
    let t_auto_2: SubmitWorkspaceTurnResponse = serde_json::from_str(&t_auto_2_body).unwrap();
    assert_eq!(t_auto_2.dispatched_action, "SEND_TURN");

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_stall_recovery_spares_pre_checkpoint_and_replays_completed_review_and_skips_research_qa_retrigger()
 {
    Box::pin(
        v212_e2e_stall_recovery_spares_pre_checkpoint_and_replays_completed_review_and_skips_research_qa_retrigger_inner(),
    )
    .await;
}

async fn v212_e2e_stall_recovery_spares_pre_checkpoint_and_replays_completed_review_and_skips_research_qa_retrigger_inner()
 {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 1).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) =
        spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-p0-fixes").await;

    let sha1 = "3".repeat(40);
    st.set_git(
        &sha1,
        "fp-p0-1",
        Some(" crates/a/src/lib.rs | 160 ++++++\n"),
    );

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS P0 Hardening",
        AutoReviewMode::Adaptive,
        vec![],
    )
    .await;

    let t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement initial change".into(),
            target_node_id: Some("node-v212-p0-fixes".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;

    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &t1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;

    let cyc1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (detail1, rev1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // P0-1a: pre_checkpoint fast status report sets ACP_REVIEW to SessionIdle while BuiltinGit pushes checkpoint.
    // AutoScheduler (scan_secs = 1) runs recover_stalled_review_cycles and MUST spare it during handoff grace.
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: detail1.workspace.current_epoch,
            instance_token: detail1.workspace.instance_token.clone().unwrap_or_default(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(rev1.task_id.clone()),
            active_item_id: Some(rev1.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: detail1.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let scans_after_report =
        taskflow_control_mods::review_orchestrator::review_recovery_cycle_scan_count(
            &cyc1.cycle_id,
        );
    wait_for_review_recovery_cycle_scan(&cyc1.cycle_id, scans_after_report + 1).await;
    let cycles_during_grace: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cyc1_after_grace = cycles_during_grace
        .review_cycles
        .iter()
        .find(|c| c.cycle_id == cyc1.cycle_id)
        .unwrap();
    assert_eq!(
        cyc1_after_grace.status,
        WorkspaceReviewCycleStatus::Reviewing,
        "pre_checkpoint SessionIdle must NOT be killed by recover_stalled_review_cycles during grace window"
    );

    // Finish rev1 cleanly -> Cycle 1 transitions to Passed.
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev1.item_id,
        &rev1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_response_text": "```taskflow-review\n{\"verdict\":\"LGTM\",\"summary\":\"clean\",\"findings\":[]}\n```"
        })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;

    // P0-2: Trigger Cycle 2 on new code change -> NEEDS_FIX manual escalation -> release-queue (last_reviewed_commits stays stale at sha1).
    let sha2 = "4".repeat(40);
    st.set_git(
        &sha2,
        "fp-p0-2",
        Some(" crates/a/src/lib.rs | 175 ++++++\n"),
    );
    let _t2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "second edit".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m2) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m2.item_id,
        &m2.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 2 })),
        vec![],
    )
    .await;
    let (_, rev2) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev2.item_id,
        &rev2.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_response_text": "```taskflow-review\n{\"verdict\":\"NEEDS_FIX\",\"summary\":\"needs human\",\"findings\":[{\"id\":\"F-H1\",\"severity\":\"P1\",\"category\":\"SECURITY\",\"file\":\"crates/a/src/lib.rs\",\"title\":\"Need human\",\"evidence\":\"e\",\"fix_hint\":\"f\",\"needs_human_decision\":true,\"blocks_auto_remediate_reason\":\"design decision\"}]}\n```"
        })),
        vec![],
    )
    .await;
    let cyc2 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;

    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/release-queue",
            ws.workspace_id, cyc2.cycle_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // P1-1: Commit non-PDS BuiltinGit checkpoint increment + RESEARCH_QA turn -> must NOT re-trigger Cycle 3!
    let sha2_qa = format!("{}a", "4".repeat(39));
    st.set_git(
        &sha2_qa,
        "fp-p0-2-qa",
        Some(" crates/a/src/lib.rs | 175 ++++++\n"),
    );
    let _t_qa: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "评审修改".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m_qa) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m_qa.item_id,
        &m_qa.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2_qa,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 3,
            "turn_harvest": {
                "scope": m_qa.item_id,
                "goal_alignment": "PASS",
                "change_kind": "RESEARCH_QA",
                "summary": "read-only review",
                "deliverables": {
                    "workspace_docs": [],
                    "data_repo_commit": sha2_qa,
                    "release_tag": null
                },
                "verification": ["ok"],
                "open_items": [],
                "review_verdict": "LGTM",
                "severity_counts": { "p0": 0, "p1": 0, "p2": 0 }
            }
        })),
        vec![],
    )
    .await;

    tokio::time::sleep(Duration::from_millis(250)).await;
    let after_qa: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        after_qa.review_cycles.len(),
        2,
        "pure RESEARCH_QA turn with BuiltinGit workspace checkpoint increment must not trigger a duplicate review cycle"
    );

    // Commit zero-change non-RESEARCH_QA turn on SAME (sha2, fp-p0-2) -> unchanged snapshot dedup still skips!
    st.set_git(
        &sha2,
        "fp-p0-2",
        Some(" crates/a/src/lib.rs | 175 ++++++\n"),
    );
    let _t_noop: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "status check".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m_noop) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m_noop.item_id,
        &m_noop.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 4 })),
        vec![],
    )
    .await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let after_noop: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        after_noop.review_cycles.len(),
        2,
        "unchanged snapshot after released barrier must not re-trigger review"
    );

    // Now make a REAL code change -> Cycle 3 DOES trigger!
    let sha3 = "5".repeat(40);
    st.set_git(
        &sha3,
        "fp-p0-3",
        Some(" crates/a/src/lib.rs | 180 ++++++\n"),
    );
    let _t3: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "apply new fix".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (d_m3, m3) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: d_m3.workspace.current_epoch,
            context_revision: d_m3.workspace.context_revision + 1,
            instance_token: d_m3.workspace.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: sha3.clone(),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(m3.task_id.clone()),
            trigger_item_id: Some(m3.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: d_m3.workspace.assigned_node_id.clone(),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({ "driver": "ACP_AGENT", "turn_count": 5 })),
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: d_m3.workspace.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: vec!["crates/a/src/lib.rs".into()],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let (d_rev3, rev3) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    let cyc3 = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json::<ListWorkspaceReviewCyclesResponse>()
        .await
        .unwrap()
        .active_review_cycle
        .expect("Cycle 3 active");
    assert_eq!(cyc3.status, WorkspaceReviewCycleStatus::Reviewing);

    // P0-1b: Simulate crash right after authoritative STATE_COMMIT persisted Completed + LGTM outcome
    // BEFORE ReviewFinished ran; backdate updated_at past handoff grace and restart Control 2.
    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;

    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: d_rev3.workspace.current_epoch,
            context_revision: d_rev3.workspace.context_revision + 1,
            instance_token: d_rev3.workspace.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: sha3.clone(),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(rev3.task_id.clone()),
            trigger_item_id: Some(rev3.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: d_rev3.workspace.assigned_node_id.clone(),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "driver": "ACP_AGENT",
                "review_response_text": "```taskflow-review\n{\"verdict\":\"LGTM\",\"summary\":\"recovered cleanly\",\"findings\":[]}\n```"
            })),
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: d_rev3.workspace.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: Vec::new(),
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        },
    )
    .await
    .unwrap();
    repo.set_task_item_updated_at_for_test(&rev3.item_id, "2020-01-01T00:00:00Z")
        .await
        .unwrap();
    // Checked transition helper must refuse overwriting an already-Passed cycle.
    assert!(
        repo.mark_review_cycle_awaiting_human_from(
            &ws.workspace_id,
            &cyc1.cycle_id,
            &[WorkspaceReviewCycleStatus::Reviewing],
            "stale overwrite attempt",
            None,
            0,
            0,
            0,
            vec![],
        )
        .await
        .is_err()
    );
    repo.close().await;

    let scans_before_cyc3 =
        taskflow_control_mods::review_orchestrator::review_recovery_cycle_scan_count(
            &cyc3.cycle_id,
        );
    let (handle2, ctrl_url2, _) = start_control(tmp.path(), 1).await;

    // P1-1: AutoScheduler runs while agent tunnel is transiently reconnecting (!node_ok).
    // Must defer Completed replay instead of downgrading valid LGTM into AwaitingHuman.
    wait_for_review_recovery_cycle_scan(&cyc3.cycle_id, scans_before_cyc3).await;
    let during_reconnect: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url2}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let cyc3_offline = during_reconnect
        .review_cycles
        .iter()
        .find(|c| c.cycle_id == cyc3.cycle_id)
        .unwrap();
    assert_eq!(
        cyc3_offline.status,
        WorkspaceReviewCycleStatus::Reviewing,
        "Completed review replay must wait while assigned agent node is transiently reconnecting"
    );

    let (st2, tunnel_guard2) =
        spawn_mock_agent_tunnel(&client, &ctrl_url2, "node-v212-p0-fixes").await;
    st2.set_git(
        &sha3,
        "fp-p0-3",
        Some(" crates/a/src/lib.rs | 180 ++++++\n"),
    );

    let mut cyc3_replayed = None;
    for _ in 0..240 {
        let resp: ListWorkspaceReviewCyclesResponse = client
            .get(format!(
                "{ctrl_url2}/api/v1/workspaces/{}/review-cycles",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(c) = resp
            .review_cycles
            .into_iter()
            .find(|c| c.cycle_id == cyc3.cycle_id && c.status == WorkspaceReviewCycleStatus::Passed)
        {
            cyc3_replayed = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let cyc3_replayed =
        cyc3_replayed.expect("Completed ACP_REVIEW LGTM must replay to Passed on startup recovery");
    assert_eq!(cyc3_replayed.last_verdict, Some(ReviewVerdict::Lgtm));

    tunnel_guard2.shutdown().await;
    let _ = handle2.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_console_remediation_falls_back_to_execute_on_409_and_rolls_back_rounds_on_hard_failure()
 {
    tokio::time::timeout(
        Duration::from_secs(45),
        Box::pin(
            v212_e2e_console_remediation_falls_back_to_execute_on_409_and_rolls_back_rounds_on_hard_failure_inner(),
        ),
    )
    .await
    .expect("v212 console remediation fallback/rollback/reconnect E2E timed out");
}

async fn v212_e2e_console_remediation_falls_back_to_execute_on_409_and_rolls_back_rounds_on_hard_failure_inner()
 {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 1).await;
    let client = no_proxy_client();
    let node_id = "node-v212-remed";
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Console Remediation Fallback",
        AutoReviewMode::Adaptive,
        vec![],
    )
    .await;

    // Scenario A: /input returns recoverable 409 Conflict -> fallback to /items/execute -> Reverifying -> Passed.
    let sha1 = "a".repeat(40);
    st.set_git(
        &sha1,
        "fp-remed-a1",
        Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)"),
    );
    let _t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement handler".into(),
            target_node_id: Some(node_id.into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let (_, rev1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // Inject recoverable 409 Conflict before finishing ACP_REVIEW with a P1 finding.
    *st.input_error_once.lock().unwrap() = Some((
        StatusCode::CONFLICT,
        json!({
            "code": "ERR_CONFLICT",
            "message": format!("conflict: workspace {} has no active MultiTurn ACP item", ws.workspace_id)
        }),
    ));
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev1.item_id,
        &rev1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 bug\",\"findings\":[{\"id\":\"F-A1\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":10,\"title\":\"Fix edge case\",\"evidence\":\"missing check\",\"fix_hint\":\"add guard\",\"needs_human_decision\":false}]}"
        })),
        vec![],
    )
    .await;

    let cyc1_rem = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    assert_eq!(cyc1_rem.remediate_round, 1);
    assert_eq!(cyc1_rem.total_auto_rounds_used, 1);

    let mut fallback_exec = None;
    for _ in 0..80 {
        fallback_exec = st
            .executed_items
            .lock()
            .unwrap()
            .iter()
            .find(|req| req.item.item_id == m1.item_id && req.item.exec_type != "ACP_REVIEW")
            .cloned();
        if fallback_exec.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let fallback_exec = fallback_exec
        .expect("recoverable 409 on /input must fall back to /items/execute for source_item");
    let fb_cfg = fallback_exec.item.acp_driver_config().unwrap();
    assert_eq!(fb_cfg.session_mode, SessionMode::MultiTurn);
    let fb_meta = fb_cfg
        .review_auto_fix
        .expect("fallback /items/execute must carry review_auto_fix metadata");
    assert_eq!(fb_meta.cycle_id, cyc1_rem.cycle_id);
    assert_eq!(fb_meta.round, 1);
    assert_eq!(fb_meta.max_rounds, 0);

    // Complete fallback remediation -> Reverifying -> LGTM -> Passed.
    let sha1_fixed = "b".repeat(40);
    st.set_git(
        &sha1_fixed,
        "fp-remed-a2",
        Some(" crates/a/src/lib.rs | 162 ++++++\n 1 file changed, 162 insertions(+)"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1_fixed,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 2,
            "review_auto_fix": fb_meta
        })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let (_, rev1_verify) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev1_verify.item_id,
        &rev1_verify.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1_fixed,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"verified\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;

    // Scenario B: /input 409 + /items/execute 500 hard failure -> rolls back rounds and source_item -> SessionIdle,
    // allowing manual retry without leaking round budget.
    let sha2 = "c".repeat(40);
    st.set_git(
        &sha2,
        "fp-remed-b1",
        Some(" crates/a/src/lib.rs | 190 ++++++\n 1 file changed, 190 insertions(+)"),
    );
    let _t2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "second change".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m2) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m2.item_id,
        &m2.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 3 })),
        vec![],
    )
    .await;
    let (_, rev2) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    *st.input_error_once.lock().unwrap() = Some((
        StatusCode::CONFLICT,
        json!({
            "code": "ERR_CONFLICT",
            "message": format!("conflict: workspace {} has no active MultiTurn ACP item", ws.workspace_id)
        }),
    ));
    *st.execute_error_once.lock().unwrap() = Some((
        StatusCode::INTERNAL_SERVER_ERROR,
        json!({
            "code": "ERR_INTERNAL",
            "message": "injected execute failure"
        }),
    ));
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev2.item_id,
        &rev2.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 check\",\"findings\":[{\"id\":\"F-B1\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":20,\"title\":\"Fix B\",\"evidence\":\"bad branch\",\"fix_hint\":\"fix branch\",\"needs_human_decision\":false}]}"
        })),
        vec![],
    )
    .await;

    let cyc2_ah = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(
        cyc2_ah.remediate_round, 0,
        "failed remediation dispatch must roll back remediate_round"
    );
    assert_eq!(
        cyc2_ah.total_auto_rounds_used, 0,
        "failed remediation dispatch must roll back total_auto_rounds_used"
    );
    assert!(cyc2_ah.current_remediate_item_id.is_none());
    let det_b = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    let src_b = det_b
        .items
        .iter()
        .find(|it| it.item_id == m2.item_id)
        .unwrap();
    assert_eq!(src_b.status, TaskItemStatus::SessionIdle);

    // Manual retry must succeed with round 1 (proving zero leaked round budget).
    let retry_resp: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/remediate",
            ws.workspace_id, cyc2_ah.cycle_id
        ))
        .json(&RemediateReviewCycleRequest {
            scope: Some(AutoRemediateMode::BlockingOnly),
            user_note: Some("manual retry after rollback".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retry_resp.action, "REMEDIATING");
    assert_eq!(retry_resp.cycle.remediate_round, 1);
    assert_eq!(retry_resp.cycle.total_auto_rounds_used, 1);

    // Scenario C:
    // (1) P2-2a: ConsoleMultiturn Remediating + SessionIdle with matching review_auto_fix outcome replays to Reverifying.
    let det_c1 = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;

    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: det_c1.workspace.current_epoch,
            context_revision: det_c1.workspace.context_revision + 1,
            instance_token: det_c1.workspace.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: sha2.clone(),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(m2.task_id.clone()),
            trigger_item_id: Some(m2.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: det_c1.workspace.assigned_node_id.clone(),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 4,
                "review_auto_fix": {
                    "cycle_id": cyc2_ah.cycle_id,
                    "round": 1,
                    "max_rounds": 1,
                    "blocking_finding_ids": ["F-B1"],
                    "p0_count": 0,
                    "p1_count": 1,
                    "p2_count": 0
                }
            })),
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: det_c1.workspace.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: Vec::new(),
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        },
    )
    .await
    .unwrap();
    repo.set_task_item_updated_at_for_test(&m2.item_id, "2020-01-01T00:00:00Z")
        .await
        .unwrap();
    repo.close().await;

    let (handle2, ctrl_url2, _) = start_control(tmp.path(), 1).await;
    let (st2, tunnel_guard2) = spawn_mock_agent_tunnel(&client, &ctrl_url2, node_id).await;
    st2.set_git(
        &sha2,
        "fp-remed-c1",
        Some(" crates/a/src/lib.rs | 190 ++++++\n"),
    );
    let cyc2_reverify = wait_for_cycle_status(
        &client,
        &ctrl_url2,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    assert_eq!(cyc2_reverify.cycle_id, cyc2_ah.cycle_id);
    let (det_c2, rev2_verify) =
        wait_for_running_item(&client, &ctrl_url2, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // (2) P1-3: Bound reconnect deferral so TUNNEL_OFFLINE exits after grace -> AwaitingHuman.
    tunnel_guard2.shutdown().await;
    let _ = handle2.shutdown_checked(ShutdownOptions::default()).await;

    let repo2 = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo2
        .commit_authoritative_state(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: det_c2.workspace.current_epoch,
                context_revision: det_c2.workspace.context_revision + 1,
                instance_token: det_c2.workspace.instance_token.clone().unwrap_or_default(),
                git_branch: "master".into(),
                git_commit_sha: sha2.clone(),
                context_digest_sha256: "b".repeat(64),
                trigger_task_id: Some(rev2_verify.task_id.clone()),
                trigger_item_id: Some(rev2_verify.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: det_c2.workspace.assigned_node_id.clone(),
                commit_reason: CommitReason::IdleSuspend,
                item_status: Some(TaskItemStatus::SessionIdle),
                item_progress_pct: Some(100),
                structured_outcome: None,
                guard_runs: Vec::new(),
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: Vec::new(),
                runtime_seq: det_c2.workspace.runtime_seq + 1,
                item_status_already_reported: false,
                turn_changed_files: Vec::new(),
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
                turn_telemetry: None,
                diagnostic_snapshot: None,
                data_repo_export_snapshots: vec![],
            },
        )
        .await
        .unwrap();
    repo2
        .set_task_item_updated_at_for_test(&rev2_verify.item_id, "2020-01-01T00:00:00Z")
        .await
        .unwrap();
    repo2.close().await;

    let scans_before_cyc2_ah =
        taskflow_control_mods::review_orchestrator::review_recovery_cycle_scan_count(
            &cyc2_ah.cycle_id,
        );
    let (handle3, ctrl_url3, _) = start_control(tmp.path(), 1).await;
    // Keep node Healthy via heartbeat while leaving WebSocket tunnel disconnected (TUNNEL_OFFLINE).
    client
        .post(format!("{ctrl_url3}/internal/v1/nodes/{node_id}/heartbeat"))
        .json(&NodeHeartbeatRequest {
            report_seq: 9,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: Vec::new(),
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    wait_for_review_recovery_cycle_scan(&cyc2_ah.cycle_id, scans_before_cyc2_ah).await;
    let cyc2_spared: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url3}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        cyc2_spared
            .review_cycles
            .iter()
            .find(|c| c.cycle_id == cyc2_ah.cycle_id)
            .unwrap()
            .status,
        WorkspaceReviewCycleStatus::Reverifying,
        "must defer briefly while TUNNEL_OFFLINE node is within bounded reconnect grace"
    );

    taskflow_control_mods::review_orchestrator::backdate_reconnect_defer_for_test(
        &cyc2_ah.cycle_id,
        200,
    );
    let cyc2_escalated = wait_for_cycle_status(
        &client,
        &ctrl_url3,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(cyc2_escalated.cycle_id, cyc2_ah.cycle_id);

    let _ = handle3.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_remediation_404_reactivate_guard_autofix_fallback_and_completed_pre_checkpoint_defer()
 {
    tokio::time::timeout(
        Duration::from_secs(45),
        Box::pin(
            v212_e2e_remediation_404_reactivate_guard_autofix_fallback_and_completed_pre_checkpoint_defer_inner(),
        ),
    )
    .await
    .expect("v212 404 reactivate / guard autofix fallback / Completed pre_checkpoint defer E2E timed out");
}

async fn v212_e2e_remediation_404_reactivate_guard_autofix_fallback_and_completed_pre_checkpoint_defer_inner()
 {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 60).await;
    let client = no_proxy_client();
    let node_id = "node-v212-404-reactivate";
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

    let prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .json(&CreateGovernanceProfileRequest {
            slug: "v212-404-reactivate-prof".into(),
            name: "404 Reactivate & Guard Fallback".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "qa".into(),
            tags: vec![],
            description: "Covers P0-1 reactivate, P1-1 guard fallback, and P1-2 Completed defer"
                .into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: true,
                    auto_review_mode: AutoReviewMode::Adaptive,
                    auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                    max_review_fix_rounds: 1,
                    max_total_auto_rounds: 3,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "rust-p1-check".into(),
                    name: "Rust P1 Check".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "echo check".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 15,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "WS P0-1 Reactivate & Guard Fallback".into(),
            owner_group: "qa".into(),
            common_goal: "verify P0-1, P1-1, P1-2".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: prof.profile_id.clone(),
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let sha1 = "d".repeat(40);
    st.set_git(
        &sha1,
        "fp-404-react-1",
        Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)"),
    );

    let _t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement core change".into(),
            target_node_id: Some(node_id.into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let (_, rev1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // Part A (P0-1): /input 404 -> /items/execute 404 -> Pause/Resume/reactivate_fenced_workspace
    // while eval_gate_guard is held MUST still pass m1 + review_auto_fix in /activate and land m1 as Running.
    st.activated_items.lock().unwrap().clear();
    *st.input_error_once.lock().unwrap() = Some((
        StatusCode::NOT_FOUND,
        json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
    ));
    *st.execute_error_once.lock().unwrap() = Some((
        StatusCode::NOT_FOUND,
        json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
    ));
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev1.item_id,
        &rev1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 defect\",\"findings\":[{\"id\":\"F-R1\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":8,\"title\":\"Fix reactivate\",\"evidence\":\"ev\",\"fix_hint\":\"fix\",\"needs_human_decision\":false}]}"
        })),
        vec![],
    )
    .await;

    let cyc1_rem = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    let activated_remed = {
        let mut found = None;
        for _ in 0..80 {
            found = st
                .activated_items
                .lock()
                .unwrap()
                .iter()
                .flatten()
                .find(|it| it.item_id == m1.item_id)
                .cloned();
            if found.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        found.expect("404 reactivate_fenced_workspace must pass source_item in active_item despite eval_gate_guard")
    };
    assert_eq!(
        activated_remed
            .acp_driver_config()
            .unwrap()
            .review_auto_fix
            .as_ref()
            .expect("reactivated item must carry review_auto_fix")
            .cycle_id,
        cyc1_rem.cycle_id
    );
    let (det_after_reactivate, running_m1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    assert_eq!(running_m1.item_id, m1.item_id);
    assert_eq!(running_m1.status, TaskItemStatus::Running);
    assert_eq!(
        det_after_reactivate
            .active_review_cycle
            .as_ref()
            .map(|c| c.status),
        Some(WorkspaceReviewCycleStatus::Remediating),
        "cycle must remain Remediating after successful /items/execute 404 reactivation"
    );

    // Part B (P1-1): Stage 0 maybe_auto_fix_multiturn_guard_failure fallback via /items/execute on 409
    // MUST clear stale cfg.review_auto_fix while setting guard_auto_fix.
    st.executed_items.lock().unwrap().clear();
    *st.input_error_once.lock().unwrap() = Some((
        StatusCode::CONFLICT,
        json!({
            "code": "ERR_CONFLICT",
            "message": format!("conflict: workspace {} has no active MultiTurn ACP item", ws.workspace_id)
        }),
    ));
    let fail_guard = GuardRunEvidence {
        rule_id: "rust-p1-check".into(),
        rule_name: "Rust P1 Check".into(),
        enforcement: GuardEnforcementMode::Required,
        status: GuardRunStatus::Failed,
        exit_code: Some(1),
        duration_ms: 10,
        output_tail_redacted: "assertion failed".into(),
        matched_files: vec!["crates/a/src/lib.rs".into()],
        source_profile_slug: prof.slug.clone(),
        repo_id: None,
        executed_at: "2026-12-18T00:00:00Z".into(),
        rule_fingerprint: None,
        skip_reason: None,
    };
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 2,
            "review_auto_fix": {
                "cycle_id": cyc1_rem.cycle_id,
                "round": 1,
                "max_rounds": 1,
                "blocking_finding_ids": ["F-R1"],
                "p0_count": 0,
                "p1_count": 1,
                "p2_count": 0
            },
            "guard_runs": [fail_guard.clone()]
        })),
        vec![fail_guard],
    )
    .await;

    let mut guard_exec = None;
    for _ in 0..80 {
        guard_exec = st
            .executed_items
            .lock()
            .unwrap()
            .iter()
            .find(|req| req.item.item_id == m1.item_id && req.item.exec_type != "ACP_REVIEW")
            .cloned();
        if guard_exec.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let guard_exec = guard_exec.expect("guard auto-fix 409 must fall back to /items/execute");
    let gf_cfg = guard_exec.item.acp_driver_config().unwrap();
    assert!(
        gf_cfg.guard_auto_fix.is_some(),
        "guard auto-fix fallback must carry guard_auto_fix"
    );
    assert!(
        gf_cfg.review_auto_fix.is_none(),
        "P1-1: guard auto-fix fallback must clear stale review_auto_fix"
    );

    // Finish guard auto-fix cleanly -> transitions cycle to Reverifying (rev2).
    let pass_guard = GuardRunEvidence {
        rule_id: "rust-p1-check".into(),
        rule_name: "Rust P1 Check".into(),
        enforcement: GuardEnforcementMode::Required,
        status: GuardRunStatus::Passed,
        exit_code: Some(0),
        duration_ms: 12,
        output_tail_redacted: "ok".into(),
        matched_files: vec!["crates/a/src/lib.rs".into()],
        source_profile_slug: prof.slug.clone(),
        repo_id: None,
        executed_at: "2026-12-18T00:01:00Z".into(),
        rule_fingerprint: None,
        skip_reason: None,
    };
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 3,
            "guard_runs": [pass_guard.clone()]
        })),
        vec![pass_guard],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let (det_rev2, rev2) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // Part C (P1-2): Completed item with structured_outcome == None (e.g. pre_checkpoint awaiting
    // delayed STATE_COMMIT) must still be spared during bounded reconnect deferral.
    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;

    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: det_rev2.workspace.current_epoch,
            context_revision: det_rev2.workspace.context_revision + 1,
            instance_token: det_rev2
                .workspace
                .instance_token
                .clone()
                .unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: sha1.clone(),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(rev2.task_id.clone()),
            trigger_item_id: Some(rev2.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: det_rev2.workspace.assigned_node_id.clone(),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: det_rev2.workspace.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: Vec::new(),
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        },
    )
    .await
    .unwrap();
    repo.set_task_item_updated_at_for_test(&rev2.item_id, "2020-01-01T00:00:00Z")
        .await
        .unwrap();
    repo.close().await;

    let scans_before_cyc1_rem =
        taskflow_control_mods::review_orchestrator::review_recovery_cycle_scan_count(
            &cyc1_rem.cycle_id,
        );
    let (handle2, ctrl_url2, _) = start_control(tmp.path(), 1).await;
    client
        .post(format!("{ctrl_url2}/internal/v1/nodes/{node_id}/heartbeat"))
        .json(&NodeHeartbeatRequest {
            report_seq: 11,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: Vec::new(),
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    wait_for_review_recovery_cycle_scan(&cyc1_rem.cycle_id, scans_before_cyc1_rem).await;
    let spared_cyc: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url2}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        spared_cyc
            .review_cycles
            .iter()
            .find(|c| c.cycle_id == cyc1_rem.cycle_id)
            .unwrap()
            .status,
        WorkspaceReviewCycleStatus::Reverifying,
        "P1-2: Completed item without structured_outcome must still defer during bounded reconnect grace"
    );

    taskflow_control_mods::review_orchestrator::backdate_reconnect_defer_for_test(
        &cyc1_rem.cycle_id,
        200,
    );
    let escalated = wait_for_cycle_status(
        &client,
        &ctrl_url2,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(escalated.cycle_id, cyc1_rem.cycle_id);

    let _ = handle2.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_rc79_fixes_reactivate_dedup_heartbeat_race_and_guard_404() {
    Box::pin(v212_e2e_rc79_fixes_reactivate_dedup_heartbeat_race_and_guard_404_inner()).await;
}

async fn v212_e2e_rc79_fixes_reactivate_dedup_heartbeat_race_and_guard_404_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _db_url) = start_control(tmp.path(), 60).await;
    let client = no_proxy_client();
    let node_id = "node-v212-rc79-fixes";
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

    let prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .json(&CreateGovernanceProfileRequest {
            slug: "v212-rc79-fixes-prof".into(),
            name: "RC79 Fixes Profile".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "qa".into(),
            tags: vec![],
            description: "Covers F-01, F-02, F-04, and F-06".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: true,
                    auto_review_mode: AutoReviewMode::Adaptive,
                    auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                    max_review_fix_rounds: 2,
                    max_total_auto_rounds: 3,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "rust-rc79-check".into(),
                    name: "Rust RC79 Check".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "echo check".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 15,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "WS RC79 Fixes".into(),
            owner_group: "qa".into(),
            common_goal: "verify F-01, F-02, F-04, F-06".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: prof.profile_id.clone(),
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let sha1 = "e".repeat(40);
    st.set_git(
        &sha1,
        "fp-rc79-1",
        Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)"),
    );

    let _t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "initial change".into(),
            target_node_id: Some(node_id.into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;

    // Part 1 (F-06): Stage 0 guard auto-fix hits /input 404 -> /items/execute 404 while eval_gate_guard
    // is held, then Pause/Resume + reactivate_fenced_workspace must dispatch m1 with guard_auto_fix.
    st.activated_items.lock().unwrap().clear();
    *st.input_error_once.lock().unwrap() = Some((
        StatusCode::NOT_FOUND,
        json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
    ));
    *st.execute_error_once.lock().unwrap() = Some((
        StatusCode::NOT_FOUND,
        json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
    ));
    let fail_guard = GuardRunEvidence {
        rule_id: "rust-rc79-check".into(),
        rule_name: "Rust RC79 Check".into(),
        enforcement: GuardEnforcementMode::Required,
        status: GuardRunStatus::Failed,
        exit_code: Some(1),
        duration_ms: 10,
        output_tail_redacted: "failed".into(),
        matched_files: vec!["crates/a/src/lib.rs".into()],
        source_profile_slug: prof.slug.clone(),
        repo_id: None,
        executed_at: "2026-12-18T00:00:00Z".into(),
        rule_fingerprint: None,
        skip_reason: None,
    };
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 1,
            "guard_runs": [fail_guard.clone()]
        })),
        vec![fail_guard],
    )
    .await;

    let mut reactivated_guard_item = None;
    for _ in 0..80 {
        reactivated_guard_item = st
            .activated_items
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .find(|it| {
                it.item_id == m1.item_id
                    && it
                        .acp_driver_config()
                        .is_some_and(|c| c.guard_auto_fix.is_some())
            })
            .cloned();
        if reactivated_guard_item.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let reactivated_guard_item = reactivated_guard_item
        .expect("F-06: Stage 0 404 -> /items/execute 404 must reactivate m1 with guard_auto_fix");
    assert_eq!(
        reactivated_guard_item
            .acp_driver_config()
            .unwrap()
            .guard_auto_fix
            .as_ref()
            .unwrap()
            .round,
        1
    );
    let (_, running_guard_m1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    assert_eq!(running_guard_m1.item_id, m1.item_id);

    // Part 2 (F-04): Complete guard autofix cleanly with RESEARCH_QA harvest + turn_data_repo_advanced=true
    // (simulating heartbeat race where pre_commit == target_commit and empty turn_changed_files).
    // Stage 1 must trigger auto-review instead of skipping RESEARCH_QA.
    let pass_guard = GuardRunEvidence {
        rule_id: "rust-rc79-check".into(),
        rule_name: "Rust RC79 Check".into(),
        enforcement: GuardEnforcementMode::Required,
        status: GuardRunStatus::Passed,
        exit_code: Some(0),
        duration_ms: 10,
        output_tail_redacted: "ok".into(),
        matched_files: vec!["crates/a/src/lib.rs".into()],
        source_profile_slug: prof.slug.clone(),
        repo_id: None,
        executed_at: "2026-12-18T00:01:00Z".into(),
        rule_fingerprint: None,
        skip_reason: None,
    };
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 2,
            "turn_data_repo_advanced": true,
            "guard_runs": [pass_guard.clone()],
            "turn_harvest": {
                "scope": m1.item_id,
                "goal_alignment": "PASS",
                "change_kind": "RESEARCH_QA",
                "summary": "completed data repo commit during QA turn",
                "deliverables": {
                    "workspace_docs": [],
                    "data_repo_commit": null,
                    "release_tag": null
                },
                "verification": ["ok"],
                "open_items": [],
                "review_verdict": "LGTM",
                "severity_counts": { "p0": 0, "p1": 0, "p2": 0 }
            }
        })),
        vec![pass_guard],
    )
    .await;
    let (_, rev1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // Part 3 (F-02): Auto-remediation gets 200 OK { accepted: true, deduplicated: true } -> must NOT
    // hang in Remediating; must roll back rounds to 0 and escalate AwaitingHuman.
    st.send_turn_idempotency_keys.lock().unwrap().clear();
    *st.input_deduplicated_once.lock().unwrap() = true;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev1.item_id,
        &rev1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 defect\",\"findings\":[{\"id\":\"F-D1\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":10,\"title\":\"Fix dedup\",\"evidence\":\"ev\",\"fix_hint\":\"fix\",\"needs_human_decision\":false}]}"
        })),
        vec![],
    )
    .await;
    let cyc_dedup = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(cyc_dedup.remediate_round, 0);
    assert_eq!(cyc_dedup.total_auto_rounds_used, 0);
    assert!(
        cyc_dedup
            .escalation_reason
            .as_deref()
            .is_some_and(|r| r.contains("静默去重")),
        "expected deduplicated escalation reason, got {:?}",
        cyc_dedup.escalation_reason
    );

    // Part 4 (F-02 new key + F-01 live AwaitingInput reactivation):
    // Manual retry generates a fresh attempt-scoped idempotency_key (!= key #1),
    // falls through 404 -> /items/execute 404 -> /activate which transitions m1 to AwaitingInput
    // before returning; cycle MUST remain Remediating with round=1.
    *st.input_error_once.lock().unwrap() = Some((
        StatusCode::NOT_FOUND,
        json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
    ));
    *st.execute_error_once.lock().unwrap() = Some((
        StatusCode::NOT_FOUND,
        json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
    ));
    *st.activate_status_transition_once.lock().unwrap() =
        Some((TaskItemStatus::AwaitingInput, WorkspaceStatus::Active));

    let retry_resp: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/remediate",
            ws.workspace_id, cyc_dedup.cycle_id
        ))
        .json(&RemediateReviewCycleRequest {
            scope: Some(AutoRemediateMode::BlockingOnly),
            user_note: Some("manual retry into live AwaitingInput".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retry_resp.action, "REMEDIATING");
    assert_eq!(
        retry_resp.cycle.status,
        WorkspaceReviewCycleStatus::Remediating
    );
    assert_eq!(retry_resp.cycle.remediate_round, 1);
    assert_eq!(retry_resp.cycle.total_auto_rounds_used, 1);

    let keys = st.send_turn_idempotency_keys.lock().unwrap().clone();
    assert_eq!(
        keys.len(),
        2,
        "expected initial attempt + retry SendTurn keys"
    );
    assert_ne!(
        keys[0], keys[1],
        "F-02: retry after rollback MUST use a distinct attempt-scoped idempotency_key"
    );

    let det_live = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    let m1_live = det_live
        .items
        .iter()
        .find(|it| it.item_id == m1.item_id)
        .unwrap();
    assert_eq!(
        m1_live.status,
        TaskItemStatus::AwaitingInput,
        "F-01: reactivated remediation item already in AwaitingInput must stay tracked"
    );

    // Finish the AwaitingInput remediation turn -> Reverifying -> Passed.
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 3 })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let (_, rev2) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev2.item_id,
        &rev2.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"all good\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    let passed = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    assert!(passed.barrier_released);

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_rc79_review_fixes_blocked_heal_guard_dedup_and_f03_fail_closed() {
    Box::pin(async {
        let tmp = TempDir::new().unwrap();
        let (handle, ctrl_url, _db_url) = start_control(tmp.path(), 60).await;
        let client = no_proxy_client();
        let node_id = "node-v212-rc79-r2";
        let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

        let prof: GovernanceProfile = client
            .post(format!("{ctrl_url}/api/v1/governance/profiles"))
            .json(&CreateGovernanceProfileRequest {
                slug: "prof-v212-rc79-r2".into(),
                name: "Profile v2.12 RC79 R2".into(),
                category: GovernanceProfileCategory::Custom,
                owner_group: "qa".into(),
                tags: vec![],
                description: "verify P1-2, P2-4, F-03".into(),
                enabled: true,
                spec: GovernanceProfileSpec {
                    charter_rules: vec![],
                    preflight_checklist: vec![],
                    review_policy: GovernanceReviewPolicy {
                        blocking_severities: vec!["P0".into(), "P1".into()],
                        p2_as_info: true,
                        allow_lgtm: true,
                        max_fix_rounds: 2,
                        recheck_scope_freeze: true,
                        auto_review_mode: AutoReviewMode::Adaptive,
                        auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                        max_review_fix_rounds: 2,
                        max_total_auto_rounds: 3,
                        ..Default::default()
                    },
                    guard_rules: vec![GovernanceGuardRule {
                        rule_id: "rust-rc79-r2".into(),
                        name: "Rust RC79 R2".into(),
                        file_globs: vec![],
                        cwd_scope: GuardCwdScope::Workspace,
                        repo_selector: None,
                        repo_marker_files: vec![],
                        command: "echo check".into(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 15,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: vec![],
                    }],
                    playbook_markdown: String::new(),
                    p0_invariants: vec![],
                },
                auto_attach_rules: None,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();

        let ws: Workspace = client
            .post(format!("{ctrl_url}/api/v1/workspaces"))
            .json(&CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: None,
                name: "WS RC79 R2".into(),
                owner_group: "qa".into(),
                common_goal: "verify P1-2, P2-4, F-03".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P1,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec!["Process".into()],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![WorkspaceGovernanceBindingInput {
                    profile_id: prof.profile_id.clone(),
                    version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 0,
                }],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();

        let sha1 = "f".repeat(40);
        st.set_git(
            &sha1,
            "fp-rc79-r2-1",
            Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)"),
        );

        let _t1: SubmitWorkspaceTurnResponse = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/turns",
                ws.workspace_id
            ))
            .json(&SubmitWorkspaceTurnRequest {
                prompt: "initial change".into(),
                target_node_id: Some(node_id.into()),
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;

        // Part 1 (P2-4): Stage 0 guard auto-fix receives 200 OK { deduplicated: true } ->
        // MUST revert m1 cleanly back to SessionIdle with cleared guard_auto_fix (not hang Running).
        *st.input_deduplicated_once.lock().unwrap() = true;
        let fail_guard = GuardRunEvidence {
            rule_id: "rust-rc79-r2".into(),
            rule_name: "Rust RC79 R2".into(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::Failed,
            exit_code: Some(1),
            duration_ms: 10,
            output_tail_redacted: "failed".into(),
            matched_files: vec!["crates/a/src/lib.rs".into()],
            source_profile_slug: prof.slug.clone(),
            repo_id: None,
            executed_at: "2026-12-18T00:00:00Z".into(),
            rule_fingerprint: None,
            skip_reason: None,
        };
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha1,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 1,
                "guard_runs": [fail_guard.clone()]
            })),
            vec![fail_guard],
        )
        .await;

        let mut reverted_after_dedup = false;
        for _ in 0..80 {
            let keys_seen = st.send_turn_idempotency_keys.lock().unwrap().len();
            if keys_seen >= 1 {
                let det = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
                if let Some(it) = det.items.iter().find(|i| i.item_id == m1.item_id)
                    && it.status == TaskItemStatus::SessionIdle
                    && it
                        .acp_driver_config()
                        .is_some_and(|c| c.guard_auto_fix.is_none())
                    && det.workspace.status == WorkspaceStatus::Idle
                {
                    reverted_after_dedup = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            reverted_after_dedup,
            "P2-4: Stage 0 guard auto-fix receiving deduplicated=true must revert back to SessionIdle instead of hanging Running"
        );

        // Part 2 (F-03 + P2-2): RESEARCH_QA turn with explicit turn_data_repo_advanced=false and empty
        // turn_changed_files, but turn_changed_files_error=true -> MUST fail closed and trigger review.
        let pass_guard = GuardRunEvidence {
            rule_id: "rust-rc79-r2".into(),
            rule_name: "Rust RC79 R2".into(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::Passed,
            exit_code: Some(0),
            duration_ms: 10,
            output_tail_redacted: "ok".into(),
            matched_files: vec![],
            source_profile_slug: prof.slug.clone(),
            repo_id: None,
            executed_at: "2026-12-18T00:01:00Z".into(),
            rule_fingerprint: None,
            skip_reason: None,
        };
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha1,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 2,
                "turn_data_repo_advanced": false,
                "turn_changed_files_error": true,
                "guard_runs": [pass_guard.clone()],
                "turn_harvest": {
                    "scope": m1.item_id,
                    "goal_alignment": "PASS",
                    "change_kind": "RESEARCH_QA",
                    "summary": "QA with omitted paths",
                    "deliverables": {
                        "workspace_docs": [],
                        "data_repo_commit": null,
                        "release_tag": null
                    },
                    "verification": ["ok"],
                    "open_items": [],
                    "review_verdict": "LGTM",
                    "severity_counts": { "p0": 0, "p1": 0, "p2": 0 }
                }
            })),
            vec![pass_guard],
        )
        .await;
        let (_, rev1) =
            wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

        // Part 3 (P1-2): Auto-remediation falls back to /activate -> Agent reports AwaitingInput, then
        // /activate returns 500 -> reactivate_fenced_workspace temporarily sets BLOCKED, and
        // revert_console_remediate MUST heal workspace back out of BLOCKED while keeping cycle Remediating.
        *st.input_error_once.lock().unwrap() = Some((
            StatusCode::NOT_FOUND,
            json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
        ));
        *st.execute_error_once.lock().unwrap() = Some((
            StatusCode::NOT_FOUND,
            json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
        ));
        *st.activate_status_transition_once.lock().unwrap() =
            Some((TaskItemStatus::SessionIdle, WorkspaceStatus::Idle));
        *st.activate_error_after_report_once.lock().unwrap() =
            Some(StatusCode::INTERNAL_SERVER_ERROR);

        let err_sent_before_p3 = st.activate_error_sent_count.load(Ordering::SeqCst);
        let target_rev_p3 = commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &rev1.item_id,
            &rev1.task_id,
            CommitReason::TaskOutcome,
            TaskItemStatus::Completed,
            &sha1,
            Some(json!({
                "driver": "ACP_AGENT",
                "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 defect\",\"findings\":[{\"id\":\"F-R2\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":10,\"title\":\"Fix live heal\",\"evidence\":\"ev\",\"fix_hint\":\"fix\",\"needs_human_decision\":false}]}"
            })),
            vec![],
        )
        .await;

        let mut healed_live_remediating = false;
        for _ in 0..240 {
            let err_sent_after =
                st.activate_error_sent_count.load(Ordering::SeqCst) > err_sent_before_p3;
            let eval_done_after =
                taskflow_control_mods::state_ledger::state_commit_eval_max_context_rev_for_workspace(
                    &ws.workspace_id,
                ) >= target_rev_p3;
            if err_sent_after && eval_done_after {
                let det = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
                let cycs_resp: ListWorkspaceReviewCyclesResponse = client
                    .get(format!(
                        "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                        ws.workspace_id
                    ))
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(c) = cycs_resp.review_cycles.first()
                    && c.status == WorkspaceReviewCycleStatus::Remediating
                    && det.workspace.status == WorkspaceStatus::Idle
                    && det.workspace.last_error.is_none()
                    && det
                        .items
                        .iter()
                        .find(|i| i.item_id == m1.item_id)
                        .is_some_and(|i| i.status == TaskItemStatus::SessionIdle)
                {
                    healed_live_remediating = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            healed_live_remediating,
            "P1-2: workspace BLOCKED from failed /activate after SessionIdle transition must heal back to Idle with cleared last_error"
        );

        // Complete the remediation turn -> Reverifying -> Passed.
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha1,
            Some(json!({ "driver": "ACP_AGENT", "turn_count": 3 })),
            vec![],
        )
        .await;
        wait_for_cycle_status(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            WorkspaceReviewCycleStatus::Reverifying,
        )
        .await;
        let (_, rev2) =
            wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &rev2.item_id,
            &rev2.task_id,
            CommitReason::TaskOutcome,
            TaskItemStatus::Completed,
            &sha1,
            Some(json!({
                "driver": "ACP_AGENT",
                "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"clean\",\"findings\":[]}"
            })),
            vec![],
        )
        .await;
        let passed = wait_for_cycle_status(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            WorkspaceReviewCycleStatus::Passed,
        )
        .await;
        assert!(passed.barrier_released);

        tunnel_guard.shutdown().await;
        let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_rc80_live_running_reactivate_500_heals_active_and_keeps_remediating() {
    Box::pin(async {
        let tmp = TempDir::new().unwrap();
        let (handle, ctrl_url, _db_url) = start_control(tmp.path(), 60).await;
        let client = no_proxy_client();
        let node_id = "node-v212-rc80-live";
        let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

        let prof: GovernanceProfile = client
            .post(format!("{ctrl_url}/api/v1/governance/profiles"))
            .json(&CreateGovernanceProfileRequest {
                slug: "prof-v212-rc80-live".into(),
                name: "Profile v2.12 RC80 Live".into(),
                category: GovernanceProfileCategory::Custom,
                owner_group: "qa".into(),
                tags: vec![],
                description: "verify F-01 + F-02 live RUNNING reactivate 500 heal".into(),
                enabled: true,
                spec: GovernanceProfileSpec {
                    charter_rules: vec![],
                    preflight_checklist: vec![],
                    review_policy: GovernanceReviewPolicy {
                        blocking_severities: vec!["P0".into(), "P1".into()],
                        p2_as_info: true,
                        allow_lgtm: true,
                        max_fix_rounds: 2,
                        recheck_scope_freeze: true,
                        auto_review_mode: AutoReviewMode::Adaptive,
                        auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                        max_review_fix_rounds: 2,
                        max_total_auto_rounds: 3,
                        ..Default::default()
                    },
                    guard_rules: vec![GovernanceGuardRule {
                        rule_id: "rust-rc80-live".into(),
                        name: "Rust RC80 Live".into(),
                        file_globs: vec![],
                        cwd_scope: GuardCwdScope::Workspace,
                        repo_selector: None,
                        repo_marker_files: vec![],
                        command: "echo check".into(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 15,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: vec![],
                    }],
                    playbook_markdown: String::new(),
                    p0_invariants: vec![],
                },
                auto_attach_rules: None,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();

        let ws: Workspace = client
            .post(format!("{ctrl_url}/api/v1/workspaces"))
            .json(&CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: None,
                name: "WS RC80 Live".into(),
                owner_group: "qa".into(),
                common_goal: "verify F-01 + F-02".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P1,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec!["Process".into()],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![WorkspaceGovernanceBindingInput {
                    profile_id: prof.profile_id.clone(),
                    version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 0,
                }],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();

        let sha1 = "a".repeat(40);
        st.set_git(
            &sha1,
            "fp-rc80-live-1",
            Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)"),
        );

        let _t1: SubmitWorkspaceTurnResponse = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/turns",
                ws.workspace_id
            ))
            .json(&SubmitWorkspaceTurnRequest {
                prompt: "initial change".into(),
                target_node_id: Some(node_id.into()),
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;

        // Scenario A (F-01 Stage 0 guard auto-fix):
        // /input 404 -> /items/execute 404 -> Pause+Resume -> /activate reports (Running, Active) then HTTP 500.
        // Control must preserve Running + guard_auto_fix and heal BLOCKED back to Active.
        let act_before_stage0 = st.activated_items.lock().unwrap().len();
        *st.input_error_once.lock().unwrap() = Some((
            StatusCode::NOT_FOUND,
            json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
        ));
        *st.execute_error_once.lock().unwrap() = Some((
            StatusCode::NOT_FOUND,
            json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
        ));
        *st.activate_status_transition_once.lock().unwrap() =
            Some((TaskItemStatus::Running, WorkspaceStatus::Active));
        *st.activate_error_after_report_once.lock().unwrap() =
            Some(StatusCode::INTERNAL_SERVER_ERROR);

        let fail_guard = GuardRunEvidence {
            rule_id: "rust-rc80-live".into(),
            rule_name: "Rust RC80 Live".into(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::Failed,
            exit_code: Some(1),
            duration_ms: 10,
            output_tail_redacted: "failed".into(),
            matched_files: vec!["crates/a/src/lib.rs".into()],
            source_profile_slug: prof.slug.clone(),
            repo_id: None,
            executed_at: "2026-12-18T00:00:00Z".into(),
            rule_fingerprint: None,
            skip_reason: None,
        };
        let err_sent_before_stage0 = st.activate_error_sent_count.load(Ordering::SeqCst);
        let target_rev_stage0 = commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha1,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 1,
                "guard_runs": [fail_guard.clone()]
            })),
            vec![fail_guard],
        )
        .await;

        let mut stage0_healed_running = false;
        for _ in 0..240 {
            let act_seen = st.activated_items.lock().unwrap().len() > act_before_stage0;
            let err_consumed = st.activate_error_after_report_once.lock().unwrap().is_none();
            let err_sent_after =
                st.activate_error_sent_count.load(Ordering::SeqCst) > err_sent_before_stage0;
            let eval_done_after =
                taskflow_control_mods::state_ledger::state_commit_eval_max_context_rev_for_workspace(
                    &ws.workspace_id,
                ) >= target_rev_stage0;
            if act_seen && err_consumed && err_sent_after && eval_done_after {
                let det = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
                if det.workspace.status == WorkspaceStatus::Active
                    && det.workspace.last_error.is_none()
                    && det.items.iter().find(|i| i.item_id == m1.item_id).is_some_and(|i| {
                        i.status == TaskItemStatus::Running
                            && i.acp_driver_config()
                                .is_some_and(|c| c.guard_auto_fix.is_some())
                    })
                {
                    stage0_healed_running = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            stage0_healed_running,
            "F-01: Stage 0 guard auto-fix /activate 500 after Running/Active report must keep Running & heal workspace Active"
        );

        // Complete the guard auto-fix turn with passing guard & changed file -> triggers ACP_REVIEW.
        let sha2 = "b".repeat(40);
        st.set_git(
            &sha2,
            "fp-rc80-live-2",
            Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)"),
        );
        let pass_guard = GuardRunEvidence {
            rule_id: "rust-rc80-live".into(),
            rule_name: "Rust RC80 Live".into(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::Passed,
            exit_code: Some(0),
            duration_ms: 10,
            output_tail_redacted: "ok".into(),
            matched_files: vec![],
            source_profile_slug: prof.slug.clone(),
            repo_id: None,
            executed_at: "2026-12-18T00:01:00Z".into(),
            rule_fingerprint: None,
            skip_reason: None,
        };
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 2,
                "turn_data_repo_advanced": true,
                "turn_changed_files_error": true,
                "guard_runs": [pass_guard.clone()],
            })),
            vec![pass_guard],
        )
        .await;
        let (_, rev1) =
            wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

        // Scenario B (F-01 + F-02 Console auto-remediation under held _dispatch_guard):
        // /input 404 -> /items/execute 404 -> Pause+Resume -> /activate reports (Running, Active) then HTTP 500.
        // Must heal BLOCKED -> Active without dropping _dispatch_guard and keep cycle Remediating + Running.
        let act_before_remediate = st.activated_items.lock().unwrap().len();
        *st.input_error_once.lock().unwrap() = Some((
            StatusCode::NOT_FOUND,
            json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
        ));
        *st.execute_error_once.lock().unwrap() = Some((
            StatusCode::NOT_FOUND,
            json!({ "code": "ERR_NOT_FOUND", "message": "workspace not hosted" }),
        ));
        *st.activate_status_transition_once.lock().unwrap() =
            Some((TaskItemStatus::Running, WorkspaceStatus::Active));
        *st.activate_error_after_report_once.lock().unwrap() =
            Some(StatusCode::INTERNAL_SERVER_ERROR);

        let err_sent_before_rem = st.activate_error_sent_count.load(Ordering::SeqCst);
        let target_rev_rem = commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &rev1.item_id,
            &rev1.task_id,
            CommitReason::TaskOutcome,
            TaskItemStatus::Completed,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 defect\",\"findings\":[{\"id\":\"F-R80\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":10,\"title\":\"Fix live running heal\",\"evidence\":\"ev\",\"fix_hint\":\"fix\",\"needs_human_decision\":false}]}"
            })),
            vec![],
        )
        .await;

        let mut remediate_healed_running = false;
        for _ in 0..240 {
            let act_seen = st.activated_items.lock().unwrap().len() > act_before_remediate;
            let err_consumed = st.activate_error_after_report_once.lock().unwrap().is_none();
            let err_sent_after =
                st.activate_error_sent_count.load(Ordering::SeqCst) > err_sent_before_rem;
            let eval_done_after =
                taskflow_control_mods::state_ledger::state_commit_eval_max_context_rev_for_workspace(
                    &ws.workspace_id,
                ) >= target_rev_rem;
            if act_seen && err_consumed && err_sent_after && eval_done_after {
                let det = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
                let cycs_resp: ListWorkspaceReviewCyclesResponse = client
                    .get(format!(
                        "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                        ws.workspace_id
                    ))
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(c) = cycs_resp.review_cycles.first()
                    && c.status == WorkspaceReviewCycleStatus::Remediating
                    && det.workspace.status == WorkspaceStatus::Active
                    && det.workspace.last_error.is_none()
                    && det.items.iter().find(|i| i.item_id == m1.item_id).is_some_and(|i| {
                        i.status == TaskItemStatus::Running
                            && i.acp_driver_config()
                                .is_some_and(|cfg| cfg.review_auto_fix.is_some())
                    })
                {
                    remediate_healed_running = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            remediate_healed_running,
            "F-01 + F-02: remediation /activate 500 after Running/Active must heal BLOCKED -> Active, keep Running, and stay Remediating"
        );

        // Complete remediation turn -> Reverifying -> LGTM -> Passed & barrier_released.
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha2,
            Some(json!({ "driver": "ACP_AGENT", "turn_count": 3 })),
            vec![],
        )
        .await;
        wait_for_cycle_status(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            WorkspaceReviewCycleStatus::Reverifying,
        )
        .await;
        let (_, rev2) =
            wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &rev2.item_id,
            &rev2.task_id,
            CommitReason::TaskOutcome,
            TaskItemStatus::Completed,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"clean\",\"findings\":[]}"
            })),
            vec![],
        )
        .await;
        let passed = wait_for_cycle_status(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            WorkspaceReviewCycleStatus::Passed,
        )
        .await;
        assert!(passed.barrier_released);

        tunnel_guard.shutdown().await;
        let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_rc80_stale_state_commit_guards_stage1_trigger_and_active_remediation() {
    Box::pin(async {
        let tmp = TempDir::new().unwrap();
        let (handle, ctrl_url, _db_url) = start_control(tmp.path(), 60).await;
        let client = no_proxy_client();
        let node_id = "node-v212-rc80-stale";
        let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

        let prof: GovernanceProfile = client
            .post(format!("{ctrl_url}/api/v1/governance/profiles"))
            .json(&CreateGovernanceProfileRequest {
                slug: "prof-v212-rc80-stale".into(),
                name: "Profile v2.12 RC80 Stale".into(),
                category: GovernanceProfileCategory::Custom,
                owner_group: "qa".into(),
                tags: vec![],
                description: "verify F-01 + F-02 stale STATE_COMMIT guards".into(),
                enabled: true,
                spec: GovernanceProfileSpec {
                    charter_rules: vec![],
                    preflight_checklist: vec![],
                    review_policy: GovernanceReviewPolicy {
                        blocking_severities: vec!["P0".into(), "P1".into()],
                        p2_as_info: true,
                        allow_lgtm: true,
                        max_fix_rounds: 2,
                        recheck_scope_freeze: true,
                        auto_review_mode: AutoReviewMode::Adaptive,
                        auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                        max_review_fix_rounds: 2,
                        max_total_auto_rounds: 3,
                        ..Default::default()
                    },
                    guard_rules: vec![],
                    playbook_markdown: String::new(),
                    p0_invariants: vec![],
                },
                auto_attach_rules: None,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();

        let ws = create_ws_with_override(
            &client,
            &ctrl_url,
            "WS RC80 Stale",
            AutoReviewMode::Adaptive,
            vec![WorkspaceGovernanceBindingInput {
                profile_id: prof.profile_id.clone(),
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
        )
        .await;

        let sha1 = "a".repeat(40);
        st.set_git(
            &sha1,
            "fp-rc80-stale-1",
            Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)"),
        );

        let _t1: SubmitWorkspaceTurnResponse = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/turns",
                ws.workspace_id
            ))
            .json(&SubmitWorkspaceTurnRequest {
                prompt: "turn 1".into(),
                target_node_id: Some(node_id.into()),
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let (d_m1, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;

        // Part A.1 (F-01): Delayed pre-reported IdleSuspend while m1 is still Running returns 200
        // (keeps DB m1.status == Running) and MUST NOT trigger a Stage-1 review cycle.
        commit_item_state_with_flags(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha1,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 1,
                "turn_data_repo_advanced": true,
                "turn_changed_files_error": true
            })),
            vec![],
            Some(d_m1.workspace.runtime_seq),
            true,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let det_after_a1 = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
        assert_eq!(
            det_after_a1
                .items
                .iter()
                .find(|i| i.item_id == m1.item_id)
                .unwrap()
                .status,
            TaskItemStatus::Running
        );
        let cycs_a1: ListWorkspaceReviewCyclesResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            cycs_a1.review_cycles.is_empty(),
            "F-01: pre-reported SessionIdle over Running item must not create review cycle"
        );

        // Converge m1 to SessionIdle via zero-edit RESEARCH_QA so ws becomes Idle cleanly without a review cycle.
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha1,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 1,
                "turn_data_repo_advanced": false,
                "turn_harvest": {
                    "scope": m1.item_id,
                    "goal_alignment": "PASS",
                    "change_kind": "RESEARCH_QA",
                    "summary": "qa read-only"
                }
            })),
            vec![],
        )
        .await;
        let mut det_idle = None;
        for _ in 0..80 {
            let d = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
            if d.workspace.status == WorkspaceStatus::Idle
                && d.items
                    .iter()
                    .find(|i| i.item_id == m1.item_id)
                    .is_some_and(|i| i.status == TaskItemStatus::SessionIdle)
            {
                det_idle = Some(d);
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        let det_idle = det_idle.expect("workspace must converge to Idle before A.2");

        // Part A.2 (F-01): Create a WorkTask item depending on m1 (Pending), Skip it cleanly while ws is Idle,
        // then send TaskOutcome/Completed STATE_COMMIT (rejected as allow_status_update==false, returns 200 OK).
        // Stage 1 must see DB status == Skipped != Completed and NOT trigger a review cycle.
        let w1: TaskItem = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
                ws.workspace_id, m1.task_id
            ))
            .json(&CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                depends_on: vec![m1.item_id.clone()],
                name: "skipped work item".into(),
                exec_type: "SHELL".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(w1.status, TaskItemStatus::Pending);

        let w1_skipped: TaskItem = client
            .post(format!("{ctrl_url}/api/v1/items/{}/actions", w1.item_id))
            .json(&TaskItemActionRequest {
                action: TaskItemAction::Skip,
                reason: Some("F-01 regression test".into()),
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(w1_skipped.status, TaskItemStatus::Skipped);

        commit_item_state_with_flags(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &w1.item_id,
            &w1.task_id,
            CommitReason::TaskOutcome,
            TaskItemStatus::Completed,
            &sha1,
            Some(json!({ "driver": "PTY", "turn_data_repo_advanced": true })),
            vec![],
            Some(det_idle.workspace.runtime_seq + 1),
            false,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let det_after_a2 = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
        assert_eq!(
            det_after_a2
                .items
                .iter()
                .find(|i| i.item_id == w1.item_id)
                .unwrap()
                .status,
            TaskItemStatus::Skipped
        );
        let cycs_a2: ListWorkspaceReviewCyclesResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            cycs_a2.review_cycles.is_empty(),
            "F-01: Skipped item receiving late Completed STATE_COMMIT must not create review cycle"
        );

        // Part B (F-02): Submit Turn 2 with code edits to start Review -> Remediation Round 1.
        let _t2: SubmitWorkspaceTurnResponse = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/turns",
                ws.workspace_id
            ))
            .json(&SubmitWorkspaceTurnRequest {
                prompt: "turn 2 with real edits".into(),
                target_node_id: Some(node_id.into()),
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let _ = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
        let sha2 = "b".repeat(40);
        st.set_git(
            &sha2,
            "fp-rc80-stale-2",
            Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)"),
        );
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 2,
                "turn_data_repo_advanced": true,
                "turn_changed_files_error": true
            })),
            vec![],
        )
        .await;
        let (_, rev1) =
            wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &rev1.item_id,
            &rev1.task_id,
            CommitReason::TaskOutcome,
            TaskItemStatus::Completed,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 defect\",\"findings\":[{\"id\":\"F-R80S\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":10,\"title\":\"Fix bug\",\"evidence\":\"ev\",\"fix_hint\":\"fix\",\"needs_human_decision\":false}]}"
            })),
            vec![],
        )
        .await;
        let cyc_r1 = wait_for_cycle_status(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            WorkspaceReviewCycleStatus::Remediating,
        )
        .await;
        assert_eq!(cyc_r1.remediate_round, 1);
        let (d_r1, m1_r1) =
            wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("PROCESS")).await;
        assert_eq!(m1_r1.item_id, m1.item_id);

        // B.1: Delayed IdleSuspend commits from an older turn arriving while rem_item is Running
        // must hit DB rem_item.status == Running guard and return BarrierHolding without escalating
        // cancelled outcomes to AwaitingHuman or prematurely launching Reverifying.
        commit_item_state_with_flags(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha2,
            Some(json!({ "driver": "ACP_AGENT", "stop_reason": "cancelled" })),
            vec![],
            Some(d_r1.workspace.runtime_seq),
            true,
        )
        .await;
        commit_item_state_with_flags(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha2,
            Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
            vec![],
            Some(d_r1.workspace.runtime_seq),
            true,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let det_b1 = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
        assert_eq!(
            det_b1
                .items
                .iter()
                .find(|i| i.item_id == m1.item_id)
                .unwrap()
                .status,
            TaskItemStatus::Running
        );
        let cycs_b1: ListWorkspaceReviewCyclesResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let cur_b1 = cycs_b1
            .review_cycles
            .iter()
            .find(|c| c.cycle_id == cyc_r1.cycle_id)
            .unwrap();
        assert_eq!(cur_b1.status, WorkspaceReviewCycleStatus::Remediating);
        assert_eq!(cur_b1.remediate_round, 1);

        // B.2: Complete Round 1 legitimately -> Reverifying -> NEEDS_FIX -> Round 2 (Remediating, round=2).
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 3,
                "review_auto_fix": {
                    "cycle_id": cyc_r1.cycle_id,
                    "round": 1,
                    "max_rounds": 2,
                    "blocking_finding_ids": ["F-R80S"],
                    "p0_count": 0,
                    "p1_count": 1,
                    "p2_count": 0
                }
            })),
            vec![],
        )
        .await;
        wait_for_cycle_status(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            WorkspaceReviewCycleStatus::Reverifying,
        )
        .await;
        let (_, rev2) =
            wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &rev2.item_id,
            &rev2.task_id,
            CommitReason::TaskOutcome,
            TaskItemStatus::Completed,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"round 2 defect\",\"findings\":[{\"id\":\"F-R80S2\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/a/src/lib.rs\",\"line_start\":20,\"title\":\"Fix round 2\",\"evidence\":\"ev\",\"fix_hint\":\"fix\",\"needs_human_decision\":false}]}"
            })),
            vec![],
        )
        .await;
        for _ in 0..80 {
            let cycs: ListWorkspaceReviewCyclesResponse = client
                .get(format!(
                    "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                    ws.workspace_id
                ))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            if cycs.review_cycles.iter().any(|c| {
                c.cycle_id == cyc_r1.cycle_id
                    && c.status == WorkspaceReviewCycleStatus::Remediating
                    && c.remediate_round == 2
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("PROCESS")).await;

        // B.3: Stale review_auto_fix (round=1 when cycle.remediate_round==2) must be rejected as BarrierHolding.
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "turn_count": 4,
                "review_auto_fix": {
                    "cycle_id": cyc_r1.cycle_id,
                    "round": 1,
                    "max_rounds": 2,
                    "blocking_finding_ids": ["F-R80S"],
                    "p0_count": 0,
                    "p1_count": 1,
                    "p2_count": 0
                }
            })),
            vec![],
        )
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let cycs_b3: ListWorkspaceReviewCyclesResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let cur_b3 = cycs_b3
            .review_cycles
            .iter()
            .find(|c| c.cycle_id == cyc_r1.cycle_id)
            .unwrap();
        assert_eq!(cur_b3.status, WorkspaceReviewCycleStatus::Remediating);
        assert_eq!(cur_b3.remediate_round, 2);

        // B.4: Stage-0 guard autofix finish (without review_auto_fix field) must still advance Remediating -> Reverifying -> Passed.
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &m1.item_id,
            &m1.task_id,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            &sha2,
            Some(json!({ "driver": "ACP_AGENT", "turn_count": 5 })),
            vec![],
        )
        .await;
        wait_for_cycle_status(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            WorkspaceReviewCycleStatus::Reverifying,
        )
        .await;
        let (_, rev3) =
            wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
        commit_item_state(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            &rev3.item_id,
            &rev3.task_id,
            CommitReason::TaskOutcome,
            TaskItemStatus::Completed,
            &sha2,
            Some(json!({
                "driver": "ACP_AGENT",
                "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"clean\",\"findings\":[]}"
            })),
            vec![],
        )
        .await;
        let passed = wait_for_cycle_status(
            &client,
            &ctrl_url,
            &ws.workspace_id,
            WorkspaceReviewCycleStatus::Passed,
        )
        .await;
        assert!(passed.barrier_released);

        tunnel_guard.shutdown().await;
        let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_scheme_a_cargo_bump_split_skip_scope_freeze_and_last_summary() {
    Box::pin(async {
        tokio::time::timeout(
            Duration::from_secs(45),
            v212_e2e_scheme_a_cargo_bump_split_skip_scope_freeze_and_last_summary_inner(),
        )
        .await
        .expect("scheme A E2E timed out")
    })
    .await;
}

async fn v212_e2e_scheme_a_cargo_bump_split_skip_scope_freeze_and_last_summary_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 5).await;
    let client = no_proxy_client();
    let node_id = "node-v212-scheme-a";
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

    let prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .json(&CreateGovernanceProfileRequest {
            slug: "v212-scheme-a-prof".into(),
            name: "v2.12 Scheme A".into(),
            category: GovernanceProfileCategory::Core,
            owner_group: "qa".into(),
            tags: vec![],
            enabled: true,
            description: "Scheme A E2E profile".into(),
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: true,
                    auto_review_mode: AutoReviewMode::Adaptive,
                    auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                    max_review_fix_rounds: 2,
                    max_total_auto_rounds: 3,
                    ..Default::default()
                },
                guard_rules: vec![],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "WS Scheme A".into(),
            owner_group: "qa".into(),
            common_goal: "verify Scheme A anti-retrigger and summary persistence".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: prof.profile_id.clone(),
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Turn 1: Initial code commit -> Cycle 1 Passed (sets last_reviewed_commits["workspace"] = sha1 + last_summary).
    let sha1 = "1".repeat(40);
    st.set_git(
        &sha1,
        "fp-sa-1",
        Some(" crates/a/src/lib.rs | 160 ++++++\n 1 file changed, 160 insertions(+)\n"),
    );
    let _t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement initial feature".into(),
            target_node_id: Some(node_id.into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 1,
            "turn_data_repo_advanced": true,
            "turn_changed_files_error": true,
        })),
        vec![],
    )
    .await;
    let cyc1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    let rev_after_rev1 = commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev1.item_id,
        &rev1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"初始基线通过\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    let passed1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    assert_eq!(passed1.cycle_id, cyc1.cycle_id);
    assert_eq!(passed1.last_summary.as_deref(), Some("初始基线通过"));
    wait_for_state_commit_eval_rev(&ws.workspace_id, rev_after_rev1).await;

    // Turn 2: Pure Cargo internal version bump (no unreviewed code backlog) -> skips review AND auto-advances baseline to sha2!
    let sha2 = "2".repeat(40);
    st.set_git_with_cargo_bump(
        &sha2,
        "fp-sa-2-bump",
        Some(" Cargo.toml | 2 +-\n Cargo.lock | 14 +++++++-------\n README.md | 2 +-\n 3 files changed, 9 insertions(+), 9 deletions(-)\n"),
        Some(true),
    );
    let rev_after_bump = commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 2,
            "turn_data_repo_advanced": true,
            "turn_changed_files": ["Cargo.toml", "Cargo.lock", "README.md"],
            "turn_harvest": { "change_kind": "REFACTOR_OPS", "summary": "release bump" }
        })),
        vec![],
    )
    .await;
    wait_for_state_commit_eval_rev(&ws.workspace_id, rev_after_bump).await;
    let det_after_bump = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_after_bump
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha2.as_str()),
        "pure Cargo internal version bump must auto-advance last_reviewed_commits"
    );
    let cycs_after_bump: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        cycs_after_bump.review_cycles.len(),
        1,
        "pure Cargo internal version bump must NOT trigger a new review cycle"
    );
    let m1_after_bump = det_after_bump
        .items
        .iter()
        .find(|i| i.item_id == m1.item_id)
        .unwrap();
    assert_eq!(
        m1_after_bump
            .structured_outcome
            .as_ref()
            .and_then(|v| v.get("review_exemption"))
            .and_then(|ex| ex.get("baseline_advanced"))
            .and_then(Value::as_bool),
        Some(true)
    );

    // Turn 3: Non-bump Cargo dependency change (cargo_manifest_version_bump_only: Some(false)) -> triggers TIER2 review.
    let sha3 = "3".repeat(40);
    st.set_git_with_cargo_bump(
        &sha3,
        "fp-sa-3-dep",
        Some(" Cargo.toml | 2 +-\n Cargo.lock | 24 +++++++++++-------------\n 2 files changed, 13 insertions(+), 13 deletions(-)\n"),
        Some(false),
    );
    let revs_before_c2 = st.executed_review_items().len();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha3,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 3,
            "turn_data_repo_advanced": true,
            "turn_changed_files_error": true,
        })),
        vec![],
    )
    .await;
    let cyc2 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    assert_ne!(cyc2.cycle_id, cyc1.cycle_id);
    assert_eq!(cyc2.trigger_tier, ReviewTriggerTier::Tier2);
    let _c2_exec = wait_for_new_review_exec(&st, revs_before_c2).await;

    // Split skip with advance_baseline: false keeps last_reviewed_commits at sha2.
    let skip_no_adv: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/skip",
            ws.workspace_id, cyc2.cycle_id
        ))
        .json(&SkipReviewCycleRequest {
            reason: None,
            advance_baseline: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!skip_no_adv.baseline_advanced);
    let det_no_adv = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_no_adv
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha2.as_str())
    );

    // Turn 3b: With unreviewed code backlog sha3 still open (baseline=sha2), a pure Cargo bump turn
    // hits per-turn short-circuit -> NO new cycle, baseline preserved at sha2, exemption records backlog_preserved=true.
    let sha3b = "b".repeat(40);
    st.set_git_with_cargo_bump(
        &sha3b,
        "fp-sa-3b-cargo-backlog",
        Some(" Cargo.toml | 2 +-\n Cargo.lock | 14 +++++++-------\n 2 files changed, 8 insertions(+), 8 deletions(-)\n"),
        Some(true),
    );
    let rev_3b = commit_item_state_with_flags_and_files(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha3b,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 31,
            "turn_data_repo_advanced": true,
            "turn_harvest": { "change_kind": "REFACTOR_OPS", "summary": "backlog cargo bump" }
        })),
        vec![],
        None,
        false,
        vec!["Cargo.toml".into(), "Cargo.lock".into()],
    )
    .await;
    wait_for_state_commit_eval_rev(&ws.workspace_id, rev_3b).await;
    let det_after_3b = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_after_3b
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha2.as_str()),
        "per-turn Cargo bump exemption under open backlog must preserve baseline at sha2"
    );
    let cycs_after_3b: ListWorkspaceReviewCyclesResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cycs_after_3b.review_cycles.len(), 2);
    let m1_3b = det_after_3b
        .items
        .iter()
        .find(|i| i.item_id == m1.item_id)
        .unwrap();
    let ex_3b = m1_3b
        .structured_outcome
        .as_ref()
        .and_then(|v| v.get("review_exemption"))
        .expect("backlog Cargo bump should record review_exemption");
    assert_eq!(
        ex_3b.get("baseline_advanced").and_then(Value::as_bool),
        Some(false)
    );
    assert_eq!(
        ex_3b.get("backlog_preserved").and_then(Value::as_bool),
        Some(true)
    );

    // Turn 4: New code commit sha4 triggers Cycle 3 -> split skip with advance_baseline: true advances baseline to sha4.
    let sha4 = "4".repeat(40);
    st.set_git(
        &sha4,
        "fp-sa-4",
        Some(" crates/a/src/lib.rs | 150 ++++++\n 1 file changed, 150 insertions(+)\n"),
    );
    let revs_before_c3 = st.executed_review_items().len();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha4,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 4,
            "turn_data_repo_advanced": true,
            "turn_changed_files_error": true,
        })),
        vec![],
    )
    .await;
    let cyc3 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let _c3_exec = wait_for_new_review_exec(&st, revs_before_c3).await;
    let skip_adv: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/skip",
            ws.workspace_id, cyc3.cycle_id
        ))
        .json(&SkipReviewCycleRequest {
            reason: Some("confirmed ok".into()),
            advance_baseline: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(skip_adv.baseline_advanced);
    let det_adv = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_adv
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha4.as_str())
    );

    // Turn 5: Code commit sha5 -> NEEDS_FIX -> remediation -> REVERIFYING checks [SCOPE_FREEZE=true] + last_summary.
    let sha5 = "5".repeat(40);
    st.set_git(
        &sha5,
        "fp-sa-5",
        Some(" crates/b/src/lib.rs | 140 ++++++\n 1 file changed, 140 insertions(+)\n"),
    );
    let revs_before_c4 = st.executed_review_items().len();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha5,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 5,
            "turn_data_repo_advanced": true,
            "turn_changed_files_error": true,
        })),
        vec![],
    )
    .await;
    let cyc4 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let c4_exec = wait_for_new_review_exec(&st, revs_before_c4).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &c4_exec.item.item_id,
        &c4_exec.item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha5,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 边界问题\",\"findings\":[{\"id\":\"F-SA1\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/b/src/lib.rs\",\"line_start\":12,\"title\":\"Handle edge\",\"evidence\":\"ev\",\"fix_hint\":\"fix\",\"needs_human_decision\":false}]}"
        })),
        vec![],
    )
    .await;
    let rem_cyc4 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    assert_eq!(rem_cyc4.last_summary.as_deref(), Some("P1 边界问题"));

    // Remediation advances git to a new fix commit sha6 -> Reverifying prompt uses frozen sha5..sha6 range.
    let sha6 = "6".repeat(40);
    st.set_git(
        &sha6,
        "fp-sa-6",
        Some(" crates/b/src/lib.rs | 12 ++++\n 1 file changed, 4 insertions(+)\n"),
    );
    let revs_before_reverify = st.executed_review_items().len();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha6,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 6,
            "review_auto_fix": {
                "cycle_id": cyc4.cycle_id,
                "round": 1,
                "max_rounds": 2,
                "blocking_finding_ids": ["F-SA1"],
                "p0_count": 0,
                "p1_count": 1,
                "p2_count": 0
            }
        })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let reverify_req = wait_for_new_review_exec(&st, revs_before_reverify).await;
    let reverify_prompt = reverify_req
        .item
        .acp_driver_config()
        .map(|c| c.prompt)
        .unwrap_or_default();
    assert!(
        reverify_prompt.contains("[SCOPE_FREEZE=true]"),
        "Reverifying prompt must enforce recheck_scope_freeze when enabled: {reverify_prompt}"
    );
    assert!(
        reverify_prompt.contains(&format!("{sha5}..{sha6}")),
        "Reverifying frozen prompt must diff sha5..sha6: {reverify_prompt}"
    );
    let rev_after_reverify = commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &reverify_req.item.item_id,
        &reverify_req.item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha6,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"复核全部修复通过\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    let cycs_final: ListWorkspaceReviewCyclesResponse = {
        let mut found = None;
        for _ in 0..240 {
            let r: ListWorkspaceReviewCyclesResponse = client
                .get(format!(
                    "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                    ws.workspace_id
                ))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            if r.review_cycles.iter().any(|c| {
                c.cycle_id == cyc4.cycle_id && c.status == WorkspaceReviewCycleStatus::Passed
            }) {
                found = Some(r);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        found.expect("cyc4 should transition to Passed")
    };
    let final_c4 = cycs_final
        .review_cycles
        .iter()
        .find(|c| c.cycle_id == cyc4.cycle_id)
        .unwrap();
    assert_eq!(final_c4.last_summary.as_deref(), Some("复核全部修复通过"));
    wait_for_state_commit_eval_rev(&ws.workspace_id, rev_after_reverify).await;
    let det_final = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_final
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha6.as_str()),
        "post-REVERIFYING LGTM must advance last_reviewed_commits to sha6"
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_non_pds_checkpoint_head_advance_and_unfrozen_reverify() {
    Box::pin(async {
        tokio::time::timeout(
            Duration::from_secs(45),
            v212_e2e_non_pds_checkpoint_head_advance_and_unfrozen_reverify_inner(),
        )
        .await
        .expect("non-PDS BuiltinGit + unfrozen reverify E2E timed out")
    })
    .await;
}

async fn v212_e2e_non_pds_checkpoint_head_advance_and_unfrozen_reverify_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 5).await;
    let client = no_proxy_client();
    let node_id = "node-v212-nonpds";
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

    let prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .json(&CreateGovernanceProfileRequest {
            slug: "v212-unfrozen-prof".into(),
            name: "v2.12 Unfrozen Non-PDS".into(),
            category: GovernanceProfileCategory::Core,
            owner_group: "qa".into(),
            tags: vec![],
            enabled: true,
            description: "Unfrozen reverify & non-PDS BuiltinGit test profile".into(),
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: false,
                    auto_review_mode: AutoReviewMode::Adaptive,
                    auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                    max_review_fix_rounds: 2,
                    max_total_auto_rounds: 4,
                    ..Default::default()
                },
                guard_rules: vec![],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "WS Non-PDS BuiltinGit".into(),
            owner_group: "qa".into(),
            common_goal: "verify P0-02 non-PDS BuiltinGit and recheck_scope_freeze=false".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: prof.profile_id.clone(),
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Part A (P0-02): Non-PDS BuiltinGit workspace whose HEAD advances during ACP_REVIEW due to
    // .taskflow/ checkpoint commits MUST PASS when non-.taskflow/ dirty_fingerprint stays identical.
    let sha0 = "a".repeat(40);
    st.set_git(
        &sha0,
        "fp-nonpds-merkle-0",
        Some(" crates/x/src/lib.rs | 130 ++++++\n 1 file changed, 130 insertions(+)\n"),
    );
    let _t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement non-pds feature".into(),
            target_node_id: Some(node_id.into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha0,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 1,
            "turn_data_repo_advanced": true,
            "turn_changed_files_error": true,
        })),
        vec![],
    )
    .await;
    let cyc1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;

    // Simulate .taskflow/ checkpoint commit before review finishes, and a purge commit moving
    // workspace HEAD to sha0_purge when CloseSession(purge: true) executes (F-03).
    let sha0_ckpt = "b".repeat(40);
    let sha0_purge = "e".repeat(40);
    st.set_git(
        &sha0_ckpt,
        "fp-nonpds-merkle-0",
        Some(" crates/x/src/lib.rs | 130 ++++++\n 1 file changed, 130 insertions(+)\n"),
    );
    *st.purge_advance_head_once.lock().unwrap() = Some((sha0_purge.clone(), None));
    let rev_c1_done = commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev1.item_id,
        &rev1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha0_ckpt,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"non-PDS passed\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    let passed1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    assert_eq!(passed1.cycle_id, cyc1.cycle_id);
    wait_for_state_commit_eval_rev(&ws.workspace_id, rev_c1_done).await;
    let det_c1 = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_c1
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha0_purge.as_str()),
        "F-03 & P0-02: non-PDS PASSED must refresh post-purge HEAD ({sha0_purge}) instead of stale pre-purge ({sha0_ckpt})"
    );

    // Part B (recheck_scope_freeze=false) + Part C (dirty_fingerprint tamper fails closed):
    let sha1 = "c".repeat(40);
    st.set_git(
        &sha1,
        "fp-nonpds-merkle-1",
        Some(" crates/x/src/lib.rs | 140 ++++++\n 1 file changed, 140 insertions(+)\n"),
    );
    let revs_before_c2 = st.executed_review_items().len();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 2,
            "turn_data_repo_advanced": true,
            "turn_changed_files_error": true,
        })),
        vec![],
    )
    .await;
    let cyc2 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let rev2 = wait_for_new_review_exec(&st, revs_before_c2).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev2.item.item_id,
        &rev2.item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"NEEDS_FIX\",\"summary\":\"P1 defect\",\"findings\":[{\"id\":\"F-NP1\",\"severity\":\"P1\",\"category\":\"BUG\",\"file\":\"crates/x/src/lib.rs\",\"line_start\":5,\"title\":\"Fix bug\",\"evidence\":\"ev\",\"fix_hint\":\"fix\",\"needs_human_decision\":false}]}"
        })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    let (_, m1_rem) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    assert_eq!(m1_rem.item_id, m1.item_id);

    let sha2 = "d".repeat(40);
    st.set_git(
        &sha2,
        "fp-nonpds-merkle-2",
        Some(" crates/x/src/lib.rs | 12 ++++\n 1 file changed, 12 insertions(+)\n"),
    );
    let revs_before_reverify = st.executed_review_items().len();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 3,
            "review_auto_fix": {
                "cycle_id": cyc2.cycle_id,
                "round": 1,
                "max_rounds": 2,
                "blocking_finding_ids": ["F-NP1"],
                "p0_count": 0,
                "p1_count": 1,
                "p2_count": 0
            }
        })),
        vec![],
    )
    .await;
    wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let reverify_req = wait_for_new_review_exec(&st, revs_before_reverify).await;
    let unfrozen_prompt = reverify_req
        .item
        .acp_driver_config()
        .map(|c| c.prompt)
        .unwrap_or_default();
    assert!(
        !unfrozen_prompt.contains("[SCOPE_FREEZE=true]"),
        "recheck_scope_freeze=false must omit [SCOPE_FREEZE=true]: {unfrozen_prompt}"
    );
    assert!(
        unfrozen_prompt.contains(&format!("{sha0_purge}..{sha2}")),
        "recheck_scope_freeze=false must keep full base..target range {sha0_purge}..{sha2}: {unfrozen_prompt}"
    );

    // Part C: Tamper non-.taskflow/ dirty_fingerprint during read-only reverify -> fails closed with [READ_ONLY_REVIEW_VIOLATION].
    st.set_git(
        &sha2,
        "fp-nonpds-merkle-2-tampered",
        Some(" crates/x/src/lib.rs | 12 ++++\n 1 file changed, 12 insertions(+)\n"),
    );
    let rev_tampered = commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &reverify_req.item.item_id,
        &reverify_req.item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"clean\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    let failed_c2 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Failed,
    )
    .await;
    assert!(
        failed_c2
            .escalation_reason
            .as_deref()
            .is_some_and(|r| r.contains("[READ_ONLY_REVIEW_VIOLATION]")),
        "expected [READ_ONLY_REVIEW_VIOLATION], got {:?}",
        failed_c2.escalation_reason
    );
    wait_for_state_commit_eval_rev(&ws.workspace_id, rev_tampered).await;
    let det_tampered = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(
        det_tampered
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha0_purge.as_str()),
        "failed read-only verification must NOT advance last_reviewed_commits"
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v212_e2e_barrier_race_queues_and_restores_session_idle_and_stale_released_skip() {
    let f = async {
        v212_e2e_barrier_race_queues_and_restores_session_idle_and_stale_released_skip_inner().await
    };
    tokio::time::timeout(Duration::from_secs(60), f)
        .await
        .expect("v212_e2e_barrier_race_queues_and_restores_session_idle_and_stale_released_skip timed out");
}

async fn v212_e2e_barrier_race_queues_and_restores_session_idle_and_stale_released_skip_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 60).await;
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let client = no_proxy_client();
    let node_id = "node-v212-f01-f04";
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, node_id).await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: None,
            name: "WS F01 F04".into(),
            owner_group: "qa".into(),
            common_goal: "verify F-01 barrier conflict queueing/rollback and F-04 released skip"
                .into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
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
            auto_review_override: Some(WorkspaceAutoReviewOverride {
                auto_review_mode: Some(AutoReviewMode::Off),
                ..Default::default()
            }),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // 1. Settle main SessionIdle item with known original prompt.
    let orig_prompt = "settled original main prompt";
    let t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: orig_prompt.into(),
            target_node_id: Some(node_id.into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, m1) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    assert_eq!(m1.item_id, t1.item_id);

    let sha0 = "1".repeat(40);
    st.set_git(&sha0, "fp-f01-0", None);
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &m1.item_id,
        &m1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha0,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let settled = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert_eq!(settled.workspace.status, WorkspaceStatus::Idle);

    // 2. F-01 part A (queue_if_busy=false): force resource sync pause inside execute_prepared_workspace_turn,
    // activate a REVIEWING cycle mid-sync -> must return 409 AND restore SessionIdle config/exec_command.
    repo.mark_workspace_resource_synced(
        &ws.workspace_id,
        settled.workspace.current_epoch,
        Some("stale-digest-f01-a"),
    )
    .await
    .unwrap();
    let gate_a_started = Arc::new(tokio::sync::Notify::new());
    let gate_a_release = Arc::new(tokio::sync::Notify::new());
    *st.resources_sync_gate.lock().unwrap() =
        Some((gate_a_started.clone(), gate_a_release.clone()));

    let c1 = client.clone();
    let url1 = format!("{ctrl_url}/api/v1/workspaces/{}/turns", ws.workspace_id);
    let submit_no_queue = tokio::spawn(async move {
        c1.post(url1)
            .json(&SubmitWorkspaceTurnRequest {
                prompt: "racing prompt A (must rollback)".into(),
                queue_if_busy: false,
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
    });
    gate_a_started.notified().await;
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-F01-RACE".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: m1.task_id.clone(),
        source_item_id: m1.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Reviewing,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["race window test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), sha0.clone())]),
        review_target_commits: BTreeMap::new(),
        dirty_fingerprint_before: Some("fp-f01-0".into()),
        current_review_item_id: None,
        current_review_session_key: None,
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
        expected_epoch: settled.workspace.current_epoch,
        context_revision: settled.workspace.context_revision,
        created_at: "2026-12-18T12:00:00Z".into(),
        updated_at: "2026-12-18T12:00:00Z".into(),
        finished_at: None,
    })
    .await
    .unwrap();
    gate_a_release.notify_one();

    let resp_a = submit_no_queue.await.unwrap();
    assert_eq!(resp_a.status(), reqwest::StatusCode::CONFLICT);
    let after_a = repo.get_task_item(&m1.item_id).await.unwrap();
    assert_eq!(after_a.status, TaskItemStatus::SessionIdle);
    assert_eq!(after_a.exec_command, orig_prompt);
    assert_eq!(
        after_a.acp_driver_config().map(|c| c.prompt),
        Some(orig_prompt.to_string()),
        "F-01: failed non-queued turn must restore SessionIdle driver_config.prompt"
    );

    // 3. F-01 part B (queue_if_busy=true): clear blocking cycle before request, trigger race mid-sync ->
    // must enqueue as QUEUED (200) AND restore SessionIdle config/exec_command.
    repo.cancel_review_cycle_by_user(&ws.workspace_id, "RCY-F01-RACE", Some("reset"))
        .await
        .unwrap();
    let cur_ws = repo.get_workspace(&ws.workspace_id).await.unwrap();
    repo.mark_workspace_resource_synced(
        &ws.workspace_id,
        cur_ws.current_epoch,
        Some("stale-digest-f01-b"),
    )
    .await
    .unwrap();
    let gate_b_started = Arc::new(tokio::sync::Notify::new());
    let gate_b_release = Arc::new(tokio::sync::Notify::new());
    *st.resources_sync_gate.lock().unwrap() =
        Some((gate_b_started.clone(), gate_b_release.clone()));

    let c2 = client.clone();
    let url2 = format!("{ctrl_url}/api/v1/workspaces/{}/turns", ws.workspace_id);
    let queued_prompt = "racing prompt B (must enqueue)";
    let submit_queued = tokio::spawn(async move {
        c2.post(url2)
            .json(&SubmitWorkspaceTurnRequest {
                prompt: queued_prompt.into(),
                queue_if_busy: true,
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
    });
    gate_b_started.notified().await;
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-F01-QUEUE".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: m1.task_id.clone(),
        source_item_id: m1.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Reviewing,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["race window queue test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), sha0.clone())]),
        review_target_commits: BTreeMap::new(),
        dirty_fingerprint_before: Some("fp-f01-0".into()),
        current_review_item_id: None,
        current_review_session_key: None,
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
        expected_epoch: cur_ws.current_epoch,
        context_revision: cur_ws.context_revision,
        created_at: "2026-12-18T12:01:00Z".into(),
        updated_at: "2026-12-18T12:01:00Z".into(),
        finished_at: None,
    })
    .await
    .unwrap();
    gate_b_release.notify_one();

    let resp_b = submit_queued.await.unwrap().error_for_status().unwrap();
    let parsed_b: SubmitWorkspaceTurnResponse = resp_b.json().await.unwrap();
    assert_eq!(parsed_b.dispatched_action, "QUEUED");
    let after_b = repo.get_task_item(&m1.item_id).await.unwrap();
    assert_eq!(after_b.status, TaskItemStatus::SessionIdle);
    assert_eq!(after_b.exec_command, orig_prompt);
    assert_eq!(
        after_b.acp_driver_config().map(|c| c.prompt),
        Some(orig_prompt.to_string()),
        "F-01: queued barrier-race turn must restore SessionIdle driver_config.prompt"
    );

    // 4. F-04: release RCY-F01-QUEUE to AWAITING_HUMAN (barrier_released=1, review_target_commits={}),
    // advance live agent HEAD to unrelated sha_unreviewed, then POST /skip(advance_baseline=true):
    // must NOT fallback-sample live HEAD and must return baseline_advanced=false.
    repo.mark_review_cycle_awaiting_human_from(
        &ws.workspace_id,
        "RCY-F01-QUEUE",
        &[WorkspaceReviewCycleStatus::Reviewing],
        "need human decision",
        Some(ReviewVerdict::NeedsFix),
        0,
        1,
        0,
        vec![],
    )
    .await
    .unwrap();
    repo.release_review_cycle_barrier(&ws.workspace_id, "RCY-F01-QUEUE")
        .await
        .unwrap();
    let sha_unreviewed = "9".repeat(40);
    st.set_git(&sha_unreviewed, "fp-unreviewed", None);
    let skip_resp: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/RCY-F01-QUEUE/skip",
            ws.workspace_id
        ))
        .json(&SkipReviewCycleRequest {
            reason: Some("skip released empty target".into()),
            advance_baseline: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !skip_resp.baseline_advanced,
        "F-04: released cycle with empty review_target_commits must not fallback-sample live HEAD"
    );
    let det_final = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    assert!(
        det_final.workspace.last_reviewed_commits.is_empty(),
        "F-04: unreviewed live HEAD must not be marked reviewed: {:?}",
        det_final.workspace.last_reviewed_commits
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_v212_append_review_supplemental_notes_live_and_next_stage() {
    Box::pin(e2e_v212_append_review_supplemental_notes_live_and_next_stage_inner()).await;
}

async fn e2e_v212_append_review_supplemental_notes_live_and_next_stage_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 2).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-sup").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Review Supplemental Notes",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "1".repeat(40);
    st.set_git(
        &sha1,
        "fp-sup-1",
        Some(" crates/core/src/engine.rs | 160 ++++++++++\n 1 file changed, 160 insertions(+)"),
    );

    // 1. Start main turn 1 and commit IdleSuspend to trigger REVIEWING cycle.
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement engine feature".into(),
            target_node_id: Some("node-v212-sup".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, main_item) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;

    // Enqueue a passive prompt that must stay untouched (M1 isolation).
    let q_passive: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "SECRET_QUEUED_PROMPT_NEVER_LEAK".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_passive.dispatched_action, "QUEUED");

    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_item.item_id,
        &main_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev_item) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    let rev_sk = cyc.current_review_session_key.clone().unwrap();

    // 2. Direct POST /notes during REVIEWING -> delivered_live=true and AppendTurn{allow_review_context:true} to review-*.
    let note_resp: taskflow_proto::AppendReviewCycleNoteResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/notes",
            ws.workspace_id, cyc.cycle_id
        ))
        .json(&taskflow_proto::AppendReviewCycleNoteRequest {
            content: "Please double-check lock order in engine.rs".into(),
            attachments: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(note_resp.delivered_live);
    assert!(note_resp.note.delivered_live);
    assert_eq!(
        note_resp.note.delivered_session_key.as_deref(),
        Some(rev_sk.as_str())
    );
    assert_eq!(note_resp.cycle.supplemental_notes.len(), 1);
    {
        let apps = st.append_turns.lock().unwrap();
        assert_eq!(apps.len(), 1);
        assert_eq!(apps[0]["session_key"], rev_sk);
        assert_eq!(apps[0]["allow_review_context"], true);
        assert_eq!(apps[0]["review_cycle_id"], cyc.cycle_id);
        assert!(
            apps[0]["prompt"]
                .as_str()
                .unwrap()
                .contains("Please double-check lock order in engine.rs")
        );
    }

    // 3. External POST /input with allow_review_context=true or review_cycle_id MUST be rejected with 400 BAD_REQUEST.
    let detail_cur = get_detail(&client, &ctrl_url, &ws.workspace_id).await;
    let spoof_res = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: detail_cur.workspace.current_epoch,
            idempotency_key: "spoof-rev-ctx-1".into(),
            payload: WorkspaceInputPayload::AppendTurn {
                session_key: rev_sk.clone(),
                item_id: Some(rev_item.item_id.clone()),
                prompt: "spoofed".into(),
                attachments: vec![],
                turn_id: None,
                allow_review_context: true,
                review_cycle_id: None,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(spoof_res.status(), StatusCode::BAD_REQUEST);
    let spoof_cid_res = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: detail_cur.workspace.current_epoch,
            idempotency_key: "spoof-rev-cid-1".into(),
            payload: WorkspaceInputPayload::AppendTurn {
                session_key: rev_sk.clone(),
                item_id: Some(rev_item.item_id.clone()),
                prompt: "spoofed cid".into(),
                attachments: vec![],
                turn_id: None,
                allow_review_context: false,
                review_cycle_id: Some(cyc.cycle_id.clone()),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(spoof_cid_res.status(), StatusCode::BAD_REQUEST);

    // 4. Queued APPEND_ACTIVE during REVIEWING -> PROMOTED_AND_APPENDED_REVIEW_NOTE (live delivery),
    //    while passive queued turn SECRET_QUEUED_PROMPT_NEVER_LEAK stays untouched.
    let q_sup: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "Queued supplemental note for reviewer".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let q_sup_id = q_sup.queued_turn.unwrap().queue_id;
    let prom_sup: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_sup_id}/promote",
            ws.workspace_id
        ))
        .json(&PromoteWorkspaceQueuedTurnRequest {
            interrupt_active: false,
            delivery_mode: Some(PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive),
            cancel_review_cycle: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prom_sup.action, "PROMOTED_AND_APPENDED_REVIEW_NOTE");
    assert_eq!(prom_sup.review_note_delivered_live, Some(true));
    assert_eq!(prom_sup.review_cycle.unwrap().supplemental_notes.len(), 2);
    assert_eq!(prom_sup.queued_turns.len(), 1);
    assert!(
        prom_sup.queued_turns[0]
            .prompt
            .contains("SECRET_QUEUED_PROMPT_NEVER_LEAK")
    );

    // 5. With reject_append_turn=true, POST /notes still persists cleanly (delivered_live=false)
    //    and carries into REMEDIATING and REVERIFYING prompts!
    st.reject_append_turn.store(true, Ordering::SeqCst);
    let fallback_note: taskflow_proto::AppendReviewCycleNoteResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/notes",
            ws.workspace_id, cyc.cycle_id
        ))
        .json(&taskflow_proto::AppendReviewCycleNoteRequest {
            content: "Carry into remediation and reverify".into(),
            attachments: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!fallback_note.delivered_live);
    assert_eq!(fallback_note.cycle.supplemental_notes.len(), 3);

    let needs_fix_report = json!({
        "verdict": "NEEDS_FIX",
        "summary": "Found P1 bug",
        "findings": [{
            "id": "F-01",
            "severity": "P1",
            "category": "CORRECTNESS",
            "file": "crates/core/src/engine.rs",
            "line_start": 42,
            "title": "Fix bug",
            "evidence": "broken branch",
            "fix_hint": "repair branch",
            "needs_human_decision": false
        }]
    });
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_item.item_id,
        &rev_item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_report_raw": serde_json::to_string(&needs_fix_report).unwrap() })),
        vec![],
    )
    .await;

    let rem_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    let mut rem_prompt_opt = None;
    for _ in 0..80 {
        if let Some(p) = st
            .send_turn_prompts()
            .into_iter()
            .find(|p| p.contains("自动评审受控收口"))
        {
            rem_prompt_opt = Some(p);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let rem_prompt = rem_prompt_opt.expect("remediation SendTurn prompt must exist");
    assert!(rem_prompt.contains("Carry into remediation and reverify"));
    assert!(rem_prompt.contains("Queued supplemental note for reviewer"));

    // 6. Live POST /notes during REMEDIATING delivers to main session!
    st.reject_append_turn.store(false, Ordering::SeqCst);
    let rem_live_note: taskflow_proto::AppendReviewCycleNoteResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/notes",
            ws.workspace_id, rem_cyc.cycle_id
        ))
        .json(&taskflow_proto::AppendReviewCycleNoteRequest {
            content: "Also keep existing unit test names during fix".into(),
            attachments: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(rem_live_note.delivered_live);
    assert_eq!(
        rem_live_note.note.delivered_session_key.as_deref(),
        Some("main")
    );
    {
        let apps = st.append_turns.lock().unwrap();
        let last = apps.last().unwrap();
        assert_eq!(last["session_key"], "main");
        assert_eq!(last["allow_review_context"], true);
        assert_eq!(last["review_cycle_id"], cyc.cycle_id);
    }

    // Complete remediation -> REVERIFYING prompt includes all supplemental notes!
    let sha2 = "2".repeat(40);
    st.set_git(
        &sha2,
        "fp-sup-2",
        Some(" crates/core/src/engine.rs | 20 +++++---\n 1 file changed, 12 insertions(+), 8 deletions(-)"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_item.item_id,
        &main_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 2 })),
        vec![],
    )
    .await;
    let _rev2_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let (_, rev2_item) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    let mut rev2_items = Vec::new();
    for _ in 0..80 {
        rev2_items = st.executed_review_items();
        if rev2_items.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(rev2_items.len(), 2);
    let rev1_sk = rev2_items[0]
        .item
        .acp_driver_config()
        .unwrap()
        .session_key
        .unwrap();
    let rev2_sk = rev2_items[1]
        .item
        .acp_driver_config()
        .unwrap()
        .session_key
        .unwrap();
    assert_eq!(
        rev1_sk, rev2_sk,
        "same review cycle must reuse a single review-* session_key across REVERIFYING"
    );
    assert!(
        !rev1_sk.ends_with("-r1") && !rev1_sk.ends_with("-r2"),
        "reused review session_key must not embed per-round -rN suffix: {rev1_sk}"
    );
    assert!(
        !st.close_sessions
            .lock()
            .unwrap()
            .iter()
            .any(|(sk, purge)| sk == &rev1_sk && *purge),
        "review session must not be purged before REVERIFYING completes"
    );
    let rev2_prompt = rev2_items[1].item.acp_driver_config().unwrap().prompt;
    assert!(rev2_prompt.contains("Carry into remediation and reverify"));
    assert!(rev2_prompt.contains("Also keep existing unit test names during fix"));
    assert!(!rev2_prompt.contains("SECRET_QUEUED_PROMPT_NEVER_LEAK"));

    // 7. Complete REVERIFYING with LGTM -> PASSED -> POST /notes returns 409 CONFLICT.
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev2_item.item_id,
        &rev2_item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "review_report_raw": "{\"verdict\":\"LGTM\",\"summary\":\"clean\",\"findings\":[]}"
        })),
        vec![],
    )
    .await;
    let _passed = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    assert!(
        st.close_sessions
            .lock()
            .unwrap()
            .iter()
            .any(|(sk, purge)| sk == &rev1_sk && *purge),
        "review session must be purged once review cycle reaches PASSED"
    );
    let term_res = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/notes",
            ws.workspace_id, cyc.cycle_id
        ))
        .json(&taskflow_proto::AppendReviewCycleNoteRequest {
            content: "too late".into(),
            attachments: vec![],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(term_res.status(), StatusCode::CONFLICT);

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_v212_direct_append_if_active_routes_review_remediation_and_awaiting_human() {
    Box::pin(e2e_v212_direct_append_if_active_routes_review_remediation_and_awaiting_human_inner())
        .await;
}

async fn e2e_v212_direct_append_if_active_routes_review_remediation_and_awaiting_human_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 2).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-direct").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS Direct Append Review Routing",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "3".repeat(40);
    st.set_git(
        &sha1,
        "fp-direct-1",
        Some(" crates/core/src/router.rs | 150 ++++++++++\n 1 file changed, 150 insertions(+)"),
    );

    // Start main turn 1 and commit IdleSuspend to enter REVIEWING.
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement router".into(),
            target_node_id: Some("node-v212-direct".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, main_item) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_item.item_id,
        &main_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev_item) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    let rev_sk = cyc.current_review_session_key.clone().unwrap();

    // 1. REVIEWING + append_if_active=true -> APPENDED_REVIEW_NOTE (live injection into review-*).
    let rev_app: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "Check edge case for empty headers".into(),
            session_key: Some("main".into()),
            idempotency_key: Some("idem-rev-direct-1".into()),
            queue_if_busy: true,
            append_if_active: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rev_app.dispatched_action, "APPENDED_REVIEW_NOTE");
    assert_eq!(rev_app.review_note_delivered_live, Some(true));
    assert_eq!(
        rev_app.review_cycle.as_ref().unwrap().cycle_id,
        cyc.cycle_id
    );
    assert_eq!(
        rev_app
            .review_cycle
            .as_ref()
            .unwrap()
            .supplemental_notes
            .len(),
        1
    );
    {
        let apps = st.append_turns.lock().unwrap();
        assert_eq!(apps.len(), 1);
        assert_eq!(apps[0]["session_key"], rev_sk);
        assert_eq!(apps[0]["allow_review_context"], true);
    }

    // 2. Idempotency replay returns cached APPENDED_REVIEW_NOTE without adding duplicate note.
    let rev_app_dup: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "Check edge case for empty headers".into(),
            session_key: Some("main".into()),
            idempotency_key: Some("idem-rev-direct-1".into()),
            queue_if_busy: true,
            append_if_active: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rev_app_dup.dispatched_action, "APPENDED_REVIEW_NOTE");
    assert_eq!(st.append_turns.lock().unwrap().len(), 1);

    // 3. Explicit append_if_active=false during REVIEWING stays QUEUED.
    let rev_queued: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "Release after review finishes".into(),
            session_key: Some("main".into()),
            queue_if_busy: true,
            append_if_active: false,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rev_queued.dispatched_action, "QUEUED");
    assert_eq!(st.append_turns.lock().unwrap().len(), 1);

    // 4. Transition REVIEWING -> REMEDIATING -> append_if_active=true injects live to main;
    //    cross-session falls back to QUEUED with queue wording.
    let needs_fix_report = json!({
        "verdict": "NEEDS_FIX",
        "summary": "Found P1 router bug",
        "findings": [{
            "id": "F-01",
            "severity": "P1",
            "category": "CORRECTNESS",
            "file": "crates/core/src/router.rs",
            "line_start": 10,
            "title": "Fix header check",
            "evidence": "panics on empty",
            "fix_hint": "guard empty",
            "needs_human_decision": false
        }]
    });
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_item.item_id,
        &rev_item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_report_raw": serde_json::to_string(&needs_fix_report).unwrap() })),
        vec![],
    )
    .await;
    let rem_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    assert_eq!(rem_cyc.cycle_id, cyc.cycle_id);

    let rem_app: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "Keep router public signature unchanged".into(),
            session_key: Some("main".into()),
            queue_if_busy: true,
            append_if_active: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rem_app.dispatched_action, "APPENDED_REVIEW_NOTE");
    assert_eq!(rem_app.review_note_delivered_live, Some(true));
    assert_eq!(
        st.append_turns.lock().unwrap().last().unwrap()["session_key"],
        "main"
    );

    let rem_cross: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "Cross session during remediating".into(),
            session_key: Some("sub-other".into()),
            queue_if_busy: true,
            append_if_active: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rem_cross.dispatched_action, "QUEUED");
    assert!(
        rem_cross
            .fallback_reason
            .as_deref()
            .unwrap_or("")
            .contains("已加入提交队列")
    );

    // 5. Complete remediation -> REVERIFYING -> return empty-findings NEEDS_FIX -> blocking AWAITING_HUMAN.
    let sha2 = "4".repeat(40);
    st.set_git(
        &sha2,
        "fp-direct-2",
        Some(" crates/core/src/router.rs | 12 ++++----\n 1 file changed, 6 insertions(+), 6 deletions(-)"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_item.item_id,
        &main_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 2 })),
        vec![],
    )
    .await;
    let _rev2_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let (_, rev2_item) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    let empty_needs_fix = "```taskflow-review\n{\"verdict\":\"NEEDS_FIX\",\"summary\":\"needs human\",\"findings\":[]}\n```";
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev2_item.item_id,
        &rev2_item.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({ "review_response_text": empty_needs_fix })),
        vec![],
    )
    .await;
    let ah_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(!ah_cyc.barrier_released);

    // 6. Blocking AWAITING_HUMAN + append_if_active=true -> APPENDED_REVIEW_NOTE persisted with delivered_live=false.
    let ah_app: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "Human supplemental context before remediation".into(),
            session_key: Some("main".into()),
            queue_if_busy: true,
            append_if_active: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ah_app.dispatched_action, "APPENDED_REVIEW_NOTE");
    assert_eq!(ah_app.review_note_delivered_live, Some(false));
    assert!(
        ah_app
            .review_cycle
            .as_ref()
            .unwrap()
            .supplemental_notes
            .iter()
            .any(|n| n
                .content
                .contains("Human supplemental context before remediation"))
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_reused_review_session_purged_on_remediate_ok_false_paused_and_stalled_escalations()
 {
    Box::pin(
        v212_e2e_reused_review_session_purged_on_remediate_ok_false_paused_and_stalled_escalations_inner(),
    )
    .await;
}

async fn v212_e2e_reused_review_session_purged_on_remediate_ok_false_paused_and_stalled_escalations_inner()
 {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 1).await;
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-f04").await;
    let wait_for_purge = |st: &MockAgentState, expected_sk: String| {
        let close_sessions = st.close_sessions.clone();
        async move {
            let dl = tokio::time::Instant::now() + Duration::from_secs(5);
            while tokio::time::Instant::now() < dl {
                if close_sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(sk, purge)| sk == &expected_sk && *purge)
                {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            false
        }
    };

    // Subcase A: dispatch_review_remediation returns Ok(false) when SendTurn fails -> cycle turns
    // AWAITING_HUMAN and reused review-{prefix} MUST be purged.
    let ws_a = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS F04 OkFalse Purge",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "5".repeat(40);
    st.set_git(
        &sha1,
        "fp-f04-a1",
        Some(" crates/core/src/a.rs | 160 ++++++++++\n 1 file changed, 160 insertions(+)"),
    );
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_a.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement a".into(),
            target_node_id: Some("node-v212-f04".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, main_a) = wait_for_running_item(&client, &ctrl_url, &ws_a.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws_a.workspace_id,
        &main_a.item_id,
        &main_a.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let cyc_a = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws_a.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev_a) =
        wait_for_running_item(&client, &ctrl_url, &ws_a.workspace_id, Some("ACP_REVIEW")).await;
    let rev_a_sk = cyc_a.current_review_session_key.clone().unwrap();

    // Inject SendTurn 500 so execute_console_multiturn_remediation_plan rolls back & returns Ok(false).
    *st.input_error_once.lock().unwrap() = Some((
        StatusCode::INTERNAL_SERVER_ERROR,
        json!({ "code": "INTERNAL", "message": "injected send_turn failure" }),
    ));
    let needs_fix_p1 = "```taskflow-review\n{\"verdict\":\"NEEDS_FIX\",\"summary\":\"found p1\",\"findings\":[{\"id\":\"F-01\",\"severity\":\"P1\",\"category\":\"CORRECTNESS\",\"title\":\"bug\",\"location\":\"crates/core/src/a.rs:1\",\"evidence\":\"bad\",\"fix_hint\":\"fix\"}]}\n```";
    commit_item_state(
        &client,
        &ctrl_url,
        &ws_a.workspace_id,
        &rev_a.item_id,
        &rev_a.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": needs_fix_p1 })),
        vec![],
    )
    .await;
    let _ah_a = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws_a.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(
        wait_for_purge(&st, rev_a_sk.clone()).await,
        "expected reused review session {rev_a_sk} to be purged on Ok(false) remediation rollback"
    );

    // Subcase B: Paused workspace with Remediating cycle -> recover_stalled_review_cycles purges review session.
    let ws_b = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS F04 Paused Remediating Purge",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_b.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed b".into(),
            target_node_id: Some("node-v212-f04".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws_b_bound, main_b) =
        wait_for_running_item(&client, &ctrl_url, &ws_b.workspace_id, None).await;
    let now_rfc = chrono::Utc::now().to_rfc3339();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-F04-PAUSED".into(),
        workspace_id: ws_b.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: main_b.task_id.clone(),
        source_item_id: main_b.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Remediating,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["paused remediating test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        review_target_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        dirty_fingerprint_before: Some("fp-f04-b".into()),
        current_review_item_id: None,
        current_review_session_key: Some("review-paused-rcy".into()),
        current_remediate_item_id: Some(main_b.item_id.clone()),
        remediate_round: 1,
        max_remediate_rounds: 2,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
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
        expected_epoch: ws_b_bound.workspace.current_epoch,
        context_revision: ws_b_bound.workspace.context_revision,
        created_at: now_rfc.clone(),
        updated_at: now_rfc,
        finished_at: None,
    })
    .await
    .unwrap();
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws_b.workspace_id
        ))
        .json(&json!({ "action": "PAUSE", "reason": "test paused remediation purge" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let _ah_b = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws_b.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(
        wait_for_purge(&st, "review-paused-rcy".into()).await,
        "expected review-paused-rcy to be purged when paused workspace escalates Remediating cycle"
    );

    // Subcase C: Stalled Remediating cycle on Idle workspace (missing remediate item) -> purged.
    let ws_c = create_ws_with_override(
        &client,
        &ctrl_url,
        "WS F04 Stalled Remediating Purge",
        AutoReviewMode::Off,
        vec![],
    )
    .await;
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_c.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed c".into(),
            target_node_id: Some("node-v212-f04".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws_c_bound, main_c) =
        wait_for_running_item(&client, &ctrl_url, &ws_c.workspace_id, None).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws_c.workspace_id,
        &main_c.item_id,
        &main_c.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let stale_ts = (chrono::Utc::now() - chrono::Duration::seconds(600)).to_rfc3339();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-F04-STALLED".into(),
        workspace_id: ws_c.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: main_c.task_id.clone(),
        source_item_id: main_c.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Remediating,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["stalled remediating test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        review_target_commits: BTreeMap::from([("workspace".to_string(), sha1)]),
        dirty_fingerprint_before: Some("fp-f04-c".into()),
        current_review_item_id: None,
        current_review_session_key: Some("review-stalled-rcy".into()),
        current_remediate_item_id: None,
        remediate_round: 1,
        max_remediate_rounds: 2,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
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
        expected_epoch: ws_c_bound.workspace.current_epoch,
        context_revision: ws_c_bound.workspace.context_revision,
        created_at: stale_ts.clone(),
        updated_at: stale_ts,
        finished_at: None,
    })
    .await
    .unwrap();
    let _ah_c = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws_c.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(
        wait_for_purge(&st, "review-stalled-rcy".into()).await,
        "expected review-stalled-rcy to be purged when stalled Remediating cycle escalates"
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_retry_review_from_aborted_awaiting_human_converges_to_lgtm_and_guards_conflicts()
{
    Box::pin(
        v212_e2e_retry_review_from_aborted_awaiting_human_converges_to_lgtm_and_guards_conflicts_inner(),
    )
    .await;
}

async fn v212_e2e_retry_review_from_aborted_awaiting_human_converges_to_lgtm_and_guards_conflicts_inner()
 {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 2).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-retry").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-retry-review",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "d".repeat(40);
    st.set_git(&sha1, "fp-retry-1", None);

    let sub: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement core change".into(),
            target_node_id: Some("node-v212-retry".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(matches!(
        sub.dispatched_action.as_str(),
        "START_OR_RESUME" | "SEND_TURN"
    ));

    let (_, main_it) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    st.set_git(
        &sha1,
        "fp-retry-1",
        Some(" crates/taskflow-control-mods/src/review_orchestrator.rs | 130 +++++++++++++\n 1 file changed, 130 insertions(+)\n"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_it.item_id,
        &main_it.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;

    // 1. Initial review cycle dispatches rev_item_1 and aborts with unparseable output -> AWAITING_HUMAN (empty findings, no verdict).
    let cyc_rev1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let rev_item_1 = cyc_rev1.current_review_item_id.clone().unwrap();
    let (_, rev_it1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    assert_eq!(rev_it1.item_id, rev_item_1);

    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_it1.item_id,
        &rev_it1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": "stream closed unexpectedly" })),
        vec![],
    )
    .await;

    // First unparseable output triggers exactly one warm format-repair ACP_REVIEW attempt.
    let rev_it1_repair = wait_for_new_review_exec(&st, 1).await.item;
    assert_ne!(rev_it1_repair.item_id, rev_item_1);
    assert!(
        rev_it1_repair
            .acp_driver_config()
            .is_some_and(|c| c.review_format_repair),
        "second review item must be tagged review_format_repair=true"
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_it1_repair.item_id,
        &rev_it1_repair.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": "still unparseable after repair" })),
        vec![],
    )
    .await;

    let ah_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(ah_cyc.findings.is_empty());
    assert!(ah_cyc.last_verdict.is_none());
    assert!(!ah_cyc.barrier_released);
    assert!(
        get_detail(&client, &ctrl_url, &ws.workspace_id)
            .await
            .workspace
            .last_reviewed_commits
            .is_empty()
    );

    // 2. Retry from blocking AwaitingHuman with user_note dispatches a brand new ACP_REVIEW item.
    let retry_resp: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RetryReviewCycleRequest {
            user_note: Some("请重点复核状态转换".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retry_resp.action, "REVIEWING");
    assert!(retry_resp.dispatched_next);
    assert_eq!(
        retry_resp.cycle.status,
        WorkspaceReviewCycleStatus::Reviewing
    );
    assert!(!retry_resp.cycle.barrier_released);
    assert!(retry_resp.cycle.escalation_reason.is_none());
    assert_eq!(retry_resp.cycle.supplemental_notes.len(), 1);
    let rev_item_2 = retry_resp.cycle.current_review_item_id.clone().unwrap();
    assert_ne!(rev_item_2, rev_item_1);
    assert_ne!(rev_item_2, rev_it1_repair.item_id);

    let (_, rev_it2) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    assert_eq!(rev_it2.item_id, rev_item_2);
    let rev_prompts: Vec<String> = st
        .executed_review_items()
        .into_iter()
        .filter(|r| r.item.item_id == rev_item_2)
        .filter_map(|r| r.item.acp_driver_config().map(|c| c.prompt))
        .collect();
    assert!(
        rev_prompts.iter().any(|p| p.contains("请重点复核状态转换")),
        "expected retried review prompt to carry user_note, got: {rev_prompts:?}"
    );

    // 3. Duplicate retry while REVIEWING is rejected with 409 Conflict.
    let r_dup = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RetryReviewCycleRequest::default())
        .send()
        .await
        .unwrap();
    assert_eq!(r_dup.status(), StatusCode::CONFLICT);

    // 4. Retried review returns valid LGTM -> PASSED, advances baseline, terminal retry returns 409 Conflict.
    let lgtm_text = "```taskflow-review\n{\"verdict\":\"LGTM\",\"summary\":\"clean after retry\",\"findings\":[]}\n```";
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_it2.item_id,
        &rev_it2.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": lgtm_text })),
        vec![],
    )
    .await;

    let passed_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    assert_eq!(passed_cyc.cycle_id, ah_cyc.cycle_id);
    assert_eq!(
        get_detail(&client, &ctrl_url, &ws.workspace_id)
            .await
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha1.as_str())
    );

    let r_term = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RetryReviewCycleRequest::default())
        .send()
        .await
        .unwrap();
    assert_eq!(r_term.status(), StatusCode::CONFLICT);

    // 5. Released-barrier busy guard: when workspace has a running turn, POST /retry-review returns 409 Conflict.
    let ws_busy = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-retry-busy",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha2 = "c".repeat(40);
    st.set_git(&sha2, "fp-retry-2", None);
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_busy.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed busy".into(),
            target_node_id: Some("node-v212-retry".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, busy_main) =
        wait_for_running_item(&client, &ctrl_url, &ws_busy.workspace_id, None).await;
    st.set_git(
        &sha2,
        "fp-retry-2",
        Some(" crates/taskflow-control-mods/src/review_orchestrator.rs | 130 +++++++++++++\n 1 file changed, 130 insertions(+)\n"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws_busy.workspace_id,
        &busy_main.item_id,
        &busy_main.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let cyc_b = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws_busy.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev_b) = wait_for_running_item(
        &client,
        &ctrl_url,
        &ws_busy.workspace_id,
        Some("ACP_REVIEW"),
    )
    .await;
    let rev_b_before = st.executed_review_items().len();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws_busy.workspace_id,
        &rev_b.item_id,
        &rev_b.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({ "review_response_text": "aborted" })),
        vec![],
    )
    .await;
    let rev_b_repair = wait_for_new_review_exec(&st, rev_b_before).await.item;
    assert!(
        rev_b_repair
            .acp_driver_config()
            .is_some_and(|c| c.review_format_repair)
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws_busy.workspace_id,
        &rev_b_repair.item_id,
        &rev_b_repair.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({ "review_response_text": "still aborted" })),
        vec![],
    )
    .await;
    let ah_b = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws_busy.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(ah_b.cycle_id, cyc_b.cycle_id);
    let rel_b: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/release-queue",
            ws_busy.workspace_id, ah_b.cycle_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(rel_b.cycle.barrier_released);

    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_busy.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "busy turn after release".into(),
            target_node_id: Some("node-v212-retry".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ = wait_for_running_item(&client, &ctrl_url, &ws_busy.workspace_id, None).await;
    let r_busy = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws_busy.workspace_id, ah_b.cycle_id
        ))
        .json(&RetryReviewCycleRequest::default())
        .send()
        .await
        .unwrap();
    assert_eq!(r_busy.status(), StatusCode::CONFLICT);

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_retry_review_f01_toctou_pause_and_f02_snapshot_failure_guards() {
    Box::pin(v212_e2e_retry_review_f01_toctou_pause_and_f02_snapshot_failure_guards_inner()).await;
}

async fn v212_e2e_retry_review_f01_toctou_pause_and_f02_snapshot_failure_guards_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 2).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) =
        spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-retry-rcy").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-retry-rcy-f01-f02",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "f".repeat(40);
    st.set_git(&sha1, "fp-rcy-1", None);

    let sub: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed review cycle".into(),
            target_node_id: Some("node-v212-retry-rcy".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(matches!(
        sub.dispatched_action.as_str(),
        "START_OR_RESUME" | "SEND_TURN"
    ));

    let (_, main_it) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    st.set_git(
        &sha1,
        "fp-rcy-1",
        Some(" crates/taskflow-control-mods/src/review_orchestrator.rs | 130 +++++++++++++\n 1 file changed, 130 insertions(+)\n"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_it.item_id,
        &main_it.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;

    let _cyc_rev1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev_it1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_it1.item_id,
        &rev_it1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": "aborted mid-stream" })),
        vec![],
    )
    .await;

    // First unparseable output triggers one warm format-repair attempt; second unparseable caps at AWAITING_HUMAN.
    let rev_it1_repair = wait_for_new_review_exec(&st, 1).await.item;
    assert!(
        rev_it1_repair
            .acp_driver_config()
            .is_some_and(|c| c.review_format_repair),
        "second review item must be tagged review_format_repair=true"
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_it1_repair.item_id,
        &rev_it1_repair.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": "still aborted mid-stream" })),
        vec![],
    )
    .await;

    let ah_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    let orig_fp = ah_cyc.dirty_fingerprint_before.clone();
    assert!(orig_fp.is_some());
    assert_eq!(st.executed_review_items().len(), 2);

    let fetch_cycle = || async {
        let listed: ListWorkspaceReviewCyclesResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/review-cycles",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        listed
            .review_cycles
            .into_iter()
            .find(|c| c.cycle_id == ah_cyc.cycle_id)
            .unwrap()
    };

    // F-02a: Live git snapshot RPC error (500) returns 409 with zero side effects.
    *st.git_status_error_once.lock().unwrap() = Some(StatusCode::INTERNAL_SERVER_ERROR);
    let r_rpc_err = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RetryReviewCycleRequest {
            user_note: Some("note-on-rpc-fail".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_rpc_err.status(), StatusCode::CONFLICT);
    let c_after_a = fetch_cycle().await;
    assert_eq!(c_after_a.status, WorkspaceReviewCycleStatus::AwaitingHuman);
    assert_eq!(c_after_a.dirty_fingerprint_before, orig_fp);
    assert!(c_after_a.supplemental_notes.is_empty());
    assert_eq!(st.executed_review_items().len(), 2);

    // F-02b: Live git snapshot missing dirty_fingerprint returns 409 with zero side effects.
    *st.git_status_omit_fingerprint_once.lock().unwrap() = true;
    let r_no_fp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws.workspace_id, ah_cyc.cycle_id
        ))
        .json(&RetryReviewCycleRequest {
            user_note: Some("note-on-missing-fp".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_no_fp.status(), StatusCode::CONFLICT);
    let c_after_b = fetch_cycle().await;
    assert_eq!(c_after_b.status, WorkspaceReviewCycleStatus::AwaitingHuman);
    assert_eq!(c_after_b.dirty_fingerprint_before, orig_fp);
    assert!(c_after_b.supplemental_notes.is_empty());
    assert_eq!(st.executed_review_items().len(), 2);

    // F-01: Concurrent Pause while live git snapshot RPC is in flight makes retry return 409 cleanly.
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    *st.git_status_gate.lock().unwrap() = Some((started.clone(), release.clone()));
    let retry_url = format!(
        "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
        ws.workspace_id, ah_cyc.cycle_id
    );
    let retry_client = client.clone();
    let retry_task = tokio::spawn(async move {
        retry_client
            .post(retry_url)
            .json(&RetryReviewCycleRequest {
                user_note: Some("note-on-toctou-pause".into()),
            })
            .send()
            .await
            .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("timed out waiting for git_status_gate");

    let pause_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("concurrent pause during retry".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(pause_resp.status(), StatusCode::OK);
    release.notify_one();

    let r_toctou = retry_task.await.unwrap();
    assert_eq!(r_toctou.status(), StatusCode::CONFLICT);
    let c_after_c = fetch_cycle().await;
    assert_eq!(c_after_c.status, WorkspaceReviewCycleStatus::AwaitingHuman);
    assert_eq!(c_after_c.dirty_fingerprint_before, orig_fp);
    assert!(c_after_c.supplemental_notes.is_empty());
    assert_eq!(st.executed_review_items().len(), 2);

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_stalled_remediation_escalation_interrupts_running_item_and_conflict_reports_item()
{
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 1).await;
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let client = no_proxy_client();
    let (st, tunnel_guard) =
        spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-stall-int").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-stall-int-ws",
        AutoReviewMode::Off,
        vec![],
    )
    .await;
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "start main running".into(),
            target_node_id: Some("node-v212-stall-int".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws_bound, main_item) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    let aged_rfc = (chrono::Utc::now() - chrono::Duration::hours(2)).to_rfc3339();
    let cycle_id = "RCY-STALL-INT-1";
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: cycle_id.into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: main_item.task_id.clone(),
        source_item_id: main_item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Remediating,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["stalled remediation interrupt test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), "a".repeat(40))]),
        review_target_commits: BTreeMap::from([("workspace".to_string(), "b".repeat(40))]),
        dirty_fingerprint_before: Some("fp-stall-int".into()),
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: Some(main_item.item_id.clone()),
        remediate_round: 1,
        max_remediate_rounds: 2,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 1,
        initial_p2_count: 0,
        round_metrics: Vec::new(),
        findings: vec![taskflow_proto::ReviewFinding {
            id: "F-01".into(),
            severity: taskflow_proto::ReviewFindingSeverity::P1,
            category: "CORRECTNESS".into(),
            file: "crates/x.rs".into(),
            line_start: Some(1),
            line_end: Some(5),
            title: "needs fix".into(),
            evidence: "ev".into(),
            fix_hint: "fix".into(),
            needs_human_decision: false,
            blocks_auto_remediate_reason: None,
        }],
        escalation_reason: None,
        last_summary: Some("needs fix".into()),
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws_bound.workspace.current_epoch,
        context_revision: ws_bound.workspace.context_revision,
        created_at: aged_rfc.clone(),
        updated_at: aged_rfc,
        finished_at: None,
    })
    .await
    .unwrap();

    let ah = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(ah.cycle_id, cycle_id);

    let mut saw_interrupt = false;
    for _ in 0..40 {
        if st
            .interrupts
            .lock()
            .unwrap()
            .iter()
            .any(|id| id.as_deref() == Some(main_item.item_id.as_str()))
        {
            saw_interrupt = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_interrupt,
        "escalate_stalled_review_cycle must interrupt RUNNING ConsoleMultiturn item {}, got {:?}",
        main_item.item_id,
        *st.interrupts.lock().unwrap()
    );
    assert!(
        !st.close_sessions
            .lock()
            .unwrap()
            .iter()
            .any(|(sk, _)| sk == "main"),
        "main persistent session must NOT be purged on stalled escalation"
    );

    // Calling manual remediate while main_item is still RUNNING returns 409 naming the blocking item & status.
    let rem_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{cycle_id}/remediate",
            ws.workspace_id
        ))
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(rem_resp.status(), StatusCode::CONFLICT);
    let rem_body = rem_resp.text().await.unwrap();
    assert!(
        rem_body.contains("has active running/awaiting_input item"),
        "expected conflict substring, got: {rem_body}"
    );
    assert!(
        rem_body.contains(&main_item.item_id),
        "expected blocking item id {} in conflict message, got: {rem_body}",
        main_item.item_id
    );
    assert!(
        rem_body.contains("RUNNING"),
        "expected blocking item status RUNNING in conflict message, got: {rem_body}"
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_per_finding_decisions_http_lifecycle_and_remediate_prompt() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 1).await;
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-fdec").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-fdec-ws",
        AutoReviewMode::Off,
        vec![],
    )
    .await;
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "prepare main session".into(),
            target_node_id: Some("node-v212-fdec".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws_bound, main_item) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    commit_item_state_with_flags_and_files(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_item.item_id,
        &main_item.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &"a".repeat(40),
        Some(json!({ "turn_count": 1 })),
        vec![],
        None,
        false,
        vec![],
    )
    .await;

    let now_rfc = chrono::Utc::now().to_rfc3339();
    let cycle_id = "RCY-FDEC-E2E";
    let mk_f = |id: &str, sev: taskflow_proto::ReviewFindingSeverity, title: &str, needs: bool| {
        taskflow_proto::ReviewFinding {
            id: id.into(),
            severity: sev,
            category: "CORRECTNESS".into(),
            file: "crates/demo.rs".into(),
            line_start: Some(10),
            line_end: Some(20),
            title: title.into(),
            evidence: "ev".into(),
            fix_hint: "hint".into(),
            needs_human_decision: needs,
            blocks_auto_remediate_reason: needs.then(|| "choose A/B".into()),
        }
    };
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: cycle_id.into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: main_item.task_id.clone(),
        source_item_id: main_item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::AwaitingHuman,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["per-finding e2e".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), "a".repeat(40))]),
        review_target_commits: BTreeMap::from([("workspace".to_string(), "b".repeat(40))]),
        dirty_fingerprint_before: Some("fp-fdec".into()),
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 2,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 4,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 1,
        last_p1_count: 0,
        last_p2_count: 1,
        initial_p0_count: 1,
        initial_p1_count: 0,
        initial_p2_count: 1,
        round_metrics: vec![taskflow_proto::ReviewRoundMetric {
            round: 0,
            verdict: Some(ReviewVerdict::NeedsFix),
            p0: 1,
            p1: 0,
            p2: 1,
            duration_ms: Some(12),
            finding_ids: vec!["F-01".into(), "F-02".into()],
        }],
        findings: vec![
            mk_f(
                "F-01",
                taskflow_proto::ReviewFindingSeverity::P0,
                "blocker A",
                true,
            ),
            mk_f(
                "F-02",
                taskflow_proto::ReviewFindingSeverity::P2,
                "optional P2",
                false,
            ),
        ],
        escalation_reason: Some("choice needed".into()),
        last_summary: Some("choice needed".into()),
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws_bound.workspace.current_epoch,
        context_revision: ws_bound.workspace.context_revision,
        created_at: now_rfc.clone(),
        updated_at: now_rfc,
        finished_at: None,
    })
    .await
    .unwrap();

    let dec_url = |fid: &str| {
        format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{cycle_id}/findings/{fid}/decision",
            ws.workspace_id
        )
    };

    // 1. Empty DISMISS reason => 400
    let empty_dis = client
        .put(dec_url("F-01"))
        .json(&taskflow_proto::UpsertReviewFindingDecisionRequest {
            action: taskflow_proto::ReviewFindingDecisionAction::Dismiss,
            opinion: "   ".into(),
            expected_revision: Some(0),
            idempotency_key: Some("idem-empty".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(empty_dis.status(), StatusCode::BAD_REQUEST);

    // 1b. [F-02] While Control's real review_eval_gate is held by an in-flight retry-review,
    // PUT and DELETE return 409 Conflict instead of racing the transition.
    {
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *st.git_status_gate.lock().unwrap() = Some((started.clone(), release.clone()));
        let retry_url = format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{cycle_id}/retry-review",
            ws.workspace_id
        );
        let retry_client = client.clone();
        let retry_task = tokio::spawn(async move {
            retry_client
                .post(retry_url)
                .json(&RetryReviewCycleRequest { user_note: None })
                .send()
                .await
                .unwrap()
        });
        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("timed out waiting for git_status_gate");

        let (eval_put, eval_del) = tokio::join!(
            client
                .put(dec_url("F-01"))
                .json(&taskflow_proto::UpsertReviewFindingDecisionRequest {
                    action: taskflow_proto::ReviewFindingDecisionAction::ConfirmFix,
                    opinion: "raced write".into(),
                    expected_revision: Some(0),
                    idempotency_key: Some("idem-raced-put".into()),
                })
                .send(),
            client.delete(dec_url("F-01")).send(),
        );
        assert_eq!(eval_put.unwrap().status(), StatusCode::CONFLICT);
        assert_eq!(eval_del.unwrap().status(), StatusCode::CONFLICT);

        *st.git_status_error_once.lock().unwrap() = Some(StatusCode::INTERNAL_SERVER_ERROR);
        release.notify_one();
        let retry_resp = retry_task.await.unwrap();
        assert!(!retry_resp.status().is_success());
        let c_after_1b = repo
            .get_review_cycle(&ws.workspace_id, cycle_id)
            .await
            .unwrap();
        assert_eq!(c_after_1b.status, WorkspaceReviewCycleStatus::AwaitingHuman);
        assert!(c_after_1b.finding_decisions.is_empty());
    }

    // 2. Valid DISMISS F-01 => 200 rev 1
    let dis_req = taskflow_proto::UpsertReviewFindingDecisionRequest {
        action: taskflow_proto::ReviewFindingDecisionAction::Dismiss,
        opinion: "waived in this release window".into(),
        expected_revision: Some(0),
        idempotency_key: Some("idem-f01-dis".into()),
    };
    let dis_resp: taskflow_proto::ReviewFindingDecisionResponse = client
        .put(dec_url("F-01"))
        .json(&dis_req)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dis_resp.decision.as_ref().unwrap().revision, 1);

    // 3. Idempotent replay => 200 same revision
    let replay_resp: taskflow_proto::ReviewFindingDecisionResponse = client
        .put(dec_url("F-01"))
        .json(&dis_req)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay_resp.decision, dis_resp.decision);

    // 4. Stale expected_revision => 409
    let stale_resp = client
        .put(dec_url("F-01"))
        .json(&taskflow_proto::UpsertReviewFindingDecisionRequest {
            action: taskflow_proto::ReviewFindingDecisionAction::ConfirmFix,
            opinion: "override".into(),
            expected_revision: Some(0),
            idempotency_key: Some("idem-f01-stale".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(stale_resp.status(), StatusCode::CONFLICT);

    // 5. All blocking dismissed with no confirmed item => POST /remediate returns 400
    let rem_empty = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{cycle_id}/remediate",
            ws.workspace_id
        ))
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(rem_empty.status(), StatusCode::BAD_REQUEST);
    let rem_empty_body = rem_empty.text().await.unwrap();
    assert!(
        rem_empty_body.contains("dismissed"),
        "expected dismissed hint, got: {rem_empty_body}"
    );

    // 6. DELETE revert F-01 then re-DISMISS, and CONFIRM_FIX P2 F-02 to promote it.
    let del_resp: taskflow_proto::ReviewFindingDecisionResponse = client
        .delete(format!("{}?expected_revision=1", dec_url("F-01")))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(del_resp.cycle.finding_decisions.is_empty());

    let _: taskflow_proto::ReviewFindingDecisionResponse = client
        .put(dec_url("F-01"))
        .json(&taskflow_proto::UpsertReviewFindingDecisionRequest {
            action: taskflow_proto::ReviewFindingDecisionAction::Dismiss,
            opinion: "keep F-01 untouched".into(),
            expected_revision: Some(0),
            idempotency_key: Some("idem-f01-dis-2".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let _: taskflow_proto::ReviewFindingDecisionResponse = client
        .put(dec_url("F-02"))
        .json(&taskflow_proto::UpsertReviewFindingDecisionRequest {
            action: taskflow_proto::ReviewFindingDecisionAction::ConfirmFix,
            opinion: "fix P2 with unit test".into(),
            expected_revision: Some(0),
            idempotency_key: Some("idem-f02-fix".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // 7. POST /remediate succeeds; prompt includes promoted F-02 opinion & F-01 dismissed section.
    let rem_ok = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{cycle_id}/remediate",
            ws.workspace_id
        ))
        .json(&serde_json::json!({ "scope": "BLOCKING_ONLY" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rem_ok.status(), StatusCode::OK);

    let prompts = st.send_turn_prompts();
    let rem_prompt = prompts
        .iter()
        .rev()
        .find(|p| p.contains("自动评审受控收口"))
        .expect("expected remediation prompt in mock agent");
    assert!(rem_prompt.contains("### [F-02][P2]"));
    assert!(rem_prompt.contains("fix P2 with unit test"));
    assert!(rem_prompt.contains("## [人工已驳回/豁免条目（勿修改）]"));
    assert!(rem_prompt.contains("keep F-01 untouched"));
    assert!(!rem_prompt.contains("### [F-01][P0]"));

    // 8. Decision writes are frozen (409) once cycle leaves AWAITING_HUMAN.
    let frozen_put = client
        .put(dec_url("F-02"))
        .json(&taskflow_proto::UpsertReviewFindingDecisionRequest {
            action: taskflow_proto::ReviewFindingDecisionAction::Dismiss,
            opinion: "too late".into(),
            expected_revision: Some(1),
            idempotency_key: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(frozen_put.status(), StatusCode::CONFLICT);
    let frozen_del = client.delete(dec_url("F-02")).send().await.unwrap();
    assert_eq!(frozen_del.status(), StatusCode::CONFLICT);

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_review_cancelled_empty_skip_repair_and_format_repair_success() {
    Box::pin(v212_e2e_review_cancelled_empty_skip_repair_and_format_repair_success_inner()).await;
}

async fn v212_e2e_review_cancelled_empty_skip_repair_and_format_repair_success_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 2).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) =
        spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-cancel-repair").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-cancel-repair",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "9".repeat(40);
    st.set_git(&sha1, "fp-cancel-repair-1", None);

    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed review cycle".into(),
            target_node_id: Some("node-v212-cancel-repair".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, main_it) = wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    st.set_git(
        &sha1,
        "fp-cancel-repair-1",
        Some(" crates/taskflow-control-mods/src/review_orchestrator.rs | 130 +++++++++++++\n 1 file changed, 130 insertions(+)\n"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &main_it.item_id,
        &main_it.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;

    // Case A: stop_reason="cancelled" must escalate directly to AwaitingHuman with ZERO format-repair dispatch.
    let _cyc_a = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev_a) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_a.item_id,
        &rev_a.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({
            "stop_reason": "cancelled",
            "review_response_text": "partial text before cancel"
        })),
        vec![],
    )
    .await;

    let ah_a = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(
        ah_a.escalation_reason
            .as_deref()
            .is_some_and(|r| r.contains("取消")),
        "expected cancellation escalation reason, got: {:?}",
        ah_a.escalation_reason
    );
    assert_eq!(
        st.executed_review_items().len(),
        1,
        "cancelled review must not trigger format-repair"
    );

    // Case B1: whitespace-only review output must escalate directly with ZERO format-repair dispatch.
    let retry_b1: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws.workspace_id, ah_a.cycle_id
        ))
        .json(&RetryReviewCycleRequest::default())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rev_b1_id = retry_b1.cycle.current_review_item_id.clone().unwrap();
    let (_, rev_b1) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    assert_eq!(rev_b1.item_id, rev_b1_id);
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_b1.item_id,
        &rev_b1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": "   \n\t  " })),
        vec![],
    )
    .await;
    let ah_b1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(ah_b1.cycle_id, ah_a.cycle_id);
    assert_eq!(
        st.executed_review_items().len(),
        2,
        "empty review output must not trigger format-repair"
    );

    // Case B2: missing structured_outcome (None) must also escalate directly with ZERO format-repair dispatch.
    let retry_b2: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws.workspace_id, ah_a.cycle_id
        ))
        .json(&RetryReviewCycleRequest::default())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rev_b2_id = retry_b2.cycle.current_review_item_id.clone().unwrap();
    let (_, rev_b2) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    assert_eq!(rev_b2.item_id, rev_b2_id);
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_b2.item_id,
        &rev_b2.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        None,
        vec![],
    )
    .await;
    let ah_b2 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(ah_b2.cycle_id, ah_a.cycle_id);
    assert_eq!(
        st.executed_review_items().len(),
        3,
        "missing outcome must not trigger format-repair"
    );

    // Case C: non-empty unparseable output triggers one format-repair reusing session_key; valid LGTM passes cycle.
    let retry_c: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/retry-review",
            ws.workspace_id, ah_a.cycle_id
        ))
        .json(&RetryReviewCycleRequest::default())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rev_c_id = retry_c.cycle.current_review_item_id.clone().unwrap();
    let (_, rev_c) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, Some("ACP_REVIEW")).await;
    assert_eq!(rev_c.item_id, rev_c_id);
    let rev_c_sk = rev_c
        .acp_driver_config()
        .and_then(|c| c.session_key)
        .expect("review item must carry session_key");
    let before_repair = st.executed_review_items().len();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_c.item_id,
        &rev_c.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": "Looks good overall, no JSON block." })),
        vec![],
    )
    .await;

    let rev_c_repair = wait_for_new_review_exec(&st, before_repair).await.item;
    let repair_cfg = rev_c_repair
        .acp_driver_config()
        .expect("repair item must carry acp config");
    assert!(repair_cfg.review_format_repair);
    assert_eq!(repair_cfg.session_key.as_deref(), Some(rev_c_sk.as_str()));

    let lgtm_text = "```taskflow-review\n{\"verdict\":\"LGTM\",\"summary\":\"clean after format repair\",\"findings\":[]}\n```";
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rev_c_repair.item_id,
        &rev_c_repair.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": lgtm_text })),
        vec![],
    )
    .await;

    let passed_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    assert_eq!(passed_cyc.cycle_id, ah_a.cycle_id);
    assert_eq!(
        get_detail(&client, &ctrl_url, &ws.workspace_id)
            .await
            .workspace
            .last_reviewed_commits
            .get("workspace")
            .map(String::as_str),
        Some(sha1.as_str())
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_awaiting_human_verdict_preserves_review_session_for_reverify_and_purges_on_pass_or_skip()
 {
    Box::pin(
        v212_e2e_awaiting_human_verdict_preserves_review_session_for_reverify_and_purges_on_pass_or_skip_inner(),
    )
    .await;
}

async fn v212_e2e_awaiting_human_verdict_preserves_review_session_for_reverify_and_purges_on_pass_or_skip_inner()
 {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, _) = start_control(tmp.path(), 2).await;
    let client = no_proxy_client();
    let (st, tunnel_guard) =
        spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-preserve-ah").await;
    let is_purged = |st: &MockAgentState, target_sk: &str| {
        st.close_sessions
            .lock()
            .unwrap()
            .iter()
            .any(|(sk, purge)| sk == target_sk && *purge)
    };
    let wait_for_purge = |st: &MockAgentState, target_sk: String| {
        let close_sessions = st.close_sessions.clone();
        async move {
            let dl = tokio::time::Instant::now() + Duration::from_secs(5);
            while tokio::time::Instant::now() < dl {
                if close_sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(sk, purge)| sk == &target_sk && *purge)
                {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            false
        }
    };

    // Subcase 1: P0 -> AwaitingHuman preserves warm review-*, manual remediate -> REVERIFYING reuses it -> LGTM purges.
    let ws1 = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-preserve-ah-pass",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "7".repeat(40);
    st.set_git(&sha1, "fp-pah-1", None);
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed p0 cycle 1".into(),
            target_node_id: Some("node-v212-preserve-ah".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, main1) = wait_for_running_item(&client, &ctrl_url, &ws1.workspace_id, None).await;
    st.set_git(
        &sha1,
        "fp-pah-1",
        Some(" crates/core/src/p0.rs | 160 ++++++++++++++\n 1 file changed, 160 insertions(+)\n"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        &main1.item_id,
        &main1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha1,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let cyc1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev1) =
        wait_for_running_item(&client, &ctrl_url, &ws1.workspace_id, Some("ACP_REVIEW")).await;
    let rev1_sk = cyc1.current_review_session_key.clone().unwrap();

    let p0_verdict = "```taskflow-review\n{\"verdict\":\"NEEDS_FIX\",\"summary\":\"p0 requires human confirm\",\"findings\":[{\"id\":\"F-01\",\"severity\":\"P0\",\"category\":\"SECURITY\",\"file\":\"crates/core/src/p0.rs\",\"line_start\":1,\"title\":\"critical p0\",\"evidence\":\"bad\",\"fix_hint\":\"fix\",\"needs_human_decision\":true}]}\n```";
    commit_item_state(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        &rev1.item_id,
        &rev1.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha1,
        Some(json!({ "review_response_text": p0_verdict })),
        vec![],
    )
    .await;
    let ah1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(
        !is_purged(&st, &rev1_sk),
        "clean AWAITING_HUMAN verdict must preserve warm review session {rev1_sk}"
    );

    let rem_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/remediate",
            ws1.workspace_id, ah1.cycle_id
        ))
        .json(&json!({ "scope": "BLOCKING_ONLY" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rem_resp.status(), StatusCode::OK);
    let _rem_cyc = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        WorkspaceReviewCycleStatus::Remediating,
    )
    .await;
    let sha2 = "8".repeat(40);
    st.set_git(
        &sha2,
        "fp-pah-2",
        Some(" crates/core/src/p0.rs | 12 ++----------\n 1 file changed, 2 insertions(+), 10 deletions(-)\n"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        &main1.item_id,
        &main1.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 2,
            "review_auto_fix": { "cycle_id": ah1.cycle_id, "round": 1 }
        })),
        vec![],
    )
    .await;
    let _reverify = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        WorkspaceReviewCycleStatus::Reverifying,
    )
    .await;
    let (_, rev2) =
        wait_for_running_item(&client, &ctrl_url, &ws1.workspace_id, Some("ACP_REVIEW")).await;
    assert_eq!(
        rev2.acp_driver_config().and_then(|c| c.session_key),
        Some(rev1_sk.clone()),
        "REVERIFYING after manual remediate must reuse preserved warm review session"
    );
    assert!(
        !is_purged(&st, &rev1_sk),
        "warm review session must remain alive until terminal verdict"
    );

    let lgtm = "```taskflow-review\n{\"verdict\":\"LGTM\",\"summary\":\"p0 resolved\",\"findings\":[]}\n```";
    commit_item_state(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        &rev2.item_id,
        &rev2.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha2,
        Some(json!({ "review_response_text": lgtm })),
        vec![],
    )
    .await;
    let _passed = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        WorkspaceReviewCycleStatus::Passed,
    )
    .await;
    assert!(
        wait_for_purge(&st, rev1_sk.clone()).await,
        "preserved review session must be purged once cycle reaches PASSED"
    );

    // Subcase 2: P0 -> AwaitingHuman preserves warm review-*, manual /skip purges it.
    let ws2 = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-preserve-ah-skip",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha3 = "a".repeat(40);
    st.set_git(&sha3, "fp-pah-3", None);
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws2.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed p0 cycle 2".into(),
            target_node_id: Some("node-v212-preserve-ah".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (_, main2) = wait_for_running_item(&client, &ctrl_url, &ws2.workspace_id, None).await;
    st.set_git(
        &sha3,
        "fp-pah-3",
        Some(" crates/core/src/p0.rs | 160 ++++++++++++++\n 1 file changed, 160 insertions(+)\n"),
    );
    commit_item_state(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        &main2.item_id,
        &main2.task_id,
        CommitReason::IdleSuspend,
        TaskItemStatus::SessionIdle,
        &sha3,
        Some(json!({ "driver": "ACP_AGENT", "turn_count": 1 })),
        vec![],
    )
    .await;
    let cyc2 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        WorkspaceReviewCycleStatus::Reviewing,
    )
    .await;
    let (_, rev_b) =
        wait_for_running_item(&client, &ctrl_url, &ws2.workspace_id, Some("ACP_REVIEW")).await;
    let rev_b_sk = cyc2.current_review_session_key.clone().unwrap();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        &rev_b.item_id,
        &rev_b.task_id,
        CommitReason::TaskOutcome,
        TaskItemStatus::Completed,
        &sha3,
        Some(json!({ "review_response_text": p0_verdict })),
        vec![],
    )
    .await;
    let ah2 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert!(
        !is_purged(&st, &rev_b_sk),
        "clean AWAITING_HUMAN verdict must preserve warm review session {rev_b_sk}"
    );
    let _: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/skip",
            ws2.workspace_id, ah2.cycle_id
        ))
        .json(&SkipReviewCycleRequest {
            reason: Some("skip after human review".into()),
            advance_baseline: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        wait_for_purge(&st, rev_b_sk.clone()).await,
        "preserved review session must be purged on manual skip"
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_node_quiesce_pause_during_remediating_rolls_back_round_and_preserves_review_session()
 {
    Box::pin(
        v212_e2e_node_quiesce_pause_during_remediating_rolls_back_round_and_preserves_review_session_inner(),
    )
    .await;
}

async fn v212_e2e_node_quiesce_pause_during_remediating_rolls_back_round_and_preserves_review_session_inner()
 {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 1).await;
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-nq").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-nq-rollback",
        AutoReviewMode::OnRisky,
        vec![],
    )
    .await;
    let sha1 = "b".repeat(40);
    st.set_git(&sha1, "fp-nq-1", None);
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed nq".into(),
            target_node_id: Some("node-v212-nq".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws_bound, main_it) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    let rem_item = repo
        .create_task_item(
            &ws.workspace_id,
            &main_it.task_id,
            taskflow_proto::CreateTaskItemRequest {
                item_id: None,
                step_index: Some(9),
                depends_on: vec![],
                name: "评审自动收口 r1".into(),
                exec_type: "ACP_REVIEW_REMEDIATE".into(),
                driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "mock-acp",
                    "session_key": "sub-nq-test",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "fix p1"
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.apply_task_item_action(
        &rem_item.item_id,
        taskflow_proto::TaskItemAction::Start,
        None,
    )
    .await
    .unwrap();
    let now_rfc = chrono::Utc::now().to_rfc3339();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-NQ-ROLLBACK".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::WorkTask,
        source_task_id: main_it.task_id.clone(),
        source_item_id: main_it.item_id.clone(),
        source_session_key: "sub-nq-test".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Remediating,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["nq rollback test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        review_target_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        dirty_fingerprint_before: Some("fp-nq-1".into()),
        current_review_item_id: None,
        current_review_session_key: Some("review-nq-rcy".into()),
        current_remediate_item_id: Some(rem_item.item_id.clone()),
        remediate_round: 1,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 0,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 1,
        initial_p2_count: 0,
        round_metrics: Vec::new(),
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws_bound.workspace.current_epoch,
        context_revision: ws_bound.workspace.context_revision,
        created_at: now_rfc.clone(),
        updated_at: now_rfc,
        finished_at: None,
    })
    .await
    .unwrap();

    // Commit NodeQuiesce state before pausing so recover_stalled_review_cycles sees NODE_QUIESCE pause.
    commit_item_state(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        &rem_item.item_id,
        &rem_item.task_id,
        CommitReason::NodeQuiesce,
        TaskItemStatus::Paused,
        &sha1,
        None,
        vec![],
    )
    .await;
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&json!({ "action": "PAUSE", "reason": "node upgrade quiesce" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let ah = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(ah.remediate_round, 0);
    assert_eq!(ah.total_auto_rounds_used, 0);
    assert!(ah.current_remediate_item_id.is_none());
    assert_eq!(
        ah.current_review_session_key.as_deref(),
        Some("review-nq-rcy")
    );
    assert!(
        ah.escalation_reason
            .as_deref()
            .is_some_and(|r| r.contains("NODE_QUIESCE")),
        "expected NODE_QUIESCE reason, got: {:?}",
        ah.escalation_reason
    );
    let rem_dl = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut rem_after = repo.get_task_item(&rem_item.item_id).await.unwrap();
    while rem_after.status != TaskItemStatus::Skipped && tokio::time::Instant::now() < rem_dl {
        tokio::time::sleep(Duration::from_millis(25)).await;
        rem_after = repo.get_task_item(&rem_item.item_id).await.unwrap();
    }
    assert_eq!(rem_after.status, TaskItemStatus::Skipped);
    assert!(
        !st.close_sessions
            .lock()
            .unwrap()
            .iter()
            .any(|(sk, purge)| sk == "review-nq-rcy" && *purge),
        "NODE_QUIESCE pause during Remediating must preserve warm review session"
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_stale_node_quiesce_rejected_and_multiturn_session_idle_no_rollback() {
    Box::pin(v212_e2e_stale_node_quiesce_rejected_and_multiturn_session_idle_no_rollback_inner())
        .await;
}

async fn v212_e2e_stale_node_quiesce_rejected_and_multiturn_session_idle_no_rollback_inner() {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 2).await;
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-nq-f02").await;
    let wait_for_purge = |st: &MockAgentState, expected_sk: String| {
        let close_sessions = st.close_sessions.clone();
        async move {
            let dl = tokio::time::Instant::now() + Duration::from_secs(5);
            while tokio::time::Instant::now() < dl {
                if close_sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(sk, purge)| sk == &expected_sk && *purge)
                {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            false
        }
    };

    // Subcase 1: Stale NODE_QUIESCE committed strictly before cycle.updated_at MUST NOT be treated
    // as a NODE_QUIESCE pause — regular PAUSE must purge the review session and keep non-rolled-back round.
    let ws1 = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-stale-nq",
        AutoReviewMode::Off,
        vec![],
    )
    .await;
    let sha1 = "c".repeat(40);
    st.set_git(&sha1, "fp-stale-nq", None);
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed stale nq".into(),
            target_node_id: Some("node-v212-nq-f02".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws1_bound, main1) =
        wait_for_running_item(&client, &ctrl_url, &ws1.workspace_id, None).await;
    let rem1 = repo
        .create_task_item(
            &ws1.workspace_id,
            &main1.task_id,
            taskflow_proto::CreateTaskItemRequest {
                item_id: None,
                step_index: Some(9),
                depends_on: vec![],
                name: "评审自动收口 r1".into(),
                exec_type: "ACP_REVIEW_REMEDIATE".into(),
                driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "mock-acp",
                    "session_key": "sub-stale-nq",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "fix p1"
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.apply_task_item_action(&rem1.item_id, taskflow_proto::TaskItemAction::Start, None)
        .await
        .unwrap();
    // Commit an older NODE_QUIESCE state before creating the cycle with a strictly newer updated_at.
    commit_item_state(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        &rem1.item_id,
        &rem1.task_id,
        CommitReason::NodeQuiesce,
        TaskItemStatus::Paused,
        &sha1,
        None,
        vec![],
    )
    .await;
    let future_rfc = (chrono::Utc::now() + chrono::Duration::seconds(10)).to_rfc3339();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-STALE-NQ".into(),
        workspace_id: ws1.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::WorkTask,
        source_task_id: main1.task_id.clone(),
        source_item_id: main1.item_id.clone(),
        source_session_key: "sub-stale-nq".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Remediating,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["stale nq test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        review_target_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        dirty_fingerprint_before: Some("fp-stale-nq".into()),
        current_review_item_id: None,
        current_review_session_key: Some("review-stale-nq".into()),
        current_remediate_item_id: Some(rem1.item_id.clone()),
        remediate_round: 1,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 0,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 1,
        initial_p2_count: 0,
        round_metrics: Vec::new(),
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws1_bound.workspace.current_epoch,
        context_revision: ws1_bound.workspace.context_revision,
        created_at: future_rfc.clone(),
        updated_at: future_rfc,
        finished_at: None,
    })
    .await
    .unwrap();
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws1.workspace_id
        ))
        .json(&json!({ "action": "PAUSE", "reason": "manual pause after stale quiesce" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let ah1 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws1.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(ah1.cycle_id, "RCY-STALE-NQ");
    assert_eq!(ah1.remediate_round, 1);
    assert_eq!(ah1.total_auto_rounds_used, 1);
    assert!(
        ah1.escalation_reason
            .as_deref()
            .is_some_and(|r| !r.contains("NODE_QUIESCE")),
        "stale NODE_QUIESCE must not trigger quiesce pause path, got: {:?}",
        ah1.escalation_reason
    );
    assert!(
        wait_for_purge(&st, "review-stale-nq".into()).await,
        "stale NODE_QUIESCE must allow regular PAUSE to purge warm review session"
    );

    // Subcase 2: ConsoleMultiturn remediation already settled to SessionIdle with matching
    // review_auto_fix metadata + fresh NODE_QUIESCE pause -> preserve review session AND do NOT
    // roll back remediate_round / total_auto_rounds_used, nor skip the persistent multiturn item.
    let ws2 = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-mt-nq-completed",
        AutoReviewMode::Off,
        vec![],
    )
    .await;
    let sha2 = "d".repeat(40);
    st.set_git(&sha2, "fp-mt-nq", None);
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws2.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed multiturn nq".into(),
            target_node_id: Some("node-v212-nq-f02".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws2_bound, main2) =
        wait_for_running_item(&client, &ctrl_url, &ws2.workspace_id, None).await;
    assert!(main2.is_multiturn_acp());
    let now_rfc2 = chrono::Utc::now().to_rfc3339();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-MT-NQ".into(),
        workspace_id: ws2.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: main2.task_id.clone(),
        source_item_id: main2.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Remediating,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["multiturn nq completed test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), sha2.clone())]),
        review_target_commits: BTreeMap::from([("workspace".to_string(), sha2.clone())]),
        dirty_fingerprint_before: Some("fp-mt-nq".into()),
        current_review_item_id: None,
        current_review_session_key: Some("review-mt-nq".into()),
        current_remediate_item_id: Some(main2.item_id.clone()),
        remediate_round: 1,
        max_remediate_rounds: 2,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 1,
        initial_p2_count: 0,
        round_metrics: Vec::new(),
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws2_bound.workspace.current_epoch,
        context_revision: ws2_bound.workspace.context_revision,
        created_at: now_rfc2.clone(),
        updated_at: now_rfc2,
        finished_at: None,
    })
    .await
    .unwrap();
    commit_item_state(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        &main2.item_id,
        &main2.task_id,
        CommitReason::NodeQuiesce,
        TaskItemStatus::SessionIdle,
        &sha2,
        Some(json!({
            "driver": "ACP_AGENT",
            "turn_count": 1,
            "review_auto_fix": {
                "cycle_id": "RCY-MT-NQ",
                "round": 1,
                "max_rounds": 2
            }
        })),
        vec![],
    )
    .await;
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws2.workspace_id
        ))
        .json(&json!({ "action": "PAUSE", "reason": "node upgrade quiesce after idle" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let ah2 = wait_for_cycle_status(
        &client,
        &ctrl_url,
        &ws2.workspace_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
    )
    .await;
    assert_eq!(ah2.cycle_id, "RCY-MT-NQ");
    assert_eq!(ah2.remediate_round, 1);
    assert_eq!(ah2.total_auto_rounds_used, 1);
    assert_eq!(
        ah2.current_review_session_key.as_deref(),
        Some("review-mt-nq")
    );
    assert!(
        ah2.escalation_reason
            .as_deref()
            .is_some_and(|r| r.contains("NODE_QUIESCE")),
        "expected fresh NODE_QUIESCE reason, got: {:?}",
        ah2.escalation_reason
    );
    let main2_after = repo.get_task_item(&main2.item_id).await.unwrap();
    assert_eq!(main2_after.status, TaskItemStatus::SessionIdle);
    assert!(
        !st.close_sessions
            .lock()
            .unwrap()
            .iter()
            .any(|(sk, purge)| sk == "review-mt-nq" && *purge),
        "fresh NODE_QUIESCE pause must preserve warm review session for completed multiturn remediation"
    );

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v212_e2e_controlled_subsession_turn_guardrail_blocks_ordinary_turns_and_allows_review_supplement()
 {
    Box::pin(
        v212_e2e_controlled_subsession_turn_guardrail_blocks_ordinary_turns_and_allows_review_supplement_inner(),
    )
    .await;
}

async fn v212_e2e_controlled_subsession_turn_guardrail_blocks_ordinary_turns_and_allows_review_supplement_inner()
 {
    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url, db_url) = start_control(tmp.path(), 1).await;
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let client = no_proxy_client();
    let (st, tunnel_guard) = spawn_mock_agent_tunnel(&client, &ctrl_url, "node-v212-1a").await;

    let ws = create_ws_with_override(
        &client,
        &ctrl_url,
        "v212-1a-guardrail",
        AutoReviewMode::Off,
        vec![],
    )
    .await;
    let sha1 = "e".repeat(40);
    st.set_git(&sha1, "fp-1a-1", None);

    // Seed workspace binding with a main turn.
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "seed main 1a".into(),
            target_node_id: Some("node-v212-1a".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws_bound, _main_it) =
        wait_for_running_item(&client, &ctrl_url, &ws.workspace_id, None).await;
    let orch_tok = repo.derive_orchestrator_token(&ws.workspace_id);

    // 1. Read-only review-* session must always reject ordinary turns with 409.
    let rev_st = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "direct msg to review session".into(),
            session_key: Some("review-abc123".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(rev_st, StatusCode::CONFLICT);

    // 2. Create a real managed controlled sub-* subsession (standby, not yet destroyed).
    let created: taskflow_proto::CreateManagedSubsessionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/subsessions",
            ws.workspace_id
        ))
        .bearer_auth(&orch_tok)
        .json(&taskflow_proto::CreateManagedSubsessionRequest {
            title: "Controlled Slice 1A".into(),
            goal: "Verify 1A turn guardrail".into(),
            prompt: "Inspect controlled boundary".into(),
            context_brief: Some("# Brief".into()),
            context_files: vec![],
            agent_profile: Some("agy".into()),
            model: None,
            thought_level: None,
            permission_mode: None,
            trigger_immediately: Some(false),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let sub_sk = created.subsession.session_key.clone();
    let sub_item_id = created.subsession.item_id.clone();

    // Without a matching blocking review cycle, ordinary queue & append turns MUST be 409.
    let q_st = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "sneak turn into queue".into(),
            session_key: Some(sub_sk.clone()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(q_st, StatusCode::CONFLICT);

    let app_st = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "sneak append into active".into(),
            session_key: Some(sub_sk.clone()),
            append_if_active: true,
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(app_st, StatusCode::CONFLICT);

    // Direct /input SendTurn and AppendTurn against a controlled sub-* MUST also return 409.
    let input_send_st = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: ws_bound.workspace.current_epoch,
            idempotency_key: "bad-input-send-sub-1a".into(),
            payload: WorkspaceInputPayload::SendTurn {
                session_key: sub_sk.clone(),
                item_id: Some(sub_item_id.clone()),
                prompt: "bypass via /input SendTurn".into(),
                model: None,
                thought_level: None,
                attachments: vec![],
                system_context: None,
                turn_id: None,
                guard_auto_fix: None,
                review_auto_fix: None,
            },
        })
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(input_send_st, StatusCode::CONFLICT);

    let input_append_st = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: ws_bound.workspace.current_epoch,
            idempotency_key: "bad-input-append-sub-1a".into(),
            payload: WorkspaceInputPayload::AppendTurn {
                session_key: sub_sk.clone(),
                item_id: Some(sub_item_id.clone()),
                prompt: "bypass via /input AppendTurn".into(),
                attachments: vec![],
                turn_id: None,
                allow_review_context: false,
                review_cycle_id: None,
            },
        })
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(input_append_st, StatusCode::CONFLICT);

    // 3. Seed blocking AWAITING_HUMAN review owned by this controlled subsession.
    let sub_it = repo.get_task_item(&sub_item_id).await.unwrap();
    let now_rfc = chrono::Utc::now().to_rfc3339();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-1A-SUB".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::WorkTask,
        source_task_id: sub_it.task_id.clone(),
        source_item_id: sub_it.item_id.clone(),
        source_session_key: sub_sk.clone(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::AwaitingHuman,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["1A review supplement test".into()],
        review_base_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        review_target_commits: BTreeMap::from([("workspace".to_string(), sha1.clone())]),
        dirty_fingerprint_before: Some("fp-1a-1".into()),
        current_review_item_id: None,
        current_review_session_key: Some("review-1a-rcy".into()),
        current_remediate_item_id: None,
        remediate_round: 1,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 0,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 1,
        initial_p2_count: 0,
        round_metrics: Vec::new(),
        findings: vec![],
        escalation_reason: Some("awaiting human".into()),
        last_summary: None,
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws_bound.workspace.current_epoch,
        context_revision: ws_bound.workspace.context_revision,
        created_at: now_rfc.clone(),
        updated_at: now_rfc,
        finished_at: None,
    })
    .await
    .unwrap();

    // Ordinary non-append turn MUST still be rejected with 409.
    let ordinary_st = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "ordinary turn during review".into(),
            session_key: Some(sub_sk.clone()),
            append_if_active: false,
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(ordinary_st, StatusCode::CONFLICT);

    // Review supplement (`append_if_active: true`) MUST succeed with APPENDED_REVIEW_NOTE.
    let ok_resp: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "supplemental review constraint".into(),
            session_key: Some(sub_sk.clone()),
            append_if_active: true,
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ok_resp.dispatched_action, "APPENDED_REVIEW_NOTE");

    tunnel_guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}
