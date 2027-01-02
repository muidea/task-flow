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
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use taskflow_agent_mods::agent_tunnel_client::{AgentTunnelClientConfig, run_tunnel_client_loop};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    ActivateWorkspaceRequest, ActivateWorkspaceResponse, AgentWorkspaceActionRequest,
    AgentWorkspaceActionResponse, CommitReason, CommitWorkspaceStateRequest, CreateTaskItemRequest,
    CreateWorkTaskRequest, CreateWorkspaceRequest, DeleteWorkspaceQueuedTurnResponse,
    ExecuteWorkspaceItemRequest, ExecutionDriverMode, GitRepoSource, HostedWorkspaceSnapshot,
    ListWorkspaceQueuedTurnsResponse, NodeConnectionMode, NodeHealthStatus, NodeHeartbeatRequest,
    PromoteWorkspaceQueuedTurnResponse, ReportWorkspaceStatusRequest, SubmitWorkspaceTurnRequest,
    SubmitWorkspaceTurnResponse, TaskItem, TaskItemStatus, TaskPriority, WorkTask, WorkerNodeView,
    WorkspaceAction, WorkspaceActionRequest, WorkspaceDetailResponse, WorkspaceInputAck,
    WorkspaceInputCommand, WorkspaceInputPayload, WorkspaceQueuedTurnStatus,
    WorkspaceRetentionPolicy, WorkspaceStatus,
};
use taskflow_storage::StorageFactory;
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

async fn start_control(root: &Path) -> (ApplicationHandle, String) {
    start_control_with_scan_interval(root, 2).await
}

async fn start_control_with_scan_interval(
    root: &Path,
    scan_interval_secs: u64,
) -> (ApplicationHandle, String) {
    let db_path = root.join("control.db");
    let git_dir = root.join("git-repos");
    let upd_cache = root.join("updates/cache");
    let upd_backup = root.join("updates/backup");
    let upd_state = root.join("updates/state");
    std::fs::create_dir_all(&git_dir).unwrap();
    std::fs::create_dir_all(&upd_cache).unwrap();
    std::fs::create_dir_all(&upd_backup).unwrap();
    std::fs::create_dir_all(&upd_state).unwrap();

    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-queued-turns-e2e"

[initiators.storage]
enabled = true
[initiators.storage.config]
database_url = "sqlite://{}"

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
        toml_path(&db_path),
        toml_path(&git_dir),
        scan_interval_secs,
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-queued-turns-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-queued-turns-e2e");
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
    (handle, format!("http://{addr}"))
}

#[derive(Clone, Default)]
struct MockAgentRecorder {
    events: Arc<Mutex<Vec<(String, String)>>>,
    interrupts: Arc<Mutex<Vec<Option<String>>>>,
    busy_once_execute: Arc<Mutex<bool>>,
    execute_delay_ms: Arc<Mutex<u64>>,
}

impl MockAgentRecorder {
    fn prompts(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k != "append_turn")
            .map(|(_, p)| p.clone())
            .collect()
    }

    fn append_prompts(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k == "append_turn")
            .map(|(_, p)| p.clone())
            .collect()
    }

    fn interrupt_count(&self) -> usize {
        self.interrupts.lock().unwrap().len()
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

async fn spawn_mock_acp_agent_tunnel(
    client: &reqwest::Client,
    ctrl_url: &str,
    node_id: &str,
) -> (MockAgentRecorder, MockTunnelGuard) {
    spawn_mock_acp_agent_tunnel_with_tags(client, ctrl_url, node_id, &["Process", "acp:agy"]).await
}

async fn spawn_mock_acp_agent_tunnel_with_tags(
    client: &reqwest::Client,
    ctrl_url: &str,
    node_id: &str,
    capability_tags: &[&str],
) -> (MockAgentRecorder, MockTunnelGuard) {
    let rec = MockAgentRecorder::default();
    let rt_node_id = node_id.to_string();

    async fn handle_activate(
        AxumState(rec): AxumState<MockAgentRecorder>,
        Json(req): Json<ActivateWorkspaceRequest>,
    ) -> Json<ActivateWorkspaceResponse> {
        if let Some(ref item) = req.runtime_spec.active_item
            && let Some(cfg) = item.acp_driver_config()
        {
            rec.events
                .lock()
                .unwrap()
                .push(("activate".to_string(), cfg.prompt));
        }
        let initial_status = if req.runtime_spec.active_item.is_some() {
            WorkspaceStatus::Active
        } else {
            WorkspaceStatus::Idle
        };
        Json(ActivateWorkspaceResponse {
            workspace_id: req.workspace_id,
            epoch: req.new_epoch,
            git_branch: req.source_branch.unwrap_or_else(|| "main".to_string()),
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
            commit_sha: Some("deadbeef".to_string()),
            context_digest_sha256: None,
        })
    }

    async fn handle_execute(
        AxumState(rec): AxumState<MockAgentRecorder>,
        AxumPath(_ws_id): AxumPath<String>,
        Json(req): Json<ExecuteWorkspaceItemRequest>,
    ) -> (StatusCode, Json<Value>) {
        let delay = *rec.execute_delay_ms.lock().unwrap();
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        let prompt = req
            .item
            .acp_driver_config()
            .map(|c| c.prompt)
            .unwrap_or_else(|| req.item.exec_command.clone());
        if prompt.contains("[SIM_400]") {
            return (
                StatusCode::BAD_REQUEST,
                Json(
                    json!({ "error": { "code": "INVALID_REQUEST", "message": "simulated permanent 400" } }),
                ),
            );
        }
        {
            let mut flag = rec.busy_once_execute.lock().unwrap();
            if *flag {
                *flag = false;
                return (
                    StatusCode::CONFLICT,
                    Json(
                        json!({ "error": { "code": "CONFLICT", "message": "workspace already has a turn running" } }),
                    ),
                );
            }
        }
        rec.events
            .lock()
            .unwrap()
            .push(("execute".to_string(), prompt));
        (StatusCode::ACCEPTED, Json(json!({ "accepted": true })))
    }

    async fn handle_input(
        AxumState(rec): AxumState<MockAgentRecorder>,
        AxumPath(_ws_id): AxumPath<String>,
        Json(cmd): Json<WorkspaceInputCommand>,
    ) -> (StatusCode, Json<Value>) {
        match cmd.payload {
            WorkspaceInputPayload::SendTurn { prompt, .. } => {
                if prompt.contains("[SIM_400]") {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(
                            json!({ "error": { "code": "INVALID_REQUEST", "message": "simulated permanent 400" } }),
                        ),
                    );
                }
                let deduplicated = prompt.contains("[SIM_DEDUP]");
                if !deduplicated {
                    rec.events
                        .lock()
                        .unwrap()
                        .push(("send_turn".to_string(), prompt));
                }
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
            WorkspaceInputPayload::AppendTurn {
                session_key,
                prompt,
                ..
            } => {
                if prompt.contains("[SIM_APPEND_500]") {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(
                            json!({ "code": "ERR_INTERNAL", "message": "simulated agent 500 during append" }),
                        ),
                    );
                }
                if prompt.contains("[SIM_NO_APPEND]") {
                    return (
                        StatusCode::CONFLICT,
                        Json(
                            json!({ "code": "ERR_CONFLICT", "message": "conflict: ACP agent does not support mid-turn append" }),
                        ),
                    );
                }
                rec.events
                    .lock()
                    .unwrap()
                    .push(("append_turn".to_string(), format!("{session_key}:{prompt}")));
                (
                    StatusCode::OK,
                    Json(
                        serde_json::to_value(WorkspaceInputAck {
                            accepted: true,
                            deduplicated: false,
                            epoch: cmd.expected_epoch,
                            created_item_ids: Vec::new(),
                        })
                        .unwrap(),
                    ),
                )
            }
            WorkspaceInputPayload::Interrupt { item_id } => {
                rec.interrupts.lock().unwrap().push(item_id);
                (
                    StatusCode::OK,
                    Json(
                        serde_json::to_value(WorkspaceInputAck {
                            accepted: true,
                            deduplicated: false,
                            epoch: cmd.expected_epoch,
                            created_item_ids: Vec::new(),
                        })
                        .unwrap(),
                    ),
                )
            }
            _ => (
                StatusCode::OK,
                Json(
                    serde_json::to_value(WorkspaceInputAck {
                        accepted: true,
                        deduplicated: false,
                        epoch: cmd.expected_epoch,
                        created_item_ids: Vec::new(),
                    })
                    .unwrap(),
                ),
            ),
        }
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
                last_activity_at: "2026-12-15T10:00:00Z".to_string(),
            })
        }
    };

    let app = Router::new()
        .route("/agent/v1/workspaces/activate", post(handle_activate))
        .route("/agent/v1/workspaces/{ws_id}/action", post(handle_action))
        .route(
            "/agent/v1/workspaces/{ws_id}/items/execute",
            post(handle_execute),
        )
        .route("/agent/v1/workspaces/{ws_id}/input", post(handle_input))
        .route("/agent/v1/workspaces/{ws_id}/runtime", get(handle_runtime))
        .with_state(rec.clone());

    client
        .post(format!("{ctrl_url}/api/v1/nodes"))
        .json(&json!({
            "node_id": node_id,
            "name": "Mock ACP Tunnel",
            "endpoint": format!("tunnel://{node_id}"),
            "zone": "AZ-1",
            "capability_tags": capability_tags,
            "max_slots": 4,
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
                rec,
                MockTunnelGuard {
                    cancel,
                    task: Some(task),
                },
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("mock tunnel agent {node_id} did not connect tunnel in time");
}

async fn commit_active_item_session_idle(client: &reqwest::Client, ctrl_url: &str, ws_id: &str) {
    let detail: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws = detail.workspace;
    let active_item = detail
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .expect("expected Running item to complete");
    client
        .post(format!("{ctrl_url}/internal/v1/workspaces/{ws_id}/states"))
        .json(&CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: ws.context_revision + 1,
            instance_token: ws.instance_token.clone().unwrap_or_default(),
            git_branch: "main".to_string(),
            git_commit_sha: "a".repeat(40),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(active_item.task_id.clone()),
            trigger_item_id: Some(active_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: ws.assigned_node_id.clone(),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: ws.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: Vec::new(),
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
}

async fn wait_for_item_running(client: &reqwest::Client, ctrl_url: &str, ws_id: &str) {
    for _ in 0..80 {
        let detail: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if detail
            .items
            .iter()
            .any(|it| it.status == TaskItemStatus::Running)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for Running item in workspace {ws_id}");
}

async fn wait_for_prompt_count(rec: &MockAgentRecorder, expected_len: usize) -> Vec<String> {
    for _ in 0..80 {
        let p = rec.prompts();
        if p.len() >= expected_len {
            return p;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for {expected_len} executed prompts; got {:?}",
        rec.prompts()
    );
}

async fn bind_workspace_idle_on_node(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
    target_node_id: &str,
    reason: &str,
) {
    client
        .post(format!("{ctrl_url}/api/v1/workspaces/{ws_id}/migrate"))
        .json(&json!({
            "target_node_id": target_node_id,
            "mode": "LIVE_CHECKPOINT",
            "operator": "qa",
            "reason": reason,
            "force_takeover": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let mut last_status = None;
    let mut last_node = None;
    for _ in 0..160 {
        let detail: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if detail.workspace.status == WorkspaceStatus::Idle
            && detail.workspace.assigned_node_id.as_deref() == Some(target_node_id)
        {
            return;
        }
        last_status = Some(detail.workspace.status);
        last_node = detail.workspace.assigned_node_id;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for workspace {ws_id} Idle on node {target_node_id}; last_status={last_status:?}, last_node={last_node:?}"
    );
}

async fn wait_for_prompt_contains(rec: &MockAgentRecorder, needle: &str) -> Vec<String> {
    for _ in 0..160 {
        let p = rec.prompts();
        if p.iter().any(|s| s == needle) {
            return p;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for prompt {needle:?}; got {:?}",
        rec.prompts()
    );
}

#[tokio::test]
async fn queued_turns_persist_and_auto_drain_fifo_after_turn_completes() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-q1").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Queued Turns FIFO E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify persisted queue drain".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    // Launch Turn 1 directly (auto-binds & activates on mock tunnel node)
    let t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "turn-1".into(),
            target_node_id: Some("node-q1".into()),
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
    assert_ne!(t1.dispatched_action, "QUEUED");
    wait_for_prompt_count(&rec, 1).await;
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;

    // Submit Q1 & Q2 while Turn 1 is Running
    let r1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "queued-1".into(),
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
    assert_eq!(r1.dispatched_action, "QUEUED");

    let r2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "queued-2".into(),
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
    assert_eq!(r2.dispatched_action, "QUEUED");

    // Verify persisted queue visible on both detail and /queued-turns
    let detail: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        detail
            .queued_turns
            .iter()
            .map(|q| q.prompt.as_str())
            .collect::<Vec<_>>(),
        vec!["queued-1", "queued-2"]
    );
    let list_resp: ListWorkspaceQueuedTurnsResponse = client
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
    assert_eq!(list_resp.queued_turns.len(), 2);

    // Complete Turn 1 -> Control automatically drains queued-1
    commit_active_item_session_idle(&client, &ctrl_url, &ws.workspace_id).await;
    let prompts = wait_for_prompt_count(&rec, 2).await;
    assert_eq!(prompts, vec!["turn-1", "queued-1"]);

    // Wait for Q1 record deletion and confirm only queued-2 remains
    let mut saw_q2_only = false;
    for _ in 0..80 {
        let cur: ListWorkspaceQueuedTurnsResponse = client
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
        if cur.queued_turns.len() == 1 && cur.queued_turns[0].prompt == "queued-2" {
            saw_q2_only = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_q2_only,
        "timed out waiting for Q1 record deletion leaving queued-2"
    );

    // Complete Q1 -> Control automatically drains queued-2
    commit_active_item_session_idle(&client, &ctrl_url, &ws.workspace_id).await;
    let prompts = wait_for_prompt_count(&rec, 3).await;
    assert_eq!(prompts, vec!["turn-1", "queued-1", "queued-2"]);

    let mut drained_all = false;
    for _ in 0..80 {
        let cur: ListWorkspaceQueuedTurnsResponse = client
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
        if cur.queued_turns.is_empty() {
            drained_all = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(drained_all, "timed out waiting for queued-2 deletion");
    let final_q: ListWorkspaceQueuedTurnsResponse = client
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
    assert!(final_q.queued_turns.is_empty());

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_promote_delete_legacy_409_and_paused_guard() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-q2").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Queued Turns Controls E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify promote delete pause".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "turn-1".into(),
            target_node_id: Some("node-q2".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_prompt_count(&rec, 1).await;
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;

    // Legacy queue_if_busy: false must still return 409 Conflict when busy
    let conflict_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "no-queue".into(),
            queue_if_busy: false,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(conflict_resp.status(), reqwest::StatusCode::CONFLICT);

    // Enqueue q1, q2, q3
    let q1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "q1".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let q2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "q2".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let q3: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "q3".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let q1_id = q1.queued_turn.unwrap().queue_id;
    let _q2_id = q2.queued_turn.unwrap().queue_id;
    let q3_id = q3.queued_turn.unwrap().queue_id;

    // Promote q3 without interrupting active turn -> moves ahead of q1
    let promote_resp: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q3_id}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "interrupt_active": false }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        promote_resp
            .queued_turns
            .iter()
            .map(|q| q.prompt.as_str())
            .collect::<Vec<_>>(),
        vec!["q3", "q1", "q2"]
    );

    // Delete q1 -> leaves [q3, q2]
    let del_resp: DeleteWorkspaceQueuedTurnResponse = client
        .delete(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q1_id}",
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
    assert!(del_resp.deleted);
    assert_eq!(
        del_resp
            .queued_turns
            .iter()
            .map(|q| q.prompt.as_str())
            .collect::<Vec<_>>(),
        vec!["q3", "q2"]
    );

    // Pause workspace: must retain [q3, q2] without auto-draining until Resume
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("pause before draining queue".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Give scheduler a full periodic scan cycle (> scan_interval_secs = 2s) to prove Paused does not auto-drain
    tokio::time::sleep(Duration::from_millis(2300)).await;
    assert_eq!(rec.prompts(), vec!["turn-1"]);
    let paused_q: ListWorkspaceQueuedTurnsResponse = client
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
    assert_eq!(paused_q.queued_turns.len(), 2);

    // Resume workspace -> Control immediately drains q3 first
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Resume,
            expected_version: None,
            reason: Some("resume queue".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let prompts = wait_for_prompt_count(&rec, 2).await;
    assert_eq!(prompts, vec!["turn-1", "q3"]);

    // Wait for q3 RUNNING and commit it -> q2 must drain automatically right after q3!
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;
    commit_active_item_session_idle(&client, &ctrl_url, &ws.workspace_id).await;
    let prompts = wait_for_prompt_count(&rec, 3).await;
    assert_eq!(prompts, vec!["turn-1", "q3", "q2"]);

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_e2e_hardening_covers_dedup_concurrency_pty_completion_promote_poison_and_target_node()
 {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec1, guard1) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-h1").await;
    let (rec2, guard2) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-h2").await;

    let create_ws = |name: &str| CreateWorkspaceRequest {
        default_acp_profile: None,
        acp_llm_endpoint_resource_id: None,
        acp_llm_extra_endpoint_resource_ids: vec![],
        workspace_id: None,
        name: name.into(),
        owner_group: "qa".into(),
        common_goal: "e2e hardening".into(),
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
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        governance_bindings: vec![],
        auto_review_override: None,
    };

    // --- Part A: P1-3 Promote default interrupt_active=false + explicit interrupt_active=true + P0-1 deduplicated + P1-8 permanent 400 poison ---
    let ws_a: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&create_ws("Hardening A"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Start turn-1 on node-h1
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_a.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "base-turn".into(),
            target_node_id: Some("node-h1".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_prompt_count(&rec1, 1).await;
    wait_for_item_running(&client, &ctrl_url, &ws_a.workspace_id).await;

    // P1-10: Cross-node target_node_id rejected with 409 when busy on node-h1
    let cross_node = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_a.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "wrong-node".into(),
            target_node_id: Some("node-h2".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(cross_node.status(), reqwest::StatusCode::CONFLICT);

    // Enqueue dedup item, permanent 400 poison item, valid item, and promote target
    for p in [
        "[SIM_DEDUP]",
        "[SIM_400] poison",
        "valid-after-poison",
        "promote-target",
    ] {
        client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/turns",
                ws_a.workspace_id
            ))
            .json(&SubmitWorkspaceTurnRequest {
                prompt: p.into(),
                queue_if_busy: true,
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }

    let q_list: ListWorkspaceQueuedTurnsResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns",
            ws_a.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let promote_qid = q_list
        .queued_turns
        .iter()
        .find(|q| q.prompt == "promote-target")
        .unwrap()
        .queue_id
        .clone();

    // P1-3: Empty body and {} must NOT trigger Agent Interrupt
    let p_empty: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{promote_qid}/promote",
            ws_a.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p_empty.action, "PROMOTED");
    assert_eq!(rec1.interrupt_count(), 0);

    let p_braces: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{promote_qid}/promote",
            ws_a.workspace_id
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p_braces.action, "PROMOTED");
    assert_eq!(rec1.interrupt_count(), 0);

    // Explicit interrupt_active=true DOES send Interrupt
    let p_int: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{promote_qid}/promote",
            ws_a.workspace_id
        ))
        .json(&json!({ "interrupt_active": true }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p_int.action, "PROMOTED_AND_INTERRUPTED");
    assert_eq!(rec1.interrupt_count(), 1);

    // Delete promote-target to keep remaining queue clean: [[SIM_DEDUP], [SIM_400] poison, valid-after-poison]
    client
        .delete(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{promote_qid}",
            ws_a.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Complete base-turn to SESSION_IDLE -> Control dispatches [SIM_DEDUP] (ignored & cleaned),
    // hits [SIM_400] poison (marked FAILED), and automatically advances to dispatch "valid-after-poison"!
    commit_active_item_session_idle(&client, &ctrl_url, &ws_a.workspace_id).await;
    let prompts = wait_for_prompt_count(&rec1, 2).await;
    assert_eq!(prompts, vec!["base-turn", "valid-after-poison"]);

    let mut saw_failed_poison = false;
    for _ in 0..80 {
        let cur: ListWorkspaceQueuedTurnsResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/queued-turns",
                ws_a.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if cur.queued_turns.len() == 1
            && cur.queued_turns[0].prompt == "[SIM_400] poison"
            && cur.queued_turns[0].status == WorkspaceQueuedTurnStatus::Failed
        {
            saw_failed_poison = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_failed_poison,
        "expected permanent 400 turn to be marked FAILED while valid-after-poison advanced"
    );

    // --- Part B: P0-2 Concurrent POST /turns on idle workspace loses neither turn ---
    let ws_b: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&create_ws("Hardening B Concurrent"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_b.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "b-init".into(),
            target_node_id: Some("node-h2".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_item_running(&client, &ctrl_url, &ws_b.workspace_id).await;
    commit_active_item_session_idle(&client, &ctrl_url, &ws_b.workspace_id).await;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}",
                ws_b.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Idle {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let c1 = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_b.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "concurrent-1".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send();
    let c2 = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_b.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "concurrent-2".into(),
            queue_if_busy: true,
            ..Default::default()
        })
        .send();
    let (r1, r2) = tokio::join!(c1, c2);
    let r1: SubmitWorkspaceTurnResponse = r1
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let r2: SubmitWorkspaceTurnResponse = r2
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let actions = [r1.dispatched_action.as_str(), r2.dispatched_action.as_str()];
    assert!(actions.contains(&"SEND_TURN") || actions.contains(&"DISPATCH_ITEM"));
    assert!(actions.contains(&"QUEUED"));

    // --- Part C: P0-4 PTY completion keeps workspace IDLE and drains queued ACP turn; Unbound respects target_node_id ---
    let ws_c: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&create_ws("Hardening C PTY + Queue"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    // Bind ws_c before creating _i_c so AutoScheduler cannot race with POST /migrate on UNBOUND.
    bind_workspace_idle_on_node(
        &client,
        &ctrl_url,
        &ws_c.workspace_id,
        "node-h1",
        "bind for pty",
    )
    .await;
    let t_c: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws_c.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: None,
            name: "PTY Task".into(),
            goal_description: "test pty completion with queue".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _i_c: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws_c.workspace_id, t_c.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: None,
            name: "PTY Step".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: Some(json!({})),
            exec_command: "echo done".into(),
            resumable: false,
            depends_on: Vec::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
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
    wait_for_item_running(&client, &ctrl_url, &ws_c.workspace_id).await;

    // Enqueue ACP turn while PTY is Running
    let q_c: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_c.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "after-pty-completed".into(),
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
    assert_eq!(q_c.dispatched_action, "QUEUED");

    // Complete PTY task item -> workspace MUST NOT become Completed; it must stay Active/Idle and drain queued ACP turn onto node-h1!
    let detail_c: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_c.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pty_item = detail_c
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws_c.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: detail_c.workspace.current_epoch,
            context_revision: detail_c.workspace.context_revision + 1,
            instance_token: detail_c.workspace.instance_token.unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: "a".repeat(40),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(pty_item.task_id.clone()),
            trigger_item_id: Some(pty_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: detail_c.workspace.assigned_node_id,
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: detail_c.workspace.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: Vec::new(),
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

    let prompts_h1 = wait_for_prompt_contains(&rec1, "after-pty-completed").await;
    assert!(prompts_h1.iter().any(|p| p == "after-pty-completed"));

    // --- Part D: P1-10 Unbound workspace target_node_id schedules explicitly to node-h2 (rec2) ---
    let ws_d: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&create_ws("Hardening D TargetNode"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let base_rec2_count = rec2.prompts().len();
    let d_resp: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_d.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "pin-to-node-h2".into(),
            target_node_id: Some("node-h2".into()),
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
    assert_ne!(d_resp.dispatched_action, "QUEUED");
    let prompts_h2 = wait_for_prompt_count(&rec2, base_rec2_count + 1).await;
    assert!(prompts_h2.iter().any(|p| p == "pin-to-node-h2"));
    let d_detail: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_d.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        d_detail.workspace.assigned_node_id.as_deref(),
        Some("node-h2")
    );

    guard1.shutdown().await;
    guard2.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_e2e_append_active_delivery_and_graceful_fallback_without_interrupt() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec1, guard1) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-app1").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Append Active E2E".into(),
            owner_group: "qa".into(),
            common_goal: "mid-turn append e2e".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    // Start base running turn on main session
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "base-running-turn".into(),
            session_key: Some("main".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_prompt_count(&rec1, 1).await;
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;

    // Enqueue: (1) appendable main turn, (2) agent-rejected main turn, (3) cross-session sub-1 turn
    for (sess, p) in [
        ("main", "append-me-live"),
        ("main", "[SIM_NO_APPEND] reject-me-gracefully"),
        ("sub-1", "other-session-queued"),
    ] {
        client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/turns",
                ws.workspace_id
            ))
            .json(&SubmitWorkspaceTurnRequest {
                prompt: p.into(),
                session_key: Some(sess.into()),
                queue_if_busy: true,
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }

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
    let find_qid = |needle: &str| {
        q_list
            .queued_turns
            .iter()
            .find(|q| q.prompt.contains(needle))
            .unwrap()
            .queue_id
            .clone()
    };
    let q_append = find_qid("append-me-live");
    let q_reject = find_qid("[SIM_NO_APPEND]");
    let q_sub = find_qid("other-session-queued");

    // 1. APPEND_ACTIVE on matching main session -> PROMOTED_AND_APPENDED with ZERO interrupt
    let res_ok: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_append}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_ok.action, "PROMOTED_AND_APPENDED");
    assert!(res_ok.fallback_reason.is_none());
    assert!(!res_ok.queued_turns.iter().any(|q| q.queue_id == q_append));
    assert_eq!(
        rec1.append_prompts(),
        vec!["main:append-me-live".to_string()]
    );
    assert_eq!(rec1.interrupt_count(), 0);

    // 2. Agent rejects append ([SIM_NO_APPEND]) -> PROMOTED_FALLBACK_QUEUED, urgent+QUEUED, last_error=None, ZERO interrupt
    let res_rej: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_reject}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_rej.action, "PROMOTED_FALLBACK_QUEUED");
    let rej_reason = res_rej.fallback_reason.as_deref().unwrap_or("");
    assert!(
        rej_reason.contains("不支持轮中追加"),
        "unexpected fallback reason: {rej_reason}"
    );
    let rej_item = res_rej
        .queued_turns
        .iter()
        .find(|q| q.queue_id == q_reject)
        .unwrap();
    assert_eq!(rej_item.status, WorkspaceQueuedTurnStatus::Queued);
    assert!(rej_item.urgent);
    assert!(rej_item.last_error.is_none());
    assert_eq!(rec1.interrupt_count(), 0);

    // 3. Cross-session APPEND_ACTIVE (sub-1 while main running) -> immediate eligibility fallback without interrupting
    let res_cross: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_sub}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_cross.action, "PROMOTED_FALLBACK_QUEUED");
    let cross_reason = res_cross.fallback_reason.as_deref().unwrap_or("");
    assert!(
        cross_reason.contains("main") && cross_reason.contains("sub-1"),
        "expected session mismatch explanation: {cross_reason}"
    );
    assert_eq!(rec1.interrupt_count(), 0);

    // 4. AwaitingInput workspace state -> APPEND_ACTIVE cleanly falls back without interrupting
    let detail_now: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let active_item = detail_now
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap()
        .clone();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: detail_now.workspace.current_epoch,
            instance_token: detail_now.workspace.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::AwaitingInput),
            active_task_id: Some(active_item.task_id.clone()),
            active_item_id: Some(active_item.item_id.clone()),
            item_status: Some(TaskItemStatus::AwaitingInput),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: detail_now.workspace.runtime_seq + 1,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let submit_await: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "await-promote".into(),
            session_key: Some("main".into()),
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
    let q_await = submit_await.queued_turn.unwrap().queue_id;
    let res_await: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_await}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_await.action, "PROMOTED_FALLBACK_QUEUED");
    let await_reason = res_await.fallback_reason.as_deref().unwrap_or("");
    assert!(
        await_reason.contains("审批"),
        "expected approval wait reason: {await_reason}"
    );
    assert_eq!(rec1.interrupt_count(), 0);

    guard1.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_e2e_mid_turn_append_hardening_guards_and_recovery() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec1, guard1) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-app2").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Append Guards E2E".into(),
            owner_group: "qa".into(),
            common_goal: "mid-turn append guards".into(),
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
            default_acp_model: Some("model-alpha".into()),
            default_acp_thought_level: Some("high".into()),
            context_manifest: None,
            governance_bindings: vec![],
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

    // Start active ACP turn (AUTO_IN_WORKSPACE, model-alpha, high)
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "base-turn".into(),
            session_key: Some("main".into()),
            permission_mode: Some(taskflow_proto::AcpPermissionMode::AutoInWorkspace),
            model: Some("model-alpha".into()),
            thought_level: Some("high".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_prompt_count(&rec1, 1).await;
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;

    // 1. Mismatched permission_mode, model, thought_level, and ambiguous 500 turn
    let cases = [
        (
            "perm-diff",
            Some(taskflow_proto::AcpPermissionMode::ApproveAll),
            Some("model-alpha"),
            Some("high"),
        ),
        (
            "model-diff",
            Some(taskflow_proto::AcpPermissionMode::AutoInWorkspace),
            Some("model-beta"),
            Some("high"),
        ),
        (
            "thought-diff",
            Some(taskflow_proto::AcpPermissionMode::AutoInWorkspace),
            Some("model-alpha"),
            Some("low"),
        ),
        (
            "[SIM_APPEND_500] ambiguous",
            Some(taskflow_proto::AcpPermissionMode::AutoInWorkspace),
            Some("model-alpha"),
            Some("high"),
        ),
    ];
    let mut qids = std::collections::HashMap::new();
    for (p, perm, m, t) in cases {
        let sub: SubmitWorkspaceTurnResponse = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/turns",
                ws.workspace_id
            ))
            .json(&SubmitWorkspaceTurnRequest {
                prompt: p.into(),
                session_key: Some("main".into()),
                permission_mode: perm,
                model: m.map(str::to_string),
                thought_level: t.map(str::to_string),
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
        qids.insert(p, sub.queued_turn.unwrap().queue_id);
    }

    for (key, expected_fragment) in [
        ("perm-diff", "权限审批模式"),
        ("model-diff", "模型"),
        ("thought-diff", "思考等级"),
    ] {
        let qid = &qids[key];
        let resp: PromoteWorkspaceQueuedTurnResponse = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{qid}/promote",
                ws.workspace_id
            ))
            .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp.action, "PROMOTED_FALLBACK_QUEUED");
        assert!(
            resp.fallback_reason
                .as_deref()
                .unwrap_or("")
                .contains(expected_fragment),
            "unexpected reason for {key}: {:?}",
            resp.fallback_reason
        );
    }
    assert!(
        rec1.append_prompts().is_empty(),
        "eligibility mismatches must never reach Agent AppendTurn"
    );

    // Ambiguous 500 must mark row FAILED (NOT QUEUED) so it never double-executes
    let q500 = &qids["[SIM_APPEND_500] ambiguous"];
    let r500: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q500}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r500.action, "PROMOTED_FALLBACK_QUEUED");
    let failed_500 = r500
        .queued_turns
        .iter()
        .find(|q| q.queue_id == *q500)
        .expect("500 row must stay visible as FAILED");
    assert_eq!(failed_500.status, WorkspaceQueuedTurnStatus::Failed);
    assert!(
        failed_500
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("未确认"))
    );

    // Pause workspace -> APPEND_ACTIVE must fall back with explicit Paused reason
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("test pause fallback".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let q_perm = &qids["perm-diff"];
    let r_paused: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_perm}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r_paused.action, "PROMOTED_FALLBACK_QUEUED");
    assert!(
        r_paused
            .fallback_reason
            .as_deref()
            .unwrap_or("")
            .contains("暂停"),
        "expected Paused reason, got: {:?}",
        r_paused.fallback_reason
    );

    // Resume and drive workspace to Blocked (item Failed) -> APPEND_ACTIVE must fall back with Blocked reason
    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Resume,
            expected_version: None,
            reason: Some("resume then fail".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;
    let detail_run: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_item = detail_run
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap()
        .clone();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: detail_run.workspace.current_epoch,
            instance_token: detail_run.workspace.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(run_item.task_id.clone()),
            active_item_id: Some(run_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: Some("simulated turn failure".into()),
            disk_quota_exceeded: false,
            runtime_seq: detail_run.workspace.runtime_seq + 1,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let q_blocked = &qids["model-diff"];
    let r_blocked: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_blocked}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r_blocked.action, "PROMOTED_FALLBACK_QUEUED");
    assert!(
        r_blocked
            .fallback_reason
            .as_deref()
            .unwrap_or("")
            .contains("受阻"),
        "expected Blocked reason, got: {:?}",
        r_blocked.fallback_reason
    );

    // Automated trv_* reclaim turn on separate workspace rejects APPEND_ACTIVE without contacting Agent
    let ws_trv: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "TRV Guard E2E".into(),
            owner_group: "qa".into(),
            common_goal: "trv guard".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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
    // Bind ws_trv before creating _trv_item so AutoScheduler cannot race with POST /migrate on UNBOUND.
    bind_workspace_idle_on_node(
        &client,
        &ctrl_url,
        &ws_trv.workspace_id,
        "node-app2",
        "bind for trv turn",
    )
    .await;
    let trv_task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws_trv.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: None,
            name: "Reclaim task".into(),
            goal_description: "reclaim".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _trv_item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws_trv.workspace_id, trv_task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: None,
            depends_on: Vec::new(),
            name: "Reclaim ACP".into(),
            exec_type: "ACP".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "MULTI_TURN",
                "permission_mode": "AUTO_IN_WORKSPACE",
                "prompt": "automated reclaim",
                "turn_id": "trv_e2e_1"
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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
    wait_for_item_running(&client, &ctrl_url, &ws_trv.workspace_id).await;
    let trv_sub: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_trv.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "user-prompt-during-trv".into(),
            session_key: Some("main".into()),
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
    let q_trv = trv_sub.queued_turn.unwrap().queue_id;
    let r_trv: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_trv}/promote",
            ws_trv.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r_trv.action, "PROMOTED_FALLBACK_QUEUED");
    assert!(
        r_trv
            .fallback_reason
            .as_deref()
            .unwrap_or("")
            .contains("自动化子会话"),
        "expected trv_ fallback reason, got: {:?}",
        r_trv.fallback_reason
    );

    guard1.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_e2e_direct_append_if_active_routes_active_turn_and_falls_back_cleanly() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-q-direct").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Direct Append If Active E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify direct append_if_active routing and fallback".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    // Start main Turn 1
    let t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "main-turn-1".into(),
            target_node_id: Some("node-q-direct".into()),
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
    assert_ne!(t1.dispatched_action, "QUEUED");
    wait_for_prompt_count(&rec, 1).await;
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;

    // 1. Direct append_if_active=true routes into running same-session ACP turn
    let app1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "direct-append-1".into(),
            session_key: Some("main".into()),
            idempotency_key: Some("idem-direct-app-1".into()),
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
    assert_eq!(app1.dispatched_action, "APPENDED_ACTIVE");
    assert_eq!(app1.item_id, t1.item_id);
    assert_eq!(rec.append_prompts(), vec!["main:direct-append-1"]);
    assert_eq!(rec.interrupt_count(), 0);

    // 2. Idempotency replay returns cached APPENDED_ACTIVE without duplicate agent call
    let app1_dup: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "direct-append-1".into(),
            session_key: Some("main".into()),
            idempotency_key: Some("idem-direct-app-1".into()),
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
    assert_eq!(app1_dup.dispatched_action, "APPENDED_ACTIVE");
    assert_eq!(rec.append_prompts().len(), 1);

    // 3. Explicit append_if_active=false still enqueues without appending
    let queued_explicit: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "stay-in-queue".into(),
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
    assert_eq!(queued_explicit.dispatched_action, "QUEUED");
    assert!(queued_explicit.fallback_reason.is_none());
    assert_eq!(rec.append_prompts().len(), 1);

    // 4. Cross-session append_if_active=true falls back to QUEUED with queue wording
    let cross_fb: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "other-session-prompt".into(),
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
    assert_eq!(cross_fb.dispatched_action, "QUEUED");
    assert!(
        cross_fb
            .fallback_reason
            .as_deref()
            .unwrap_or("")
            .contains("已加入提交队列"),
        "expected queue fallback wording, got: {:?}",
        cross_fb.fallback_reason
    );

    // 5. Definitive pre-execution rejection falls back to QUEUED with queue wording
    let rej_fb: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "[SIM_NO_APPEND] fallback me".into(),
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
    assert_eq!(rej_fb.dispatched_action, "QUEUED");
    assert!(
        rej_fb
            .fallback_reason
            .as_deref()
            .unwrap_or("")
            .contains("已加入提交队列"),
        "expected definitive rejection queue wording, got: {:?}",
        rej_fb.fallback_reason
    );
    let q_after_rej = rej_fb.queued_turns.unwrap_or_default();
    assert_eq!(q_after_rej.len(), 3);

    // 6. Ambiguous 500 error during append MUST NOT fall back to QUEUED (prevents duplicate execution)
    let ambig_res = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "[SIM_APPEND_500] ambiguous error".into(),
            session_key: Some("main".into()),
            queue_if_busy: true,
            append_if_active: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert!(
        ambig_res.status().is_server_error(),
        "expected 5xx error on ambiguous append, got {}",
        ambig_res.status()
    );
    let list_final: ListWorkspaceQueuedTurnsResponse = client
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
    assert_eq!(list_final.queued_turns.len(), 3);

    // 7. RCY-04DE441DD85C F-01: fallback QUEUED with idempotency_key deduplicates on retry
    //    even when the retried request would otherwise succeed via append_if_active=true.
    let fb_first: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "[SIM_NO_APPEND] first attempt".into(),
            session_key: Some("main".into()),
            idempotency_key: Some("idem-fallback-queue-retry-1".into()),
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
    assert_eq!(fb_first.dispatched_action, "QUEUED");
    let first_queue_id = fb_first
        .queued_turn
        .as_ref()
        .expect("expected queued_turn on fallback")
        .queue_id
        .clone();
    let append_count_before_retry = rec.append_prompts().len();
    assert_eq!(append_count_before_retry, 1);

    let fb_retry: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "retry-would-append-if-not-deduped".into(),
            session_key: Some("main".into()),
            idempotency_key: Some("idem-fallback-queue-retry-1".into()),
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
    assert_eq!(fb_retry.dispatched_action, "QUEUED");
    assert_eq!(
        fb_retry.queued_turn.as_ref().map(|q| q.queue_id.as_str()),
        Some(first_queue_id.as_str())
    );
    assert_eq!(
        fb_retry.queued_turns.as_ref().map(Vec::len),
        Some(4),
        "expected queue length unchanged after idempotent retry"
    );
    assert_eq!(
        rec.append_prompts().len(),
        append_count_before_retry,
        "idempotent retry of queued fallback turn must not trigger duplicate AppendTurn"
    );

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_e2e_direct_append_if_active_omitted_agent_profile_inherits_non_agy_session() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel_with_tags(
        &client,
        &ctrl_url,
        "node-q-non-agy",
        &["Process", "acp:agy", "acp:claude"],
    )
    .await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Non-Agy Omitted Profile Append E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify omitted agent_profile inherits active non-agy session".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    // Turn 1 starts on non-agy profile ("claude")
    let t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "claude-turn-1".into(),
            agent_profile: Some("claude".into()),
            target_node_id: Some("node-q-non-agy".into()),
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
    assert_ne!(t1.dispatched_action, "QUEUED");
    wait_for_prompt_count(&rec, 1).await;
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;

    // Turn 2 omits agent_profile with append_if_active=true -> must inherit active "claude" session
    let app_omit: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "append-omit-profile".into(),
            session_key: Some("main".into()),
            agent_profile: None,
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
    assert_eq!(app_omit.dispatched_action, "APPENDED_ACTIVE");
    assert_eq!(app_omit.item_id, t1.item_id);
    assert_eq!(rec.append_prompts(), vec!["main:append-omit-profile"]);

    // Turn 3 passes explicit mismatched agent_profile ("agy") -> must fall back to QUEUED
    let app_mismatch: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "append-mismatch-profile".into(),
            session_key: Some("main".into()),
            agent_profile: Some("agy".into()),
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
    assert_eq!(app_mismatch.dispatched_action, "QUEUED");
    assert!(
        app_mismatch
            .fallback_reason
            .as_deref()
            .unwrap_or("")
            .contains("智能体与当前运行会话不一致"),
        "expected agent mismatch fallback reason, got: {:?}",
        app_mismatch.fallback_reason
    );
    assert_eq!(rec.append_prompts().len(), 1);

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn reattach_idle_heals_phantom_active_and_pauses_failed_initial_pds_clone() {
    #[derive(Clone)]
    struct ReattachMockState {
        activate_mode: Arc<Mutex<u16>>,
    }

    async fn mock_stream() -> (StatusCode, String) {
        (StatusCode::NOT_FOUND, "workspace not hosted".into())
    }

    async fn mock_prefetch() -> (StatusCode, Json<Value>) {
        (StatusCode::OK, Json(json!({ "ok": true })))
    }

    async fn mock_activate(
        AxumState(st): AxumState<ReattachMockState>,
        Json(req): Json<ActivateWorkspaceRequest>,
    ) -> (StatusCode, Json<Value>) {
        let code = *st.activate_mode.lock().unwrap();
        match code {
            200 => (
                StatusCode::OK,
                Json(
                    serde_json::to_value(ActivateWorkspaceResponse {
                        workspace_id: req.workspace_id,
                        epoch: req.new_epoch,
                        git_branch: req.runtime_spec.git_base_ref,
                        checked_out_sha: "abc123def456".into(),
                        context_digest_sha256: "digest-mock".into(),
                        context_revision: 0,
                        status: WorkspaceStatus::Idle,
                        pid: None,
                        active_data_dir: None,
                        data_repo_branch: None,
                        checked_out_data_sha: None,
                        data_repo_dirty_count: 0,
                        data_disk_used_mb: 0,
                        data_repos_state: vec![],
                    })
                    .unwrap(),
                ),
            ),
            409 => (
                StatusCode::CONFLICT,
                Json(json!({
                    "code": "ERR_CONFLICT",
                    "message": "workspace is initializing on node; please retry shortly"
                })),
            ),
            _ => (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "code": "ERR_GIT_SYNC",
                    "message": "git clone stalled with no progress for 60s"
                })),
            ),
        }
    }

    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(tmp.path()).await;
    let client = no_proxy_client();

    let mode_slot = Arc::new(Mutex::new(200u16));
    let app = Router::new()
        .route("/agent/v1/workspaces/{ws_id}/stream", get(mock_stream))
        .route("/agent/v1/workspaces/prefetch", post(mock_prefetch))
        .route("/agent/v1/workspaces/activate", post(mock_activate))
        .with_state(ReattachMockState {
            activate_mode: mode_slot.clone(),
        });
    let cancel = CancellationToken::new();

    let node_id = "node-reattach-heal";
    client
        .post(format!("{ctrl_url}/api/v1/nodes"))
        .json(&json!({
            "node_id": node_id,
            "name": "Reattach Heal Node",
            "endpoint": format!("tunnel://{node_id}"),
            "zone": "AZ-1",
            "capability_tags": ["Process", "ACP"],
            "max_slots": 4,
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
            cpu_usage_pct: 1.0,
            mem_usage_pct: 1.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let tun_cancel = cancel.clone();
    let tun_ctrl_url = ctrl_url.clone();
    let tun = tokio::spawn(async move {
        run_tunnel_client_loop(
            AgentTunnelClientConfig {
                control_url: tun_ctrl_url,
                node_id: node_id.to_string(),
                cluster_token: String::new(),
                agent_version: "0.2.0-test".to_string(),
            },
            app,
            tun_cancel,
        )
        .await;
    });
    let mut node_ok = false;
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
            node_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(node_ok, "mock tunnel node failed to connect");

    // Case 1: phantom ACTIVE workspace (manual-only item, no running items) heals to IDLE on 200 OK reattach.
    let ws1: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: Some("WS-REATTACH-HEAL".into()),
            name: "Reattach Heal".into(),
            owner_group: "qa".into(),
            common_goal: "test reattach heal".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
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
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    bind_workspace_idle_on_node(&client, &ctrl_url, &ws1.workspace_id, node_id, "bind ws1").await;
    let mut mig1_done = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if !d.workspace.activating
            && d.migrations
                .iter()
                .any(|m| m.phase == taskflow_proto::MigrationPhase::Succeeded)
        {
            mig1_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(mig1_done, "ws1 initial migration must finish before Case 1");
    let t1: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws1.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Manual Task".into(),
            goal_description: "manual".into(),
            priority: TaskPriority::P2,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _it1: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws1.workspace_id, t1.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Manual Item".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: Some(json!({ "auto_dispatch": false })),
            exec_command: "echo hi".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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
    // Directly flip ws1 to phantom ACTIVE via internal workspace status report (no running items).
    let detail1_before: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws1_active: taskflow_proto::Workspace = client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws1.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: detail1_before.workspace.current_epoch,
            instance_token: detail1_before.workspace.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            item_progress_pct: None,
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: detail1_before.workspace.runtime_seq + 1,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws1_active.status, WorkspaceStatus::Active);
    let _ = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream?since_seq=0",
            ws1.workspace_id
        ))
        .send()
        .await;
    let detail1_after: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail1_after.workspace.status, WorkspaceStatus::Idle);

    // Case 2: PDS workspace with active_data_dir=None: 409 does NOT pause, 502 pauses with clean error.
    let ws2: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: Some("WS-REATTACH-PDS".into()),
            name: "Reattach PDS".into(),
            owner_group: "qa".into(),
            common_goal: "test pds reattach failure".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: Some(taskflow_proto::ProcessDataStoreConfig {
                enabled: true,
                git_repo_url: "https://example.com/repo.git".into(),
                base_ref: "main".into(),
                ..Default::default()
            }),
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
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
    bind_workspace_idle_on_node(&client, &ctrl_url, &ws2.workspace_id, node_id, "bind ws2").await;
    // Wait until the initial migration finishes Succeeded before flipping mock_activate to 409.
    let mut mig2_done = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if !d.workspace.activating
            && d.migrations
                .iter()
                .any(|m| m.phase == taskflow_proto::MigrationPhase::Succeeded)
        {
            mig2_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        mig2_done,
        "ws2 initial migration must finish before 409 test"
    );

    *mode_slot.lock().unwrap() = 409;
    let _ = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream?since_seq=0",
            ws2.workspace_id
        ))
        .send()
        .await;
    let d2_409: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(d2_409.workspace.status, WorkspaceStatus::Idle);
    assert!(d2_409.workspace.last_error.is_none());

    *mode_slot.lock().unwrap() = 502;
    let _ = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream?since_seq=0",
            ws2.workspace_id
        ))
        .send()
        .await;
    let d2_502: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(d2_502.workspace.status, WorkspaceStatus::Paused);
    let err2 = d2_502.workspace.last_error.unwrap_or_default();
    assert!(err2.contains("502"), "expected 502 in last_error={err2}");
    assert!(
        err2.contains("git clone stalled"),
        "expected clean clone stall message in last_error={err2}"
    );
    assert!(
        !err2.contains("{\"code\""),
        "last_error must not contain raw JSON: {err2}"
    );

    cancel.cancel();
    let _ = tun.await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn reattach_slow_pds_does_not_block_pause_and_short_circuits_concurrent_stream() {
    #[derive(Clone)]
    struct SlowReattachMockState {
        slow_mode: Arc<std::sync::atomic::AtomicBool>,
        slow_activate_calls: Arc<std::sync::atomic::AtomicUsize>,
        activate_started: Arc<tokio::sync::Notify>,
        activate_release: Arc<tokio::sync::Notify>,
    }

    async fn mock_stream() -> (StatusCode, String) {
        (StatusCode::NOT_FOUND, "workspace not hosted".into())
    }

    async fn mock_prefetch() -> (StatusCode, Json<Value>) {
        (StatusCode::OK, Json(json!({ "ok": true })))
    }

    async fn mock_action() -> (StatusCode, Json<Value>) {
        (StatusCode::OK, Json(json!({ "ok": true })))
    }

    async fn mock_activate(
        AxumState(st): AxumState<SlowReattachMockState>,
        Json(req): Json<ActivateWorkspaceRequest>,
    ) -> (StatusCode, Json<Value>) {
        if st.slow_mode.load(std::sync::atomic::Ordering::SeqCst) {
            st.slow_activate_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            st.activate_started.notify_waiters();
            st.activate_release.notified().await;
        }
        (
            StatusCode::OK,
            Json(
                serde_json::to_value(ActivateWorkspaceResponse {
                    workspace_id: req.workspace_id,
                    epoch: req.new_epoch,
                    git_branch: req.runtime_spec.git_base_ref,
                    checked_out_sha: "abc123def456".into(),
                    context_digest_sha256: "digest-mock".into(),
                    context_revision: 0,
                    status: WorkspaceStatus::Idle,
                    pid: None,
                    active_data_dir: None,
                    data_repo_branch: None,
                    checked_out_data_sha: None,
                    data_repo_dirty_count: 0,
                    data_disk_used_mb: 0,
                    data_repos_state: vec![],
                })
                .unwrap(),
            ),
        )
    }

    let tmp = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(tmp.path()).await;
    let client = no_proxy_client();

    let slow_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let slow_activate_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let activate_started = Arc::new(tokio::sync::Notify::new());
    let activate_release = Arc::new(tokio::sync::Notify::new());

    let app = Router::new()
        .route("/agent/v1/workspaces/{ws_id}/stream", get(mock_stream))
        .route("/agent/v1/workspaces/prefetch", post(mock_prefetch))
        .route("/agent/v1/workspaces/activate", post(mock_activate))
        .route("/agent/v1/workspaces/{ws_id}/action", post(mock_action))
        .with_state(SlowReattachMockState {
            slow_mode: slow_mode.clone(),
            slow_activate_calls: slow_activate_calls.clone(),
            activate_started: activate_started.clone(),
            activate_release: activate_release.clone(),
        });
    let cancel = CancellationToken::new();

    let node_id = "node-reattach-slow";
    client
        .post(format!("{ctrl_url}/api/v1/nodes"))
        .json(&json!({
            "node_id": node_id,
            "name": "Reattach Slow Node",
            "endpoint": format!("tunnel://{node_id}"),
            "zone": "AZ-1",
            "capability_tags": ["Process", "ACP"],
            "max_slots": 4,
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
            cpu_usage_pct: 1.0,
            mem_usage_pct: 1.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let tun_cancel = cancel.clone();
    let tun_ctrl_url = ctrl_url.clone();
    let tun = tokio::spawn(async move {
        run_tunnel_client_loop(
            AgentTunnelClientConfig {
                control_url: tun_ctrl_url,
                node_id: node_id.to_string(),
                cluster_token: String::new(),
                agent_version: "0.2.0-test".to_string(),
            },
            app,
            tun_cancel,
        )
        .await;
    });
    let mut node_ok = false;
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
            node_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(node_ok, "mock tunnel node failed to connect");

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: Some("WS-REATTACH-SLOW".into()),
            name: "Reattach Slow".into(),
            owner_group: "qa".into(),
            common_goal: "test slow pds reattach".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: Some(taskflow_proto::ProcessDataStoreConfig {
                enabled: true,
                git_repo_url: "https://example.com/slow.git".into(),
                base_ref: "main".into(),
                ..Default::default()
            }),
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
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
    bind_workspace_idle_on_node(&client, &ctrl_url, &ws.workspace_id, node_id, "bind slow").await;
    // Wait until the initial migration finishes Succeeded before enabling slow_mode.
    let mut mig_slow_done = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if !d.workspace.activating
            && d.migrations
                .iter()
                .any(|m| m.phase == taskflow_proto::MigrationPhase::Succeeded)
        {
            mig_slow_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        mig_slow_done,
        "ws initial migration must finish before slow reattach test"
    );

    // Seed a manual-only item so reporting ACTIVE stays ACTIVE until PAUSE.
    let t_slow: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Manual Task".into(),
            goal_description: "manual".into(),
            priority: TaskPriority::P2,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _it_slow: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, t_slow.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Manual Item".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: Some(json!({ "auto_dispatch": false })),
            exec_command: "echo hi".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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

    // Put ws in ACTIVE so PAUSE is exercised while lazy PDS reattach is stalled in /activate.
    let detail_before: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_active: taskflow_proto::Workspace = client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: detail_before.workspace.current_epoch,
            instance_token: detail_before.workspace.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            item_progress_pct: None,
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: detail_before.workspace.runtime_seq + 1,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws_active.status, WorkspaceStatus::Active);

    slow_mode.store(true, std::sync::atomic::Ordering::SeqCst);
    let stream_client = client.clone();
    let stream_url = format!(
        "{ctrl_url}/api/v1/workspaces/{}/stream?since_seq=0",
        ws.workspace_id
    );
    let first_stream = tokio::spawn(async move { stream_client.get(stream_url).send().await });

    tokio::time::timeout(Duration::from_secs(5), activate_started.notified())
        .await
        .expect("first stream reattach must invoke /agent/v1/workspaces/activate");

    // Concurrent GET /stream must short-circuit with 409 without triggering a second activate call.
    let second_resp = tokio::time::timeout(
        Duration::from_secs(5),
        client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/stream?since_seq=0",
                ws.workspace_id
            ))
            .send(),
    )
    .await
    .expect("concurrent stream must not block behind slow reattach")
    .unwrap();
    assert_eq!(second_resp.status(), StatusCode::CONFLICT);
    assert_eq!(
        slow_activate_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "concurrent stream must not trigger duplicate activate"
    );

    // PAUSE on action:{ws_id} must NOT be head-of-line blocked by reattach:{ws_id}.
    let pause_resp = tokio::time::timeout(
        Duration::from_secs(5),
        client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/actions",
                ws.workspace_id
            ))
            .json(&WorkspaceActionRequest {
                action: WorkspaceAction::Pause,
                expected_version: Some(ws_active.version),
                reason: Some("pause during slow pds reattach".into()),
            })
            .send(),
    )
    .await
    .expect("PAUSE must not block behind slow PDS reattach")
    .unwrap()
    .error_for_status()
    .unwrap();
    let paused_ws: taskflow_proto::Workspace = pause_resp.json().await.unwrap();
    assert_eq!(paused_ws.status, WorkspaceStatus::Paused);

    activate_release.notify_waiters();
    let _ = tokio::time::timeout(Duration::from_secs(5), first_stream).await;
    cancel.cancel();
    let _ = tun.await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

async fn wait_for_state_commit_eval_max_rev(ws_id: &str, min_rev: i64) {
    for _ in 0..100 {
        if taskflow_control_mods::state_ledger::state_commit_eval_max_context_rev_for_workspace(
            ws_id,
        ) >= min_rev
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "timed out waiting for STATE_COMMIT post-processing rev >= {min_rev} on {ws_id} (got {})",
        taskflow_control_mods::state_ledger::state_commit_eval_max_context_rev_for_workspace(ws_id)
    );
}

#[tokio::test]
async fn e2e_submit_turn_and_preflight_heal_orphaned_single_turn_session_idle() {
    taskflow_control_mods::state_ledger::enable_state_commit_test_hooks();
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control_with_scan_interval(dir.path(), 0).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-q-heal").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Heal Orphan SingleTurn E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify submit_turn and preflight heal orphaned single-turn SESSION_IDLE"
                .into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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
    bind_workspace_idle_on_node(&client, &ctrl_url, &ws.workspace_id, "node-q-heal", "bind").await;

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "SingleTurn Tasks".into(),
            goal_description: "orphan heal".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let create_orphan = |step: u32, name: &'static str| {
        let client = client.clone();
        let ctrl_url = ctrl_url.clone();
        let ws_id = ws.workspace_id.clone();
        let task_id = task.task_id.clone();
        async move {
            let item: TaskItem = client
                .post(format!(
                    "{ctrl_url}/api/v1/workspaces/{ws_id}/tasks/{task_id}/items"
                ))
                .json(&CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(step),
                    depends_on: vec![],
                    name: name.into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({
                        "agent_profile": "agy",
                        "session_key": "main",
                        "session_mode": "SINGLE_TURN",
                        "auto_dispatch": false,
                        "prompt": "work",
                    })),
                    exec_command: String::new(),
                    quiesce_hook_cmd: None,
                    env_overrides: Default::default(),
                    resumable: true,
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

            let d: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let tok = d.workspace.instance_token.clone().unwrap();
            client
                .post(format!("{ctrl_url}/internal/v1/workspaces/{ws_id}/report"))
                .json(&ReportWorkspaceStatusRequest {
                    epoch: d.workspace.current_epoch,
                    instance_token: tok.clone(),
                    status: Some(WorkspaceStatus::Active),
                    active_task_id: Some(task_id.clone()),
                    active_item_id: Some(item.item_id.clone()),
                    item_status: Some(TaskItemStatus::Running),
                    item_progress_pct: Some(50),
                    pending_interaction: None,
                    clear_pending_interaction: false,
                    last_error: None,
                    disk_quota_exceeded: false,
                    runtime_seq: d.workspace.runtime_seq + 1,
                    pre_checkpoint: false,
                })
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            client
                .post(format!("{ctrl_url}/internal/v1/workspaces/{ws_id}/report"))
                .json(&ReportWorkspaceStatusRequest {
                    epoch: d.workspace.current_epoch,
                    instance_token: tok.clone(),
                    status: Some(WorkspaceStatus::Idle),
                    active_task_id: Some(task_id.clone()),
                    active_item_id: Some(item.item_id.clone()),
                    item_status: Some(TaskItemStatus::Completed),
                    item_progress_pct: Some(100),
                    pending_interaction: None,
                    clear_pending_interaction: true,
                    last_error: None,
                    disk_quota_exceeded: false,
                    runtime_seq: d.workspace.runtime_seq + 2,
                    pre_checkpoint: true,
                })
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            client
                .post(format!("{ctrl_url}/internal/v1/workspaces/{ws_id}/states"))
                .json(&CommitWorkspaceStateRequest {
                    epoch: d.workspace.current_epoch,
                    context_revision: d.workspace.context_revision + 1,
                    instance_token: tok,
                    git_branch: "main".into(),
                    git_commit_sha: "a".repeat(40),
                    context_digest_sha256: "b".repeat(64),
                    trigger_task_id: Some(task_id),
                    trigger_item_id: Some(item.item_id.clone()),
                    active_item_cursor: json!({}),
                    purged_ephemeral_count: 0,
                    purged_ephemeral_paths: vec![],
                    committed_by_node: Some("node-q-heal".into()),
                    commit_reason: CommitReason::TaskOutcome,
                    item_status: None,
                    item_progress_pct: None,
                    structured_outcome: None,
                    guard_runs: vec![],
                    item_error: None,
                    data_repo_branch: None,
                    data_repo_commit_sha: None,
                    data_repos_snapshot: vec![],
                    runtime_seq: d.workspace.runtime_seq + 3,
                    item_status_already_reported: false,
                    turn_changed_files: vec![],
                    data_repo_dirty_count: None,
                    data_repos_state: vec![],
                    turn_telemetry: None,
                    diagnostic_snapshot: None,
                    data_repo_export_snapshots: vec![],
                })
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let d_after: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let orphan = d_after
                .items
                .iter()
                .find(|it| it.item_id == item.item_id)
                .unwrap();
            assert_eq!(orphan.status, TaskItemStatus::SessionIdle);
            assert_eq!(d_after.workspace.status, WorkspaceStatus::Idle);
            item.item_id
        }
    };

    // (a) Console send (append_if_active=true, queue_if_busy=true) heals orphan and executes immediately.
    let orphan1_id = create_orphan(1, "Orphan SingleTurn 1").await;
    let resp1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "after-orphan-direct".into(),
            session_key: Some("main".into()),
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
    assert_ne!(resp1.dispatched_action, "QUEUED");
    assert!(
        resp1
            .queued_turns
            .as_ref()
            .is_none_or(|items| items.is_empty())
    );
    wait_for_prompt_contains(&rec, "after-orphan-direct").await;
    let q_list: ListWorkspaceQueuedTurnsResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns",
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
    assert!(q_list.queued_turns.is_empty());
    let detail1: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let orphan1_done = detail1
        .items
        .iter()
        .find(|it| it.item_id == orphan1_id)
        .unwrap();
    assert_eq!(orphan1_done.status, TaskItemStatus::Completed);
    assert_eq!(orphan1_done.progress_pct, 100);

    // Finish the turn from (a) so workspace returns to Idle.
    let tok = detail1.workspace.instance_token.clone().unwrap();
    let phase_a_rev = detail1.workspace.context_revision + 1;
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: detail1.workspace.current_epoch,
            context_revision: phase_a_rev,
            instance_token: tok.clone(),
            git_branch: "main".into(),
            git_commit_sha: "c".repeat(40),
            context_digest_sha256: "d".repeat(64),
            trigger_task_id: Some(resp1.task_id),
            trigger_item_id: Some(resp1.item_id),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-q-heal".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: detail1.workspace.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_state_commit_eval_max_rev(&ws.workspace_id, phase_a_rev).await;
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: detail1.workspace.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            item_progress_pct: None,
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: detail1.workspace.runtime_seq + 2,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // (b) Direct preflight (append_if_active=false, queue_if_busy=false) heals orphan without 409.
    let orphan2_id = create_orphan(2, "Orphan SingleTurn 2").await;
    let resp2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "after-orphan-preflight".into(),
            session_key: Some("main".into()),
            append_if_active: false,
            queue_if_busy: false,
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
    assert_ne!(resp2.dispatched_action, "QUEUED");
    wait_for_prompt_contains(&rec, "after-orphan-preflight").await;
    let detail2: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let orphan2_done = detail2
        .items
        .iter()
        .find(|it| it.item_id == orphan2_id)
        .unwrap();
    assert_eq!(orphan2_done.status, TaskItemStatus::Completed);
    assert_eq!(orphan2_done.progress_pct, 100);

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn e2e_dispatch_next_preferred_item_and_item_start_heal_orphaned_single_turn_session_idle() {
    use taskflow_proto::{
        CreateDraftRequest, DispatchDraftRequest, DispatchDraftResponse, DraftDispatchMode,
        DraftEntry, TaskItemAction, TaskItemActionRequest, TriggerDraftResponse,
    };

    taskflow_control_mods::state_ledger::enable_state_commit_test_hooks();
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control_with_scan_interval(dir.path(), 0).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-q-f03").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Heal Orphan F03 E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify dispatch-next preferred_item_id and item Start heal orphan".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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
    bind_workspace_idle_on_node(&client, &ctrl_url, &ws.workspace_id, "node-q-f03", "bind").await;

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "SingleTurn F03 Tasks".into(),
            goal_description: "orphan heal f03".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let create_orphan = |step: u32, name: &'static str| {
        let client = client.clone();
        let ctrl_url = ctrl_url.clone();
        let ws_id = ws.workspace_id.clone();
        let task_id = task.task_id.clone();
        async move {
            let item: TaskItem = client
                .post(format!(
                    "{ctrl_url}/api/v1/workspaces/{ws_id}/tasks/{task_id}/items"
                ))
                .json(&CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(step),
                    depends_on: vec![],
                    name: name.into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({
                        "agent_profile": "agy",
                        "session_key": "main",
                        "session_mode": "SINGLE_TURN",
                        "auto_dispatch": false,
                        "prompt": "work",
                    })),
                    exec_command: String::new(),
                    quiesce_hook_cmd: None,
                    env_overrides: Default::default(),
                    resumable: true,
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
            let d: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let tok = d.workspace.instance_token.clone().unwrap();
            client
                .post(format!("{ctrl_url}/internal/v1/workspaces/{ws_id}/report"))
                .json(&ReportWorkspaceStatusRequest {
                    epoch: d.workspace.current_epoch,
                    instance_token: tok.clone(),
                    status: Some(WorkspaceStatus::Active),
                    active_task_id: Some(task_id.clone()),
                    active_item_id: Some(item.item_id.clone()),
                    item_status: Some(TaskItemStatus::Running),
                    item_progress_pct: Some(50),
                    pending_interaction: None,
                    clear_pending_interaction: false,
                    last_error: None,
                    disk_quota_exceeded: false,
                    runtime_seq: d.workspace.runtime_seq + 1,
                    pre_checkpoint: false,
                })
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            client
                .post(format!("{ctrl_url}/internal/v1/workspaces/{ws_id}/report"))
                .json(&ReportWorkspaceStatusRequest {
                    epoch: d.workspace.current_epoch,
                    instance_token: tok.clone(),
                    status: Some(WorkspaceStatus::Idle),
                    active_task_id: Some(task_id.clone()),
                    active_item_id: Some(item.item_id.clone()),
                    item_status: Some(TaskItemStatus::Completed),
                    item_progress_pct: Some(100),
                    pending_interaction: None,
                    clear_pending_interaction: true,
                    last_error: None,
                    disk_quota_exceeded: false,
                    runtime_seq: d.workspace.runtime_seq + 2,
                    pre_checkpoint: true,
                })
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            client
                .post(format!("{ctrl_url}/internal/v1/workspaces/{ws_id}/states"))
                .json(&CommitWorkspaceStateRequest {
                    epoch: d.workspace.current_epoch,
                    context_revision: d.workspace.context_revision + 1,
                    instance_token: tok,
                    git_branch: "main".into(),
                    git_commit_sha: "a".repeat(40),
                    context_digest_sha256: "b".repeat(64),
                    trigger_task_id: Some(task_id),
                    trigger_item_id: Some(item.item_id.clone()),
                    active_item_cursor: json!({}),
                    purged_ephemeral_count: 0,
                    purged_ephemeral_paths: vec![],
                    committed_by_node: Some("node-q-f03".into()),
                    commit_reason: CommitReason::TaskOutcome,
                    item_status: None,
                    item_progress_pct: None,
                    structured_outcome: None,
                    guard_runs: vec![],
                    item_error: None,
                    data_repo_branch: None,
                    data_repo_commit_sha: None,
                    data_repos_snapshot: vec![],
                    runtime_seq: d.workspace.runtime_seq + 3,
                    item_status_already_reported: false,
                    turn_changed_files: vec![],
                    data_repo_dirty_count: None,
                    data_repos_state: vec![],
                    turn_telemetry: None,
                    diagnostic_snapshot: None,
                    data_repo_export_snapshots: vec![],
                })
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let d_after: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(
                d_after
                    .items
                    .iter()
                    .find(|it| it.item_id == item.item_id)
                    .unwrap()
                    .status,
                TaskItemStatus::SessionIdle
            );
            item.item_id
        }
    };

    // Phase A: draft WORK_TASK dispatch -> trigger (CONTROL_WORKSPACES_DISPATCH_NEXT with preferred_item_id).
    let draft: DraftEntry = client
        .post(format!("{ctrl_url}/api/v1/drafts"))
        .json(&CreateDraftRequest {
            raw_content: "draft-worktask-after-orphan".into(),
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
    let disp: DispatchDraftResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/drafts/{}/dispatch",
            draft.draft_id
        ))
        .json(&DispatchDraftRequest {
            workspace_id: ws.workspace_id.clone(),
            mode: DraftDispatchMode::WorkTask,
            existing_task_id: None,
            task_name: Some("Draft WorkTask F03".into()),
            agent_profile: Some("agy".into()),
            session_target: None,
            trigger_immediately: Some(false),
            handover_attachments: Some(false),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let draft_task_id = disp.created_task_id.expect("draft created_task_id");
    let draft_item_id = disp.created_item_id.expect("draft created_item_id");
    let orphan1_id = create_orphan(1, "Orphan F03 1").await;

    let trig: TriggerDraftResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/drafts/{}/trigger",
            draft.draft_id
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(trig.dispatch_state, "DISPATCHED");
    assert_eq!(trig.item_id, draft_item_id);
    let prompts_after_a = {
        let mut found = false;
        for _ in 0..80 {
            if rec
                .prompts()
                .iter()
                .any(|p| p.contains("draft-worktask-after-orphan"))
            {
                found = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            found,
            "expected draft prompt to execute immediately, got {:?}",
            rec.prompts()
        );
        rec.prompts()
    };
    assert!(
        prompts_after_a
            .iter()
            .any(|p| p.contains("draft-worktask-after-orphan"))
    );
    let detail_a: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let orphan1_done = detail_a
        .items
        .iter()
        .find(|it| it.item_id == orphan1_id)
        .unwrap();
    assert_eq!(orphan1_done.status, TaskItemStatus::Completed);
    assert_eq!(orphan1_done.progress_pct, 100);

    // Complete Phase A draft item so workspace returns to Idle before Phase B.
    let tok = detail_a.workspace.instance_token.clone().unwrap();
    let phase_a_rev = detail_a.workspace.context_revision + 1;
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: detail_a.workspace.current_epoch,
            context_revision: phase_a_rev,
            instance_token: tok.clone(),
            git_branch: "main".into(),
            git_commit_sha: "c".repeat(40),
            context_digest_sha256: "d".repeat(64),
            trigger_task_id: Some(draft_task_id),
            trigger_item_id: Some(draft_item_id),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-q-f03".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: detail_a.workspace.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_state_commit_eval_max_rev(&ws.workspace_id, phase_a_rev).await;
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: detail_a.workspace.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            item_progress_pct: None,
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: detail_a.workspace.runtime_seq + 2,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Phase B: POST /api/v1/items/{id}/actions Start heals orphan and dispatches immediately.
    let item_start2: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(2),
            depends_on: vec![],
            name: "Manual Start Item F03".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "MULTI_TURN",
                "auto_dispatch": false,
                "prompt": "item-start-after-orphan",
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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
    let orphan2_id = create_orphan(3, "Orphan F03 2").await;

    client
        .post(format!(
            "{ctrl_url}/api/v1/items/{}/actions",
            item_start2.item_id
        ))
        .json(&TaskItemActionRequest {
            action: TaskItemAction::Start,
            reason: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    wait_for_prompt_contains(&rec, "item-start-after-orphan").await;
    let detail_b: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let orphan2_done = detail_b
        .items
        .iter()
        .find(|it| it.item_id == orphan2_id)
        .unwrap();
    assert_eq!(orphan2_done.status, TaskItemStatus::Completed);
    assert_eq!(orphan2_done.progress_pct, 100);

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn item_action_on_unbound_workspace_wakes_auto_scheduler_after_dispatch_lock_release() {
    use taskflow_proto::{
        CreateDraftRequest, DispatchDraftRequest, DispatchDraftResponse, DraftDispatchMode,
        DraftEntry, DraftStatus, TaskItemAction, TaskItemActionRequest, Workspace,
    };

    let dir = TempDir::new().unwrap();
    // scan_interval_secs = 0 disables periodic scanning so only the immediate
    // WORKSPACE_SCHEDULABLE broadcast can schedule Unbound workspaces.
    let (handle, ctrl_url) = start_control_with_scan_interval(dir.path(), 0).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-unbound-wake").await;

    // Phase 1: TaskItemAction::Start on an Unbound workspace wakes auto-scheduler immediately.
    let ws_a: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Unbound Wake Start".into(),
            owner_group: "qa".into(),
            common_goal: "verify Start wakes auto-scheduler after dispatch lock drop".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    let task_a: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws_a.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Unbound Start Task".into(),
            goal_description: "start wake".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let item_a: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws_a.workspace_id, task_a.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Unbound Start Item".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "SINGLE_TURN",
                "auto_dispatch": false,
                "prompt": "unbound-start-wake-prompt",
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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

    tokio::time::sleep(Duration::from_millis(150)).await;
    let detail_a_before: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_a.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail_a_before.workspace.status, WorkspaceStatus::Unbound);

    client
        .post(format!(
            "{ctrl_url}/api/v1/items/{}/actions",
            item_a.item_id
        ))
        .json(&TaskItemActionRequest {
            action: TaskItemAction::Start,
            reason: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    wait_for_prompt_contains(&rec, "unbound-start-wake-prompt").await;
    let detail_a_after: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_a.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(detail_a_after.workspace.status, WorkspaceStatus::Unbound);
    assert_eq!(
        detail_a_after.workspace.assigned_node_id.as_deref(),
        Some("node-unbound-wake")
    );

    // Phase 2: TaskItemAction::Skip on an Unbound workspace wakes auto-scheduler immediately.
    let ws_b: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Unbound Wake Skip".into(),
            owner_group: "qa".into(),
            common_goal: "verify Skip wakes auto-scheduler after dispatch lock drop".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    let task_b: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws_b.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Unbound Skip Task".into(),
            goal_description: "skip wake".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let item_b1: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws_b.workspace_id, task_b.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Unbound Skip Blocker".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "SINGLE_TURN",
                "auto_dispatch": false,
                "prompt": "unbound-skip-blocker",
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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

    let _item_b2: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws_b.workspace_id, task_b.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(2),
            depends_on: vec![item_b1.item_id.clone()],
            name: "Unbound Skip Dependent".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "SINGLE_TURN",
                "prompt": "unbound-skip-wake-prompt",
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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

    tokio::time::sleep(Duration::from_millis(150)).await;
    let detail_b_before: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_b.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail_b_before.workspace.status, WorkspaceStatus::Unbound);

    client
        .post(format!(
            "{ctrl_url}/api/v1/items/{}/actions",
            item_b1.item_id
        ))
        .json(&TaskItemActionRequest {
            action: TaskItemAction::Skip,
            reason: Some("skip blocker on unbound ws".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    wait_for_prompt_contains(&rec, "unbound-skip-wake-prompt").await;
    let detail_b_after: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_b.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(detail_b_after.workspace.status, WorkspaceStatus::Unbound);
    assert_eq!(
        detail_b_after.workspace.assigned_node_id.as_deref(),
        Some("node-unbound-wake")
    );
    let b1_after = detail_b_after
        .items
        .iter()
        .find(|it| it.item_id == item_b1.item_id)
        .unwrap();
    assert_eq!(b1_after.status, TaskItemStatus::Skipped);

    // Phase 3: Draft-linked TaskItemAction::Skip on an Unbound workspace runs background
    // refresh_draft_handover_status_if_linked (acquiring workspace_dispatch_lock) and
    // handle_post_commit_subsession_lifecycle before publishing WORKSPACE_SCHEDULABLE,
    // while auto-completing the skipped draft and waking auto-scheduler with scan_interval_secs = 0.
    let ws_c: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Unbound Draft Skip Reconcile".into(),
            owner_group: "qa".into(),
            common_goal: "verify draft-linked Skip refreshes DRAFT.md before waking scheduler"
                .into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    let draft_c: DraftEntry = client
        .post(format!("{ctrl_url}/api/v1/drafts"))
        .json(&CreateDraftRequest {
            raw_content: "draft-skip-unbound-reconcile".into(),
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
    let disp_c: DispatchDraftResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/drafts/{}/dispatch",
            draft_c.draft_id
        ))
        .json(&DispatchDraftRequest {
            workspace_id: ws_c.workspace_id.clone(),
            mode: DraftDispatchMode::WorkTask,
            existing_task_id: None,
            task_name: Some("Draft Skip Blocker C".into()),
            agent_profile: Some("agy".into()),
            session_target: None,
            trigger_immediately: Some(false),
            handover_attachments: Some(true),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let draft_task_id = disp_c.created_task_id.expect("draft_c created_task_id");
    let draft_item_id = disp_c.created_item_id.expect("draft_c created_item_id");

    let _item_c2: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{draft_task_id}/items",
            ws_c.workspace_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(2),
            depends_on: vec![draft_item_id.clone()],
            name: "Unbound Draft Skip Dependent".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "SINGLE_TURN",
                "prompt": "unbound-draft-skip-wake-prompt",
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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

    tokio::time::sleep(Duration::from_millis(150)).await;
    let detail_c_before: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_c.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail_c_before.workspace.status, WorkspaceStatus::Unbound);

    client
        .post(format!("{ctrl_url}/api/v1/items/{draft_item_id}/actions"))
        .json(&TaskItemActionRequest {
            action: TaskItemAction::Skip,
            reason: Some("skip draft blocker on unbound ws".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    wait_for_prompt_contains(&rec, "unbound-draft-skip-wake-prompt").await;
    let detail_c_after: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_c.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(detail_c_after.workspace.status, WorkspaceStatus::Unbound);
    assert_eq!(
        detail_c_after.workspace.assigned_node_id.as_deref(),
        Some("node-unbound-wake")
    );
    let c_blocker_after = detail_c_after
        .items
        .iter()
        .find(|it| it.item_id == draft_item_id)
        .unwrap();
    assert_eq!(c_blocker_after.status, TaskItemStatus::Skipped);
    let draft_c_after: DraftEntry = client
        .get(format!("{ctrl_url}/api/v1/drafts/{}", draft_c.draft_id))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(draft_c_after.status, DraftStatus::Completed);
    assert_eq!(
        draft_c_after.completed_by.as_deref(),
        Some("AUTO_ITEM_SKIPPED")
    );

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_and_pending_review_preserve_non_idle_pending_transition() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-ptr-e2e").await;

    // 1. Workspace with auto_review_mode = ON_RISKY: pre_checkpoint IDLE must report EvaluatingReview
    //    and transition straight into PendingReview/Reviewing without ever exposing bare IDLE.
    let ws_rev: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Pending Review Transition E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify zero bare-idle gap before review".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: Some(taskflow_proto::WorkspaceAutoReviewOverride {
                auto_review_mode: Some(taskflow_proto::AutoReviewMode::OnRisky),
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

    let t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_rev.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "modify code turn".into(),
            target_node_id: Some("node-ptr-e2e".into()),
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
    assert_ne!(t1.dispatched_action, "QUEUED");
    wait_for_prompt_contains(&rec, "modify code turn").await;
    wait_for_item_running(&client, &ctrl_url, &ws_rev.workspace_id).await;

    let det_active: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_rev.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let active_item = det_active
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap();

    // Send pre_checkpoint IDLE status report (simulating Agent fast report before checkpoint push).
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_rev.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det_active.workspace.current_epoch,
            instance_token: det_active.workspace.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(active_item.task_id.clone()),
            active_item_id: Some(active_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: det_active.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Immediately verify BOTH detail and list APIs report EVALUATING_REVIEW (never bare IDLE).
    let det_pre: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_rev.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(det_pre.workspace.status, WorkspaceStatus::Idle);
    assert_eq!(
        det_pre.workspace.pending_transition,
        Some(taskflow_proto::WorkspacePendingTransition::EvaluatingReview),
        "pre_checkpoint IDLE with auto_review_mode=ON_RISKY must expose EVALUATING_REVIEW"
    );
    let list_pre: Vec<taskflow_proto::Workspace> = client
        .get(format!("{ctrl_url}/api/v1/workspaces"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_in_list = list_pre
        .iter()
        .find(|w| w.workspace_id == ws_rev.workspace_id)
        .unwrap();
    assert_eq!(
        ws_in_list.pending_transition,
        Some(taskflow_proto::WorkspacePendingTransition::EvaluatingReview)
    );

    // 2. Workspace with auto_review_mode = OFF and NO queued turns converges cleanly to pending_transition = None.
    let ws_plain: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Plain Idle E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify plain idle has no pending_transition".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: Some(taskflow_proto::WorkspaceAutoReviewOverride {
                auto_review_mode: Some(taskflow_proto::AutoReviewMode::Off),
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
    bind_workspace_idle_on_node(
        &client,
        &ctrl_url,
        &ws_plain.workspace_id,
        "node-ptr-e2e",
        "bind plain",
    )
    .await;
    let det_plain: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_plain.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(det_plain.workspace.status, WorkspaceStatus::Idle);
    assert_eq!(det_plain.workspace.pending_transition, None);

    // 3. Submit turn on ws_plain, enqueue a follow-up turn, and pre_checkpoint IDLE must report SWITCHING_TASK.
    let tp1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_plain.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "plain-turn-1".into(),
            target_node_id: Some("node-ptr-e2e".into()),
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
    assert_ne!(tp1.dispatched_action, "QUEUED");
    wait_for_prompt_contains(&rec, "plain-turn-1").await;
    wait_for_item_running(&client, &ctrl_url, &ws_plain.workspace_id).await;

    let tp_q: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_plain.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "plain-queued-2".into(),
            target_node_id: Some("node-ptr-e2e".into()),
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
    assert_eq!(tp_q.dispatched_action, "QUEUED");

    let det_plain_active: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_plain.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let plain_item = det_plain_active
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_plain.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det_plain_active.workspace.current_epoch,
            instance_token: det_plain_active.workspace.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(plain_item.task_id.clone()),
            active_item_id: Some(plain_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: det_plain_active.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let det_plain_gap: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_plain.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(det_plain_gap.workspace.status, WorkspaceStatus::Idle);
    assert_eq!(
        det_plain_gap.workspace.pending_transition,
        Some(taskflow_proto::WorkspacePendingTransition::SwitchingTask),
        "pre_checkpoint IDLE with queued turn must expose SWITCHING_TASK"
    );

    // 4. [F-04] Non-multiturn WorkTask chain (item1 -> dependent auto_dispatch ACP_REVIEW item2)
    //    with auto_review_mode=OFF: pre_checkpoint Completed exposes PendingReview immediately;
    //    stale/wrong-epoch pre_checkpoint does not leak a transition marker.
    let ws_chain: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Chain Pending Review E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify F-04 chain pre_checkpoint PendingReview".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: Some(taskflow_proto::WorkspaceAutoReviewOverride {
                auto_review_mode: Some(taskflow_proto::AutoReviewMode::Off),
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
    bind_workspace_idle_on_node(
        &client,
        &ctrl_url,
        &ws_chain.workspace_id,
        "node-ptr-e2e",
        "bind chain",
    )
    .await;
    let chain_task: serde_json::Value = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws_chain.workspace_id
        ))
        .json(&serde_json::json!({
            "seq_order": 1,
            "name": "Chain Task",
            "goal_description": "",
            "priority": "P2",
            "task_params": {}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let chain_task_id = chain_task["task_id"].as_str().unwrap().to_string();
    let item1: serde_json::Value = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{chain_task_id}/items",
            ws_chain.workspace_id
        ))
        .json(&serde_json::json!({
            "step_index": 1,
            "depends_on": [],
            "name": "Code item",
            "exec_type": "SHELL",
            "driver_mode": "PTY_CONSOLE",
            "driver_config": { "auto_dispatch": false },
            "exec_command": "echo hi",
            "resumable": false,
            "cross_platform": true
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let item1_id = item1["item_id"].as_str().unwrap().to_string();
    let _item2: serde_json::Value = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{chain_task_id}/items",
            ws_chain.workspace_id
        ))
        .json(&serde_json::json!({
            "step_index": 2,
            "depends_on": [item1_id],
            "name": "Dependent ACP_REVIEW",
            "exec_type": "ACP_REVIEW",
            "driver_mode": "ACP_AGENT",
            "driver_config": { "auto_dispatch": true, "prompt": "review item1" },
            "exec_command": "",
            "resumable": false,
            "cross_platform": true
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let det_chain_init: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_chain.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Stale/wrong-epoch pre_checkpoint must NOT leak a transition marker.
    let stale_status = client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_chain.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det_chain_init.workspace.current_epoch + 9,
            instance_token: det_chain_init.workspace.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(chain_task_id.clone()),
            active_item_id: Some(item1_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: det_chain_init.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap();
    let _ = stale_status.status();
    let det_after_stale: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_chain.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(det_after_stale.workspace.pending_transition, None);

    // Valid pre_checkpoint Completed on item1 -> immediately exposes PendingReview on detail & list.
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_chain.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det_chain_init.workspace.current_epoch,
            instance_token: det_chain_init.workspace.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(chain_task_id.clone()),
            active_item_id: Some(item1_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: det_chain_init.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let det_chain_gap: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_chain.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(det_chain_gap.workspace.status, WorkspaceStatus::Idle);
    assert_eq!(
        det_chain_gap.workspace.pending_transition,
        Some(taskflow_proto::WorkspacePendingTransition::PendingReview)
    );
    let list_chain: Vec<taskflow_proto::Workspace> = client
        .get(format!("{ctrl_url}/api/v1/workspaces"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        list_chain
            .iter()
            .find(|w| w.workspace_id == ws_chain.workspace_id)
            .unwrap()
            .pending_transition,
        Some(taskflow_proto::WorkspacePendingTransition::PendingReview)
    );

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_wait_for_current_task_closure_across_complete_fail_cancel_timeout() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-closure-e2e").await;

    let make_off_ws = |name: &str| CreateWorkspaceRequest {
        default_acp_profile: None,
        acp_llm_endpoint_resource_id: None,
        acp_llm_extra_endpoint_resource_ids: vec![],
        workspace_id: None,
        name: name.into(),
        owner_group: "qa".into(),
        common_goal: "verify single-task closure gate across exit paths".into(),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "main".into(),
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
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        governance_bindings: vec![],
        auto_review_override: Some(taskflow_proto::WorkspaceAutoReviewOverride {
            auto_review_mode: Some(taskflow_proto::AutoReviewMode::Off),
            ..Default::default()
        }),
    };

    // Scenario A (normal completion) & Scenario B (failure).
    let ws_main: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&make_off_ws("Closure Complete & Fail E2E"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let t1: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_main.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "closure complete turn 1".into(),
            target_node_id: Some("node-closure-e2e".into()),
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
    assert_ne!(t1.dispatched_action, "QUEUED");
    wait_for_prompt_contains(&rec, "closure complete turn 1").await;
    wait_for_item_running(&client, &ctrl_url, &ws_main.workspace_id).await;

    let t2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_main.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "closure queued turn 2".into(),
            target_node_id: Some("node-closure-e2e".into()),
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
    assert_eq!(t2.dispatched_action, "QUEUED");
    let q2_id = t2.queued_turn.as_ref().unwrap().queue_id.clone();

    let det1: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_main.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let item1 = det1
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap()
        .clone();
    let tok1 = det1.workspace.instance_token.clone().unwrap();

    // Pre-checkpoint IDLE report before authoritative STATE_COMMIT must hold queued turn 2.
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_main.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det1.workspace.current_epoch,
            instance_token: tok1.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(item1.task_id.clone()),
            active_item_id: Some(item1.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: det1.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    tokio::time::sleep(Duration::from_millis(450)).await;
    assert!(
        !rec.prompts()
            .iter()
            .any(|p| p.contains("closure queued turn 2")),
        "queued turn 2 must NOT dispatch while turn 1 pre_checkpoint settlement is open"
    );

    // Promote with INTERRUPT_ACTIVE during pre_checkpoint settlement must fall back to queued.
    let promote_resp: taskflow_proto::PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q2_id}/promote",
            ws_main.workspace_id
        ))
        .json(&taskflow_proto::PromoteWorkspaceQueuedTurnRequest {
            interrupt_active: true,
            delivery_mode: Some(
                taskflow_proto::PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive,
            ),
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
    assert_eq!(promote_resp.action, "PROMOTED_FALLBACK_QUEUED");
    assert!(
        promote_resp
            .fallback_reason
            .as_deref()
            .is_some_and(|r| r.contains("当前任务正在收尾提交状态")),
        "unexpected promote fallback_reason: {:?}",
        promote_resp.fallback_reason
    );
    assert!(
        !rec.prompts()
            .iter()
            .any(|p| p.contains("closure queued turn 2")),
        "promote must NOT bypass pre_checkpoint settlement gate"
    );

    // Authoritative STATE_COMMIT closes turn 1 and releases turn 2.
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws_main.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: det1.workspace.current_epoch,
            context_revision: det1.workspace.context_revision + 1,
            instance_token: tok1,
            git_branch: "main".into(),
            git_commit_sha: "a".repeat(40),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(item1.task_id.clone()),
            trigger_item_id: Some(item1.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-closure-e2e".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: det1.workspace.runtime_seq + 2,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_prompt_contains(&rec, "closure queued turn 2").await;
    wait_for_item_running(&client, &ctrl_url, &ws_main.workspace_id).await;

    // Scenario B: Failure (pre_checkpoint Blocked, then final Blocked) must NOT drain turn 3.
    let t3: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_main.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "closure queued turn 3".into(),
            target_node_id: Some("node-closure-e2e".into()),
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
    assert_eq!(t3.dispatched_action, "QUEUED");

    let det2: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_main.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let item2 = det2
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap()
        .clone();
    let tok2 = det2.workspace.instance_token.clone().unwrap();

    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_main.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det2.workspace.current_epoch,
            instance_token: tok2.clone(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(item2.task_id.clone()),
            active_item_id: Some(item2.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("simulated pre-checkpoint failure".into()),
            disk_quota_exceeded: false,
            runtime_seq: det2.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        !rec.prompts()
            .iter()
            .any(|p| p.contains("closure queued turn 3")),
        "queued turn 3 must NOT dispatch during failure pre_checkpoint"
    );

    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_main.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det2.workspace.current_epoch,
            instance_token: tok2,
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(item2.task_id.clone()),
            active_item_id: Some(item2.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("simulated final failure".into()),
            disk_quota_exceeded: false,
            runtime_seq: det2.workspace.runtime_seq + 2,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        !rec.prompts()
            .iter()
            .any(|p| p.contains("closure queued turn 3")),
        "queued turn 3 must NOT auto-drain onto a BLOCKED workspace after failure"
    );

    // Scenario C: Timeout (INTERACTION_TIMEOUT_PAUSED) must NOT drain queued turn.
    let ws_to: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&make_off_ws("Closure Timeout E2E"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_to.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "closure timeout turn 1".into(),
            target_node_id: Some("node-closure-e2e".into()),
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
    wait_for_prompt_contains(&rec, "closure timeout turn 1").await;
    wait_for_item_running(&client, &ctrl_url, &ws_to.workspace_id).await;
    let t_to2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_to.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "closure timeout turn 2".into(),
            target_node_id: Some("node-closure-e2e".into()),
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
    assert_eq!(t_to2.dispatched_action, "QUEUED");
    let det_to: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_to.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let item_to = det_to
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap()
        .clone();
    let tok_to = det_to.workspace.instance_token.clone().unwrap();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_to.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det_to.workspace.current_epoch,
            instance_token: tok_to.clone(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(item_to.task_id.clone()),
            active_item_id: Some(item_to.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(25),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("INTERACTION_TIMEOUT_PAUSED".into()),
            disk_quota_exceeded: false,
            runtime_seq: det_to.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        !rec.prompts()
            .iter()
            .any(|p| p.contains("closure timeout turn 2")),
        "queued timeout turn 2 must NOT dispatch during timeout pre_checkpoint"
    );
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_to.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det_to.workspace.current_epoch,
            instance_token: tok_to,
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(item_to.task_id.clone()),
            active_item_id: Some(item_to.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(25),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("INTERACTION_TIMEOUT_PAUSED".into()),
            disk_quota_exceeded: false,
            runtime_seq: det_to.workspace.runtime_seq + 2,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        !rec.prompts()
            .iter()
            .any(|p| p.contains("closure timeout turn 2")),
        "queued timeout turn 2 must NOT dispatch after timeout closure"
    );

    // Scenario D: Cancel/Skip clears matching pre_checkpoint settlement and releases queued turn.
    let ws_cancel: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&make_off_ws("Closure Cancel E2E"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_cancel.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "closure cancel turn 1".into(),
            target_node_id: Some("node-closure-e2e".into()),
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
    wait_for_prompt_contains(&rec, "closure cancel turn 1").await;
    wait_for_item_running(&client, &ctrl_url, &ws_cancel.workspace_id).await;
    let t_c2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_cancel.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "closure cancel turn 2".into(),
            target_node_id: Some("node-closure-e2e".into()),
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
    assert_eq!(t_c2.dispatched_action, "QUEUED");
    let det_c: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_cancel.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let item_c = det_c
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap()
        .clone();
    let tok_c = det_c.workspace.instance_token.clone().unwrap();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws_cancel.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det_c.workspace.current_epoch,
            instance_token: tok_c,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(item_c.task_id.clone()),
            active_item_id: Some(item_c.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: det_c.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !rec.prompts()
            .iter()
            .any(|p| p.contains("closure cancel turn 2")),
        "queued cancel turn 2 must NOT dispatch while pre_checkpoint settlement is open"
    );

    client
        .post(format!(
            "{ctrl_url}/api/v1/items/{}/actions",
            item_c.item_id
        ))
        .json(&taskflow_proto::TaskItemActionRequest {
            action: taskflow_proto::TaskItemAction::Skip,
            reason: Some("cancel turn 1 to unblock queue".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_prompt_contains(&rec, "closure cancel turn 2").await;

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn rcy_8f73b9539a5c_f01_f02_f03_fencing_review_settlement_and_off_mode() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let db_url = format!("sqlite://{}", dir.path().join("control.db").display());
    let repo = taskflow_storage::TaskFlowRepo::connect(&db_url)
        .await
        .unwrap();
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-rcy8f-e2e").await;

    let make_ws = |name: &str, mode: taskflow_proto::AutoReviewMode| CreateWorkspaceRequest {
        default_acp_profile: None,
        acp_llm_endpoint_resource_id: None,
        acp_llm_extra_endpoint_resource_ids: vec![],
        workspace_id: None,
        name: name.into(),
        owner_group: "qa".into(),
        common_goal: "verify RCY-8F73B9539A5C fencing, off-mode transition, and review settlement"
            .into(),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "main".into(),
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
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        governance_bindings: vec![],
        auto_review_override: Some(taskflow_proto::WorkspaceAutoReviewOverride {
            auto_review_mode: Some(mode),
            ..Default::default()
        }),
    };

    // Part 1: [F-01] + [F-03] — background terminal report and stale/non-target STATE_COMMIT
    // must NOT clear pre_checkpoint settlement; AutoReviewMode::Off must expose SwitchingTask.
    let ws1: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&make_ws(
            "RCY8F Fencing Off Mode",
            taskflow_proto::AutoReviewMode::Off,
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "rcy8f turn 1".into(),
            target_node_id: Some("node-rcy8f-e2e".into()),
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
    wait_for_prompt_contains(&rec, "rcy8f turn 1").await;
    wait_for_item_running(&client, &ctrl_url, &ws1.workspace_id).await;

    let t2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "rcy8f queued turn 2".into(),
            target_node_id: Some("node-rcy8f-e2e".into()),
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
    assert_eq!(t2.dispatched_action, "QUEUED");

    let det1: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let item1 = det1
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap()
        .clone();
    let tok1 = det1.workspace.instance_token.clone().unwrap();
    let bg_item = repo
        .create_task_item(
            &ws1.workspace_id,
            &item1.task_id,
            taskflow_proto::CreateTaskItemRequest {
                item_id: None,
                step_index: Some(99),
                depends_on: vec![],
                name: "bg subsession".into(),
                exec_type: "SHELL".into(),
                driver_mode: taskflow_proto::ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({ "auto_dispatch": false })),
                exec_command: "echo bg".into(),
                quiesce_hook_cmd: None,
                env_overrides: std::collections::BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    // Pre-checkpoint IDLE report for turn 1 (seq = r+2).
    let pre_seq = det1.workspace.runtime_seq + 2;
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws1.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det1.workspace.current_epoch,
            instance_token: tok1.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(item1.task_id.clone()),
            active_item_id: Some(item1.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: pre_seq,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Background subsession terminal report (status=None, item_status=Completed, pre_checkpoint=false)
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws1.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det1.workspace.current_epoch,
            instance_token: tok1.clone(),
            status: None,
            active_task_id: Some(item1.task_id.clone()),
            active_item_id: Some(bg_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: pre_seq + 50,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Stale/non-target STATE_COMMIT (wrong trigger_item_id)
    let _ = client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws1.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: det1.workspace.current_epoch,
            context_revision: det1.workspace.context_revision + 1,
            instance_token: tok1.clone(),
            git_branch: "main".into(),
            git_commit_sha: "a".repeat(40),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(item1.task_id.clone()),
            trigger_item_id: Some(bg_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-rcy8f-e2e".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: pre_seq - 1,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !rec.prompts()
            .iter()
            .any(|p| p.contains("rcy8f queued turn 2")),
        "background terminal report or non-target STATE_COMMIT must NOT release turn 2"
    );
    let det_mid: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        det_mid.workspace.pending_transition,
        Some(taskflow_proto::WorkspacePendingTransition::SwitchingTask),
        "AutoReviewMode::Off must expose SwitchingTask rather than EvaluatingReview"
    );

    // Valid STATE_COMMIT for turn 1 releases turn 2.
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws1.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: det_mid.workspace.current_epoch,
            context_revision: det_mid.workspace.context_revision + 1,
            instance_token: tok1,
            git_branch: "main".into(),
            git_commit_sha: "c".repeat(40),
            context_digest_sha256: "d".repeat(64),
            trigger_task_id: Some(item1.task_id.clone()),
            trigger_item_id: Some(item1.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-rcy8f-e2e".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: pre_seq + 1,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_prompt_contains(&rec, "rcy8f queued turn 2").await;

    // Part 2: [F-02] — AWAITING_HUMAN review cycle must block remediate during in-flight
    // pre_checkpoint settlement, and skip must clear matching review-item settlement and drain queue.
    let ws2: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&make_ws(
            "RCY8F Review Settlement",
            taskflow_proto::AutoReviewMode::Off,
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws2.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "rcy8f rev source turn".into(),
            target_node_id: Some("node-rcy8f-e2e".into()),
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
    wait_for_prompt_contains(&rec, "rcy8f rev source turn").await;
    wait_for_item_running(&client, &ctrl_url, &ws2.workspace_id).await;

    let t_r2: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws2.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "rcy8f queued after skip".into(),
            target_node_id: Some("node-rcy8f-e2e".into()),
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
    assert_eq!(t_r2.dispatched_action, "QUEUED");

    let det2: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rev_item = det2
        .items
        .iter()
        .find(|it| it.status == TaskItemStatus::Running)
        .unwrap()
        .clone();
    let tok2 = det2.workspace.instance_token.clone().unwrap();
    let rev_cycle = taskflow_proto::WorkspaceReviewCycle {
        cycle_id: "RCY-8F-TEST".into(),
        workspace_id: ws2.workspace_id.clone(),
        source_kind: taskflow_proto::WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: rev_item.task_id.clone(),
        source_item_id: rev_item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: taskflow_proto::WorkspaceReviewCycleStatus::AwaitingHuman,
        trigger_tier: taskflow_proto::ReviewTriggerTier::Tier1,
        trigger_reasons: vec!["test".into()],
        review_base_commits: std::collections::BTreeMap::new(),
        review_target_commits: std::collections::BTreeMap::new(),
        dirty_fingerprint_before: None,
        current_review_item_id: Some(rev_item.item_id.clone()),
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 2,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 4,
        last_verdict: Some(taskflow_proto::ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 1,
        initial_p2_count: 0,
        round_metrics: vec![],
        findings: vec![taskflow_proto::ReviewFinding {
            id: "F-1".into(),
            severity: taskflow_proto::ReviewFindingSeverity::P1,
            category: "CONCURRENCY".into(),
            file: "src/lib.rs".into(),
            line_start: Some(1),
            line_end: Some(1),
            title: "test finding".into(),
            evidence: "ev".into(),
            fix_hint: "fix".into(),
            needs_human_decision: false,
            blocks_auto_remediate_reason: None,
        }],
        escalation_reason: Some("awaiting human".into()),
        last_summary: Some("needs fix".into()),
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: det2.workspace.current_epoch,
        context_revision: det2.workspace.context_revision,
        created_at: "2026-12-28T00:00:00Z".into(),
        updated_at: "2026-12-28T00:00:00Z".into(),
        finished_at: None,
    };
    repo.create_review_cycle_if_clear(&rev_cycle).await.unwrap();

    // Send pre_checkpoint IDLE report on rev_item to open settlement.
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws2.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: det2.workspace.current_epoch,
            instance_token: tok2,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(rev_item.task_id.clone()),
            active_item_id: Some(rev_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: det2.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Remediate must reject with 409 while pre_checkpoint settlement remains open.
    let rem_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/remediate",
            ws2.workspace_id, rev_cycle.cycle_id
        ))
        .json(&taskflow_proto::RemediateReviewCycleRequest {
            scope: Some(taskflow_proto::AutoRemediateMode::BlockingOnly),
            user_note: Some("try during open pre_checkpoint".into()),
        })
        .send()
        .await
        .unwrap();
    let rem_status = rem_resp.status();
    let rem_body = rem_resp.text().await.unwrap();
    assert_eq!(
        rem_status,
        reqwest::StatusCode::CONFLICT,
        "expected 409 Conflict during open pre_checkpoint settlement, got {rem_status}: {rem_body}"
    );
    assert!(
        rem_body.contains("finalizing active task closure"),
        "expected closure conflict message, got: {rem_body}"
    );

    // Skipping the review cycle clears matching settlement and dispatches queued turn.
    let skip_resp: taskflow_proto::ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/skip",
            ws2.workspace_id, rev_cycle.cycle_id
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
        taskflow_proto::WorkspaceReviewCycleStatus::CancelledByUser
    );
    wait_for_prompt_contains(&rec, "rcy8f queued after skip").await;

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn queued_turns_e2e_main_single_turn_work_task_allows_mid_turn_append_and_isolated_rejects() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-st-main").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Main SingleTurn Append E2E".into(),
            owner_group: "qa".into(),
            common_goal: "allow mid-turn append on main SINGLE_TURN and reject isolated".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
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

    bind_workspace_idle_on_node(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        "node-st-main",
        "bind for main SINGLE_TURN append",
    )
    .await;

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: None,
            name: "Draft WorkTask".into(),
            goal_description: "test main SINGLE_TURN mid-turn append".into(),
            priority: TaskPriority::P2,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Create main SINGLE_TURN item mirroring draft_http.rs (omitting permission_mode so default parity is tested).
    let main_item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            name: "Draft WorkTask Main".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "SINGLE_TURN",
                "prompt": "draft-work-task",
            })),
            exec_command: String::new(),
            resumable: true,
            depends_on: Vec::new(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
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

    wait_for_prompt_contains(&rec, "draft-work-task").await;
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;

    // 1. Direct composer append_if_active=true -> APPENDED_ACTIVE
    let direct_resp: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "mid-turn-direct".into(),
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
    assert_eq!(direct_resp.dispatched_action, "APPENDED_ACTIVE");
    assert!(direct_resp.fallback_reason.is_none());
    assert_eq!(
        rec.append_prompts(),
        vec!["main:mid-turn-direct".to_string()]
    );

    // 2. Queue turn then promote with APPEND_ACTIVE -> PROMOTED_AND_APPENDED
    let queued_resp: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "mid-turn-queued".into(),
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
    assert_eq!(queued_resp.dispatched_action, "QUEUED");
    let q_main_id = queued_resp.queued_turn.unwrap().queue_id;

    let promo_main: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_main_id}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(promo_main.action, "PROMOTED_AND_APPENDED");
    assert!(promo_main.fallback_reason.is_none());
    assert!(promo_main.queued_turns.is_empty());
    assert_eq!(
        rec.append_prompts(),
        vec![
            "main:mid-turn-direct".to_string(),
            "main:mid-turn-queued".to_string(),
        ]
    );
    assert_eq!(rec.interrupt_count(), 0);

    // Queue isolated draft-iso001 SINGLE_TURN item dependent on main_item before completing main_item
    // so the workspace never hits has_only_finished_items -> Completed and auto-dispatches iso_item next.
    let _iso_item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(2),
            name: "Isolated Draft Task".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "draft-iso001",
                "session_mode": "SINGLE_TURN",
                "prompt": "isolated-draft-task",
            })),
            exec_command: String::new(),
            resumable: true,
            depends_on: vec![main_item.item_id.clone()],
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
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

    // Complete main SINGLE_TURN item cleanly to Completed so Control dispatches isolated draft item.
    let detail_mid: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tok_mid = detail_mid.workspace.instance_token.clone().unwrap();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: detail_mid.workspace.current_epoch,
            instance_token: tok_mid.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(main_item.task_id.clone()),
            active_item_id: Some(main_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: detail_mid.workspace.runtime_seq + 1,
            pre_checkpoint: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: detail_mid.workspace.current_epoch,
            context_revision: detail_mid.workspace.context_revision + 1,
            instance_token: tok_mid,
            git_branch: "master".into(),
            git_commit_sha: "c".repeat(40),
            context_digest_sha256: "d".repeat(64),
            trigger_task_id: Some(main_item.task_id.clone()),
            trigger_item_id: Some(main_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: detail_mid.workspace.assigned_node_id,
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: detail_mid.workspace.runtime_seq + 2,
            item_status_already_reported: true,
            turn_changed_files: Vec::new(),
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

    // 3. Isolated draft-iso001 SINGLE_TURN item must reject both direct append and promote APPEND_ACTIVE.
    wait_for_prompt_contains(&rec, "isolated-draft-task").await;
    wait_for_item_running(&client, &ctrl_url, &ws.workspace_id).await;

    let append_count_before_iso = rec.append_prompts().len();
    let iso_direct: SubmitWorkspaceTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "isolated-direct".into(),
            session_key: Some("draft-iso001".into()),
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
    assert_eq!(iso_direct.dispatched_action, "QUEUED");
    let iso_direct_reason = iso_direct.fallback_reason.as_deref().unwrap_or("");
    assert!(
        iso_direct_reason.contains("隔离单轮任务"),
        "expected isolated single-turn fallback reason, got: {iso_direct_reason}"
    );
    assert_eq!(rec.append_prompts().len(), append_count_before_iso);

    let q_iso_id = iso_direct.queued_turn.unwrap().queue_id;
    let iso_promo: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{q_iso_id}/promote",
            ws.workspace_id
        ))
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(iso_promo.action, "PROMOTED_FALLBACK_QUEUED");
    let iso_promo_reason = iso_promo.fallback_reason.as_deref().unwrap_or("");
    assert!(
        iso_promo_reason.contains("隔离单轮任务"),
        "expected isolated single-turn promote fallback reason, got: {iso_promo_reason}"
    );
    assert_eq!(rec.append_prompts().len(), append_count_before_iso);

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn e2e_managed_subsession_review_barrier_auto_reclaim_and_sweep() {
    use taskflow_proto::{
        CreateManagedSubsessionRequest, CreateManagedSubsessionResponse, ManagedSubsessionStatus,
        ReclaimWorkspaceSubsessionsRequest, ReclaimWorkspaceSubsessionsResponse,
        ReviewCycleActionResponse, ReviewFinding, ReviewFindingSeverity, ReviewVerdict,
        WorkspaceReviewCycle, WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind,
    };

    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let db_url = format!("sqlite://{}", dir.path().join("control.db").display());
    let repo = taskflow_storage::TaskFlowRepo::connect(&db_url)
        .await
        .unwrap();
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-sub-reclaim").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Subsession Auto Reclaim E2E".into(),
            owner_group: "qa".into(),
            common_goal:
                "verify subsession review barrier promotion, self-heal, and unpurged sweep".into(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: Some(taskflow_proto::WorkspaceAutoReviewOverride {
                auto_review_mode: Some(taskflow_proto::AutoReviewMode::Off),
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

    bind_workspace_idle_on_node(
        &client,
        &ctrl_url,
        &ws.workspace_id,
        "node-sub-reclaim",
        "bind for subsession reclaim e2e",
    )
    .await;

    // 1) Create SUB-1 (unstarted) and simulate a blocking review cycle referencing SUB-1's item.
    let sub1: CreateManagedSubsessionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/subsessions",
            ws.workspace_id
        ))
        .json(&CreateManagedSubsessionRequest {
            title: "Slice Barrier".into(),
            goal: "finish slice while review barrier holds".into(),
            context_brief: None,
            context_files: vec![],
            focus_repos: vec![],
            agent_profile: Some("agy".into()),
            model: None,
            thought_level: None,
            permission_mode: None,
            prompt: "run slice 1".into(),
            trigger_immediately: Some(false),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let sub1_id = sub1.subsession.subsession_id.clone();
    let sub1_item_id = sub1.subsession.item_id.clone();
    let sub1_task_id = sub1.subsession.task_id.clone();
    let sub1_sk = sub1.subsession.session_key.clone();

    let det = repo.get_workspace(&ws.workspace_id).await.unwrap();
    let tok = det.instance_token.clone().unwrap();
    let rev_item = repo
        .create_task_item(
            &ws.workspace_id,
            &sub1_task_id,
            taskflow_proto::CreateTaskItemRequest {
                item_id: None,
                step_index: Some(90),
                depends_on: vec![],
                name: "Mock Blocking Review".into(),
                exec_type: "ACP_REVIEW".into(),
                driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "review-RCY-SUB-BARRIER",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "review",
                    "auto_dispatch": false,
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
    let rev_cycle = WorkspaceReviewCycle {
        cycle_id: "RCY-SUB-BARRIER".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::WorkTask,
        source_task_id: sub1_task_id.clone(),
        source_item_id: sub1_item_id.clone(),
        source_session_key: sub1_sk.clone(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::AwaitingHuman,
        trigger_tier: taskflow_proto::ReviewTriggerTier::Tier1,
        trigger_reasons: vec!["test barrier".into()],
        review_base_commits: Default::default(),
        review_target_commits: Default::default(),
        dirty_fingerprint_before: None,
        current_review_item_id: Some(rev_item.item_id.clone()),
        current_review_session_key: Some("review-RCY-SUB-BARRIER".into()),
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 0,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 0,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 1,
        initial_p2_count: 0,
        round_metrics: vec![],
        findings: vec![ReviewFinding {
            id: "F-1".into(),
            severity: ReviewFindingSeverity::P1,
            category: "CORRECTNESS".into(),
            file: "lib.rs".into(),
            line_start: Some(1),
            line_end: Some(1),
            title: "barrier test".into(),
            evidence: "ev".into(),
            fix_hint: "fix".into(),
            needs_human_decision: false,
            blocks_auto_remediate_reason: None,
        }],
        escalation_reason: Some("hold barrier".into()),
        last_summary: Some("holding".into()),
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: det.current_epoch,
        context_revision: det.context_revision,
        created_at: "2027-01-02T00:00:00Z".into(),
        updated_at: "2027-01-02T00:00:00Z".into(),
        finished_at: None,
    };
    repo.create_review_cycle_if_clear(&rev_cycle).await.unwrap();
    repo.mark_managed_subsession_running(&ws.workspace_id, &sub1_id)
        .await
        .unwrap();

    // Commit SUB-1 completion while review barrier holds (`review_holding == true`).
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: det.current_epoch,
            context_revision: det.context_revision + 1,
            instance_token: tok.clone(),
            git_branch: "master".into(),
            git_commit_sha: det
                .head_commit_sha
                .clone()
                .unwrap_or_else(|| "c".repeat(40)),
            context_digest_sha256: "d".repeat(64),
            trigger_task_id: Some(sub1_task_id.clone()),
            trigger_item_id: Some(sub1_item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-sub-reclaim".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({ "response_preview": "slice 1 done" })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: det.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // SUB-1 must promote to PENDING_MAIN_REVIEW even while review barrier holds, without waking main.
    let promoted_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = repo
            .get_managed_subsession(&ws.workspace_id, &sub1_id)
            .await
            .unwrap();
        if cur.status == ManagedSubsessionStatus::PendingMainReview {
            break;
        }
        assert!(
            tokio::time::Instant::now() < promoted_deadline,
            "SUB-1 should transition to PENDING_MAIN_REVIEW during review barrier, got {:?}",
            cur.status
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !rec.prompts().iter().any(|p| p.contains(&sub1_id)),
        "main must NOT be woken while blocking review cycle holds"
    );

    // Skipping the review cycle clears barrier and automatically wakes main to review SUB-1.
    let _: ReviewCycleActionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/review-cycles/{}/skip",
            ws.workspace_id, rev_cycle.cycle_id
        ))
        .json(&json!({ "reason": "clear barrier" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let wake_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        if rec.prompts().iter().any(|p| p.contains(&sub1_id)) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wake_deadline,
            "timed out waiting for main wake prompt containing {sub1_id:?}; got {:?}",
            rec.prompts()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Verify SUB-1 is REVIEWING with active review_item_id, and replaying STATE_COMMIT or late
    // Skipped report on SUB-1's item never reverts REVIEWING or clears review_item_id.
    let sub1_cur = repo
        .get_managed_subsession(&ws.workspace_id, &sub1_id)
        .await
        .unwrap();
    assert_eq!(sub1_cur.status, ManagedSubsessionStatus::Reviewing);
    let main_rev_id = sub1_cur
        .review_item_id
        .clone()
        .expect("REVIEWING subsession must hold main review_item_id");

    let ws_before_replay = repo.get_workspace(&ws.workspace_id).await.unwrap();
    let replay_rev = ws_before_replay.context_revision + 1;
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws.workspace_id
        ))
        .json(&CommitWorkspaceStateRequest {
            epoch: ws_before_replay.current_epoch,
            context_revision: replay_rev,
            instance_token: ws_before_replay.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: ws_before_replay
                .head_commit_sha
                .clone()
                .unwrap_or_else(|| "c".repeat(40)),
            context_digest_sha256: "e".repeat(64),
            trigger_task_id: Some(sub1_task_id.clone()),
            trigger_item_id: Some(sub1_item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-sub-reclaim".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({ "response_preview": "slice 1 replay" })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: ws_before_replay.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for_state_commit_eval_max_rev(&ws.workspace_id, replay_rev).await;

    let ws_before_late_rep = repo.get_workspace(&ws.workspace_id).await.unwrap();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: ws_before_late_rep.current_epoch,
            instance_token: ws_before_late_rep.instance_token.unwrap_or_default(),
            status: None,
            active_task_id: Some(sub1_task_id.clone()),
            active_item_id: Some(sub1_item_id.clone()),
            item_status: Some(TaskItemStatus::Skipped),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: Some("late skipped report".into()),
            runtime_seq: 0,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let sub1_after_replay = repo
        .get_managed_subsession(&ws.workspace_id, &sub1_id)
        .await
        .unwrap();
    assert_eq!(
        sub1_after_replay.status,
        ManagedSubsessionStatus::Reviewing,
        "replayed STATE_COMMIT / late Skipped report must not overwrite REVIEWING"
    );
    assert_eq!(
        sub1_after_replay.review_item_id.as_deref(),
        Some(main_rev_id.as_str()),
        "replayed STATE_COMMIT / late Skipped report must preserve review_item_id"
    );
    assert_eq!(
        rec.prompts()
            .iter()
            .filter(|p| p.contains(&sub1_id))
            .count(),
        1,
        "main must not be woken twice for SUB-1"
    );

    // Settle main's review turn to IDLE and ACCEPT sub1 before Part 2 so BuiltinGit commits succeed.
    let ws_after_wake = repo.get_workspace(&ws.workspace_id).await.unwrap();
    let rev_item_row = repo.get_task_item(&main_rev_id).await.unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_after_wake.current_epoch,
            instance_token: ws_after_wake.instance_token.unwrap_or_default(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(rev_item_row.task_id),
            active_item_id: Some(main_rev_id),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let accept_sub1: taskflow_proto::ReviewManagedSubsessionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/subsessions/{sub1_id}/review",
            ws.workspace_id
        ))
        .json(&taskflow_proto::ReviewManagedSubsessionRequest {
            decision: taskflow_proto::ManagedSubsessionReviewDecision::Accept,
            note: Some("accepted in e2e".into()),
            rework_instruction: None,
            context_brief_patch: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        accept_sub1.subsession.status,
        ManagedSubsessionStatus::Destroyed
    );
    assert!(accept_sub1.destroyed);

    // 2) Create SUB-2 (stuck RUNNING + COMPLETED item) and SUB-3 (unpurged CANCELLED);
    //    /subsessions/reclaim must sweep SUB-3 -> DESTROYED and self-heal SUB-2 -> PENDING_MAIN_REVIEW.
    let sub2: CreateManagedSubsessionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/subsessions",
            ws.workspace_id
        ))
        .json(&CreateManagedSubsessionRequest {
            title: "Slice Stuck Running".into(),
            goal: "self heal".into(),
            context_brief: None,
            context_files: vec![],
            focus_repos: vec![],
            agent_profile: Some("agy".into()),
            model: None,
            thought_level: None,
            permission_mode: None,
            prompt: "run slice 2".into(),
            trigger_immediately: Some(false),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    repo.mark_managed_subsession_running(&ws.workspace_id, &sub2.subsession.subsession_id)
        .await
        .unwrap();
    let ws_now = repo.get_workspace(&ws.workspace_id).await.unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_now.current_epoch,
            instance_token: ws_now.instance_token.unwrap_or_default(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(sub2.subsession.task_id.clone()),
            active_item_id: Some(sub2.subsession.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let sub3: CreateManagedSubsessionResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/subsessions",
            ws.workspace_id
        ))
        .json(&CreateManagedSubsessionRequest {
            title: "Slice Unpurged Cancelled".into(),
            goal: "sweep cancelled".into(),
            context_brief: None,
            context_files: vec![],
            focus_repos: vec![],
            agent_profile: Some("agy".into()),
            model: None,
            thought_level: None,
            permission_mode: None,
            prompt: "run slice 3".into(),
            trigger_immediately: Some(false),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    repo.mark_managed_subsession_cancelled(
        &ws.workspace_id,
        &sub3.subsession.subsession_id,
        Some("simulate transient purge failure"),
    )
    .await
    .unwrap();

    let pending_ws = repo
        .list_workspaces_with_pending_subsession_work()
        .await
        .unwrap();
    assert!(pending_ws.contains(&ws.workspace_id));

    let sweep_resp: ReclaimWorkspaceSubsessionsResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/subsessions/reclaim",
            ws.workspace_id
        ))
        .json(&ReclaimWorkspaceSubsessionsRequest {
            draft_ids: None,
            include_idle_acp_sessions: Some(false),
            sweep_legacy_closed: Some(false),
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
        sweep_resp
            .swept_destroyed_session_keys
            .contains(&sub3.subsession.session_key),
        "expected unpurged CANCELLED SUB-3 to be swept to DESTROYED, got: {sweep_resp:?}"
    );
    assert_eq!(
        repo.get_managed_subsession(&ws.workspace_id, &sub3.subsession.subsession_id)
            .await
            .unwrap()
            .status,
        ManagedSubsessionStatus::Destroyed
    );
    let sub2_after = repo
        .get_managed_subsession(&ws.workspace_id, &sub2.subsession.subsession_id)
        .await
        .unwrap();
    assert!(
        matches!(
            sub2_after.status,
            ManagedSubsessionStatus::PendingMainReview | ManagedSubsessionStatus::Reviewing
        ),
        "expected SUB-2 to self-heal from RUNNING to PENDING_MAIN_REVIEW or REVIEWING, got {:?} (sweep_resp={sweep_resp:?})",
        sub2_after.status
    );

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}
