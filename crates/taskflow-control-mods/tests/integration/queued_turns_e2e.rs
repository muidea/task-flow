#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use axum::{
    Json, Router,
    extract::{Path as AxumPath, State as AxumState},
    http::StatusCode,
    routing::{get, post},
};
use modorch::{
    ApplicationBuilder, ApplicationHandle, ComponentConfig, ComponentDescriptor, ComponentRef,
    DependencyResolution, ExecutionPolicy, FailurePolicy, FrameworkResult, HandlerRegistration,
    Lifecycle, Module, ModuleFactory, ServiceHandle, SetupContext, ShutdownContext,
    ShutdownOptions, config::CompositionConfig, prelude::async_trait,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use taskflow_agent_mods::agent_tunnel_client::{AgentTunnelClientConfig, run_tunnel_client_loop};
use taskflow_control_mods::{
    AgentTunnelFactory, AgentTunnelHub, AutoSchedulerFactory, BuiltinGitFactory,
    ControlHttpFactory, HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory,
    RuntimeHealthSlot, StateLedgerFactory,
};
use taskflow_proto::{
    ActivateWorkspaceRequest, ActivateWorkspaceResponse, AgentWorkspaceActionRequest,
    AgentWorkspaceActionResponse, CommitReason, CommitWorkspaceStateRequest,
    CreateWorkspaceRequest, DeleteWorkspaceQueuedTurnResponse, ExecuteWorkspaceItemRequest,
    ExecutionDriverMode, GitRepoSource, HostedWorkspaceSnapshot, ListWorkspaceQueuedTurnsResponse,
    NodeConnectionMode, NodeHealthStatus, NodeHeartbeatRequest, PromoteWorkspaceQueuedTurnResponse,
    SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, TaskItemStatus, TaskPriority,
    WorkerNodeView, WorkspaceAction, WorkspaceActionRequest, WorkspaceDetailResponse,
    WorkspaceInputAck, WorkspaceInputCommand, WorkspaceInputPayload, WorkspaceRetentionPolicy,
    WorkspaceStatus,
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

struct TunnelSpyFactory(Arc<OnceLock<ServiceHandle<AgentTunnelHub>>>);

fn tunnel_spy_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("tunnel-spy"));
    desc.requires = vec![ComponentRef::initiator("agent-tunnel")];
    desc.execution = ExecutionPolicy::Concurrent {
        max_in_flight: std::num::NonZeroUsize::new(1).expect("non-zero"),
    };
    desc.failure = FailurePolicy::FailFast;
    desc
}

impl ModuleFactory for TunnelSpyFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        tunnel_spy_descriptor()
    }

    fn validate_config(&self, _config: &ComponentConfig) -> FrameworkResult<()> {
        Ok(())
    }

    fn create(&self, _config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(TunnelSpyModule {
            slot: self.0.clone(),
        }))
    }
}

struct TunnelSpyModule {
    slot: Arc<OnceLock<ServiceHandle<AgentTunnelHub>>>,
}

#[async_trait]
impl Lifecycle for TunnelSpyModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let hub = ctx
            .services
            .get::<AgentTunnelHub>(&ComponentRef::initiator("agent-tunnel"), "agent-tunnel")?;
        let _ = self.slot.set(hub);
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        Ok(())
    }
}

impl Module for TunnelSpyModule {
    fn descriptor(&self) -> ComponentDescriptor {
        tunnel_spy_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        Ok(None)
    }
}

async fn start_control(root: &Path) -> (ApplicationHandle, String) {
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

[modules.tunnel-spy]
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
scan_interval_secs = 2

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
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-queued-turns-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();
    let tunnel_slot = Arc::new(OnceLock::new());

    let mut builder = ApplicationBuilder::new("taskflow-control-queued-turns-e2e");
    builder
        .register_initiator(StorageFactory)
        .unwrap()
        .register_initiator(BuiltinGitFactory)
        .unwrap()
        .register_initiator(AgentTunnelFactory)
        .unwrap()
        .register_module(TunnelSpyFactory(tunnel_slot))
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
}

impl MockAgentRecorder {
    fn prompts(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .map(|(_, p)| p.clone())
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

async fn spawn_mock_acp_agent_tunnel(
    client: &reqwest::Client,
    ctrl_url: &str,
    node_id: &str,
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
        let prompt = req
            .item
            .acp_driver_config()
            .map(|c| c.prompt)
            .unwrap_or_else(|| req.item.exec_command.clone());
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
    ) -> Json<WorkspaceInputAck> {
        if let WorkspaceInputPayload::SendTurn { prompt, .. } = cmd.payload {
            rec.events
                .lock()
                .unwrap()
                .push(("send_turn".to_string(), prompt));
        }
        Json(WorkspaceInputAck {
            accepted: true,
            deduplicated: false,
            epoch: cmd.expected_epoch,
            created_item_ids: Vec::new(),
        })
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
            "capability_tags": ["Process", "acp:agy"],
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

#[tokio::test]
async fn queued_turns_persist_and_auto_drain_fifo_after_turn_completes() {
    let dir = TempDir::new().unwrap();
    let (handle, ctrl_url) = start_control(dir.path()).await;
    let client = no_proxy_client();
    let (rec, guard) = spawn_mock_acp_agent_tunnel(&client, &ctrl_url, "node-q1").await;

    let ws: taskflow_proto::Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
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
    for _ in 0..40 {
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
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Complete Q1 -> Control automatically drains queued-2
    commit_active_item_session_idle(&client, &ctrl_url, &ws.workspace_id).await;
    let prompts = wait_for_prompt_count(&rec, 3).await;
    assert_eq!(prompts, vec!["turn-1", "queued-1", "queued-2"]);

    for _ in 0..40 {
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
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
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

    // Give scheduler a cycle to prove Paused does not auto-drain
    tokio::time::sleep(Duration::from_millis(600)).await;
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

    guard.shutdown().await;
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}
