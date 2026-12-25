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
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use taskflow_agent_mods::{
    AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory, SessionSupervisorFactory,
    agent_tunnel_client::{AgentTunnelClientConfig, run_tunnel_client_loop},
};
use taskflow_control_mods::{
    AgentTunnelFactory, AgentTunnelHub, AutoSchedulerFactory, BuiltinGitFactory,
    ControlHttpFactory, HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory,
    RuntimeHealthSlot, StateLedgerFactory,
};
use taskflow_proto::{
    ActivateWorkspaceRequest, ActivateWorkspaceResponse, AgentWorkspaceActionRequest,
    AgentWorkspaceActionResponse, CreateTaskItemRequest, CreateWorkTaskRequest,
    CreateWorkspaceRequest, ExecutionDriverMode, GitRepoSource, HostedWorkspaceSnapshot,
    MigrateWorkspaceRequest, MigrationMode, MigrationOrder, MigrationPhase, NodeConnectionMode,
    NodeHealthStatus, NodeHeartbeatRequest, ReportWorkspaceStatusRequest, TaskItem, TaskItemStatus,
    TaskPriority, WorkTask, WorkerNodeView, Workspace, WorkspaceAction, WorkspaceActionRequest,
    WorkspaceDetailResponse, WorkspaceRetentionPolicy, WorkspaceStatus,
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

async fn start_control(
    root: &Path,
) -> (
    ApplicationHandle,
    String,
    Arc<OnceLock<ServiceHandle<AgentTunnelHub>>>,
) {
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
name = "taskflow-control-blocked-retry-e2e"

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
enabled = false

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
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-blocked-retry-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();
    let tunnel_slot = Arc::new(OnceLock::new());

    let mut builder = ApplicationBuilder::new("taskflow-control-blocked-retry-e2e");
    builder
        .register_initiator(StorageFactory)
        .unwrap()
        .register_initiator(BuiltinGitFactory)
        .unwrap()
        .register_initiator(AgentTunnelFactory)
        .unwrap()
        .register_module(TunnelSpyFactory(tunnel_slot.clone()))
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
    (handle, format!("http://{addr}"), tunnel_slot)
}

#[derive(Clone, Default)]
struct MockAgentState {
    fail_action: Arc<AtomicBool>,
    fail_exec: Arc<AtomicBool>,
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
    let rt_node_id = node_id.to_string();

    async fn handle_activate(
        Json(req): Json<ActivateWorkspaceRequest>,
    ) -> Json<ActivateWorkspaceResponse> {
        let initial_status = if req.runtime_spec.active_item.is_some() {
            WorkspaceStatus::Active
        } else {
            WorkspaceStatus::Idle
        };
        Json(ActivateWorkspaceResponse {
            workspace_id: req.workspace_id,
            epoch: req.new_epoch,
            git_branch: req.source_branch.unwrap_or_else(|| "main".to_string()),
            checked_out_sha: req.checkout_sha.unwrap_or_else(|| "deadbeef".to_string()),
            context_digest_sha256: req
                .expected_context_digest
                .unwrap_or_else(|| "ctx0".to_string()),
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
        AxumState(st): AxumState<MockAgentState>,
        AxumPath(ws_id): AxumPath<String>,
        Json(req): Json<AgentWorkspaceActionRequest>,
    ) -> Result<Json<AgentWorkspaceActionResponse>, (StatusCode, String)> {
        if st.fail_action.load(Ordering::Acquire) {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "injected mock /action failure".to_string(),
            ));
        }
        let target_status = if req.action == WorkspaceAction::Pause {
            WorkspaceStatus::Paused
        } else {
            WorkspaceStatus::Idle
        };
        Ok(Json(AgentWorkspaceActionResponse {
            workspace_id: ws_id,
            status: target_status,
            commit_sha: Some("deadbeef".to_string()),
            context_digest_sha256: None,
        }))
    }

    async fn handle_execute(
        AxumState(st): AxumState<MockAgentState>,
        AxumPath(_ws_id): AxumPath<String>,
        Json(_body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        if st.fail_exec.load(Ordering::Acquire) {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "injected execute failure" })),
            );
        }
        (StatusCode::ACCEPTED, Json(json!({ "accepted": true })))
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
                last_activity_at: "2026-12-14T10:00:00Z".to_string(),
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
        .route("/agent/v1/workspaces/{ws_id}/runtime", get(handle_runtime))
        .with_state(state.clone());

    client
        .post(format!("{ctrl_url}/api/v1/nodes"))
        .json(&json!({
            "node_id": node_id,
            "name": "Mock Tunnel",
            "endpoint": format!("tunnel://{node_id}"),
            "zone": "AZ-1",
            "capability_tags": ["Process"],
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
                state,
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

async fn start_tunnel_agent(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
) -> ApplicationHandle {
    let upd_state_dir = scratch_root.join(format!("update-state-{node_id}"));
    std::fs::create_dir_all(&upd_state_dir).unwrap();
    let toml_text = format!(
        r#"
[application]
name = "taskflow-agent-{node_id}"

[initiators.git-workspace]
enabled = true
[initiators.git-workspace.config]
workspace_root = "{}"
scratch_root = "{}"

[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "{node_id}"
control_url = "{control_url}"
safepoint_interval_secs = 2
auto_detect_acp_agents = false

[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "{node_id}"
node_name = "Tunnel {node_id}"
advertise_endpoint = "tunnel://{node_id}"
zone = "AZ-Test"
capability_tags = ["Process", "Git-Sync"]
max_slots = 4
control_url = "{control_url}"
interval_secs = 1
auto_register = true
workspace_root = "{}"

[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "127.0.0.1:0"
control_url = "{control_url}"
node_id = "{node_id}"
update_state_dir = "{}"

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 15
"#,
        toml_path(workspace_root),
        toml_path(scratch_root),
        toml_path(workspace_root),
        toml_path(&upd_state_dir),
    );
    let comp = CompositionConfig::parse(&toml_text).unwrap();
    let mut builder = ApplicationBuilder::new(format!("taskflow-agent-{node_id}"));
    builder
        .register_initiator(GitWorkspaceFactory)
        .unwrap()
        .register_module(SessionSupervisorFactory)
        .unwrap()
        .register_module(HeartbeatReporterFactory)
        .unwrap()
        .register_module(AgentRpcFactory::default())
        .unwrap();
    builder
        .selection(comp.selection().unwrap())
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(256, 64)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap()
}

async fn dispatch_to_node_and_wait(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
    node_id: &str,
) {
    let resp = client
        .post(format!("{ctrl_url}/api/v1/workspaces/{ws_id}/migrate"))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some(node_id.to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "blocked-retry-e2e".to_string(),
            reason: "bind test node".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let order: MigrationOrder = resp.json().await.unwrap();
    for _ in 0..200 {
        let cur: MigrationOrder = client
            .get(format!("{ctrl_url}/api/v1/migrations/{}", order.order_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        match cur.phase {
            MigrationPhase::Succeeded => return,
            MigrationPhase::Failed | MigrationPhase::RolledBack => {
                panic!("migration failed: {:?}", cur.error_detail);
            }
            _ => tokio::time::sleep(Duration::from_millis(60)).await,
        }
    }
    panic!("migration {} timed out", order.order_id);
}

#[tokio::test]
async fn e2e_blocked_start_failure_rolls_back_to_blocked_not_paused_and_tunnel_preflight_blocks_offline_start()
 {
    let tmp = TempDir::new().unwrap();
    let (ctrl, ctrl_url, tunnel_slot) = start_control(&tmp.path().join("ctrl")).await;
    let client = no_proxy_client();

    // 1. Register mock tunnel agent whose /action can fail on demand.
    let (mock_state, mock_srv) =
        spawn_mock_agent_tunnel(&client, &ctrl_url, "node-mock-direct").await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Blocked Rollback E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify rollback".into(),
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
    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Task".into(),
            goal_description: "fail and retry".into(),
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
    let item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Step 1".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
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

    dispatch_to_node_and_wait(&client, &ctrl_url, &ws.workspace_id, "node-mock-direct").await;
    let bound_ws: Workspace = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json::<WorkspaceDetailResponse>()
        .await
        .unwrap()
        .workspace;

    // Report item Failed -> BLOCKED
    let blk_ws: Workspace = client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: bound_ws.current_epoch,
            instance_token: bound_ws.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("initial run failed".into()),
            disk_quota_exceeded: false,
            runtime_seq: 1,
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
    assert_eq!(blk_ws.status, WorkspaceStatus::Blocked);

    // Inject /action 500 failure -> START fails AND must roll back to BLOCKED + FAILED item (NOT PAUSED!)
    mock_state.fail_action.store(true, Ordering::Release);
    let fail_start = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: Some(blk_ws.version),
            reason: None,
        })
        .send()
        .await
        .unwrap();
    assert!(
        !fail_start.status().is_success(),
        "START when agent /action returns 500 must fail"
    );

    let after_fail: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        after_fail.workspace.status,
        WorkspaceStatus::Blocked,
        "failed BLOCKED -> START must roll back to BLOCKED, never PAUSED"
    );
    assert_eq!(
        after_fail.items[0].status,
        TaskItemStatus::Failed,
        "failed BLOCKED -> START rollback must restore TaskItemStatus::Failed"
    );

    // Clear /action fault and retry START -> succeeds cleanly!
    mock_state.fail_action.store(false, Ordering::Release);
    let ok_start: Workspace = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: Some(after_fail.workspace.version),
            reason: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(ok_start.status, WorkspaceStatus::Blocked);

    // 2. Reverse-tunnel offline preflight on START:
    let agent_ws_dir = tmp.path().join("agent-ws");
    let agent_scratch_dir = tmp.path().join("agent-scratch");
    std::fs::create_dir_all(&agent_ws_dir).unwrap();
    std::fs::create_dir_all(&agent_scratch_dir).unwrap();
    let tun_agent = start_tunnel_agent(
        "node-tunnel-off",
        &agent_ws_dir,
        &agent_scratch_dir,
        &ctrl_url,
    )
    .await;

    // Wait for tunnel node to be online & tunnel_connected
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
            n.node.node_id == "node-tunnel-off"
                && n.connection_mode == NodeConnectionMode::Tunnel
                && n.tunnel_connected
                && n.node.health_status == NodeHealthStatus::Healthy
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    let ws_tun: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Tunnel Preflight E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify tunnel preflight".into(),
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
    dispatch_to_node_and_wait(&client, &ctrl_url, &ws_tun.workspace_id, "node-tunnel-off").await;

    // Stop tunnel agent and wait until hub sees tunnel disconnected (while node stays Healthy in DB).
    let _ = tun_agent.shutdown_checked(ShutdownOptions::default()).await;
    let hub = {
        let lease = tunnel_slot.get().unwrap().acquire().unwrap();
        (*lease).clone()
    };
    for _ in 0..80 {
        if !hub.is_connected("node-tunnel-off").await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    assert!(!hub.is_connected("node-tunnel-off").await);

    let tun_before: Workspace = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_tun.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json::<WorkspaceDetailResponse>()
        .await
        .unwrap()
        .workspace;
    let preflight_reject = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws_tun.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: Some(tun_before.version),
            reason: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(
        preflight_reject.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "offline reverse tunnel START must fail fast with 400 ERR_NODE_NOT_SCHEDULABLE"
    );
    let reject_body = preflight_reject.text().await.unwrap_or_default();
    assert!(
        reject_body.contains("reverse tunnel is offline"),
        "unexpected preflight error body: {reject_body}"
    );
    let tun_after: Workspace = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_tun.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json::<WorkspaceDetailResponse>()
        .await
        .unwrap()
        .workspace;
    assert_eq!(
        tun_after.version, tun_before.version,
        "offline tunnel preflight must reject before mutating workspace DB version"
    );

    mock_srv.shutdown().await;
    let _ = ctrl.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn e2e_start_with_no_auto_dispatchable_item_converges_to_idle_not_phantom_active() {
    let tmp = TempDir::new().unwrap();
    let (ctrl, ctrl_url, _) = start_control(&tmp.path().join("ctrl")).await;
    let client = no_proxy_client();
    let (_mock_state, mock_srv) =
        spawn_mock_agent_tunnel(&client, &ctrl_url, "node-mock-direct").await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "No Phantom Active E2E".into(),
            owner_group: "qa".into(),
            common_goal: "verify idle convergence".into(),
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
    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Manual Only Task".into(),
            goal_description: "stay idle".into(),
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
    let item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Manual Step".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: Some(json!({ "auto_dispatch": false })),
            exec_command: "echo manual".into(),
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

    dispatch_to_node_and_wait(&client, &ctrl_url, &ws.workspace_id, "node-mock-direct").await;
    let bound_ws: Workspace = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json::<WorkspaceDetailResponse>()
        .await
        .unwrap()
        .workspace;
    assert_eq!(bound_ws.status, WorkspaceStatus::Idle);

    // 1) Click START on IDLE workspace with no auto-dispatchable item -> must return IDLE, never phantom ACTIVE.
    let started_from_idle: Workspace = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: Some(bound_ws.version),
            reason: None,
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
        started_from_idle.status,
        WorkspaceStatus::Idle,
        "IDLE -> START with no runnable auto-dispatch item must converge to IDLE, not phantom ACTIVE"
    );

    // 2) Report that item FAILED (BLOCKED), then click START -> recovers to READY(auto_dispatch=false) -> IdleOrSkipped -> must converge to IDLE!
    let blk_ws: Workspace = client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/report",
            ws.workspace_id
        ))
        .json(&ReportWorkspaceStatusRequest {
            epoch: started_from_idle.current_epoch,
            instance_token: started_from_idle.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("manual step failed".into()),
            disk_quota_exceeded: false,
            runtime_seq: 2,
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
    assert_eq!(blk_ws.status, WorkspaceStatus::Blocked);

    let started_from_blocked: Workspace = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: Some(blk_ws.version),
            reason: None,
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
        started_from_blocked.status,
        WorkspaceStatus::Idle,
        "BLOCKED -> START with no auto-dispatchable item must converge to IDLE, not phantom ACTIVE"
    );

    mock_srv.shutdown().await;
    let _ = ctrl.shutdown_checked(ShutdownOptions::default()).await;
}
