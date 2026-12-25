#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use futures_util::StreamExt;
use modorch::{
    ApplicationBuilder, ApplicationHandle, ComponentConfig, ComponentDescriptor, ComponentRef,
    DependencyResolution, ExecutionPolicy, FailurePolicy, FrameworkResult, HandlerRegistration,
    Lifecycle, Module, ModuleFactory, ServiceHandle, SetupContext, ShutdownContext,
    ShutdownOptions, ShutdownReceipt, config::CompositionConfig, prelude::async_trait,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};
use taskflow_agent_mods::{
    AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory, SessionSupervisorFactory,
};
use taskflow_control_mods::{
    AgentTunnelFactory, AgentTunnelHub, AutoSchedulerFactory, BuiltinGitFactory,
    ControlHttpFactory, HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory,
    RuntimeHealthSlot, StateLedgerFactory,
};
use taskflow_proto::{
    ApiErrorBody, AuthoritativeWorkspaceState, ContextInspectorResponse, CreateTaskItemRequest,
    CreateWorkTaskRequest, CreateWorkspaceRequest, DataRepoSyncPolicy, ExecutionDriverMode,
    GitRepoSource, HostedWorkspaceReport, HostedWorkspaceSnapshot, InteractionPromptKind,
    MigrateWorkspaceRequest, MigrationMode, MigrationOrder, MigrationPhase,
    MkdirWorkspaceFileRequest, NodeAdminStatus, NodeHealthStatus, NodeHeartbeatRequest,
    NodeHeartbeatResponse, ProcessDataStoreConfig, PushDataRepoResponse,
    PutWorkspaceFileContentRequest, RenameWorkspaceFileRequest, StreamTicketResponse, TaskItem,
    TaskItemStatus, TaskPriority, UpsertWorkspaceContextFilesRequest, WorkTask, WorkerNodeView,
    Workspace, WorkspaceAction, WorkspaceActionRequest, WorkspaceDetailResponse,
    WorkspaceFileConflictResponse, WorkspaceFileContentResponse, WorkspaceFileMutationResponse,
    WorkspaceFileSearchResponse, WorkspaceFileSource, WorkspaceFileTreeResponse,
    WorkspaceInputCommand, WorkspaceInputPayload, WorkspaceRetentionPolicy, WorkspaceSeedFile,
    WorkspaceStatus,
};
use taskflow_storage::StorageFactory;
use tempfile::TempDir;

fn toml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn no_proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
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

async fn tunnel_send_agent(
    hub_slot: &OnceLock<ServiceHandle<AgentTunnelHub>>,
    node_id: &str,
    method: &str,
    path: &str,
    cluster_token: Option<&str>,
    json_body: Option<Value>,
) -> (axum::http::StatusCode, Vec<u8>) {
    let hub = {
        let lease = hub_slot.get().unwrap().acquire().unwrap();
        (*lease).clone()
    };
    let sess = hub.get_session(node_id).await.unwrap();
    let mut headers = Vec::new();
    if let Some(tok) = cluster_token {
        headers.push(("x-taskflow-cluster-token".to_string(), tok.to_string()));
    }
    let body = if let Some(val) = json_body {
        headers.push(("content-type".to_string(), "application/json".to_string()));
        axum::body::Bytes::from(serde_json::to_vec(&val).unwrap())
    } else {
        axum::body::Bytes::new()
    };
    let resp = sess
        .send_request(method, path, headers, body, Some(Duration::from_secs(15)))
        .await
        .unwrap();
    let mut out = Vec::new();
    if let Some(mut stream) = resp.body {
        while let Some(chunk) = stream.next().await {
            out.extend_from_slice(&chunk.unwrap());
        }
    }
    (resp.status, out)
}

async fn start_control(
    root: &Path,
    admin_token: Option<&str>,
    cluster_token: Option<&str>,
) -> (ApplicationHandle, String) {
    start_control_on_addr(root, admin_token, cluster_token, "127.0.0.1:0").await
}

async fn start_control_with_hub(
    root: &Path,
    admin_token: Option<&str>,
    cluster_token: Option<&str>,
) -> (
    ApplicationHandle,
    String,
    Arc<OnceLock<ServiceHandle<AgentTunnelHub>>>,
) {
    start_control_on_addr_with_hub(root, admin_token, cluster_token, "127.0.0.1:0").await
}

async fn start_control_on_addr(
    root: &Path,
    admin_token: Option<&str>,
    cluster_token: Option<&str>,
    listen_addr: &str,
) -> (ApplicationHandle, String) {
    let (handle, url, _hub) =
        start_control_on_addr_with_hub(root, admin_token, cluster_token, listen_addr).await;
    (handle, url)
}

async fn start_control_on_addr_with_hub(
    root: &Path,
    admin_token: Option<&str>,
    cluster_token: Option<&str>,
    listen_addr: &str,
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

    let adm_line = admin_token
        .map(|t| format!("admin_api_token = \"{t}\"\n"))
        .unwrap_or_default();
    let cls_line = cluster_token
        .map(|t| format!("cluster_token = \"{t}\"\n"))
        .unwrap_or_default();

    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-e2e"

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
[modules.hosting-proxy.config]
{cls_line}

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = true
{cls_line}

[modules.auto-scheduler]
enabled = false

[modules.control-http]
enabled = true
[modules.control-http.config]
listen_addr = "{listen_addr}"
enable_ui = false
update_cache_dir = "{}"
update_backup_dir = "{}"
update_state_dir = "{}"
update_check_interval_secs = 0
{adm_line}{cls_line}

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
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();
    let tunnel_slot = Arc::new(OnceLock::new());

    let mut builder = ApplicationBuilder::new("taskflow-control-e2e");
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

async fn start_agent(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    cluster_token: Option<&str>,
) -> (ApplicationHandle, String) {
    start_agent_with_acp(
        node_id,
        workspace_root,
        scratch_root,
        control_url,
        cluster_token,
        false,
        "",
    )
    .await
}

async fn start_agent_with_acp(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    cluster_token: Option<&str>,
    auto_detect_acp_agents: bool,
    agent_profiles_toml: &str,
) -> (ApplicationHandle, String) {
    start_agent_with_options(
        node_id,
        workspace_root,
        scratch_root,
        control_url,
        cluster_token,
        auto_detect_acp_agents,
        agent_profiles_toml,
        "",
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_agent_with_options(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    cluster_token: Option<&str>,
    auto_detect_acp_agents: bool,
    agent_profiles_toml: &str,
    git_workspace_extra_toml: &str,
) -> (ApplicationHandle, String) {
    let cls_line = cluster_token
        .map(|t| format!("cluster_token = \"{t}\"\n"))
        .unwrap_or_default();

    let endpoint = format!("tunnel://{node_id}");
    let toml_text = format!(
        r#"
[application]
name = "taskflow-agent-{node_id}"

[initiators.git-workspace]
enabled = true
[initiators.git-workspace.config]
workspace_root = "{}"
scratch_root = "{}"
{git_workspace_extra_toml}

[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "{node_id}"
control_url = "{control_url}"
safepoint_interval_secs = 2
auto_detect_acp_agents = {auto_detect_acp_agents}
{cls_line}
{agent_profiles_toml}

[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "{node_id}"
node_name = "Worker {node_id}"
advertise_endpoint = "{endpoint}"
zone = "AZ-Test"
capability_tags = ["Process", "Git-Sync"]
max_slots = 4
control_url = "{control_url}"
interval_secs = 1
auto_register = true
workspace_root = "{}"
{cls_line}

[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "127.0.0.1:0"
update_state_dir = "{}"
control_url = "{control_url}"
node_id = "{node_id}"
{cls_line}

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
        toml_path(&scratch_root.join(format!("update-state-{node_id}"))),
    );

    let comp = CompositionConfig::parse(&toml_text).unwrap();
    let rpc_factory = AgentRpcFactory::default();
    let bound = rpc_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new(format!("taskflow-agent-{node_id}"));
    builder
        .register_initiator(GitWorkspaceFactory)
        .unwrap()
        .register_module(SessionSupervisorFactory)
        .unwrap()
        .register_module(HeartbeatReporterFactory)
        .unwrap()
        .register_module(rpc_factory)
        .unwrap();

    let handle = builder
        .selection(comp.selection().unwrap())
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(256, 64)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap_or_else(|err| panic!("start_agent_with_options({node_id}) failed: {err:?}"));
    let addr = bound.lock().unwrap().unwrap();
    (handle, format!("http://{addr}"))
}

async fn wait_nodes_healthy(
    client: &reqwest::Client,
    control_url: &str,
    bearer: Option<&str>,
    expected_ids: &[&str],
) {
    for _ in 0..100 {
        let mut req = client.get(format!("{control_url}/api/v1/nodes"));
        if let Some(tok) = bearer {
            req = req.bearer_auth(tok);
        }
        if let Ok(resp) = req.send().await {
            if resp.status().is_success() {
                if let Ok(nodes) = resp.json::<Vec<WorkerNodeView>>().await {
                    let all_ready = expected_ids.iter().all(|id| {
                        nodes.iter().any(|n| {
                            n.node.node_id == *id
                                && n.node.admin_status == NodeAdminStatus::Online
                                && n.node.health_status == NodeHealthStatus::Healthy
                                && n.tunnel_connected
                        })
                    });
                    if all_ready {
                        return;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    panic!("nodes {expected_ids:?} did not become ONLINE/HEALTHY with tunnel connected in time");
}

async fn wait_migration_succeeded(
    client: &reqwest::Client,
    control_url: &str,
    bearer: Option<&str>,
    order_id: &str,
) -> MigrationOrder {
    let mut last_phase: Option<MigrationPhase> = None;
    let mut last_err: Option<String> = None;
    for _ in 0..400 {
        let mut req = client.get(format!("{control_url}/api/v1/migrations/{order_id}"));
        if let Some(tok) = bearer {
            req = req.bearer_auth(tok);
        }
        if let Ok(resp) = req.send().await {
            if resp.status().is_success() {
                if let Ok(order) = resp.json::<MigrationOrder>().await {
                    last_phase = Some(order.phase);
                    last_err = order.error_detail.clone();
                    match order.phase {
                        MigrationPhase::Succeeded => return order,
                        MigrationPhase::Failed | MigrationPhase::RolledBack => {
                            panic!(
                                "migration {order_id} ended in {:?}: {:?}",
                                order.phase, order.error_detail
                            );
                        }
                        _ => {}
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    panic!(
        "migration {order_id} did not reach SUCCEEDED in time (last_phase={last_phase:?}, last_error={last_err:?})"
    );
}

async fn post_workspace_action_with_version_retry(
    client: &reqwest::Client,
    ctrl_url: &str,
    admin_tok: &str,
    workspace_id: &str,
    action: WorkspaceAction,
    mut expected_version: i64,
    reason: &str,
) -> reqwest::StatusCode {
    let mut last_status = reqwest::StatusCode::INTERNAL_SERVER_ERROR;
    for _ in 0..3 {
        let resp = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{workspace_id}/actions"
            ))
            .bearer_auth(admin_tok)
            .json(&WorkspaceActionRequest {
                action,
                expected_version: Some(expected_version),
                reason: Some(reason.to_string()),
            })
            .send()
            .await
            .unwrap();
        last_status = resp.status();
        if last_status != reqwest::StatusCode::CONFLICT {
            break;
        }
        let refreshed: Value = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{workspace_id}"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        expected_version = refreshed["workspace"]["version"]
            .as_i64()
            .unwrap_or(expected_version);
    }
    last_status
}

async fn create_ws_with_single_item(
    client: &reqwest::Client,
    control_url: &str,
    bearer: Option<&str>,
    ws_req: CreateWorkspaceRequest,
    item_req: CreateTaskItemRequest,
) -> (Workspace, WorkTask, TaskItem) {
    let mut b1 = client.post(format!("{control_url}/api/v1/workspaces"));
    if let Some(tok) = bearer {
        b1 = b1.bearer_auth(tok);
    }
    let r1 = b1.json(&ws_req).send().await.unwrap();
    assert_eq!(r1.status(), reqwest::StatusCode::CREATED);
    let ws: Workspace = r1.json().await.unwrap();

    let mut b2 = client.post(format!(
        "{control_url}/api/v1/workspaces/{}/tasks",
        ws.workspace_id
    ));
    if let Some(tok) = bearer {
        b2 = b2.bearer_auth(tok);
    }
    let r2 = b2
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Main Phase".to_string(),
            goal_description: "Execute workspace task".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), reqwest::StatusCode::CREATED);
    let task: WorkTask = r2.json().await.unwrap();

    let mut b3 = client.post(format!(
        "{control_url}/api/v1/workspaces/{}/tasks/{}/items",
        ws.workspace_id, task.task_id
    ));
    if let Some(tok) = bearer {
        b3 = b3.bearer_auth(tok);
    }
    let r3 = b3.json(&item_req).send().await.unwrap();
    assert_eq!(r3.status(), reqwest::StatusCode::CREATED);
    let item: TaskItem = r3.json().await.unwrap();

    (ws, task, item)
}

#[test]
fn config_files_parse_cleanly() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    let ctrl_toml = std::fs::read_to_string(repo_root.join("config/control.toml")).unwrap();
    let agent_toml = std::fs::read_to_string(repo_root.join("config/agent.toml")).unwrap();
    let ctrl_comp = CompositionConfig::parse(&ctrl_toml).unwrap();
    let agent_comp = CompositionConfig::parse(&agent_toml).unwrap();
    let ctrl_sel = ctrl_comp.selection().unwrap();
    assert!(
        ctrl_sel
            .components()
            .any(|c| c == &modorch::ComponentRef::initiator("builtin-git"))
    );
    assert!(
        ctrl_sel
            .components()
            .any(|c| c == &modorch::ComponentRef::module("hosting-proxy"))
    );
    assert!(
        ctrl_sel
            .components()
            .any(|c| c == &modorch::ComponentRef::module("auto-scheduler"))
    );
    assert_eq!(agent_comp.selection().unwrap().components().count(), 4);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_v2_workspace_sanitizer_sse_live_migration_and_bounce_back_gc() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("control");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let ws_b = temp.path().join("ws-b");
    let scratch_b = temp.path().join("scratch-b");
    let client = no_proxy_client();

    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, None, None).await;
    let (agent_a, _url_a) = start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, None).await;
    let (agent_b, _url_b) = start_agent("node-b", &ws_b, &scratch_b, &ctrl_url, None).await;
    wait_nodes_healthy(&client, &ctrl_url, None, &["node-a", "node-b"]).await;

    let cmd = "mkdir -p deliverables && \
               printf 'v1 report\\n' > deliverables/report.txt && \
               if [ \"${TASKFLOW_EPOCH}\" = \"1\" ]; then \
                 printf 'temp-junk\\n' > noise.tmp && \
                 ln -sf /etc/hosts bad_link; \
               fi && \
               printf 'ephemeral-scratch\\n' > \"$TASKFLOW_SCRATCH_DIR/temp.dat\" && \
               printf '\\033[32mSTEP1_READY\\033[0m\\n' && \
               sleep 30";

    let (ws, _task, item) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        None,
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Sanitizer & Migration E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Produce deliverable report cleanly".to_string(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["deliverables/**".to_string()],
                deny_globs: vec![],
                max_file_size_bytes: Some(1024 * 1024),
                total_max_bytes: Some(10 * 1024 * 1024),
                max_file_count: Some(50),
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".to_string()],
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
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Generate report & emit telemetry".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: cmd.to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        },
    )
    .await;

    // Dispatch to node-a (epoch 1).
    let disp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "initial dispatch".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert!(disp.status().is_success());
    let disp_order: MigrationOrder = disp.json().await.unwrap();
    let _ = wait_migration_succeeded(&client, &ctrl_url, None, &disp_order.order_id).await;

    // Poll /runtime until STEP1_READY appears.
    let mut ready_snap: Option<HostedWorkspaceSnapshot> = None;
    for _ in 0..80 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime?tail_lines=50",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let snap: HostedWorkspaceSnapshot = resp.json().await.unwrap();
            let combined: String = snap
                .recent_output_tail
                .iter()
                .map(|c| c.text.as_str())
                .collect();
            if combined.contains("STEP1_READY") {
                ready_snap = Some(snap);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    let snap = ready_snap.expect("runtime snapshot did not observe STEP1_READY");
    assert_eq!(snap.epoch, 1);
    assert!(snap.child_pid.is_some());
    assert!(ws_a.join("workspaces").join(&ws.workspace_id).exists());
    let epoch1_scratch = scratch_a
        .join("workspaces")
        .join(&ws.workspace_id)
        .join("runs")
        .join(&item.item_id)
        .join("attempt-1");
    assert!(epoch1_scratch.exists());

    // Issue real SSE ticket & verify live output event arrives over stream proxy.
    let tkt: StreamTicketResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream-ticket",
            ws.workspace_id
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sse_resp = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream?ticket={}&since_seq=0",
            ws.workspace_id, tkt.ticket
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), reqwest::StatusCode::OK);
    let mut stream = sse_resp.bytes_stream();
    let mut sse_buf = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(Ok(chunk))) =
            tokio::time::timeout(Duration::from_secs(2), stream.next()).await
        {
            sse_buf.push_str(&String::from_utf8_lossy(&chunk));
            if sse_buf.contains("STEP1_READY") {
                break;
            }
        } else {
            break;
        }
    }
    assert!(
        sse_buf.contains("STEP1_READY"),
        "expected SSE stream to relay STEP1_READY, got: {sse_buf}"
    );
    drop(stream);

    // Live Checkpoint Migration: node-a -> node-b (epoch 1 -> 2).
    let mig_ab_init: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "live migration A->B".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mig_ab = wait_migration_succeeded(&client, &ctrl_url, None, &mig_ab_init.order_id).await;
    assert_eq!(mig_ab.phase, MigrationPhase::Succeeded);
    assert_eq!(mig_ab.from_epoch, 1);
    assert_eq!(mig_ab.to_epoch, 2);

    // Scratch on node-a should have been cleaned up on exit/quiesce.
    assert!(!epoch1_scratch.exists());

    // Node B must keep deliverables/report.txt and MUST NOT have noise.tmp or bad_link!
    let active_b = ws_b.join("workspaces").join(&ws.workspace_id);
    assert_eq!(
        std::fs::read_to_string(active_b.join("deliverables/report.txt")).unwrap(),
        "v1 report\n"
    );
    assert!(!active_b.join("noise.tmp").exists());
    assert!(!active_b.join("bad_link").exists());

    // States must contain sealed commit digest & purged count >= 2 (noise.tmp + bad_link).
    let states: Vec<AuthoritativeWorkspaceState> = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/states",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(states.iter().any(|s| s.purged_ephemeral_count >= 2));

    // Context Inspector on Control Builtin-Git reads retained deliverable directly from committed tree.
    let ctx_resp: ContextInspectorResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context?file=deliverables/report.txt",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ctx_resp.selected_file_content.as_deref(),
        Some("v1 report\n")
    );
    assert!(ctx_resp.context_json.is_some());
    assert!(
        !ctx_resp
            .files
            .iter()
            .any(|f| f.path == "noise.tmp" || f.path == "bad_link")
    );

    // Bounce-back Migration: node-b -> node-a (epoch 2 -> 3).
    // Verifies expected_epoch-fenced GC does NOT delete active epoch 3 on node-a!
    let mig_ba_init: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "bounce back B->A".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mig_ba = wait_migration_succeeded(&client, &ctrl_url, None, &mig_ba_init.order_id).await;
    assert_eq!(mig_ba.phase, MigrationPhase::Succeeded);
    assert_eq!(mig_ba.from_epoch, 2);
    assert_eq!(mig_ba.to_epoch, 3);

    tokio::time::sleep(Duration::from_millis(300)).await;
    let active_a = ws_a.join("workspaces").join(&ws.workspace_id);
    assert!(active_a.join("deliverables/report.txt").exists());
    let snap_a: HostedWorkspaceSnapshot = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/runtime",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snap_a.epoch, 3);

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _receipt: ShutdownReceipt = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_v2_structured_ipc_ask_secret_propose_and_outcomes() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("control");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let client = no_proxy_client();

    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, None, None).await;
    let (agent_a, _url_a) = start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, None).await;
    wait_nodes_healthy(&client, &ctrl_url, None, &["node-a"]).await;

    let script_path = temp.path().join("ipc_worker.py");
    std::fs::write(
        &script_path,
        r#"
import json, os, socket, sys

addr = os.environ["TASKFLOW_IPC_ADDR"]
tok = os.environ["TASKFLOW_IPC_TOKEN"]
host, port = addr.rsplit(":", 1)
s = socket.create_connection((host, int(port)), timeout=15)
f = s.makefile("r", encoding="utf-8")

def send(obj):
    s.sendall((json.dumps(obj) + "\n").encode("utf-8"))

send({"type": "AUTH", "token": tok})
send({"type": "PROGRESS", "pct": 25, "stage": "ASKING_SECRET", "cursor": {"step": 1}})
print("Worker started IPC session", flush=True)

send({
    "type": "ASK_INPUT",
    "interaction_id": "INT-SECRET-1",
    "prompt_message": "Provide deploy secret",
    "prompt_kind": {"kind": "FREE_TEXT", "placeholder": "token", "secret": True}
})
reply = json.loads(f.readline())
assert reply["type"] == "INPUT_REPLY"
assert reply["response"]["text"] == "super-secret-xyz"

send({
    "type": "PROPOSE_ITEMS",
    "interaction_id": "INT-PROP-1",
    "prompt_message": "Approve post-deploy verification?",
    "proposed_items": [{
        "proposal_key": "verify-step",
        "name": "Post Verify",
        "exec_command": "mkdir -p out && printf 'verified\\n' > out/verify.txt",
        "driver_mode": "PTY_CONSOLE",
        "reason": "Confirm deployment output"
    }]
})
prop_reply = json.loads(f.readline())
assert prop_reply["type"] == "PROPOSAL_DECISION"
assert "verify-step" in prop_reply["approved_keys"]

send({
    "type": "OUTCOME_PATCH",
    "shared_facts": {"secret_received": True},
    "outcome": {"summary": "ipc phase complete", "code": 200}
})
send({"type": "PROGRESS", "pct": 100, "stage": "DONE", "cursor": {"step": 2}})
print("IPC item finished cleanly", flush=True)
"#,
    )
    .unwrap();

    let (ws, _task, item) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        None,
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Structured IPC & Proposal E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify secret prompt & item proposals".to_string(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["out/**".to_string()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: true,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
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
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "IPC Producer Item".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::StructuredIpc,
            driver_config: None,
            exec_command: format!("python3 '{}'", script_path.display()),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: true,
        },
    )
    .await;

    // Dispatch workspace -> starts STRUCTURED_IPC item.
    let disp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "dispatch ipc".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert!(disp.status().is_success());
    let disp_order: MigrationOrder = disp.json().await.unwrap();
    let _ = wait_migration_succeeded(&client, &ctrl_url, None, &disp_order.order_id).await;

    // Wait for AWAITING_INPUT (INT-SECRET-1).
    let mut got_secret_prompt = false;
    for _ in 0..80 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let snap: HostedWorkspaceSnapshot = resp.json().await.unwrap();
            if let Some(inter) = snap.pending_interaction {
                if inter.interaction_id == "INT-SECRET-1" {
                    assert!(matches!(
                        inter.prompt_kind,
                        InteractionPromptKind::FreeText { secret: true, .. }
                    ));
                    got_secret_prompt = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(got_secret_prompt, "did not observe INT-SECRET-1");

    // Answer secret prompt (must NOT echo into runtime logs).
    let ans = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: 1,
            idempotency_key: "sec-1".to_string(),
            payload: WorkspaceInputPayload::AnswerInteraction {
                item_id: item.item_id.clone(),
                interaction_id: "INT-SECRET-1".to_string(),
                response: json!({ "text": "super-secret-xyz" }),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(ans.status(), reqwest::StatusCode::OK);

    // Wait for PROPOSE_ITEMS interaction (INT-PROP-1).
    let mut got_prop_prompt = false;
    for _ in 0..80 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let snap: HostedWorkspaceSnapshot = resp.json().await.unwrap();
            if let Some(inter) = snap.pending_interaction {
                if inter.interaction_id == "INT-PROP-1" {
                    got_prop_prompt = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(got_prop_prompt, "did not observe INT-PROP-1");

    // Fail-closed guard: mismatched ApproveProposal interaction_id must return 409 Conflict
    // without mutating pending_interaction or unblocking the workspace.
    let wrong_prop_ans = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: 1,
            idempotency_key: "prop-wrong".to_string(),
            payload: WorkspaceInputPayload::ApproveProposal {
                interaction_id: "INT-PROP-WRONG".to_string(),
                approved_proposal_keys: vec!["verify-step".to_string()],
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_prop_ans.status(), reqwest::StatusCode::CONFLICT);
    let detail_after_wrong: taskflow_proto::WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail_after_wrong.items.len(), 1);
    assert_eq!(
        detail_after_wrong
            .workspace
            .pending_interaction
            .as_ref()
            .map(|p| p.interaction_id.as_str()),
        Some("INT-PROP-1")
    );

    let prop_ans = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: 1,
            idempotency_key: "prop-1".to_string(),
            payload: WorkspaceInputPayload::ApproveProposal {
                interaction_id: "INT-PROP-1".to_string(),
                approved_proposal_keys: vec!["verify-step".to_string()],
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(prop_ans.status(), reqwest::StatusCode::OK);
    let prop_ack: taskflow_proto::WorkspaceInputAck = prop_ans.json().await.unwrap();
    assert_eq!(prop_ack.created_item_ids.len(), 1);

    // Poll until Workspace completes BOTH the original IPC item AND the proposed follow-up item!
    let mut completed_detail: Option<taskflow_proto::WorkspaceDetailResponse> = None;
    for _ in 0..100 {
        let detail: taskflow_proto::WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if detail.workspace.status == WorkspaceStatus::Completed && detail.items.len() == 2 {
            completed_detail = Some(detail);
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let detail = completed_detail.expect("workspace did not complete with proposed follow-up item");
    assert!(
        detail
            .items
            .iter()
            .all(|i| i.status == TaskItemStatus::Completed)
    );
    assert!(detail.items.iter().any(|i| i.name == "Post Verify"));

    // Verify secret value NEVER appears in buffered console logs!
    let snap: HostedWorkspaceSnapshot = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/runtime",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let logs: String = snap
        .recent_output_tail
        .iter()
        .map(|c| c.text.as_str())
        .collect();
    assert!(!logs.contains("super-secret-xyz"));

    // Verify outcome JSON & verify.txt exist in Builtin-Git context inspector.
    let ctx_resp: ContextInspectorResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context?file=out/verify.txt",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ctx_resp.selected_file_content.as_deref(),
        Some("verified\n")
    );
    assert!(
        ctx_resp
            .outcomes
            .values()
            .any(|v| v.get("code") == Some(&json!(200)))
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_v2_cold_takeover_fencing_node_busy_and_auth_tokens() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("control");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let ws_b = temp.path().join("ws-b");
    let scratch_b = temp.path().join("scratch-b");
    let client = no_proxy_client();

    let admin_tok = "adm-secret-token";
    let cluster_tok = "cls-secret-token";

    let (ctrl_handle, ctrl_url, hub_slot) =
        start_control_with_hub(&ctrl_dir, Some(admin_tok), Some(cluster_tok)).await;
    let (agent_a, url_a) =
        start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, Some(cluster_tok)).await;
    let (agent_b, _url_b) =
        start_agent("node-b", &ws_b, &scratch_b, &ctrl_url, Some(cluster_tok)).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a", "node-b"]).await;

    // 1) Optional Admin/Cluster Auth enforcement.
    let auth_st: Value = client
        .get(format!("{ctrl_url}/api/v1/auth/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(auth_st["admin_auth_required"], json!(true));

    assert_eq!(
        client
            .get(format!("{ctrl_url}/api/v1/workspaces"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(format!("{ctrl_url}/internal/v1/nodes"))
            .json(&json!({
                "name": "unauth-node",
                "endpoint": "http://127.0.0.1:19999"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(format!("{url_a}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!("{url_a}/agent/v1/workspaces/WS-NONEXIST/runtime"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    assert_eq!(
        tunnel_send_agent(
            &hub_slot,
            "node-a",
            "GET",
            "/agent/v1/workspaces/WS-NONEXIST/runtime",
            None,
            None,
        )
        .await
        .0,
        axum::http::StatusCode::UNAUTHORIZED
    );

    // 2) Create & dispatch long-running cross-platform Workspace to node-a.
    let (ws, _task, item) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        Some(admin_tok),
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Cold Takeover & Fencing".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify crash failover and epoch fencing".to_string(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["marker.txt".to_string()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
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
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Long Session".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "printf 'running-on-host\\n' > marker.txt && sleep 30".to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
        },
    )
    .await;

    let disp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "start on node-a".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert!(disp.status().is_success());
    let disp_order: MigrationOrder = disp.json().await.unwrap();
    let _ =
        wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &disp_order.order_id).await;

    // Wait until node-a writes marker.txt & becomes Active.
    for _ in 0..60 {
        if ws_a
            .join("workspaces")
            .join(&ws.workspace_id)
            .join("marker.txt")
            .exists()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    // 3) Strict NodeBusy update gate when hosting an active Workspace.
    let upd_busy = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/node-a/apply"))
        .bearer_auth(admin_tok)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(upd_busy.status(), reqwest::StatusCode::CONFLICT);
    let err_body: ApiErrorBody = upd_busy.json().await.unwrap();
    assert_eq!(err_body.code, "ERR_NODE_BUSY");

    // 3b) When admin_api_token is configured, invalid/missing SSE ticket returns 401,
    // while a valid short-lived ticket authenticates /stream without exposing Bearer token in URL!
    assert_eq!(
        client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/stream?ticket=bad-tkt",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    let sse_tkt: StreamTicketResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream-ticket",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/stream?ticket={}&since_seq=0",
                ws.workspace_id, sse_tkt.ticket
            ))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );

    // 4) Simulate hard disappearance of node-a -> ColdTakeover (force_takeover=true) to node-b.
    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let cold_init: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".to_string()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".to_string(),
            reason: "source node vanished".to_string(),
            force_takeover: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cold =
        wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &cold_init.order_id).await;
    assert_eq!(cold.phase, MigrationPhase::Succeeded);
    assert_eq!(cold.to_epoch, 2);

    // 5) Heartbeat fencing: stale report for epoch 1 from node-a returns fence_workspace_ids!
    let hb_resp: NodeHeartbeatResponse = client
        .post(format!("{ctrl_url}/internal/v1/nodes/node-a/heartbeat"))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&NodeHeartbeatRequest {
            report_seq: 999,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 100_000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: 1,
                instance_token: "stale-tok".to_string(),
                status: WorkspaceStatus::Active,
                active_item_id: Some(item.item_id.clone()),
                local_context_revision: 0,
                local_head_sha: None,
                has_active_execution: true,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        hb_resp.fenced_workspace_ids.contains(&ws.workspace_id),
        "expected heartbeat response to fence stale workspace, got {:?}",
        hb_resp
    );

    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_v2_recovery_context_delete_quiesce_hook_and_idle_dispatch() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("control");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let ws_b = temp.path().join("ws-b");
    let scratch_b = temp.path().join("scratch-b");
    let client = no_proxy_client();

    let admin_tok = "adm-reg-token";
    let cluster_tok = "cls-reg-token";

    let (ctrl_handle, ctrl_url) =
        start_control(&ctrl_dir, Some(admin_tok), Some(cluster_tok)).await;
    let (agent_a, _url_a) =
        start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, Some(cluster_tok)).await;
    let (agent_b, _url_b) =
        start_agent("node-b", &ws_b, &scratch_b, &ctrl_url, Some(cluster_tok)).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a", "node-b"]).await;

    // Script connects over Structured IPC, emits OUTCOME_PATCH + PROGRESS, signals stdout, then waits to be quiesced.
    let ipc_script = temp.path().join("emit_outcome_and_wait.py");
    std::fs::write(
        &ipc_script,
        r#"import json, os, socket, time
addr = os.environ["TASKFLOW_IPC_ADDR"]
tok = os.environ["TASKFLOW_IPC_TOKEN"]
host, port = addr.rsplit(":", 1)
s = socket.create_connection((host, int(port)), timeout=15)
def send(obj):
    s.sendall((json.dumps(obj) + "\n").encode("utf-8"))
send({"type": "AUTH", "token": tok})
send({"type": "OUTCOME_PATCH", "shared_facts": {"k": "v"}, "outcome": {"summary": "step1_ok", "code": 201}})
send({"type": "PROGRESS", "pct": 50, "stage": "RUNNING", "cursor": {"step": 1}})
print("READY_FOR_QUIESCE", flush=True)
time.sleep(30)
"#,
    )
    .unwrap();

    // 1) Create workspace + empty task (no items yet) and dispatch to node-a -> workspace becomes IDLE.
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Recovery Delete Hook Idle Dispatch E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify closure fixes end-to-end".to_string(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["out/**".to_string()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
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
        .json()
        .await
        .unwrap();

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Main Task".to_string(),
            goal_description: "Run step 1".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let disp_init: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "initial bind to idle".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ =
        wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &disp_init.order_id).await;

    let mut reached_idle = false;
    for _ in 0..40 {
        let d: Value = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d["workspace"]["status"] == json!("IDLE") {
            reached_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        reached_idle,
        "workspace without runnable items should reach IDLE after bind"
    );

    // 2) Recovery-context endpoint requires cluster token and returns git_repo_url + scoped_git_token.
    assert_eq!(
        client
            .get(format!(
                "{ctrl_url}/internal/v1/workspaces/{}/recovery-context?node_id=node-a",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    let rec_ctx: taskflow_proto::WorkspaceRecoveryContextResponse = client
        .get(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/recovery-context?node_id=node-a",
            ws.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rec_ctx.workspace_id, ws.workspace_id);
    assert_eq!(rec_ctx.assigned_node_id.as_deref(), Some("node-a"));
    assert!(!rec_ctx.git_repo_url.is_empty());
    assert_eq!(rec_ctx.git_base_ref, "main");
    assert!(rec_ctx.scoped_git_token.is_some());

    // 3) Adding a runnable item onto an IDLE workspace auto-dispatches it onto node-a!
    let add_item_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Idle-Dispatched IPC Item With Quiesce Hook".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::StructuredIpc,
            driver_config: None,
            exec_command: format!("python3 '{}'", ipc_script.display()),
            quiesce_hook_cmd: Some(
                "sh -c 'sleep 1 && mkdir -p out && echo quiesce_hook_ok > out/quiesce_hook.txt'"
                    .to_string(),
            ),
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(add_item_resp.status(), reqwest::StatusCode::CREATED);

    let mut ready_for_quiesce = false;
    for _ in 0..80 {
        let rt_resp = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap();
        if rt_resp.status().is_success() {
            if let Ok(snap) = rt_resp.json::<HostedWorkspaceSnapshot>().await {
                let logs: String = snap
                    .recent_output_tail
                    .iter()
                    .map(|c| c.text.as_str())
                    .collect();
                if snap.active_item_id.is_some()
                    && snap.live_progress_pct == 50
                    && logs.contains("READY_FOR_QUIESCE")
                {
                    ready_for_quiesce = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(
        ready_for_quiesce,
        "creating task item on IDLE workspace did not dispatch item onto node-a"
    );

    // 4) LiveCheckpoint migration to node-b runs quiesce_hook_cmd and rejects DELETE while Migrating.
    let mig_order: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "verify quiesce_hook and migrating delete guard".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let del_during_mig = client
        .delete(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(
        del_during_mig.status(),
        reqwest::StatusCode::CONFLICT,
        "deleting a workspace while MIGRATING must be rejected with 409 CONFLICT"
    );

    let done_order =
        wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &mig_order.order_id).await;
    assert_eq!(done_order.to_epoch, 2);

    // Confirm both quiesce_hook_cmd output AND OUTCOME_PATCH were persisted cleanly on quiesce!
    let ctx_hook: ContextInspectorResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context?file=out/quiesce_hook.txt",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ctx_hook.selected_file_content.as_deref(),
        Some("quiesce_hook_ok\n")
    );
    assert!(
        ctx_hook
            .outcomes
            .values()
            .any(|v| v.get("code") == Some(&json!(201))),
        "expected IPC OUTCOME_PATCH before quiesce to be committed, got {:?}",
        ctx_hook.outcomes
    );

    // 5) After migration completes, delete_workspace cleans DB + stops Agent cleanly.
    let del_ok = client
        .delete(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert!(
        del_ok.status().is_success(),
        "expected delete after migration to succeed, got {}",
        del_ok.status()
    );
    assert_eq!(
        client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_supplemental_seed_files_create_mutate_delete_and_dispatch() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("ctrl");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let admin_tok = "e2e-seed-admin";
    let cluster_tok = "e2e-seed-cluster";

    let (ctrl_handle, ctrl_url) =
        start_control(&ctrl_dir, Some(admin_tok), Some(cluster_tok)).await;
    let (agent, _agent_ep) =
        start_agent("node-seed", &ws_a, &scratch_a, &ctrl_url, Some(cluster_tok)).await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-seed"]).await;

    // 1) Create empty UNBOUND workspace with optional supplemental `.md` seed_files.
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Supplemental Markdown E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify optional .md seed_files creation & execution".to_string(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["docs/**".to_string(), "out/**".to_string()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![WorkspaceSeedFile {
                path: "docs/design.md".to_string(),
                content: "# Design Note\nLine 1\n".to_string(),
            }],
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
        .json()
        .await
        .unwrap();
    assert_eq!(ws.status, WorkspaceStatus::Unbound);
    assert_eq!(ws.context_revision, 1);
    assert!(ws.head_commit_sha.is_some());
    assert!(ws.context_digest_sha256.is_some());

    // 2) Inspect /context and upload + delete supplemental `.md` files while UNBOUND.
    let ctx1: ContextInspectorResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context/files",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&UpsertWorkspaceContextFilesRequest {
            files: vec![WorkspaceSeedFile {
                path: "docs/extra.md".to_string(),
                content: "# Extra Note\nSupplement\n".to_string(),
            }],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ctx1.context_revision, 2);
    assert_eq!(
        ctx1.selected_file_content.as_deref(),
        Some("# Extra Note\nSupplement\n")
    );

    let ctx2: ContextInspectorResponse = client
        .delete(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context/files?path=docs/extra.md",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ctx2.context_revision, 3);
    assert!(ctx2.files.iter().any(|f| f.path == "docs/design.md"));
    assert!(!ctx2.files.iter().any(|f| f.path == "docs/extra.md"));

    // 3) Create task item reading `docs/design.md` and writing `out/verified.txt`.
    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Verify Seed Files".to_string(),
            goal_description: String::new(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let cmd = if cfg!(windows) {
        "cmd /C \"mkdir out 2>nul & copy docs\\design.md out\\verified.txt >nul\""
    } else {
        "sh -c 'mkdir -p out && cat docs/design.md > out/verified.txt'"
    };
    let _item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Consume seed md".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: cmd.to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // 4) Dispatch onto agent (verifying three-digest parity with Control's commit!).
    let dis_order: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-seed".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "dispatch seeded workspace".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &dis_order.order_id).await;

    // Attempting to mutate context files while bound must return 409 CONFLICT.
    let bound_conflict = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context/files",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&UpsertWorkspaceContextFilesRequest {
            files: vec![WorkspaceSeedFile {
                path: "docs/blocked.md".to_string(),
                content: "nope".to_string(),
            }],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bound_conflict.status(), reqwest::StatusCode::CONFLICT);

    let mut completed = false;
    for _ in 0..80 {
        let detail: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if detail.workspace.status == WorkspaceStatus::Completed {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(completed, "seeded workspace did not complete");

    let ctx_final: ContextInspectorResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context?file=out/verified.txt",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ctx_final.selected_file_content.as_deref(),
        Some("# Design Note\nLine 1\n")
    );

    let _ = agent.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_fixed_work_dir_tmp_artifacts_and_running_status_sync() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("control");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let ws_b = temp.path().join("ws-b");
    let scratch_b = temp.path().join("scratch-b");
    let client = no_proxy_client();
    let admin_tok = "e2e-admin-tok";

    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, None).await;
    let (agent_b, _url_b) = start_agent("node-b", &ws_b, &scratch_b, &ctrl_url, None).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a", "node-b"]).await;

    let ws_resp = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "FixedDir Tmp & Artifacts E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify fixed work_dir, local tmp/, default synced artifacts/, and Running status sync".to_string(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("custom-proj".to_string()),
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
        .unwrap();
    assert_eq!(ws_resp.status(), reqwest::StatusCode::CREATED);
    let ws: Workspace = ws_resp.json().await.unwrap();
    assert_eq!(ws.work_dir, "custom-proj");

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "FixedDir Task".to_string(),
            goal_description: "Test fixed work_dir & subdirs".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let item1: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Item 1: Write tmp & artifacts".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "set -eu; case \"$TASKFLOW_WORKSPACE_DIR\" in */workspaces/custom-proj) ;; *) exit 11;; esac; test -d \"$TASKFLOW_TMP_DIR\"; test -d \"$TASKFLOW_ARTIFACTS_DIR\"; printf 'node-a-cache\\n' > \"$TASKFLOW_TMP_DIR/local.cache\"; printf 'artifact-v1\\n' > \"$TASKFLOW_ARTIFACTS_DIR/report.txt\"; sleep 2".to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let item2: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(2),
            depends_on: vec![item1.item_id.clone()],
            name: "Item 2: Verify tmp on A then migrate to B".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "set -eu; grep -q 'artifact-v1' artifacts/report.txt; if [ \"$TASKFLOW_EPOCH\" = \"1\" ]; then grep -q 'node-a-cache' \"$TASKFLOW_TMP_DIR/local.cache\"; printf 'EPOCH1_ITEM2_READY\\n'; sleep 20; else test ! -e \"$TASKFLOW_TMP_DIR/local.cache\"; grep -q 'artifact-v1' \"$TASKFLOW_ARTIFACTS_DIR/report.txt\"; printf 'artifact-v2\\n' > \"$TASKFLOW_ARTIFACTS_DIR/final.txt\"; fi".to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let disp_order: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "dispatch custom work_dir".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &disp_order.order_id).await;

    // Poll Control DB while Item 1 is sleeping 2s and verify TaskItemStatus::Running + started_at sync!
    let mut saw_running_in_db = false;
    for _ in 0..50 {
        let detail: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let it1 = detail
            .items
            .iter()
            .find(|i| i.item_id == item1.item_id)
            .unwrap();
        if it1.status == TaskItemStatus::Running && it1.started_at.is_some() {
            saw_running_in_db = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    assert!(
        saw_running_in_db,
        "Control DB did not observe item1 Running + started_at while running"
    );

    // Verify fixed directory on Agent A is <ws_a>/workspaces/custom-proj.
    assert!(ws_a.join("workspaces").join("custom-proj").is_dir());

    // Wait until Item 2 starts on Epoch 1 (node-a) and verify tmp persisted across items.
    let mut item2_ready = false;
    for _ in 0..80 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let snap: HostedWorkspaceSnapshot = resp.json().await.unwrap();
            if snap
                .recent_output_tail
                .iter()
                .any(|c| c.text.contains("EPOCH1_ITEM2_READY"))
            {
                item2_ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(item2_ready, "Item 2 did not reach EPOCH1_ITEM2_READY");

    // Migrate to node-b -> artifacts/ must follow under ContextOnly, tmp/ must NOT leak!
    let mig_order: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "migrate custom work_dir to node-b".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &mig_order.order_id).await;
    assert!(ws_b.join("workspaces").join("custom-proj").is_dir());

    let mut completed = false;
    for _ in 0..80 {
        let detail: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if detail.workspace.status == WorkspaceStatus::Completed {
            assert!(
                detail
                    .items
                    .iter()
                    .all(|i| i.status == TaskItemStatus::Completed)
            );
            completed = true;
            break;
        }
        assert_ne!(
            detail.workspace.status,
            WorkspaceStatus::Blocked,
            "unexpected BLOCKED: {detail:?}"
        );
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(
        completed,
        "migrated workspace did not complete on node-b (item2={})",
        item2.item_id
    );

    let ctx_final: ContextInspectorResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let paths: Vec<&str> = ctx_final.files.iter().map(|f| f.path.as_str()).collect();
    assert!(paths.contains(&"artifacts/report.txt"), "{paths:?}");
    assert!(paths.contains(&"artifacts/final.txt"), "{paths:?}");
    assert!(
        !paths.iter().any(|p| p.starts_with("tmp/")),
        "tmp leaked to Git: {paths:?}"
    );

    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_readonly_workspace_file_explorer_live_and_git_snapshot() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("control");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let client = no_proxy_client();
    let admin_tok = "e2e-files-admin";

    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, None).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "ReadOnly File Explorer E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify dual-source read-only tree, preview, tail and download"
                .to_string(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("docs-fe".to_string()),
            seed_files: vec![WorkspaceSeedFile {
                path: "docs/note.md".to_string(),
                content: "# Init Note\n".to_string(),
            }],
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
        .json()
        .await
        .unwrap();

    // Unbound workspace -> Control Builtin-Git snapshot mode automatically.
    let unbound_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/tree?include_hidden=true",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unbound_tree.source, WorkspaceFileSource::ControlGitSnapshot);
    assert!(!unbound_tree.can_live);
    assert!(
        unbound_tree
            .entries
            .iter()
            .any(|e| e.path == ".taskflow/context.json")
    );

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Write deliverables & tmp log".to_string(),
            goal_description: "Produce markdown, binary, and multi-KB log".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let _item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Emit files".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "set -eu; printf '# Summary\\nOK\\n' > \"$TASKFLOW_ARTIFACTS_DIR/summary.md\"; printf '# 中文报告\\n内容正常\\n' > \"$TASKFLOW_ARTIFACTS_DIR/对账报告.md\"; printf '\\000\\001\\002\\377BIN' > \"$TASKFLOW_ARTIFACTS_DIR/payload.bin\"; printf 'LOG_HEAD\\n' > \"$TASKFLOW_TMP_DIR/run.log\"; i=0; while [ \"$i\" -lt 120 ]; do printf 'line-%03d-padding-data-0123456789\\n' \"$i\" >> \"$TASKFLOW_TMP_DIR/run.log\"; i=$((i+1)); done; printf 'LOG_TAIL_OK\\n' >> \"$TASKFLOW_TMP_DIR/run.log\"".to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let disp_order: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "dispatch for file explorer".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &disp_order.order_id).await;

    for _ in 0..80 {
        let detail: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if detail.workspace.status == WorkspaceStatus::Completed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    // Node-a still hosts the completed workspace, so source=auto resolves AgentLive!
    let live_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/tree?include_hidden=false&source=auto",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(live_tree.source, WorkspaceFileSource::AgentLive);
    assert!(live_tree.can_live);
    let live_paths: Vec<&str> = live_tree.entries.iter().map(|e| e.path.as_str()).collect();
    assert!(
        live_paths.contains(&"artifacts/summary.md"),
        "{live_paths:?}"
    );
    assert!(
        live_paths.contains(&"artifacts/payload.bin"),
        "{live_paths:?}"
    );
    assert!(
        !live_paths
            .iter()
            .any(|p| p == &"tmp" || p.starts_with("tmp/")),
        "workspace scope must not contain physical tmp/: {live_paths:?}"
    );
    assert!(!live_paths.iter().any(|p| p.starts_with(".git")));

    let tmp_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/tree?scope=tmp&include_hidden=false&source=auto",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tmp_tree.scope, taskflow_proto::WorkspaceFileScope::Tmp);
    assert!(tmp_tree.can_live);
    let tmp_paths: Vec<&str> = tmp_tree.entries.iter().map(|e| e.path.as_str()).collect();
    assert!(tmp_paths.contains(&"run.log"), "{tmp_paths:?}");

    // Compare with source=git snapshot on Control: artifacts present, tmp/ excluded.
    let git_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/tree?source=git",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(git_tree.source, WorkspaceFileSource::ControlGitSnapshot);
    let git_paths: Vec<&str> = git_tree.entries.iter().map(|e| e.path.as_str()).collect();
    assert!(git_paths.contains(&"artifacts/summary.md"), "{git_paths:?}");
    assert!(!git_paths.contains(&"tmp/run.log"), "{git_paths:?}");

    // Bounded tail preview on scope=tmp run.log (> 1024 bytes).
    let tail_preview: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?scope=tmp&path=run.log&mode=tail&max_bytes=1024",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tail_preview.source, WorkspaceFileSource::AgentLive);
    assert!(tail_preview.truncated);
    assert!(
        tail_preview
            .content
            .as_deref()
            .unwrap()
            .contains("LOG_TAIL_OK")
    );

    // Download binary file from Agent Live and from Control Git Snapshot and compare exact bytes.
    let dl_live = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/download?path=artifacts/payload.bin&source=live",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(dl_live.status(), reqwest::StatusCode::OK);
    assert_eq!(
        dl_live
            .headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert_eq!(
        dl_live
            .headers()
            .get("content-disposition")
            .and_then(|v| v.to_str().ok()),
        Some("attachment; filename=\"payload.bin\"")
    );
    let live_bytes = dl_live.bytes().await.unwrap();
    assert_eq!(&live_bytes[..], b"\x00\x01\x02\xffBIN");

    let dl_git = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/download?path=artifacts/payload.bin&source=git",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(dl_git.status(), reqwest::StatusCode::OK);
    let git_bytes = dl_git.bytes().await.unwrap();
    assert_eq!(&git_bytes[..], b"\x00\x01\x02\xffBIN");

    // Verify UTF-8 Chinese filename download (RFC 5987 Content-Disposition) from both sources.
    for src in ["live", "git"] {
        let dl_zh = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/files/download",
                ws.workspace_id
            ))
            .query(&[("path", "artifacts/对账报告.md"), ("source", src)])
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap();
        assert_eq!(dl_zh.status(), reqwest::StatusCode::OK, "source={src}");
        let disp = dl_zh
            .headers()
            .get("content-disposition")
            .and_then(|v| v.to_str().ok())
            .unwrap();
        assert!(disp.contains("filename=\"download.md\""), "{disp}");
        assert!(disp.contains("filename*=UTF-8''"), "{disp}");
        let body = dl_zh.text().await.unwrap();
        assert_eq!(body, "# 中文报告\n内容正常\n");
    }

    // Security checks: traversal and `.git/HEAD` must be rejected with 400.
    let bad_git = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?path=.git/HEAD",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_git.status(), reqwest::StatusCode::BAD_REQUEST);

    let bad_trav = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/download?path=../escape.txt",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_trav.status(), reqwest::StatusCode::BAD_REQUEST);

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_paused_and_completed_workspace_input_and_migration_guards() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("control");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let ws_b = temp.path().join("ws-b");
    let scratch_b = temp.path().join("scratch-b");
    let client = no_proxy_client();
    let admin_tok = "e2e-admin-tok";

    let (ctrl_handle, ctrl_url, hub_slot) =
        start_control_with_hub(&ctrl_dir, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, None).await;
    let (agent_b, _url_b) = start_agent("node-b", &ws_b, &scratch_b, &ctrl_url, None).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a", "node-b"]).await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Paused & Completed Input/Migrate Guard E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal:
                "Verify /input 409 conflict on PAUSED/COMPLETED and PAUSED migrate without 404"
                    .to_string(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![WorkspaceSeedFile {
                path: "README.md".to_string(),
                content: "# guard test\n".to_string(),
            }],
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
        .json()
        .await
        .unwrap();

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Task 1".to_string(),
            goal_description: "Run quick step".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let item1: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Quick Step".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "echo done > artifacts/out.txt".to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let disp_order: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "qa".to_string(),
            reason: "dispatch guard test".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &disp_order.order_id).await;

    // Wait for COMPLETED and verify /input returns 409 Conflict instead of raw Agent 404.
    let mut completed_epoch = 1_i64;
    for _ in 0..80 {
        let d: Value = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d["workspace"]["status"] == json!("COMPLETED") {
            completed_epoch = d["workspace"]["current_epoch"].as_i64().unwrap_or(1);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let input_completed = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceInputCommand {
            expected_epoch: completed_epoch,
            idempotency_key: "guard-completed-input".to_string(),
            payload: WorkspaceInputPayload::Interrupt {
                item_id: Some(item1.item_id.clone()),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(input_completed.status(), reqwest::StatusCode::CONFLICT);
    let body_completed: Value = input_completed.json().await.unwrap();
    assert_eq!(body_completed["code"], json!("ERR_CONFLICT"));

    // Flow B: create a second workspace, run a sleeping step, pause it, verify PAUSED /input -> 409,
    // and migrate PAUSED workspace from node-a to node-b without Agent quiesce 404 failure.
    let ws_paused: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Paused Input/Migrate Guard E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify PAUSED /input 409 and PAUSED migrate success".to_string(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![WorkspaceSeedFile {
                path: "README.md".to_string(),
                content: "# paused guard test\n".to_string(),
            }],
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
        .json()
        .await
        .unwrap();

    let task_p: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws_paused.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Paused Task".to_string(),
            goal_description: "Run sleeping command".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let item_p: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws_paused.workspace_id, task_p.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Pause & Migrate Step".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sleep 15".to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let disp_p: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_paused.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "qa".to_string(),
            reason: "dispatch paused guard ws".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &disp_p.order_id).await;

    let mut ws_ver = 0_i64;
    let mut ws_epoch = 1_i64;
    for _ in 0..80 {
        let d: Value = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}",
                ws_paused.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d["workspace"]["status"] == json!("ACTIVE") {
            ws_ver = d["workspace"]["version"].as_i64().unwrap_or(0);
            ws_epoch = d["workspace"]["current_epoch"].as_i64().unwrap_or(1);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ws_ver > 0);

    let pause_status = post_workspace_action_with_version_retry(
        &client,
        &ctrl_url,
        admin_tok,
        &ws_paused.workspace_id,
        WorkspaceAction::Pause,
        ws_ver,
        "pause before testing input & migrate",
    )
    .await;
    assert_eq!(pause_status, reqwest::StatusCode::OK);

    // Wait briefly so heartbeat fencing removes the PAUSED workspace from node-a memory.
    tokio::time::sleep(Duration::from_millis(250)).await;

    let input_paused = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws_paused.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceInputCommand {
            expected_epoch: ws_epoch,
            idempotency_key: "guard-paused-input".to_string(),
            payload: WorkspaceInputPayload::RawStdin {
                item_id: item_p.item_id.clone(),
                input_text: "hello".to_string(),
                append_newline: true,
                close_stdin_eof: false,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(input_paused.status(), reqwest::StatusCode::CONFLICT);
    let body_paused: Value = input_paused.json().await.unwrap();
    assert_eq!(body_paused["code"], json!("ERR_CONFLICT"));

    let mig_order: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_paused.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "qa".to_string(),
            reason: "migrate paused workspace".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut migrated_ok = false;
    for _ in 0..80 {
        let ord: MigrationOrder = client
            .get(format!(
                "{ctrl_url}/api/v1/migrations/{}",
                mig_order.order_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            migrated_ok = true;
            break;
        }
        assert_ne!(
            ord.phase,
            MigrationPhase::RolledBack,
            "migrating PAUSED workspace must not roll back: {:?}",
            ord.error_detail
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        migrated_ok,
        "PAUSED workspace migration should succeed onto node-b"
    );

    // Flow C: PAUSED workspace (fenced off Agent memory) -> WorkspaceAction::Resume auto re-activates on node-a!
    let ws_resume: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Paused Resume Reactivate E2E".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify fenced PAUSED resume re-activates automatically".to_string(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![WorkspaceSeedFile {
                path: "README.md".to_string(),
                content: "# resume test\n".to_string(),
            }],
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
        .json()
        .await
        .unwrap();

    let task_r: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws_resume.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Resume Task".to_string(),
            goal_description: "Run short step after resume".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws_resume.workspace_id, task_r.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Resumable Short Step".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sleep 2 && echo resumed_ok > artifacts/resumed.txt".to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap();

    let disp_r: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_resume.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "qa".to_string(),
            reason: "dispatch resume test".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &disp_r.order_id).await;

    let mut r_ver = 0_i64;
    for _ in 0..80 {
        let d: Value = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}",
                ws_resume.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d["workspace"]["status"] == json!("ACTIVE")
            && d["workspace"]["active_item_id"].is_string()
        {
            r_ver = d["workspace"]["version"].as_i64().unwrap_or(0);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(r_ver > 0);

    let pause_r_status = post_workspace_action_with_version_retry(
        &client,
        &ctrl_url,
        admin_tok,
        &ws_resume.workspace_id,
        WorkspaceAction::Pause,
        r_ver,
        "pause then resume",
    )
    .await;
    assert_eq!(pause_r_status, reqwest::StatusCode::OK);

    // Wait until heartbeat fencing removes ws_resume from node-a memory (runtime returns 404).
    let mut fenced_off_agent = false;
    let runtime_path = format!("/agent/v1/workspaces/{}/runtime", ws_resume.workspace_id);
    for _ in 0..50 {
        let (rt_status, _) =
            tunnel_send_agent(&hub_slot, "node-a", "GET", &runtime_path, None, None).await;
        if rt_status == axum::http::StatusCode::NOT_FOUND {
            fenced_off_agent = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        fenced_off_agent,
        "PAUSED workspace should be fenced off agent memory before testing Resume"
    );

    let paused_latest: Value = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_resume.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(paused_latest["workspace"]["status"], json!("PAUSED"));
    let latest_paused_ver = paused_latest["workspace"]["version"].as_i64().unwrap();

    let resume_r_status = post_workspace_action_with_version_retry(
        &client,
        &ctrl_url,
        admin_tok,
        &ws_resume.workspace_id,
        WorkspaceAction::Resume,
        latest_paused_ver,
        "resume fenced paused workspace",
    )
    .await;
    assert_eq!(resume_r_status, reqwest::StatusCode::OK);

    let mut resumed_completed = false;
    for _ in 0..100 {
        let d: Value = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}",
                ws_resume.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d["workspace"]["status"] == json!("COMPLETED") {
            resumed_completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        resumed_completed,
        "resuming a fenced PAUSED workspace must auto-reactivate and complete on agent"
    );

    // Flow D: stale .taskflow/runtime_state.json on agent restart must not regress COMPLETED workspace.
    let done_detail: Value = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let done_tok = done_detail["workspace"]["instance_token"]
        .as_str()
        .unwrap_or("")
        .to_string();
    let stale_dir = ws_a.join("workspaces").join(&ws.work_dir).join(".taskflow");
    std::fs::create_dir_all(&stale_dir).unwrap();
    let stale_state_path = stale_dir.join("runtime_state.json");
    std::fs::write(
        &stale_state_path,
        serde_json::to_vec_pretty(&json!({
            "schema_version": "2.0",
            "workspace_id": ws.workspace_id,
            "node_id": "node-a",
            "epoch": completed_epoch,
            "instance_token": done_tok,
            "active_task_id": task.task_id,
            "active_item_id": null,
            "driver_mode": null,
            "resumable": false,
            "exec_command": null,
            "pid": null,
            "status": "IDLE",
            "saved_at": "2026-12-05T12:00:00Z"
        }))
        .unwrap(),
    )
    .unwrap();

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let (agent_a2, _url_a2) = start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, None).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let after_restart: Value = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_restart["workspace"]["status"], json!("COMPLETED"));
    assert!(after_restart["workspace"]["last_error"].is_null());
    assert!(
        !stale_state_path.exists(),
        "stale runtime_state.json for COMPLETED workspace must be removed on agent startup"
    );

    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_a2.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_acp_persistent_session_multi_turn_cross_item_and_migration() {
    use taskflow_proto::{
        ClusterAgentProfilesResponse, SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse,
        WorkspaceSessionHistoryResponse,
    };

    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("control");
    let ws_a = tmp.path().join("ws-a");
    let scratch_a = tmp.path().join("scratch-a");
    let ws_b = tmp.path().join("ws-b");
    let scratch_b = tmp.path().join("scratch-b");
    std::fs::create_dir_all(&ws_a).unwrap();
    std::fs::create_dir_all(&scratch_a).unwrap();
    std::fs::create_dir_all(&ws_b).unwrap();
    std::fs::create_dir_all(&scratch_b).unwrap();

    let mock_script = tmp.path().join("mock_acp_e2e.py");
    std::fs::write(
        &mock_script,
        r#"import json, os, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def read_msg():
    line = sys.stdin.readline()
    return json.loads(line) if line else None

next_cid = 100
def rpc_client(method, params):
    global next_cid
    cid = next_cid
    next_cid += 1
    send({"jsonrpc": "2.0", "id": cid, "method": method, "params": params})
    while True:
        msg = read_msg()
        if msg is None:
            raise RuntimeError("EOF")
        if msg.get("id") == cid:
            return msg

node_id = os.environ.get("MOCK_ACP_NODE", "unknown")
pid = os.getpid()
sess_seq = 0
sessions = {}

for raw in iter(sys.stdin.readline, ""):
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params", {})

    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-acp-e2e", "version": "1.0.0"},
                "agentCapabilities": {
                    "loadSession": False,
                    "promptCapabilities": {"embeddedContext": True}
                }
            }
        })
    elif method == "session/new":
        sess_seq += 1
        sid = f"mock-acp-{node_id}-{pid}-{sess_seq}"
        sessions[sid] = {"turns": 0}
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        st = sessions.setdefault(sid, {"turns": 0})
        st["turns"] += 1
        tnum = st["turns"]
        prompt_items = params.get("prompt", [])
        text = prompt_items[0].get("text", "") if prompt_items else ""
        has_resume = "[TaskFlow Migrated Session Resume Context]" in text
        msg_text = f"node={node_id} pid={pid} sid={sid} mem_turn={tnum} has_resume={has_resume} prompt={text}"
        w_res = rpc_client("fs/write_text_file", {
            "sessionId": sid,
            "path": f"artifacts/acp_turn_{pid}_{tnum}.txt",
            "content": msg_text,
        })
        assert "result" in w_res, w_res
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": msg_text}}
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#,
    )
    .unwrap();

    let script_toml_path = toml_path(&mock_script);
    let profiles_a = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP Agent"
command = "python3"
args = ["-u", "{script_toml_path}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
[modules.session-supervisor.config.agent_profiles.env]
MOCK_ACP_NODE = "node-a"
"#
    );
    let profiles_b = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP Agent"
command = "python3"
args = ["-u", "{script_toml_path}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
[modules.session-supervisor.config.agent_profiles.env]
MOCK_ACP_NODE = "node-b"
"#
    );

    let admin_tok = "acp-e2e-admin";
    let (ctrl_handle, ctrl_url) = start_control(&ctrl_root, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        None,
        false,
        &profiles_a,
    )
    .await;
    let (agent_b, _url_b) = start_agent_with_acp(
        "node-b",
        &ws_b,
        &scratch_b,
        &ctrl_url,
        None,
        false,
        &profiles_b,
    )
    .await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a", "node-b"]).await;

    // 1) Verify GET /api/v1/agent-profiles aggregates both nodes.
    let prof_resp: ClusterAgentProfilesResponse = client
        .get(format!("{ctrl_url}/api/v1/agent-profiles"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mock_prof = prof_resp
        .profiles
        .iter()
        .find(|p| p.profile.id == "mock-acp")
        .expect("mock-acp profile should be registered");
    assert!(mock_prof.profile.available);
    assert!(mock_prof.node_ids.contains(&"node-a".to_string()));
    assert!(mock_prof.node_ids.contains(&"node-b".to_string()));

    // 2) Create workspace
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "ACP Persistent Session WS".into(),
            owner_group: "dev".into(),
            common_goal: "Verify multi-turn and migration".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("acp-proj".into()),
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
        .json()
        .await
        .unwrap();

    // 3) Turn 1 via POST /turns -> SESSION_IDLE
    let t1_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "TURN_1_ALPHA".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: Some("node-a".into()),
            idempotency_key: Some("turn-1-key".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let t1_status = t1_resp.status();
    let t1_text = t1_resp.text().await.unwrap();
    assert!(
        t1_status.is_success(),
        "Turn 1 failed ({t1_status}): {t1_text}"
    );
    let t1: SubmitWorkspaceTurnResponse = serde_json::from_str(&t1_text).unwrap();
    assert_eq!(t1.session_key, "main");

    let mut turn1_history = None;
    for _ in 0..100 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let meta_turns = hist
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if meta_turns >= 1 {
            let detail: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
                .bearer_auth(admin_tok)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if detail
                .items
                .iter()
                .any(|i| i.item_id == t1.item_id && i.status == TaskItemStatus::SessionIdle)
            {
                turn1_history = Some(hist);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let h1 = turn1_history.expect("Turn 1 must complete into SESSION_IDLE");
    let sid1 = h1.meta.as_ref().unwrap()["acp_session_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        h1.events
            .iter()
            .any(|e| format!("{:?}", e.kind) == "UserPrompt"),
        "expected UserPrompt event"
    );
    assert!(
        h1.events
            .iter()
            .any(|e| format!("{:?}", e.kind) == "TurnCompleted"),
        "expected TurnCompleted event"
    );

    // 4) Turn 2 via POST /turns on same MultiTurn item -> reuses exact same live ACP process & sid1
    let t2_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "TURN_2_BETA".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("turn-2-key".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let t2_status = t2_resp.status();
    let t2_body = t2_resp.text().await.unwrap();
    assert!(
        t2_status.is_success(),
        "Turn 2 submit failed: status={t2_status} body={t2_body}"
    );
    let t2: SubmitWorkspaceTurnResponse = serde_json::from_str(&t2_body).unwrap();
    assert_eq!(t2.item_id, t1.item_id);

    let mut h2_opt = None;
    for _ in 0..100 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let meta_turns = hist
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if meta_turns >= 2 {
            let detail: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
                .bearer_auth(admin_tok)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if detail
                .items
                .iter()
                .any(|i| i.item_id == t1.item_id && i.status == TaskItemStatus::SessionIdle)
            {
                h2_opt = Some(hist);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let h2 = h2_opt.expect("Turn 2 must finish into SESSION_IDLE");
    assert_eq!(
        h2.meta.as_ref().unwrap()["acp_session_id"]
            .as_str()
            .unwrap(),
        sid1,
        "Turn 2 must reuse same live ACP session"
    );
    assert!(
        h2.events
            .iter()
            .any(|e| e.payload.to_string().contains("mem_turn=2")),
        "Turn 2 must run in same live process (mem_turn=2): {:?}",
        h2.events
    );

    // 5) Complete the MultiTurn item, then run a SingleTurn item sharing session_key="main"
    let detail_now: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cur_epoch = detail_now.workspace.current_epoch;

    // 5) Create item3 (depending on item1) BEFORE completing item1 so workspace stays active
    //    and auto-dispatches item3 onto the same persistent ACP session on node-a.
    let item3: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, t1.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(2),
            depends_on: vec![t1.item_id.clone()],
            name: "MultiTurn Cross-Item Reuse".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "mock-acp",
                "session_key": "main",
                "session_mode": "MULTI_TURN",
                "permission_mode": "AUTO_IN_WORKSPACE",
                "prompt": "TURN_3_CROSS_ITEM"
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
        .json()
        .await
        .unwrap();

    let complete_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceInputCommand {
            expected_epoch: cur_epoch,
            idempotency_key: "complete-multiturn".into(),
            payload: WorkspaceInputPayload::CompleteSessionTurn {
                session_key: "main".into(),
                item_id: t1.item_id.clone(),
            },
        })
        .send()
        .await
        .unwrap();
    assert!(complete_resp.status().is_success());

    let mut h3_opt = None;
    for _ in 0..100 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let meta_turns = hist
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if meta_turns >= 3 {
            let d: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
                .bearer_auth(admin_tok)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let item1_done = d
                .items
                .iter()
                .any(|i| i.item_id == t1.item_id && i.status == TaskItemStatus::Completed);
            let item3_idle = d
                .items
                .iter()
                .any(|i| i.item_id == item3.item_id && i.status == TaskItemStatus::SessionIdle);
            if item1_done && item3_idle {
                h3_opt = Some(hist);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let h3 =
        h3_opt.expect("item1 must COMPLETE and Turn 3 cross-item ACP step must reach SESSION_IDLE");
    assert_eq!(
        h3.meta.as_ref().unwrap()["acp_session_id"]
            .as_str()
            .unwrap(),
        sid1,
        "Turn 3 item must reuse same persistent ACP session"
    );
    assert!(
        h3.events
            .iter()
            .any(|e| e.payload.to_string().contains("mem_turn=3")),
        "Turn 3 must keep in-memory session state across TaskItems"
    );

    // 6) Migrate workspace node-a -> node-b and run Turn 4 with Bootstrap Resume Context!
    let ord: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "migrate persistent ACP session".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut migrated_ok = false;
    for _ in 0..100 {
        let cur: MigrationOrder = client
            .get(format!("{ctrl_url}/api/v1/migrations/{}", ord.order_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if cur.phase == MigrationPhase::Succeeded {
            migrated_ok = true;
            break;
        }
        assert_ne!(
            cur.phase,
            MigrationPhase::Failed,
            "migration failed: {cur:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(migrated_ok, "workspace migration to node-b must complete");

    let t4_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "TURN_4_AFTER_MIGRATE".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("turn-4-key".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let t4_status = t4_resp.status();
    let t4_text = t4_resp.text().await.unwrap();
    assert!(
        t4_status.is_success(),
        "Turn 4 failed ({t4_status}): {t4_text}"
    );
    let t4: SubmitWorkspaceTurnResponse = serde_json::from_str(&t4_text).unwrap();
    assert_eq!(t4.item_id, item3.item_id);

    let mut h4_opt = None;
    for _ in 0..120 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let meta_turns = hist
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if meta_turns >= 4 {
            let d: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
                .bearer_auth(admin_tok)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if d.items
                .iter()
                .any(|i| i.item_id == t4.item_id && i.status == TaskItemStatus::SessionIdle)
            {
                h4_opt = Some(hist);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let h4 = h4_opt.expect("Turn 4 after migration to node-b must complete into SESSION_IDLE");
    assert!(
        h4.events.iter().any(|e| {
            let s = e.payload.to_string();
            s.contains("node=node-b") && s.contains("has_resume=True")
        }),
        "Turn 4 on node-b must bootstrap migrated transcript summary: {:?}",
        h4.events
    );
    assert!(
        h4.events
            .iter()
            .any(|e| e.payload.to_string().contains("TURN_1_ALPHA")),
        "history after migration must retain Turn 1 events from git-synced .taskflow/sessions/main.jsonl"
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_paused_workspace_acp_turn_preferred_over_ready_pty_and_sync_error() {
    use taskflow_proto::{
        SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, WorkspaceAction,
        WorkspaceActionRequest, WorkspaceSessionHistoryResponse,
    };

    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("control");
    let ws_a = tmp.path().join("ws-a");
    let scratch_a = tmp.path().join("scratch-a");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&ws_a).unwrap();
    std::fs::create_dir_all(&scratch_a).unwrap();

    let mock_script = tmp.path().join("mock_acp_pref.py");
    std::fs::write(
        &mock_script,
        r#"import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

sessions = {}
seq = 0
for raw in iter(sys.stdin.readline, ""):
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params", {})
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-acp-pref", "version": "1.0.0"},
                "agentCapabilities": {"loadSession": False}
            }
        })
    elif method == "session/new":
        seq += 1
        sid = f"pref-sess-{seq}"
        sessions[sid] = True
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        prompt_items = params.get("prompt", [])
        text = prompt_items[0].get("text", "") if prompt_items else ""
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"ECHO:{text}"}}
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#,
    )
    .unwrap();

    let script_toml_path = toml_path(&mock_script);
    let profiles_a = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP Agent"
command = "python3"
args = ["-u", "{script_toml_path}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#
    );

    let admin_tok = "acp-pref-admin";
    let (ctrl_handle, ctrl_url) = start_control(&ctrl_root, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        None,
        false,
        &profiles_a,
    )
    .await;
    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Paused ACP Preferred Over PTY E2E".into(),
            owner_group: "qa".into(),
            common_goal: "Ensure preferred_item_id and sync error propagation work".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: Some("node-a".into()),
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
        .json()
        .await
        .unwrap();

    // Wait for initial dispatch migration to succeed and settle in IDLE before pausing.
    let mut ready_to_pause = false;
    for _ in 0..150 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Idle
            && !d.migrations.is_empty()
            && d.migrations
                .iter()
                .all(|m| m.phase == MigrationPhase::Succeeded)
        {
            ready_to_pause = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ready_to_pause, "workspace must become IDLE");

    // Pause workspace before creating an idle-leftover READY PTY item.
    let pause_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("pause before leftover pty".into()),
        })
        .send()
        .await
        .unwrap();
    assert!(pause_resp.status().is_success());

    let mut paused_ok = false;
    let mut last_status = WorkspaceStatus::Unbound;
    let mut last_rev = 0i64;
    for _ in 0..150 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        last_status = d.workspace.status;
        last_rev = d.workspace.context_revision;
        if d.workspace.status == WorkspaceStatus::Paused && d.workspace.context_revision >= 1 {
            paused_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        paused_ok,
        "workspace must be PAUSED & quiesced before adding leftover PTY (last_status={last_status:?}, last_rev={last_rev})"
    );

    let task1: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Initial workflow".into(),
            goal_description: "Seed READY PTY item ahead of ACP turn".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let pty_leftover: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task1.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "按需终端: leftover".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "echo SHOULD_NOT_PREEMPT && sleep 10".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pty_leftover.status, TaskItemStatus::Ready);

    // Submitting an ACP turn on the PAUSED workspace must activate the ACP turn item directly,
    // without being preempted by `pty_leftover`.
    let t_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "TURN_OVER_READY_PTY".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("turn-over-pty-1".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let t_st = t_resp.status();
    let t_body = t_resp.text().await.unwrap();
    assert!(t_st.is_success(), "POST /turns failed ({t_st}): {t_body}");
    let t_out: SubmitWorkspaceTurnResponse = serde_json::from_str(&t_body).unwrap();

    let turn_start = tokio::time::Instant::now();
    let mut acp_done = false;
    for _ in 0..60 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let acp_idle = d
            .items
            .iter()
            .any(|i| i.item_id == t_out.item_id && i.status == TaskItemStatus::SessionIdle);
        let pty_not_preempted = d.items.iter().any(|i| {
            i.item_id == pty_leftover.item_id
                && matches!(i.status, TaskItemStatus::Ready | TaskItemStatus::Running)
        });
        if acp_idle && pty_not_preempted {
            acp_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        acp_done && turn_start.elapsed() < Duration::from_secs(8),
        "ACP turn item must run first and reach SESSION_IDLE under 8s (pty_leftover sleeps 10s, so finishing under 8s proves earlier READY PTY did not preempt it before SessionIdle auto-dispatch)"
    );

    let hist: WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        hist.events.iter().any(|e| {
            e.kind == taskflow_proto::SessionUpdateKind::AgentMessageChunk
                && e.payload
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(|t| t.as_str())
                    .is_some_and(|txt| {
                        txt.starts_with("ECHO:") && txt.contains("TURN_OVER_READY_PTY")
                    })
        }),
        "session history must contain AgentMessageChunk ECHO:...TURN_OVER_READY_PTY: {:?}",
        hist.events
    );

    // Pause workspace again, shut down agent_a so Resume fails, and verify POST /turns
    // synchronously returns a non-2xx error and rolls back workspace to PAUSED with last_error.
    let before_pause2: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rev_before_pause2 = before_pause2.workspace.context_revision;

    let pause2 = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("pause before agent offline error test".into()),
        })
        .send()
        .await
        .unwrap();
    assert!(pause2.status().is_success());

    let mut paused2_ok = false;
    let mut last2_status = WorkspaceStatus::Unbound;
    let mut last2_rev = 0i64;
    for _ in 0..150 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        last2_status = d.workspace.status;
        last2_rev = d.workspace.context_revision;
        if d.workspace.status == WorkspaceStatus::Paused
            && d.workspace.context_revision > rev_before_pause2
        {
            paused2_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        paused2_ok,
        "workspace must reach PAUSED & quiesced before shutting down agent (last_status={last2_status:?}, last_rev={last2_rev})"
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;

    let mut tunnel_dropped = false;
    for _ in 0..50 {
        if let Ok(resp) = client
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .bearer_auth(admin_tok)
            .send()
            .await
            && resp.status().is_success()
            && let Ok(nodes) = resp.json::<Vec<WorkerNodeView>>().await
            && nodes
                .iter()
                .any(|n| n.node.node_id == "node-a" && !n.tunnel_connected)
        {
            tunnel_dropped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        tunnel_dropped,
        "node-a reverse tunnel must report disconnected after agent_a shutdown"
    );

    let offline_turn_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "SHOULD_REJECT_OFFLINE_TUNNEL".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("turn-fail-offline-1".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(
        offline_turn_resp.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "POST /turns when bound node reverse tunnel is offline must fail fast with 400 ERR_NODE_NOT_SCHEDULABLE"
    );
    let offline_body = offline_turn_resp.text().await.unwrap_or_default();
    assert!(
        offline_body.contains("reverse tunnel is offline"),
        "expected 'reverse tunnel is offline' in body: {offline_body}"
    );
    let detail_offline: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail_offline.workspace.status, WorkspaceStatus::Paused);

    struct MockTunnelGuard {
        cancel: tokio_util::sync::CancellationToken,
        task: Option<tokio::task::JoinHandle<()>>,
    }
    impl Drop for MockTunnelGuard {
        fn drop(&mut self) {
            self.cancel.cancel();
            if let Some(t) = self.task.take() {
                t.abort();
            }
        }
    }
    impl MockTunnelGuard {
        async fn shutdown(mut self) {
            self.cancel.cancel();
            if let Some(t) = self.task.take() {
                let _ = t.await;
            }
        }
    }

    let mock_cancel = tokio_util::sync::CancellationToken::new();
    let mock_cancel_child = mock_cancel.clone();
    let mock_cfg = taskflow_agent_mods::agent_tunnel_client::AgentTunnelClientConfig {
        control_url: ctrl_url.clone(),
        node_id: "node-a".into(),
        cluster_token: String::new(),
        agent_version: "0.2.0-mock".into(),
    };
    let mock_router = axum::Router::new().route(
        "/agent/v1/workspaces/{ws_id}/action",
        axum::routing::post(|| async {
            (
                axum::http::StatusCode::CONFLICT,
                axum::Json(serde_json::json!({
                    "code": "ERR_CONFLICT",
                    "message": "simulated resume conflict"
                })),
            )
        }),
    );
    let mock_tunnel_guard = MockTunnelGuard {
        cancel: mock_cancel,
        task: Some(tokio::spawn(async move {
            taskflow_agent_mods::agent_tunnel_client::run_tunnel_client_loop(
                mock_cfg,
                mock_router,
                mock_cancel_child,
            )
            .await;
        })),
    };
    let _ = client
        .post(format!("{ctrl_url}/internal/v1/nodes/node-a/heartbeat"))
        .json(&NodeHeartbeatRequest {
            report_seq: 999999,
            cpu_usage_pct: 1.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 10000,
            disk_used_mb: 100,
            hosted_workspaces: Vec::new(),
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let fail_turn_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "SHOULD_FAIL_SYNC".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("turn-fail-sync-1".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(
        fail_turn_resp.status(),
        reqwest::StatusCode::CONFLICT,
        "failed Resume reactivation during POST /turns must return 409 instead of fake 200 OK"
    );

    let detail_after: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail_after.workspace.status, WorkspaceStatus::Paused);
    assert!(
        detail_after
            .workspace
            .last_error
            .as_deref()
            .is_some_and(|e| !e.is_empty()),
        "workspace last_error must be populated on failed Resume"
    );

    mock_tunnel_guard.shutdown().await;

    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_inplace_upgrade_gate_allows_idle_blocks_active_and_warm_reattaches() {
    use taskflow_proto::{
        AgentUpgradeRequest, HostingMode, SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse,
        TaskItemAction, TaskItemActionRequest, UpdateJob, UpdateJobStatus, UpdateRole,
        UpdateStatusResponse, WorkspaceRuntimeStateFile, WorkspaceSessionHistoryResponse,
    };

    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("control");
    let ws_a = tmp.path().join("ws-a");
    let scratch_a = tmp.path().join("scratch-a");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&ws_a).unwrap();
    std::fs::create_dir_all(&scratch_a).unwrap();

    let mock_script = tmp.path().join("mock_acp_warm_reattach.py");
    std::fs::write(
        &mock_script,
        r#"import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

sessions = {}
sess_seq = 0
for raw in iter(sys.stdin.readline, ""):
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params", {})

    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-acp-warm", "version": "1.0.0"},
                "agentCapabilities": {"loadSession": False}
            }
        })
    elif method == "session/new":
        sess_seq += 1
        sid = f"warm-sid-{sess_seq}"
        sessions[sid] = 0
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        sessions[sid] = sessions.get(sid, 0) + 1
        prompt_items = params.get("prompt", [])
        text = prompt_items[0].get("text", "") if prompt_items else ""
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"OK:{text}"}}
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#,
    )
    .unwrap();

    let script_toml_path = toml_path(&mock_script);
    let profiles_a = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP Agent"
command = "python3"
args = ["-u", "{script_toml_path}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#
    );

    let admin_tok = "warm-e2e-admin";
    let cls_tok = "warm-e2e-cluster";
    let (ctrl_handle, ctrl_url, hub_slot) =
        start_control_with_hub(&ctrl_root, Some(admin_tok), Some(cls_tok)).await;
    let (agent_a, _url_a) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        Some(cls_tok),
        false,
        &profiles_a,
    )
    .await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    // 1) Create workspace and execute Turn 1 until SessionIdle + WorkspaceStatus::Idle.
    let ws1: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Warm Reattach WS".into(),
            owner_group: "dev".into(),
            common_goal: "Verify idle upgrade and warm reattach".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("warm-proj".into()),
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
        .json()
        .await
        .unwrap();

    let t1_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "TURN_1_IDLE_CHECK".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: Some("node-a".into()),
            idempotency_key: Some("warm-turn-1".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let t1_status = t1_resp.status();
    let t1_text = t1_resp.text().await.unwrap();
    assert!(
        t1_status.is_success(),
        "Turn 1 failed ({t1_status}): {t1_text}"
    );
    let t1: SubmitWorkspaceTurnResponse = serde_json::from_str(&t1_text).unwrap();

    let mut turn1_idle = false;
    let mut rev_before_stop = 0i64;
    let mut ws1_epoch = 0i64;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Idle
            && d.workspace.context_revision >= 1
            && d.items
                .iter()
                .any(|i| i.item_id == t1.item_id && i.status == TaskItemStatus::SessionIdle)
        {
            rev_before_stop = d.workspace.context_revision;
            ws1_epoch = d.workspace.current_epoch;
            turn1_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        turn1_idle,
        "Turn 1 should leave ws1 IDLE with SessionIdle item"
    );

    // 1b) Create a second workspace that fails immediately into BLOCKED so we verify both
    //     IDLE + BLOCKED coexist with busy_workspace_count=0 and both warm-reattach cleanly.
    let (ws_blk, _t_blk, i_blk) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        Some(admin_tok),
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Blocked Warm Reattach WS".into(),
            owner_group: "dev".into(),
            common_goal: "Verify BLOCKED warm reattach".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Quick Fail".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "exit 1".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: false,
        },
    )
    .await;
    let start_blk = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_blk.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "trigger quick fail to BLOCKED".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert!(start_blk.status().is_success());
    let mut blk_ready = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}",
                ws_blk.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Blocked {
            blk_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(blk_ready, "ws_blk should reach BLOCKED");

    // 2) Confirm hosted_workspace_count == 2 (ws1 IDLE + ws_blk BLOCKED) while busy_workspace_count == 0
    //    and updates/status reports no block_reason (supports_idle_inplace_upgrade=true).
    let mut node_view_ok = false;
    for _ in 0..40 {
        let nodes: Vec<WorkerNodeView> = client
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(na) = nodes.iter().find(|n| n.node.node_id == "node-a") {
            if na.hosted_workspace_count == 2 && na.busy_workspace_count == 0 {
                assert!(na.node.host_info.supports_idle_inplace_upgrade);
                node_view_ok = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        node_view_ok,
        "node-a must report hosted_workspace_count=2, busy_workspace_count=0"
    );

    let upd_status_idle: UpdateStatusResponse = client
        .get(format!("{ctrl_url}/api/v1/updates/status"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let upd_a_idle = upd_status_idle
        .nodes
        .iter()
        .find(|n| n.node_id == "node-a")
        .expect("node-a must exist in updates/status");
    assert_eq!(upd_a_idle.hosted_task_count, 2);
    assert_eq!(upd_a_idle.busy_task_count, 0);
    assert_eq!(upd_a_idle.block_reason, None);

    // 3) Gracefully shut down agent_a; verify runtime_state.json preserves IDLE & BLOCKED, and clean
    //    quiesce skips redundant checkpoint commits (context_revision stays unchanged).
    agent_a
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
    let ws1_dir = ws_a.join("workspaces").join("warm-proj");
    let state_path = ws1_dir.join(".taskflow").join("runtime_state.json");
    let state_raw = std::fs::read_to_string(&state_path).expect("runtime_state.json must exist");
    let persisted: WorkspaceRuntimeStateFile = serde_json::from_str(&state_raw).unwrap();
    assert_eq!(persisted.status, WorkspaceStatus::Idle);

    let blk_state_path = ws_a
        .join("workspaces")
        .join(&ws_blk.workspace_id)
        .join(".taskflow")
        .join("runtime_state.json");
    let blk_state_raw =
        std::fs::read_to_string(&blk_state_path).expect("ws_blk runtime_state.json must exist");
    let blk_persisted: WorkspaceRuntimeStateFile = serde_json::from_str(&blk_state_raw).unwrap();
    assert_eq!(blk_persisted.status, WorkspaceStatus::Blocked);

    let ws1_ctrl_after_stop: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws1_ctrl_after_stop.workspace.status, WorkspaceStatus::Idle);
    assert_eq!(
        ws1_ctrl_after_stop.workspace.context_revision, rev_before_stop,
        "clean IDLE workspace shutdown must skip redundant checkpoint commit"
    );

    // 4) Start a new agent_a2 on same directory and verify immediate Scheme B warm reattach without /activate
    //    for both ws1 (IDLE) and ws_blk (BLOCKED).
    let (agent_a2, _url_a2) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        Some(cls_tok),
        false,
        &profiles_a,
    )
    .await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let (rt_status, rt_bytes) = tunnel_send_agent(
        &hub_slot,
        "node-a",
        "GET",
        &format!("/agent/v1/workspaces/{}/runtime", ws1.workspace_id),
        Some(cls_tok),
        None,
    )
    .await;
    assert_eq!(
        rt_status,
        axum::http::StatusCode::OK,
        "warm reattach should register ws1 immediately on startup without Control /activate"
    );
    let snap: HostedWorkspaceSnapshot = serde_json::from_slice(&rt_bytes).unwrap();
    assert_eq!(snap.workspace_status, WorkspaceStatus::Idle);
    assert!(
        !snap.sessions.is_empty(),
        "warm reattach snapshot should include persisted session summaries"
    );

    let (rt_blk_status, rt_blk_bytes) = tunnel_send_agent(
        &hub_slot,
        "node-a",
        "GET",
        &format!("/agent/v1/workspaces/{}/runtime", ws_blk.workspace_id),
        Some(cls_tok),
        None,
    )
    .await;
    assert_eq!(
        rt_blk_status,
        axum::http::StatusCode::OK,
        "warm reattach should register ws_blk immediately on startup without Control /activate"
    );
    let snap_blk: HostedWorkspaceSnapshot = serde_json::from_slice(&rt_blk_bytes).unwrap();
    assert_eq!(snap_blk.workspace_status, WorkspaceStatus::Blocked);

    // 4b) Verify Control blocks /turns, workspace Resume, item Resume, and /input with 409 ERR_NODE_BUSY
    //     while an active Agent UpdateJob exists on node-a.
    let db_url = format!("sqlite://{}", ctrl_root.join("control.db").display());
    {
        let repo_tmp = taskflow_storage::TaskFlowRepo::connect(&db_url)
            .await
            .unwrap();
        repo_tmp
            .create_update_job(&UpdateJob {
                job_id: "UPD-GUARD-E2E".into(),
                role: UpdateRole::Agent,
                target_id: "node-a".into(),
                from_version: "0.2.0-rc.21".into(),
                to_version: "99.0.0".into(),
                platform: "linux-x86_64".into(),
                hosting_mode: HostingMode::Manual,
                status: UpdateJobStatus::Restarting,
                package_sha256: "00".repeat(32),
                backup_path: None,
                restore_admin_status: None,
                error_detail: None,
                started_at: "2026-12-06T00:00:00Z".into(),
                finished_at: None,
                ..Default::default()
            })
            .await
            .unwrap();
        repo_tmp.close().await;
    }

    for (label, resp) in [
        (
            "POST /turns",
            client
                .post(format!(
                    "{ctrl_url}/api/v1/workspaces/{}/turns",
                    ws1.workspace_id
                ))
                .bearer_auth(admin_tok)
                .json(&SubmitWorkspaceTurnRequest {
                    prompt: "BLOCKED_BY_UPGRADE".into(),
                    session_key: Some("main".into()),
                    agent_profile: Some("mock-acp".into()),
                    permission_mode: None,
                    model: None,
                    thought_level: None,
                    target_node_id: Some("node-a".into()),
                    idempotency_key: Some("blocked-turn".into()),
                    attachments: Vec::new(),
                    ..Default::default()
                })
                .send()
                .await
                .unwrap(),
        ),
        (
            "POST /workspaces/actions Resume",
            client
                .post(format!(
                    "{ctrl_url}/api/v1/workspaces/{}/actions",
                    ws_blk.workspace_id
                ))
                .bearer_auth(admin_tok)
                .json(&WorkspaceActionRequest {
                    action: WorkspaceAction::Resume,
                    expected_version: None,
                    reason: None,
                })
                .send()
                .await
                .unwrap(),
        ),
        (
            "POST /items/actions Resume",
            client
                .post(format!("{ctrl_url}/api/v1/items/{}/actions", i_blk.item_id))
                .bearer_auth(admin_tok)
                .json(&TaskItemActionRequest {
                    action: TaskItemAction::Resume,
                    reason: None,
                })
                .send()
                .await
                .unwrap(),
        ),
        (
            "POST /input",
            client
                .post(format!(
                    "{ctrl_url}/api/v1/workspaces/{}/input",
                    ws1.workspace_id
                ))
                .bearer_auth(admin_tok)
                .json(&WorkspaceInputCommand {
                    expected_epoch: ws1_epoch,
                    idempotency_key: "blocked-input".into(),
                    payload: WorkspaceInputPayload::RawStdin {
                        item_id: t1.item_id.clone(),
                        input_text: "hi".into(),
                        append_newline: false,
                        close_stdin_eof: false,
                    },
                })
                .send()
                .await
                .unwrap(),
        ),
    ] {
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::CONFLICT,
            "{label} must return 409 while node-a is upgrading"
        );
        let err_body: ApiErrorBody = resp.json().await.unwrap();
        assert_eq!(err_body.code, "ERR_NODE_BUSY", "{label}: {err_body:?}");
    }

    {
        let repo_tmp = taskflow_storage::TaskFlowRepo::connect(&db_url)
            .await
            .unwrap();
        repo_tmp
            .update_job_status(
                "UPD-GUARD-E2E",
                UpdateJobStatus::Failed,
                None,
                Some("end guard test"),
                true,
            )
            .await
            .unwrap();
        repo_tmp.close().await;
    }

    // Turn 2 proceeds directly on the warm-reattached agent_a2.
    let t2_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "TURN_2_WARM_REATTACH".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("warm-turn-2".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert!(t2_resp.status().is_success());

    let mut turn2_ok = false;
    for _ in 0..80 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws1.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let meta_turns = hist
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if meta_turns >= 2
            && hist
                .events
                .iter()
                .any(|e| e.payload.to_string().contains("TURN_2_WARM_REATTACH"))
        {
            turn2_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(turn2_ok, "Turn 2 must succeed after warm reattach");

    // 5) Launch an active PTY workspace on node-a and verify busy_workspace_count=1 & upgrade 409 ERR_NODE_BUSY.
    let (ws2, _t2, _i2) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        Some(admin_tok),
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Active Blocking WS".into(),
            owner_group: "dev".into(),
            common_goal: "Verify active workspace blocks upgrade".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Long Sleep".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sleep 30".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: false,
        },
    )
    .await;

    let start_ws2 = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws2.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "start active blocking ws".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert!(start_ws2.status().is_success());

    let mut ws2_active = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Active
            && d.migrations
                .iter()
                .all(|m| m.phase == MigrationPhase::Succeeded)
        {
            ws2_active = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        ws2_active,
        "ws2 must finish migration and reach ACTIVE on node-a"
    );

    let mut busy_seen = false;
    for _ in 0..40 {
        let nodes: Vec<WorkerNodeView> = client
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(na) = nodes.iter().find(|n| n.node.node_id == "node-a") {
            if na.busy_workspace_count == 1 && na.hosted_workspace_count == 3 {
                busy_seen = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        busy_seen,
        "node-a must report hosted=2, busy=1 while ws2 is ACTIVE"
    );

    let upd_status_busy: UpdateStatusResponse = client
        .get(format!("{ctrl_url}/api/v1/updates/status"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let upd_a_busy = upd_status_busy
        .nodes
        .iter()
        .find(|n| n.node_id == "node-a")
        .unwrap();
    assert_eq!(upd_a_busy.busy_task_count, 1);
    assert!(upd_a_busy.block_reason.is_some());

    let (upg_busy_status, upg_busy_bytes) = tunnel_send_agent(
        &hub_slot,
        "node-a",
        "POST",
        "/agent/v1/upgrade",
        Some(cls_tok),
        Some(
            serde_json::to_value(&AgentUpgradeRequest {
                job_id: "UPD-BUSY-TEST".into(),
                target_version: "99.0.0".into(),
                package_url: "/internal/v1/updates/packages/99.0.0/linux-x86_64/agent".into(),
                sha256: "00".repeat(32),
                expected_size_bytes: 0,
            })
            .unwrap(),
        ),
    )
    .await;
    let upg_busy_text = String::from_utf8_lossy(&upg_busy_bytes).into_owned();
    if upg_busy_status != axum::http::StatusCode::CONFLICT {
        let (_, rt_ws2_bytes) = tunnel_send_agent(
            &hub_slot,
            "node-a",
            "GET",
            &format!("/agent/v1/workspaces/{}/runtime", ws2.workspace_id),
            Some(cls_tok),
            None,
        )
        .await;
        let rt_ws2 = String::from_utf8_lossy(&rt_ws2_bytes).into_owned();
        let ctrl_ws2 = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        panic!(
            "expected 409 ERR_NODE_BUSY, got {upg_busy_status}: {upg_busy_text}\nagent_ws2_runtime={rt_ws2}\nctrl_ws2={ctrl_ws2}"
        );
    }
    let busy_err: ApiErrorBody = serde_json::from_str(&upg_busy_text).unwrap();
    assert_eq!(busy_err.code, "ERR_NODE_BUSY");

    // Pause ws2 before tearing down agent_a2 so we can test Scheme A fallback cleanly on ws1.
    let _ = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws2.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("pause active item".into()),
        })
        .send()
        .await
        .unwrap();
    for _ in 0..40 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Paused {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Confirm pausing ws2 converges node-a busy_workspace_count to 0 and clears upgrade block_reason.
    let mut paused_upgrade_ready = false;
    for _ in 0..40 {
        let nodes_after_pause: Vec<WorkerNodeView> = client
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let upd_after_pause: UpdateStatusResponse = client
            .get(format!("{ctrl_url}/api/v1/updates/status"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let na = nodes_after_pause
            .iter()
            .find(|n| n.node.node_id == "node-a")
            .unwrap();
        let ua = upd_after_pause
            .nodes
            .iter()
            .find(|n| n.node_id == "node-a")
            .unwrap();
        if na.busy_workspace_count == 0 && ua.busy_task_count == 0 && ua.block_reason.is_none() {
            paused_upgrade_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        paused_upgrade_ready,
        "pausing ws2 must clear node-a busy_workspace_count and upgrade block_reason"
    );

    agent_a2
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();

    // 6) Induce HEAD mismatch on ws1 local repo; restart agent_a3 and verify Scheme A lazy fallback.
    let commit_out = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "--allow-empty",
            "-m",
            "local-head-mismatch",
        ])
        .current_dir(&ws1_dir)
        .output()
        .unwrap();
    assert!(
        commit_out.status.success(),
        "git empty commit failed: {}",
        String::from_utf8_lossy(&commit_out.stderr)
    );

    let (agent_a3, _url_a3) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        Some(cls_tok),
        false,
        &profiles_a,
    )
    .await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let mut state_removed = false;
    for _ in 0..50 {
        if !state_path.exists() {
            state_removed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        state_removed,
        "runtime_state.json must be removed after HEAD mismatch discard"
    );

    let (rt_after_mismatch_status, _) = tunnel_send_agent(
        &hub_slot,
        "node-a",
        "GET",
        &format!("/agent/v1/workspaces/{}/runtime", ws1.workspace_id),
        Some(cls_tok),
        None,
    )
    .await;
    assert_eq!(
        rt_after_mismatch_status,
        axum::http::StatusCode::NOT_FOUND,
        "HEAD mismatch must discard warm reattach and fall back to Scheme A lazy reactivation"
    );

    // Submitting Turn 3 lazily reactivates ws1 via Control /activate -> succeeds!
    let t3_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws1.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "TURN_3_SCHEME_A_FALLBACK".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("warm-turn-3".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert!(t3_resp.status().is_success());

    let mut turn3_ok = false;
    for _ in 0..80 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws1.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if hist
            .events
            .iter()
            .any(|e| e.payload.to_string().contains("TURN_3_SCHEME_A_FALLBACK"))
        {
            turn3_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        turn3_ok,
        "Turn 3 must succeed via Scheme A lazy reactivation fallback"
    );

    // Wait until ws1 returns to IDLE and runtime_state.json exists before testing stream lazy reattach.
    let mut ws1_idle_ready = false;
    for _ in 0..100 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Idle && state_path.exists() {
            ws1_idle_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ws1_idle_ready, "ws1 must settle to IDLE after Turn 3");

    agent_a3
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();

    // 7) Induce another HEAD mismatch so agent_a4 discards warm reattach, then verify
    //    GET /api/v1/workspaces/{id}/stream transparently triggers idle lazy reattach.
    let commit_out2 = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "--allow-empty",
            "-m",
            "local-head-mismatch-for-stream-reattach",
        ])
        .current_dir(&ws1_dir)
        .output()
        .unwrap();
    assert!(
        commit_out2.status.success(),
        "git empty commit for stream reattach failed: {}",
        String::from_utf8_lossy(&commit_out2.stderr)
    );

    let (agent_a4, _url_a4) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        Some(cls_tok),
        false,
        &profiles_a,
    )
    .await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let mut state_removed2 = false;
    for _ in 0..50 {
        if !state_path.exists() {
            state_removed2 = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        state_removed2,
        "runtime_state.json must be removed after second HEAD mismatch discard"
    );

    let (rt_before_stream_status, _) = tunnel_send_agent(
        &hub_slot,
        "node-a",
        "GET",
        &format!("/agent/v1/workspaces/{}/runtime", ws1.workspace_id),
        Some(cls_tok),
        None,
    )
    .await;
    assert_eq!(
        rt_before_stream_status,
        axum::http::StatusCode::NOT_FOUND,
        "ws1 should not be hosted on agent_a4 before opening SSE stream"
    );

    let stream_resp = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream",
            ws1.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(
        stream_resp.status(),
        reqwest::StatusCode::OK,
        "GET /stream must lazily re-attach hosted IDLE workspace on 404"
    );
    let content_type = stream_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        content_type.contains("text/event-stream"),
        "expected text/event-stream content-type, got {content_type}"
    );
    drop(stream_resp);

    let (rt_after_stream_status, _) = tunnel_send_agent(
        &hub_slot,
        "node-a",
        "GET",
        &format!("/agent/v1/workspaces/{}/runtime", ws1.workspace_id),
        Some(cls_tok),
        None,
    )
    .await;
    assert_eq!(
        rt_after_stream_status,
        axum::http::StatusCode::OK,
        "ws1 must be hosted on agent_a4 immediately after lazy stream reattach"
    );
    assert!(
        state_path.exists(),
        "runtime_state.json must be recreated after lazy stream reattach"
    );

    let paused_stream_resp = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/stream",
            ws2.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(
        paused_stream_resp.status(),
        reqwest::StatusCode::NOT_FOUND,
        "PAUSED workspace must not be lazily re-attached via GET /stream"
    );

    let _ = agent_a4.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
#[cfg(unix)]
async fn e2e_process_data_dir_migration_and_readonly_browsing() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let root_a_slow = tmp.path().join("node-a-data-slow");
    let root_a_fast = tmp.path().join("node-a-data-fast");
    let root_b_data = tmp.path().join("node-b-data");
    std::fs::create_dir_all(&root_a_slow).unwrap();
    std::fs::create_dir_all(&root_a_fast).unwrap();
    std::fs::create_dir_all(&root_b_data).unwrap();

    // Create bare remote process-data Git repo and seed an initial commit on main.
    let data_bare = tmp.path().join("process-data-remote.git");
    assert!(
        std::process::Command::new("git")
            .args(["init", "--bare"])
            .arg(&data_bare)
            .status()
            .unwrap()
            .success()
    );
    let data_seed = tmp.path().join("data-seed");
    assert!(
        std::process::Command::new("git")
            .args(["clone"])
            .arg(&data_bare)
            .arg(&data_seed)
            .status()
            .unwrap()
            .success()
    );
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["checkout", "-B", "main"])
        .status()
        .unwrap();
    std::fs::create_dir_all(data_seed.join("src")).unwrap();
    std::fs::write(data_seed.join("src/init.txt"), b"from-remote-seed\n").unwrap();
    std::fs::write(data_seed.join(".gitignore"), b"*.cache\n").unwrap();
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["config", "user.name", "Seed"])
        .status()
        .unwrap();
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["config", "user.email", "seed@local"])
        .status()
        .unwrap();
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["add", "-A"])
        .status()
        .unwrap();
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["commit", "-m", "initial process data"])
        .status()
        .unwrap();
    assert!(
        std::process::Command::new("git")
            .current_dir(&data_seed)
            .args(["push", "origin", "HEAD:refs/heads/main"])
            .status()
            .unwrap()
            .success()
    );

    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, None, Some("e2e-data-cls")).await;
    let extra_a = format!(
        "[[initiators.git-workspace.config.data_roots]]\npath = \"{}\"\npriority = 200\nmin_free_mb = 1\n[[initiators.git-workspace.config.data_roots]]\npath = \"{}\"\npriority = 10\nmin_free_mb = 1\n",
        toml_path(&root_a_slow),
        toml_path(&root_a_fast),
    );
    let extra_b = format!(
        "[[initiators.git-workspace.config.data_roots]]\npath = \"{}\"\npriority = 50\nmin_free_mb = 1\n",
        toml_path(&root_b_data),
    );
    let (agent_a, _) = start_agent_with_options(
        "node-a",
        &tmp.path().join("agent-a"),
        &tmp.path().join("scratch-a"),
        &ctrl_url,
        Some("e2e-data-cls"),
        false,
        "",
        &extra_a,
    )
    .await;
    let (agent_b, _) = start_agent_with_options(
        "node-b",
        &tmp.path().join("agent-b"),
        &tmp.path().join("scratch-b"),
        &ctrl_url,
        Some("e2e-data-cls"),
        false,
        "",
        &extra_b,
    )
    .await;

    let client = no_proxy_client();
    // Wait for both nodes to register with data_roots populated.
    let mut node_a_ready = false;
    for _ in 0..40 {
        let nodes: Vec<WorkerNodeView> = client
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if nodes.len() == 2
            && nodes
                .iter()
                .find(|n| n.node.node_id == "node-a")
                .is_some_and(|n| n.node.host_info.data_roots.len() == 2)
        {
            node_a_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(node_a_ready, "node-a data_roots should appear in heartbeat");

    // Create workspace with process_data_store enabled and a script that verifies env vars & mutates data dir.
    let cmd = "printf '%s|%s|%s\\n' \"$TASKFLOW_DATA_DIR\" \"$TASKFLOW_TMP_DIR\" \"$TASKFLOW_ARTIFACTS_DIR\" > \"$TASKFLOW_ARTIFACTS_DIR/env_check.txt\" && printf 'generated-by-node-a\\n' > \"$TASKFLOW_DATA_DIR/src/generated.txt\" && printf 'cached' > \"$TASKFLOW_DATA_DIR/skip.cache\"";
    let (ws, task, item1) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        None,
        CreateWorkspaceRequest {
            workspace_id: None,
            name: "ProcessData Migration E2E".into(),
            owner_group: "qa".into(),
            common_goal: "Verify three-dir separation and data git recovery".into(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["artifacts/**".into(), "docs/**".into()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("pds-proj".into()),
            seed_files: vec![],
            process_data_store: Some(ProcessDataStoreConfig {
                enabled: true,
                git_repo_url: data_bare.to_string_lossy().to_string(),
                base_ref: "main".into(),
                work_branch: Some("feature/pds-test".into()),
                credential_ref: None,
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                clone_depth: None,
                required_disk_mb: 1,
                storage_tags: vec![],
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
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Write Data & Env".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: cmd.into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: false,
        },
    )
    .await;

    let item2_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(2),
            depends_on: vec![item1.item_id.clone()],
            name: "Hold Active For Migration".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sleep 30".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap();
    assert!(item2_resp.status().is_success());

    // While Unbound, scope=data should return Unavailable with summary rather than an error.
    let off_data: WorkspaceFileTreeResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/tree?scope=data&recursive=false",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(off_data.source, WorkspaceFileSource::Unavailable);
    assert!(off_data.data_repo_summary.is_some());

    let mig1: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "bind node-a".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mig1.target_node_id.as_deref(), Some("node-a"));
    wait_migration_succeeded(&client, &ctrl_url, None, &mig1.order_id).await;

    // Wait for item1 completion on node-a while item2 keeps the workspace Active.
    let mut done_a = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.items
            .iter()
            .any(|i| i.item_id == item1.item_id && i.status == TaskItemStatus::Completed)
            && d.workspace.status == WorkspaceStatus::Active
        {
            done_a = true;
            assert!(
                d.workspace
                    .active_data_dir
                    .as_deref()
                    .is_some_and(|p| p.contains("node-a-data-fast")),
                "should pick priority-10 fast root: {:?}",
                d.workspace.active_data_dir
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(done_a, "item should complete on node-a");

    // Verify env check file & lazy scope=data listing + hide_ignored.
    let env_preview: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?scope=workspace&path=artifacts/env_check.txt",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let env_line = env_preview.content.unwrap_or_default();
    assert!(env_line.contains("node-a-data-fast"), "{env_line}");
    assert!(
        env_line.contains(&format!("scratch-a/workspaces/{}", ws.workspace_id)),
        "{env_line}"
    );
    assert!(env_line.contains("/artifacts"), "{env_line}");

    let data_root_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/tree?scope=data&recursive=false&hide_ignored=true",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(data_root_tree.source, WorkspaceFileSource::AgentLive);
    assert!(
        data_root_tree
            .entries
            .iter()
            .any(|e| e.name == "src" && e.is_dir)
    );
    assert!(
        !data_root_tree
            .entries
            .iter()
            .any(|e| e.name == "skip.cache")
    );
    let summary = data_root_tree.data_repo_summary.expect("summary");
    assert_eq!(summary.branch, "feature/pds-test");
    // Item 1 completed with AutoCommitPush, so data repo was auto-archived on task completion.
    assert_eq!(summary.dirty_count, 0);
    assert!(summary.head_sha.is_some());

    // Explicit push from Control API remains idempotent when already archived.
    let push_res: PushDataRepoResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/data-repo/push",
            ws.workspace_id
        ))
        .json(&json!({"message": "manual checkpoint data push"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(push_res.dirty_count, 0);

    // Migrate to node-b -> process data recovered via remote Git into root_b_data!
    let mig2: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "migrate with process data".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut migrated_ok = false;
    for _ in 0..80 {
        let m: MigrationOrder = client
            .get(format!("{ctrl_url}/api/v1/migrations"))
            .send()
            .await
            .unwrap()
            .json::<Vec<MigrationOrder>>()
            .await
            .unwrap()
            .into_iter()
            .find(|x| x.order_id == mig2.order_id)
            .unwrap();
        if m.phase == MigrationPhase::Succeeded {
            assert!(m.sealed_data_commit_sha.is_some());
            migrated_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(migrated_ok, "migration node-a -> node-b should succeed");

    // Verify recovered generated file in node-b process data directory!
    let data_src_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/tree?scope=data&dir=src&recursive=false",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        data_src_tree
            .entries
            .iter()
            .any(|e| e.path == "src/generated.txt"),
        "expected recovered src/generated.txt, got: {:?}",
        data_src_tree.entries
    );

    let rec_content: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?scope=data&path=src/generated.txt",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        rec_content.content.as_deref(),
        Some("generated-by-node-a\n")
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
#[cfg(unix)]
async fn e2e_workspace_online_edit_dispatch_running_pending_and_conflict() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_root = tmp.path().join("agent-a");
    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, None, Some("e2e-edit-cls")).await;
    let (agent_a, _) = start_agent(
        "node-a",
        &agent_root,
        &tmp.path().join("scratch-a"),
        &ctrl_url,
        Some("e2e-edit-cls"),
    )
    .await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, None, &["node-a"]).await;

    let ws_create = CreateWorkspaceRequest {
        default_acp_profile: None,
        acp_llm_endpoint_resource_id: None,
        acp_llm_extra_endpoint_resource_ids: vec![],
        workspace_id: None,
        name: "Online Edit Dispatch E2E".into(),
        owner_group: "qa".into(),
        common_goal: "Verify online edit, idle dispatch, running defer, and 409 conflict".into(),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "main".into(),
        },
        default_input_timeout: Default::default(),
        allow_auto_plan_mutation: false,
        priority: TaskPriority::P1,
        required_slots: 1,
        disk_quota_mb: 512,
        affinity_tags: vec![],
        routing_keywords: vec![],
        assigned_node_id: None,
        work_dir: Some("edit-proj".into()),
        seed_files: vec![WorkspaceSeedFile {
            path: "docs/plan.md".into(),
            content: "# Plan v1\n".into(),
        }],
        process_data_store: None,
        resource_bindings: vec![],
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        governance_bindings: vec![],
        auto_review_override: None,
    };
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .json(&ws_create)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Bind idle workspace to node-a (no task items yet).
    let mig: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "bind idle".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    for _ in 0..60 {
        let ord = client
            .get(format!("{ctrl_url}/api/v1/migrations"))
            .send()
            .await
            .unwrap()
            .json::<Vec<MigrationOrder>>()
            .await
            .unwrap()
            .into_iter()
            .find(|x| x.order_id == mig.order_id)
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    // 1) Idle workspace online edit auto-dispatches immediately!
    let edit_idle: WorkspaceFileMutationResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/plan.md".into(),
            content: "# Plan v2 (auto dispatched)\n".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("update plan v2".into()),
            auto_dispatch: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(edit_idle.dispatched);
    assert!(!edit_idle.pending_sync);
    assert_eq!(
        edit_idle.workspace.node_synced_commit_sha.as_deref(),
        Some(edit_idle.commit_sha.as_str())
    );
    let disk_plan = agent_root.join("workspaces/edit-proj/docs/plan.md");
    assert_eq!(
        std::fs::read_to_string(&disk_plan).unwrap(),
        "# Plan v2 (auto dispatched)\n"
    );

    // 2) mkdir, rename, search, delete also work seamlessly on bound idle workspace.
    let mk_res = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/mkdir",
            ws.workspace_id
        ))
        .json(&MkdirWorkspaceFileRequest {
            path: "docs/sub".into(),
            auto_dispatch: true,
        })
        .send()
        .await
        .unwrap();
    assert!(mk_res.status().is_success());

    let rn_res = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/rename",
            ws.workspace_id
        ))
        .json(&RenameWorkspaceFileRequest {
            from_path: "docs/sub".into(),
            to_path: "docs/archive".into(),
            base_commit_sha: None,
            auto_dispatch: true,
        })
        .send()
        .await
        .unwrap();
    assert!(rn_res.status().is_success());

    let search_res: WorkspaceFileSearchResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/search?scope=workspace&q=plan",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(search_res.entries.iter().any(|e| e.path == "docs/plan.md"));

    // Protected path edit is rejected cleanly.
    let bad_edit = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .json(&PutWorkspaceFileContentRequest {
            path: "tmp/bad.txt".into(),
            content: "nope".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: None,
            auto_dispatch: true,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_edit.status(), reqwest::StatusCode::BAD_REQUEST);

    // Delete `docs/archive` cleanly.
    let del_res = client
        .delete(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files?path=docs/archive&recursive=true&auto_dispatch=true",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap();
    assert!(del_res.status().is_success());

    // 3) Launch active PTY task -> online edit saves to Control with pending_sync=true without interrupting task!
    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Run".into(),
            goal_description: "keep active".into(),
            priority: TaskPriority::P1,
            task_params: Default::default(),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Sleep".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sleep 30".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: None,
            reason: None,
        })
        .send()
        .await
        .unwrap();
    for _ in 0..60 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Active {
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    let edit_running: WorkspaceFileMutationResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/plan.md".into(),
            content: "# Plan v3 (while running)\n".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("edit while running".into()),
            auto_dispatch: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!edit_running.dispatched);
    assert!(edit_running.pending_sync);
    assert_ne!(
        edit_running.workspace.node_synced_commit_sha.as_deref(),
        Some(edit_running.commit_sha.as_str())
    );

    // 4) Dirty file on node triggers 409 Conflict with diffs, then force_overwrite resolves it!
    std::fs::write(&disk_plan, b"# Node local dirty edit\n").unwrap();
    let conflict_http = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/dispatch",
            ws.workspace_id
        ))
        .json(&json!({"force_overwrite": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(conflict_http.status(), reqwest::StatusCode::CONFLICT);
    let conflict_body: WorkspaceFileConflictResponse = conflict_http.json().await.unwrap();
    assert!(
        conflict_body
            .conflict_paths
            .contains(&"docs/plan.md".to_string())
    );
    assert_eq!(
        conflict_body.conflicts[0].control_content.as_deref(),
        Some("# Plan v3 (while running)\n")
    );
    assert_eq!(
        conflict_body.conflicts[0].node_content.as_deref(),
        Some("# Node local dirty edit\n")
    );

    let force_resp: WorkspaceFileMutationResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/dispatch",
            ws.workspace_id
        ))
        .json(&json!({"force_overwrite": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(force_resp.dispatched);
    assert!(!force_resp.pending_sync);
    assert_eq!(
        std::fs::read_to_string(&disk_plan).unwrap(),
        "# Plan v3 (while running)\n"
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
#[cfg(unix)]
async fn e2e_online_edit_while_active_auto_reconciles_on_task_completion() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_root = tmp.path().join("agent-a");
    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, None, Some("e2e-reconcile-cls")).await;
    let (agent_a, _) = start_agent(
        "node-a",
        &agent_root,
        &tmp.path().join("scratch-a"),
        &ctrl_url,
        Some("e2e-reconcile-cls"),
    )
    .await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, None, &["node-a"]).await;

    let cmd = "sleep 1 && mkdir -p \"$TASKFLOW_ARTIFACTS_DIR\" && printf 'task_output_ok\\n' > \"$TASKFLOW_ARTIFACTS_DIR/result.txt\"";
    let (ws, _task, item) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        None,
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Reconcile E2E".into(),
            owner_group: "qa".into(),
            common_goal: "Verify online edit while ACTIVE reconciles on task exit".into(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["artifacts/**".into(), "docs/**".into()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("reconcile-proj".into()),
            seed_files: vec![WorkspaceSeedFile {
                path: "docs/plan.md".into(),
                content: "# Plan v1\n".into(),
            }],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Emit Artifact".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: cmd.into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: false,
        },
    )
    .await;

    let mig_init: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "bind node-a".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    for _ in 0..80 {
        let ord = client
            .get(format!("{ctrl_url}/api/v1/migrations"))
            .send()
            .await
            .unwrap()
            .json::<Vec<MigrationOrder>>()
            .await
            .unwrap()
            .into_iter()
            .find(|x| x.order_id == mig_init.order_id)
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            break;
        }
        assert_ne!(ord.phase, MigrationPhase::Failed, "bind failed: {ord:?}");
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    let _ = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: None,
            reason: None,
        })
        .send()
        .await
        .unwrap();

    // Wait until item starts running (`Active`).
    let mut reached_active = false;
    let mut head_before_edit = None;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Active {
            reached_active = true;
            head_before_edit = d.workspace.head_commit_sha.clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(reached_active, "workspace must become Active");

    // Stale `base_commit_sha` returns 409 Conflict cleanly.
    let stale_cas = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/plan.md".into(),
            content: "# stale\n".into(),
            base_sha256: None,
            base_commit_sha: Some("0000000000000000000000000000000000000000".into()),
            message: None,
            auto_dispatch: true,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(stale_cas.status(), reqwest::StatusCode::CONFLICT);

    // Edit non-conflicting `docs/plan.md` while ACTIVE -> pending_sync=true, task keeps running!
    let edit_resp: WorkspaceFileMutationResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/plan.md".into(),
            content: "# Plan v2 (edited while active)\n".into(),
            base_sha256: None,
            base_commit_sha: head_before_edit,
            message: Some("online edit during active task".into()),
            auto_dispatch: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!edit_resp.dispatched);
    assert!(edit_resp.pending_sync);

    // Wait for workspace completion; auto-reconcile must succeed without failing the task!
    let mut final_detail = None;
    let mut last_detail = None;
    for _ in 0..100 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Completed {
            final_detail = Some(d);
            break;
        }
        last_detail = Some(d);
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let detail = final_detail.unwrap_or_else(|| {
        panic!("workspace did not complete cleanly; last_detail={last_detail:#?}")
    });
    let finished_item = detail
        .items
        .into_iter()
        .find(|i| i.item_id == item.item_id)
        .unwrap();
    assert_eq!(finished_item.status, TaskItemStatus::Completed);

    // Both Control online edit and task artifact exist in Control Git snapshot!
    let plan_git: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?path=docs/plan.md&source=git",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        plan_git.content.as_deref(),
        Some("# Plan v2 (edited while active)\n")
    );
    let art_git: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?path=artifacts/result.txt&source=git",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(art_git.content.as_deref(), Some("task_output_ok\n"));

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
#[cfg(unix)]
async fn e2e_paused_migration_flushes_data_dir_before_handover() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let root_a = tmp.path().join("node-a-data");
    let root_b = tmp.path().join("node-b-data");
    std::fs::create_dir_all(&root_a).unwrap();
    std::fs::create_dir_all(&root_b).unwrap();

    let data_bare = tmp.path().join("paused-data-remote.git");
    assert!(
        std::process::Command::new("git")
            .args(["init", "--bare"])
            .arg(&data_bare)
            .status()
            .unwrap()
            .success()
    );
    let data_seed = tmp.path().join("data-seed");
    assert!(
        std::process::Command::new("git")
            .args(["clone"])
            .arg(&data_bare)
            .arg(&data_seed)
            .status()
            .unwrap()
            .success()
    );
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["checkout", "-B", "main"])
        .status()
        .unwrap();
    std::fs::create_dir_all(data_seed.join("src")).unwrap();
    std::fs::write(data_seed.join("src/base.txt"), b"seed\n").unwrap();
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["config", "user.name", "Seed"])
        .status()
        .unwrap();
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["config", "user.email", "seed@local"])
        .status()
        .unwrap();
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["add", "-A"])
        .status()
        .unwrap();
    std::process::Command::new("git")
        .current_dir(&data_seed)
        .args(["commit", "-m", "init"])
        .status()
        .unwrap();
    assert!(
        std::process::Command::new("git")
            .current_dir(&data_seed)
            .args(["push", "origin", "HEAD:refs/heads/main"])
            .status()
            .unwrap()
            .success()
    );

    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, None, Some("e2e-paused-pds-cls")).await;
    let extra_a = format!(
        "[[initiators.git-workspace.config.data_roots]]\npath = \"{}\"\npriority = 10\nmin_free_mb = 1\n",
        toml_path(&root_a),
    );
    let extra_b = format!(
        "[[initiators.git-workspace.config.data_roots]]\npath = \"{}\"\npriority = 10\nmin_free_mb = 1\n",
        toml_path(&root_b),
    );
    let (agent_a, _) = start_agent_with_options(
        "node-a",
        &tmp.path().join("agent-a"),
        &tmp.path().join("scratch-a"),
        &ctrl_url,
        Some("e2e-paused-pds-cls"),
        false,
        "",
        &extra_a,
    )
    .await;
    let (agent_b, _) = start_agent_with_options(
        "node-b",
        &tmp.path().join("agent-b"),
        &tmp.path().join("scratch-b"),
        &ctrl_url,
        Some("e2e-paused-pds-cls"),
        false,
        "",
        &extra_b,
    )
    .await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, None, &["node-a", "node-b"]).await;

    let (ws, _task, _item) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        None,
        CreateWorkspaceRequest {
            workspace_id: None,
            name: "Paused PDS Migration".into(),
            owner_group: "qa".into(),
            common_goal: "Verify paused migration flushes uncommitted data_dir".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("paused-pds-proj".into()),
            seed_files: vec![],
            process_data_store: Some(ProcessDataStoreConfig {
                enabled: true,
                git_repo_url: data_bare.to_string_lossy().to_string(),
                base_ref: "main".into(),
                work_branch: Some("feature/paused-mig".into()),
                credential_ref: None,
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                clone_depth: None,
                required_disk_mb: 1,
                storage_tags: vec![],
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
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Long Sleep".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sleep 30".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        },
    )
    .await;

    let mig_init: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "bind node-a".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    for _ in 0..80 {
        let ord = client
            .get(format!("{ctrl_url}/api/v1/migrations"))
            .send()
            .await
            .unwrap()
            .json::<Vec<MigrationOrder>>()
            .await
            .unwrap()
            .into_iter()
            .find(|x| x.order_id == mig_init.order_id)
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            break;
        }
        assert_ne!(ord.phase, MigrationPhase::Failed, "bind failed: {ord:?}");
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    let _ = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: None,
            reason: None,
        })
        .send()
        .await
        .unwrap();

    let mut reached_active = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Active {
            reached_active = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    assert!(reached_active, "workspace should become Active");

    let _ = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("pause before migrate".into()),
        })
        .send()
        .await
        .unwrap();

    let mut paused_ws = None;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Paused {
            paused_ws = Some(d.workspace);
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let paused_ws = paused_ws.expect("workspace should become Paused");
    let data_dir_a = std::path::PathBuf::from(
        paused_ws
            .active_data_dir
            .expect("active_data_dir on node-a"),
    );
    std::fs::write(
        data_dir_a.join("src/paused_dirty.txt"),
        b"paused-edit-before-migrate\n",
    )
    .unwrap();

    // Migrate PAUSED workspace to node-b -> must flush dirty data_dir edits before handover!
    let mig: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "paused migrate".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    for _ in 0..100 {
        let ord = client
            .get(format!("{ctrl_url}/api/v1/migrations"))
            .send()
            .await
            .unwrap()
            .json::<Vec<MigrationOrder>>()
            .await
            .unwrap()
            .into_iter()
            .find(|x| x.order_id == mig.order_id)
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            break;
        }
        assert_ne!(
            ord.phase,
            MigrationPhase::Failed,
            "migration failed: {ord:?}"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    let content_b: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?scope=data&path=src/paused_dirty.txt&source=live",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        content_b.content.as_deref(),
        Some("paused-edit-before-migrate\n")
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_checkpoint_and_pause_refresh_git_token_after_control_restart() {
    let temp = TempDir::new().unwrap();
    let ctrl_dir = temp.path().join("control");
    let ws_a = temp.path().join("ws-a");
    let scratch_a = temp.path().join("scratch-a");
    let client = no_proxy_client();

    let admin_tok = "adm-git-refresh";
    let cluster_tok = "cls-git-refresh";

    let (ctrl_handle, ctrl_url) =
        start_control_on_addr(&ctrl_dir, Some(admin_tok), Some(cluster_tok), "127.0.0.1:0").await;
    let ctrl_addr = ctrl_url.trim_start_matches("http://").to_string();
    let (agent_a, _ep_a) =
        start_agent("node-a", &ws_a, &scratch_a, &ctrl_url, Some(cluster_tok)).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    // 1) Create WS1 (BuiltinManaged, no runnable items) and bind to node-a -> IDLE.
    let ws1: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Git Token Refresh On Item Exit".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify checkpoint_push refreshes token after control restart".to_string(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["out/**".to_string()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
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
        .json()
        .await
        .unwrap();

    let task1: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws1.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Task 1".to_string(),
            goal_description: "Produce output file".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mig1: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws1.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "bind ws1 to node-a".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ = wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &mig1.order_id).await;

    let mut ws1_idle = false;
    for _ in 0..50 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Idle {
            ws1_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(ws1_idle, "ws1 should reach IDLE");

    // 2) Verify recovery-context only issues scoped_git_token to the assigned node.
    let ctx_other: taskflow_proto::WorkspaceRecoveryContextResponse = client
        .get(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/recovery-context?node_id=other-node",
            ws1.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        ctx_other.scoped_git_token.is_none(),
        "unassigned requester must not receive a scoped_git_token"
    );
    let ctx_assigned: taskflow_proto::WorkspaceRecoveryContextResponse = client
        .get(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/recovery-context?node_id=node-a",
            ws1.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        ctx_assigned.scoped_git_token.is_some(),
        "assigned node-a must receive a scoped_git_token"
    );

    // 3) Restart Control on the exact same root & listen_addr, clearing all in-memory tokens.
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (ctrl_handle, _) =
        start_control_on_addr(&ctrl_dir, Some(admin_tok), Some(cluster_tok), &ctrl_addr).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    // 4) Dispatch a runnable item onto node-a (whose cached token was invalidated by Control restart).
    let item1: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws1.workspace_id, task1.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Emit File After Control Restart".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sh -c 'mkdir -p out && echo ok > out/after_ctrl_restart.txt'"
                .to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut ws1_done = None;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Completed {
            ws1_done = Some(d);
            break;
        }
        assert_ne!(
            d.workspace.status,
            WorkspaceStatus::Blocked,
            "ws1 became Blocked instead of refreshing git token: last_error={:?}",
            d.workspace.last_error
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let ws1_done = ws1_done.expect("ws1 should reach Completed after Control restart");
    assert!(ws1_done.workspace.last_error.is_none());
    let done_item = ws1_done
        .items
        .iter()
        .find(|i| i.item_id == item1.item_id)
        .expect("item1 present in ws1 detail");
    assert_eq!(done_item.status, TaskItemStatus::Completed);

    let git_file: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?scope=workspace&path=out/after_ctrl_restart.txt&source=git",
            ws1.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(git_file.content.as_deref(), Some("ok\n"));

    // 5) Also verify Pause/Quiesce refreshes invalidated git token after a second Control restart.
    let ws2: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Git Token Refresh On Pause".to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify pause quiesce refreshes token after control restart".to_string(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["out/**".to_string()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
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
        .json()
        .await
        .unwrap();

    let task2: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws2.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Task 2".to_string(),
            goal_description: "Long running item for pause".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let _item2: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws2.workspace_id, task2.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Sleeper".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sh -c 'sleep 15'".to_string(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mig2: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws2.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".to_string(),
            reason: "bind and start ws2".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ = wait_migration_succeeded(&client, &ctrl_url, Some(admin_tok), &mig2.order_id).await;

    let mut ws2_active = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Active {
            ws2_active = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(ws2_active, "ws2 should become Active");

    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (ctrl_handle, _) =
        start_control_on_addr(&ctrl_dir, Some(admin_tok), Some(cluster_tok), &ctrl_addr).await;
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let pause_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws2.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("pause ws2 after control restart".into()),
        })
        .send()
        .await
        .unwrap();
    assert!(
        pause_resp.status().is_success(),
        "pause should succeed after control restart: status={}",
        pause_resp.status()
    );

    let mut ws2_paused = None;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws2.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Paused {
            ws2_paused = Some(d.workspace);
            break;
        }
        assert_ne!(
            d.workspace.status,
            WorkspaceStatus::Blocked,
            "ws2 became Blocked during pause: {:?}",
            d.workspace.last_error
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let ws2_paused = ws2_paused.expect("ws2 should reach Paused after Control restart");
    assert!(ws2_paused.last_error.is_none());

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_acp_interrupt_and_urgent_turn_preserves_session_idle() {
    use taskflow_proto::{
        SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, WorkspaceInputCommand,
        WorkspaceInputPayload, WorkspaceSessionHistoryResponse,
    };

    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("control");
    let ws_a = tmp.path().join("ws-a");
    let scratch_a = tmp.path().join("scratch-a");
    std::fs::create_dir_all(&ws_a).unwrap();
    std::fs::create_dir_all(&scratch_a).unwrap();

    let mock_script = tmp.path().join("mock_acp_interrupt.py");
    std::fs::write(
        &mock_script,
        r#"import json, sys, threading

send_lock = threading.Lock()
def send(obj):
    with send_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

cancel_events = {}
sess_seq = 0

for raw in iter(sys.stdin.readline, ""):
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params", {})

    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-acp-interrupt", "version": "1.0.0"},
                "agentCapabilities": {
                    "loadSession": False,
                    "promptCapabilities": {"embeddedContext": True}
                }
            }
        })
    elif method == "session/new":
        sess_seq += 1
        sid = f"mock-int-{sess_seq}"
        cancel_events[sid] = threading.Event()
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid}})
    elif method == "session/cancel":
        sid = params.get("sessionId")
        ev = cancel_events.get(sid)
        if ev is not None:
            ev.set()
    elif method == "session/prompt":
        sid = params.get("sessionId")
        prompt_items = params.get("prompt", [])
        text = prompt_items[0].get("text", "") if prompt_items else ""
        if "slow_turn" in text:
            ev = cancel_events.setdefault(sid, threading.Event())
            ev.clear()
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": "SLOW_STARTED\n"}
                    }
                }
            })
            def wait_cancel(cur_rid=rid, cur_ev=ev):
                cur_ev.wait(timeout=30)
                send({
                    "jsonrpc": "2.0",
                    "id": cur_rid,
                    "error": {"code": -32800, "message": "Request cancelled"}
                })
            threading.Thread(target=wait_cancel, daemon=True).start()
        elif "urgent_now" in text:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "URGENT_HANDLED"}
                    }
                }
            })
            send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
        else:
            send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#,
    )
    .unwrap();

    let script_toml_path = toml_path(&mock_script);
    let profiles_a = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP Interrupt"
command = "python3"
args = ["-u", "{script_toml_path}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#
    );

    let admin_tok = "acp-int-admin";
    let (ctrl_handle, ctrl_url) = start_control(&ctrl_root, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        None,
        false,
        &profiles_a,
    )
    .await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "ACP Urgent Interrupt WS".into(),
            owner_group: "dev".into(),
            common_goal: "Verify interrupt keeps session IDLE and urgent follow-up succeeds".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("acp-urgent-proj".into()),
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
        .json()
        .await
        .unwrap();

    // 1) Launch slow Turn #1
    let t1_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "slow_turn please".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: Some("node-a".into()),
            idempotency_key: Some("slow-turn-1".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert!(t1_resp.status().is_success());
    let t1: SubmitWorkspaceTurnResponse = t1_resp.json().await.unwrap();

    // Wait until slow turn emits thought chunk and workspace is Active
    let mut slow_running = false;
    let mut last_events = Vec::new();
    for _ in 0..250 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if hist.events.iter().any(|e| {
            format!("{:?}", e.kind) == "AgentThoughtChunk"
                && e.payload.to_string().contains("SLOW_STARTED")
        }) {
            slow_running = true;
            break;
        }
        last_events = hist.events;
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        slow_running,
        "Turn #1 slow_turn should start cleanly; last_events={last_events:?}"
    );

    let cur_ws: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // 2) Send Interrupt while slow_turn is executing -> must cleanly transition to IDLE (NOT BLOCKED)
    let int_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/input",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceInputCommand {
            expected_epoch: cur_ws.workspace.current_epoch,
            idempotency_key: "interrupt-slow-1".into(),
            payload: WorkspaceInputPayload::Interrupt {
                item_id: Some(t1.item_id.clone()),
            },
        })
        .send()
        .await
        .unwrap();
    assert!(
        int_resp.status().is_success(),
        "interrupt input failed: {}",
        int_resp.status()
    );

    let mut settled_idle = false;
    let mut last_detail: Option<WorkspaceDetailResponse> = None;
    for _ in 0..250 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_ne!(
            d.workspace.status,
            WorkspaceStatus::Blocked,
            "cancelled MultiTurn workspace must not enter Blocked: {:?}",
            d.workspace.last_error
        );
        if d.workspace.status == WorkspaceStatus::Idle
            && d.items
                .iter()
                .any(|i| i.item_id == t1.item_id && i.status == TaskItemStatus::SessionIdle)
        {
            assert!(d.workspace.last_error.is_none());
            settled_idle = true;
            break;
        }
        last_detail = Some(d);
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        settled_idle,
        "workspace should return to IDLE after cancel; last_detail={:?}",
        last_detail.as_ref().map(|d| (d.workspace.status, &d.items))
    );

    // 3) Immediately submit urgent Turn #2 on the kept-warm session
    let t2_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "urgent_now handle immediately".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: Some("node-a".into()),
            idempotency_key: Some("urgent-turn-2".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let t2_status = t2_resp.status();
    let t2_body = t2_resp.text().await.unwrap();
    assert!(
        t2_status.is_success(),
        "urgent Turn #2 submit failed: status={t2_status} body={t2_body}"
    );

    let mut urgent_done = false;
    for _ in 0..80 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if hist
            .events
            .iter()
            .any(|e| e.payload.to_string().contains("URGENT_HANDLED"))
        {
            urgent_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        urgent_done,
        "urgent Turn #2 response URGENT_HANDLED must appear in history"
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_workspace_chat_attachments_upload_online_offline_and_turn_delivery() {
    use taskflow_proto::{
        PatchNodeRequest, SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse,
        UploadChatAttachmentsResponse, WorkspaceSessionHistoryResponse,
    };

    fn build_att_multipart(boundary: &str, files: &[(&str, &str, &[u8])]) -> Vec<u8> {
        let mut body = Vec::new();
        for (filename, content_type, bytes) in files {
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"{filename}\"\r\nContent-Type: {content_type}\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(bytes);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        body
    }

    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("control");
    let ws_a = tmp.path().join("ws-a");
    let scratch_a = tmp.path().join("scratch-a");
    std::fs::create_dir_all(&ws_a).unwrap();
    std::fs::create_dir_all(&scratch_a).unwrap();

    let mock_script = tmp.path().join("mock_acp_attachments.py");
    std::fs::write(
        &mock_script,
        r#"import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

sess_seq = 0
for raw in iter(sys.stdin.readline, ""):
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params", {})

    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-acp-att", "version": "1.0.0"},
                "agentCapabilities": {
                    "loadSession": False,
                    "promptCapabilities": {"image": True, "embeddedContext": True}
                }
            }
        })
    elif method == "session/new":
        sess_seq += 1
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": f"mock-att-{sess_seq}"}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        prompt_items = params.get("prompt", [])
        parts = []
        for item in prompt_items:
            t = item.get("type")
            if t == "text":
                parts.append(item.get("text", ""))
            elif t == "image":
                parts.append("[IMG:" + item.get("mimeType", "") + "]")
            elif t == "resource":
                res = item.get("resource", {})
                parts.append("[RES:" + res.get("uri", "") + "]")
        summary = " ".join(parts)
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": f"ATT_OK:{summary}"}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
    elif rid is not None:
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
"#,
    )
    .unwrap();

    let script_toml_path = toml_path(&mock_script);
    let profiles_a = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP Attachments"
command = "python3"
args = ["-u", "{script_toml_path}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#
    );

    let admin_tok = "att-admin";
    let (ctrl_handle, ctrl_url) = start_control(&ctrl_root, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        None,
        false,
        &profiles_a,
    )
    .await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Chat Attachments E2E WS".into(),
            owner_group: "dev".into(),
            common_goal: "Verify chat attachment upload when node is ONLINE vs DRAINING vs OFFLINE"
                .into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("att-proj".into()),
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

    // 1) UNBOUND workspace cannot accept chat attachments and explains why.
    let boundary = "----E2EAttBoundary01";
    let unbound_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/chat-attachments",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(build_att_multipart(
            boundary,
            &[("note.txt", "text/plain", b"unbound check")],
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(unbound_resp.status(), reqwest::StatusCode::CONFLICT);
    let unbound_body = unbound_resp.text().await.unwrap();
    assert!(
        unbound_body.contains("not bound to a running node"),
        "expected unbound reason in 409 body, got: {unbound_body}"
    );

    // 2) Bind workspace via an initial ACP turn on node-a and verify /api/v1/nodes schema.
    let t1_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "hello bind".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: Some("node-a".into()),
            idempotency_key: Some("att-bind-turn-1".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert!(
        t1_resp.status().is_success(),
        "initial bind turn failed: {}",
        t1_resp.status()
    );
    let t1: SubmitWorkspaceTurnResponse = t1_resp.json().await.unwrap();

    let mut bound_idle = false;
    for _ in 0..200 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.assigned_node_id.as_deref() == Some("node-a")
            && d.workspace.status != WorkspaceStatus::Active
            && d.items.iter().any(|i| {
                i.item_id == t1.item_id
                    && matches!(
                        i.status,
                        TaskItemStatus::SessionIdle | TaskItemStatus::Completed
                    )
            })
        {
            bound_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(bound_idle, "workspace must bind to node-a and settle idle");

    let nodes_raw: Vec<Value> = client
        .get(format!("{ctrl_url}/api/v1/nodes"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let node_a_json = nodes_raw
        .iter()
        .find(|n| n.get("node_id").and_then(Value::as_str) == Some("node-a"))
        .expect("node-a must exist in /api/v1/nodes");
    assert_eq!(
        node_a_json.get("admin_status").and_then(Value::as_str),
        Some("ONLINE")
    );
    assert_eq!(
        node_a_json.get("health_status").and_then(Value::as_str),
        Some("HEALTHY")
    );
    assert!(
        node_a_json.get("status").is_none(),
        "WorkerNodeView JSON must not expose a legacy top-level `status` field: {node_a_json}"
    );

    // 3) ONLINE + HEALTHY upload succeeds and writes files under node tmp/chat-attachments/.
    let txt_bytes = b"console attachment upload check\n";
    let png_bytes: &[u8] = &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x01];
    let up_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/chat-attachments",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(build_att_multipart(
            boundary,
            &[
                ("report.txt", "text/plain", txt_bytes),
                ("shot.png", "image/png", png_bytes),
            ],
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(up_resp.status(), reqwest::StatusCode::CREATED);
    let up: UploadChatAttachmentsResponse = up_resp.json().await.unwrap();
    assert_eq!(up.workspace_id, ws.workspace_id);
    assert_eq!(up.attachments.len(), 2);

    let ws_tmp_root = scratch_a.join("workspaces").join(&ws.workspace_id);
    for att in &up.attachments {
        let on_disk = ws_tmp_root.join(&att.rel_path);
        assert!(
            on_disk.is_file(),
            "uploaded attachment missing on disk: {}",
            on_disk.display()
        );
        let stored = std::fs::read(&on_disk).unwrap();
        match att.filename.as_str() {
            "report.txt" => assert_eq!(stored.as_slice(), txt_bytes, "report.txt content mismatch"),
            "shot.png" => assert_eq!(stored.as_slice(), png_bytes, "shot.png content mismatch"),
            other => panic!("unexpected attachment filename stored on disk: {other}"),
        }
    }

    // 4) Deliver uploaded attachments in ACP turn #2 and verify turn completes.
    let t2_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "inspect attached files".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: Some("node-a".into()),
            idempotency_key: Some("att-turn-2".into()),
            attachments: up.attachments.clone(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let t2_status = t2_resp.status();
    let t2_body = t2_resp.text().await.unwrap();
    assert!(
        t2_status.is_success(),
        "attachment turn #2 submit failed: status={t2_status} body={t2_body}"
    );

    let mut att_delivered = false;
    for _ in 0..100 {
        let hist: WorkspaceSessionHistoryResponse = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if hist.events.iter().any(|e| {
            let s = e.payload.to_string();
            s.contains("ATT_OK")
                && s.contains("report.txt")
                && s.contains("shot.png")
                && s.contains("[IMG:image/png]")
                && s.contains("[RES:")
        }) {
            att_delivered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        att_delivered,
        "Turn #2 must deliver uploaded chat attachments and emit ATT_OK in history"
    );

    // 5) DRAINING node rejects upload with explicit admin_status=DRAINING error.
    client
        .patch(format!("{ctrl_url}/api/v1/nodes/node-a"))
        .bearer_auth(admin_tok)
        .json(&PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Draining),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let draining_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/chat-attachments",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(build_att_multipart(
            boundary,
            &[("draining.txt", "text/plain", b"draining check")],
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(draining_resp.status(), reqwest::StatusCode::CONFLICT);
    let draining_body = draining_resp.text().await.unwrap();
    assert!(
        draining_body.contains("is not online") && draining_body.contains("admin_status=DRAINING"),
        "expected draining reason in 409 body, got: {draining_body}"
    );

    // 6) Recover node back to ONLINE -> upload succeeds again.
    client
        .patch(format!("{ctrl_url}/api/v1/nodes/node-a"))
        .bearer_auth(admin_tok)
        .json(&PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Online),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let recovered_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/chat-attachments",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(build_att_multipart(
            boundary,
            &[("recovered.txt", "text/plain", b"recovered ok")],
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(recovered_resp.status(), reqwest::StatusCode::CREATED);

    // 7) Shut down agent_a first so heartbeats do not auto-flip OFFLINE back to ONLINE,
    // then mark node-a OFFLINE and verify upload rejects with explicit admin_status=OFFLINE.
    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    client
        .patch(format!("{ctrl_url}/api/v1/nodes/node-a"))
        .bearer_auth(admin_tok)
        .json(&PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Offline),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let offline_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/chat-attachments",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(build_att_multipart(
            boundary,
            &[("offline.txt", "text/plain", b"offline check")],
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(offline_resp.status(), reqwest::StatusCode::CONFLICT);
    let offline_body = offline_resp.text().await.unwrap();
    assert!(
        offline_body.contains("is not online") && offline_body.contains("admin_status=OFFLINE"),
        "expected offline reason in 409 body, got: {offline_body}"
    );

    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
async fn e2e_v26_multi_repo_migration_quiesce_gate_and_read_only_skip() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let root_a = tmp.path().join("node-a-data");
    let root_b = tmp.path().join("node-b-data");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&root_a).unwrap();
    std::fs::create_dir_all(&root_b).unwrap();

    let run_git = |dir: &Path, args: &[&str]| -> String {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {:?} in {:?} failed: {}",
            args,
            dir,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    let init_bare = |name: &str, fname: &str, body: &str| -> String {
        let bare = tmp.path().join(format!("{name}.git"));
        let seed = tmp.path().join(format!("seed-{name}"));
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&seed).unwrap();
        run_git(&bare, &["init", "--bare", "-b", "main"]);
        run_git(&seed, &["init", "-b", "main"]);
        run_git(&seed, &["config", "user.name", "Seed Bot"]);
        run_git(&seed, &["config", "user.email", "seed@local"]);
        let url = format!("file://{}", bare.to_string_lossy());
        run_git(&seed, &["remote", "add", "origin", &url]);
        std::fs::write(seed.join(fname), body).unwrap();
        run_git(&seed, &["add", "-A"]);
        run_git(&seed, &["commit", "-m", &format!("init {name}")]);
        run_git(&seed, &["push", "-u", "origin", "main"]);
        url
    };

    let url_req = init_bare("reqclean", "req.txt", "req-v1\n");
    let url_dep = init_bare("dep-ro", "dep.txt", "dep-v1\n");

    let (ctrl_handle, ctrl_url) = start_control(&ctrl_dir, None, Some("e2e-multi-mig-cls")).await;
    let extra_a = format!(
        "[[initiators.git-workspace.config.data_roots]]\npath = \"{}\"\npriority = 10\nmin_free_mb = 1\n",
        toml_path(&root_a),
    );
    let extra_b = format!(
        "[[initiators.git-workspace.config.data_roots]]\npath = \"{}\"\npriority = 10\nmin_free_mb = 1\n",
        toml_path(&root_b),
    );
    let (agent_a, _) = start_agent_with_options(
        "node-a",
        &tmp.path().join("agent-a"),
        &tmp.path().join("scratch-a"),
        &ctrl_url,
        Some("e2e-multi-mig-cls"),
        false,
        "",
        &extra_a,
    )
    .await;
    let (agent_b, _) = start_agent_with_options(
        "node-b",
        &tmp.path().join("agent-b"),
        &tmp.path().join("scratch-b"),
        &ctrl_url,
        Some("e2e-multi-mig-cls"),
        false,
        "",
        &extra_b,
    )
    .await;

    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, None, &["node-a", "node-b"]).await;

    let (ws, _task, _item) =
        create_ws_with_single_item(
            &client,
            &ctrl_url,
            None,
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Multi Repo PAUSED Quiesce E2E".into(),
                owner_group: "qa".into(),
                common_goal:
                    "Verify REQUIRE_CLEAN_AND_PUSH gate and READ_ONLY_PULL skip during migration"
                        .into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P1,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: Some("multi-mig-proj".into()),
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
                    repos: vec![
                        taskflow_proto::DataRepoConfig {
                            repo_id: "reqclean".into(),
                            mount_path: "services/reqclean".into(),
                            git_repo_url: url_req.clone(),
                            base_ref: "main".into(),
                            work_branch: Some("main".into()),
                            sync_policy: DataRepoSyncPolicy::RequireCleanAndPush,
                            ..Default::default()
                        },
                        taskflow_proto::DataRepoConfig {
                            repo_id: "dep-ro".into(),
                            mount_path: "libs/dep-ro".into(),
                            git_repo_url: url_dep.clone(),
                            base_ref: "main".into(),
                            work_branch: Some("main".into()),
                            sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                            ..Default::default()
                        },
                    ],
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
            },
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Long Sleep".into(),
                exec_type: "PTY".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "sleep 30".into(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await;

    let mig_init: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "bind node-a".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, None, &mig_init.order_id).await;

    let _ = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: None,
            reason: None,
        })
        .send()
        .await
        .unwrap();

    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Active {
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Pause,
            expected_version: None,
            reason: Some("pause before multi-repo migrate".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let mut paused_ws = None;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Paused {
            paused_ws = Some(d.workspace);
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let paused_ws = paused_ws.expect("workspace should become Paused");
    let data_dir_a = std::path::PathBuf::from(
        paused_ws
            .active_data_dir
            .expect("active_data_dir on node-a"),
    );

    // Case A: Dirty REQUIRE_CLEAN_AND_PUSH must roll back BEFORE GC_SOURCE!
    let dirty_path_a = data_dir_a.join("services/reqclean/dirty_uncommitted.txt");
    std::fs::write(&dirty_path_a, b"uncommitted change\n").unwrap();

    let mig_dirty: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "dirty reqclean should rollback".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut dirty_ord = None;
    for _ in 0..100 {
        let ord = client
            .get(format!("{ctrl_url}/api/v1/migrations"))
            .send()
            .await
            .unwrap()
            .json::<Vec<MigrationOrder>>()
            .await
            .unwrap()
            .into_iter()
            .find(|x| x.order_id == mig_dirty.order_id)
            .unwrap();
        if matches!(
            ord.phase,
            MigrationPhase::RolledBack | MigrationPhase::Failed | MigrationPhase::Succeeded
        ) {
            dirty_ord = Some(ord);
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let dirty_ord = dirty_ord.expect("dirty migration should finish");
    assert_eq!(
        dirty_ord.phase,
        MigrationPhase::RolledBack,
        "expected RolledBack, got: {dirty_ord:?}"
    );
    let dirty_err = dirty_ord.error_detail.as_deref().unwrap_or_default();
    assert!(
        dirty_err.contains("reqclean") && dirty_err.contains("REQUIRE_CLEAN_AND_PUSH"),
        "expected reqclean REQUIRE_CLEAN_AND_PUSH detail in rollback error, got: {dirty_err}"
    );
    assert!(
        dirty_path_a.exists(),
        "dirty source repo must NOT be garbage collected after rollback"
    );
    let det_after_rb: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        det_after_rb.workspace.assigned_node_id.as_deref(),
        Some("node-a")
    );
    assert_eq!(det_after_rb.workspace.status, WorkspaceStatus::Paused);

    // Case B: Clean committed reqclean (unpushed yet) + dirty dep-ro (READ_ONLY_PULL) must succeed,
    // seal exact reqclean SHA, skip dep-ro push, preserve dep-ro sealed SHA on target despite
    // upstream advancing to dep-v2, and reproduce reqclean SHA on node-b.
    std::fs::remove_file(&dirty_path_a).unwrap();
    let req_dir_a = data_dir_a.join("services/reqclean");
    run_git(&req_dir_a, &["config", "user.name", "Worker A"]);
    run_git(&req_dir_a, &["config", "user.email", "worker-a@local"]);
    std::fs::write(req_dir_a.join("req_v2.txt"), b"req-v2-clean\n").unwrap();
    run_git(&req_dir_a, &["add", "-A"]);
    run_git(&req_dir_a, &["commit", "-m", "feat req v2"]);
    let expected_req_sha = run_git(&req_dir_a, &["rev-parse", "HEAD"]);

    let dep_v1_sha = run_git(&data_dir_a.join("libs/dep-ro"), &["rev-parse", "HEAD"]);
    let seed_dep = tmp.path().join("seed-dep-ro");
    std::fs::write(seed_dep.join("dep_upstream_v2.txt"), b"dep-v2\n").unwrap();
    run_git(&seed_dep, &["add", "-A"]);
    run_git(&seed_dep, &["commit", "-m", "upstream dep v2"]);
    run_git(&seed_dep, &["push", "origin", "main"]);

    std::fs::write(
        data_dir_a.join("libs/dep-ro/ro_dirty.txt"),
        b"ro local scratch\n",
    )
    .unwrap();

    let mig_ok: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "clean reqclean + dirty read-only dep".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ok_ord = wait_migration_succeeded(&client, &ctrl_url, None, &mig_ok.order_id).await;
    let sealed_req = ok_ord
        .sealed_data_repos
        .iter()
        .find(|r| r.repo_id == "reqclean")
        .expect("missing reqclean in sealed_data_repos");
    assert_eq!(
        sealed_req.commit_sha.as_deref(),
        Some(expected_req_sha.as_str())
    );
    assert!(!sealed_req.skipped_read_only);
    let sealed_ro = ok_ord
        .sealed_data_repos
        .iter()
        .find(|r| r.repo_id == "dep-ro")
        .expect("missing dep-ro in sealed_data_repos");
    assert!(
        sealed_ro.skipped_read_only,
        "dep-ro must be marked skipped_read_only"
    );
    assert_eq!(
        sealed_ro.commit_sha.as_deref(),
        Some(dep_v1_sha.as_str()),
        "dep-ro should record source pinned commit_sha in sealed_data_repos"
    );

    let det_b: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(det_b.workspace.assigned_node_id.as_deref(), Some("node-b"));
    let data_dir_b = std::path::PathBuf::from(
        det_b
            .workspace
            .active_data_dir
            .expect("active_data_dir on node-b"),
    );
    assert_eq!(
        run_git(
            &data_dir_b.join("services/reqclean"),
            &["rev-parse", "HEAD"]
        ),
        expected_req_sha
    );
    assert_eq!(
        run_git(&data_dir_b.join("libs/dep-ro"), &["rev-parse", "HEAD"]),
        dep_v1_sha,
        "node-b dep-ro should preserve sealed source SHA dep_v1_sha instead of drifting to dep-v2"
    );
    assert!(data_dir_b.join("services/reqclean/req_v2.txt").exists());
    assert!(data_dir_b.join("libs/dep-ro/dep.txt").exists());
    assert!(!data_dir_b.join("libs/dep-ro/dep_upstream_v2.txt").exists());
    assert!(!data_dir_b.join("libs/dep-ro/ro_dirty.txt").exists());

    // Case C (B-P1-4): PAUSED multi-repo migration with a ManualPushOnly repo that has an unpushed local commit
    // must NOT seal/enforce that unpushed local SHA against the target node!
    let url_manual = init_bare("manual-repo", "manual.txt", "v1\n");
    let ws_manual_pds = ProcessDataStoreConfig {
        enabled: true,
        layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
        repos: vec![
            taskflow_proto::DataRepoConfig {
                repo_id: "manual-repo".into(),
                mount_path: "services/manual".into(),
                git_repo_url: url_manual.clone(),
                base_ref: "main".into(),
                work_branch: Some("main".into()),
                sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                ..Default::default()
            },
            taskflow_proto::DataRepoConfig {
                repo_id: "dep-ro".into(),
                mount_path: "libs/dep-ro".into(),
                git_repo_url: url_dep.clone(),
                base_ref: "main".into(),
                work_branch: Some("main".into()),
                sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let (ws_m, _t_m, _i_m) = create_ws_with_single_item(
        &client,
        &ctrl_url,
        None,
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "ManualPushOnly Paused MultiRepo".into(),
            owner_group: "dev".into(),
            common_goal: "Verify ManualPushOnly PAUSED migration fallback".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("multi-manual-proj".into()),
            seed_files: vec![],
            process_data_store: Some(ws_manual_pds),
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        },
        CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Hold".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sleep 25".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        },
    )
    .await;
    let mig_m1: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_m.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "bind a".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl_url, None, &mig_m1.order_id).await;
    let det_m_a: WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_m.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let m_dir_a = std::path::PathBuf::from(det_m_a.workspace.active_data_dir.unwrap())
        .join("services/manual");
    run_git(&m_dir_a, &["config", "user.name", "Worker A"]);
    run_git(&m_dir_a, &["config", "user.email", "worker-a@local"]);
    std::fs::write(m_dir_a.join("unpushed.txt"), b"local only\n").unwrap();
    run_git(&m_dir_a, &["add", "-A"]);
    run_git(&m_dir_a, &["commit", "-m", "unpushed manual commit"]);
    // Heartbeat / git-status will see unpushed local SHA; workspace stays PAUSED when we pause it (without unpushed migration push).
    let _ = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/git-status",
            ws_m.workspace_id
        ))
        .query(&[("scope", "data"), ("refresh_remote", "true")])
        .send()
        .await;
    let mig_m2: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_m.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "paused manualpushonly move to node-b".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ord_m2 = wait_migration_succeeded(&client, &ctrl_url, None, &mig_m2.order_id).await;
    let sealed_m = ord_m2
        .sealed_data_repos
        .iter()
        .find(|r| r.repo_id == "manual-repo");
    assert!(
        sealed_m.is_none_or(|sr| !sr.auto_committed),
        "ManualPushOnly repo must not be treated as auto-committed or block migration: {ord_m2:?}"
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_pty_pause_to_acp_turn_switch_without_conflict() {
    use taskflow_proto::{
        SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, TaskItemAction,
        TaskItemActionRequest,
    };

    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("control");
    let ws_a = tmp.path().join("ws-a");
    let scratch_a = tmp.path().join("scratch-a");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&ws_a).unwrap();
    std::fs::create_dir_all(&scratch_a).unwrap();

    let mock_script = tmp.path().join("mock_acp_pty_switch.py");
    std::fs::write(
        &mock_script,
        r#"import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

seq = 0
for raw in iter(sys.stdin.readline, ""):
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params", {})
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-acp-pty", "version": "1.0.0"},
                "agentCapabilities": {"loadSession": False}
            }
        })
    elif method == "session/new":
        seq += 1
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": f"pty-acp-sess-{seq}"}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        prompt_items = params.get("prompt", [])
        text = prompt_items[0].get("text", "") if prompt_items else ""
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"ECHO:{text}"}}
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#,
    )
    .unwrap();

    let script_toml_path = toml_path(&mock_script);
    #[cfg(windows)]
    let py_bin = "python";
    #[cfg(not(windows))]
    let py_bin = "python3";
    let profiles_a = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP Agent"
command = "{py_bin}"
args = ["-u", "{script_toml_path}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#
    );

    let admin_tok = "e2e-pty-switch-admin";
    let (ctrl_handle, ctrl_url) = start_control(&ctrl_root, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        None,
        false,
        &profiles_a,
    )
    .await;
    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "PTY to ACP Switch E2E".into(),
            owner_group: "qa".into(),
            common_goal: "Verify pausing running PTY immediately enables ACP turns".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: Some("node-a".into()),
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
        .json()
        .await
        .unwrap();

    let mut ready_idle = false;
    for _ in 0..150 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Idle
            && !d.migrations.is_empty()
            && d.migrations
                .iter()
                .all(|m| m.phase == MigrationPhase::Succeeded)
        {
            ready_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ready_idle, "workspace must become IDLE");

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "On-demand PTY".into(),
            goal_description: "Run interactive PTY shell".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    #[cfg(windows)]
    let pty_cmd = "ping -n 30 127.0.0.1".to_string();
    #[cfg(not(windows))]
    let pty_cmd = "sh -c \"trap '' INT; sleep 30\"".to_string();

    let pty_item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "按需终端: bash -i".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: Some(json!({ "on_demand_pty": true })),
            exec_command: pty_cmd,
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let start_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: None,
            reason: Some("launch on-demand PTY".into()),
        })
        .send()
        .await
        .unwrap();
    assert!(start_resp.status().is_success());

    let mut pty_running = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.items
            .iter()
            .any(|i| i.item_id == pty_item.item_id && i.status == TaskItemStatus::Running)
        {
            pty_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(pty_running, "PTY item must become RUNNING");

    // Submitting an ACP turn while PTY is active must return 409 Conflict.
    let busy_turn_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "SHOULD_BE_409".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("pty-busy-turn".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(busy_turn_resp.status(), reqwest::StatusCode::CONFLICT);

    // Pause the active PTY item synchronously stops the PTY process on Agent and converges Control + Agent to IDLE.
    let pause_item_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/items/{}/actions",
            pty_item.item_id
        ))
        .bearer_auth(admin_tok)
        .json(&TaskItemActionRequest {
            action: TaskItemAction::Pause,
            reason: Some("switch to ACP".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(pause_item_resp.status(), reqwest::StatusCode::OK);
    let paused_item: TaskItem = pause_item_resp.json().await.unwrap();
    assert_eq!(paused_item.status, TaskItemStatus::Paused);

    // Immediately verify (zero sleep!) both Control detail and Agent runtime snapshot are cleanly IDLE.
    let det_after: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(det_after.workspace.status, WorkspaceStatus::Idle);
    assert_eq!(det_after.workspace.active_item_id, None);
    assert_eq!(
        det_after
            .items
            .iter()
            .find(|i| i.item_id == pty_item.item_id)
            .map(|i| i.status),
        Some(TaskItemStatus::Paused)
    );

    let snap_after: HostedWorkspaceSnapshot = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/runtime",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snap_after.workspace_status, WorkspaceStatus::Idle);
    assert_eq!(snap_after.active_item_id, None);
    assert!(
        !matches!(
            snap_after.items_runtime_summary.get(&pty_item.item_id),
            Some((TaskItemStatus::Running | TaskItemStatus::AwaitingInput, _))
        ),
        "stale Running/AwaitingInput entry must be purged from runtime snapshot: {:?}",
        snap_after.items_runtime_summary
    );

    // Immediately submit ACP turn after pausing PTY: must succeed 200 without 409 Conflict!
    let turn_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "HELLO_AFTER_PTY".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("after-pty-turn".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let turn_st = turn_resp.status();
    let turn_body = turn_resp.text().await.unwrap();
    assert!(
        turn_st.is_success(),
        "ACP turn after PTY pause must succeed without 409 Conflict, got {turn_st}: {turn_body}"
    );
    let turn_out: SubmitWorkspaceTurnResponse = serde_json::from_str(&turn_body).unwrap();

    let mut acp_idle = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.items
            .iter()
            .any(|i| i.item_id == turn_out.item_id && i.status == TaskItemStatus::SessionIdle)
        {
            acp_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(acp_idle, "ACP turn item must complete to SESSION_IDLE");

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_on_demand_pty_skip_and_resume_skip_lock_serialization() {
    use taskflow_proto::{
        SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, TaskItemAction,
        TaskItemActionRequest,
    };

    let tmp = tempfile::tempdir().unwrap();
    let ctrl_root = tmp.path().join("ctrl");
    let ws_a = tmp.path().join("agent-a-ws");
    let scratch_a = tmp.path().join("agent-a-scratch");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&ws_a).unwrap();
    std::fs::create_dir_all(&scratch_a).unwrap();

    let mock_script = tmp.path().join("mock_acp_pty_skip.py");
    std::fs::write(
        &mock_script,
        r#"import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

seq = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    rid = req.get("id")
    method = req.get("method")
    params = req.get("params") or {}
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-acp", "version": "1.0.0"},
                "agentCapabilities": {"loadSession": True}
            }
        })
    elif method == "session/new":
        seq += 1
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": f"pty-skip-sess-{seq}"}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "ACP_OK"}}
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#,
    )
    .unwrap();

    let script_toml_path = toml_path(&mock_script);
    #[cfg(windows)]
    let py_bin = "python";
    #[cfg(not(windows))]
    let py_bin = "python3";
    let profiles_a = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP Agent"
command = "{py_bin}"
args = ["-u", "{script_toml_path}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#
    );

    let admin_tok = "e2e-pty-skip-admin";
    let (ctrl_handle, ctrl_url) = start_control(&ctrl_root, Some(admin_tok), None).await;
    let (agent_a, _url_a) = start_agent_with_acp(
        "node-a",
        &ws_a,
        &scratch_a,
        &ctrl_url,
        None,
        false,
        &profiles_a,
    )
    .await;
    let client = no_proxy_client();
    wait_nodes_healthy(&client, &ctrl_url, Some(admin_tok), &["node-a"]).await;

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "PTY Skip Lock E2E".into(),
            owner_group: "qa".into(),
            common_goal:
                "Verify skipping on-demand PTY keeps workspace IDLE and serializes Resume+Skip"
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
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: Some("node-a".into()),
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
        .json()
        .await
        .unwrap();

    let mut ready_idle = false;
    for _ in 0..150 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.status == WorkspaceStatus::Idle
            && !d.migrations.is_empty()
            && d.migrations
                .iter()
                .all(|m| m.phase == MigrationPhase::Succeeded)
        {
            ready_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ready_idle, "workspace must become IDLE");

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "On-demand PTY skip".into(),
            goal_description: "Test skip semantics and lock serialization".into(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    #[cfg(windows)]
    let pty_cmd = "ping -n 30 127.0.0.1".to_string();
    #[cfg(not(windows))]
    let pty_cmd = "sh -c \"trap '' INT; sleep 30\"".to_string();

    let pty1: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "按需终端: bash -l".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: Some(json!({ "on_demand_pty": true })),
            exec_command: pty_cmd.clone(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let start_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&WorkspaceActionRequest {
            action: WorkspaceAction::Start,
            expected_version: None,
            reason: Some("launch on-demand PTY 1".into()),
        })
        .send()
        .await
        .unwrap();
    assert!(start_resp.status().is_success());

    let mut pty1_running = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.items
            .iter()
            .any(|i| i.item_id == pty1.item_id && i.status == TaskItemStatus::Running)
        {
            pty1_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(pty1_running, "PTY1 must reach RUNNING");

    // 1. Skip running on-demand PTY: item becomes SKIPPED, workspace stays IDLE (not COMPLETED), and runtime clears immediately.
    let skip_resp = client
        .post(format!("{ctrl_url}/api/v1/items/{}/actions", pty1.item_id))
        .bearer_auth(admin_tok)
        .json(&TaskItemActionRequest {
            action: TaskItemAction::Skip,
            reason: Some("switch console from PTY to ACP".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(skip_resp.status(), reqwest::StatusCode::OK);
    let skipped_pty1: TaskItem = skip_resp.json().await.unwrap();
    assert_eq!(skipped_pty1.status, TaskItemStatus::Skipped);

    let det_after_skip: WorkspaceDetailResponse = client
        .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(det_after_skip.workspace.status, WorkspaceStatus::Idle);
    assert_eq!(det_after_skip.workspace.active_item_id, None);

    let snap_after_skip: HostedWorkspaceSnapshot = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/runtime",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snap_after_skip.workspace_status, WorkspaceStatus::Idle);
    assert_eq!(snap_after_skip.active_item_id, None);

    // ACP turn immediately after skipping PTY succeeds 200.
    let acp_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "AFTER_SKIP".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("after-skip-turn".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert!(acp_resp.status().is_success());
    let acp_out: SubmitWorkspaceTurnResponse = acp_resp.json().await.unwrap();
    let mut acp_idle = false;
    for _ in 0..80 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.items
            .iter()
            .any(|i| i.item_id == acp_out.item_id && i.status == TaskItemStatus::SessionIdle)
        {
            acp_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(acp_idle);

    // 2. Wait for PTY2 to actively run, verify P1-10 (MIGRATING) & P0-1 (PAUSED ws + RUNNING item -> 409),
    //    then pause PTY2 and execute concurrent Resume + Skip under dispatch lock serialization.
    let pty2: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(2),
            depends_on: vec![],
            name: "按需终端: bash -l".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: Some(json!({ "on_demand_pty": true })),
            exec_command: pty_cmd,
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut pty2_running = false;
    for _ in 0..160 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.workspace.active_item_id.as_deref() == Some(pty2.item_id.as_str())
            && d.items
                .iter()
                .any(|i| i.item_id == pty2.item_id && i.status == TaskItemStatus::Running)
        {
            pty2_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        pty2_running,
        "PTY2 must reach RUNNING with workspace.active_item_id == pty2"
    );

    // Verify P1-10 (MIGRATING rejects all actions) and P0-1 (PAUSED ws + RUNNING item rejects RESUME with 409).
    let db_url = format!("sqlite://{}", ctrl_root.join("control.db").display());
    {
        let repo_tmp = taskflow_storage::TaskFlowRepo::connect(&db_url)
            .await
            .unwrap();
        repo_tmp
            .set_workspace_status(&ws.workspace_id, WorkspaceStatus::Migrating, None)
            .await
            .unwrap();
        for action in [
            TaskItemAction::Resume,
            TaskItemAction::Pause,
            TaskItemAction::Skip,
        ] {
            let resp = client
                .post(format!("{ctrl_url}/api/v1/items/{}/actions", pty2.item_id))
                .bearer_auth(admin_tok)
                .json(&TaskItemActionRequest {
                    action,
                    reason: Some("reject while MIGRATING".into()),
                })
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::CONFLICT,
                "action {action:?} must return 409 while workspace is MIGRATING"
            );
        }

        repo_tmp
            .set_workspace_status(&ws.workspace_id, WorkspaceStatus::Paused, None)
            .await
            .unwrap();
        assert_eq!(
            repo_tmp.get_task_item(&pty2.item_id).await.unwrap().status,
            TaskItemStatus::Paused,
            "set_workspace_status(Paused) must converge RUNNING item to PAUSED"
        );
        let paused_resume = client
            .post(format!("{ctrl_url}/api/v1/items/{}/actions", pty2.item_id))
            .bearer_auth(admin_tok)
            .json(&TaskItemActionRequest {
                action: TaskItemAction::Resume,
                reason: Some("must not fast-return OK when workspace is PAUSED".into()),
            })
            .send()
            .await
            .unwrap();
        assert_eq!(
            paused_resume.status(),
            reqwest::StatusCode::CONFLICT,
            "RESUME on RUNNING item inside PAUSED workspace must return 409 Conflict"
        );

        let ws_epoch = repo_tmp
            .get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .current_epoch;
        repo_tmp
            .set_workspace_status(&ws.workspace_id, WorkspaceStatus::Active, None)
            .await
            .unwrap();
        repo_tmp
            .apply_task_item_action(&pty2.item_id, TaskItemAction::Resume, None)
            .await
            .unwrap();
        assert!(
            repo_tmp
                .mark_item_dispatched_running(&ws.workspace_id, &pty2.item_id, ws_epoch)
                .await
                .unwrap(),
            "restore pty2 to RUNNING before testing Pause API"
        );
        repo_tmp.close().await;
    }

    let pause_pty2 = client
        .post(format!("{ctrl_url}/api/v1/items/{}/actions", pty2.item_id))
        .bearer_auth(admin_tok)
        .json(&TaskItemActionRequest {
            action: TaskItemAction::Pause,
            reason: Some("prepare paused PTY".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(pause_pty2.status(), reqwest::StatusCode::OK);
    let paused_pty2: TaskItem = pause_pty2.json().await.unwrap();
    assert_eq!(paused_pty2.status, TaskItemStatus::Paused);

    let (r_res, s_res) = tokio::join!(
        client
            .post(format!("{ctrl_url}/api/v1/items/{}/actions", pty2.item_id))
            .bearer_auth(admin_tok)
            .json(&TaskItemActionRequest {
                action: TaskItemAction::Resume,
                reason: Some("resume PTY2".into()),
            })
            .send(),
        client
            .post(format!("{ctrl_url}/api/v1/items/{}/actions", pty2.item_id))
            .bearer_auth(admin_tok)
            .json(&TaskItemActionRequest {
                action: TaskItemAction::Skip,
                reason: Some("abort PTY2 concurrently".into()),
            })
            .send(),
    );
    let r_res = r_res.unwrap();
    let s_res = s_res.unwrap();
    assert_eq!(s_res.status(), reqwest::StatusCode::OK);
    assert!(
        matches!(
            r_res.status(),
            reqwest::StatusCode::OK | reqwest::StatusCode::CONFLICT
        ),
        "concurrent RESUME returned unexpected status {}",
        r_res.status()
    );

    // Poll deterministically until serialized dispatch/runtime settles cleanly to IDLE / Skipped.
    let mut converged = false;
    let mut last_diag = String::new();
    for _ in 0..160 {
        let det_final: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let snap_final: HostedWorkspaceSnapshot = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let pty2_item = det_final.items.iter().find(|i| i.item_id == pty2.item_id);
        let acp_item = det_final
            .items
            .iter()
            .find(|i| i.item_id == acp_out.item_id);
        let pty2_skipped = pty2_item.is_some_and(|i| i.status == TaskItemStatus::Skipped);
        last_diag = format!(
            "r_status={}, ws_status={:?}, ws_active_item={:?}, ws_runtime_seq={}, pty2_status={:?}, acp_status={:?}, snap_status={:?}, snap_active_item={:?}",
            r_res.status(),
            det_final.workspace.status,
            det_final.workspace.active_item_id,
            det_final.workspace.runtime_seq,
            pty2_item.map(|i| i.status),
            acp_item.map(|i| i.status),
            snap_final.workspace_status,
            snap_final.active_item_id,
        );
        if det_final.workspace.status == WorkspaceStatus::Idle
            && det_final.workspace.active_item_id.as_deref() != Some(pty2.item_id.as_str())
            && det_final.workspace.active_item_id.is_none()
            && pty2_skipped
            && snap_final.workspace_status == WorkspaceStatus::Idle
            && snap_final.active_item_id.is_none()
        {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        converged,
        "workspace and runtime must deterministically converge to IDLE after concurrent Resume+Skip: {last_diag}"
    );

    // Follow-up ACP turn proves zero orphan PTY process or leaked dispatch lock remains.
    let followup_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "AFTER_CONCURRENT_RESUME_SKIP".into(),
            session_key: Some("main".into()),
            agent_profile: Some("mock-acp".into()),
            permission_mode: None,
            model: None,
            thought_level: None,
            target_node_id: None,
            idempotency_key: Some("after-concurrent-resume-skip".into()),
            attachments: Vec::new(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert!(
        followup_resp.status().is_success(),
        "follow-up ACP turn after concurrent Resume+Skip must succeed"
    );
    let followup_out: SubmitWorkspaceTurnResponse = followup_resp.json().await.unwrap();
    let mut followup_idle = false;
    for _ in 0..160 {
        let d: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{}", ws.workspace_id))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.items
            .iter()
            .any(|i| i.item_id == followup_out.item_id && i.status == TaskItemStatus::SessionIdle)
        {
            followup_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        followup_idle,
        "follow-up ACP turn must reach SessionIdle after concurrent Resume+Skip"
    );

    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}
