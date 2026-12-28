#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use axum::body::Bytes;
use futures_util::StreamExt;
use modorch::{
    ApplicationBuilder, ApplicationHandle, ComponentConfig, ComponentDescriptor, ComponentRef,
    DependencyResolution, ExecutionPolicy, FailurePolicy, FrameworkResult, HandlerRegistration,
    Lifecycle, Module, ModuleFactory, ServiceHandle, SetupContext, ShutdownContext,
    ShutdownOptions, config::CompositionConfig, prelude::async_trait,
};
use serde_json::json;
use std::{
    path::Path,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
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
    CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceRequest, ExecutionDriverMode,
    GitRepoSource, HostedWorkspaceSnapshot, MigrateWorkspaceRequest, MigrationMode, MigrationOrder,
    MigrationPhase, NodeAdminStatus, NodeConnectionMode, NodeHealthStatus, OverviewResponse,
    StreamTicketResponse, TUNNEL_INITIAL_STREAM_WINDOW, TUNNEL_PROTOCOL_VERSION, TaskItem,
    TaskPriority, TunnelFrame, UpdateStatusResponse, UploadChatAttachmentsResponse, WorkTask,
    WorkerNodeView, Workspace, WorkspaceRetentionPolicy, encode_tunnel_frame,
};
use taskflow_storage::StorageFactory;
use tempfile::TempDir;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMsg};

fn toml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn no_proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(25))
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

async fn start_v28_control(
    root: &Path,
    cluster_token: Option<&str>,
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

    let cls_line = cluster_token
        .map(|t| format!("cluster_token = \"{t}\"\n"))
        .unwrap_or_default();

    // Note: Intentionally omit `control_advertise_url` so reverse tunnel relative URL
    // resolution (`/git/...` -> `<control_url>/git/...`) is exercised end-to-end.
    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-v28-e2e"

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
listen_addr = "127.0.0.1:0"
enable_ui = false
update_cache_dir = "{}"
update_backup_dir = "{}"
update_state_dir = "{}"
update_check_interval_secs = 0
{cls_line}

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
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v28-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();
    let tunnel_slot = Arc::new(OnceLock::new());

    let mut builder = ApplicationBuilder::new("taskflow-control-v28-e2e");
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

async fn start_tunnel_agent(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    cluster_token: Option<&str>,
) -> (ApplicationHandle, String) {
    start_tunnel_agent_with_raw_config(
        node_id,
        workspace_root,
        scratch_root,
        control_url,
        cluster_token,
        &format!("tunnel://{node_id}"),
        "127.0.0.1:0",
        "",
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_tunnel_agent_with_raw_config(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    cluster_token: Option<&str>,
    advertise_endpoint: &str,
    listen_addr: &str,
    extra_rpc_line: &str,
) -> (ApplicationHandle, String) {
    let cls_line = cluster_token
        .map(|t| format!("cluster_token = \"{t}\"\n"))
        .unwrap_or_default();
    let upd_state_dir = scratch_root.join("update-state");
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
{cls_line}

[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "{node_id}"
node_name = "Worker {node_id}"
advertise_endpoint = "{advertise_endpoint}"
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
listen_addr = "{listen_addr}"
{extra_rpc_line}
control_url = "{control_url}"
node_id = "{node_id}"
update_state_dir = "{}"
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
        toml_path(&upd_state_dir),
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
        .unwrap_or_else(|err| panic!("start_tunnel_agent({node_id}) failed: {err:?}"));
    let addr = bound.lock().unwrap().unwrap();
    (handle, format!("http://{addr}"))
}

async fn wait_node_state(
    client: &reqwest::Client,
    control_url: &str,
    node_id: &str,
    expected_mode: NodeConnectionMode,
    expected_tunnel_connected: bool,
) -> WorkerNodeView {
    for _ in 0..80 {
        if let Ok(resp) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && resp.status().is_success()
            && let Ok(nodes) = resp.json::<Vec<WorkerNodeView>>().await
            && let Some(found) = nodes.into_iter().find(|n| {
                n.node.node_id == node_id
                    && n.node.admin_status == NodeAdminStatus::Online
                    && n.node.health_status == NodeHealthStatus::Healthy
                    && n.connection_mode == expected_mode
                    && n.tunnel_connected == expected_tunnel_connected
            })
        {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    panic!(
        "node {node_id} did not reach expected state mode={expected_mode:?} tunnel_connected={expected_tunnel_connected} in time"
    );
}

async fn create_process_workspace(
    client: &reqwest::Client,
    control_url: &str,
    name: &str,
    exec_command: &str,
) -> (Workspace, WorkTask, TaskItem) {
    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: name.to_string(),
            owner_group: "qa".to_string(),
            common_goal: "Verify reverse tunnel execution".to_string(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["deliverables/**".to_string()],
                deny_globs: vec![],
                max_file_size_bytes: Some(2 * 1024 * 1024),
                total_max_bytes: Some(16 * 1024 * 1024),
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
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let task: WorkTask = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Main Phase".to_string(),
            goal_description: "Execute task over transport".to_string(),
            priority: TaskPriority::P1,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let item: TaskItem = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Run process".to_string(),
            exec_type: "PROCESS".to_string(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: exec_command.to_string(),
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

    (ws, task, item)
}

async fn dispatch_to_node_and_wait(
    client: &reqwest::Client,
    control_url: &str,
    workspace_id: &str,
    node_id: &str,
) {
    let resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{workspace_id}/migrate"
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some(node_id.to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "v28-e2e".to_string(),
            reason: "reverse tunnel dispatch".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "migrate dispatch failed: {}",
        resp.status()
    );
    let order: MigrationOrder = resp.json().await.unwrap();

    for _ in 0..400 {
        let ord_resp = client
            .get(format!(
                "{control_url}/api/v1/migrations/{}",
                order.order_id
            ))
            .send()
            .await
            .unwrap();
        if ord_resp.status().is_success() {
            let cur: MigrationOrder = ord_resp.json().await.unwrap();
            match cur.phase {
                MigrationPhase::Succeeded => return,
                MigrationPhase::Failed | MigrationPhase::RolledBack => {
                    panic!(
                        "migration {} failed: {:?}",
                        order.order_id, cur.error_detail
                    );
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    panic!("migration {} timed out", order.order_id);
}

async fn wait_runtime_marker(
    client: &reqwest::Client,
    control_url: &str,
    workspace_id: &str,
    marker: &str,
) {
    for _ in 0..80 {
        let resp = client
            .get(format!(
                "{control_url}/api/v1/workspaces/{workspace_id}/runtime?tail_lines=50"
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
            if combined.contains(marker) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    panic!("runtime snapshot did not emit marker '{marker}'");
}

fn build_multipart_single_file(
    boundary: &str,
    filename: &str,
    content_type: &str,
    bytes: &[u8],
) -> Vec<u8> {
    let mut body = Vec::with_capacity(bytes.len() + 256);
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"{filename}\"\r\nContent-Type: {content_type}\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    body
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v28_tunnel_ws_rejects_missing_or_wrong_cluster_token() {
    let tmp = TempDir::new().unwrap();
    let (ctrl_handle, ctrl_url, _hub_slot) =
        start_v28_control(tmp.path(), Some("secret-v28-token")).await;
    let client = no_proxy_client();

    let missing_resp = client
        .get(format!("{ctrl_url}/internal/v1/nodes/n1/tunnel"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    let wrong_resp = client
        .get(format!("{ctrl_url}/internal/v1/nodes/n1/tunnel"))
        .header("X-TaskFlow-Cluster-Token", "wrong-token")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Raw WS request without valid token or with wrong token must be rejected with HTTP 401 before WebSocket upgrade.
    let ws_url = format!(
        "{}/internal/v1/nodes/n1/tunnel",
        ctrl_url.replacen("http://", "ws://", 1)
    );
    let err = connect_async(&ws_url).await.unwrap_err();
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
        }
        other => panic!("expected HTTP 401 rejection on tunnel upgrade, got: {other:?}"),
    }

    let mut wrong_ws_req =
        tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
            ws_url.as_str(),
        )
        .unwrap();
    wrong_ws_req.headers_mut().insert(
        "X-TaskFlow-Cluster-Token",
        axum::http::HeaderValue::from_static("wrong-token"),
    );
    let wrong_err = connect_async(wrong_ws_req).await.unwrap_err();
    match wrong_err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
        }
        other => panic!(
            "expected HTTP 401 rejection for wrong cluster token on WS upgrade, got: {other:?}"
        ),
    }

    ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v28_tunnel_only_full_lifecycle_sse_reset_and_large_payload() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let ws_dir = tmp.path().join("ws-tun");
    let scratch_dir = tmp.path().join("scratch-tun");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&ws_dir).unwrap();
    std::fs::create_dir_all(&scratch_dir).unwrap();

    let (ctrl_handle, ctrl_url, hub_slot) = start_v28_control(&ctrl_dir, Some("tok-v28")).await;
    let (agent_handle, local_agent_url) = start_tunnel_agent(
        "node-tun",
        &ws_dir,
        &scratch_dir,
        &ctrl_url,
        Some("tok-v28"),
    )
    .await;
    // Ephemeral loopback-only listener must bind 127.0.0.1:<port>.
    assert!(local_agent_url.starts_with("http://127.0.0.1:"));

    let client = no_proxy_client();
    let node_view = wait_node_state(
        &client,
        &ctrl_url,
        "node-tun",
        NodeConnectionMode::Tunnel,
        true,
    )
    .await;
    assert_eq!(node_view.node.endpoint, "tunnel://node-tun");
    assert!(node_view.tunnel_connected);
    assert!(node_view.tunnel_connected_at.is_some());

    // Exercise BuiltinGit + workspace dispatch + execution over reverse tunnel with no control_advertise_url.
    let (ws, _task, _item) = create_process_workspace(
        &client,
        &ctrl_url,
        "Tunnel Only Full Lifecycle",
        "printf 'TUNNEL_READY\\n' && sleep 30",
    )
    .await;
    dispatch_to_node_and_wait(&client, &ctrl_url, &ws.workspace_id, "node-tun").await;
    wait_runtime_marker(&client, &ctrl_url, &ws.workspace_id, "TUNNEL_READY").await;

    // Scenario 3: SSE /stream over reverse tunnel + consumer drop triggers ResetStream cleanly.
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
    let mut sse_stream = sse_resp.bytes_stream();
    let mut sse_buf = String::new();
    let sse_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < sse_deadline {
        if let Some(Ok(chunk)) = sse_stream.next().await {
            sse_buf.push_str(&String::from_utf8_lossy(&chunk));
            if sse_buf.contains("TUNNEL_READY") {
                break;
            }
        }
    }
    assert!(
        sse_buf.contains("TUNNEL_READY"),
        "expected SSE event containing TUNNEL_READY, got: {sse_buf}"
    );
    drop(sse_stream);
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Follow-up RPC must not hang after SSE stream ResetStream.
    let follow_rt = tokio::time::timeout(
        Duration::from_secs(5),
        client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime?tail_lines=10",
                ws.workspace_id
            ))
            .send(),
    )
    .await
    .expect("runtime follow-up timed out after SSE drop")
    .unwrap();
    assert_eq!(follow_rt.status(), reqwest::StatusCode::OK);

    // Scenario 4: >1 MiB upload + download over tunnel + header preservation (Content-Type & X-TaskFlow-Tail-Truncated).
    let payload_len = 1_310_720usize; // 1.25 MiB (> 512 KiB tunnel window x2)
    let large_payload: Vec<u8> = (0..payload_len)
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let boundary = "----taskflow-v28-large-boundary";
    let up_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/chat-attachments",
            ws.workspace_id
        ))
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(build_multipart_single_file(
            boundary,
            "large-payload.bin",
            "application/octet-stream",
            &large_payload,
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(up_resp.status(), reqwest::StatusCode::CREATED);
    let up: UploadChatAttachmentsResponse = up_resp.json().await.unwrap();
    assert_eq!(up.attachments.len(), 1);
    let rel_path = up.attachments[0].rel_path.clone();

    let dl_resp = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/download?scope=tmp&path={rel_path}&source=live",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(dl_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        dl_resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/octet-stream")
    );
    let dl_bytes = dl_resp.bytes().await.unwrap();
    assert_eq!(dl_bytes.len(), large_payload.len());
    assert_eq!(&dl_bytes[..], &large_payload[..]);

    // Also verify X-TaskFlow-Tail-Truncated header preservation across real Control <-> Agent tunnel.
    let hub = {
        let lease = hub_slot.get().unwrap().acquire().unwrap();
        (*lease).clone()
    };
    let sess = hub.get_session("node-tun").await.unwrap();
    let tail_resp = sess
        .send_request(
            "GET",
            &format!(
                "/agent/v1/workspaces/{}/files/download?scope=tmp&path={rel_path}&tail_bytes=1024",
                ws.workspace_id
            ),
            vec![(
                "x-taskflow-cluster-token".to_string(),
                "tok-v28".to_string(),
            )],
            Bytes::new(),
            Some(Duration::from_secs(10)),
        )
        .await
        .unwrap();
    assert_eq!(tail_resp.status, axum::http::StatusCode::OK);
    assert_eq!(
        tail_resp
            .headers
            .get("x-taskflow-tail-truncated")
            .and_then(|v| v.to_str().ok()),
        Some("1")
    );
    let mut tail_body = Vec::new();
    let mut tail_stream = tail_resp.body.unwrap();
    while let Some(chunk) = tail_stream.next().await {
        tail_body.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(tail_body.len(), 1024);
    assert_eq!(&tail_body[..], &large_payload[large_payload.len() - 1024..]);

    agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
    ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v28_tunnel_disconnect_fail_fast_upgrade_block_overview_and_reconnect() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let ws_dir = tmp.path().join("ws-drop");
    let scratch_dir = tmp.path().join("scratch-drop");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&ws_dir).unwrap();
    std::fs::create_dir_all(&scratch_dir).unwrap();

    let (ctrl_handle, ctrl_url, hub_slot) = start_v28_control(&ctrl_dir, Some("tok-drop")).await;
    let client = no_proxy_client();

    let (ws, _task, _item) = create_process_workspace(
        &client,
        &ctrl_url,
        "Disconnect & Reconnect",
        "printf 'DROP_READY\\n' && sleep 30",
    )
    .await;
    let (ws_blocked, _task2, _item2) = create_process_workspace(
        &client,
        &ctrl_url,
        "Offline Reject",
        "printf 'BLOCKED_RECOVERED\\n' && sleep 30",
    )
    .await;

    let (agent_1, _) = start_tunnel_agent(
        "node-drop",
        &ws_dir,
        &scratch_dir,
        &ctrl_url,
        Some("tok-drop"),
    )
    .await;
    wait_node_state(
        &client,
        &ctrl_url,
        "node-drop",
        NodeConnectionMode::Tunnel,
        true,
    )
    .await;

    // Bind and run `ws` on `node-drop` BEFORE disconnecting so bound TUNNEL_OFFLINE RPCs are genuinely exercised.
    dispatch_to_node_and_wait(&client, &ctrl_url, &ws.workspace_id, "node-drop").await;
    wait_runtime_marker(&client, &ctrl_url, &ws.workspace_id, "DROP_READY").await;

    let ov_online: OverviewResponse = client
        .get(format!("{ctrl_url}/api/v1/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov_online.schedulable_nodes, 1);

    // Shut down agent cleanly; heartbeat remains recent (HEALTHY) while WebSocket closes immediately.
    agent_1
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();

    let offline_view = wait_node_state(
        &client,
        &ctrl_url,
        "node-drop",
        NodeConnectionMode::TunnelOffline,
        false,
    )
    .await;
    assert!(!offline_view.tunnel_connected);

    let ov_offline: OverviewResponse = client
        .get(format!("{ctrl_url}/api/v1/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov_offline.schedulable_nodes, 0);

    let upd_status: UpdateStatusResponse = client
        .get(format!("{ctrl_url}/api/v1/updates/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let upd_drop = upd_status
        .nodes
        .iter()
        .find(|n| n.node_id == "node-drop")
        .expect("node-drop in updates/status");
    assert!(!upd_drop.can_upgrade);
    assert!(
        upd_drop
            .block_reason
            .as_deref()
            .unwrap_or_default()
            .contains("反向隧道未连接"),
        "expected tunnel-offline block_reason, got: {:?}",
        upd_drop.block_reason
    );

    // Fail-fast checks on BOUND `ws` and offline migration/turn targeting while tunnel is offline (must not hang 60s or return 500).
    let rpc_start = Instant::now();
    let fail_resp = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/download?scope=tmp&path=missing.txt&source=live",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap();
    let fail_status = fail_resp.status();
    let fail_body = fail_resp.text().await.unwrap_or_default();
    assert_eq!(
        fail_status,
        reqwest::StatusCode::CONFLICT,
        "expected 409 conflict while bound tunnel offline, got {fail_status}: {fail_body}"
    );
    assert!(
        rpc_start.elapsed() < Duration::from_secs(3),
        "disconnected tunnel RPC took too long: {:?}",
        rpc_start.elapsed()
    );

    let mig_reject = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_blocked.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-drop".to_string()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "v28-e2e".to_string(),
            reason: "should reject offline tunnel".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(
        mig_reject.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "expected 400 ERR_NODE_NOT_SCHEDULABLE for migration to offline tunnel"
    );
    let mig_body = mig_reject.text().await.unwrap_or_default();
    assert!(
        mig_body.contains("reverse tunnel is offline"),
        "unexpected migration rejection body: {mig_body}"
    );

    let turn_reject = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_blocked.workspace_id
        ))
        .json(&json!({
            "prompt": "should fail preflight",
            "target_node_id": "node-drop"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        turn_reject.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "expected 400 ERR_NODE_NOT_SCHEDULABLE for turn to offline tunnel"
    );
    let turn_body = turn_reject.text().await.unwrap_or_default();
    assert!(
        turn_body.contains("reverse tunnel is offline"),
        "unexpected turn preflight body: {turn_body}"
    );

    let turn_reject_unsupported = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/turns",
            ws_blocked.workspace_id
        ))
        .json(&json!({
            "prompt": "should fail offline before profile validation",
            "target_node_id": "node-drop",
            "agent_profile": "unsupported-profile-offline-check"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        turn_reject_unsupported.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "expected 400 ERR_NODE_NOT_SCHEDULABLE for offline tunnel even with unsupported profile"
    );
    let turn_body_unsupported = turn_reject_unsupported.text().await.unwrap_or_default();
    assert!(
        turn_body_unsupported.contains("reverse tunnel is offline"),
        "offline tunnel must take precedence over ACP profile validation: {turn_body_unsupported}"
    );

    // Reconnect with stale-session guard: open a raw dummy tunnel ws1, then start real agent_2,
    // wait for session_id to advance, then close dummy ws1 and confirm real agent_2 stays live!
    let ws_url = format!(
        "{}/internal/v1/nodes/node-drop/tunnel",
        ctrl_url.replacen("http://", "ws://", 1)
    );
    let mut ws_req =
        tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
            ws_url.as_str(),
        )
        .unwrap();
    ws_req.headers_mut().insert(
        "X-TaskFlow-Cluster-Token",
        axum::http::HeaderValue::from_static("tok-drop"),
    );
    let (mut dummy_ws, _) = connect_async(ws_req).await.unwrap();
    let hello = encode_tunnel_frame(&TunnelFrame::Hello {
        node_id: "node-drop".into(),
        protocol_version: TUNNEL_PROTOCOL_VERSION,
        agent_version: "0.0.1-stale".into(),
        control_base_url: None,
        max_concurrent_streams: 16,
        initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
    })
    .unwrap();
    use futures_util::SinkExt;
    dummy_ws.send(WsMsg::Binary(hello.into())).await.unwrap();
    let _ack = dummy_ws.next().await.unwrap().unwrap();
    let hub = {
        let lease = hub_slot.get().unwrap().acquire().unwrap();
        (*lease).clone()
    };
    let mut sid_stale_opt = None;
    let sid_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < sid_deadline {
        if let Some(info) = hub.tunnel_info("node-drop").await {
            sid_stale_opt = Some(info.session_id);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let sid_stale =
        sid_stale_opt.expect("dummy tunnel session must register in hub after HelloAck");

    let (agent_2, _) = start_tunnel_agent(
        "node-drop",
        &ws_dir,
        &scratch_dir,
        &ctrl_url,
        Some("tok-drop"),
    )
    .await;

    let mut replaced = false;
    for _ in 0..80 {
        if let Some(info) = hub.tunnel_info("node-drop").await
            && info.session_id > sid_stale
        {
            replaced = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(replaced, "real agent_2 did not replace stale session");

    // Closing stale dummy_ws must NOT evict agent_2's newer session!
    let _ = dummy_ws.close(None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    wait_node_state(
        &client,
        &ctrl_url,
        "node-drop",
        NodeConnectionMode::Tunnel,
        true,
    )
    .await;

    let ov_recovered: OverviewResponse = client
        .get(format!("{ctrl_url}/api/v1/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov_recovered.schedulable_nodes, 1);

    dispatch_to_node_and_wait(&client, &ctrl_url, &ws_blocked.workspace_id, "node-drop").await;
    wait_runtime_marker(
        &client,
        &ctrl_url,
        &ws_blocked.workspace_id,
        "BLOCKED_RECOVERED",
    )
    .await;

    // Verify DELETE /api/v1/nodes/{node_id} actively disconnects its live reverse tunnel.
    let del_reg = client
        .post(format!("{ctrl_url}/api/v1/nodes"))
        .json(&json!({
            "node_id": "node-del",
            "name": "Delete Me",
            "endpoint": "tunnel://node-del",
            "zone": "AZ-Test"
        }))
        .send()
        .await
        .unwrap();
    assert!(
        del_reg.status().is_success(),
        "register node-del failed: {}",
        del_reg.status()
    );
    let del_ws_url = format!(
        "{}/internal/v1/nodes/node-del/tunnel",
        ctrl_url.replacen("http://", "ws://", 1)
    );
    let mut del_req =
        tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
            del_ws_url.as_str(),
        )
        .unwrap();
    del_req.headers_mut().insert(
        "X-TaskFlow-Cluster-Token",
        axum::http::HeaderValue::from_static("tok-drop"),
    );
    let (mut del_ws, _) = connect_async(del_req).await.unwrap();
    let del_hello = encode_tunnel_frame(&TunnelFrame::Hello {
        node_id: "node-del".into(),
        protocol_version: TUNNEL_PROTOCOL_VERSION,
        agent_version: "0.2.0-rc.65".into(),
        control_base_url: None,
        max_concurrent_streams: 8,
        initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
    })
    .unwrap();
    del_ws.send(WsMsg::Binary(del_hello.into())).await.unwrap();
    let _del_ack = del_ws.next().await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(hub.is_connected("node-del").await);

    let del_resp = client
        .delete(format!("{ctrl_url}/api/v1/nodes/node-del"))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), reqwest::StatusCode::NO_CONTENT);
    assert!(
        !hub.is_connected("node-del").await,
        "DELETE /api/v1/nodes/node-del must close active tunnel session"
    );
    let _ = del_ws.close(None).await;

    agent_2
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
    ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v28_multi_tunnel_nodes_coexistence_loopback_healthz_only_and_no_direct_fallback() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let ws_a_dir = tmp.path().join("ws-tun-a");
    let scratch_a_dir = tmp.path().join("scratch-tun-a");
    let ws_b_dir = tmp.path().join("ws-tun-b");
    let scratch_b_dir = tmp.path().join("scratch-tun-b");
    for d in [
        &ctrl_dir,
        &ws_a_dir,
        &scratch_a_dir,
        &ws_b_dir,
        &scratch_b_dir,
    ] {
        std::fs::create_dir_all(d).unwrap();
    }

    let (ctrl_handle, ctrl_url, _hub_slot) = start_v28_control(&ctrl_dir, Some("tok-mix")).await;
    let (agent_a, loopback_a) = start_tunnel_agent(
        "node-tun-a",
        &ws_a_dir,
        &scratch_a_dir,
        &ctrl_url,
        Some("tok-mix"),
    )
    .await;
    // Also exercise legacy TOML config keys (connect_mode="direct", non-loopback listen_addr,
    // http:// advertise_endpoint): runtime must warn and coerce to 127.0.0.1:0 + tunnel://node-tun-b.
    let (agent_b, loopback_b) = start_tunnel_agent_with_raw_config(
        "node-tun-b",
        &ws_b_dir,
        &scratch_b_dir,
        &ctrl_url,
        Some("tok-mix"),
        "http://10.0.0.9:18081",
        "0.0.0.0:18081",
        "connect_mode = \"direct\"",
    )
    .await;

    assert!(loopback_a.starts_with("http://127.0.0.1:"));
    assert!(loopback_b.starts_with("http://127.0.0.1:"));
    assert_ne!(
        loopback_b, "http://127.0.0.1:18081",
        "legacy non-loopback listen_addr must be coerced to ephemeral 127.0.0.1:0"
    );

    let client = no_proxy_client();
    // 2A invariant: loopback TCP serves ONLY GET /healthz (200) and rejects registered /agent/v1/* routes (404).
    for local_url in [&loopback_a, &loopback_b] {
        let hz = client
            .get(format!("{local_url}/healthz"))
            .send()
            .await
            .unwrap();
        assert_eq!(hz.status(), reqwest::StatusCode::OK);
        let rt_probe = client
            .get(format!("{local_url}/agent/v1/workspaces/WS-PROBE/runtime"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            rt_probe.status(),
            reqwest::StatusCode::NOT_FOUND,
            "loopback TCP must NOT mount GET /agent/v1/workspaces/{{ws_id}}/runtime (tunnel_router returns 401)"
        );
        let upg_probe = client
            .post(format!("{local_url}/agent/v1/upgrade"))
            .header("X-TaskFlow-Cluster-Token", "tok-mix")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            upg_probe.status(),
            reqwest::StatusCode::NOT_FOUND,
            "loopback TCP must NOT mount POST /agent/v1/upgrade"
        );
    }

    let view_a = wait_node_state(
        &client,
        &ctrl_url,
        "node-tun-a",
        NodeConnectionMode::Tunnel,
        true,
    )
    .await;
    assert_eq!(view_a.node.endpoint, "tunnel://node-tun-a");

    let view_b = wait_node_state(
        &client,
        &ctrl_url,
        "node-tun-b",
        NodeConnectionMode::Tunnel,
        true,
    )
    .await;
    assert_eq!(view_b.node.endpoint, "tunnel://node-tun-b");

    // 1A invariant: legacy http:// node row stays TUNNEL_OFFLINE and Control never dials it over HTTP.
    let dummy_hits = Arc::new(AtomicUsize::new(0));
    let dummy_hits_srv = dummy_hits.clone();
    let dummy_app = axum::Router::new().fallback(move || {
        let hits = dummy_hits_srv.clone();
        async move {
            hits.fetch_add(1, Ordering::SeqCst);
            axum::http::StatusCode::OK
        }
    });
    let dummy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dummy_addr = dummy_listener.local_addr().unwrap();
    let dummy_srv = tokio::spawn(async move {
        let _ = axum::serve(dummy_listener, dummy_app).await;
    });

    client
        .post(format!("{ctrl_url}/internal/v1/nodes"))
        .header("X-TaskFlow-Cluster-Token", "tok-mix")
        .json(&json!({
            "node_id": "node-legacy-http",
            "name": "Legacy HTTP Row",
            "endpoint": format!("http://{dummy_addr}"),
            "zone": "AZ-Test",
            "capability_tags": ["Process"],
            "max_slots": 2,
            "disk_total_mb": 10000,
            "disk_used_mb": 100
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    client
        .post(format!(
            "{ctrl_url}/internal/v1/nodes/node-legacy-http/heartbeat"
        ))
        .header("X-TaskFlow-Cluster-Token", "tok-mix")
        .json(&taskflow_proto::NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 1.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 10000,
            disk_used_mb: 100,
            hosted_workspaces: Vec::new(),
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let legacy_view = wait_node_state(
        &client,
        &ctrl_url,
        "node-legacy-http",
        NodeConnectionMode::TunnelOffline,
        false,
    )
    .await;
    assert_eq!(legacy_view.node.endpoint, format!("http://{dummy_addr}"));
    assert!(!legacy_view.tunnel_connected);

    let ov: OverviewResponse = client
        .get(format!("{ctrl_url}/api/v1/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov.schedulable_nodes, 2);

    // Explicitly try dispatching a workspace to the legacy http:// node -> must be rejected without HTTP dial.
    let (ws_rej, _, _) =
        create_process_workspace(&client, &ctrl_url, "Reject Legacy Http", "echo never").await;
    let rej_mig = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_rej.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-legacy-http".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "v28-e2e".into(),
            reason: "verify no http fallback".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(
        rej_mig.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "legacy http:// node row must fail migration synchronously with 400 ERR_NODE_NOT_SCHEDULABLE"
    );
    let rej_body = rej_mig.text().await.unwrap_or_default();
    assert!(
        rej_body.contains("reverse tunnel is offline"),
        "expected 'reverse tunnel is offline' in rejection body: {rej_body}"
    );
    assert_eq!(
        dummy_hits.load(Ordering::SeqCst),
        0,
        "Control must never fall back to HTTP direct requests on legacy http:// node rows"
    );
    dummy_srv.abort();

    let (ws_a, _, _) = create_process_workspace(
        &client,
        &ctrl_url,
        "Tunnel A",
        "printf 'TUN_A_OK\\n' && sleep 30",
    )
    .await;
    let (ws_b, _, _) = create_process_workspace(
        &client,
        &ctrl_url,
        "Tunnel B",
        "printf 'TUN_B_OK\\n' && sleep 30",
    )
    .await;

    dispatch_to_node_and_wait(&client, &ctrl_url, &ws_a.workspace_id, "node-tun-a").await;
    dispatch_to_node_and_wait(&client, &ctrl_url, &ws_b.workspace_id, "node-tun-b").await;

    wait_runtime_marker(&client, &ctrl_url, &ws_a.workspace_id, "TUN_A_OK").await;
    wait_runtime_marker(&client, &ctrl_url, &ws_b.workspace_id, "TUN_B_OK").await;

    // P0-1 regression check: LiveCheckpoint migration from Healthy source whose tunnel is offline
    // MUST attempt quiesce and roll back cleanly instead of silently skipping QUIESCING_SOURCE.
    agent_a
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
    let _ = wait_node_state(
        &client,
        &ctrl_url,
        "node-tun-a",
        NodeConnectionMode::TunnelOffline,
        false,
    )
    .await;

    let src_off_mig = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws_a.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-tun-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "v28-e2e".into(),
            reason: "verify offline source tunnel rolls back instead of skipping quiesce".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    let src_off_st = src_off_mig.status();
    let src_off_body = src_off_mig.text().await.unwrap();
    assert!(
        src_off_st.is_success(),
        "expected migration order creation against live target node-tun-b: {src_off_st} {src_off_body}"
    );
    let src_off_ord: MigrationOrder = serde_json::from_str(&src_off_body).unwrap();
    let mut rolled_back_phase = None;
    for _ in 0..80 {
        let cur: MigrationOrder = client
            .get(format!(
                "{ctrl_url}/api/v1/migrations/{}",
                src_off_ord.order_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if matches!(
            cur.phase,
            MigrationPhase::Failed | MigrationPhase::RolledBack | MigrationPhase::Succeeded
        ) {
            rolled_back_phase = Some(cur);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let settled_ord = rolled_back_phase.expect("migration order must settle");
    assert_eq!(
        settled_ord.phase,
        MigrationPhase::RolledBack,
        "LiveCheckpoint with offline source tunnel must roll back QUIESCING_SOURCE instead of succeeding: {settled_ord:?}"
    );
    let ws_a_after: taskflow_proto::WorkspaceDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}",
            ws_a.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ws_a_after.workspace.assigned_node_id.as_deref(),
        Some("node-tun-a")
    );
    assert_eq!(
        ws_a_after.workspace.status,
        taskflow_proto::WorkspaceStatus::Active
    );

    agent_b
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
    ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn v28_builtin_git_forces_reverse_tunnel_and_enforces_security_boundaries() {
    use futures_util::SinkExt;

    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("ctrl");
    let a_ws = tmp.path().join("agent-a/ws");
    let a_sc = tmp.path().join("agent-a/sc");
    let b_ws = tmp.path().join("agent-b/ws");
    let b_sc = tmp.path().join("agent-b/sc");
    for d in [&ctrl_dir, &a_ws, &a_sc, &b_ws, &b_sc] {
        std::fs::create_dir_all(d).unwrap();
    }

    let (ctrl_handle, ctrl_url, tunnel_slot) = start_v28_control(&ctrl_dir, None).await;
    let hub = tunnel_slot.get().unwrap().acquire().unwrap().clone();
    let (agent_a, agent_a_health) =
        start_tunnel_agent("node-git-a", &a_ws, &a_sc, &ctrl_url, None).await;
    let (agent_b, _agent_b_health) =
        start_tunnel_agent("node-git-b", &b_ws, &b_sc, &ctrl_url, None).await;

    let client = no_proxy_client();
    wait_node_state(
        &client,
        &ctrl_url,
        "node-git-a",
        NodeConnectionMode::Tunnel,
        true,
    )
    .await;
    wait_node_state(
        &client,
        &ctrl_url,
        "node-git-b",
        NodeConnectionMode::Tunnel,
        true,
    )
    .await;

    // 1. Agent's /healthz loopback port must stay strictly /healthz-only (no /agent/v1/* or /git/*).
    let agent_health_git_resp = client
        .get(format!(
            "{agent_a_health}/git/WS-PROBE.git/info/refs?service=git-upload-pack"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(
        agent_health_git_resp.status(),
        reqwest::StatusCode::NOT_FOUND
    );

    // 2. Create BUILTIN_MANAGED workspace and dispatch to node-git-a; git clone/push MUST cross tunnel.
    let before_streams = hub.inbound_git_streams_total();
    let (ws_git, _, _) = create_process_workspace(
        &client,
        &ctrl_url,
        "BuiltinGit Tunnel WS",
        "printf 'GIT_TUN_OK\\n' && sleep 30",
    )
    .await;
    dispatch_to_node_and_wait(&client, &ctrl_url, &ws_git.workspace_id, "node-git-a").await;
    wait_runtime_marker(&client, &ctrl_url, &ws_git.workspace_id, "GIT_TUN_OK").await;
    let after_dispatch_streams = hub.inbound_git_streams_total();
    assert!(
        after_dispatch_streams > before_streams,
        "expected BuiltinGit clone/push during activate to traverse reverse tunnel: before={before_streams} after={after_dispatch_streams}"
    );

    // 3. Live remote git-status probe traverses reverse tunnel and preserves canonical origin URL.
    let gs_resp: taskflow_proto::WorkspaceGitStatusResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/git-status?refresh_remote=true&force=true",
            ws_git.workspace_id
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
        hub.inbound_git_streams_total() > after_dispatch_streams,
        "expected refresh_remote git-status ls-remote to traverse reverse tunnel"
    );
    assert!(
        gs_resp.workspace_repo.error.is_none(),
        "unexpected git-status error: {:?}",
        gs_resp.workspace_repo.error
    );
    let remote_url = gs_resp.workspace_repo.remote_url.unwrap_or_default();
    assert!(
        remote_url.starts_with(&ctrl_url),
        "canonical origin remote_url must remain Control URL '{ctrl_url}', got '{remote_url}'"
    );

    // 4. Fetch a scoped token bound to node-git-a for cross-node security test.
    let rec_ctx: taskflow_proto::WorkspaceRecoveryContextResponse = client
        .get(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/recovery-context?node_id=node-git-a",
            ws_git.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let tok_a = rec_ctx
        .scoped_git_token
        .expect("expected scoped_git_token for BuiltinManaged workspace");

    // 5. Raw rogue WebSocket connected as node-git-b validates HelloAck cap, allowlist & node token binding.
    let ws_url = format!(
        "{}/internal/v1/nodes/node-git-b/tunnel",
        ctrl_url.replace("http://", "ws://")
    );
    let (mut rogue_ws, _) = connect_async(&ws_url).await.unwrap();
    let hello = encode_tunnel_frame(&TunnelFrame::Hello {
        node_id: "node-git-b".into(),
        protocol_version: TUNNEL_PROTOCOL_VERSION,
        agent_version: "0.2.0-rc.119".into(),
        control_base_url: Some(ctrl_url.clone()),
        max_concurrent_streams: 8,
        initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
    })
    .unwrap();
    rogue_ws.send(WsMsg::Binary(hello.into())).await.unwrap();
    let WsMsg::Binary(ack_bytes) = rogue_ws.next().await.unwrap().unwrap() else {
        panic!("expected HelloAck");
    };
    assert!(matches!(
        taskflow_proto::decode_tunnel_frame(&ack_bytes).unwrap(),
        TunnelFrame::HelloAck {
            accepted: true,
            supports_builtin_git_tunnel: true,
            ..
        }
    ));

    // Non-BuiltinGit route must be reset immediately.
    let bad_open = encode_tunnel_frame(&TunnelFrame::OpenStream {
        stream_id: 2,
        method: "GET".into(),
        path_and_query: "/api/v1/workspaces".into(),
        headers: vec![],
        end_stream: true,
    })
    .unwrap();
    rogue_ws.send(WsMsg::Binary(bad_open.into())).await.unwrap();
    let WsMsg::Binary(reset_bytes) = rogue_ws.next().await.unwrap().unwrap() else {
        panic!("expected ResetStream for forbidden path");
    };
    assert!(matches!(
        taskflow_proto::decode_tunnel_frame(&reset_bytes).unwrap(),
        TunnelFrame::ResetStream { stream_id: 2, .. }
    ));

    // Valid token scoped to node-git-a replayed over node-git-b's tunnel must return 401.
    let cross_open = encode_tunnel_frame(&TunnelFrame::OpenStream {
        stream_id: 4,
        method: "GET".into(),
        path_and_query: format!(
            "/git/{}.git/info/refs?service=git-upload-pack",
            ws_git.workspace_id
        ),
        headers: vec![("authorization".into(), format!("Bearer {tok_a}"))],
        end_stream: true,
    })
    .unwrap();
    rogue_ws
        .send(WsMsg::Binary(cross_open.into()))
        .await
        .unwrap();
    let mut got_status = None;
    for _ in 0..8 {
        let Some(Ok(WsMsg::Binary(b))) = rogue_ws.next().await else {
            break;
        };
        match taskflow_proto::decode_tunnel_frame(&b).unwrap() {
            TunnelFrame::RespHead {
                stream_id: 4,
                status,
                ..
            } => {
                got_status = Some(status);
                break;
            }
            TunnelFrame::Data { stream_id: 4, .. } => {}
            _ => {}
        }
    }
    assert_eq!(
        got_status,
        Some(401),
        "token scoped to node-git-a must be rejected with 401 on node-git-b tunnel"
    );

    // 6. Legacy Control without BuiltinGit tunnel router advertises supports_builtin_git_tunnel=false.
    let legacy_hub = AgentTunnelHub::new();
    let legacy_hub_srv = legacy_hub.clone();
    let legacy_app = axum::Router::new().route(
        "/internal/v1/nodes/{node_id}/tunnel",
        axum::routing::get(
            move |ws: axum::extract::ws::WebSocketUpgrade,
                  axum::extract::Path(node_id): axum::extract::Path<String>| {
                let h = legacy_hub_srv.clone();
                async move { ws.on_upgrade(move |sock| h.accept_websocket(sock, node_id, None)) }
            },
        ),
    );
    let legacy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let legacy_addr = legacy_listener.local_addr().unwrap();
    let legacy_srv = tokio::spawn(async move {
        axum::serve(legacy_listener, legacy_app).await.unwrap();
    });
    let legacy_handle = taskflow_agent_mods::agent_tunnel_client::AgentTunnelClientHandle::new();
    let legacy_cancel = tokio_util::sync::CancellationToken::new();
    let legacy_task = tokio::spawn(
        taskflow_agent_mods::agent_tunnel_client::run_tunnel_client_loop_with_handle(
            taskflow_agent_mods::agent_tunnel_client::AgentTunnelClientConfig {
                control_url: format!("http://{legacy_addr}"),
                node_id: "node-legacy-ctrl".into(),
                cluster_token: String::new(),
                agent_version: "0.2.0-rc.119".into(),
            },
            axum::Router::new(),
            legacy_handle.clone(),
            legacy_cancel.clone(),
        ),
    );
    for _ in 0..40 {
        if legacy_hub.is_connected("node-legacy-ctrl").await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(legacy_hub.is_connected("node-legacy-ctrl").await);
    assert!(
        !legacy_handle.supports_builtin_git_tunnel(),
        "legacy Control HelloAck without cap must leave supports_builtin_git_tunnel() == false"
    );
    legacy_cancel.cancel();
    let _ = legacy_task.await;
    legacy_hub.shutdown_all().await;
    legacy_srv.abort();

    let _ = rogue_ws.close(None).await;
    agent_a
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
    agent_b
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
    ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}
