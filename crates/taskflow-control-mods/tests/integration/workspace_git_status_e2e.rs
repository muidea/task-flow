#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use modorch::{
    ApplicationBuilder, ApplicationHandle, ComponentConfig, ComponentDescriptor, ComponentRef,
    DependencyResolution, ExecutionPolicy, FailurePolicy, FrameworkResult, HandlerRegistration,
    Lifecycle, Module, ModuleFactory, ServiceHandle, SetupContext, ShutdownContext,
    ShutdownOptions, config::CompositionConfig, prelude::async_trait,
};
use serde_json::json;
use std::{
    path::Path,
    process::Command,
    sync::{Arc, OnceLock},
    time::Duration,
};
use taskflow_agent_mods::{
    AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory, SessionSupervisorFactory,
};
use taskflow_control_mods::{
    AgentTransport, AgentTunnelFactory, AgentTunnelHub, AutoSchedulerFactory, BuiltinGitFactory,
    ControlHttpFactory, HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory,
    RuntimeHealthSlot, StateLedgerFactory,
};
use taskflow_proto::{
    CreateWorkspaceRequest, DataRepoSyncPolicy, GitRemoteSyncState, GitRepoSource, GitStatusSource,
    MigrateWorkspaceRequest, MigrationMode, MigrationOrder, MigrationPhase, NodeAdminStatus,
    NodeHealthStatus, ProcessDataStoreConfig, PushDataRepoResponse, PutWorkspaceFileContentRequest,
    TaskPriority, WorkerNodeView, Workspace, WorkspaceFileScope, WorkspaceFileTreeResponse,
    WorkspaceGitStatusResponse, WorkspaceRetentionPolicy,
};
use taskflow_storage::StorageFactory;
use tempfile::TempDir;

fn toml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn no_proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(45))
        .build()
        .unwrap()
}

fn run_git_sync(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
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
    admin_token: Option<&str>,
    cluster_token: Option<&str>,
) -> (ApplicationHandle, String) {
    let (h, url, _slot) = start_control_with_tunnel(root, admin_token, cluster_token).await;
    (h, url)
}

async fn start_control_with_tunnel(
    root: &Path,
    admin_token: Option<&str>,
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

    let adm_line = admin_token
        .map(|t| format!("admin_api_token = \"{t}\"\n"))
        .unwrap_or_default();
    let cls_line = cluster_token
        .map(|t| format!("cluster_token = \"{t}\"\n"))
        .unwrap_or_default();

    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-git-status-e2e"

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
{adm_line}{cls_line}

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 10
"#,
        toml_path(&db_path),
        toml_path(&git_dir),
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-git-status-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();
    let tunnel_slot = Arc::new(OnceLock::new());

    let mut builder = ApplicationBuilder::new("taskflow-control-git-status-e2e");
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
    start_agent_with_profiles(
        node_id,
        workspace_root,
        scratch_root,
        control_url,
        cluster_token,
        "",
    )
    .await
}

async fn start_agent_with_profiles(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    cluster_token: Option<&str>,
    agent_profiles_toml: &str,
) -> (ApplicationHandle, String) {
    let cls_line = cluster_token
        .map(|t| format!("cluster_token = \"{t}\"\n"))
        .unwrap_or_default();

    let update_state_dir = scratch_root.join(format!("update-state-{node_id}"));
    std::fs::create_dir_all(&update_state_dir).unwrap();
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

[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "{node_id}"
control_url = "{control_url}"
safepoint_interval_secs = 2
auto_detect_acp_agents = false
{cls_line}
{agent_profiles_toml}

[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "{node_id}"
node_name = "Worker {node_id}"
advertise_endpoint = "{endpoint}"
zone = "AZ-Test"
max_slots = 4
interval_secs = 1
control_url = "{control_url}"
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
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 10
"#,
        toml_path(workspace_root),
        toml_path(scratch_root),
        toml_path(workspace_root),
        toml_path(&update_state_dir),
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

    let h = builder
        .selection(comp.selection().unwrap())
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(512, 128)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap_or_else(|e| panic!("failed starting agent {node_id}: {e}"));
    (h, endpoint)
}

async fn wait_node_healthy(client: &reqwest::Client, control_url: &str, node_id: &str) {
    for _ in 0..300 {
        if let Ok(resp) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && let Ok(nodes) = resp.json::<Vec<WorkerNodeView>>().await
            && nodes.iter().any(|n| {
                n.node.node_id == node_id
                    && n.node.admin_status == NodeAdminStatus::Online
                    && n.node.health_status == NodeHealthStatus::Healthy
                    && n.tunnel_connected
                    && n.node.last_heartbeat_at.is_some()
            })
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    panic!("node {node_id} did not become healthy with tunnel connected in time");
}

async fn wait_migration_done(
    client: &reqwest::Client,
    control_url: &str,
    order_id: &str,
) -> MigrationOrder {
    let mut last_phase: Option<MigrationPhase> = None;
    let mut last_err: Option<String> = None;
    for _ in 0..400 {
        if let Ok(resp) = client
            .get(format!("{control_url}/api/v1/migrations/{order_id}"))
            .send()
            .await
            && resp.status().is_success()
            && let Ok(order) = resp.json::<MigrationOrder>().await
        {
            last_phase = Some(order.phase);
            last_err = order.error_detail.clone();
            if matches!(
                order.phase,
                MigrationPhase::Succeeded | MigrationPhase::Failed | MigrationPhase::RolledBack
            ) {
                return order;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    panic!("migration {order_id} timed out (last_phase={last_phase:?}, last_error={last_err:?})");
}

async fn wait_workspace_status(
    client: &reqwest::Client,
    control_url: &str,
    workspace_id: &str,
    target: taskflow_proto::WorkspaceStatus,
) {
    let mut last_status = None;
    for _ in 0..300 {
        if let Ok(resp) = client
            .get(format!("{control_url}/api/v1/workspaces/{workspace_id}"))
            .send()
            .await
            && resp.status().is_success()
            && let Ok(det) = resp.json::<taskflow_proto::WorkspaceDetailResponse>().await
        {
            last_status = Some(det.workspace.status);
            if det.workspace.status == target {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "workspace {workspace_id} did not reach {target:?} in time (last_status={last_status:?})"
    );
}

#[tokio::test]
async fn workspace_and_data_dir_git_status_e2e_covers_dirty_ahead_insync_behind_and_offline_cache()
{
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_ws_root = tmp.path().join("agent-a/ws-root");
    let agent_scratch = tmp.path().join("agent-a/scratch");
    let data_remote = tmp.path().join("data-remote.git");
    let data_seed = tmp.path().join("data-seed");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();
    std::fs::create_dir_all(&data_remote).unwrap();
    std::fs::create_dir_all(&data_seed).unwrap();

    // Seed an independent bare Git repository for process_data_store.
    run_git_sync(&data_remote, &["init", "--bare", "-b", "main"]);
    run_git_sync(&data_seed, &["init", "-b", "main"]);
    run_git_sync(&data_seed, &["config", "user.name", "Seed Bot"]);
    run_git_sync(&data_seed, &["config", "user.email", "seed@localhost"]);
    let remote_url = format!("file://{}", data_remote.to_string_lossy());
    run_git_sync(&data_seed, &["remote", "add", "origin", &remote_url]);
    std::fs::write(data_seed.join("README.md"), "# Data Repo\n").unwrap();
    run_git_sync(&data_seed, &["add", "-A"]);
    run_git_sync(&data_seed, &["commit", "-m", "initial data commit"]);
    run_git_sync(&data_seed, &["push", "-u", "origin", "main"]);

    let (ctrl_handle, control_url) = start_control(&ctrl_dir, None, Some("cls-git-e2e")).await;
    let (agent_handle, _agent_ep) = start_agent(
        "node-git-a",
        &agent_ws_root,
        &agent_scratch,
        &control_url,
        Some("cls-git-e2e"),
    )
    .await;

    let client = no_proxy_client();
    wait_node_healthy(&client, &control_url, "node-git-a").await;

    // 1. Create workspace with BuiltinManaged workspace repo + external bare data repo.
    let create_req = CreateWorkspaceRequest {
        workspace_id: None,
        name: "Git Status E2E".to_string(),
        owner_group: "default".to_string(),
        work_dir: Some("git-e2e".to_string()),
        common_goal: "Verify workspace and process data git status".to_string(),
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "main".to_string(),
        },
        retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
            allow_globs: vec!["artifacts/**".to_string()],
            deny_globs: Vec::new(),
            max_file_size_bytes: None,
            total_max_bytes: None,
            max_file_count: None,
        },
        priority: TaskPriority::P1,
        required_slots: 1,
        disk_quota_mb: 512,
        affinity_tags: Vec::new(),
        routing_keywords: Vec::new(),
        assigned_node_id: None,
        default_input_timeout: Default::default(),
        allow_auto_plan_mutation: false,
        seed_files: Vec::new(),
        process_data_store: Some(ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: remote_url.clone(),
            base_ref: "main".to_string(),
            work_branch: Some("main".to_string()),
            sync_policy: DataRepoSyncPolicy::ManualPushOnly,
            required_disk_mb: 0,
            storage_tags: Vec::new(),
            clone_depth: None,
            credential_ref: None,
            ..Default::default()
        }),
        resource_bindings: Vec::new(),
        governance_bindings: Vec::new(),
        default_acp_profile: None,
        acp_llm_endpoint_resource_id: None,
        acp_llm_extra_endpoint_resource_ids: vec![],
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        auto_review_override: None,
    };
    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&create_req)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // 2. While UNBOUND (before dispatch), git-status must gracefully return CONTROL_CACHE.
    let gs_unbound: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        gs_unbound.workspace_repo.source,
        GitStatusSource::ControlCache
    );
    assert_eq!(
        gs_unbound.workspace_repo.sync_state,
        GitRemoteSyncState::Unknown
    );
    assert!(gs_unbound.data_repo.enabled);
    assert_eq!(gs_unbound.data_repo.source, GitStatusSource::ControlCache);
    assert_eq!(gs_unbound.data_repo.sync_state, GitRemoteSyncState::Unknown);

    // 3. Dispatch workspace to node-git-a.
    let mig_order: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-git-a".to_string()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".to_string(),
            reason: "bind for git status e2e".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let done = wait_migration_done(&client, &control_url, &mig_order.order_id).await;
    assert_eq!(
        done.phase,
        MigrationPhase::Succeeded,
        "migration failed: {:?}",
        done.error_detail
    );

    // 4. Immediately after activation, both workspace_repo and data_repo should be clean & IN_SYNC.
    let gs_clean: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status?refresh_remote=true&force=true",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(gs_clean.node_id.as_deref(), Some("node-git-a"));
    assert_eq!(gs_clean.workspace_repo.source, GitStatusSource::AgentLive);
    assert!(gs_clean.workspace_repo.is_git_repo);
    assert!(!gs_clean.workspace_repo.has_uncommitted_changes);
    assert_eq!(gs_clean.workspace_repo.dirty_count, 0);
    assert_eq!(
        gs_clean.workspace_repo.sync_state,
        GitRemoteSyncState::InSync
    );
    assert!(gs_clean.workspace_repo.remote_checked_live);

    assert_eq!(gs_clean.data_repo.source, GitStatusSource::AgentLive);
    assert!(gs_clean.data_repo.is_git_repo);
    assert!(!gs_clean.data_repo.has_uncommitted_changes);
    assert_eq!(gs_clean.data_repo.dirty_count, 0);
    assert_eq!(gs_clean.data_repo.sync_state, GitRemoteSyncState::InSync);
    assert!(gs_clean.data_repo.remote_checked_live);

    // 5. Modify a file in workspace dir AND commit (without push) in data dir ->
    //    workspace shows uncommitted dirty file; data repo shows dirty=0 + AHEAD(1)!
    let ws_local_dir = Path::new(gs_clean.workspace_repo.local_path.as_deref().unwrap());
    let data_local_dir = Path::new(gs_clean.data_repo.local_path.as_deref().unwrap());

    std::fs::create_dir_all(ws_local_dir.join("artifacts")).unwrap();
    std::fs::write(
        ws_local_dir.join("artifacts/draft.md"),
        "uncommitted work\n",
    )
    .unwrap();

    std::fs::write(data_local_dir.join("local_only.txt"), "committed locally\n").unwrap();
    run_git_sync(data_local_dir, &["add", "-A"]);
    run_git_sync(data_local_dir, &["commit", "-m", "local unpushed commit"]);

    let gs_modified: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(gs_modified.workspace_repo.has_uncommitted_changes);
    assert_eq!(gs_modified.workspace_repo.dirty_count, 1);
    assert!(
        gs_modified
            .workspace_repo
            .dirty_sample
            .iter()
            .any(|e| e.path == "artifacts/draft.md")
    );

    assert!(!gs_modified.data_repo.has_uncommitted_changes);
    assert_eq!(gs_modified.data_repo.dirty_count, 0);
    assert_eq!(gs_modified.data_repo.sync_state, GitRemoteSyncState::Ahead);
    assert_eq!(gs_modified.data_repo.ahead_count, Some(1));
    assert_eq!(gs_modified.data_repo.behind_count, Some(0));

    // Also verify files/tree?scope=data carries the enriched sync_state & ahead_count in data_repo_summary!
    let tree_resp: WorkspaceFileTreeResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/tree?scope=data",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tree_resp.scope, WorkspaceFileScope::Data);
    let summary = tree_resp
        .data_repo_summary
        .expect("data_repo_summary present");
    assert_eq!(summary.dirty_count, 0);
    assert_eq!(summary.sync_state, Some(GitRemoteSyncState::Ahead));
    assert_eq!(summary.ahead_count, Some(1));

    // 6. Push data repo via Control API -> returns to IN_SYNC.
    let push_resp: PushDataRepoResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/data-repo/push",
            ws.workspace_id
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(push_resp.pushed_changes);

    let gs_after_push: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status?refresh_remote=true&force=true",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        gs_after_push.data_repo.sync_state,
        GitRemoteSyncState::InSync
    );
    assert_eq!(gs_after_push.data_repo.ahead_count, Some(0));
    assert_eq!(gs_after_push.data_repo.behind_count, Some(0));

    // 7. Peer pushes new commit to data remote -> refresh_remote=true detects BEHIND(1).
    run_git_sync(&data_seed, &["pull", "--ff-only", "origin", "main"]);
    std::fs::write(data_seed.join("peer.txt"), "from peer\n").unwrap();
    run_git_sync(&data_seed, &["add", "-A"]);
    run_git_sync(&data_seed, &["commit", "-m", "peer commit"]);
    run_git_sync(&data_seed, &["push", "origin", "main"]);

    let gs_behind: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status?refresh_remote=true&force=true",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(gs_behind.data_repo.sync_state, GitRemoteSyncState::Behind);
    assert_eq!(gs_behind.data_repo.ahead_count, Some(0));
    assert_eq!(gs_behind.data_repo.behind_count, Some(1));

    // 8. Control-side online file edits (auto_dispatch=false) -> BuiltinManaged cross-check
    //    detects workspace BEHIND with exact behind_count even with refresh_remote=false!
    for (idx, content) in [
        ("edited on control 1\n", "control edit 1"),
        ("edited on control 2\n", "control edit 2"),
    ]
    .into_iter()
    .enumerate()
    {
        let put_res = client
            .put(format!(
                "{control_url}/api/v1/workspaces/{}/files/content",
                ws.workspace_id
            ))
            .json(&PutWorkspaceFileContentRequest {
                path: format!("artifacts/control_edit_{idx}.md"),
                content: content.0.to_string(),
                base_sha256: None,
                base_commit_sha: None,
                message: Some(content.1.to_string()),
                auto_dispatch: false,
            })
            .send()
            .await
            .unwrap();
        assert!(
            put_res.status().is_success(),
            "put file failed: {:?}",
            put_res.text().await
        );
    }

    let gs_ctrl_ahead: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        gs_ctrl_ahead.workspace_repo.sync_state,
        GitRemoteSyncState::Behind,
        "workspace should report BEHIND when Control has newer commit not yet dispatched"
    );
    assert_eq!(
        gs_ctrl_ahead.workspace_repo.behind_count,
        Some(2),
        "builtin_git commit ancestry cross-check should report exact behind_count=2"
    );

    // 9. Shut down agent -> Control gracefully falls back to CONTROL_CACHE without 500!
    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    let gs_offline: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        gs_offline.workspace_repo.source,
        GitStatusSource::ControlCache
    );
    assert_eq!(gs_offline.data_repo.source, GitStatusSource::ControlCache);
    assert_eq!(
        gs_offline.workspace_repo.sync_state,
        GitRemoteSyncState::Unknown
    );
    assert_eq!(gs_offline.data_repo.sync_state, GitRemoteSyncState::Unknown);

    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
async fn e2e_v26_multi_repo_lifecycle_and_guardrails() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_ws_root = tmp.path().join("agent-a/ws-root");
    let agent_scratch = tmp.path().join("agent-a/scratch");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();

    let init_bare = |name: &str,
                     fname: &str,
                     body: &str|
     -> (std::path::PathBuf, std::path::PathBuf, String, String) {
        let bare = tmp.path().join(format!("{name}.git"));
        let seed = tmp.path().join(format!("seed-{name}"));
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&seed).unwrap();
        run_git_sync(&bare, &["init", "--bare", "-b", "main"]);
        run_git_sync(&seed, &["init", "-b", "main"]);
        run_git_sync(&seed, &["config", "user.name", "Seed Bot"]);
        run_git_sync(&seed, &["config", "user.email", "seed@localhost"]);
        let url = format!("file://{}", bare.to_string_lossy());
        run_git_sync(&seed, &["remote", "add", "origin", &url]);
        std::fs::write(seed.join(fname), body).unwrap();
        run_git_sync(&seed, &["add", "-A"]);
        run_git_sync(&seed, &["commit", "-m", &format!("init {name}")]);
        run_git_sync(&seed, &["push", "-u", "origin", "main"]);
        let sha = run_git_sync(&seed, &["rev-parse", "HEAD"]);
        (bare, seed, url, sha)
    };

    let (_bare_api, _seed_api, url_api, _sha_api) = init_bare("api", "api.rs", "pub fn v1() {}\n");
    let (_bare_ext, _seed_ext, url_ext, _sha_ext) = init_bare("extra", "extra.txt", "extra\n");
    let (_bare_lib, seed_lib, url_lib, _sha_lib) =
        init_bare("shared-lib", "lib.rs", "pub const V: u32 = 1;\n");

    let (ctrl_handle, control_url) = start_control(&ctrl_dir, None, Some("cls-v26-e2e")).await;
    let mock_acp_script = tmp.path().join("mock_acp_probe.py");
    std::fs::write(
        &mock_acp_script,
        r#"import sys, json
sid_counter = 0
def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}}})
    elif method == "session/new":
        sid_counter += 1
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": f"mock-sid-{sid_counter}"}})
    elif method == "session/load":
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
    elif method == "session/prompt":
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#,
    )
    .unwrap();
    let profiles_toml = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock ACP"
command = "python3"
args = ["-u", "{}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        toml_path(&mock_acp_script)
    );
    let (agent_handle, _agent_ep) = start_agent_with_profiles(
        "node-v26-a",
        &agent_ws_root,
        &agent_scratch,
        &control_url,
        Some("cls-v26-e2e"),
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();
    wait_node_healthy(&client, &control_url, "node-v26-a").await;

    // 1. Create MULTI_SUBDIR workspace without explicit `role` -> auto-derived (PRIMARY/COMPONENT/DEPENDENCY)
    let ws_resp = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "name": "Multi Repo E2E",
            "owner_group": "default",
            "work_dir": "multi-e2e",
            "common_goal": "Verify v2.6 multi-repo PDS lifecycle and guardrails",
            "git_source": { "source": "BUILTIN_MANAGED", "base_ref": "main" },
            "retention_policy": { "mode": "CONTEXT_ONLY" },
            "process_data_store": {
                "enabled": true,
                "layout_mode": "MULTI_SUBDIR",
                "repos": [
                    {
                        "repo_id": "api",
                        "mount_path": "services/api",
                        "git_repo_url": url_api,
                        "base_ref": "main",
                        "sync_policy": "AUTO_COMMIT_PUSH"
                    },
                    {
                        "repo_id": "extra",
                        "mount_path": "services/extra",
                        "git_repo_url": url_ext,
                        "base_ref": "main",
                        "sync_policy": "MANUAL_PUSH_ONLY"
                    },
                    {
                        "repo_id": "shared-lib",
                        "mount_path": "libs/shared-lib",
                        "git_repo_url": url_lib,
                        "base_ref": "main",
                        "sync_policy": "READ_ONLY_PULL"
                    }
                ]
            }
        }))
        .send()
        .await
        .unwrap();
    assert!(
        ws_resp.status().is_success(),
        "create ws failed: {:?}",
        ws_resp.text().await
    );
    let ws: Workspace = ws_resp.json().await.unwrap();
    let pds_created = ws.process_data_store.as_ref().unwrap();
    assert_eq!(
        pds_created.layout_mode,
        taskflow_proto::DataStoreLayoutMode::MultiSubdir
    );
    assert_eq!(pds_created.repos.len(), 3);
    assert_eq!(
        pds_created.repos[0].role,
        taskflow_proto::DataRepoRole::Primary
    );
    assert_eq!(
        pds_created.repos[1].role,
        taskflow_proto::DataRepoRole::Component
    );
    assert_eq!(
        pds_created.repos[2].role,
        taskflow_proto::DataRepoRole::Dependency
    );

    // 2. C1: Switching layout_mode to SINGLE_ROOT -> 409 LAYOUT_MODE_IMMUTABLE
    let switch_res = client
        .patch(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws.workspace_id
        ))
        .json(&json!({
            "process_data_store": {
                "enabled": true,
                "layout_mode": "SINGLE_ROOT",
                "git_repo_url": url_api,
                "base_ref": "main"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(switch_res.status(), reqwest::StatusCode::CONFLICT);
    assert!(
        switch_res
            .text()
            .await
            .unwrap()
            .contains("LAYOUT_MODE_IMMUTABLE")
    );

    // 3. Migrate to node-v26-a -> Succeeded
    let mig_order: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-v26-a".to_string()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".to_string(),
            reason: "initial deploy".to_string(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let done = wait_migration_done(&client, &control_url, &mig_order.order_id).await;
    assert_eq!(
        done.phase,
        MigrationPhase::Succeeded,
        "mig err: {:?}",
        done.error_detail
    );

    // 4. Verify multi-repo GET /git-status
    let gs: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        gs.layout_mode,
        taskflow_proto::DataStoreLayoutMode::MultiSubdir
    );
    assert_eq!(gs.data_repos.len(), 3);
    let data_root = Path::new(gs.data_repo.local_path.as_deref().unwrap())
        .parent()
        .and_then(|p| p.parent())
        .unwrap()
        .to_path_buf();

    // 5. C3 Dirty removal guard on `extra` while IDLE: without force_remove_dirty -> 409 DIRTY_REPO_REMOVAL_GUARD; with force -> 200 & removes dir
    std::fs::write(data_root.join("services/extra/extra.txt"), "dirty local\n").unwrap();
    let two_repos_patch = json!({
        "enabled": true,
        "layout_mode": "MULTI_SUBDIR",
        "repos": [
            { "repo_id": "api", "mount_path": "services/api", "git_repo_url": url_api, "base_ref": "main", "sync_policy": "AUTO_COMMIT_PUSH" },
            { "repo_id": "shared-lib", "mount_path": "libs/shared-lib", "git_repo_url": url_lib, "base_ref": "main", "sync_policy": "READ_ONLY_PULL" }
        ]
    });
    let guard_res = client
        .patch(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws.workspace_id
        ))
        .json(&json!({ "process_data_store": two_repos_patch }))
        .send()
        .await
        .unwrap();
    assert_eq!(guard_res.status(), reqwest::StatusCode::CONFLICT);
    assert!(
        guard_res
            .text()
            .await
            .unwrap()
            .contains("DIRTY_REPO_REMOVAL_GUARD")
    );

    let force_res = client
        .patch(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws.workspace_id
        ))
        .json(&json!({ "process_data_store": two_repos_patch, "force_remove_dirty": true }))
        .send()
        .await
        .unwrap();
    assert!(
        force_res.status().is_success(),
        "force patch failed: {:?}",
        force_res.text().await
    );
    assert!(
        !data_root.join("services/extra").exists(),
        "removed subrepo mount directory should be cleaned up"
    );

    // 6. C2 ReadOnlyPull push rejected; writable `api` push succeeds; targeted refresh on `shared-lib` fast-forwards
    let push_ro = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/data-repo/push",
            ws.workspace_id
        ))
        .json(&json!({ "repo_id": "shared-lib" }))
        .send()
        .await
        .unwrap();
    assert_eq!(push_ro.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(
        push_ro
            .text()
            .await
            .unwrap()
            .contains("READ_ONLY_REPO_PUSH_FORBIDDEN")
    );

    std::fs::write(data_root.join("services/api/api.rs"), "pub fn v2() {}\n").unwrap();
    let push_api: PushDataRepoResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/data-repo/push",
            ws.workspace_id
        ))
        .json(&json!({ "repo_id": "api", "message": "api v2" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(push_api.pushed_changes);

    std::fs::write(data_root.join("services/api/api.rs"), "pub fn v3() {}\n").unwrap();
    let push_api_commit_msg: PushDataRepoResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/data-repo/push",
            ws.workspace_id
        ))
        .json(&json!({ "repo_id": "api", "commit_message": "api v3 via commit_message" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(push_api_commit_msg.pushed_changes);
    assert_eq!(
        run_git_sync(
            &data_root.join("services/api"),
            &["log", "-1", "--pretty=%s"]
        ),
        "api v3 via commit_message"
    );
    let api_v2_sha = push_api_commit_msg
        .results
        .iter()
        .find(|r| r.repo_id == "api")
        .map(|r| r.head_commit_sha.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or(push_api_commit_msg.head_commit_sha);

    std::fs::write(seed_lib.join("lib.rs"), "pub const V: u32 = 2;\n").unwrap();
    run_git_sync(&seed_lib, &["add", "-A"]);
    run_git_sync(&seed_lib, &["commit", "-m", "lib v2"]);
    run_git_sync(&seed_lib, &["push", "origin", "main"]);
    let lib_v2_sha = run_git_sync(&seed_lib, &["rev-parse", "HEAD"]);

    let ref_lib: taskflow_proto::RefreshDataRepoResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/data-repo/refresh",
            ws.workspace_id
        ))
        .json(&json!({ "repo_id": "shared-lib" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ref_lib.status, "FAST_FORWARDED");
    assert_eq!(ref_lib.head_commit_sha, lib_v2_sha);

    // 7. Harvest audit excludes READ_ONLY_PULL dirty tree -> remains OK when writable `api` is clean
    std::fs::write(data_root.join("libs/shared-lib/lib.rs"), "local ro edit\n").unwrap();
    let audit_val: serde_json::Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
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
    let data_parity_chk = audit_val["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["key"] == "data_repo_anchor_parity")
        .unwrap();
    assert_eq!(
        data_parity_chk["status"], "OK",
        "unexpected parity check: {data_parity_chk}"
    );

    // 7b. When READ_ONLY_PULL is behind remote, harvest-audit reports INFO and keeps overall level HEALTHY.
    std::fs::write(seed_lib.join("lib.rs"), "pub const V: u32 = 3;\n").unwrap();
    run_git_sync(&seed_lib, &["add", "-A"]);
    run_git_sync(&seed_lib, &["commit", "-m", "lib v3"]);
    run_git_sync(&seed_lib, &["push", "origin", "main"]);

    let _: serde_json::Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status?scope=data&refresh_remote=true",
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

    let audit_behind: serde_json::Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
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
    let data_parity_behind = audit_behind["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["key"] == "data_repo_anchor_parity")
        .unwrap();
    assert_eq!(
        data_parity_behind["status"], "INFO",
        "expected READ_ONLY_PULL behind status=INFO, got: {data_parity_behind}"
    );
    assert_eq!(
        audit_behind["level"], "HEALTHY",
        "READ_ONLY_PULL behind must not escalate audit level: {audit_behind}"
    );

    // 8. sync-delivery-state with commit_shas persists delivered_commits & flushes DRAFT.md cleanly
    let drf_created: serde_json::Value = client
        .post(format!("{control_url}/api/v1/drafts"))
        .json(&json!({
            "raw_content": "implement api v2 across multi-repo container",
            "title": "Multi Repo Sync Test"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let draft_id = drf_created["draft_id"].as_str().unwrap().to_string();
    let disp_val: serde_json::Value = client
        .post(format!("{control_url}/api/v1/drafts/{draft_id}/dispatch"))
        .json(&json!({
            "workspace_id": ws.workspace_id,
            "mode": "WORK_TASK",
            "trigger_immediately": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let bad_sync_ro = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/sync-delivery-state",
            ws.workspace_id
        ))
        .json(&json!({
            "draft_ids": [draft_id],
            "commit_shas": { "shared-lib": lib_v2_sha }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_sync_ro.status(), reqwest::StatusCode::BAD_REQUEST);
    let bad_sync_ro_body = bad_sync_ro.text().await.unwrap();
    assert!(
        bad_sync_ro_body.contains("READ_ONLY_PULL"),
        "expected READ_ONLY_PULL error, got: {bad_sync_ro_body}"
    );

    let bad_sync_unknown = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/sync-delivery-state",
            ws.workspace_id
        ))
        .json(&json!({
            "draft_ids": [draft_id],
            "commit_shas": { "no-such-repo": api_v2_sha }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_sync_unknown.status(), reqwest::StatusCode::BAD_REQUEST);

    let sync_deliv: serde_json::Value = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/sync-delivery-state",
            ws.workspace_id
        ))
        .json(&json!({
            "draft_ids": [draft_id],
            "commit_shas": { "API": api_v2_sha }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sync_deliv["updated_draft_ids"], json!([draft_id]));
    assert_eq!(sync_deliv["flushed_draft_md_ids"], json!([draft_id]));
    assert_eq!(sync_deliv["commit_shas"]["api"], json!(api_v2_sha));

    let draft_md: serde_json::Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/content?scope=workspace&path=drafts/{draft_id}/DRAFT.md",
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
    let md_text = draft_md["content"].as_str().unwrap();
    assert!(
        md_text.contains("- 数据仓库分支 / Commit："),
        "missing anchor line in DRAFT.md:\n{md_text}"
    );
    assert!(
        md_text.contains(&format!("api={api_v2_sha}")),
        "missing api sha in DRAFT.md:\n{md_text}"
    );

    // 8b. Verify ?repo_id= scoping (including 404 on unknown repo), subsession focus_repos
    //     validation + BRIEF.md injection, PATCH enabled:true->false dirty guard, and
    //     recovery-context credential isolation for unassigned nodes.
    let scoped_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/tree",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("repo_id", "api"), ("source", "live")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        scoped_tree.entries.iter().any(|e| e.name == "api.rs"),
        "expected api.rs when repo_id=api, got: {:?}",
        scoped_tree.entries
    );
    assert!(
        !scoped_tree
            .entries
            .iter()
            .any(|e| e.name == "lib.rs" || e.name == "shared-lib" || e.name == "libs"),
        "repo_id=api listing must not include sibling repos: {:?}",
        scoped_tree.entries
    );

    let bogus_tree_res = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/tree",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "nonexistent"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(bogus_tree_res.status(), reqwest::StatusCode::NOT_FOUND);

    // B-P1-1 + B-P2-4: deep subdirs (>4 segments) under ?repo_id=, plus /files/search & /files/content repo_id isolation
    std::fs::create_dir_all(data_root.join("services/api/l1/l2/l3/l4/l5")).unwrap();
    std::fs::write(
        data_root.join("services/api/l1/l2/l3/l4/l5/deep_probe.rs"),
        b"// deep subdir file\n",
    )
    .unwrap();
    let deep_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/tree",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "api"),
            ("dir", "l1/l2/l3/l4/l5"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        deep_tree.entries.iter().any(|e| e.name == "deep_probe.rs"),
        "expected deep_probe.rs at depth > 4, got: {:?}",
        deep_tree.entries
    );
    let scoped_search: taskflow_proto::WorkspaceFileSearchResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/search",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "shared-lib"),
            ("q", "deep_probe"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        scoped_search.entries.is_empty(),
        "repo_id=shared-lib search must exclude services/api files: {:?}",
        scoped_search.entries
    );
    let cross_content = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "shared-lib"),
            ("path", "services/api/api.rs"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(cross_content.status(), reqwest::StatusCode::BAD_REQUEST);
    let same_content: taskflow_proto::WorkspaceFileContentResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "api"),
            ("path", "l1/l2/l3/l4/l5/deep_probe.rs"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        same_content
            .content
            .as_deref()
            .unwrap_or("")
            .contains("deep subdir")
    );
    std::fs::remove_dir_all(data_root.join("services/api/l1")).unwrap();

    // B-P2-6: READ_ONLY_PULL repo in focus_repos must be rejected with 400
    let ro_sub_res = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/subsessions",
            ws.workspace_id
        ))
        .json(&json!({
            "title": "RO Focus Rejected",
            "goal": "Validate READ_ONLY_PULL focus_repos rejection",
            "prompt": "Should fail validation",
            "focus_repos": ["shared-lib"],
            "trigger_immediately": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ro_sub_res.status(), reqwest::StatusCode::BAD_REQUEST);

    let bad_sub_res = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/subsessions",
            ws.workspace_id
        ))
        .json(&json!({
            "title": "Bad Focus Repo",
            "goal": "Validate unknown focus_repos rejection",
            "prompt": "Should fail validation",
            "focus_repos": ["nonexistent-repo"],
            "trigger_immediately": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_sub_res.status(), reqwest::StatusCode::BAD_REQUEST);

    let good_sub: taskflow_proto::CreateManagedSubsessionResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/subsessions",
            ws.workspace_id
        ))
        .json(&json!({
            "title": "API Focus",
            "goal": "Update services/api only",
            "prompt": "Implement endpoint validation in api",
            "focus_repos": ["api"],
            "trigger_immediately": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(good_sub.subsession.focus_repos, vec!["api".to_string()]);
    let brief_val: serde_json::Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "workspace"),
            ("path", good_sub.brief_path.as_str()),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let brief_text = brief_val["content"].as_str().unwrap_or("");
    assert!(
        brief_text.contains("- 聚焦子仓 (focus_repos)：api"),
        "missing focus_repos line in BRIEF.md:\n{brief_text}"
    );
    assert!(
        brief_text.contains("READ_ONLY_PULL") && brief_text.contains("shared-lib"),
        "missing read-only boundary line in BRIEF.md:\n{brief_text}"
    );
    let _ = client
        .post(format!(
            "{control_url}/api/v1/items/{}/actions",
            good_sub.subsession.item_id
        ))
        .json(&json!({ "action": "SKIP" }))
        .send()
        .await;

    std::fs::write(
        data_root.join("services/api/dirty_disable.txt"),
        "unsaved\n",
    )
    .unwrap();
    let det_dirty_guard: taskflow_proto::WorkspaceDetailResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}",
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
    let mut pds_disable_api = det_dirty_guard.workspace.process_data_store.unwrap();
    for r in &mut pds_disable_api.repos {
        if r.repo_id == "api" {
            r.enabled = false;
        }
    }
    let disable_dirty_res = client
        .patch(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws.workspace_id
        ))
        .json(&json!({ "process_data_store": pds_disable_api }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        disable_dirty_res.status(),
        reqwest::StatusCode::CONFLICT,
        "disabling dirty sub-repo must fail with 409"
    );
    let disable_dirty_body = disable_dirty_res.text().await.unwrap();
    assert!(
        disable_dirty_body.contains("DIRTY_REPO_REMOVAL_GUARD"),
        "expected DIRTY_REPO_REMOVAL_GUARD, got: {disable_dirty_body}"
    );
    std::fs::remove_file(data_root.join("services/api/dirty_disable.txt")).unwrap();

    client
        .post(format!("{control_url}/api/v1/credentials"))
        .json(&taskflow_proto::CreateCredentialRequest {
            credential_id: Some("CRED-V26-PDS".into()),
            name: "V26 PDS Secret".into(),
            owner_group: "default".into(),
            tags: vec![],
            description: "".into(),
            payload: taskflow_proto::CredentialSecretPayload::ApiToken {
                token: "secret-v26-pds-tok-9999".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let det_before_cred: taskflow_proto::WorkspaceDetailResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}",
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
    let mut pds_with_cred = det_before_cred.workspace.process_data_store.unwrap();
    pds_with_cred.credential_ref = Some("cred:CRED-V26-PDS".into());
    client
        .patch(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws.workspace_id
        ))
        .json(&json!({ "process_data_store": pds_with_cred }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let rc_unassigned: taskflow_proto::WorkspaceRecoveryContextResponse = client
        .get(format!(
            "{control_url}/internal/v1/workspaces/{}/recovery-context",
            ws.workspace_id
        ))
        .query(&[("node_id", "unassigned-node")])
        .header("X-TaskFlow-Cluster-Token", "cls-v26-e2e")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(rc_unassigned.scoped_git_token.is_none());
    assert!(rc_unassigned.orchestrator_token.is_none());
    let rc_unassigned_pds = rc_unassigned.process_data_store.unwrap();
    assert!(
        rc_unassigned_pds.credential_ref.is_none(),
        "MULTI_SUBDIR normalizes container credential_ref onto each repo"
    );
    assert!(!rc_unassigned_pds.repos.is_empty());
    assert!(
        rc_unassigned_pds
            .repos
            .iter()
            .all(|r| r.credential_ref.as_deref() == Some("cred:CRED-V26-PDS")),
        "unassigned node must NOT receive decrypted secrets: {:?}",
        rc_unassigned_pds.repos
    );
    // B-P1-3: omitted ?node_id= must treat caller as unassigned (no scoped_git_token or orchestrator_token)
    let rc_omitted: taskflow_proto::WorkspaceRecoveryContextResponse = client
        .get(format!(
            "{control_url}/internal/v1/workspaces/{}/recovery-context",
            ws.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", "cls-v26-e2e")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(rc_omitted.scoped_git_token.is_none());
    assert!(rc_omitted.orchestrator_token.is_none());

    let rc_assigned: taskflow_proto::WorkspaceRecoveryContextResponse = client
        .get(format!(
            "{control_url}/internal/v1/workspaces/{}/recovery-context",
            ws.workspace_id
        ))
        .query(&[("node_id", "node-v26-a")])
        .header("X-TaskFlow-Cluster-Token", "cls-v26-e2e")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(rc_assigned.scoped_git_token.is_some());
    assert!(rc_assigned.orchestrator_token.is_some());
    let rc_assigned_pds = rc_assigned.process_data_store.unwrap();
    assert!(rc_assigned_pds.credential_ref.is_none());
    assert!(
        rc_assigned_pds
            .repos
            .iter()
            .all(|r| r.credential_ref.as_deref()
                == Some("__HDR__:Authorization: Bearer secret-v26-pds-tok-9999"))
    );

    // 9. Skip the dispatched draft item, create PTY_CONSOLE `sleep 25` item & start -> verify ACTIVE blocks topology edit (409 TOPOLOGY_LOCKED_WHILE_ACTIVE), then pause
    if let Some(dispatched_iid) = disp_val
        .pointer("/draft/dispatched_item_id")
        .and_then(|v| v.as_str())
        .or_else(|| disp_val["dispatched_item_id"].as_str())
    {
        let _ = client
            .post(format!(
                "{control_url}/api/v1/items/{dispatched_iid}/actions"
            ))
            .json(&json!({ "action": "SKIP" }))
            .send()
            .await;
    } else {
        let det: taskflow_proto::WorkspaceDetailResponse = client
            .get(format!(
                "{control_url}/api/v1/workspaces/{}",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        for it in det.items {
            let _ = client
                .post(format!("{control_url}/api/v1/items/{}/actions", it.item_id))
                .json(&json!({ "action": "SKIP" }))
                .send()
                .await;
        }
    }
    let task_val: serde_json::Value = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .json(&json!({ "name": "hold active" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let task_id = task_val["task_id"].as_str().unwrap().to_string();
    let sleep_item_val: serde_json::Value = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/tasks/{task_id}/items",
            ws.workspace_id
        ))
        .json(&json!({
            "name": "sleep hold",
            "driver_mode": "PTY_CONSOLE",
            "exec_command": "sleep 25"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let sleep_item_id = sleep_item_val["item_id"].as_str().unwrap().to_string();
    client
        .post(format!(
            "{control_url}/api/v1/items/{sleep_item_id}/actions"
        ))
        .json(&json!({ "action": "START" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    wait_workspace_status(
        &client,
        &control_url,
        &ws.workspace_id,
        taskflow_proto::WorkspaceStatus::Active,
    )
    .await;

    let topo_locked_res = client
        .patch(format!("{control_url}/api/v1/workspaces/{}", ws.workspace_id))
        .json(&json!({
            "process_data_store": {
                "enabled": true,
                "layout_mode": "MULTI_SUBDIR",
                "repos": [
                    { "repo_id": "api", "mount_path": "services/api", "git_repo_url": url_api, "base_ref": "main", "sync_policy": "AUTO_COMMIT_PUSH" }
                ]
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(topo_locked_res.status(), reqwest::StatusCode::CONFLICT);
    assert!(
        topo_locked_res
            .text()
            .await
            .unwrap()
            .contains("TOPOLOGY_LOCKED_WHILE_ACTIVE")
    );

    client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&json!({ "action": "PAUSE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_workspace_status(
        &client,
        &control_url,
        &ws.workspace_id,
        taskflow_proto::WorkspaceStatus::Paused,
    )
    .await;

    // B-P2-8b: offline/cached /git-status?repo_id=api must return only the filtered repo
    let cached_filtered: taskflow_proto::WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("repo_id", "api")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cached_filtered.data_repos.len(), 1);
    assert_eq!(cached_filtered.data_repos[0].repo_id, "api");

    // B-P1-5: PATCH flipping former PRIMARY (`api`) to READ_ONLY_PULL while another writable repo (`extra`) exists
    // must normalize & auto-promote `extra` to PRIMARY instead of failing raw 400.
    let flip_primary_res = client
        .patch(format!("{control_url}/api/v1/workspaces/{}", ws.workspace_id))
        .json(&json!({
            "force_remove_dirty": true,
            "process_data_store": {
                "enabled": true,
                "layout_mode": "MULTI_SUBDIR",
                "repos": [
                    { "repo_id": "api", "mount_path": "services/api", "git_repo_url": url_api, "base_ref": "main", "sync_policy": "READ_ONLY_PULL", "role": "PRIMARY" },
                    { "repo_id": "extra", "mount_path": "services/extra", "git_repo_url": url_ext, "base_ref": "", "sync_policy": "AUTO_COMMIT_PUSH" }
                ]
            }
        }))
        .send()
        .await
        .unwrap();
    assert!(
        flip_primary_res.status().is_success(),
        "flip PRIMARY->READ_ONLY_PULL with remaining writable repo should normalize & succeed: {:?}",
        flip_primary_res.text().await
    );
    let ws_flipped: taskflow_proto::WorkspaceDetailResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pds_flipped = ws_flipped.workspace.process_data_store.unwrap();
    let api_flipped = pds_flipped
        .repos
        .iter()
        .find(|r| r.repo_id == "api")
        .unwrap();
    let extra_flipped = pds_flipped
        .repos
        .iter()
        .find(|r| r.repo_id == "extra")
        .unwrap();
    assert_eq!(api_flipped.role, taskflow_proto::DataRepoRole::Dependency);
    assert_eq!(extra_flipped.role, taskflow_proto::DataRepoRole::Primary);
    assert_eq!(extra_flipped.base_ref, "master");

    // 11. Remove `.taskflow/data_repos.json` manifest on disk and verify:
    //     a) Control's authoritative `mount_path` fallback succeeds across /files/{tree,search,content}
    //     b) Client-supplied forged `mount_path` is ignored in favor of DB config
    //     c) Missing subrepo directory on empty dir returns 200 Unavailable with init notice
    //     d) Control-originated and Agent->Control 404 responses preserve a single "resource not found:" prefix
    let ws_manifest_path = agent_ws_root.join("workspaces/multi-e2e/.taskflow/data_repos.json");
    assert!(
        ws_manifest_path.is_file(),
        "expected manifest at {ws_manifest_path:?}"
    );
    std::fs::remove_file(&ws_manifest_path).unwrap();

    let fallback_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/tree",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("repo_id", "api"), ("source", "live")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        fallback_tree.source,
        taskflow_proto::WorkspaceFileSource::AgentLive
    );
    assert!(
        fallback_tree.entries.iter().any(|e| e.name == "api.rs"),
        "expected api.rs from mount_path fallback tree: {:?}",
        fallback_tree.entries
    );

    let fallback_search: taskflow_proto::WorkspaceFileSearchResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/search",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "api"),
            ("q", "api"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        fallback_search
            .entries
            .iter()
            .any(|e| e.path.ends_with("api.rs")),
        "expected api.rs from mount_path fallback search: {:?}",
        fallback_search.entries
    );

    let fallback_content: taskflow_proto::WorkspaceFileContentResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "api"),
            ("path", "api.rs"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        fallback_content
            .content
            .as_deref()
            .unwrap_or("")
            .contains("pub fn"),
        "expected api.rs content via fallback, got: {:?}",
        fallback_content.content
    );

    // Forged client mount_path (both traversal and valid sibling mount) must be ignored by Control across tree/search/content
    for forged_mount in ["../../etc", "services/extra"] {
        let forged_tree: WorkspaceFileTreeResponse = client
            .get(format!(
                "{control_url}/api/v1/workspaces/{}/files/tree",
                ws.workspace_id
            ))
            .query(&[
                ("scope", "data"),
                ("repo_id", "api"),
                ("mount_path", forged_mount),
                ("source", "live"),
            ])
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            forged_tree.entries.iter().any(|e| e.name == "api.rs"),
            "expected authoritative services/api tree despite forged query mount_path={forged_mount}: {:?}",
            forged_tree.entries
        );
    }
    let forged_search: taskflow_proto::WorkspaceFileSearchResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/search",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "api"),
            ("mount_path", "services/extra"),
            ("q", "api"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        forged_search
            .entries
            .iter()
            .any(|e| e.path.ends_with("api.rs")),
        "search must ignore forged sibling mount_path: {:?}",
        forged_search.entries
    );
    let forged_content: taskflow_proto::WorkspaceFileContentResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "api"),
            ("mount_path", "services/extra"),
            ("path", "api.rs"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        forged_content
            .content
            .as_deref()
            .unwrap_or("")
            .contains("pub fn")
    );

    // /files/download multi-repo scoping (with missing manifest fallback, unknown repo 404, and cross-repo 400)
    let dl_ok = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/download",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "api"),
            ("path", "api.rs"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        dl_ok.contains("pub fn"),
        "download api.rs via fallback: {dl_ok:?}"
    );

    let dl_unknown = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/download",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "nonexistent"),
            ("path", "services/api/api.rs"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(dl_unknown.status(), reqwest::StatusCode::NOT_FOUND);
    let dl_unknown_json: serde_json::Value = dl_unknown.json().await.unwrap();
    assert_eq!(
        dl_unknown_json["message"]
            .as_str()
            .unwrap_or("")
            .matches("resource not found:")
            .count(),
        1
    );

    let dl_cross = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/download",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "api"),
            ("path", "services/extra/extra.txt"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(
        dl_cross.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "download across subrepo boundary must fail with 400"
    );

    // Missing subrepo dir on disk (and empty non-git dir on disk) with empty dir -> 200 Unavailable with init notice & metadata
    let extra_dir = data_root.join("services/extra");
    let extra_bak = data_root.join("services/extra.bak");
    std::fs::rename(&extra_dir, &extra_bak).unwrap();
    let missing_dir_tree_res = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/tree",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("repo_id", "extra"), ("source", "live")])
        .send()
        .await
        .unwrap();
    assert_eq!(missing_dir_tree_res.status(), reqwest::StatusCode::OK);
    let missing_dir_tree: WorkspaceFileTreeResponse = missing_dir_tree_res.json().await.unwrap();
    assert_eq!(
        missing_dir_tree.source,
        taskflow_proto::WorkspaceFileSource::Unavailable
    );
    assert_eq!(
        missing_dir_tree.data_layout_mode,
        taskflow_proto::DataStoreLayoutMode::MultiSubdir
    );
    assert!(!missing_dir_tree.data_repo_summaries.is_empty());
    assert!(
        missing_dir_tree
            .notice
            .as_deref()
            .unwrap_or("")
            .contains("正在节点初始化克隆或尚未就绪"),
        "unexpected Unavailable notice: {:?}",
        missing_dir_tree.notice
    );

    // Also create empty non-.git services/extra -> must still trigger 200 Unavailable (not empty live repo)
    std::fs::create_dir_all(&extra_dir).unwrap();
    let uncloned_empty_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/tree",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("repo_id", "extra"), ("source", "live")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        uncloned_empty_tree.source,
        taskflow_proto::WorkspaceFileSource::Unavailable
    );
    assert!(
        uncloned_empty_tree
            .notice
            .as_deref()
            .unwrap_or("")
            .contains("正在节点初始化克隆或尚未就绪"),
        "empty non-git dir must produce Unavailable init notice, got: {:?}",
        uncloned_empty_tree.notice
    );
    std::fs::remove_dir_all(&extra_dir).unwrap();
    std::fs::rename(&extra_bak, &extra_dir).unwrap();

    // Manifest present MUST NOT bypass via mount_path even when directory exists on disk
    std::fs::create_dir_all(ws_manifest_path.parent().unwrap()).unwrap();
    std::fs::write(
        &ws_manifest_path,
        serde_json::to_vec(&json!({
            "schema_version": "2.6",
            "layout_mode": "MULTI_SUBDIR",
            "repos": [{ "repo_id": "api", "mount_path": "services/api" }]
        }))
        .unwrap(),
    )
    .unwrap();
    let stale_manifest_content = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("repo_id", "extra"),
            ("path", "extra.txt"),
            ("source", "live"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(
        stale_manifest_content.status(),
        reqwest::StatusCode::NOT_FOUND,
        "manifest present without repo_id=extra must return 404 without falling back to mount_path"
    );
    let stale_body: serde_json::Value = stale_manifest_content.json().await.unwrap();
    let stale_msg = stale_body["message"].as_str().unwrap_or("");
    assert_eq!(stale_msg.matches("resource not found:").count(), 1);
    assert!(
        stale_msg.contains("repo_id 'extra' not found"),
        "expected manifest missing repo_id error, got: {stale_msg}"
    );
    let stale_manifest_tree: WorkspaceFileTreeResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/files/tree",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("repo_id", "extra"), ("source", "live")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        stale_manifest_tree
            .notice
            .as_deref()
            .unwrap_or("")
            .contains("agent HTTP 404")
            && stale_manifest_tree
                .notice
                .as_deref()
                .unwrap_or("")
                .contains("repo_id 'extra' not found"),
        "Unavailable fallback must preserve underlying Agent error detail: {:?}",
        stale_manifest_tree.notice
    );

    // 409 Conflict single prefix check on /resources/sync while PAUSED
    let conflict_sync = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/resources/sync",
            ws.workspace_id
        ))
        .json(&json!({ "force": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(conflict_sync.status(), reqwest::StatusCode::CONFLICT);
    let conflict_json: serde_json::Value = conflict_sync.json().await.unwrap();
    let conflict_msg = conflict_json["message"].as_str().unwrap_or("");
    assert_eq!(
        conflict_msg.matches("conflict:").count(),
        1,
        "expected single 'conflict:' prefix, got: {conflict_msg:?}"
    );

    // Single "resource not found:" prefix check on both Control and Agent->Control 404 errors
    for (label, url, query) in [
        (
            "unknown repo_id",
            format!(
                "{control_url}/api/v1/workspaces/{}/files/tree",
                ws.workspace_id
            ),
            vec![
                ("scope", "data"),
                ("repo_id", "nonexistent"),
                ("source", "live"),
            ],
        ),
        (
            "missing subdir",
            format!(
                "{control_url}/api/v1/workspaces/{}/files/tree",
                ws.workspace_id
            ),
            vec![
                ("scope", "data"),
                ("repo_id", "api"),
                ("dir", "no-such-subdir"),
                ("source", "live"),
            ],
        ),
        (
            "missing file content",
            format!(
                "{control_url}/api/v1/workspaces/{}/files/content",
                ws.workspace_id
            ),
            vec![
                ("scope", "data"),
                ("repo_id", "api"),
                ("path", "no-such-file.rs"),
                ("source", "live"),
            ],
        ),
    ] {
        let resp = client.get(&url).query(&query).send().await.unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::NOT_FOUND,
            "{label}: expected 404"
        );
        let body: serde_json::Value = resp.json().await.unwrap();
        let msg = body["message"].as_str().unwrap_or("");
        assert_eq!(
            msg.matches("resource not found:").count(),
            1,
            "{label}: expected single 'resource not found:' prefix, got: {msg:?}"
        );
    }

    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
async fn e2e_workspace_and_data_git_diff_files_and_patch_with_security_guards() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_ws_root = tmp.path().join("agent-diff/ws-root");
    let agent_scratch = tmp.path().join("agent-diff/scratch");
    let bare_data = tmp.path().join("data-diff.git");
    let seed_data = tmp.path().join("seed-data-diff");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();
    std::fs::create_dir_all(&bare_data).unwrap();
    std::fs::create_dir_all(&seed_data).unwrap();

    run_git_sync(&bare_data, &["init", "--bare", "-b", "master"]);
    run_git_sync(&seed_data, &["init", "-b", "master"]);
    run_git_sync(&seed_data, &["config", "user.name", "Seed Bot"]);
    run_git_sync(&seed_data, &["config", "user.email", "seed@localhost"]);
    let data_url = format!("file://{}", bare_data.to_string_lossy());
    run_git_sync(&seed_data, &["remote", "add", "origin", &data_url]);
    std::fs::write(
        seed_data.join("main.rs"),
        "fn main() { println!(\"v1\"); }\n",
    )
    .unwrap();
    std::fs::write(seed_data.join("remove.txt"), "remove me\n").unwrap();
    run_git_sync(&seed_data, &["add", "-A"]);
    run_git_sync(&seed_data, &["commit", "-m", "init data repo"]);
    run_git_sync(&seed_data, &["push", "-u", "origin", "master"]);

    let (ctrl_handle, control_url) = start_control(&ctrl_dir, None, Some("cls-diff-e2e")).await;
    let (agent_handle, _agent_ep) = start_agent(
        "node-diff-a",
        &agent_ws_root,
        &agent_scratch,
        &control_url,
        Some("cls-diff-e2e"),
    )
    .await;
    let client = no_proxy_client();
    wait_node_healthy(&client, &control_url, "node-diff-a").await;

    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: None,
            name: "Git Diff E2E".into(),
            owner_group: "default".into(),
            common_goal: "Verify modified file diff API".into(),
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
            work_dir: Some("diff-e2e".into()),
            seed_files: vec![],
            process_data_store: Some(ProcessDataStoreConfig {
                enabled: true,
                git_repo_url: data_url,
                base_ref: "master".into(),
                ..Default::default()
            }),
            resource_bindings: vec![],
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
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

    // Seed workspace file & bind workspace on node-diff-a
    client
        .put(format!(
            "{control_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .json(&PutWorkspaceFileContentRequest {
            path: "artifacts/spec.md".into(),
            content: "alpha\nbeta\n".into(),
            base_sha256: None,
            base_commit_sha: ws.head_commit_sha.clone(),
            message: Some("seed spec".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let mig_order: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-diff-a".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "bind for diff e2e".into(),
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
    let done = wait_migration_done(&client, &control_url, &mig_order.order_id).await;
    assert_eq!(
        done.phase,
        MigrationPhase::Succeeded,
        "workspace bind migration failed: {:?}",
        done.error_detail
    );

    let gs: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status",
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
    let ws_local = Path::new(gs.workspace_repo.local_path.as_deref().unwrap());
    let data_local = Path::new(gs.data_repo.local_path.as_deref().unwrap());

    // Mutate workspace (modify + untracked + .taskflow runtime noise)
    std::fs::write(ws_local.join("artifacts/spec.md"), "alpha\nbeta changed\n").unwrap();
    std::fs::write(ws_local.join("artifacts/added.md"), "new file line\n").unwrap();
    std::fs::create_dir_all(ws_local.join(".taskflow/sessions")).unwrap();
    std::fs::write(ws_local.join(".taskflow/sessions/main.jsonl"), "hidden\n").unwrap();

    let ws_files: taskflow_proto::WorkspaceGitDiffFilesResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/files",
            ws.workspace_id
        ))
        .query(&[("scope", "workspace"), ("mode", "working_tree")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ws_files.files.iter().any(|f| f.path == "artifacts/spec.md"));
    assert!(
        ws_files
            .files
            .iter()
            .any(|f| f.path == "artifacts/added.md")
    );
    assert!(!ws_files.files.iter().any(|f| f.path.contains(".taskflow")));

    let ws_patch: taskflow_proto::WorkspaceGitDiffFileResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/file",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "workspace"),
            ("mode", "working_tree"),
            ("path", "artifacts/spec.md"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ws_patch.patch.contains("-beta"));
    assert!(ws_patch.patch.contains("+beta changed"));

    // Mutate data repo (commit local edit for unpushed + last_commit + delete)
    std::fs::write(
        data_local.join("main.rs"),
        "fn main() { println!(\"v2\"); }\n",
    )
    .unwrap();
    std::fs::remove_file(data_local.join("remove.txt")).unwrap();
    run_git_sync(data_local, &["add", "-A"]);
    run_git_sync(data_local, &["commit", "-m", "v2 edit"]);

    let data_unpushed: taskflow_proto::WorkspaceGitDiffFilesResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/files",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("mode", "unpushed")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(data_unpushed.files.len(), 2);
    assert!(data_unpushed.files.iter().any(|f| f.path == "main.rs"));
    assert!(data_unpushed.files.iter().any(|f| f.path == "remove.txt"));

    let data_patch: taskflow_proto::WorkspaceGitDiffFileResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/file",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "data"),
            ("mode", "last_commit"),
            ("path", "main.rs"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        data_patch
            .patch
            .contains("-fn main() { println!(\"v1\"); }")
    );
    assert!(
        data_patch
            .patch
            .contains("+fn main() { println!(\"v2\"); }")
    );

    // Security rejections: scope=tmp, blocked .taskflow/runtime, path traversal
    let bad_tmp = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/files",
            ws.workspace_id
        ))
        .query(&[("scope", "tmp")])
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tmp.status(), reqwest::StatusCode::BAD_REQUEST);

    let bad_runtime = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/file",
            ws.workspace_id
        ))
        .query(&[
            ("scope", "workspace"),
            ("path", ".taskflow/runtime/resources.json"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(bad_runtime.status(), reqwest::StatusCode::BAD_REQUEST);

    let bad_traversal = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/file",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("path", "../../etc/passwd")])
        .send()
        .await
        .unwrap();
    assert_eq!(bad_traversal.status(), reqwest::StatusCode::BAD_REQUEST);

    for blocked_path in [
        ".taskflow",
        ".Taskflow/sessions/main.jsonl",
        "tmp",
        "sub/.git/config",
        "artifacts",
    ] {
        let resp = client
            .get(format!(
                "{control_url}/api/v1/workspaces/{}/git-diff/file",
                ws.workspace_id
            ))
            .query(&[("scope", "workspace"), ("path", blocked_path)])
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "expected 400 for blocked git diff path={blocked_path}"
        );
    }

    for magic_path in ["*", ":(glob).taskflow/**"] {
        let resp = client
            .get(format!(
                "{control_url}/api/v1/workspaces/{}/git-diff/file",
                ws.workspace_id
            ))
            .query(&[("scope", "workspace"), ("path", magic_path)])
            .send()
            .await
            .unwrap();
        if resp.status() == reqwest::StatusCode::OK {
            let body: taskflow_proto::WorkspaceGitDiffFileResponse = resp.json().await.unwrap();
            assert!(
                body.patch.is_empty() && body.additions == 0 && body.deletions == 0,
                "magic pathspec {magic_path} must not leak diff content: {body:?}"
            );
        } else {
            assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
        }
    }

    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
async fn e2e_session_history_backfills_from_immutable_archive_chunks() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_ws_root = tmp.path().join("agent-hist/ws-root");
    let agent_scratch = tmp.path().join("agent-hist/scratch");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();

    let (ctrl_handle, control_url) = start_control(&ctrl_dir, None, Some("cls-hist-e2e")).await;
    let (agent_handle, _agent_ep) = start_agent(
        "node-hist-a",
        &agent_ws_root,
        &agent_scratch,
        &control_url,
        Some("cls-hist-e2e"),
    )
    .await;
    let client = no_proxy_client();
    wait_node_healthy(&client, &control_url, "node-hist-a").await;

    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Session History Archive E2E".into(),
            owner_group: "default".into(),
            common_goal: "Verify archive backfill and boundary dedup".into(),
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

    let mig_order: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-hist-a".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "bind for session history archive e2e".into(),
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
    let done = wait_migration_done(&client, &control_url, &mig_order.order_id).await;
    assert_eq!(done.phase, MigrationPhase::Succeeded);

    let sessions_dir = agent_ws_root
        .join("workspaces")
        .join(&ws.workspace_id)
        .join(".taskflow")
        .join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let mk_rec = |seq: u64, text: &str| {
        serde_json::to_string(&taskflow_proto::SessionUpdateRecord {
            seq,
            workspace_id: ws.workspace_id.clone(),
            task_id: "TSK-HIST".into(),
            item_id: "ITM-HIST".into(),
            session_key: "main".into(),
            turn_index: 1,
            kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
            payload: json!({ "content": { "type": "text", "text": text } }),
            timestamp: "2026-12-22T11:00:00Z".into(),
        })
        .unwrap()
    };
    std::fs::write(
        sessions_dir.join("main.meta.json"),
        json!({
            "session_key": "main",
            "acp_session_id": "sid-hist",
            "agent_profile": "agy",
            "turn_count": 1,
            "updated_at": "2026-12-22T11:00:00Z",
            "closed": false
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        sessions_dir.join("main.archive-0001.jsonl"),
        format!("{}\n{}\n", mk_rec(1, "ev-1"), mk_rec(2, "ev-2")),
    )
    .unwrap();
    // Repeat seq=2 in active jsonl to verify boundary deduplication.
    std::fs::write(
        sessions_dir.join("main.jsonl"),
        format!("{}\n{}\n", mk_rec(2, "ev-2"), mk_rec(3, "ev-3")),
    )
    .unwrap();

    // 1. Live Agent path backfills from main.archive-0001.jsonl and deduplicates seq=2.
    let live_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/main/history",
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
        live_hist.source,
        taskflow_proto::WorkspaceFileSource::AgentLive
    );
    let live_seqs: Vec<u64> = live_hist.events.iter().map(|e| e.seq).collect();
    assert_eq!(
        live_seqs,
        vec![1, 2, 3],
        "unexpected live history seqs: {live_seqs:?}"
    );

    // 2. Pause to checkpoint both files into BuiltinGit, shut down Agent, and verify snapshot fallback.
    client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&json!({ "action": "PAUSE", "reason": "checkpoint archive for snapshot test" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_workspace_status(
        &client,
        &control_url,
        &ws.workspace_id,
        taskflow_proto::WorkspaceStatus::Paused,
    )
    .await;
    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;

    let snap_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/main/history",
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
        snap_hist.source,
        taskflow_proto::WorkspaceFileSource::ControlGitSnapshot
    );
    let snap_seqs: Vec<u64> = snap_hist.events.iter().map(|e| e.seq).collect();
    assert_eq!(
        snap_seqs,
        vec![1, 2, 3],
        "unexpected snapshot history seqs: {snap_seqs:?}"
    );

    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
async fn e2e_session_history_mid_range_8_to_12_mib_active_jsonl_has_no_gap() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_ws_root = tmp.path().join("agent-mid/ws-root");
    let agent_scratch = tmp.path().join("agent-mid/scratch");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();

    let (ctrl_handle, control_url) = start_control(&ctrl_dir, None, Some("cls-mid-e2e")).await;
    let (agent_handle, _agent_ep) = start_agent(
        "node-mid-a",
        &agent_ws_root,
        &agent_scratch,
        &control_url,
        Some("cls-mid-e2e"),
    )
    .await;
    let client = no_proxy_client();
    wait_node_healthy(&client, &control_url, "node-mid-a").await;

    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "Session History 8-12 MiB E2E".into(),
            owner_group: "default".into(),
            common_goal: "Verify no gap between archive and 8-12 MiB active jsonl".into(),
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

    let mig_order: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-mid-a".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "bind for mid-range session history e2e".into(),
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
    let done = wait_migration_done(&client, &control_url, &mig_order.order_id).await;
    assert_eq!(done.phase, MigrationPhase::Succeeded);

    let sessions_dir = agent_ws_root
        .join("workspaces")
        .join(&ws.workspace_id)
        .join(".taskflow")
        .join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let mk_rec = |seq: u64, text: &str| {
        serde_json::to_string(&taskflow_proto::SessionUpdateRecord {
            seq,
            workspace_id: ws.workspace_id.clone(),
            task_id: "TSK-MID".into(),
            item_id: "ITM-MID".into(),
            session_key: "main".into(),
            turn_index: 1,
            kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
            payload: json!({ "content": { "type": "text", "text": text } }),
            timestamp: "2026-12-22T12:00:00Z".into(),
        })
        .unwrap()
    };
    std::fs::write(
        sessions_dir.join("main.meta.json"),
        json!({
            "session_key": "main",
            "acp_session_id": "sid-mid",
            "agent_profile": "agy",
            "turn_count": 1,
            "updated_at": "2026-12-22T12:00:00Z",
            "closed": false
        })
        .to_string(),
    )
    .unwrap();
    let mut arch = String::new();
    for seq in 1..=5u64 {
        arch.push_str(&mk_rec(seq, &format!("arch-{seq}")));
        arch.push('\n');
    }
    std::fs::write(sessions_dir.join("main.archive-0001.jsonl"), arch).unwrap();

    // Build an active JSONL strictly between 8 MiB (HISTORY_TAIL_BYTES) and 12 MiB
    // (SESSION_JSONL_COMPACT_TRIGGER_BYTES) with 520 events (< MAX_HISTORY_EVENTS = 2000).
    let pad = "p".repeat(18 * 1024);
    let mut active = String::with_capacity(10 * 1024 * 1024);
    for seq in 6..=525u64 {
        active.push_str(&mk_rec(seq, &pad));
        active.push('\n');
    }
    let active_len = active.len() as u64;
    assert!(
        active_len > 8 * 1024 * 1024 && active_len < 12 * 1024 * 1024,
        "active jsonl must sit in 8-12 MiB window, got {active_len} bytes"
    );
    std::fs::write(sessions_dir.join("main.jsonl"), &active).unwrap();

    let expected_seqs: Vec<u64> = (1..=525u64).collect();

    // 1. AgentLive must expand tail window to 32 MiB before backfilling archive -> no gap.
    let live_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/main/history",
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
        live_hist.source,
        taskflow_proto::WorkspaceFileSource::AgentLive
    );
    let live_seqs: Vec<u64> = live_hist.events.iter().map(|e| e.seq).collect();
    assert_eq!(live_seqs, expected_seqs);

    // 2. Pause to checkpoint (no rotation since <12 MiB), shut down Agent, verify snapshot fallback has no gap.
    client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&json!({ "action": "PAUSE", "reason": "checkpoint mid-range jsonl" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_workspace_status(
        &client,
        &control_url,
        &ws.workspace_id,
        taskflow_proto::WorkspaceStatus::Paused,
    )
    .await;
    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;

    let snap_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/main/history",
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
        snap_hist.source,
        taskflow_proto::WorkspaceFileSource::ControlGitSnapshot
    );
    let snap_seqs: Vec<u64> = snap_hist.events.iter().map(|e| e.seq).collect();
    assert_eq!(snap_seqs, expected_seqs);

    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
async fn workspace_detail_compact_view_and_get_task_item_auth() {
    use taskflow_proto::{
        CreateTaskItemRequest, CreateWorkTaskRequest, ExecutionDriverMode, TaskItem,
        TaskItemStatus, WorkTask, WorkspaceDetailResponse,
    };
    let tmp = tempfile::tempdir().unwrap();
    let ctrl_dir = tmp.path().join("ctrl");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    let (ctrl_handle, control_url) =
        start_control(&ctrl_dir, Some("adm-compact-tok"), Some("cls-compact-tok")).await;
    let client = no_proxy_client();

    let create_req = CreateWorkspaceRequest {
        workspace_id: Some("WS-COMPACT-E2E".to_string()),
        name: "Compact E2E".to_string(),
        owner_group: "default".to_string(),
        work_dir: Some("compact-e2e".to_string()),
        common_goal: "Verify compact detail view and get_task_item auth".to_string(),
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "master".to_string(),
        },
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        priority: TaskPriority::P2,
        required_slots: 1,
        disk_quota_mb: 512,
        affinity_tags: Vec::new(),
        routing_keywords: Vec::new(),
        assigned_node_id: None,
        default_input_timeout: Default::default(),
        allow_auto_plan_mutation: false,
        seed_files: Vec::new(),
        process_data_store: None,
        resource_bindings: Vec::new(),
        governance_bindings: Vec::new(),
        default_acp_profile: None,
        acp_llm_endpoint_resource_id: None,
        acp_llm_extra_endpoint_resource_ids: vec![],
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        auto_review_override: None,
    };
    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .bearer_auth("adm-compact-tok")
        .json(&create_req)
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
            "{control_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth("adm-compact-tok")
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "T1".to_string(),
            goal_description: "G1".to_string(),
            priority: TaskPriority::P2,
            task_params: serde_json::json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut created_ids = Vec::new();
    for i in 0..3 {
        let it: TaskItem = client
            .post(format!(
                "{control_url}/api/v1/workspaces/{}/tasks/{}/items",
                ws.workspace_id, task.task_id
            ))
            .bearer_auth("adm-compact-tok")
            .json(&CreateTaskItemRequest {
                item_id: None,
                step_index: Some((i + 1) as u32),
                depends_on: Vec::new(),
                name: format!("Item {i}"),
                exec_type: "PROCESS".to_string(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: format!("echo item-{i}-{}", "z".repeat(700)),
                quiesce_hook_cmd: None,
                env_overrides: std::collections::BTreeMap::new(),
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
        created_ids.push(it.item_id);
    }

    for id in &created_ids[..2] {
        let r = client
            .post(format!("{control_url}/api/v1/items/{id}/actions"))
            .bearer_auth("adm-compact-tok")
            .json(&serde_json::json!({ "action": "SKIP" }))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "skip {id}: {}", r.status());
    }

    let full: WorkspaceDetailResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws.workspace_id
        ))
        .bearer_auth("adm-compact-tok")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!full.compact);
    assert!(!full.items_truncated);
    assert_eq!(full.total_items_count, 3);
    assert_eq!(full.items.len(), 3);

    let compact: WorkspaceDetailResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}?compact=true&items_limit=1&states_limit=1",
            ws.workspace_id
        ))
        .bearer_auth("adm-compact-tok")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(compact.compact);
    assert!(compact.items_truncated);
    assert_eq!(compact.total_items_count, 3);
    assert_eq!(compact.items.len(), 2);
    let kept_term = compact
        .items
        .iter()
        .find(|i| i.status == TaskItemStatus::Skipped)
        .unwrap();
    assert!(kept_term.exec_command.ends_with('…'));

    let unauth = client
        .get(format!("{control_url}/api/v1/items/{}", kept_term.item_id))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let full_item: TaskItem = client
        .get(format!("{control_url}/api/v1/items/{}", kept_term.item_id))
        .bearer_auth("adm-compact-tok")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(full_item.item_id, kept_term.item_id);
    assert!(full_item.exec_command.len() > 700);

    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
async fn e2e_session_history_coalesce_chunks_and_tmp_cache_tiering() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_ws_root = tmp.path().join("agent-v216/ws-root");
    let agent_scratch = tmp.path().join("agent-v216/scratch");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();

    let (ctrl_handle, control_url) = start_control(&ctrl_dir, None, Some("cls-v216-w1")).await;
    let (agent_handle, _agent_ep) = start_agent(
        "node-v216-a",
        &agent_ws_root,
        &agent_scratch,
        &control_url,
        Some("cls-v216-w1"),
    )
    .await;
    let client = no_proxy_client();
    wait_node_healthy(&client, &control_url, "node-v216-a").await;

    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "v2.16 W1 Coalesce & Tmp Cache".into(),
            owner_group: "default".into(),
            common_goal: "Verify opt-in chunk coalescing and managed tmp cache tiering".into(),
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

    let mig_order: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-v216-a".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "bind for v2.16 w1 e2e".into(),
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
    assert_eq!(
        wait_migration_done(&client, &control_url, &mig_order.order_id)
            .await
            .phase,
        MigrationPhase::Succeeded
    );

    let sessions_dir = agent_ws_root
        .join("workspaces")
        .join(&ws.workspace_id)
        .join(".taskflow")
        .join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let mk_rec = |seq: u64, turn: u32, text: &str| {
        serde_json::to_string(&taskflow_proto::SessionUpdateRecord {
            seq,
            workspace_id: ws.workspace_id.clone(),
            task_id: "TSK-C".into(),
            item_id: "ITM-C".into(),
            session_key: "main".into(),
            turn_index: turn,
            kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
            payload: json!({ "content": { "type": "text", "text": text } }),
            timestamp: "2026-12-24T06:00:00Z".into(),
        })
        .unwrap()
    };
    std::fs::write(
        sessions_dir.join("main.meta.json"),
        json!({"session_key": "main", "turn_count": 2, "closed": false}).to_string(),
    )
    .unwrap();
    std::fs::write(
        sessions_dir.join("main.archive-0001.jsonl"),
        format!("{}\n{}\n", mk_rec(1, 1, "A"), mk_rec(2, 1, "B")),
    )
    .unwrap();
    // Duplicate boundary seq=2; coalesce_chunks=true must dedup before concatenating text.
    let mut active = format!("{}\n{}\n", mk_rec(2, 1, "B"), mk_rec(3, 1, "C"));
    for s in 4..=2050u64 {
        active.push_str(&mk_rec(s, 2, "x"));
        active.push('\n');
    }
    std::fs::write(sessions_dir.join("main.jsonl"), &active).unwrap();

    let raw_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/main/history",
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
    assert_eq!(raw_hist.events.len(), 2000);

    let coal_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/main/history?coalesce_chunks=true",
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
    assert_eq!(coal_hist.events.len(), 2);
    assert_eq!(
        coal_hist.events[0].payload["content"]["text"].as_str(),
        Some("ABC")
    );
    assert_eq!(
        coal_hist.events[1].payload["content"]["text"]
            .as_str()
            .map(str::len),
        Some(2047)
    );
    assert!(!coal_hist.has_more);

    // RCY-9FA211CA4361 F-05: non-text image chunk between text chunks is preserved, and before_seq paginates cleanly.
    let img_rec = serde_json::to_string(&taskflow_proto::SessionUpdateRecord {
        seq: 2051,
        workspace_id: ws.workspace_id.clone(),
        task_id: "TSK-C".into(),
        item_id: "ITM-C".into(),
        session_key: "main".into(),
        turn_index: 2,
        kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
        payload: json!({ "content": { "type": "image", "mimeType": "image/png", "data": "AA==" } }),
        timestamp: "2026-12-24T06:00:01Z".into(),
    })
    .unwrap();
    active.push_str(&format!("{img_rec}\n{}\n", mk_rec(2052, 2, "tail")));
    std::fs::write(sessions_dir.join("main.jsonl"), &active).unwrap();

    let img_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/main/history?coalesce_chunks=true",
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
    assert_eq!(img_hist.events.len(), 4);
    assert_eq!(
        img_hist.events[2].payload["content"]["type"].as_str(),
        Some("image")
    );
    assert_eq!(
        img_hist.events[3].payload["content"]["text"].as_str(),
        Some("tail")
    );

    let paged_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/main/history?coalesce_chunks=true&before_seq=4",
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
    assert_eq!(paged_hist.events.len(), 1);
    assert_eq!(
        paged_hist.events[0].payload["content"]["text"].as_str(),
        Some("ABC")
    );
    assert!(!paged_hist.has_more);

    // RCY-9FA211CA4361 (2/2) F-05: multi-archive boundary dedup must honor chunk_min,
    // and >20,000-line coalesce_chunks=true pagination must not exhaust scanned on skipped rows.
    let mk_sess_rec = |session_key: &str, seq: u64, turn: u32, text: &str| {
        serde_json::to_string(&taskflow_proto::SessionUpdateRecord {
            seq,
            workspace_id: ws.workspace_id.clone(),
            task_id: "TSK-C".into(),
            item_id: "ITM-C".into(),
            session_key: session_key.into(),
            turn_index: turn,
            kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
            payload: json!({ "content": { "type": "text", "text": text } }),
            timestamp: "2026-12-24T06:00:00Z".into(),
        })
        .unwrap()
    };

    std::fs::write(
        sessions_dir.join("archdedup.meta.json"),
        json!({"session_key": "archdedup", "turn_count": 1, "closed": false}).to_string(),
    )
    .unwrap();
    std::fs::write(
        sessions_dir.join("archdedup.archive-0001.jsonl"),
        format!(
            "{}\n{}\n",
            mk_sess_rec("archdedup", 1, 1, "A"),
            mk_sess_rec("archdedup", 2, 1, "B")
        ),
    )
    .unwrap();
    std::fs::write(
        sessions_dir.join("archdedup.archive-0002.jsonl"),
        format!(
            "{}\n{}\n{}\n",
            mk_sess_rec("archdedup", 2, 1, "B"),
            mk_sess_rec("archdedup", 3, 1, "C"),
            mk_sess_rec("archdedup", 4, 1, "D")
        ),
    )
    .unwrap();
    std::fs::write(
        sessions_dir.join("archdedup.jsonl"),
        format!(
            "{}\n{}\n",
            mk_sess_rec("archdedup", 4, 1, "D"),
            mk_sess_rec("archdedup", 5, 1, "E")
        ),
    )
    .unwrap();
    let arch_hist: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/archdedup/history?coalesce_chunks=true",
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
    assert_eq!(arch_hist.events.len(), 1);
    assert_eq!(
        arch_hist.events[0].payload["content"]["text"].as_str(),
        Some("ABCDE")
    );
    assert_eq!(arch_hist.oldest_seq, Some(1));
    assert!(!arch_hist.has_more);

    std::fs::write(
        sessions_dir.join("longpage.meta.json"),
        json!({"session_key": "longpage", "turn_count": 2, "closed": false}).to_string(),
    )
    .unwrap();
    std::fs::write(
        sessions_dir.join("longpage.archive-0001.jsonl"),
        format!(
            "{}\n{}\n",
            mk_sess_rec("longpage", 1, 1, "Z"),
            mk_sess_rec("longpage", 2, 1, "Y")
        ),
    )
    .unwrap();
    let mut long_active = String::new();
    long_active.push_str(&mk_sess_rec("longpage", 2, 1, "Y"));
    long_active.push('\n');
    for s in 3..=50u64 {
        long_active.push_str(&mk_sess_rec("longpage", s, 1, "e"));
        long_active.push('\n');
    }
    for s in 51..=20050u64 {
        long_active.push_str(&mk_sess_rec("longpage", s, 2, "x"));
        long_active.push('\n');
    }
    std::fs::write(sessions_dir.join("longpage.jsonl"), &long_active).unwrap();

    let page1: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/longpage/history?coalesce_chunks=true",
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
    assert!(page1.has_more);
    assert_eq!(page1.oldest_seq, Some(51));
    assert_eq!(page1.events.len(), 1);
    assert_eq!(page1.events[0].turn_index, 2);
    assert_eq!(
        page1.events[0].payload["content"]["text"]
            .as_str()
            .map(str::len),
        Some(20_000)
    );

    let page2: taskflow_proto::WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/sessions/longpage/history?coalesce_chunks=true&before_seq=51",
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
    let expected_page2 = format!("ZY{}", "e".repeat(48));
    assert_eq!(page2.events.len(), 1);
    assert_eq!(page2.events[0].turn_index, 1);
    assert_eq!(
        page2.events[0].payload["content"]["text"].as_str(),
        Some(expected_page2.as_str())
    );
    assert_eq!(page2.oldest_seq, Some(1));
    assert!(!page2.has_more);

    // Managed tool cache (< 256 MiB) must report INFO instead of WARN on harvest-audit.
    let isolated_tmp = agent_scratch.join("workspaces").join(&ws.workspace_id);
    std::fs::create_dir_all(isolated_tmp.join("node-compile-cache")).unwrap();
    std::fs::write(isolated_tmp.join("node-compile-cache/c.bin"), b"cache123").unwrap();
    let audit: taskflow_proto::WorkspaceHarvestAuditReport = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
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
    assert_eq!(audit.tmp_reclaimable_bytes, 0);
    assert_eq!(audit.tmp_cache_bytes, 8);
    let tmp_check = audit
        .checks
        .iter()
        .find(|c| c.key == "tmp_dir_cleanliness")
        .unwrap();
    assert_eq!(tmp_check.status, "INFO");

    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_fenced_workspace_refresh_patch_and_acp_option_probe_e2e() {
    Box::pin(paused_fenced_workspace_refresh_patch_and_acp_option_probe_e2e_inner()).await;
}

async fn paused_fenced_workspace_refresh_patch_and_acp_option_probe_e2e_inner() {
    let tmp = tempfile::tempdir().unwrap();
    let ctrl_dir = tmp.path().join("ctrl");
    let agent_ws_root = tmp.path().join("agent-p/ws");
    let agent_scratch = tmp.path().join("agent-p/scratch");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();

    let init_bare =
        |name: &str, fname: &str, body: &str| -> (std::path::PathBuf, std::path::PathBuf, String) {
            let bare = tmp.path().join(format!("{name}.git"));
            let seed = tmp.path().join(format!("seed-{name}"));
            std::fs::create_dir_all(&bare).unwrap();
            std::fs::create_dir_all(&seed).unwrap();
            run_git_sync(&bare, &["init", "--bare", "-b", "main"]);
            run_git_sync(&seed, &["init", "-b", "main"]);
            run_git_sync(&seed, &["config", "user.name", "Seed Bot"]);
            run_git_sync(&seed, &["config", "user.email", "seed@localhost"]);
            let url = format!("file://{}", bare.to_string_lossy());
            run_git_sync(&seed, &["remote", "add", "origin", &url]);
            std::fs::write(seed.join(fname), body).unwrap();
            run_git_sync(&seed, &["add", "-A"]);
            run_git_sync(&seed, &["commit", "-m", &format!("init {name}")]);
            run_git_sync(&seed, &["push", "-u", "origin", "main"]);
            (bare, seed, url)
        };

    let (_bare_api, seed_api, url_api) = init_bare("api", "api.rs", "pub fn v1() {}\n");
    let (_bare_extra, _seed_extra, url_extra) = init_bare("extra", "extra.rs", "pub fn e1() {}\n");

    let (ctrl_handle, control_url, tunnel_slot) =
        start_control_with_tunnel(&ctrl_dir, None, Some("cls-paused-e2e")).await;
    let (agent_handle, _agent_ep) = start_agent(
        "node-paused-e2e",
        &agent_ws_root,
        &agent_scratch,
        &control_url,
        Some("cls-paused-e2e"),
    )
    .await;
    let client = no_proxy_client();
    wait_node_healthy(&client, &control_url, "node-paused-e2e").await;
    let transport = AgentTransport::new(
        tunnel_slot.get().expect("tunnel hub handle").clone(),
        "cls-paused-e2e".to_string(),
    );

    let cred: serde_json::Value = client
        .post(format!("{control_url}/api/v1/credentials"))
        .json(&taskflow_proto::CreateCredentialRequest {
            credential_id: Some("CRED-PAUSED-DS".into()),
            name: "Paused DS Cred".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            payload: taskflow_proto::CredentialSecretPayload::ApiToken {
                token: "sk-paused-secret-111".into(),
                header_name: "Authorization".into(),
                scheme: "Bearer".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let cred_id = cred["credential_id"].as_str().unwrap().to_string();

    let ep: taskflow_proto::SharedResourceMutationResponse = client
        .post(format!("{control_url}/api/v1/resources"))
        .json(&taskflow_proto::CreateSharedResourceRequest {
            resource_id: Some("RES-PAUSED-DS".into()),
            name: "Paused DS EP".into(),
            default_alias: "primary_ds".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            spec: taskflow_proto::SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api.deepseek.com/v1/chat/completions".into(),
                environment: Some("prod".into()),
                credential_slots: vec![taskflow_proto::ResourceCredentialSlot {
                    role: "api_token".into(),
                    credential_id: cred_id,
                    note: String::new(),
                }],
                extra_meta: std::collections::BTreeMap::from([(
                    "model".into(),
                    "deepseek-flash".into(),
                )]),
            },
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
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "name": "Paused Fenced E2E",
            "owner_group": "default",
            "work_dir": "paused-fenced-e2e",
            "common_goal": "Verify paused/fenced refresh, patch, and ACP options probe",
            "git_source": { "source": "BUILTIN_MANAGED", "base_ref": "main" },
            "retention_policy": { "mode": "CONTEXT_ONLY" },
            "default_acp_profile": "workorch",
            "acp_llm_endpoint_resource_id": ep.resource.resource_id,
            "process_data_store": {
                "enabled": true,
                "layout_mode": "MULTI_SUBDIR",
                "repos": [
                    {
                        "repo_id": "api",
                        "mount_path": "services/api",
                        "git_repo_url": url_api,
                        "base_ref": "main",
                        "sync_policy": "READ_ONLY_PULL"
                    }
                ]
            }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let mig_order: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-paused-e2e".to_string()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".to_string(),
            reason: "activate before pause".to_string(),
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
    let done = wait_migration_done(&client, &control_url, &mig_order.order_id).await;
    assert_eq!(done.phase, MigrationPhase::Succeeded);

    // Pre-PAUSE: deterministically confirm workspace IS hosted in Agent memory via reverse tunnel.
    let ws_runtime_path = format!("/agent/v1/workspaces/{}/runtime", ws.workspace_id);
    let pre_rt = transport
        .get(
            "node-paused-e2e",
            &ws_runtime_path,
            &[],
            Some(Duration::from_secs(5)),
        )
        .await
        .expect("pre-pause tunnel runtime GET");
    assert_eq!(
        pre_rt.status(),
        reqwest::StatusCode::OK,
        "workspace must be hosted in Agent memory before PAUSE"
    );

    // Pause workspace and wait until Control marks it PAUSED and heartbeat fences/evicts it.
    let _pause_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .json(&json!({ "action": "PAUSE", "reason": "test paused fenced paths" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let mut paused = false;
    for _ in 0..100 {
        let d: serde_json::Value = client
            .get(format!(
                "{control_url}/api/v1/workspaces/{}",
                ws.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d["workspace"]["status"] == "PAUSED" {
            paused = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(paused, "workspace did not transition to PAUSED");

    let mut evicted = false;
    for _ in 0..100 {
        if let Ok(resp) = transport
            .get(
                "node-paused-e2e",
                &ws_runtime_path,
                &[],
                Some(Duration::from_secs(5)),
            )
            .await
            && resp.status() == reqwest::StatusCode::NOT_FOUND
        {
            evicted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        evicted,
        "workspace was not evicted from Agent memory after PAUSE heartbeat fencing"
    );

    // Advance api bare remote with v2 commit while workspace is PAUSED/evicted.
    std::fs::write(seed_api.join("api.rs"), "pub fn v2() {}\n").unwrap();
    run_git_sync(&seed_api, &["add", "-A"]);
    run_git_sync(&seed_api, &["commit", "-m", "api v2 while paused"]);
    run_git_sync(&seed_api, &["push", "origin", "main"]);
    let api_v2_sha = run_git_sync(&seed_api, &["rev-parse", "HEAD"]);

    // 1) POST /data-repo/refresh succeeds on disk even while PAUSED/evicted.
    let ref_resp: taskflow_proto::RefreshDataRepoResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/data-repo/refresh",
            ws.workspace_id
        ))
        .json(&json!({ "repo_id": "api" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ref_resp.status, "FAST_FORWARDED");
    assert_eq!(ref_resp.head_commit_sha, api_v2_sha);

    // 2) PATCH /workspaces/{id} updating process_data_store succeeds without 404 rollback.
    let patched_ws: Workspace = client
        .patch(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws.workspace_id
        ))
        .json(&json!({
            "process_data_store": {
                "enabled": true,
                "layout_mode": "MULTI_SUBDIR",
                "repos": [
                    {
                        "repo_id": "api",
                        "mount_path": "services/api",
                        "git_repo_url": url_api,
                        "base_ref": "main",
                        "sync_policy": "READ_ONLY_PULL"
                    },
                    {
                        "repo_id": "extra",
                        "mount_path": "services/extra",
                        "git_repo_url": url_extra,
                        "base_ref": "main",
                        "sync_policy": "MANUAL_PUSH_ONLY"
                    }
                ]
            }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        patched_ws.process_data_store.as_ref().unwrap().repos.len(),
        2
    );
    let gs_after_patch: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status?scope=data",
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
        gs_after_patch.data_repos.iter().any(|r| r.repo_id == "api")
            && gs_after_patch
                .data_repos
                .iter()
                .any(|r| r.repo_id == "extra"),
        "expected both api and extra repos on disk after paused patch: {:?}",
        gs_after_patch.data_repos
    );

    // 3a) GET /acp-profile-options: workorch returns endpoint_fallback; agy (no fallback) returns paused note verbatim.
    let opts: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/acp-profile-options?agent_profile=workorch",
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
    assert_eq!(opts.source, "endpoint_fallback");
    assert_eq!(opts.current_provider.as_deref(), Some("primary_ds"));
    assert!(
        opts.note
            .as_deref()
            .is_none_or(|n| !n.contains("does not support live ACP option probing"))
    );

    let agy_paused: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/acp-profile-options?agent_profile=agy",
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
    assert_eq!(agy_paused.source, "unavailable");
    assert_eq!(
        agy_paused.note.as_deref(),
        Some("workspace is paused; live probing skipped")
    );

    // 3b) Non-Paused workspace evicted from Agent memory via /agent/v1/workspaces/gc ->
    //     Control receives 404 "not hosted on node" and surfaces the exact unhosted note.
    let ws2: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "name": "Unhosted Probe E2E",
            "owner_group": "default",
            "work_dir": "unhosted-probe-e2e",
            "common_goal": "Verify non-paused unhosted ACP option probe note",
            "git_source": { "source": "BUILTIN_MANAGED", "base_ref": "main" },
            "retention_policy": { "mode": "CONTEXT_ONLY" }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let mig2: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws2.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-paused-e2e".to_string()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".to_string(),
            reason: "activate ws2 for unhosted probe test".to_string(),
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
    let done2 = wait_migration_done(&client, &control_url, &mig2.order_id).await;
    assert_eq!(done2.phase, MigrationPhase::Succeeded);
    let ws2_detail: serde_json::Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws2.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws2_epoch = ws2_detail["workspace"]["current_epoch"].as_i64().unwrap();
    assert_eq!(ws2_detail["workspace"]["status"], "IDLE");

    let ws2_rt_path = format!("/agent/v1/workspaces/{}/runtime", ws2.workspace_id);
    let pre_rt2 = transport
        .get(
            "node-paused-e2e",
            &ws2_rt_path,
            &[],
            Some(Duration::from_secs(5)),
        )
        .await
        .expect("pre-gc ws2 runtime GET");
    assert_eq!(pre_rt2.status(), reqwest::StatusCode::OK);

    let gc_resp = transport
        .post_json(
            "node-paused-e2e",
            "/agent/v1/workspaces/gc",
            &taskflow_proto::GcWorkspaceRequest {
                workspace_id: ws2.workspace_id.clone(),
                work_dir: Some("unhosted-probe-e2e".into()),
                expected_epoch: ws2_epoch,
                retain_secs: 0,
            },
            Some(Duration::from_secs(10)),
        )
        .await
        .expect("tunnel gc ws2");
    assert!(gc_resp.status().is_success());

    let mut ws2_evicted = false;
    for _ in 0..100 {
        if let Ok(resp) = transport
            .get(
                "node-paused-e2e",
                &ws2_rt_path,
                &[],
                Some(Duration::from_secs(5)),
            )
            .await
            && resp.status() == reqwest::StatusCode::NOT_FOUND
        {
            ws2_evicted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        ws2_evicted,
        "ws2 was not evicted from Agent memory after GC"
    );

    let ws2_after: serde_json::Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws2.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws2_after["workspace"]["status"], "IDLE");

    let unhosted: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/acp-profile-options?agent_profile=agy",
            ws2.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unhosted.source, "unavailable");
    assert_eq!(
        unhosted.note.as_deref(),
        Some("workspace is not currently hosted on node; live probing skipped")
    );

    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}

#[tokio::test]
async fn e2e_v26_multi_repo_git_diff_repo_summaries_and_changed_filtering() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("control");
    let agent_ws_root = tmp.path().join("agent-a/ws-root");
    let agent_scratch = tmp.path().join("agent-a/scratch");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();

    let init_bare = |name: &str, fname: &str, body: &str| -> String {
        let bare = tmp.path().join(format!("{name}.git"));
        let seed = tmp.path().join(format!("seed-{name}"));
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&seed).unwrap();
        run_git_sync(&bare, &["init", "--bare", "-b", "main"]);
        run_git_sync(&seed, &["init", "-b", "main"]);
        run_git_sync(&seed, &["config", "core.autocrlf", "false"]);
        run_git_sync(&seed, &["config", "user.name", "Seed Bot"]);
        run_git_sync(&seed, &["config", "user.email", "seed@localhost"]);
        let url = format!("file://{}", bare.to_string_lossy());
        run_git_sync(&seed, &["remote", "add", "origin", &url]);
        std::fs::write(seed.join(fname), body).unwrap();
        run_git_sync(&seed, &["add", "-A"]);
        run_git_sync(&seed, &["commit", "-m", &format!("init {name}")]);
        run_git_sync(&seed, &["push", "-u", "origin", "main"]);
        url
    };

    let url_clean = init_bare("svc-clean", "clean.rs", "pub fn c() {}\n");
    let url_dirty = init_bare("svc-dirty", "dirty.rs", "pub fn d1() {}\n");

    let (ctrl_handle, control_url) = start_control(&ctrl_dir, None, Some("cls-v26-diff-sum")).await;
    let (agent_handle, _agent_ep) = start_agent(
        "node-diff-sum",
        &agent_ws_root,
        &agent_scratch,
        &control_url,
        Some("cls-v26-diff-sum"),
    )
    .await;
    let client = no_proxy_client();
    wait_node_healthy(&client, &control_url, "node-diff-sum").await;

    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "name": "Multi Repo Diff Summary E2E",
            "owner_group": "default",
            "work_dir": "multi-diff-sum",
            "common_goal": "Verify repo_summaries filtering in git-diff/files",
            "git_source": { "source": "BUILTIN_MANAGED", "base_ref": "main" },
            "retention_policy": { "mode": "CONTEXT_ONLY" },
            "process_data_store": {
                "enabled": true,
                "layout_mode": "MULTI_SUBDIR",
                "repos": [
                    {
                        "repo_id": "svc-clean",
                        "mount_path": "services/svc-clean",
                        "git_repo_url": url_clean,
                        "base_ref": "main",
                        "sync_policy": "AUTO_COMMIT_PUSH"
                    },
                    {
                        "repo_id": "svc-dirty",
                        "mount_path": "services/svc-dirty",
                        "git_repo_url": url_dirty,
                        "base_ref": "main",
                        "sync_policy": "AUTO_COMMIT_PUSH"
                    }
                ]
            }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let mig_order: MigrationOrder = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-diff-sum".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "bind for multi-repo diff summary e2e".into(),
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
    let done = wait_migration_done(&client, &control_url, &mig_order.order_id).await;
    assert_eq!(done.phase, MigrationPhase::Succeeded);

    let gs: WorkspaceGitStatusResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-status",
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
    let dirty_local = Path::new(
        gs.data_repos
            .iter()
            .find(|r| r.repo_id == "svc-dirty")
            .unwrap()
            .status
            .local_path
            .as_deref()
            .unwrap(),
    );
    std::fs::write(dirty_local.join("dirty.rs"), "pub fn d2() {}\n").unwrap();
    std::fs::write(dirty_local.join("extra.rs"), "pub fn ext() {}\n").unwrap();

    // 1. working_tree without repo_id auto-selects svc-dirty and reports accurate repo_summaries
    let wt: taskflow_proto::WorkspaceGitDiffFilesResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/files",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("mode", "working_tree")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wt.repo_id.as_deref(), Some("svc-dirty"));
    assert_eq!(wt.total_files, 2);
    assert_eq!(wt.repo_summaries.len(), 2);
    assert!(!wt.repo_summaries[0].has_changes);
    assert_eq!(wt.repo_summaries[0].repo_id, "svc-clean");
    assert!(wt.repo_summaries[1].has_changes);
    assert_eq!(wt.repo_summaries[1].repo_id, "svc-dirty");
    assert_eq!(wt.repo_summaries[1].changed_files, 2);

    // 2. Commit locally -> working_tree all clean, unpushed auto-selects svc-dirty
    run_git_sync(dirty_local, &["config", "user.name", "Worker"]);
    run_git_sync(dirty_local, &["config", "user.email", "worker@localhost"]);
    run_git_sync(dirty_local, &["add", "-A"]);
    run_git_sync(dirty_local, &["commit", "-m", "commit dirty"]);

    let unp: taskflow_proto::WorkspaceGitDiffFilesResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/files",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("mode", "unpushed")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unp.repo_id.as_deref(), Some("svc-dirty"));
    assert_eq!(unp.total_files, 2);
    assert!(!unp.repo_summaries[0].has_changes);
    assert!(unp.repo_summaries[1].has_changes);
    assert_eq!(unp.repo_summaries[1].changed_files, 2);

    // 3. last_commit returns changed counts for both repos
    let lc: taskflow_proto::WorkspaceGitDiffFilesResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/git-diff/files",
            ws.workspace_id
        ))
        .query(&[("scope", "data"), ("mode", "last_commit")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lc.repo_summaries.len(), 2);
    assert_eq!(lc.repo_summaries[0].changed_files, 1);
    assert_eq!(lc.repo_summaries[1].changed_files, 2);

    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}
