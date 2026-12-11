#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::json;
use std::{path::Path, process::Command, time::Duration};
use taskflow_agent_mods::{
    AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory, SessionSupervisorFactory,
};
use taskflow_control_mods::{
    AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory, HostingProxyFactory,
    MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot, StateLedgerFactory,
};
use taskflow_proto::{
    CreateWorkspaceRequest, DataRepoSyncPolicy, GitRemoteSyncState, GitRepoSource, GitStatusSource,
    MigrateWorkspaceRequest, MigrationMode, MigrationOrder, MigrationPhase, ProcessDataStoreConfig,
    PushDataRepoResponse, PutWorkspaceFileContentRequest, TaskPriority, WorkerNodeView, Workspace,
    WorkspaceFileScope, WorkspaceFileTreeResponse, WorkspaceGitStatusResponse,
    WorkspaceRetentionPolicy,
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

async fn start_control(
    root: &Path,
    admin_token: Option<&str>,
    cluster_token: Option<&str>,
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

    let mut builder = ApplicationBuilder::new("taskflow-control-git-status-e2e");
    builder
        .register_initiator(StorageFactory)
        .unwrap()
        .register_initiator(BuiltinGitFactory)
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

async fn start_agent(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    cluster_token: Option<&str>,
) -> (ApplicationHandle, String) {
    let cls_line = cluster_token
        .map(|t| format!("cluster_token = \"{t}\"\n"))
        .unwrap_or_default();

    for attempt in 0..8 {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        let endpoint = format!("http://127.0.0.1:{port}");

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
listen_addr = "127.0.0.1:{port}"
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

        match builder
            .selection(comp.selection().unwrap())
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .task_limits(512, 128)
            .build()
            .unwrap()
            .start()
            .await
        {
            Ok(h) => return (h, endpoint),
            Err(e) if attempt < 7 => {
                tracing::warn!(attempt, error = %e, "retrying agent start on ephemeral port");
            }
            Err(e) => panic!("failed starting agent {node_id}: {e}"),
        }
    }
    unreachable!()
}

async fn wait_node_healthy(client: &reqwest::Client, control_url: &str, node_id: &str) {
    for _ in 0..300 {
        if let Ok(resp) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && let Ok(nodes) = resp.json::<Vec<WorkerNodeView>>().await
            && nodes
                .iter()
                .any(|n| n.node.node_id == node_id && n.node.last_heartbeat_at.is_some())
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    panic!("node {node_id} did not become healthy in time");
}

async fn wait_migration_done(
    client: &reqwest::Client,
    control_url: &str,
    order_id: &str,
) -> MigrationOrder {
    for _ in 0..80 {
        let resp = client
            .get(format!("{control_url}/api/v1/migrations/{order_id}"))
            .send()
            .await
            .unwrap();
        let order: MigrationOrder = resp.json().await.unwrap();
        if matches!(
            order.phase,
            MigrationPhase::Succeeded | MigrationPhase::Failed | MigrationPhase::RolledBack
        ) {
            return order;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    panic!("migration {order_id} timed out");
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
        }),
        resource_bindings: Vec::new(),
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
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
