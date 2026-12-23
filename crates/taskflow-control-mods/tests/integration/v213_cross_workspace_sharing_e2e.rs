#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::{Value, json};
use std::{path::Path, process::Command, time::Duration};
use taskflow_agent_mods::{
    AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory, SessionSupervisorFactory,
};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    CreateCredentialRequest, CreateSharedKnowledgePackRequest, CreateSharedResourceRequest,
    CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceRequest, CredentialSecretPayload,
    ExecutionDriverMode, GitRepoSource, KnowledgeVisibility, MigrateWorkspaceRequest,
    MigrationMode, MigrationOrder, MigrationPhase, NodeAdminStatus, NodeHealthStatus,
    PreviewWorkspaceSharedContextRequest, PutWorkspaceFileContentRequest,
    PutWorkspaceSharedContextBindingsRequest, PutWorkspaceSharedContextBindingsResponse,
    ResourceBindingTarget, SharedContextBindingSource, SharedKnowledgeEntryInput,
    SharedKnowledgePack, SharedKnowledgePackMutationResponse, SharedResourceSpec,
    SharedVersionMode, SyncWorkspaceSharedContextHttpRequest, TaskItem, TaskItemStatus,
    TaskPriority, UpdateSharedKnowledgePackRequest, UpdateWorkspaceContextExportRequest,
    UpdateWorkspaceContextExportResponse, WorkTask, WorkerNodeView, Workspace,
    WorkspaceExportVisibility, WorkspaceResourceBindingInput, WorkspaceRetentionPolicy,
    WorkspaceSeedFile, WorkspaceSharedContextBindingInput, WorkspaceSharedContextView,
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
        .timeout(Duration::from_secs(45))
        .build()
        .unwrap()
}

async fn start_control(
    root: &Path,
    admin_token: &str,
    cluster_token: &str,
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
name = "taskflow-control-v213-e2e"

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
[modules.hosting-proxy.config]
cluster_token = "{cluster_token}"

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = true
cluster_token = "{cluster_token}"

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
admin_api_token = "{admin_token}"
cluster_token = "{cluster_token}"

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
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v213-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v213-e2e");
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

async fn start_agent(
    node_id: &str,
    workspace_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    cluster_token: &str,
) -> ApplicationHandle {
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
cluster_token = "{cluster_token}"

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
cluster_token = "{cluster_token}"

[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "127.0.0.1:0"
update_state_dir = "{}"
control_url = "{control_url}"
node_id = "{node_id}"
cluster_token = "{cluster_token}"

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

    builder
        .selection(comp.selection().unwrap())
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(512, 128)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap_or_else(|err| panic!("start_agent({node_id}) failed: {err:?}"))
}

async fn wait_for_node(client: &reqwest::Client, ctrl: &str, token: &str, node_id: &str) {
    for _ in 0..300 {
        if let Ok(resp) = client
            .get(format!("{ctrl}/api/v1/nodes"))
            .bearer_auth(token)
            .send()
            .await
            && let Ok(nodes) = resp.json::<Vec<WorkerNodeView>>().await
            && nodes.iter().any(|n| {
                n.node.node_id == node_id
                    && n.node.admin_status == NodeAdminStatus::Online
                    && n.node.health_status == NodeHealthStatus::Healthy
                    && n.tunnel_connected
            })
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("node {node_id} did not register and connect tunnel in time");
}

async fn get_workspace(client: &reqwest::Client, ctrl: &str, adm: &str, ws_id: &str) -> Workspace {
    let val: Value = client
        .get(format!("{ctrl}/api/v1/workspaces/{ws_id}"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    serde_json::from_value(val.get("workspace").cloned().unwrap_or(val)).unwrap()
}

async fn wait_for_ws_status(
    client: &reqwest::Client,
    ctrl: &str,
    adm: &str,
    ws_id: &str,
    target: WorkspaceStatus,
) -> Workspace {
    for _ in 0..120 {
        let ws = get_workspace(client, ctrl, adm, ws_id).await;
        if ws.status == target {
            return ws;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("workspace {ws_id} did not reach status {target:?}");
}

async fn wait_migration_succeeded(
    client: &reqwest::Client,
    ctrl: &str,
    adm: &str,
    order_id: &str,
) -> MigrationOrder {
    for _ in 0..600 {
        if let Ok(resp) = client
            .get(format!("{ctrl}/api/v1/migrations/{order_id}"))
            .bearer_auth(adm)
            .send()
            .await
            && let Ok(ord) = resp.json::<MigrationOrder>().await
        {
            match ord.phase {
                MigrationPhase::Succeeded => return ord,
                MigrationPhase::Failed | MigrationPhase::RolledBack => {
                    panic!("migration {order_id} failed: {:?}", ord.error_detail);
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("migration {order_id} timed out");
}

async fn create_ws(
    client: &reqwest::Client,
    ctrl: &str,
    adm: &str,
    ws_id: &str,
    owner_group: &str,
    assigned_node_id: Option<&str>,
    seed_files: Vec<WorkspaceSeedFile>,
) -> Workspace {
    let resp = client
        .post(format!("{ctrl}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            workspace_id: Some(ws_id.to_string()),
            name: format!("Workspace {ws_id}"),
            work_dir: None,
            owner_group: owner_group.to_string(),
            common_goal: format!("Goal for {ws_id}"),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["README.md".into(), "artifacts/**".into(), "docs/**".into()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".to_string(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: assigned_node_id.map(str::to_string),
            process_data_store: None,
            seed_files,
            default_acp_model: None,
            default_acp_thought_level: None,
            auto_review_override: None,
            context_manifest: None,
            governance_bindings: vec![],
            resource_bindings: vec![],
        })
        .send()
        .await
        .unwrap();
    let st = resp.status();
    let body = resp.text().await.unwrap();
    assert!(st.is_success(), "create_ws({ws_id}) failed {st}: {body}");
    serde_json::from_str(&body).unwrap()
}

fn git_cmd(cwd: &Path, args: &[&str], stdin_bytes: Option<&[u8]>) -> String {
    use std::io::Write;
    let mut cmd = Command::new("git");
    cmd.args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@local")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@local")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    if stdin_bytes.is_some() {
        cmd.stdin(std::process::Stdio::piped());
    }
    let mut child = cmd.spawn().expect("spawn git");
    if let Some(bytes) = stdin_bytes {
        child.stdin.as_mut().unwrap().write_all(bytes).unwrap();
    }
    let out = child.wait_with_output().expect("wait git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn commit_raw_artifacts_with_symlink_and_binary(bare_repo: &Path, branch: &str) -> String {
    let parent_sha = git_cmd(
        bare_repo,
        &["rev-parse", &format!("refs/heads/{branch}")],
        None,
    );
    let api_oid = git_cmd(
        bare_repo,
        &["hash-object", "-w", "--stdin"],
        Some(b"# Public API v1\n"),
    );
    let bin_oid = git_cmd(
        bare_repo,
        &["hash-object", "-w", "--stdin"],
        Some(b"ELF\0\x01\x02BINARY"),
    );
    let link_oid = git_cmd(
        bare_repo,
        &["hash-object", "-w", "--stdin"],
        Some(b"../drafts/secret.md"),
    );
    let draft_oid = git_cmd(
        bare_repo,
        &["hash-object", "-w", "--stdin"],
        Some(b"TOP SECRET DRAFT\n"),
    );
    let internal_oid = git_cmd(
        bare_repo,
        &["hash-object", "-w", "--stdin"],
        Some(b"INTERNAL STATE\n"),
    );

    let artifacts_tree_input = format!(
        "100644 blob {api_oid}\tapi.md\n100644 blob {bin_oid}\tbin.dat\n120000 blob {link_oid}\tlink.md\n"
    );
    let artifacts_tree = git_cmd(
        bare_repo,
        &["mktree"],
        Some(artifacts_tree_input.as_bytes()),
    );
    let drafts_tree = git_cmd(
        bare_repo,
        &["mktree"],
        Some(format!("100644 blob {draft_oid}\tsecret.md\n").as_bytes()),
    );
    let taskflow_tree = git_cmd(
        bare_repo,
        &["mktree"],
        Some(format!("100644 blob {internal_oid}\tinternal.md\n").as_bytes()),
    );
    let root_tree_input = format!(
        "040000 tree {artifacts_tree}\tartifacts\n040000 tree {drafts_tree}\tdrafts\n040000 tree {taskflow_tree}\t.taskflow\n"
    );
    let root_tree = git_cmd(bare_repo, &["mktree"], Some(root_tree_input.as_bytes()));
    let commit_sha = git_cmd(
        bare_repo,
        &[
            "commit-tree",
            &root_tree,
            "-p",
            &parent_sha,
            "-m",
            "seed security fixtures",
        ],
        None,
    );
    git_cmd(
        bare_repo,
        &["update-ref", &format!("refs/heads/{branch}"), &commit_sha],
        None,
    );
    commit_sha
}

async fn shutdown_all(handles: Vec<ApplicationHandle>) {
    for h in handles {
        let _ = h.shutdown_checked(ShutdownOptions::default()).await;
    }
}

#[tokio::test]
async fn t1_knowledge_pack_crud_visibility_and_quotas() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t1";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, "cls-v213-t1").await;
    let client = no_proxy_client();

    create_ws(&client, &ctrl, adm, "WS-CORE", "core", None, vec![]).await;
    create_ws(&client, &ctrl, adm, "WS-FE", "frontend", None, vec![]).await;

    // Create pack (rev 1)
    let resp = client
        .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
        .bearer_auth(adm)
        .json(&CreateSharedKnowledgePackRequest {
            slug: "core-adr".into(),
            name: "Core ADR Pack".into(),
            owner_group: Some("core".into()),
            tags: vec!["adr".into()],
            description: "Shared ADRs".into(),
            visibility: KnowledgeVisibility::OwnerGroup,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "adr/001.md".into(),
                title: "ADR 001".into(),
                content_markdown: "# ADR 001 v1\n".into(),
            }],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 201);
    let pack: SharedKnowledgePack = resp.json().await.unwrap();
    assert_eq!(pack.revision, 1);

    // Update pack (rev 2)
    let upd: SharedKnowledgePackMutationResponse = client
        .put(format!(
            "{ctrl}/api/v1/shared-knowledge/packs/{}",
            pack.pack_id
        ))
        .bearer_auth(adm)
        .json(&UpdateSharedKnowledgePackRequest {
            entries: Some(vec![SharedKnowledgeEntryInput {
                path: "adr/001.md".into(),
                title: "ADR 001".into(),
                content_markdown: "# ADR 001 v2\n".into(),
            }]),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(upd.pack.revision, 2);

    // Verify 2 revisions recorded
    let revs: Value = client
        .get(format!(
            "{ctrl}/api/v1/shared-knowledge/packs/{}/revisions",
            pack.pack_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(revs.as_array().unwrap().len(), 2);

    // Quota & path rejections (400)
    let too_big_doc = "x".repeat(taskflow_proto::MAX_SHARED_DOC_BYTES + 1);
    let r_big_doc = client
        .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
        .bearer_auth(adm)
        .json(&CreateSharedKnowledgePackRequest {
            slug: "too-big-doc".into(),
            name: "Big".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "a.md".into(),
                title: "Big".into(),
                content_markdown: too_big_doc,
            }],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_big_doc.status().as_u16(), 400);

    let chunk = "y".repeat(64 * 1024);
    let too_big_pack_entries: Vec<_> = (0..9)
        .map(|i| SharedKnowledgeEntryInput {
            path: format!("doc-{i}.md"),
            title: format!("Doc {i}"),
            content_markdown: chunk.clone(),
        })
        .collect();
    let r_big_pack = client
        .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
        .bearer_auth(adm)
        .json(&CreateSharedKnowledgePackRequest {
            slug: "too-big-pack".into(),
            name: "BigPack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: too_big_pack_entries,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_big_pack.status().as_u16(), 400);

    let too_many_entries: Vec<_> = (0..17)
        .map(|i| SharedKnowledgeEntryInput {
            path: format!("d{i}.md"),
            title: format!("D{i}"),
            content_markdown: "hi".into(),
        })
        .collect();
    let r_many = client
        .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
        .bearer_auth(adm)
        .json(&CreateSharedKnowledgePackRequest {
            slug: "too-many".into(),
            name: "Many".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: too_many_entries,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_many.status().as_u16(), 400);

    for bad_path in ["../escape.md", "bad\0name.md"] {
        let r_bad = client
            .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
            .bearer_auth(adm)
            .json(&CreateSharedKnowledgePackRequest {
                slug: "bad-path".into(),
                name: "Bad".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: KnowledgeVisibility::AllWorkspaces,
                allowed_workspace_ids: vec![],
                entries: vec![SharedKnowledgeEntryInput {
                    path: bad_path.into(),
                    title: "Bad".into(),
                    content_markdown: "no".into(),
                }],
            })
            .send()
            .await
            .unwrap();
        assert_eq!(r_bad.status().as_u16(), 400);
    }

    // Cross-group bind rejected (400)
    let r_deny = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-FE/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "adr".into(),
                source: SharedContextBindingSource::KnowledgePack {
                    pack_id: pack.pack_id.clone(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_revision: None,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_deny.status().as_u16(), 400);

    // Same-group bind succeeds, then delete returns 409
    let r_ok = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-CORE/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "adr".into(),
                source: SharedContextBindingSource::KnowledgePack {
                    pack_id: pack.pack_id.clone(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_revision: None,
                },
                match_keywords: vec!["adr".into()],
                sort_order: 0,
                read_only_notice: None,
            }],
        })
        .send()
        .await
        .unwrap();
    assert!(r_ok.status().is_success());

    let r_del_bound = client
        .delete(format!(
            "{ctrl}/api/v1/shared-knowledge/packs/{}",
            pack.pack_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert_eq!(r_del_bound.status().as_u16(), 409);

    // Unbind then delete succeeds
    let r_unbind = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-CORE/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest { bindings: vec![] })
        .send()
        .await
        .unwrap();
    assert!(r_unbind.status().is_success());

    let r_del_ok = client
        .delete(format!(
            "{ctrl}/api/v1/shared-knowledge/packs/{}",
            pack.pack_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert_eq!(r_del_ok.status().as_u16(), 204);

    shutdown_all(vec![ctrl_h]).await;
}

#[tokio::test]
async fn t2_workspace_export_opt_in_whitelist_security_and_offline_read() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t2";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, "cls-v213-t2").await;
    let client = no_proxy_client();

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-UP",
        "core",
        None,
        vec![WorkspaceSeedFile {
            path: "artifacts/api.md".into(),
            content: "# initial\n".into(),
        }],
    )
    .await;
    create_ws(&client, &ctrl, adm, "WS-DOWN", "core", None, vec![]).await;

    // Default export disabled -> binding rejected
    let r_disabled = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-DOWN/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "up".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-UP".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_disabled.status().as_u16(), 400);

    // Enable export whitelist containing artifacts/**
    let r_exp = client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP/context-export"))
        .bearer_auth(adm)
        .json(&UpdateWorkspaceContextExportRequest {
            enabled: true,
            visibility: WorkspaceExportVisibility::OwnerGroup,
            allowed_consumer_workspace_ids: vec![],
            export_globs: vec!["artifacts/**".into()],
            include_delivery_summary: false,
            summary_max_entries: 5,
        })
        .send()
        .await
        .unwrap();
    assert!(r_exp.status().is_success());

    // Inject raw Git tree with regular api.md, binary bin.dat, symlink link.md, drafts/secret.md, .taskflow/internal.md
    let bare_repo = dir.path().join("git-repos/WS-UP.git");
    let commit_sha = commit_raw_artifacts_with_symlink_and_binary(&bare_repo, "master");

    // Update DB head_commit_sha so upstream stays PAUSED/offline with that exact commit.
    let repo = taskflow_storage::TaskFlowRepo::connect(&format!(
        "sqlite://{}",
        toml_path(&dir.path().join("control.db"))
    ))
    .await
    .unwrap();
    let ws_up_cur = repo.get_workspace("WS-UP").await.unwrap();
    let fake_digest = taskflow_proto::compute_sha256_hex(b"ws-up-security-fixtures");
    repo.record_control_context_commit(
        "WS-UP",
        ws_up_cur.current_epoch,
        ws_up_cur.context_revision + 1,
        "master",
        &commit_sha,
        &fake_digest,
        taskflow_proto::CommitReason::ManualEdit,
    )
    .await
    .unwrap();
    repo.set_workspace_status("WS-UP", WorkspaceStatus::Paused, None)
        .await
        .unwrap();
    repo.close().await;

    // Bind WS-DOWN -> WS-UP (while WS-UP is PAUSED/offline!)
    let bound: PutWorkspaceSharedContextBindingsResponse = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-DOWN/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "up".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-UP".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(bound.shared_context_digest.is_some());

    let preview: Value = client
        .post(format!(
            "{ctrl}/api/v1/workspaces/WS-DOWN/shared-context/preview"
        ))
        .bearer_auth(adm)
        .json(&PreviewWorkspaceSharedContextRequest::default())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let files: Vec<String> = preview["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["rel_path"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(files, vec!["workspaces/up/artifacts/api.md".to_string()]);
    let warns = format!("{:?}", preview["warnings"]);
    assert!(
        warns.contains("symlink"),
        "expected symlink warning: {warns}"
    );
    assert!(warns.contains("NUL") || warns.contains("binary") || warns.contains("UTF-8"));

    shutdown_all(vec![ctrl_h]).await;
}

#[tokio::test]
async fn t3_agent_readonly_materialization_preserved_across_resources_gov_and_tmp_clean() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t3";
    let cls = "cls-v213-t3";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, cls).await;
    let ws_root = dir.path().join("node-a-ws");
    let scratch_root = dir.path().join("node-a-tmp");
    let agent_h = start_agent("node-a", &ws_root, &scratch_root, &ctrl, cls).await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl, adm, "node-a").await;

    let pack: SharedKnowledgePack = client
        .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
        .bearer_auth(adm)
        .json(&CreateSharedKnowledgePackRequest {
            slug: "shared-guide".into(),
            name: "Guide".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "guide.md".into(),
                title: "Guide".into(),
                content_markdown: "# Shared Guide\n".into(),
            }],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-MAT",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-MAT", WorkspaceStatus::Idle).await;

    // Bind shared context + shared resource
    let res_created: Value = client
        .post(format!("{ctrl}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("RES-KV".into()),
            name: "KV".into(),
            default_alias: "kv".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::KvConfig {
                entries: std::collections::BTreeMap::from([("MODE".into(), "demo".into())]),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let res_id = res_created["resource"]["resource_id"]
        .as_str()
        .unwrap()
        .to_string();
    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-MAT/resources"))
        .bearer_auth(adm)
        .json(&json!({
            "bindings": [WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectResource {
                    resource_id: res_id,
                    alias_override: None,
                    env_aliases: std::collections::BTreeMap::new(),
                },
                read_only_notice: None,
            }]
        }))
        .send()
        .await
        .unwrap();

    let bind: PutWorkspaceSharedContextBindingsResponse = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-MAT/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "guide".into(),
                source: SharedContextBindingSource::KnowledgePack {
                    pack_id: pack.pack_id.clone(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_revision: None,
                },
                match_keywords: vec!["guide".into()],
                sort_order: 0,
                read_only_notice: None,
            }],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!bind.pending_sync);

    let ws_tmp = scratch_root.join("workspaces/WS-MAT");
    let shared_idx = ws_tmp.join("runtime/shared/_shared_index.md");
    let shared_doc = ws_tmp.join("runtime/shared/packs/guide/guide.md");
    assert_eq!(
        std::fs::read_to_string(&shared_doc).unwrap(),
        "# Shared Guide\n"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            std::fs::metadata(&shared_idx).unwrap().permissions().mode() & 0o777,
            0o444
        );
        assert_eq!(
            std::fs::metadata(&shared_doc).unwrap().permissions().mode() & 0o777,
            0o444
        );
    }

    // Drop scratch file, run resources/sync, governance/bindings sync, and tmp/clean
    let scratch_file = ws_tmp.join("scratch.tmp");
    std::fs::write(&scratch_file, "delete me").unwrap();

    let r_res_sync = client
        .post(format!("{ctrl}/api/v1/workspaces/WS-MAT/resources/sync"))
        .bearer_auth(adm)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert!(r_res_sync.status().is_success());

    let r_gov = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-MAT/governance/bindings"
        ))
        .bearer_auth(adm)
        .json(&json!({
            "bindings": [{
                "profile_id": "gov-core-engineering",
                "version_mode": "FOLLOW_LATEST",
                "enabled": true
            }]
        }))
        .send()
        .await
        .unwrap();
    assert!(r_gov.status().is_success());

    let r_clean = client
        .post(format!("{ctrl}/api/v1/workspaces/WS-MAT/tmp/clean"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert!(r_clean.status().is_success());

    assert!(!scratch_file.exists());
    assert_eq!(
        std::fs::read_to_string(&shared_doc).unwrap(),
        "# Shared Guide\n"
    );
    assert!(shared_idx.exists());

    // Workspace Git repo must stay clean with zero shared files tracked/untracked
    let ws_dir = ws_root.join("workspaces/WS-MAT");
    let git_status = git_cmd(&ws_dir, &["status", "--porcelain"], None);
    assert!(
        git_status.is_empty(),
        "workspace git tree polluted: {git_status}"
    );

    shutdown_all(vec![agent_h, ctrl_h]).await;
}

#[tokio::test]
async fn t4_blob_hash_dedup_prevents_storm_and_active_workspace_non_interrupting() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t4";
    let cls = "cls-v213-t4";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, cls).await;
    let ws_root = dir.path().join("node-a-ws");
    let scratch_root = dir.path().join("node-a-tmp");
    let agent_h = start_agent("node-a", &ws_root, &scratch_root, &ctrl, cls).await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl, adm, "node-a").await;

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-UP4",
        "core",
        None,
        vec![
            WorkspaceSeedFile {
                path: "artifacts/api.md".into(),
                content: "# API v1\n".into(),
            },
            WorkspaceSeedFile {
                path: "docs/notes.md".into(),
                content: "# Notes v1\n".into(),
            },
        ],
    )
    .await;
    let exp_resp: UpdateWorkspaceContextExportResponse = client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP4/context-export"))
        .bearer_auth(adm)
        .json(&UpdateWorkspaceContextExportRequest {
            enabled: true,
            visibility: WorkspaceExportVisibility::OwnerGroup,
            allowed_consumer_workspace_ids: vec![],
            export_globs: vec!["artifacts/api.md".into()],
            include_delivery_summary: false,
            summary_max_entries: 5,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(exp_resp.policy.export_revision, 1);

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-IDLE4",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-ACT4",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-IDLE4", WorkspaceStatus::Idle).await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-ACT4", WorkspaceStatus::Idle).await;

    let bind_req = PutWorkspaceSharedContextBindingsRequest {
        bindings: vec![WorkspaceSharedContextBindingInput {
            alias: "api".into(),
            source: SharedContextBindingSource::WorkspaceExport {
                source_workspace_id: "WS-UP4".into(),
                version_mode: SharedVersionMode::FollowLatest,
                pinned_commit_sha: None,
                selected_paths: vec![],
                include_delivery_summary: false,
            },
            match_keywords: vec!["api".into()],
            sort_order: 0,
            read_only_notice: None,
        }],
    };
    for ws_id in ["WS-IDLE4", "WS-ACT4"] {
        let r = client
            .put(format!(
                "{ctrl}/api/v1/workspaces/{ws_id}/shared-context/bindings"
            ))
            .bearer_auth(adm)
            .json(&bind_req)
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
    }

    // Seed initial content digest by committing an unrelated file once; wait for baseline digest.
    let r_seed = client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP4/files/content"))
        .bearer_auth(adm)
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/notes.md".into(),
            content: "# Notes v2\n".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("seed digest".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap();
    let seed_st = r_seed.status();
    let seed_body = r_seed.text().await.unwrap();
    assert!(
        seed_st.is_success(),
        "seed PUT docs/notes.md failed {seed_st}: {seed_body}"
    );
    let mut rev_baseline = None;
    for _ in 0..50 {
        let exp_after_seed: Value = client
            .get(format!("{ctrl}/api/v1/workspaces/WS-UP4/context-export"))
            .bearer_auth(adm)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if exp_after_seed
            .get("last_content_digest")
            .and_then(Value::as_str)
            .is_some()
        {
            rev_baseline = exp_after_seed["export_revision"].as_i64();
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let rev_baseline = rev_baseline.expect("baseline last_content_digest should be recorded");

    // Editing another UNEXPORTED file must NOT bump export_revision (blob-hash dedup)
    let r_unrel = client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP4/files/content"))
        .bearer_auth(adm)
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/notes.md".into(),
            content: "# Notes v3\n".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("unrelated edit".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap();
    assert!(r_unrel.status().is_success());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let exp_after_unrel: Value = client
        .get(format!("{ctrl}/api/v1/workspaces/WS-UP4/context-export"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        exp_after_unrel["export_revision"].as_i64().unwrap(),
        rev_baseline
    );

    // Start long-running active item on WS-ACT4
    let task: WorkTask = client
        .post(format!("{ctrl}/api/v1/workspaces/WS-ACT4/tasks"))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            name: "Hold active".into(),
            goal_description: "wait".into(),
            priority: TaskPriority::P2,
            task_params: json!({}),
            seq_order: Some(1),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sleep_cmd = if cfg!(windows) {
        "ping -n 12 127.0.0.1 >nul"
    } else {
        "sleep 10"
    };
    let _item: TaskItem = client
        .post(format!(
            "{ctrl}/api/v1/workspaces/WS-ACT4/tasks/{}/items",
            task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "Sleep item".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: sleep_cmd.into(),
            quiesce_hook_cmd: None,
            env_overrides: std::collections::BTreeMap::new(),
            resumable: false,
            cross_platform: true,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let _ = client
        .post(format!("{ctrl}/api/v1/workspaces/WS-ACT4/actions"))
        .bearer_auth(adm)
        .json(&json!({ "action": "START" }))
        .send()
        .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-ACT4", WorkspaceStatus::Active).await;

    // Now edit EXPORTED file artifacts/api.md -> IDLE4 auto-syncs, ACT4 stays ACTIVE + pending_sync
    let r_exp_edit = client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP4/files/content"))
        .bearer_auth(adm)
        .json(&PutWorkspaceFileContentRequest {
            path: "artifacts/api.md".into(),
            content: "# API v2\n".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("exported edit".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap();
    assert!(r_exp_edit.status().is_success());

    let idle_doc =
        scratch_root.join("workspaces/WS-IDLE4/runtime/shared/workspaces/api/artifacts/api.md");
    let act_doc =
        scratch_root.join("workspaces/WS-ACT4/runtime/shared/workspaces/api/artifacts/api.md");
    let mut idle_updated = false;
    for _ in 0..80 {
        if std::fs::read_to_string(&idle_doc).ok().as_deref() == Some("# API v2\n") {
            idle_updated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(idle_updated, "WS-IDLE4 should auto-sync exported edit");

    let act_ws = get_workspace(&client, &ctrl, adm, "WS-ACT4").await;
    assert_eq!(act_ws.status, WorkspaceStatus::Active);
    assert_ne!(
        act_ws.shared_context_digest,
        act_ws.node_synced_shared_context_digest
    );
    assert_eq!(std::fs::read_to_string(&act_doc).unwrap(), "# API v1\n");

    // Default sync without force returns 409
    let r_conflict = client
        .post(format!(
            "{ctrl}/api/v1/workspaces/WS-ACT4/shared-context/sync"
        ))
        .bearer_auth(adm)
        .json(&SyncWorkspaceSharedContextHttpRequest { force: false })
        .send()
        .await
        .unwrap();
    assert_eq!(r_conflict.status().as_u16(), 409);

    // force=true updates readonly disk files WITHOUT interrupting active run
    let r_force = client
        .post(format!(
            "{ctrl}/api/v1/workspaces/WS-ACT4/shared-context/sync"
        ))
        .bearer_auth(adm)
        .json(&SyncWorkspaceSharedContextHttpRequest { force: true })
        .send()
        .await
        .unwrap();
    assert!(r_force.status().is_success());
    assert_eq!(std::fs::read_to_string(&act_doc).unwrap(), "# API v2\n");
    let act_ws_after = get_workspace(&client, &ctrl, adm, "WS-ACT4").await;
    assert_eq!(act_ws_after.status, WorkspaceStatus::Active);

    shutdown_all(vec![agent_h, ctrl_h]).await;
}

#[tokio::test]
async fn t5_pinned_version_immutability_and_bidirectional_one_hop_anti_loop() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t5";
    let cls = "cls-v213-t5";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, cls).await;
    let ws_root = dir.path().join("node-a-ws");
    let scratch_root = dir.path().join("node-a-tmp");
    let agent_h = start_agent("node-a", &ws_root, &scratch_root, &ctrl, cls).await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl, adm, "node-a").await;

    let pack: SharedKnowledgePack = client
        .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
        .bearer_auth(adm)
        .json(&CreateSharedKnowledgePackRequest {
            slug: "pin-pack".into(),
            name: "Pin".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "spec.md".into(),
                title: "Spec".into(),
                content_markdown: "PACK_V1\n".into(),
            }],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let ws_a = create_ws(
        &client,
        &ctrl,
        adm,
        "WS-PIN-A",
        "core",
        Some("node-a"),
        vec![WorkspaceSeedFile {
            path: "artifacts/a.md".into(),
            content: "WS_A_V1\n".into(),
        }],
    )
    .await;
    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-PIN-B",
        "core",
        Some("node-a"),
        vec![WorkspaceSeedFile {
            path: "artifacts/b.md".into(),
            content: "WS_B_V1\n".into(),
        }],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-PIN-A", WorkspaceStatus::Idle).await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-PIN-B", WorkspaceStatus::Idle).await;
    let sha_a_v1 = ws_a.head_commit_sha.clone().unwrap();

    for ws_id in ["WS-PIN-A", "WS-PIN-B"] {
        client
            .put(format!("{ctrl}/api/v1/workspaces/{ws_id}/context-export"))
            .bearer_auth(adm)
            .json(&UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::OwnerGroup,
                allowed_consumer_workspace_ids: vec![],
                export_globs: vec!["artifacts/**".into()],
                include_delivery_summary: false,
                summary_max_entries: 5,
            })
            .send()
            .await
            .unwrap();
    }

    // WS-PIN-B pins pack r1 + WS-PIN-A sha_a_v1
    let bind_b: PutWorkspaceSharedContextBindingsResponse = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-PIN-B/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![
                WorkspaceSharedContextBindingInput {
                    alias: "pack".into(),
                    source: SharedContextBindingSource::KnowledgePack {
                        pack_id: pack.pack_id.clone(),
                        version_mode: SharedVersionMode::PinnedRevision,
                        pinned_revision: Some(1),
                    },
                    match_keywords: vec![],
                    sort_order: 0,
                    read_only_notice: None,
                },
                WorkspaceSharedContextBindingInput {
                    alias: "a-ws".into(),
                    source: SharedContextBindingSource::WorkspaceExport {
                        source_workspace_id: "WS-PIN-A".into(),
                        version_mode: SharedVersionMode::PinnedCommit,
                        pinned_commit_sha: Some(sha_a_v1.clone()),
                        selected_paths: vec![],
                        include_delivery_summary: false,
                    },
                    match_keywords: vec![],
                    sort_order: 1,
                    read_only_notice: None,
                },
            ],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let digest_before = bind_b.shared_context_digest.clone().unwrap();
    let idx_path = scratch_root.join("workspaces/WS-PIN-B/runtime/shared/_shared_index.md");
    let idx_before = std::fs::read_to_string(&idx_path).unwrap();

    // WS-PIN-A also binds WS-PIN-B (bidirectional A <-> B)
    let r_a_bind = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-PIN-A/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "b-ws".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-PIN-B".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        })
        .send()
        .await
        .unwrap();
    assert!(r_a_bind.status().is_success());

    // Publish pack r2 and WS-PIN-A commit v2
    client
        .put(format!(
            "{ctrl}/api/v1/shared-knowledge/packs/{}",
            pack.pack_id
        ))
        .bearer_auth(adm)
        .json(&UpdateSharedKnowledgePackRequest {
            entries: Some(vec![SharedKnowledgeEntryInput {
                path: "spec.md".into(),
                title: "Spec".into(),
                content_markdown: "PACK_V2\n".into(),
            }]),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-PIN-A/files/content"))
        .bearer_auth(adm)
        .json(&PutWorkspaceFileContentRequest {
            path: "artifacts/a.md".into(),
            content: "WS_A_V2\n".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("v2".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Pinned B stays byte-for-byte immutable while reporting upstream_newer_available=true
    let view_b: WorkspaceSharedContextView = client
        .get(format!("{ctrl}/api/v1/workspaces/WS-PIN-B/shared-context"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        view_b.shared_context_digest.as_deref(),
        Some(digest_before.as_str())
    );
    assert_eq!(
        view_b.node_synced_shared_context_digest.as_deref(),
        Some(digest_before.as_str())
    );
    assert!(view_b.upstream_newer_available);
    assert_eq!(view_b.upstream_updates.len(), 2);
    assert_eq!(std::fs::read_to_string(&idx_path).unwrap(), idx_before);
    assert_eq!(
        std::fs::read_to_string(
            scratch_root.join("workspaces/WS-PIN-B/runtime/shared/packs/pack/spec.md")
        )
        .unwrap(),
        "PACK_V1\n"
    );
    assert_eq!(
        std::fs::read_to_string(
            scratch_root.join("workspaces/WS-PIN-B/runtime/shared/workspaces/a-ws/artifacts/a.md")
        )
        .unwrap(),
        "WS_A_V1\n"
    );

    // 1-hop anti-loop: WS-PIN-A's exported files must NEVER include anything from B's runtime/shared/
    let preview_a: Value = client
        .post(format!(
            "{ctrl}/api/v1/workspaces/WS-PIN-A/shared-context/preview"
        ))
        .bearer_auth(adm)
        .json(&PreviewWorkspaceSharedContextRequest::default())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let a_files: Vec<&str> = preview_a["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["rel_path"].as_str().unwrap())
        .collect();
    assert_eq!(a_files, vec!["workspaces/b-ws/artifacts/b.md"]);

    shutdown_all(vec![agent_h, ctrl_h]).await;
}

#[tokio::test]
async fn t6_deep_secret_scrubbing_and_orchestrator_token_least_privilege() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t6";
    let cls = "cls-v213-t6";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, cls).await;
    let ws_root = dir.path().join("node-a-ws");
    let scratch_root = dir.path().join("node-a-tmp");
    let agent_h = start_agent("node-a", &ws_root, &scratch_root, &ctrl, cls).await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl, adm, "node-a").await;

    let aead_secret = "tf_aead_secret_value_XYZ789";
    let sk_secret = "sk-proj-1234567890abcdefghijklmnop";
    let gh_secret = "ghp_1234567890abcdefghijklmnopqrstuv";

    client
        .post(format!("{ctrl}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-UP".into()),
            name: "Upstream Secret".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: aead_secret.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap();

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-SEC-UP",
        "core",
        Some("node-a"),
        vec![WorkspaceSeedFile {
            path: "artifacts/api.md".into(),
            content: format!("aead={aead_secret}\nopenai={sk_secret}\ngithub={gh_secret}\n"),
        }],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-SEC-UP", WorkspaceStatus::Idle).await;
    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-SEC-UP/resources"))
        .bearer_auth(adm)
        .json(&json!({
            "bindings": [WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectCredential {
                    credential_id: "CRED-UP".into(),
                    alias: "up_cred".into(),
                    env_aliases: std::collections::BTreeMap::new(),
                },
                read_only_notice: None,
            }]
        }))
        .send()
        .await
        .unwrap();
    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-SEC-UP/context-export"))
        .bearer_auth(adm)
        .json(&UpdateWorkspaceContextExportRequest {
            enabled: true,
            visibility: WorkspaceExportVisibility::OwnerGroup,
            allowed_consumer_workspace_ids: vec![],
            export_globs: vec!["artifacts/**".into()],
            include_delivery_summary: true,
            summary_max_entries: 5,
        })
        .send()
        .await
        .unwrap();

    // Seed an upstream delivery item containing secrets in outcome summary via public TaskFlowRepo API
    let repo = taskflow_storage::TaskFlowRepo::connect(&format!(
        "sqlite://{}",
        toml_path(&dir.path().join("control.db"))
    ))
    .await
    .unwrap();
    let ws_up_now = repo.get_workspace("WS-SEC-UP").await.unwrap();
    let t_up = repo
        .create_work_task(
            "WS-SEC-UP",
            CreateWorkTaskRequest {
                task_id: Some("TSK-UP".into()),
                seq_order: Some(1),
                name: "Release".into(),
                goal_description: "Ship".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let i_up = repo
        .create_task_item(
            "WS-SEC-UP",
            &t_up.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-UP".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "Deploy".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: std::collections::BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.commit_authoritative_state(
        "WS-SEC-UP",
        taskflow_proto::CommitWorkspaceStateRequest {
            epoch: ws_up_now.current_epoch,
            context_revision: ws_up_now.context_revision + 1,
            instance_token: ws_up_now.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: ws_up_now
                .head_commit_sha
                .clone()
                .unwrap_or_else(|| "a".repeat(40)),
            context_digest_sha256: ws_up_now
                .context_digest_sha256
                .clone()
                .unwrap_or_else(|| "b".repeat(64)),
            trigger_task_id: Some(t_up.task_id),
            trigger_item_id: Some(i_up.item_id),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-a".into()),
            commit_reason: taskflow_proto::CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(
                json!({ "summary": format!("deployed with {aead_secret} and {sk_secret}") }),
            ),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: ws_up_now.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
        },
    )
    .await
    .unwrap();
    repo.close().await;

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-SEC-DOWN",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-SEC-DOWN", WorkspaceStatus::Idle).await;

    client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-SEC-DOWN/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "up".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-SEC-UP".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: true,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        })
        .send()
        .await
        .unwrap();

    let preview: Value = client
        .post(format!(
            "{ctrl}/api/v1/workspaces/WS-SEC-DOWN/shared-context/preview"
        ))
        .bearer_auth(adm)
        .json(&PreviewWorkspaceSharedContextRequest::default())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(preview["total_redaction_hits"].as_u64().unwrap() >= 3);

    let api_disk = std::fs::read_to_string(
        scratch_root.join("workspaces/WS-SEC-DOWN/runtime/shared/workspaces/up/artifacts/api.md"),
    )
    .unwrap();
    let sum_disk = std::fs::read_to_string(
        scratch_root.join("workspaces/WS-SEC-DOWN/runtime/shared/workspaces/up/_summary.md"),
    )
    .unwrap();
    for secret in [aead_secret, sk_secret, gh_secret] {
        assert!(!api_disk.contains(secret), "api.md leaked secret!");
        assert!(!sum_disk.contains(secret), "_summary.md leaked secret!");
    }
    assert!(api_disk.contains("[REDACTED"));
    assert!(sum_disk.contains("[REDACTED"));

    // Orchestrator token least-privilege checks
    let rec: Value = client
        .get(format!(
            "{ctrl}/internal/v1/workspaces/WS-SEC-DOWN/recovery-context?node_id=node-a"
        ))
        .header("X-TaskFlow-Cluster-Token", cls)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        rec["resolved_shared_context"]["bundle_digest"].is_string(),
        "recovery-context must return resolved_shared_context for assigned node: {rec}"
    );
    let down_tok = rec["orchestrator_token"].as_str().unwrap().to_string();

    let r_self = client
        .get(format!(
            "{ctrl}/api/v1/workspaces/WS-SEC-DOWN/shared-context"
        ))
        .bearer_auth(&down_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(r_self.status().as_u16(), 200);

    let r_other_sc = client
        .get(format!("{ctrl}/api/v1/workspaces/WS-SEC-UP/shared-context"))
        .bearer_auth(&down_tok)
        .send()
        .await
        .unwrap();
    assert!(matches!(r_other_sc.status().as_u16(), 401 | 403));

    let r_other_file = client
        .get(format!(
            "{ctrl}/api/v1/workspaces/WS-SEC-UP/files/content?path=artifacts/api.md"
        ))
        .bearer_auth(&down_tok)
        .send()
        .await
        .unwrap();
    assert!(matches!(r_other_file.status().as_u16(), 401 | 403));

    shutdown_all(vec![agent_h, ctrl_h]).await;
}

#[tokio::test]
async fn t7_cross_node_migration_wipes_source_and_rebuilds_target() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t7";
    let cls = "cls-v213-t7";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, cls).await;
    let ws_a = dir.path().join("node-a-ws");
    let tmp_a = dir.path().join("node-a-tmp");
    let ws_b = dir.path().join("node-b-ws");
    let tmp_b = dir.path().join("node-b-tmp");
    let agent_a = start_agent("node-a", &ws_a, &tmp_a, &ctrl, cls).await;
    let agent_b = start_agent("node-b", &ws_b, &tmp_b, &ctrl, cls).await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl, adm, "node-a").await;
    wait_for_node(&client, &ctrl, adm, "node-b").await;

    let pack: SharedKnowledgePack = client
        .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
        .bearer_auth(adm)
        .json(&CreateSharedKnowledgePackRequest {
            slug: "mig-pack".into(),
            name: "Migration Pack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "contract.md".into(),
                title: "Contract".into(),
                content_markdown: "# Contract v1\n".into(),
            }],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-MIG",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-MIG", WorkspaceStatus::Idle).await;

    client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-MIG/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "mig".into(),
                source: SharedContextBindingSource::KnowledgePack {
                    pack_id: pack.pack_id.clone(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_revision: None,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        })
        .send()
        .await
        .unwrap();

    let src_file = tmp_a.join("workspaces/WS-MIG/runtime/shared/packs/mig/contract.md");
    assert_eq!(
        std::fs::read_to_string(&src_file).unwrap(),
        "# Contract v1\n"
    );

    let ord: MigrationOrder = client
        .post(format!("{ctrl}/api/v1/workspaces/WS-MIG/migrate"))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "v213 t7".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_migration_succeeded(&client, &ctrl, adm, &ord.order_id).await;

    // Source runtime/shared wiped after quiesce/GC
    let mut src_wiped = false;
    for _ in 0..80 {
        if !tmp_a.join("workspaces/WS-MIG/runtime/shared").exists() {
            src_wiped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(src_wiped, "source node-a runtime/shared must be wiped");

    // Target runtime/shared rebuilt & digest matched
    let dst_file = tmp_b.join("workspaces/WS-MIG/runtime/shared/packs/mig/contract.md");
    assert_eq!(
        std::fs::read_to_string(&dst_file).unwrap(),
        "# Contract v1\n"
    );
    let ws_after = get_workspace(&client, &ctrl, adm, "WS-MIG").await;
    assert_eq!(
        ws_after.shared_context_digest,
        ws_after.node_synced_shared_context_digest
    );

    // BuiltinGit repo contains zero runtime/shared files
    let bare = dir.path().join("git-repos/WS-MIG.git");
    if let Some(ref sha) = ws_after.head_commit_sha {
        let tree = git_cmd(&bare, &["ls-tree", "-r", "--name-only", sha], None);
        assert!(
            !tree.contains("runtime/shared"),
            "migration git tree leaked runtime/shared: {tree}"
        );
    }

    shutdown_all(vec![agent_b, agent_a, ctrl_h]).await;
}

#[tokio::test]
async fn t8_coexistence_with_resources_governance_anchor_budget_and_context_refresh() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t8";
    let cls = "cls-v213-t8";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, cls).await;
    let ws_root = dir.path().join("node-a-ws");
    let scratch_root = dir.path().join("node-a-tmp");
    let agent_h = start_agent("node-a", &ws_root, &scratch_root, &ctrl, cls).await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl, adm, "node-a").await;

    let up = create_ws(
        &client,
        &ctrl,
        adm,
        "WS-CO-UP",
        "core",
        None,
        vec![WorkspaceSeedFile {
            path: "artifacts/contract.md".into(),
            content: "# v1\n".into(),
        }],
    )
    .await;
    let pin_sha = up.head_commit_sha.clone().unwrap();
    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-CO-UP/context-export"))
        .bearer_auth(adm)
        .json(&UpdateWorkspaceContextExportRequest {
            enabled: true,
            visibility: WorkspaceExportVisibility::OwnerGroup,
            allowed_consumer_workspace_ids: vec![],
            export_globs: vec!["artifacts/**".into()],
            include_delivery_summary: false,
            summary_max_entries: 5,
        })
        .send()
        .await
        .unwrap();

    let pack: SharedKnowledgePack = client
        .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
        .bearer_auth(adm)
        .json(&CreateSharedKnowledgePackRequest {
            slug: "co-pack".into(),
            name: "Coexistence Pack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "terms.md".into(),
                title: "Terms".into(),
                content_markdown: "# Terms\n".into(),
            }],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let res_created: Value = client
        .post(format!("{ctrl}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("RES-CO".into()),
            name: "CO KV".into(),
            default_alias: "env".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::KvConfig {
                entries: std::collections::BTreeMap::from([("ENV".into(), "test".into())]),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let res_id = res_created["resource"]["resource_id"]
        .as_str()
        .unwrap()
        .to_string();

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-CO",
        "core",
        Some("node-a"),
        vec![WorkspaceSeedFile {
            path: "README.md".into(),
            content: "# WS-CO\n".into(),
        }],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-CO", WorkspaceStatus::Idle).await;

    // Bind resource + governance + pack + pinned upstream export
    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-CO/resources"))
        .bearer_auth(adm)
        .json(&json!({
            "bindings": [WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectResource {
                    resource_id: res_id,
                    alias_override: None,
                    env_aliases: std::collections::BTreeMap::new(),
                },
                read_only_notice: None,
            }]
        }))
        .send()
        .await
        .unwrap();
    client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-CO/governance/bindings"
        ))
        .bearer_auth(adm)
        .json(&json!({
            "bindings": [{
                "profile_id": "gov-core-engineering",
                "version_mode": "FOLLOW_LATEST",
                "enabled": true
            }]
        }))
        .send()
        .await
        .unwrap();
    client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-CO/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![
                WorkspaceSharedContextBindingInput {
                    alias: "terms".into(),
                    source: SharedContextBindingSource::KnowledgePack {
                        pack_id: pack.pack_id.clone(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_revision: None,
                    },
                    match_keywords: vec!["terms".into()],
                    sort_order: 0,
                    read_only_notice: None,
                },
                WorkspaceSharedContextBindingInput {
                    alias: "up".into(),
                    source: SharedContextBindingSource::WorkspaceExport {
                        source_workspace_id: "WS-CO-UP".into(),
                        version_mode: SharedVersionMode::PinnedCommit,
                        pinned_commit_sha: Some(pin_sha),
                        selected_paths: vec![],
                        include_delivery_summary: false,
                    },
                    match_keywords: vec!["contract".into()],
                    sort_order: 1,
                    read_only_notice: None,
                },
            ],
        })
        .send()
        .await
        .unwrap();

    // Advance upstream so pinned consumer gets lock-version drift hint
    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-CO-UP/files/content"))
        .bearer_auth(adm)
        .json(&PutWorkspaceFileContentRequest {
            path: "artifacts/contract.md".into(),
            content: "# v2\n".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("advance".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let ws_co = get_workspace(&client, &ctrl, adm, "WS-CO").await;
    assert!(ws_co.resource_bundle_digest.is_some());
    assert_eq!(
        ws_co.resource_bundle_digest,
        ws_co.node_synced_resource_digest
    );
    assert!(ws_co.shared_context_digest.is_some());
    assert_eq!(
        ws_co.shared_context_digest,
        ws_co.node_synced_shared_context_digest
    );

    let preview: Value = client
        .post(format!(
            "{ctrl}/api/v1/workspaces/WS-CO/context/refresh-preview"
        ))
        .bearer_auth(adm)
        .json(&json!({ "mode": "RULE" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let candidates = format!("{:?}", preview["workspace_file_candidates"]);
    let unassigned = format!("{:?}", preview["unassigned_docs"]);
    assert!(!candidates.contains("runtime/shared"));
    assert!(!unassigned.contains("runtime/shared"));
    let hints = preview["shared_context_hints"]
        .as_array()
        .expect("shared_context_hints must be present");
    assert!(
        hints
            .iter()
            .any(|h| h.as_str().unwrap_or("").contains("WS-CO-UP")),
        "expected lock-version drift hint in {hints:?}"
    );

    shutdown_all(vec![agent_h, ctrl_h]).await;
}
