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

async fn get_workspace_detail(
    client: &reqwest::Client,
    ctrl: &str,
    adm: &str,
    ws_id: &str,
) -> Value {
    let resp = client
        .get(format!("{ctrl}/api/v1/workspaces/{ws_id}"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert!(
        status.is_success(),
        "GET /api/v1/workspaces/{ws_id} failed {status}: {body}"
    );
    serde_json::from_str(&body).unwrap()
}

async fn get_workspace(client: &reqwest::Client, ctrl: &str, adm: &str, ws_id: &str) -> Workspace {
    let val = get_workspace_detail(client, ctrl, adm, ws_id).await;
    serde_json::from_value(val.get("workspace").cloned().unwrap_or(val)).unwrap()
}

async fn wait_for_ws_status(
    client: &reqwest::Client,
    ctrl: &str,
    adm: &str,
    ws_id: &str,
    target: WorkspaceStatus,
) -> Workspace {
    let mut last_ws: Option<Workspace> = None;
    let mut last_inflight_orders: Vec<(String, MigrationPhase)> = Vec::new();
    for _ in 0..200 {
        let val = get_workspace_detail(client, ctrl, adm, ws_id).await;
        let ws: Workspace =
            serde_json::from_value(val.get("workspace").cloned().unwrap_or_else(|| val.clone()))
                .unwrap();
        let migrations: Vec<MigrationOrder> = val
            .get("migrations")
            .cloned()
            .map(|v| serde_json::from_value(v).unwrap_or_default())
            .unwrap_or_default();
        let inflight_orders: Vec<(String, MigrationPhase)> = migrations
            .into_iter()
            .filter(|ord| {
                matches!(
                    ord.phase,
                    MigrationPhase::PreFetching
                        | MigrationPhase::QuiescingSource
                        | MigrationPhase::ActivatingTarget
                )
            })
            .map(|ord| (ord.order_id, ord.phase))
            .collect();
        let synced_ready = !(target == WorkspaceStatus::Idle
            && ws.assigned_node_id.is_some()
            && ws.head_commit_sha.is_some()
            && ws.node_synced_commit_sha.is_none());
        let dispatch_settled = !(target == WorkspaceStatus::Idle
            && ws.assigned_node_id.is_some()
            && !inflight_orders.is_empty());
        if ws.status == target && !ws.activating && synced_ready && dispatch_settled {
            return ws;
        }
        last_ws = Some(ws);
        last_inflight_orders = inflight_orders;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "workspace {ws_id} did not reach status {target:?} (non-activating, synced, settled); last_ws={last_ws:?}, inflight_orders={last_inflight_orders:?}"
    );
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
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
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
            origin_metadata: None,
            auto_attach_rules: None,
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
            origin_metadata: None,
            auto_attach_rules: None,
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
            origin_metadata: None,
            auto_attach_rules: None,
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
            origin_metadata: None,
            auto_attach_rules: None,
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
                origin_metadata: None,
                auto_attach_rules: None,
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
            exclude_globs: vec![],
            include_delivery_summary: false,
            summary_max_entries: 5,
            data_repo_exports: vec![],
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
            origin_metadata: None,
            auto_attach_rules: None,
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
    assert!(
        std::fs::read_to_string(&shared_idx)
            .unwrap()
            .contains("guide.md")
    );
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
            exclude_globs: vec![],
            include_delivery_summary: false,
            summary_max_entries: 5,
            data_repo_exports: vec![],
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(exp_resp.policy.export_revision, 1);
    assert!(
        exp_resp.policy.last_content_digest.is_some(),
        "enabling export policy must immediately seed baseline last_content_digest"
    );
    let baseline_digest = exp_resp.policy.last_content_digest.clone().unwrap();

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
    let mut initial_digests = std::collections::BTreeMap::new();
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
        let ws_bound = get_workspace(&client, &ctrl, adm, ws_id).await;
        assert!(ws_bound.shared_context_digest.is_some());
        assert_eq!(
            ws_bound.shared_context_digest,
            ws_bound.node_synced_shared_context_digest
        );
        initial_digests.insert(ws_id, ws_bound.shared_context_digest.unwrap());
    }

    // The VERY FIRST unrelated file edit after enabling export must NOT bump export_revision
    // or trigger any consumer digest change / push (baseline digest already seeded on PUT).
    let r_unrel = client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP4/files/content"))
        .bearer_auth(adm)
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/notes.md".into(),
            content: "# Notes v2\n".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("first unrelated edit".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap();
    let unrel_st = r_unrel.status();
    let unrel_body = r_unrel.text().await.unwrap();
    assert!(
        unrel_st.is_success(),
        "unrelated PUT docs/notes.md failed {unrel_st}: {unrel_body}"
    );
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
    assert_eq!(exp_after_unrel["export_revision"].as_i64().unwrap(), 1);
    assert_eq!(
        exp_after_unrel["last_content_digest"].as_str(),
        Some(baseline_digest.as_str())
    );
    for ws_id in ["WS-IDLE4", "WS-ACT4"] {
        let ws_after = get_workspace(&client, &ctrl, adm, ws_id).await;
        assert_eq!(
            ws_after.shared_context_digest.as_deref(),
            Some(initial_digests[ws_id].as_str()),
            "unrelated upstream edit must not change {ws_id} shared_context_digest"
        );
        assert_eq!(
            ws_after.node_synced_shared_context_digest.as_deref(),
            Some(initial_digests[ws_id].as_str()),
            "unrelated upstream edit must not push to {ws_id}"
        );
    }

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
            origin_metadata: None,
            auto_attach_rules: None,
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
                exclude_globs: vec![],
                include_delivery_summary: false,
                summary_max_entries: 5,
                data_repo_exports: vec![],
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
    assert!(!bind_b.pending_sync);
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
            exclude_globs: vec![],
            include_delivery_summary: true,
            summary_max_entries: 5,
            data_repo_exports: vec![],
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
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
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

    let bind_t6: PutWorkspaceSharedContextBindingsResponse = client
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
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!bind_t6.pending_sync);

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
    assert!(preview["total_redaction_hits"].as_u64().unwrap() >= 2);

    let api_disk = std::fs::read_to_string(
        scratch_root.join("workspaces/WS-SEC-DOWN/runtime/shared/workspaces/up/artifacts/api.md"),
    )
    .unwrap();
    let sum_disk = std::fs::read_to_string(
        scratch_root.join("workspaces/WS-SEC-DOWN/runtime/shared/workspaces/up/_summary.md"),
    )
    .unwrap();
    assert!(
        !api_disk.contains(aead_secret),
        "api.md leaked aead secret!"
    );
    assert!(
        !sum_disk.contains(aead_secret),
        "_summary.md leaked aead secret!"
    );
    assert!(
        api_disk.contains(sk_secret) && api_disk.contains(gh_secret),
        "api.md must preserve non-managed text verbatim: {api_disk}"
    );
    assert!(
        sum_disk.contains(sk_secret),
        "_summary.md must preserve non-managed text verbatim: {sum_disk}"
    );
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
            origin_metadata: None,
            auto_attach_rules: None,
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

    let put_resp = client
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
    let put_status = put_resp.status();
    let put_body = put_resp.text().await.unwrap();
    assert!(
        put_status.is_success(),
        "PUT shared-context bindings for WS-MIG failed {put_status}: {put_body}"
    );
    let put_parsed: PutWorkspaceSharedContextBindingsResponse =
        serde_json::from_str(&put_body).unwrap();
    assert!(
        !put_parsed.pending_sync,
        "WS-MIG shared context binding should sync immediately when settled: {put_body}"
    );

    let src_file = tmp_a.join("workspaces/WS-MIG/runtime/shared/packs/mig/contract.md");
    assert_eq!(
        std::fs::read_to_string(&src_file).unwrap(),
        "# Contract v1\n"
    );

    let mig_resp = client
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
        .unwrap();
    let mig_status = mig_resp.status();
    let mig_body = mig_resp.text().await.unwrap();
    assert!(
        mig_status.is_success(),
        "POST /api/v1/workspaces/WS-MIG/migrate failed {mig_status}: {mig_body}"
    );
    let ord: MigrationOrder = serde_json::from_str(&mig_body).unwrap();
    wait_migration_succeeded(&client, &ctrl, adm, &ord.order_id).await;

    // Source runtime/shared wiped after quiesce/GC
    let mut src_wiped = false;
    for _ in 0..150 {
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
            exclude_globs: vec![],
            include_delivery_summary: false,
            summary_max_entries: 5,
            data_repo_exports: vec![],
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
            origin_metadata: None,
            auto_attach_rules: None,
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

fn commit_single_artifact_in_bare_repo(
    bare_repo: &Path,
    branch: &str,
    filename: &str,
    content: &str,
) -> String {
    let parent_sha = git_cmd(
        bare_repo,
        &["rev-parse", &format!("refs/heads/{branch}")],
        None,
    );
    let blob_oid = git_cmd(
        bare_repo,
        &["hash-object", "-w", "--stdin"],
        Some(content.as_bytes()),
    );
    let artifacts_tree = git_cmd(
        bare_repo,
        &["mktree"],
        Some(format!("100644 blob {blob_oid}\t{filename}\n").as_bytes()),
    );
    let root_tree = git_cmd(
        bare_repo,
        &["mktree"],
        Some(format!("040000 tree {artifacts_tree}\tartifacts\n").as_bytes()),
    );
    let commit_sha = git_cmd(
        bare_repo,
        &[
            "commit-tree",
            &root_tree,
            "-p",
            &parent_sha,
            "-m",
            "update artifact for state-commit test",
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

#[tokio::test]
async fn t9_state_commit_idle_suspend_and_periodic_safepoint_trigger_downstream_sync() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t9";
    let cls = "cls-v213-t9";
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
        "WS-UP-SC",
        "core",
        Some("node-a"),
        vec![WorkspaceSeedFile {
            path: "artifacts/spec.md".into(),
            content: "# Spec v1\n".into(),
        }],
    )
    .await;
    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-DN-SC",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-UP-SC", WorkspaceStatus::Idle).await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-DN-SC", WorkspaceStatus::Idle).await;

    let exp_r = client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP-SC/context-export"))
        .bearer_auth(adm)
        .json(&UpdateWorkspaceContextExportRequest {
            enabled: true,
            visibility: WorkspaceExportVisibility::OwnerGroup,
            allowed_consumer_workspace_ids: vec![],
            export_globs: vec!["artifacts/**".into()],
            exclude_globs: vec![],
            include_delivery_summary: false,
            summary_max_entries: 5,
            data_repo_exports: vec![],
        })
        .send()
        .await
        .unwrap();
    assert!(exp_r.status().is_success());

    let bind_r = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-DN-SC/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![WorkspaceSharedContextBindingInput {
                alias: "up".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-UP-SC".into(),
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
    assert!(bind_r.status().is_success());

    let dn_doc =
        scratch_root.join("workspaces/WS-DN-SC/runtime/shared/workspaces/up/artifacts/spec.md");
    assert_eq!(std::fs::read_to_string(&dn_doc).unwrap(), "# Spec v1\n");

    let bare_repo = dir.path().join("git-repos/WS-UP-SC.git");
    for (reason, expected_content) in [
        (taskflow_proto::CommitReason::IdleSuspend, "# Spec v2\n"),
        (
            taskflow_proto::CommitReason::PeriodicSafepoint,
            "# Spec v3\n",
        ),
    ] {
        let new_sha =
            commit_single_artifact_in_bare_repo(&bare_repo, "master", "spec.md", expected_content);
        let ws_up = get_workspace(&client, &ctrl, adm, "WS-UP-SC").await;
        let commit_req = taskflow_proto::CommitWorkspaceStateRequest {
            epoch: ws_up.current_epoch,
            context_revision: ws_up.context_revision + 1,
            instance_token: ws_up.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: new_sha,
            context_digest_sha256: ws_up
                .context_digest_sha256
                .clone()
                .unwrap_or_else(|| "b".repeat(64)),
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-a".into()),
            commit_reason: reason,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: ws_up.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        };
        let r = client
            .post(format!("{ctrl}/internal/v1/workspaces/WS-UP-SC/states"))
            .header("X-TaskFlow-Cluster-Token", cls)
            .json(&commit_req)
            .send()
            .await
            .unwrap();
        let st = r.status();
        let body = r.text().await.unwrap();
        assert!(
            st.is_success(),
            "STATE_COMMIT ({reason:?}) failed {st}: {body}"
        );

        let mut updated = false;
        for _ in 0..80 {
            if std::fs::read_to_string(&dn_doc).ok().as_deref() == Some(expected_content) {
                updated = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            updated,
            "downstream WS-DN-SC did not sync after {reason:?} STATE_COMMIT"
        );
    }

    shutdown_all(vec![agent_h, ctrl_h]).await;
}

#[tokio::test]
async fn t10_pinned_commit_validation_and_concurrent_sync_digest_preservation() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t10";
    let cls = "cls-v213-t10";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, cls).await;
    let ws_root = dir.path().join("node-a-ws");
    let scratch_root = dir.path().join("node-a-tmp");
    let agent_h = start_agent("node-a", &ws_root, &scratch_root, &ctrl, cls).await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl, adm, "node-a").await;

    let ws_up = create_ws(
        &client,
        &ctrl,
        adm,
        "WS-UP-PIN",
        "core",
        None,
        vec![WorkspaceSeedFile {
            path: "artifacts/a.md".into(),
            content: "V1\n".into(),
        }],
    )
    .await;
    let sha_v1 = ws_up.head_commit_sha.clone().unwrap();
    assert_eq!(sha_v1.len(), 40);

    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP-PIN/context-export"))
        .bearer_auth(adm)
        .json(&UpdateWorkspaceContextExportRequest {
            enabled: true,
            visibility: WorkspaceExportVisibility::OwnerGroup,
            allowed_consumer_workspace_ids: vec![],
            export_globs: vec!["artifacts/**".into()],
            exclude_globs: vec![],
            include_delivery_summary: false,
            summary_max_entries: 5,
            data_repo_exports: vec![],
        })
        .send()
        .await
        .unwrap();

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-DN-PIN",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-DN-PIN", WorkspaceStatus::Idle).await;

    let make_bind_req = |sha: String| PutWorkspaceSharedContextBindingsRequest {
        bindings: vec![WorkspaceSharedContextBindingInput {
            alias: "pin".into(),
            source: SharedContextBindingSource::WorkspaceExport {
                source_workspace_id: "WS-UP-PIN".into(),
                version_mode: SharedVersionMode::PinnedCommit,
                pinned_commit_sha: Some(sha),
                selected_paths: vec![],
                include_delivery_summary: false,
            },
            match_keywords: vec![],
            sort_order: 0,
            read_only_notice: None,
        }],
    };

    // Short 7-char SHA and 64-char SHA must be rejected with 400.
    let r_short = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-DN-PIN/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&make_bind_req(sha_v1[..7].to_string()))
        .send()
        .await
        .unwrap();
    assert_eq!(r_short.status().as_u16(), 400);

    let r_long = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-DN-PIN/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&make_bind_req("a".repeat(64)))
        .send()
        .await
        .unwrap();
    assert_eq!(r_long.status().as_u16(), 400);

    // Nonexistent 40-char commit SHA must be rejected with 404.
    let r_missing = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-DN-PIN/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&make_bind_req("f".repeat(40)))
        .send()
        .await
        .unwrap();
    assert_eq!(r_missing.status().as_u16(), 404);

    // Valid 40-char commit SHA succeeds and exposes full 40-char resolved_version.
    let r_ok = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-DN-PIN/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&make_bind_req(sha_v1.clone()))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ok.status().as_u16(), 200);
    let view: WorkspaceSharedContextView = client
        .get(format!("{ctrl}/api/v1/workspaces/WS-DN-PIN/shared-context"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        view.bindings[0].resolved_version.as_deref(),
        Some(sha_v1.as_str())
    );
    let d1 = view.shared_context_digest.clone().unwrap();

    // Hold WS-DN-PIN ACTIVE so heartbeat does not auto-push over our simulated concurrent desired digest.
    let task: WorkTask = client
        .post(format!("{ctrl}/api/v1/workspaces/WS-DN-PIN/tasks"))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            name: "Hold active for F-01".into(),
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
            "{ctrl}/api/v1/workspaces/WS-DN-PIN/tasks/{}/items",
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
        .post(format!("{ctrl}/api/v1/workspaces/WS-DN-PIN/actions"))
        .bearer_auth(adm)
        .json(&json!({ "action": "START" }))
        .send()
        .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-DN-PIN", WorkspaceStatus::Active).await;

    // Simulate concurrent desired digest D2 written while force=true sync pushes D1.
    let repo = taskflow_storage::TaskFlowRepo::connect(&format!(
        "sqlite://{}",
        toml_path(&dir.path().join("control.db"))
    ))
    .await
    .unwrap();
    repo.set_workspace_shared_context_digest("WS-DN-PIN", Some("concurrent_d2_digest"))
        .await
        .unwrap();
    repo.close().await;

    let sync_r = client
        .post(format!(
            "{ctrl}/api/v1/workspaces/WS-DN-PIN/shared-context/sync"
        ))
        .bearer_auth(adm)
        .json(&SyncWorkspaceSharedContextHttpRequest { force: true })
        .send()
        .await
        .unwrap();
    assert!(sync_r.status().is_success());
    let sync_body: Value = sync_r.json().await.unwrap();
    assert_eq!(
        sync_body["synced_shared_context_digest"].as_str(),
        Some(d1.as_str())
    );

    let after: WorkspaceSharedContextView = client
        .get(format!("{ctrl}/api/v1/workspaces/WS-DN-PIN/shared-context"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        after.shared_context_digest.as_deref(),
        Some("concurrent_d2_digest"),
        "sync RPC must not clobber concurrent desired shared_context_digest"
    );
    assert_eq!(
        after.node_synced_shared_context_digest.as_deref(),
        Some(d1.as_str())
    );
    assert!(after.pending_sync);

    shutdown_all(vec![agent_h, ctrl_h]).await;
}

#[tokio::test]
async fn t11_oversized_recompute_guard_and_upstream_delete_cleans_consumer_files() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-v213-t11";
    let cls = "cls-v213-t11";
    let (ctrl_h, ctrl) = start_control(dir.path(), adm, cls).await;
    let ws_root = dir.path().join("node-a-ws");
    let scratch_root = dir.path().join("node-a-tmp");
    let agent_h = start_agent("node-a", &ws_root, &scratch_root, &ctrl, cls).await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl, adm, "node-a").await;

    // Part 1 (F-05): Create 3 packs totaling ~990 KiB (<= 1 MiB), bind to WS-F05,
    // then expand pack 3 so combined size exceeds 1 MiB (> 1_048_576 bytes).
    let make_entries = |count: usize, size: usize, fill: &str| -> Vec<SharedKnowledgeEntryInput> {
        (0..count)
            .map(|i| SharedKnowledgeEntryInput {
                path: format!("doc-{i}.md"),
                title: format!("Doc {i}"),
                content_markdown: fill.repeat(size),
            })
            .collect()
    };
    let mut pack_ids = Vec::new();
    for (idx, fill) in ["a", "b", "c"].iter().enumerate() {
        let p: SharedKnowledgePack = client
            .post(format!("{ctrl}/api/v1/shared-knowledge/packs"))
            .bearer_auth(adm)
            .json(&CreateSharedKnowledgePackRequest {
                slug: format!("size-pack-{idx}"),
                name: format!("Size Pack {idx}"),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: KnowledgeVisibility::AllWorkspaces,
                allowed_workspace_ids: vec![],
                entries: make_entries(3, 110_000, fill),
                origin_metadata: None,
                auto_attach_rules: None,
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        pack_ids.push(p.pack_id);
    }

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-F05",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-F05", WorkspaceStatus::Idle).await;

    let bind_f05: PutWorkspaceSharedContextBindingsResponse = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-F05/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: pack_ids
                .iter()
                .enumerate()
                .map(|(i, pid)| WorkspaceSharedContextBindingInput {
                    alias: format!("p{i}"),
                    source: SharedContextBindingSource::KnowledgePack {
                        pack_id: pid.clone(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_revision: None,
                    },
                    match_keywords: vec![],
                    sort_order: i as i32,
                    read_only_notice: None,
                })
                .collect(),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let valid_digest = bind_f05.shared_context_digest.clone().unwrap();
    assert_eq!(
        bind_f05.node_synced_shared_context_digest.as_deref(),
        Some(valid_digest.as_str())
    );

    let upd_r = client
        .put(format!(
            "{ctrl}/api/v1/shared-knowledge/packs/{}",
            pack_ids[2]
        ))
        .bearer_auth(adm)
        .json(&UpdateSharedKnowledgePackRequest {
            entries: Some(make_entries(4, 115_000, "z")),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(upd_r.status().as_u16(), 200);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let f05_after: WorkspaceSharedContextView = client
        .get(format!("{ctrl}/api/v1/workspaces/WS-F05/shared-context"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // v2.21 Phase 1: Per-binding quota isolation keeps healthy bindings p0/p1 synced
    // while isolating oversized p2 (QUOTA_ISOLATED) instead of stalling the whole workspace.
    assert_ne!(
        f05_after.shared_context_digest.as_deref(),
        Some(valid_digest.as_str()),
        "quota isolation updates bundle digest to healthy siblings + QUOTA_ISOLATED marker"
    );
    assert_eq!(
        f05_after.shared_context_digest,
        f05_after.node_synced_shared_context_digest
    );
    assert!(!f05_after.pending_sync);
    let p0_st = f05_after.bindings.iter().find(|b| b.alias == "p0").unwrap();
    let p1_st = f05_after.bindings.iter().find(|b| b.alias == "p1").unwrap();
    let p2_st = f05_after.bindings.iter().find(|b| b.alias == "p2").unwrap();
    assert_eq!(
        p0_st.sync_health,
        taskflow_proto::SharedBindingSyncHealth::Ok
    );
    assert_eq!(
        p1_st.sync_health,
        taskflow_proto::SharedBindingSyncHealth::Ok
    );
    assert_eq!(
        p2_st.sync_health,
        taskflow_proto::SharedBindingSyncHealth::QuotaIsolated
    );
    assert_eq!(p2_st.file_count, 0);
    assert!(
        p2_st
            .quota_detail
            .as_deref()
            .unwrap_or("")
            .contains("QUOTA_ISOLATED")
    );
    assert!(f05_after.index_markdown.contains("QUOTA_ISOLATED"));

    // Part 2 (F-06): Deleting an upstream exported workspace must recompute consumers
    // and purge stale files under runtime/shared/workspaces/<alias>/.
    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-UP-DEL",
        "core",
        None,
        vec![WorkspaceSeedFile {
            path: "artifacts/contract.md".into(),
            content: "# Contract\n".into(),
        }],
    )
    .await;
    client
        .put(format!("{ctrl}/api/v1/workspaces/WS-UP-DEL/context-export"))
        .bearer_auth(adm)
        .json(&UpdateWorkspaceContextExportRequest {
            enabled: true,
            visibility: WorkspaceExportVisibility::OwnerGroup,
            allowed_consumer_workspace_ids: vec![],
            export_globs: vec!["artifacts/**".into()],
            exclude_globs: vec![],
            include_delivery_summary: false,
            summary_max_entries: 5,
            data_repo_exports: vec![],
        })
        .send()
        .await
        .unwrap();

    create_ws(
        &client,
        &ctrl,
        adm,
        "WS-DN-DEL",
        "core",
        Some("node-a"),
        vec![],
    )
    .await;
    wait_for_ws_status(&client, &ctrl, adm, "WS-DN-DEL", WorkspaceStatus::Idle).await;

    let bind_del: PutWorkspaceSharedContextBindingsResponse = client
        .put(format!(
            "{ctrl}/api/v1/workspaces/WS-DN-DEL/shared-context/bindings"
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceSharedContextBindingsRequest {
            bindings: vec![
                WorkspaceSharedContextBindingInput {
                    alias: "up".into(),
                    source: SharedContextBindingSource::WorkspaceExport {
                        source_workspace_id: "WS-UP-DEL".into(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_commit_sha: None,
                        selected_paths: vec![],
                        include_delivery_summary: false,
                    },
                    match_keywords: vec![],
                    sort_order: 0,
                    read_only_notice: None,
                },
                WorkspaceSharedContextBindingInput {
                    alias: "pack1".into(),
                    source: SharedContextBindingSource::KnowledgePack {
                        pack_id: pack_ids[0].clone(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_revision: None,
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
    let digest_before = bind_del.shared_context_digest.clone().unwrap();
    let up_dir = scratch_root.join("workspaces/WS-DN-DEL/runtime/shared/workspaces/up");
    let up_file = up_dir.join("artifacts/contract.md");
    let pack1_dir = scratch_root.join("workspaces/WS-DN-DEL/runtime/shared/packs/pack1");
    assert!(up_file.exists(), "upstream file should be materialized");
    assert!(pack1_dir.exists(), "pack1 dir should be materialized");

    let del_r = client
        .delete(format!("{ctrl}/api/v1/workspaces/WS-UP-DEL"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert_eq!(del_r.status().as_u16(), 204);

    assert!(
        !up_dir.exists(),
        "deleted upstream workspace directory should be purged from consumer disk"
    );
    assert!(
        pack1_dir.exists(),
        "unrelated pack directory must remain intact on consumer disk"
    );
    let del_view: WorkspaceSharedContextView = client
        .get(format!("{ctrl}/api/v1/workspaces/WS-DN-DEL/shared-context"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!del_view.pending_sync);
    assert_eq!(
        del_view.shared_context_digest,
        del_view.node_synced_shared_context_digest
    );
    assert_ne!(
        del_view.shared_context_digest.as_deref(),
        Some(digest_before.as_str())
    );
    let up_status = del_view
        .bindings
        .iter()
        .find(|b| b.alias == "up")
        .expect("up binding status present");
    assert!(!up_status.authorized);
    assert_eq!(up_status.source_label, "ws:missing");
    assert_eq!(up_status.file_count, 0);

    shutdown_all(vec![agent_h, ctrl_h]).await;
}
