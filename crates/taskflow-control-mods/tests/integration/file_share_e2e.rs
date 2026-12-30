use chrono::{Duration as ChronoDuration, Utc};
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
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    CreateWorkspaceFileShareResponse, CreateWorkspaceRequest, GitRepoSource,
    InteractionTimeoutPolicy, ListWorkspaceFileSharesResponse, NodeAdminStatus, NodeHealthStatus,
    ProcessDataStoreConfig, TaskPriority, WorkerNodeView, Workspace, WorkspaceDetailResponse,
    WorkspaceFileContentResponse, WorkspaceFileScope, WorkspaceFileShareSummary,
    WorkspaceRetentionPolicy, WorkspaceStatus,
};
use taskflow_storage::{StorageFactory, TaskFlowRepo};
use tempfile::TempDir;

fn toml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn no_proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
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
    admin_token: &str,
    cluster_token: &str,
) -> (ApplicationHandle, String, String) {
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
name = "taskflow-control-file-share-e2e"

[initiators.storage]
enabled = true
[initiators.storage.config]
database_url = "{db_url}"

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
grace_period_secs = 10
"#,
        toml_path(&git_dir),
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-file-share-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-file-share-e2e");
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
        .unwrap()
}

fn init_bare_data_repo(root: &Path, name: &str, filename: &str, content: &str) -> String {
    let bare = root.join(format!("{name}.git"));
    let seed = root.join(format!("{name}-seed"));
    std::fs::create_dir_all(&bare).unwrap();
    std::fs::create_dir_all(&seed).unwrap();
    run_git_sync(&bare, &["init", "--bare"]);
    run_git_sync(&seed, &["init", "-b", "master"]);
    run_git_sync(&seed, &["config", "user.name", "Test"]);
    run_git_sync(&seed, &["config", "user.email", "test@example.com"]);
    run_git_sync(&seed, &["config", "core.autocrlf", "false"]);
    let full = seed.join(filename);
    if let Some(parent) = full.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&full, content).unwrap();
    run_git_sync(&seed, &["add", "."]);
    run_git_sync(&seed, &["commit", "-m", "init data repo"]);
    let bare_url = format!("file://{}", toml_path(&bare));
    run_git_sync(&seed, &["remote", "add", "origin", &bare_url]);
    run_git_sync(&seed, &["push", "-u", "origin", "master"]);
    bare_url
}

async fn wait_node_online(client: &reqwest::Client, ctrl: &str, admin: &str, node_id: &str) {
    for _ in 0..150 {
        if let Ok(resp) = client
            .get(format!("{ctrl}/api/v1/nodes"))
            .bearer_auth(admin)
            .send()
            .await
            && resp.status().is_success()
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
    panic!("node {node_id} did not become HEALTHY with tunnel connected in time");
}

#[tokio::test]
async fn e2e_single_file_temporary_share_raw_delivery_security_and_lifecycle() {
    let tmp = TempDir::new().unwrap();
    let admin = "adm-share-secret";
    let cluster = "cls-share-secret";
    let (ctrl_handle, ctrl_url, db_url) = start_control(tmp.path(), admin, cluster).await;
    let client = no_proxy_client();

    let agent_ws_root = tmp.path().join("agent-ws");
    let agent_scratch = tmp.path().join("agent-scratch");
    std::fs::create_dir_all(&agent_ws_root).unwrap();
    std::fs::create_dir_all(&agent_scratch).unwrap();
    let repo1_url =
        init_bare_data_repo(tmp.path(), "alpha-data", "sub/data.txt", "data-repo-raw-v1");
    let repo2_url = init_bare_data_repo(tmp.path(), "beta-data", "notes.md", "beta-raw");

    let agent_handle = start_agent(
        "node-share-1",
        &agent_ws_root,
        &agent_scratch,
        &ctrl_url,
        cluster,
    )
    .await;
    wait_node_online(&client, &ctrl_url, admin, "node-share-1").await;

    // Create workspace A (with multi-repo data store) and workspace B (for cross-ws isolation).
    let pds_cfg: ProcessDataStoreConfig = serde_json::from_value(json!({
        "enabled": true,
        "layout_mode": "MULTI_SUBDIR",
        "repos": [
            {
                "repo_id": "alpha",
                "git_repo_url": repo1_url,
                "base_ref": "master",
                "mount_path": "alpha",
                "sync_policy": "AUTO_COMMIT_PUSH"
            },
            {
                "repo_id": "beta",
                "git_repo_url": repo2_url,
                "base_ref": "master",
                "mount_path": "beta",
                "sync_policy": "READ_ONLY_PULL"
            }
        ]
    }))
    .unwrap();
    let ws_a: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin)
        .json(&CreateWorkspaceRequest {
            workspace_id: None,
            name: "Share Alpha".into(),
            owner_group: "default".into(),
            common_goal: "test single-file share".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 1024,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: Some("node-share-1".into()),
            work_dir: None,
            seed_files: vec![],
            process_data_store: Some(pds_cfg),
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
        .json()
        .await
        .unwrap();

    let ws_b: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(admin)
        .json(&CreateWorkspaceRequest {
            workspace_id: None,
            name: "Share Beta".into(),
            owner_group: "default".into(),
            common_goal: "cross workspace isolation".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 1024,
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
        .json()
        .await
        .unwrap();

    let data_file_path = agent_ws_root
        .join(".workdata")
        .join(&ws_a.work_dir)
        .join("alpha/sub/data.txt");

    // Wait for initial create-time migration (ws_a -> node-share-1) to settle before mutating files.
    let mut ready = false;
    let mut last_status = None;
    let mut last_activating = None;
    let mut last_active_data_dir = None;
    for _ in 0..120 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}",
                ws_a.workspace_id
            ))
            .bearer_auth(admin)
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let detail: WorkspaceDetailResponse = resp.json().await.unwrap();
            last_status = Some(detail.workspace.status);
            last_activating = Some(detail.workspace.activating);
            last_active_data_dir = detail.workspace.active_data_dir.clone();
            if detail.workspace.status == WorkspaceStatus::Idle
                && !detail.workspace.activating
                && data_file_path.exists()
            {
                ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        ready,
        "ws_a did not finish initial migration in time: status={last_status:?}, activating={last_activating:?}, active_data_dir={last_active_data_dir:?}, data_file_exists={}, path={}",
        data_file_path.exists(),
        data_file_path.display()
    );

    let raw_md = "# Raw Share\n\nDirect content only.";
    let raw_html =
        "<!doctype html><html><body><script>alert('xss')</script><h1>Hi</h1></body></html>";
    let png_bytes: Vec<u8> = vec![
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52,
    ];
    let png_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &png_bytes);

    // Seed committed files via BuiltinGit batch endpoint.
    let batch_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/batch",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .json(&json!({
            "upserts": [
                { "path": "docs/guide.md", "content": raw_md },
                { "path": "pages/demo.html", "content": raw_html },
                { "path": "docs/说明文档.md", "content": "中文内容直出" }
            ],
            "auto_dispatch": true
        }))
        .send()
        .await
        .unwrap();
    let batch_status = batch_resp.status();
    let batch_text = batch_resp.text().await.unwrap();
    assert!(
        batch_status.is_success(),
        "batch seed failed: {batch_status}: {batch_text}"
    );

    // Wait until agent directory syncs the committed workspace files.
    let ws_a_dir = agent_ws_root.join("workspaces").join(&ws_a.work_dir);
    for _ in 0..40 {
        if ws_a_dir.join("docs/guide.md").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        ws_a_dir.join("docs/guide.md").exists(),
        "expected synced workspace file at {}",
        ws_a_dir.join("docs/guide.md").display()
    );
    std::fs::create_dir_all(ws_a_dir.join("assets")).unwrap();
    std::fs::write(ws_a_dir.join("assets/pixel.png"), &png_bytes).unwrap();
    // Overwrite live copy of docs/guide.md without committing to verify live-first auto mode.
    std::fs::write(
        ws_a_dir.join("docs/guide.md"),
        "# Raw Share Live\n\nLive edit.",
    )
    .unwrap();
    assert!(!png_b64.is_empty());

    // 1. Admin auth required on management endpoints.
    assert_eq!(
        client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/files/shares",
                ws_a.workspace_id
            ))
            .json(&json!({"path": "docs/guide.md"}))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/files/shares",
                ws_a.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .delete(format!(
                "{ctrl_url}/api/v1/workspaces/{}/files/shares/FSH-000",
                ws_a.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );

    // 2. Reject invalid/blocked paths, directories, missing files, invalid TTL.
    for bad_path in [
        "../secret.txt",
        ".git/HEAD",
        ".taskflow/runtime/resources.json",
        ".taskflow/runtime_state.json",
        "docs",
        "docs/missing.md",
    ] {
        let st = client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/files/shares",
                ws_a.workspace_id
            ))
            .bearer_auth(admin)
            .json(&json!({"path": bad_path}))
            .send()
            .await
            .unwrap()
            .status();
        assert!(
            matches!(
                st,
                reqwest::StatusCode::BAD_REQUEST | reqwest::StatusCode::NOT_FOUND
            ),
            "bad_path={bad_path} expected 400/404 got {st}"
        );
    }
    assert_eq!(
        client
            .post(format!(
                "{ctrl_url}/api/v1/workspaces/{}/files/shares",
                ws_a.workspace_id
            ))
            .bearer_auth(admin)
            .json(&json!({"path": "docs/guide.md", "ttl_secs": 10}))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::BAD_REQUEST
    );

    // 3. Create shares for Markdown (git snapshot), Markdown (live auto), HTML, PNG, UTF-8 name.
    let md_git_share: CreateWorkspaceFileShareResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .json(&json!({"path": "docs/guide.md", "source": "git"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let md_live_share: CreateWorkspaceFileShareResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .json(&json!({"path": "docs/guide.md", "source": "auto"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let html_share: CreateWorkspaceFileShareResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .json(&json!({"path": "pages/demo.html"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let png_share: CreateWorkspaceFileShareResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .json(&json!({"path": "assets/pixel.png", "source": "live"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let zh_share: CreateWorkspaceFileShareResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .json(&json!({"path": "docs/说明文档.md", "source": "git"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Verify public raw access (NO Authorization header) returns raw bytes & strict headers.
    let md_git_resp = client.get(&md_git_share.share_url).send().await.unwrap();
    assert_eq!(md_git_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        md_git_resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap(),
        "text/markdown; charset=utf-8"
    );
    assert_eq!(
        md_git_resp
            .headers()
            .get("content-disposition")
            .unwrap()
            .to_str()
            .unwrap(),
        "inline; filename=\"guide.md\""
    );
    assert_eq!(
        md_git_resp.headers().get("x-content-type-options").unwrap(),
        "nosniff"
    );
    assert_eq!(
        md_git_resp.headers().get("referrer-policy").unwrap(),
        "no-referrer"
    );
    assert_eq!(
        md_git_resp.headers().get("cache-control").unwrap(),
        "no-store"
    );
    assert_eq!(
        md_git_resp.headers().get("x-robots-tag").unwrap(),
        "noindex, nofollow"
    );
    assert_eq!(md_git_resp.text().await.unwrap(), raw_md);

    // Query ?path=... cannot hijack another file; ?download=1 forces attachment.
    let md_dl_resp = client
        .get(format!(
            "{}?download=1&path=pages/demo.html",
            md_live_share.share_url
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(md_dl_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        md_dl_resp
            .headers()
            .get("content-disposition")
            .unwrap()
            .to_str()
            .unwrap(),
        "attachment; filename=\"guide.md\""
    );
    assert_eq!(
        md_dl_resp.text().await.unwrap(),
        "# Raw Share Live\n\nLive edit."
    );

    // HTML returns exact raw bytes with strict scriptless sandbox CSP.
    let html_resp = client.get(&html_share.share_url).send().await.unwrap();
    assert_eq!(html_resp.status(), reqwest::StatusCode::OK);
    let csp = html_resp
        .headers()
        .get("content-security-policy")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        csp.starts_with("sandbox;"),
        "html share must sandbox: {csp}"
    );
    assert!(
        !csp.contains("allow-scripts"),
        "html share must not allow scripts: {csp}"
    );
    assert!(
        !csp.contains("allow-same-origin"),
        "html share must not allow same-origin: {csp}"
    );
    assert_eq!(html_resp.text().await.unwrap(), raw_html);

    // Binary PNG returns exact bytes.
    let png_resp = client.get(&png_share.share_url).send().await.unwrap();
    assert_eq!(png_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(png_resp.headers().get("content-type").unwrap(), "image/png");
    assert_eq!(png_resp.bytes().await.unwrap().to_vec(), png_bytes);

    // UTF-8 filename uses RFC 5987 filename*.
    let zh_resp = client.get(&zh_share.share_url).send().await.unwrap();
    assert_eq!(zh_resp.status(), reqwest::StatusCode::OK);
    let zh_disp = zh_resp
        .headers()
        .get("content-disposition")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        zh_disp.starts_with("inline; ") && zh_disp.contains("filename*=UTF-8''"),
        "{zh_disp}"
    );
    assert_eq!(zh_resp.text().await.unwrap(), "中文内容直出");

    // 4. Access count incremented & list never leaks token or token_hash.
    let list_raw = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!list_raw.contains(&md_git_share.token));
    assert!(!list_raw.contains("token_hash"));
    let list_parsed: ListWorkspaceFileSharesResponse = serde_json::from_str(&list_raw).unwrap();
    let rec = list_parsed
        .shares
        .iter()
        .find(|s| s.share_id == md_git_share.share.share_id)
        .unwrap();
    assert_eq!(rec.access_count, 1);

    // 5. Cross-workspace isolation & token misuse.
    let list_b: ListWorkspaceFileSharesResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares",
            ws_b.workspace_id
        ))
        .bearer_auth(admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(list_b.shares.is_empty());
    assert_eq!(
        client
            .delete(format!(
                "{ctrl_url}/api/v1/workspaces/{}/files/shares/{}",
                ws_b.workspace_id, md_git_share.share.share_id
            ))
            .bearer_auth(admin)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!(
                "{}?workspace_id={}",
                md_git_share.share_url, ws_b.workspace_id
            ))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::FORBIDDEN
    );
    // Share token must NOT work as admin Bearer token.
    assert_eq!(
        client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/files/download?path=docs/guide.md",
                ws_a.workspace_id
            ))
            .bearer_auth(&md_git_share.token)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );

    // 6. Existing /files/content and /files/download regression checks.
    let content_ok: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?path=docs/guide.md&source=git",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(content_ok.content.as_deref(), Some(raw_md));
    let dl_ok = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/download?path=docs/guide.md&source=git",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .send()
        .await
        .unwrap();
    assert_eq!(dl_ok.status(), reqwest::StatusCode::OK);
    assert_eq!(
        dl_ok
            .headers()
            .get("content-disposition")
            .unwrap()
            .to_str()
            .unwrap(),
        "attachment; filename=\"guide.md\""
    );

    // 7. Data multi-repo live share (must execute deterministically).
    assert!(
        data_file_path.exists(),
        "expected multi-repo data file at {} before testing scope=data share",
        data_file_path.display()
    );
    let data_share: CreateWorkspaceFileShareResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .json(&json!({
            "path": "sub/data.txt",
            "scope": "data",
            "repo_id": "alpha"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(data_share.share.scope, WorkspaceFileScope::Data);
    let data_resp = client.get(&data_share.share_url).send().await.unwrap();
    assert_eq!(data_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(data_resp.text().await.unwrap(), "data-repo-raw-v1");

    // 8. Invalid, revoked, expired tokens.
    assert_eq!(
        client
            .get(format!("{ctrl_url}/share/files/bad!token"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!(
                "{ctrl_url}/share/files/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            ))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );

    let revoked: WorkspaceFileShareSummary = client
        .delete(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/shares/{}",
            ws_a.workspace_id, md_git_share.share.share_id
        ))
        .bearer_auth(admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!revoked.active);
    let revoked_resp = client.get(&md_git_share.share_url).send().await.unwrap();
    assert_eq!(revoked_resp.status(), reqwest::StatusCode::GONE);
    assert_eq!(
        revoked_resp.headers().get("cache-control").unwrap(),
        "no-store"
    );
    assert_eq!(
        revoked_resp.headers().get("referrer-policy").unwrap(),
        "no-referrer"
    );

    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.set_file_share_expires_at_for_test(
        &html_share.share.share_id,
        Utc::now() - ChronoDuration::seconds(60),
    )
    .await
    .unwrap();
    assert_eq!(
        client
            .get(&html_share.share_url)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::GONE
    );

    // 9. Shutdown agent -> live-only share returns 409, auto workspace share falls back to Git snapshot cleanly.
    let _ = agent_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
    let mut disconnected = false;
    for _ in 0..40 {
        let nodes: Vec<WorkerNodeView> = client
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .bearer_auth(admin)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if nodes
            .iter()
            .find(|n| n.node.node_id == "node-share-1")
            .is_some_and(|n| !n.tunnel_connected)
        {
            disconnected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        disconnected,
        "agent tunnel should disconnect after shutdown"
    );
    assert_eq!(
        client
            .get(&png_share.share_url)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::CONFLICT,
        "live-only share must fail closed with 409 when node is offline"
    );
    let git_snapshot_now: WorkspaceFileContentResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content?path=docs/guide.md&source=git",
            ws_a.workspace_id
        ))
        .bearer_auth(admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let offline_fallback = client.get(&md_live_share.share_url).send().await.unwrap();
    assert_eq!(offline_fallback.status(), reqwest::StatusCode::OK);
    assert_eq!(
        offline_fallback.text().await.unwrap(),
        git_snapshot_now.content.unwrap_or_default()
    );

    // 10. Deleting workspace cascades share invalidation -> 404.
    assert_eq!(
        client
            .delete(format!(
                "{ctrl_url}/api/v1/workspaces/{}",
                ws_a.workspace_id
            ))
            .bearer_auth(admin)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NO_CONTENT
    );
    assert_eq!(
        client
            .get(&zh_share.share_url)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );

    let _ = ctrl_handle
        .shutdown_checked(ShutdownOptions::default())
        .await;
}
