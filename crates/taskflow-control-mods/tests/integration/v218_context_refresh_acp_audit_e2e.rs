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
    ContextRefreshApplyRequest, ContextRefreshApplyResponse, ContextRefreshAuditJob,
    ContextRefreshAuditStatus, ContextRefreshPreviewRequest, ContextRefreshPreviewResponse,
    CreateWorkspaceRequest, GitRepoSource, StartContextRefreshAuditRequest, TaskPriority,
    WorkerNodeView, Workspace, WorkspaceContextManifest, WorkspaceRetentionPolicy,
    WorkspaceSeedFile,
};
use taskflow_storage::{StorageFactory, TaskFlowRepo};
use tempfile::TempDir;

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

fn run_git_sync(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .expect("git must be installed");
    assert!(
        out.status.success(),
        "git {:?} failed in {:?}: stdout={} stderr={}",
        args,
        dir,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_bare_repo(root: &Path, name: &str, files: &[(&str, &str)]) -> String {
    let bare = root.join(format!("{name}.git"));
    let seed = root.join(format!("seed-{name}"));
    std::fs::create_dir_all(&bare).unwrap();
    std::fs::create_dir_all(&seed).unwrap();
    run_git_sync(&bare, &["init", "--bare", "-b", "master"]);
    run_git_sync(&seed, &["init", "-b", "master"]);
    run_git_sync(&seed, &["config", "user.name", "Seed Bot"]);
    run_git_sync(&seed, &["config", "user.email", "seed@localhost"]);
    let url = format!("file://{}", bare.to_string_lossy());
    run_git_sync(&seed, &["remote", "add", "origin", &url]);
    for (rel, body) in files {
        let p = seed.join(rel);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(p, body).unwrap();
    }
    run_git_sync(&seed, &["add", "-A"]);
    run_git_sync(&seed, &["commit", "-m", &format!("init {name}")]);
    run_git_sync(&seed, &["push", "-u", "origin", "master"]);
    url
}

async fn start_control(root: &Path) -> (ApplicationHandle, String, String) {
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
name = "taskflow-control-v218-e2e"

[initiators.storage]
enabled = true
[initiators.storage.config]
database_url = "{}"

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
[modules.migration_orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = false

[modules.auto-scheduler]
enabled = true
[modules.auto-scheduler.config]
scan_interval_secs = 60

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
        db_url,
        toml_path(&git_dir),
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v218-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v218-e2e");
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

async fn start_v218_agent(
    node_id: &str,
    workspace_root: &Path,
    data_root: &Path,
    scratch_root: &Path,
    control_url: &str,
    profiles_toml: &str,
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

[[initiators.git-workspace.config.data_roots]]
path = "{}"
priority = 100
min_free_mb = 0

[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "{node_id}"
control_url = "{control_url}"
safepoint_interval_secs = 2
auto_detect_acp_agents = false
{profiles_toml}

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

[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "127.0.0.1:0"
update_state_dir = "{}"
control_url = "{control_url}"
node_id = "{node_id}"

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 10
"#,
        toml_path(workspace_root),
        toml_path(scratch_root),
        toml_path(data_root),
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

async fn wait_for_node(client: &reqwest::Client, control_url: &str, node_id: &str) {
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && nodes
                .iter()
                .any(|n| n.node.node_id == node_id && n.tunnel_connected)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("node {node_id} did not connect in time");
}

async fn activate_workspace(client: &reqwest::Client, control_url: &str, ws_id: &str) {
    let mig_resp = client
        .post(format!("{control_url}/api/v1/workspaces/{ws_id}/migrate"))
        .json(&json!({
            "target_node_id": "node-v218",
            "mode": "COLD_TAKEOVER",
            "operator": "e2e",
            "reason": "initial deploy",
            "force_takeover": false
        }))
        .send()
        .await
        .unwrap();
    let st = mig_resp.status();
    let body = mig_resp.text().await.unwrap();
    assert!(st.is_success(), "migrate {ws_id} failed: {st} {body}");
    let order: Value = serde_json::from_str(&body).unwrap();
    let order_id = order["order_id"].as_str().unwrap();
    for _ in 0..200 {
        let resp = client
            .get(format!("{control_url}/api/v1/migrations/{order_id}"))
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let v: Value = resp.json().await.unwrap();
            let phase = v["phase"].as_str().unwrap_or("");
            if phase == "SUCCEEDED" {
                return;
            }
            if phase == "FAILED" {
                panic!("migration {order_id} failed: {v}");
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("migration {order_id} for {ws_id} did not reach SUCCEEDED in time");
}

async fn v218_context_refresh_acp_audit_e2e_inner() {
    let python_bin = ["python3", "python"].into_iter().find(|bin| {
        Command::new(bin)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    });
    let Some(python_bin) = python_bin else {
        return;
    };

    let root = TempDir::new().unwrap();
    let ctrl_root = root.path().join("ctrl");
    let node_ws = root.path().join("node-ws");
    let node_data = root.path().join("node-data");
    let node_scratch = root.path().join("node-scratch");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_data).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();

    let magic_url = init_bare_repo(
        root.path(),
        "magicwebsite",
        &[
            ("docs/spec.md", "# MagicWebsite Spec v2.3.0\nKeep clean.\n"),
            ("src/content/docs/guide.md", "# Deep Guide\nGuide text.\n"),
            ("package.json", r#"{"name":"magicwebsite","scripts":{}}"#),
        ],
    );
    let refdocs_url = init_bare_repo(
        root.path(),
        "refdocs",
        &[("docs/guide.md", "# ReadOnly Reference\n")],
    );

    let mock_script = root.path().join("mock_audit_e2e.py");
    let mock_py = r#"import json, queue, sys, threading, time
inbox = queue.Queue()
def reader():
    while True:
        line = sys.stdin.readline()
        if not line:
            inbox.put(None)
            break
        inbox.put(line)
threading.Thread(target=reader, daemon=True).start()
def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
while True:
    raw = inbox.get()
    if raw is None:
        break
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    rid = req.get("id")
    m = req.get("method")
    p = req.get("params") or {}
    if m == "initialize":
        emit({"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": 1,
            "agentInfo": {"name": "mock-audit", "version": "1.0.0"},
            "agentCapabilities": {"promptCapabilities": {"embeddedContext": True}}
        }})
    elif m == "session/new":
        emit({"jsonrpc": "2.0", "id": rid, "result": {
            "sessionId": "audit-e2e-1",
            "configOptions": [{
                "id": "permission_mode",
                "category": "mode",
                "currentValue": "default",
                "options": [{"value": "default"}, {"value": "read_only"}]
            }]
        }})
    elif m == "session/set_config_option":
        emit({"jsonrpc": "2.0", "id": rid, "result": {
            "configOptions": [{
                "id": "permission_mode",
                "currentValue": "read_only",
                "options": [{"value": "default"}, {"value": "read_only"}]
            }]
        }})
    elif m == "session/prompt":
        prompt_text = json.dumps(p.get("prompt") or "")
        if "HANG_AUDIT" in prompt_text:
            emit({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": "audit-e2e-1",
                "update": {"sessionUpdate": "tool_call", "title": "scanning slow dir"}
            }})
            time.sleep(30)
            emit({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
            continue
        emit({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "audit-e2e-1",
            "update": {"sessionUpdate": "tool_call", "title": "list magicwebsite/src/content/docs"}
        }})
        payload = {
            "suggested_common_goal": "Multi-repo docs & site",
            "tier0_charter_files": ["magicwebsite/docs/spec.md", "specs/fake.md"],
            "tier2_index_files": ["README.md"],
            "features": [{
                "feature_key": "docs-site",
                "weight": 88,
                "match_keywords": ["docs", "guide"],
                "repo_ids": ["magicwebsite"],
                "path_prefixes": ["magicwebsite/src/content/docs", "../escape"],
                "spec_files": [
                    "magicwebsite/src/content/docs/guide.md",
                    "specs/fake.md",
                    "drafts/d1/DRAFT.md",
                    "../escape.md"
                ],
                "test_commands": []
            }],
            "governance_suggestions": [{
                "suggestion_id": "GS-01",
                "kind": "OVERRIDE_GUARD",
                "rule_id": "node-pkg-build",
                "summary": "Raise build timeout",
                "rationale": "Avoid false blocks"
            }],
            "change_summary": ["Add verified deep docs path"]
        }
        if "SLOW_COMPLETE" in prompt_text:
            time.sleep(2.5)
        reply = "```taskflow-context-refresh\n" + json.dumps(payload) + "\n```\n"
        emit({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "audit-e2e-1",
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}}
        }})
        emit({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
    else:
        emit({"jsonrpc": "2.0", "id": rid, "result": {}})
"#;
    std::fs::write(&mock_script, mock_py).unwrap();

    let profiles_toml = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-audit"
name = "Mock Audit ACP"
command = "{python_bin}"
args = ["-u", "{}"]
default_permission_mode = "READ_ONLY"
"#,
        toml_path(&mock_script),
    );

    let (ctrl_h, control_url, db_url) = start_control(&ctrl_root).await;
    let agent_h = start_v218_agent(
        "node-v218",
        &node_ws,
        &node_data,
        &node_scratch,
        &control_url,
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &control_url, "node-v218").await;

    // -----------------------------------------------------------------------
    // 1. Single-repo topology (WS-V218-SINGLE)
    // -----------------------------------------------------------------------
    let ws_single: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: Some("WS-V218-SINGLE".into()),
            name: "Single V218".into(),
            owner_group: "dev".into(),
            common_goal: "Single repo goal".into(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["artifacts/**".into(), "*.md".into()],
                deny_globs: vec![],
                max_file_size_bytes: None,
                total_max_bytes: None,
                max_file_count: None,
            },
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("ws-v218-single".into()),
            seed_files: vec![
                WorkspaceSeedFile {
                    path: "README.md".into(),
                    content: "# Single Repo\n".into(),
                },
                WorkspaceSeedFile {
                    path: "artifacts/charter.md".into(),
                    content: "# Charter\n".into(),
                },
                WorkspaceSeedFile {
                    path: "artifacts/keep_locked.md".into(),
                    content: "# Keep Locked\n".into(),
                },
            ],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![taskflow_proto::WorkspaceGovernanceBindingInput {
                profile_id: "gov-core-engineering".into(),
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            default_acp_profile: Some("mock-audit".into()),
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: Some(WorkspaceContextManifest {
                tier0_charter_files: vec!["artifacts/charter.md".into()],
                tier2_index_files: vec!["README.md".into()],
                locked_paths: vec!["artifacts/keep_locked.md".into()],
                feature_context_map: vec![taskflow_proto::FeatureContextEntry {
                    feature_key: "core".into(),
                    weight: 90,
                    match_keywords: vec!["core".into()],
                    spec_files: vec!["artifacts/charter.md".into()],
                    test_commands: vec!["cargo test --lib".into()],
                    ..Default::default()
                }],
                ..Default::default()
            }),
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

    // Unbound workspace rejects audit start with 409, while RULE preview still returns 200.
    let unbound_audit_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit",
            ws_single.workspace_id
        ))
        .json(&StartContextRefreshAuditRequest::default())
        .send()
        .await
        .unwrap();
    assert_eq!(unbound_audit_resp.status().as_u16(), 409);

    let legacy_preview: ContextRefreshPreviewResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-preview",
            ws_single.workspace_id
        ))
        .json(&ContextRefreshPreviewRequest {
            mode: "LLM".into(),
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
    assert_eq!(legacy_preview.effective_mode, "RULE");
    assert!(
        legacy_preview
            .warnings
            .iter()
            .any(|w| w.contains("LLM") || w.contains("RULE")),
        "expected migration warning, got {:?}",
        legacy_preview.warnings
    );
    assert!(
        legacy_preview.anchor_preview.contains("[T0 Policy"),
        "anchor={}",
        legacy_preview.anchor_preview
    );
    assert!(legacy_preview.anchor_preview.contains("StopRule:"));
    assert!(legacy_preview.anchor_preview.contains("Guard:"));
    assert_eq!(
        legacy_preview.proposed_manifest.locked_paths,
        vec!["artifacts/keep_locked.md".to_string()]
    );

    // draft_manifest + draft_common_goal fast path
    let mut draft_m = legacy_preview.proposed_manifest.clone();
    draft_m.charter_notes = vec!["No silent drops".into()];
    let draft_preview: ContextRefreshPreviewResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-preview",
            ws_single.workspace_id
        ))
        .json(&ContextRefreshPreviewRequest {
            mode: "RULE".into(),
            draft_manifest: Some(draft_m.clone()),
            draft_common_goal: Some("Draft Updated Goal".into()),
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
    assert_eq!(draft_preview.scan_source, "DRAFT_PREVIEW");
    assert!(
        draft_preview
            .anchor_preview
            .contains("Goal: Draft Updated Goal"),
        "anchor={}",
        draft_preview.anchor_preview
    );

    let applied_single: ContextRefreshApplyResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-apply",
            ws_single.workspace_id
        ))
        .json(&ContextRefreshApplyRequest {
            common_goal: Some("Single repo goal".into()),
            context_manifest: Some(draft_m),
            force_reanchor: true,
            reanchor_only: false,
            refresh_mode: Some("RULE".into()),
            create_starter_charter: false,
            expected_metadata_version: Some(legacy_preview.metadata_version),
            audit_job_id: None,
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
        applied_single
            .workspace
            .context_manifest
            .as_ref()
            .unwrap()
            .locked_paths,
        vec!["artifacts/keep_locked.md".to_string()]
    );

    // -----------------------------------------------------------------------
    // 2. Multi-repo topology with READ_ONLY_PULL (WS-V218-MULTI)
    // -----------------------------------------------------------------------
    let ws_multi: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "workspace_id": "WS-V218-MULTI",
            "name": "Multi V218",
            "owner_group": "dev",
            "work_dir": "ws-v218-multi",
            "common_goal": "Multi repo docs hygiene",
            "default_acp_profile": "mock-audit",
            "git_source": { "source": "BUILTIN_MANAGED", "base_ref": "master" },
            "retention_policy": { "mode": "CONTEXT_ONLY" },
            "seed_files": [
                { "path": "README.md", "content": "# Multi WS\nSee v2.3.0 notes.\n" }
            ],
            "process_data_store": {
                "enabled": true,
                "layout_mode": "MULTI_SUBDIR",
                "repos": [
                    {
                        "repo_id": "magicwebsite",
                        "mount_path": "magicwebsite",
                        "git_repo_url": magic_url,
                        "base_ref": "master",
                        "sync_policy": "MANUAL_PUSH_ONLY"
                    },
                    {
                        "repo_id": "refdocs",
                        "mount_path": "refdocs",
                        "git_repo_url": refdocs_url,
                        "base_ref": "master",
                        "sync_policy": "READ_ONLY_PULL"
                    }
                ]
            },
            "context_manifest": {
                "tier0_charter_files": ["magicwebsite/docs/spec.md"],
                "tier2_index_files": ["README.md"],
                "feature_context_map": []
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

    activate_workspace(&client, &control_url, &ws_multi.workspace_id).await;

    let multi_preview: ContextRefreshPreviewResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-preview",
            ws_multi.workspace_id
        ))
        .json(&ContextRefreshPreviewRequest {
            mode: "RULE".into(),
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
    assert_eq!(multi_preview.scan_source, "LIVE_NODE");
    assert!(
        !multi_preview
            .dead_links
            .iter()
            .any(|d| d.contains("magicwebsite/docs/spec.md")),
        "multi-repo $DATA T0 must not trigger false dead link: {:?}",
        multi_preview.dead_links
    );
    assert!(
        !multi_preview
            .stale_doc_hints
            .iter()
            .any(|h| h.path == "README.md" && h.summary.contains("v2.3.0")),
        "semver v2.3.0 must not trigger false STALE_REF: {:?}",
        multi_preview.stale_doc_hints
    );
    assert!(
        !multi_preview
            .unassigned_docs
            .iter()
            .any(|d| d.path.starts_with("refdocs/")),
        "READ_ONLY_PULL repo docs must be excluded from unassigned_docs: {:?}",
        multi_preview.unassigned_docs
    );

    // -----------------------------------------------------------------------
    // 3. Async ReadOnly ACP Audit lifecycle + duplicate 409 + path verify + CAS apply
    // -----------------------------------------------------------------------
    let start_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit",
            ws_multi.workspace_id
        ))
        .json(&StartContextRefreshAuditRequest {
            agent_profile: Some("mock-audit".into()),
            focus_hint: Some("SLOW_COMPLETE verify deep docs".into()),
            timeout_secs: Some(30),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let st = start_resp.status();
    let body = start_resp.text().await.unwrap();
    assert_eq!(st.as_u16(), 202, "start audit failed: {body}");
    let started_job: ContextRefreshAuditJob = serde_json::from_str(&body).unwrap();
    assert_eq!(started_job.status, ContextRefreshAuditStatus::Running);

    let dup_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit",
            ws_multi.workspace_id
        ))
        .json(&StartContextRefreshAuditRequest {
            agent_profile: Some("mock-audit".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(dup_resp.status().as_u16(), 409);

    let mut completed_job: Option<ContextRefreshAuditJob> = None;
    for _ in 0..40 {
        let j: ContextRefreshAuditJob = client
            .get(format!(
                "{control_url}/api/v1/workspaces/{}/context/refresh-audit/{}",
                ws_multi.workspace_id, started_job.job_id
            ))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        if j.status.is_terminal() {
            completed_job = Some(j);
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let done = completed_job.expect("audit job must complete");
    assert_eq!(
        done.status,
        ContextRefreshAuditStatus::Completed,
        "err={:?}",
        done.error_message
    );
    let latest: ContextRefreshAuditJob = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit/latest",
            ws_multi.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(latest.job_id, done.job_id);
    assert_eq!(done.governance_suggestions.len(), 1);
    assert!(
        !done.warnings.iter().any(|w| w.contains("三层规程优化建议")),
        "duplicate governance suggestion warning must be removed: {:?}",
        done.warnings
    );

    let prop = done.proposal.as_ref().expect("proposal must be populated");
    let feat = prop
        .proposed_manifest
        .feature_context_map
        .iter()
        .find(|f| f.feature_key == "docs-site")
        .expect("docs-site feature missing");
    assert!(
        feat.spec_files
            .contains(&"magicwebsite/src/content/docs/guide.md".to_string()),
        "deep doc must survive verify-paths: {:?}",
        feat.spec_files
    );
    for forbidden in ["specs/fake.md", "drafts/d1/DRAFT.md", "../escape.md"] {
        assert!(
            !feat.spec_files.iter().any(|s| s == forbidden),
            "rejected path {forbidden} leaked into spec_files: {:?}",
            feat.spec_files
        );
    }
    assert!(
        !feat.path_prefixes.iter().any(|p| p.contains("..")),
        "traversal prefix leaked: {:?}",
        feat.path_prefixes
    );

    // Zero review-* tasks created on the workspace.
    let detail: Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}",
            ws_multi.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tasks = detail["tasks"].as_array().cloned().unwrap_or_default();
    assert!(
        tasks.is_empty(),
        "audit must not create TaskItems: {tasks:?}"
    );
    let gov_bindings_before: Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/governance",
            ws_multi.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let _applied_multi: ContextRefreshApplyResponse = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-apply",
            ws_multi.workspace_id
        ))
        .json(&ContextRefreshApplyRequest {
            common_goal: Some("Multi repo docs hygiene".into()),
            context_manifest: Some(prop.proposed_manifest.clone()),
            force_reanchor: true,
            reanchor_only: false,
            refresh_mode: Some("ACP_AUDIT".into()),
            create_starter_charter: false,
            expected_metadata_version: Some(
                detail["workspace"]["metadata_version"].as_i64().unwrap(),
            ),
            audit_job_id: Some(done.job_id.clone()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let gov_bindings_after: Value = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/governance",
            ws_multi.workspace_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(gov_bindings_after, gov_bindings_before);

    let after_apply: ContextRefreshAuditJob = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit/{}",
            ws_multi.workspace_id, done.job_id
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_apply.status, ContextRefreshAuditStatus::Applied);

    // v2.19: verify POST /api/v1/workspaces/{ws_id}/governance/apply-suggestion end-to-end
    // (placed after confirming apply_context_refresh itself does not alter governance bindings).
    let gov_action_url = format!(
        "{control_url}/api/v1/workspaces/{}/governance/apply-suggestion",
        ws_multi.workspace_id
    );
    let bad_kind_resp = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "DROP_ALL_RULES",
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_kind_resp.status(), reqwest::StatusCode::BAD_REQUEST);

    // RCY-EA923B3AE345 (2/2) F-01: multibyte UTF-8 target_profile_id must return 404 without panicking.
    let utf8_resp = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "BIND_PROFILE",
            "target_profile_id": "通用研发底座",
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(utf8_resp.status(), reqwest::StatusCode::NOT_FOUND);

    let bind_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "BIND_PROFILE",
            "target_profile_id": "Workspace:rust-workspace",
            "sync_if_online": true
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bind_resp.applied_kind, "BIND_PROFILE");
    assert!(
        bind_resp
            .governance
            .as_ref()
            .unwrap()
            .bindings
            .iter()
            .any(|b| b.profile_slug == "rust-workspace")
    );

    // Re-binding the same profile slug is idempotent.
    let bind_dup: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "BIND_PROFILE",
            "target_profile_id": "RUST-WORKSPACE",
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bind_dup.sync_status.as_deref(), Some("UNCHANGED"));

    // Empty OVERRIDE_GUARD patch must return 400 (no silent no-op override).
    let empty_ov_resp = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "OVERRIDE_GUARD",
            "rule_id": "rust-lib-unit",
            "suggested_patch": {},
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(empty_ov_resp.status(), reqwest::StatusCode::BAD_REQUEST);

    // OVERRIDE_GUARD auto-resolves owning binding by rule_id when target_profile_id is omitted.
    let ov_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "OVERRIDE_GUARD",
            "rule_id": "rust-lib-unit",
            "suggested_patch": { "enforcement": "REQUIRED", "auto_run": true },
            "sync_if_online": true
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rust_binding = ov_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "rust-workspace")
        .expect("rust-workspace binding must exist");
    let unit_ov = rust_binding
        .guard_overrides
        .iter()
        .find(|o| o.rule_id == "rust-lib-unit")
        .expect("rust-lib-unit override must exist");
    assert_eq!(
        unit_ov.enforcement,
        Some(taskflow_proto::GuardEnforcementMode::Required)
    );
    assert_eq!(unit_ov.auto_run, Some(true));

    // DISABLE_GUARD_RULE disables the rule on the owning binding.
    let dis_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "DISABLE_GUARD_RULE",
            "rule_id": "rust-lib-unit",
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rust_after_dis = dis_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "rust-workspace")
        .unwrap();
    assert!(
        rust_after_dis
            .disabled_guard_rule_ids
            .contains(&"rust-lib-unit".to_string())
    );

    // ADD_GUARD_RULE omits cwd_scope -> must default to DATA_REPO and preserve repo_selector (RCY F-04).
    let add_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "ADD_GUARD_RULE",
            "target_profile_id": "workspace:rust-workspace",
            "suggested_patch": {
                "rule_id": "CUSTOM-SMOKE",
                "name": "Custom smoke",
                "repo_selector": "magicwebsite",
                "command": "echo ok",
                "enforcement": "ADVISORY",
                "auto_run": false,
                "timeout_secs": 30
            },
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rust_after_add = add_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "rust-workspace")
        .unwrap();
    let added_rule = rust_after_add
        .extra_guard_rules
        .iter()
        .find(|r| r.rule_id == "custom-smoke")
        .expect("normalized lowercase custom-smoke extra guard must exist");
    assert_eq!(
        added_rule.cwd_scope,
        taskflow_proto::GuardCwdScope::DataRepo
    );
    assert_eq!(added_rule.repo_selector.as_deref(), Some("magicwebsite"));

    // RCY F-03: OVERRIDE_GUARD on workspace-private extra_guard_rules updates in-place (with case-insensitive
    // rule_id + mismatched target_profile_id fallback), and DISABLE_GUARD_RULE removes it cleanly.
    let ov_extra_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "OVERRIDE_GUARD",
            "target_profile_id": "workspace:nonexistent-slug",
            "rule_id": "CUSTOM-SMOKE",
            "suggested_patch": { "enforcement": "REQUIRED", "command": "echo updated" },
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rust_after_ov_extra = ov_extra_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "rust-workspace")
        .unwrap();
    let updated_extra = rust_after_ov_extra
        .extra_guard_rules
        .iter()
        .find(|r| r.rule_id == "custom-smoke")
        .expect("extra guard must be updated in place");
    assert_eq!(
        updated_extra.enforcement,
        taskflow_proto::GuardEnforcementMode::Required
    );
    assert_eq!(updated_extra.command, "echo updated");
    assert_eq!(updated_extra.repo_selector.as_deref(), Some("magicwebsite"));

    let dis_extra_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "DISABLE_GUARD_RULE",
            "target_profile_id": "workspace:rust-workspace",
            "rule_id": "Custom-Smoke",
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rust_after_dis_extra = dis_extra_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "rust-workspace")
        .unwrap();
    assert!(
        !rust_after_dis_extra
            .extra_guard_rules
            .iter()
            .any(|r| r.rule_id == "custom-smoke")
    );

    // RCY F-05: concurrent atomic governance actions must not lose either update.
    let (r_conc_a, r_conc_b) = tokio::join!(
        client
            .post(&gov_action_url)
            .json(&json!({
                "kind": "BIND_PROFILE",
                "target_profile_id": "core-engineering",
                "sync_if_online": false
            }))
            .send(),
        client
            .post(&gov_action_url)
            .json(&json!({
                "kind": "ADD_GUARD_RULE",
                "target_profile_id": "rust-workspace",
                "suggested_patch": {
                    "rule_id": "conc-extra",
                    "name": "Concurrent extra",
                    "command": "echo conc",
                    "enforcement": "ADVISORY",
                    "auto_run": false,
                    "timeout_secs": 30
                },
                "sync_if_online": false
            }))
            .send()
    );
    assert!(r_conc_a.unwrap().status().is_success());
    assert!(r_conc_b.unwrap().status().is_success());
    let gov_after_conc: taskflow_proto::WorkspaceGovernanceResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/{}/governance",
            ws_multi.workspace_id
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
        gov_after_conc
            .bindings
            .iter()
            .any(|b| b.profile_slug == "core-engineering"),
        "concurrent BIND_PROFILE was lost: {:?}",
        gov_after_conc.bindings
    );
    assert!(
        gov_after_conc
            .bindings
            .iter()
            .find(|b| b.profile_slug == "rust-workspace")
            .is_some_and(|b| b
                .extra_guard_rules
                .iter()
                .any(|r| r.rule_id == "conc-extra")),
        "concurrent ADD_GUARD_RULE was lost: {:?}",
        gov_after_conc.bindings
    );

    // Real-world regression: PascalCase enums, @rev1 profile suffix, underscore rule_id, and null defaults.
    let sh_add_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "ADD_GUARD_RULE",
            "target_profile_id": "core-engineering@rev1",
            "suggested_patch": {
                "rule_id": "scripts_bash_syntax",
                "cwd_scope": "DataRoot",
                "enforcement": "Advisory",
                "file_globs": ["scripts/**/*.sh"],
                "command": "bash -n scripts/*.sh",
                "platforms": ["linux"],
                "required_tools": ["bash"],
                "repo_selector": null,
                "repo_marker_files": null
            },
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let core_binding = sh_add_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "core-engineering")
        .expect("core-engineering binding must exist");
    let sh_rule = core_binding
        .extra_guard_rules
        .iter()
        .find(|r| r.rule_id == "scripts-bash-syntax")
        .expect("scripts-bash-syntax extra guard must be normalized and persisted");
    assert_eq!(sh_rule.cwd_scope, taskflow_proto::GuardCwdScope::DataRoot);
    assert_eq!(
        sh_rule.enforcement,
        taskflow_proto::GuardEnforcementMode::Advisory
    );

    // RCY-4CB4BDAB639C F-04: OVERRIDE_GUARD on profile rule accepts underscore rule_id, nested `rule`,
    // and clears Option override fields on null.
    let ov_prof_nested_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "OVERRIDE_GUARD",
            "rule_id": "rust_lib_unit",
            "suggested_patch": {
                "rule": {
                    "enforcement": "Advisory",
                    "auto_run": null
                }
            },
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let rust_after_nested = ov_prof_nested_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "rust-workspace")
        .unwrap();
    let unit_after_nested = rust_after_nested
        .guard_overrides
        .iter()
        .find(|o| o.rule_id == "rust-lib-unit")
        .expect("rust-lib-unit override must exist");
    assert_eq!(
        unit_after_nested.enforcement,
        Some(taskflow_proto::GuardEnforcementMode::Advisory)
    );
    assert_eq!(unit_after_nested.auto_run, None);

    // RCY-4CB4BDAB639C F-04: OVERRIDE_GUARD on extra guard rule accepts underscore rule_id,
    // nested `guard_rule`, updates cwd_scope, and ignores null enforcement/auto_run.
    let ov_extra_nested_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "OVERRIDE_GUARD",
            "rule_id": "scripts_bash_syntax",
            "suggested_patch": {
                "guard_rule": {
                    "cwd_scope": "DataRepo",
                    "enforcement": null,
                    "auto_run": null
                }
            },
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let core_after_ov = ov_extra_nested_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "core-engineering")
        .unwrap();
    let sh_after_ov = core_after_ov
        .extra_guard_rules
        .iter()
        .find(|r| r.rule_id == "scripts-bash-syntax")
        .expect("scripts-bash-syntax must stay present after in-place override");
    assert_eq!(
        sh_after_ov.cwd_scope,
        taskflow_proto::GuardCwdScope::DataRepo
    );
    assert_eq!(
        sh_after_ov.enforcement,
        taskflow_proto::GuardEnforcementMode::Advisory
    );

    // RCY-4CB4BDAB639C F-04: DISABLE_GUARD_RULE accepts underscore rule_id and removes extra guard.
    let dis_sh_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "DISABLE_GUARD_RULE",
            "rule_id": "scripts_bash_syntax",
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let core_after_dis = dis_sh_resp
        .governance
        .as_ref()
        .unwrap()
        .bindings
        .iter()
        .find(|b| b.profile_slug == "core-engineering")
        .unwrap();
    assert!(
        !core_after_dis
            .extra_guard_rules
            .iter()
            .any(|r| r.rule_id == "scripts-bash-syntax")
    );

    // Clean up both bindings (unbind rust-workspace and core-engineering).
    for slug in ["rust-workspace", "core-engineering"] {
        let unbind_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
            .post(&gov_action_url)
            .json(&json!({
                "kind": "UNBIND_PROFILE",
                "target_profile_id": slug,
                "sync_if_online": false
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            !unbind_resp
                .governance
                .as_ref()
                .unwrap()
                .bindings
                .iter()
                .any(|b| b.profile_slug == slug)
        );
    }

    // REVIEW_POLICY_TUNE patches workspace auto_review_override.
    let tune_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "REVIEW_POLICY_TUNE",
            "suggested_patch": {
                "auto_review_mode": "ADAPTIVE",
                "max_review_fix_rounds": 2
            },
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ov = tune_resp
        .workspace
        .as_ref()
        .and_then(|w| w.auto_review_override.as_ref())
        .expect("auto_review_override must be persisted");
    assert_eq!(
        ov.auto_review_mode,
        Some(taskflow_proto::AutoReviewMode::Adaptive)
    );
    assert_eq!(ov.max_review_fix_rounds, Some(2));

    let tune_pascal_resp: taskflow_proto::ApplyWorkspaceGovernanceActionResponse = client
        .post(&gov_action_url)
        .json(&json!({
            "kind": "REVIEW_POLICY_TUNE",
            "suggested_patch": {
                "auto_review_mode": "OnRisky",
                "auto_remediate_mode": "BlockingOnly"
            },
            "sync_if_online": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ov_pascal = tune_pascal_resp
        .workspace
        .as_ref()
        .and_then(|w| w.auto_review_override.as_ref())
        .expect("auto_review_override must be persisted");
    assert_eq!(
        ov_pascal.auto_review_mode,
        Some(taskflow_proto::AutoReviewMode::OnRisky)
    );
    assert_eq!(
        ov_pascal.auto_remediate_mode,
        Some(taskflow_proto::AutoRemediateMode::BlockingOnly)
    );

    // -----------------------------------------------------------------------
    // 4. Discard + Cancel + Startup Orphan Recovery
    // -----------------------------------------------------------------------
    let discard_start: ContextRefreshAuditJob = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit",
            ws_multi.workspace_id
        ))
        .json(&StartContextRefreshAuditRequest {
            agent_profile: Some("mock-audit".into()),
            focus_hint: Some("discard me".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    for _ in 0..40 {
        let j: ContextRefreshAuditJob = client
            .get(format!(
                "{control_url}/api/v1/workspaces/{}/context/refresh-audit/{}",
                ws_multi.workspace_id, discard_start.job_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if j.status == ContextRefreshAuditStatus::Completed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let discarded: ContextRefreshAuditJob = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit/{}/discard",
            ws_multi.workspace_id, discard_start.job_id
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
    assert_eq!(discarded.status, ContextRefreshAuditStatus::Discarded);

    let hang_start: ContextRefreshAuditJob = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit",
            ws_multi.workspace_id
        ))
        .json(&StartContextRefreshAuditRequest {
            agent_profile: Some("mock-audit".into()),
            focus_hint: Some("HANG_AUDIT".into()),
            timeout_secs: Some(30),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let cancelled: ContextRefreshAuditJob = client
        .post(format!(
            "{control_url}/api/v1/workspaces/{}/context/refresh-audit/{}/cancel",
            ws_multi.workspace_id, hang_start.job_id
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
    assert_eq!(cancelled.status, ContextRefreshAuditStatus::Cancelled);

    // Startup orphan recovery check via direct SQLite repo handle.
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let now = "2026-12-25T10:00:00.000Z".to_string();
    repo.create_context_refresh_audit_job(&ContextRefreshAuditJob {
        job_id: "CRF-ORPHAN-1".into(),
        workspace_id: ws_multi.workspace_id.clone(),
        status: ContextRefreshAuditStatus::Running,
        agent_profile: Some("mock-audit".into()),
        model_id: None,
        focus_hint: None,
        base_metadata_version: 1,
        workspace_was_active: false,
        phase: "EXPLORING".into(),
        tool_calls_count: 1,
        recent_steps: vec![],
        proposal: None,
        governance_suggestions: vec![],
        warnings: vec![],
        error_message: None,
        created_at: now.clone(),
        updated_at: now,
        finished_at: None,
    })
    .await
    .unwrap();
    let recovered = repo
        .fail_orphaned_running_context_refresh_jobs_on_startup()
        .await
        .unwrap();
    assert!(recovered >= 1);
    let orphan_after = repo
        .get_context_refresh_audit_job(&ws_multi.workspace_id, "CRF-ORPHAN-1")
        .await
        .unwrap();
    assert_eq!(orphan_after.status, ContextRefreshAuditStatus::Failed);

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v218_context_refresh_acp_audit_e2e() {
    Box::pin(v218_context_refresh_acp_audit_e2e_inner()).await;
}
