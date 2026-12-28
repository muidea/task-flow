use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};
use taskflow_agent_mods::{
    AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory, SessionSupervisorFactory,
};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, AgentProfileInfo, AutoRemediateMode, AutoReviewMode,
    CreateCredentialRequest, CreateSharedResourceRequest, CreateWorkspaceRequest,
    CredentialSecretPayload, ExecutionDriverMode, GitRepoSource, HostInfo,
    ListWorkspaceReviewCyclesResponse, NodeHeartbeatRequest, PatchSharedResourceRequest,
    PatchWorkspaceRequest, ResourceCredentialSlot, SessionMode, SharedResourceMutationResponse,
    SharedResourceSpec, SubmitWorkspaceTurnRequest, TaskPriority, WorkerNodeView, Workspace,
    WorkspaceAutoReviewOverride, WorkspaceDetailResponse, WorkspaceInputCommand,
    WorkspaceInputPayload, WorkspaceRetentionPolicy, WorkspaceReviewCycleStatus,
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
name = "taskflow-control-v217-e2e"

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
    )
    .replace(
        "[modules.migration_orchestrator.config]",
        "[modules.migration-orchestrator.config]",
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v217-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v217-e2e");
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

#[tokio::test]
async fn v217_workorch_endpoint_guard_default_dispatch_and_heterogeneous_review() {
    let root = TempDir::new().unwrap();
    let (handle, control_url, db_url) = start_control(root.path()).await;
    let client = no_proxy_client();

    // Register a WorkOrch-only worker node (no `agy` available).
    let reg_node_resp = client
        .post(format!("{control_url}/api/v1/nodes"))
        .json(&json!({
            "node_id": "NODE-WO-ONLY",
            "name": "WorkOrch Worker",
            "endpoint": "sim://node-wo-only",
            "zone": "default",
            "max_slots": 4,
            "capability_tags": ["acp:workorch"],
        }))
        .send()
        .await
        .unwrap();
    let reg_status = reg_node_resp.status();
    let reg_body = reg_node_resp.text().await.unwrap();
    assert!(
        reg_status.is_success(),
        "status={reg_status}, body={reg_body}"
    );

    let hb_resp = client
        .post(format!(
            "{control_url}/internal/v1/nodes/NODE-WO-ONLY/heartbeat"
        ))
        .json(&NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 10000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: Some(HostInfo {
                os_family: "linux".into(),
                agent_profiles: vec![AgentProfileInfo {
                    id: "workorch".into(),
                    name: "WorkOrch (ACP)".into(),
                    driver: "ACP_AGENT".into(),
                    version: Some("0.2.0".into()),
                    available: true,
                    source: "auto".into(),
                    default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                    load_session: true,
                    resume_session: true,
                    embedded_context: true,
                    steering_supported: true,
                    provider_injection_supported: false,
                    is_workorch: true,
                }],
                ..Default::default()
            }),
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap();
    assert!(hb_resp.status().is_success());

    let nodes: Vec<WorkerNodeView> = client
        .get(format!("{control_url}/api/v1/nodes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        nodes[0]
            .node
            .host_info
            .agent_profiles
            .iter()
            .any(|p| p.id == "workorch" && p.steering_supported)
    );

    // Create credential + Endpoint + business KV_CONFIG resource.
    let cred: Value = client
        .post(format!("{control_url}/api/v1/credentials"))
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-WO-E2E".into()),
            name: "WO E2E Key".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "sk-e2e-workorch-secret-42".into(),
                header_name: "Authorization".into(),
                scheme: "Bearer".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cred_id = cred["credential_id"].as_str().unwrap().to_string();

    let ep_res_resp: SharedResourceMutationResponse = client
        .post(format!("{control_url}/api/v1/resources"))
        .json(&CreateSharedResourceRequest {
            resource_id: Some("RES-WO-LLM".into()),
            name: "WorkOrch Managed Endpoint".into(),
            default_alias: "wo_llm".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api.example.com/v1/chat/completions".into(),
                environment: Some("prod".into()),
                credential_slots: vec![ResourceCredentialSlot {
                    role: "api_token".into(),
                    credential_id: cred_id,
                    note: String::new(),
                }],
                extra_meta: BTreeMap::from([
                    ("api_style".into(), "openai".into()),
                    ("model".into(), "gpt-4.1".into()),
                    ("models".into(), r#"["gpt-4.1","o3"]"#.into()),
                ]),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ep_res = ep_res_resp.resource;

    // Create workspace bound to Endpoint via acp_llm_endpoint_resource_id + heterogeneous review policy.
    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: Some("WS-WO-E2E".into()),
            name: "WorkOrch E2E".into(),
            owner_group: "ai".into(),
            common_goal: "Verify WorkOrch integration".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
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
            work_dir: Some("ws-wo-e2e".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: Some(ep_res.resource_id.clone()),
            acp_llm_extra_endpoint_resource_ids: vec![],
            default_acp_model: Some("gemini-4-neon".into()),
            default_acp_thought_level: Some("high".into()),
            context_manifest: None,
            auto_review_override: Some(WorkspaceAutoReviewOverride {
                auto_review_mode: Some(AutoReviewMode::Adaptive),
                auto_remediate_mode: Some(AutoRemediateMode::BlockingOnly),
                review_agent_profile: Some("workorch".into()),
                review_llm_endpoint_resource_id: Some(ep_res.resource_id.clone()),
                ..Default::default()
            }),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ws.acp_llm_endpoint_resource_id.as_deref(),
        Some(ep_res.resource_id.as_str())
    );
    assert!(ws.resource_bundle_digest.is_some());

    // Endpoint delete AND kind-change PATCH MUST return 409 Conflict while bound.
    let del_blocked = client
        .delete(format!(
            "{control_url}/api/v1/resources/{}",
            ep_res.resource_id
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(del_blocked.status().as_u16(), 409);
    let kind_change_blocked = client
        .patch(format!(
            "{control_url}/api/v1/resources/{}",
            ep_res.resource_id
        ))
        .json(&PatchSharedResourceRequest {
            spec: Some(SharedResourceSpec::KvConfig {
                entries: BTreeMap::from([("FOO".into(), "BAR".into())]),
            }),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(kind_change_blocked.status().as_u16(), 409);

    // Verify workorch-only default profile resolution + heterogeneous review item skips agy model.
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let resolved_prof = taskflow_control_mods::control_http::resolve_effective_acp_profile(
        &repo,
        None,
        Some(&ws),
        Some("NODE-WO-ONLY"),
    )
    .await;
    assert_eq!(resolved_prof, "workorch");

    // Verify payload keeps WORKORCH_API_KEY out of business env_vars and inside acp_llm_env_vars / review_acp_llm_env_vars.
    let payload = repo
        .build_workspace_resources_payload("WS-WO-E2E")
        .await
        .unwrap();
    assert!(!payload.env_vars.contains_key("WORKORCH_API_KEY"));
    assert_eq!(
        payload
            .acp_llm_env_vars
            .get("WORKORCH_BASE_URL")
            .map(String::as_str),
        Some("https://api.example.com/v1")
    );
    assert_eq!(
        payload
            .review_acp_llm_env_vars
            .get("WORKORCH_API_KEY")
            .map(String::as_str),
        Some("sk-e2e-workorch-secret-42")
    );
    assert!(
        payload
            .redaction_secrets
            .iter()
            .any(|s| s.value == "sk-e2e-workorch-secret-42")
    );

    // Create a source task/item using `agy` + `gemini-4-neon`, then verify creating a review cycle item
    // picks `workorch` and does NOT inherit `gemini-4-neon` or `high`.
    let src_task = repo
        .create_work_task(
            "WS-WO-E2E",
            taskflow_proto::CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Dev Task".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let src_item = repo
        .create_task_item(
            "WS-WO-E2E",
            &src_task.task_id,
            taskflow_proto::CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                depends_on: vec![],
                name: "Dev Item".into(),
                exec_type: "acp".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(
                    serde_json::to_value(AcpDriverConfig {
                        agent_profile: "agy".into(),
                        session_key: Some("main".into()),
                        session_mode: SessionMode::MultiTurn,
                        permission_mode: AcpPermissionMode::AutoInWorkspace,
                        prompt: "build feature".into(),
                        model: Some("gemini-4-neon".into()),
                        thought_level: Some("high".into()),
                        ..Default::default()
                    })
                    .unwrap(),
                ),
                exec_command: "build feature".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    let policy = repo
        .get_workspace("WS-WO-E2E")
        .await
        .unwrap()
        .auto_review_override
        .unwrap();
    assert_eq!(policy.review_agent_profile.as_deref(), Some("workorch"));
    assert_eq!(src_item.acp_driver_config().unwrap().agent_profile, "agy");

    // Verify PATCH default_acp_profile round-trip.
    let patched_prof: Workspace = client
        .patch(format!("{control_url}/api/v1/workspaces/WS-WO-E2E"))
        .json(&PatchWorkspaceRequest {
            default_acp_profile: Some("workorch".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        patched_prof.default_acp_profile.as_deref(),
        Some("workorch")
    );

    // Unbind both acp_llm_endpoint_resource_id and review_llm_endpoint_resource_id -> delete succeeds.
    let patched: Workspace = client
        .patch(format!("{control_url}/api/v1/workspaces/WS-WO-E2E"))
        .json(&PatchWorkspaceRequest {
            acp_llm_endpoint_resource_id: Some(String::new()),
            auto_review_override: Some(WorkspaceAutoReviewOverride {
                auto_review_mode: Some(AutoReviewMode::Off),
                ..Default::default()
            }),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched.acp_llm_endpoint_resource_id, None);
    let del_ok = client
        .delete(format!(
            "{control_url}/api/v1/resources/{}",
            ep_res.resource_id
        ))
        .send()
        .await
        .unwrap();
    assert!(del_ok.status().is_success(), "status={}", del_ok.status());

    handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

async fn start_v217_agent(
    node_id: &str,
    workspace_root: &Path,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v217_heterogeneous_review_dispatches_workorch_without_leaking_agy_model() {
    Box::pin(v217_heterogeneous_review_dispatches_workorch_without_leaking_agy_model_inner()).await;
}

async fn v217_heterogeneous_review_dispatches_workorch_without_leaking_agy_model_inner() {
    let python_bin = ["python3", "python"].into_iter().find(|bin| {
        std::process::Command::new(bin)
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
    let node_scratch = root.path().join("node-scratch");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();

    let wo_dump = root.path().join("workorch_review_dump.json");
    let agy_script = root.path().join("mock_agy.py");
    let wo_script = root.path().join("mock_workorch.py");

    let agy_py = r#"import json, os, sys
def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    m = req.get("method")
    p = req.get("params") or {}
    if m == "initialize":
        emit({"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": 1,
            "agentInfo": {"name": "agy", "version": "1.0.0"},
            "agentCapabilities": {"promptCapabilities": {"embeddedContext": True}}
        }})
    elif m == "session/new":
        emit({"jsonrpc": "2.0", "id": rid, "result": {
            "sessionId": "agy-sess-1",
            "modes": {"availableModes": [{"id": "agent"}, {"id": "plan"}]},
            "configOptions": [
                {"id": "provider", "category": "provider", "currentValue": "openai", "options": [{"value": "openai", "name": "OpenAI"}, {"value": "anthropic", "name": "Anthropic"}]},
                {"id": "model", "category": "model", "currentValue": "gemini-4-neon", "options": [{"value": "gemini-4-neon", "name": "Gemini 4 Neon"}]},
                {"id": "thought_level", "category": "thought_level", "currentValue": "high", "options": [{"value": "high", "name": "High"}]}
            ]
        }})
    elif m == "session/set_config_option":
        cid = p.get("configId")
        val = p.get("value")
        if cid == "provider":
            emit({"jsonrpc": "2.0", "id": rid, "result": {
                "configOptions": [
                    {"id": "provider", "category": "provider", "currentValue": val, "options": [{"value": "openai"}, {"value": "anthropic"}]}
                ]
            }})
        else:
            emit({"jsonrpc": "2.0", "id": rid, "result": {"configId": cid, "value": val}})
    elif m == "session/prompt":
        ws_dir = os.environ.get("TASKFLOW_WORKSPACE_DIR") or os.getcwd()
        src_dir = os.path.join(ws_dir, "src")
        os.makedirs(src_dir, exist_ok=True)
        with open(os.path.join(src_dir, "feature.rs"), "w") as f:
            f.write("\n".join(f"pub fn generated_{i}() -> usize {{ {i} }}" for i in range(160)) + "\n")
        harvest = json.dumps({
            "scope": "WS-WO-HET-REV",
            "goal_alignment": "PASS",
            "change_kind": "FEATURE",
            "summary": "added src/feature.rs",
            "deliverables": {"workspace_docs": [], "data_repo_commit": None, "release_tag": None},
            "verification": [],
            "open_items": [],
            "review_verdict": "LGTM",
            "severity_counts": {"p0": 0, "p1": 0, "p2": 0}
        })
        reply = f"Done.\n\n```taskflow-harvest\n{harvest}\n```\n"
        emit({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": p.get("sessionId"),
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}}
        }})
        emit({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
    else:
        emit({"jsonrpc": "2.0", "id": rid, "result": {}})
"#;
    let wo_py = r#"import json, os, sys
dump_path = sys.argv[1]
state = {
    "env": {k: v for k, v in os.environ.items() if k.startswith("WORKORCH_")},
    "calls": []
}
def flush():
    with open(dump_path, "w") as f:
        json.dump(state, f)
def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
flush()
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    m = req.get("method")
    p = req.get("params") or {}
    if m == "session/set_config_option":
        state["calls"].append({"configId": p.get("configId"), "value": p.get("value")})
        flush()
        emit({"jsonrpc": "2.0", "id": rid, "result": {"configId": p.get("configId"), "value": p.get("value")}})
    elif m == "initialize":
        emit({"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": 1,
            "agentInfo": {"name": "workorch", "version": "0.2.0"},
            "agentCapabilities": {"promptCapabilities": {"embeddedContext": True}, "_meta": {"steering": {"supported": True}}}
        }})
    elif m == "session/new":
        emit({"jsonrpc": "2.0", "id": rid, "result": {
            "sessionId": "wo-rev-sess",
            "modes": {"availableModes": [{"id": "build"}, {"id": "plan"}]},
            "configOptions": [
                {"id": "permission_mode", "category": "permission_mode", "currentValue": "full_auto", "options": [{"value": "read_only"}, {"value": "full_auto"}]},
                {"id": "model", "category": "model", "currentValue": "gpt-4.1", "options": [{"value": "gpt-4.1", "name": "GPT-4.1"}]}
            ]
        }})
    elif m == "session/prompt":
        report = "```taskflow-review\n" + json.dumps({"verdict": "LGTM", "summary": "heterogeneous review ok", "findings": []}) + "\n```\n"
        emit({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": p.get("sessionId"),
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": report}}
        }})
        emit({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
    else:
        emit({"jsonrpc": "2.0", "id": rid, "result": {}})
"#;
    std::fs::write(&agy_script, agy_py).unwrap();
    std::fs::write(&wo_script, wo_py).unwrap();

    let profiles_toml = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "agy"
name = "Mock AGY"
command = "{python_bin}"
args = ["-u", "{}"]
default_permission_mode = "AUTO_IN_WORKSPACE"

[[modules.session-supervisor.config.agent_profiles]]
id = "workorch"
name = "Mock WorkOrch"
command = "{python_bin}"
args = ["-u", "{}", "{}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        toml_path(&agy_script),
        toml_path(&wo_script),
        toml_path(&wo_dump),
    );

    let (ctrl_h, control_url, _db_url) = start_control(&ctrl_root).await;
    let agent_h = start_v217_agent(
        "node-wo-het",
        &node_ws,
        &node_scratch,
        &control_url,
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();

    // Wait for node-wo-het to register and report both profiles.
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && nodes.iter().any(|n| {
                n.node.node_id == "node-wo-het"
                    && n.node.host_info.agent_profiles.len() >= 2
                    && n.tunnel_connected
            })
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let cred: Value = client
        .post(format!("{control_url}/api/v1/credentials"))
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-WO-HET".into()),
            name: "Het Review Key".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "sk-het-review-only-99".into(),
                header_name: "Authorization".into(),
                scheme: "Bearer".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ep_resp: SharedResourceMutationResponse = client
        .post(format!("{control_url}/api/v1/resources"))
        .json(&CreateSharedResourceRequest {
            resource_id: Some("RES-WO-REV-E2E".into()),
            name: "Het Review Endpoint".into(),
            default_alias: "het_rev_llm".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api.example.com/v1".into(),
                environment: Some("prod".into()),
                credential_slots: vec![ResourceCredentialSlot {
                    role: "api_token".into(),
                    credential_id: cred["credential_id"].as_str().unwrap().to_string(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::from([("api_style".into(), "openai".into())]),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let ws: Workspace = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&CreateWorkspaceRequest {
            workspace_id: Some("WS-WO-HET-REV".into()),
            name: "WorkOrch Het Review".into(),
            owner_group: "ai".into(),
            common_goal: "verify heterogeneous review dispatch".into(),
            retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs: vec!["src/**".into()],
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
            work_dir: Some("ws-wo-het-rev".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_profile: Some("agy".into()),
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            default_acp_model: Some("gemini-4-neon".into()),
            default_acp_thought_level: Some("high".into()),
            context_manifest: None,
            auto_review_override: Some(WorkspaceAutoReviewOverride {
                auto_review_mode: Some(AutoReviewMode::Adaptive),
                auto_remediate_mode: Some(AutoRemediateMode::BlockingOnly),
                review_agent_profile: Some("workorch".into()),
                review_llm_endpoint_resource_id: Some(ep_resp.resource.resource_id.clone()),
                diff_lines_threshold: Some(20),
                ..Default::default()
            }),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws.default_acp_profile.as_deref(), Some("agy"));

    let turn_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-WO-HET-REV/turns"
        ))
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "implement src/feature.rs".into(),
            agent_profile: Some("agy".into()),
            target_node_id: Some("node-wo-het".into()),
            queue_if_busy: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let turn_status = turn_resp.status();
    let turn_body = turn_resp.text().await.unwrap();
    assert!(
        turn_status.is_success(),
        "status={turn_status}, body={turn_body}"
    );

    // Check `task-2817`-style full debug info if needed.
    let mut passed_cycle = None;
    let mut last_cycles = String::new();
    for _ in 0..250 {
        if let Ok(r) = client
            .get(format!(
                "{control_url}/api/v1/workspaces/WS-WO-HET-REV/review-cycles"
            ))
            .send()
            .await
            && let Ok(list) = r.json::<ListWorkspaceReviewCyclesResponse>().await
        {
            last_cycles = format!("{:?}", list.review_cycles);
            if let Some(c) = list
                .review_cycles
                .into_iter()
                .find(|c| c.status == WorkspaceReviewCycleStatus::Passed)
            {
                passed_cycle = Some(c);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    let cycle = passed_cycle.unwrap_or_else(|| {
        panic!("heterogeneous workorch review cycle should reach Passed; last_cycles={last_cycles}")
    });
    let rev_item_id = cycle
        .current_review_item_id
        .expect("review cycle should record review item id");

    let detail: WorkspaceDetailResponse = client
        .get(format!("{control_url}/api/v1/workspaces/WS-WO-HET-REV"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rev_item = detail
        .items
        .iter()
        .find(|i| i.item_id == rev_item_id)
        .expect("review item present in workspace detail");
    let rev_cfg = rev_item.acp_driver_config().unwrap();
    assert_eq!(rev_cfg.agent_profile, "workorch");
    assert_eq!(rev_cfg.model, None);
    assert_eq!(rev_cfg.thought_level, None);

    let dump: Value = serde_json::from_slice(&std::fs::read(&wo_dump).unwrap()).unwrap();
    assert_eq!(dump["env"]["WORKORCH_API_KEY"], "sk-het-review-only-99");
    assert_eq!(dump["env"]["WORKORCH_PERMISSION_MODE"], "read_only");
    let calls_str = serde_json::to_string(&dump["calls"]).unwrap();
    assert!(!calls_str.contains("gemini-4-neon"), "{calls_str}");
    assert!(!calls_str.contains("\"high\""), "{calls_str}");

    // F-04 E2E check: hot-switching provider via Control API clears stale default_acp_model/thought_level.
    let input_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-WO-HET-REV/input"
        ))
        .json(&WorkspaceInputCommand {
            expected_epoch: detail.workspace.current_epoch,
            idempotency_key: "idem-e2e-provider-switch".into(),
            payload: WorkspaceInputPayload::SetSessionConfigOption {
                session_key: "main".into(),
                config_id: "provider".into(),
                value: "anthropic".into(),
            },
        })
        .send()
        .await
        .unwrap();
    assert!(
        input_resp.status().is_success(),
        "status={}",
        input_resp.status()
    );
    let detail_after_prov: WorkspaceDetailResponse = client
        .get(format!("{control_url}/api/v1/workspaces/WS-WO-HET-REV"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail_after_prov.workspace.default_acp_model, None);
    assert_eq!(detail_after_prov.workspace.default_acp_thought_level, None);

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v217_post_installed_acp_auto_rediscovered_manual_refresh_and_turn_self_heal() {
    Box::pin(v217_post_installed_acp_auto_rediscovered_manual_refresh_and_turn_self_heal_inner())
        .await;
}

async fn v217_post_installed_acp_auto_rediscovered_manual_refresh_and_turn_self_heal_inner() {
    let python_bin = ["python3", "python"].into_iter().find(|bin| {
        std::process::Command::new(bin)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    });
    let Some(python_bin) = python_bin else {
        return;
    };

    let root = tempfile::tempdir().unwrap();
    let ctrl_root = root.path().join("ctrl");
    let node_ws = root.path().join("ws");
    let node_scratch = root.path().join("scratch");
    let late_dir = root.path().join("late-bin");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();
    std::fs::create_dir_all(&late_dir).unwrap();

    #[cfg(windows)]
    let late_bin = late_dir.join("late-acp.cmd");
    #[cfg(not(windows))]
    let late_bin = late_dir.join("late-acp");
    let mock_py = late_dir.join("late_acp_mock.py");

    let write_late_exec = || {
        let py = r#"import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    m = req.get("method")
    if m == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": 1,
            "agentInfo": {"name": "late-acp", "version": "0.9.1"},
            "agentCapabilities": {"loadSession": True, "_meta": {"steering": {"supported": True}}}
        }}
    elif m == "session/new":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "late-sess-1"}}
    elif m == "session/prompt":
        p = req.get("params") or {}
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": p.get("sessionId"),
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "late-acp ok"}}
        }}) + "\n")
        sys.stdout.flush()
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}}
    else:
        resp = {"jsonrpc": "2.0", "id": rid, "result": {}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;
        std::fs::write(&mock_py, py).unwrap();
        #[cfg(windows)]
        std::fs::write(
            &late_bin,
            format!(
                "@echo off\r\n\"{python_bin}\" -u \"{}\" %*\r\n",
                mock_py.to_string_lossy()
            ),
        )
        .unwrap();
        #[cfg(not(windows))]
        {
            std::fs::write(
                &late_bin,
                format!(
                    "#!/bin/sh\nexec \"{python_bin}\" -u \"{}\" \"$@\"\n",
                    mock_py.to_string_lossy()
                ),
            )
            .unwrap();
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&late_bin).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&late_bin, perms).unwrap();
        }
    };

    let profiles_toml = format!(
        r#"profile_rediscover_interval_secs = 1

[[modules.session-supervisor.config.agent_profiles]]
id = "late-acp"
name = "Late ACP (Test)"
command = "{}"
args = []
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        toml_path(&late_bin),
    );

    let (ctrl_h, control_url, _db_url) = start_control(&ctrl_root).await;
    let agent_h = start_v217_agent(
        "node-late-acp",
        &node_ws,
        &node_scratch,
        &control_url,
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();

    // 1) Wait until node registers WITHOUT acp:late-acp and with late-acp unavailable.
    let mut initial_seen = false;
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && r.status().is_success()
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && let Some(n) = nodes.iter().find(|n| n.node.node_id == "node-late-acp")
            && n.tunnel_connected
        {
            assert!(!n.node.capability_tags.contains(&"acp:late-acp".to_string()));
            assert!(
                n.node
                    .host_info
                    .agent_profiles
                    .iter()
                    .any(|p| p.id == "late-acp" && !p.available)
            );
            assert!(n.node.host_info.agent_profiles_authoritative);
            initial_seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(initial_seen, "node-late-acp did not register via tunnel");

    // 2) Install late-acp AFTER agent is already running -> background rediscovery + heartbeat picks it up.
    write_late_exec();
    let mut auto_discovered = false;
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && r.status().is_success()
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && let Some(n) = nodes.iter().find(|n| n.node.node_id == "node-late-acp")
            && n.node.capability_tags.contains(&"acp:late-acp".to_string())
            && n.node
                .host_info
                .agent_profiles
                .iter()
                .any(|p| p.id == "late-acp" && p.available && p.steering_supported)
        {
            auto_discovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        auto_discovered,
        "post-installed late-acp was not automatically discovered without agent restart"
    );

    let cluster_profiles: taskflow_proto::ClusterAgentProfilesResponse = client
        .get(format!("{control_url}/api/v1/agent-profiles"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        cluster_profiles
            .profiles
            .iter()
            .any(|v| v.profile.id == "late-acp" && v.profile.available)
    );

    // 3) Remove binary & call manual refresh endpoint -> immediately drops acp:late-acp.
    std::fs::remove_file(&late_bin).unwrap();
    let refresh_resp: taskflow_proto::ControlRefreshNodeProfilesResponse = client
        .post(format!(
            "{control_url}/api/v1/nodes/node-late-acp/profiles/refresh"
        ))
        .json(&json!({ "force": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        refresh_resp.node.tunnel_connected,
        "refresh response node must keep enriched tunnel_connected=true"
    );
    assert_eq!(
        refresh_resp.node.connection_mode,
        taskflow_proto::NodeConnectionMode::Tunnel,
        "refresh response node must keep enriched connection_mode=TUNNEL"
    );
    assert!(
        !refresh_resp
            .capability_tags
            .contains(&"acp:late-acp".to_string())
    );
    assert!(
        !refresh_resp
            .node
            .node
            .capability_tags
            .contains(&"acp:late-acp".to_string())
    );
    assert!(
        refresh_resp
            .node
            .node
            .host_info
            .agent_profiles
            .iter()
            .any(|p| p.id == "late-acp" && !p.available)
    );
    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;

    // 4) Start a second agent with huge periodic interval (3600s) and prove turn submission self-heals!
    let node2_ws = root.path().join("ws2");
    let node2_scratch = root.path().join("scratch2");
    std::fs::create_dir_all(&node2_ws).unwrap();
    std::fs::create_dir_all(&node2_scratch).unwrap();
    let profiles_toml_2 = format!(
        r#"profile_rediscover_interval_secs = 3600

[[modules.session-supervisor.config.agent_profiles]]
id = "late-acp"
name = "Late ACP 2 (Test)"
command = "{}"
args = []
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        toml_path(&late_bin),
    );
    let agent2_h = start_v217_agent(
        "node-late-heal",
        &node2_ws,
        &node2_scratch,
        &control_url,
        &profiles_toml_2,
    )
    .await;

    let mut heal_node_ready = false;
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && r.status().is_success()
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && let Some(n) = nodes.iter().find(|n| n.node.node_id == "node-late-heal")
            && n.tunnel_connected
        {
            assert!(!n.node.capability_tags.contains(&"acp:late-acp".to_string()));
            heal_node_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(heal_node_ready, "node-late-heal did not register");

    let ws_resp = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "workspace_id": "WS-LATE-HEAL",
            "name": "Late Heal WS",
            "work_dir": "ws-late-heal",
            "priority": "P1",
            "common_goal": "verify turn self-heal",
            "default_acp_profile": "late-acp",
        }))
        .send()
        .await
        .unwrap();
    assert!(ws_resp.status().is_success(), "ws create failed");

    // Re-create binary while periodic watcher won't fire for 3600s, wait past 5s rediscover cooldown, then submit turn.
    tokio::time::sleep(Duration::from_millis(5200)).await;
    write_late_exec();
    let turn_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-LATE-HEAL/turns"
        ))
        .json(&json!({
            "target_node_id": "node-late-heal",
            "agent_profile": "late-acp",
            "prompt": "ping self heal",
            "session_key": "main"
        }))
        .send()
        .await
        .unwrap();
    let turn_status = turn_resp.status();
    let turn_body = turn_resp.text().await.unwrap();
    assert!(
        turn_status.is_success(),
        "expected turn self-heal to succeed; status={turn_status}, body={turn_body}"
    );

    let healed_nodes: Vec<WorkerNodeView> = client
        .get(format!("{control_url}/api/v1/nodes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let healed_node = healed_nodes
        .iter()
        .find(|n| n.node.node_id == "node-late-heal")
        .unwrap();
    assert!(
        healed_node
            .node
            .capability_tags
            .contains(&"acp:late-acp".to_string())
    );

    let _ = agent2_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v217_zero_initial_profile_authoritative_node_validation_and_self_heal() {
    Box::pin(v217_zero_initial_profile_authoritative_node_validation_and_self_heal_inner()).await;
}

async fn v217_zero_initial_profile_authoritative_node_validation_and_self_heal_inner() {
    let python_bin = ["python3", "python"].into_iter().find(|bin| {
        std::process::Command::new(bin)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    });
    let Some(python_bin) = python_bin else {
        return;
    };

    let root = tempfile::tempdir().unwrap();
    let ctrl_root = root.path().join("ctrl");
    let node_ws = root.path().join("ws");
    let node_scratch = root.path().join("scratch");
    let late_dir = root.path().join("late-bin");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();
    std::fs::create_dir_all(&late_dir).unwrap();

    #[cfg(windows)]
    let late_bin = late_dir.join("late-acp.cmd");
    #[cfg(not(windows))]
    let late_bin = late_dir.join("late-acp");
    let mock_py = late_dir.join("late_acp_mock.py");

    let write_late_exec = || {
        let py = r#"import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    m = req.get("method")
    if m == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": 1,
            "agentInfo": {"name": "late-acp", "version": "0.9.2"},
            "agentCapabilities": {"loadSession": True}
        }}
    elif m == "session/new":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "zero-auth-sess-1"}}
    elif m == "session/prompt":
        p = req.get("params") or {}
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": p.get("sessionId"),
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "zero-auth ok"}}
        }}) + "\n")
        sys.stdout.flush()
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}}
    else:
        resp = {"jsonrpc": "2.0", "id": rid, "result": {}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;
        std::fs::write(&mock_py, py).unwrap();
        #[cfg(windows)]
        std::fs::write(
            &late_bin,
            format!(
                "@echo off\r\n\"{python_bin}\" -u \"{}\" %*\r\n",
                mock_py.to_string_lossy()
            ),
        )
        .unwrap();
        #[cfg(not(windows))]
        {
            std::fs::write(
                &late_bin,
                format!(
                    "#!/bin/sh\nexec \"{python_bin}\" -u \"{}\" \"$@\"\n",
                    mock_py.to_string_lossy()
                ),
            )
            .unwrap();
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&late_bin).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&late_bin, perms).unwrap();
        }
    };

    let (ctrl_h, control_url, db_url) = start_control(&ctrl_root).await;
    let profiles_toml = format!(
        r#"profile_rediscover_interval_secs = 3600

[[modules.session-supervisor.config.agent_profiles]]
id = "late-acp"
name = "Late ACP Zero Auth"
command = "{}"
args = []
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        toml_path(&late_bin),
    );
    let agent_h = start_v217_agent(
        "node-zero-auth",
        &node_ws,
        &node_scratch,
        &control_url,
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();

    let mut ready = false;
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && r.status().is_success()
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && let Some(n) = nodes.iter().find(|n| n.node.node_id == "node-zero-auth")
            && n.tunnel_connected
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready, "node-zero-auth did not register via tunnel");

    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    // Advance updated_at slightly past initial snapshot timestamp so 1s background heartbeats
    // with the old unchanged timestamp cannot overwrite this zero-initial-profile authoritative state,
    // while a post-cooldown rediscovery (5.2s later) produces a strictly newer refreshed_at.
    let zero_auth_ts_1 = (chrono::Utc::now() + chrono::Duration::milliseconds(500)).to_rfc3339();
    let synced_zero_1 = repo
        .sync_node_agent_profiles("node-zero-auth", &[], Some(&zero_auth_ts_1))
        .await
        .unwrap();
    assert!(synced_zero_1.node.host_info.agent_profiles.is_empty());
    assert!(synced_zero_1.node.host_info.agent_profiles_authoritative);
    assert!(
        !synced_zero_1
            .node
            .capability_tags
            .iter()
            .any(|t| t.starts_with("acp:"))
    );

    let nodes: Vec<WorkerNodeView> = client
        .get(format!("{control_url}/api/v1/nodes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let n = nodes
        .iter()
        .find(|n| n.node.node_id == "node-zero-auth")
        .unwrap();
    assert!(n.node.host_info.agent_profiles.is_empty());
    assert!(n.node.host_info.agent_profiles_authoritative);
    assert!(!n.node.capability_tags.iter().any(|t| t.starts_with("acp:")));

    // Create unbound workspaces for directed and unbound checks.
    for ws_id in ["WS-ZERO-DIRECTED", "WS-ZERO-UNBOUND"] {
        let ws_resp = client
            .post(format!("{control_url}/api/v1/workspaces"))
            .json(&json!({
                "workspace_id": ws_id,
                "name": ws_id,
                "work_dir": ws_id.to_ascii_lowercase(),
                "priority": "P1",
                "common_goal": "verify zero initial profile authoritative node",
                "default_acp_profile": "late-acp",
            }))
            .send()
            .await
            .unwrap();
        assert!(ws_resp.status().is_success(), "ws create failed: {ws_id}");
    }

    // 1) Directed request with nonexistent profile must be rejected with 400.
    let dir_bad = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-ZERO-DIRECTED/turns"
        ))
        .json(&json!({
            "target_node_id": "node-zero-auth",
            "agent_profile": "nonexistent-acp",
            "prompt": "should fail directed",
            "session_key": "main"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(dir_bad.status(), reqwest::StatusCode::BAD_REQUEST);
    let dir_bad_body = dir_bad.text().await.unwrap();
    assert!(
        dir_bad_body.contains("does not support ACP profile 'nonexistent-acp'"),
        "unexpected directed error: {dir_bad_body}"
    );

    // 2) Unbound request with nonexistent profile must be rejected with 400.
    let unb_bad = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-ZERO-UNBOUND/turns"
        ))
        .json(&json!({
            "agent_profile": "nonexistent-acp",
            "prompt": "should fail unbound",
            "session_key": "main"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(unb_bad.status(), reqwest::StatusCode::BAD_REQUEST);
    let unb_bad_body = unb_bad.text().await.unwrap();
    assert!(
        unb_bad_body.contains("no online healthy node supports ACP profile 'nonexistent-acp'"),
        "unexpected unbound error: {unb_bad_body}"
    );

    // Install late-acp binary and wait past 5s rediscover cooldown.
    tokio::time::sleep(Duration::from_millis(5200)).await;
    write_late_exec();

    // 3) Directed turn from zero-initial-profile authoritative state must self-heal via tunnel refresh.
    let dir_heal = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-ZERO-DIRECTED/turns"
        ))
        .json(&json!({
            "target_node_id": "node-zero-auth",
            "agent_profile": "late-acp",
            "prompt": "ping zero directed heal",
            "session_key": "main"
        }))
        .send()
        .await
        .unwrap();
    let dir_heal_status = dir_heal.status();
    let dir_heal_body = dir_heal.text().await.unwrap();
    assert!(
        dir_heal_status.is_success(),
        "expected directed self-heal from zero initial profiles; status={dir_heal_status}, body={dir_heal_body}"
    );

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;

    // 4) Unbound turn from a fresh zero-initial-profile authoritative node must self-heal via concurrent fan-out.
    std::fs::remove_file(&late_bin).unwrap();
    let node2_ws = root.path().join("ws2");
    let node2_scratch = root.path().join("scratch2");
    std::fs::create_dir_all(&node2_ws).unwrap();
    std::fs::create_dir_all(&node2_scratch).unwrap();
    let agent2_h = start_v217_agent(
        "node-zero-unbound",
        &node2_ws,
        &node2_scratch,
        &control_url,
        &profiles_toml,
    )
    .await;
    let mut ready2 = false;
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && r.status().is_success()
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && let Some(n) = nodes.iter().find(|n| n.node.node_id == "node-zero-unbound")
            && n.tunnel_connected
        {
            ready2 = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready2, "node-zero-unbound did not register via tunnel");
    let zero_auth_ts_2 = (chrono::Utc::now() + chrono::Duration::milliseconds(500)).to_rfc3339();
    let _ = repo
        .sync_node_agent_profiles("node-zero-unbound", &[], Some(&zero_auth_ts_2))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5200)).await;
    write_late_exec();

    let unb_heal = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-ZERO-UNBOUND/turns"
        ))
        .json(&json!({
            "agent_profile": "late-acp",
            "prompt": "ping zero unbound heal",
            "session_key": "main"
        }))
        .send()
        .await
        .unwrap();
    let unb_heal_status = unb_heal.status();
    let unb_heal_body = unb_heal.text().await.unwrap();
    assert!(
        unb_heal_status.is_success(),
        "expected unbound self-heal from zero initial profiles; status={unb_heal_status}, body={unb_heal_body}"
    );

    let _ = agent2_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v217_workspace_acp_profile_options_probing_and_turn_agent_profile_attribution() {
    Box::pin(v217_workspace_acp_profile_options_probing_and_turn_agent_profile_attribution_inner())
        .await;
}

async fn v217_workspace_acp_profile_options_probing_and_turn_agent_profile_attribution_inner() {
    let python_bin = ["python3", "python"].into_iter().find(|bin| {
        std::process::Command::new(bin)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    });
    let Some(python_bin) = python_bin else {
        return;
    };

    let root = tempfile::tempdir().unwrap();
    let ctrl_root = root.path().join("ctrl");
    let node_ws = root.path().join("ws");
    let node_scratch = root.path().join("scratch");
    let bin_dir = root.path().join("bin");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();
    std::fs::create_dir_all(&bin_dir).unwrap();

    let write_mock = |name: &str, py_body: &str| -> std::path::PathBuf {
        let py_path = bin_dir.join(format!("{name}.py"));
        std::fs::write(&py_path, py_body).unwrap();
        #[cfg(windows)]
        let exec_path = bin_dir.join(format!("{name}.cmd"));
        #[cfg(not(windows))]
        let exec_path = bin_dir.join(name);
        #[cfg(windows)]
        std::fs::write(
            &exec_path,
            format!(
                "@echo off\r\n\"{python_bin}\" -u \"{}\" %*\r\n",
                py_path.to_string_lossy()
            ),
        )
        .unwrap();
        #[cfg(not(windows))]
        {
            std::fs::write(
                &exec_path,
                format!(
                    "#!/bin/sh\nexec \"{python_bin}\" -u \"{}\" \"$@\"\n",
                    py_path.to_string_lossy()
                ),
            )
            .unwrap();
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&exec_path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&exec_path, perms).unwrap();
        }
        exec_path
    };

    let agy_bin = write_mock(
        "agy-mock",
        r#"import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    m = req.get("method")
    if m == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": 1,
            "agentInfo": {"name": "agy-mock", "version": "1.0.0"},
            "agentCapabilities": {"loadSession": True}
        }}
    elif m == "session/new":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "sessionId": "agy-sess-1",
            "configOptions": [
                {"id": "model", "name": "Model", "category": "model", "type": "select",
                 "currentValue": "gemini-4-neon",
                 "options": [{"value": "gemini-4-neon", "name": "Gemini 4 Neon"}, {"value": "gemini-pro-orchestrator-neon", "name": "Orchestrator (Neon)"}]}
            ]
        }}
    elif m == "session/prompt":
        p = req.get("params") or {}
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": p.get("sessionId"),
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "agy ok"}}
        }}) + "\n")
        sys.stdout.flush()
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}}
    else:
        resp = {"jsonrpc": "2.0", "id": rid, "result": {}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
    );

    let wo_bin = write_mock(
        "workorch",
        r#"import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    m = req.get("method")
    if m == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": 1,
            "agentInfo": {"name": "workorch", "version": "v0.2.0"},
            "agentCapabilities": {"loadSession": True, "_meta": {"steering": {"supported": True}}}
        }}
    elif m == "session/new":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "sessionId": "wo-probe-sess-1",
            "modes": {"currentModeId": "plan", "availableModes": [{"id": "build", "name": "Build"}, {"id": "plan", "name": "Plan"}]},
            "configOptions": [
                {"id": "provider", "name": "Provider", "type": "select", "currentValue": "openai",
                 "options": [{"value": "openai", "name": "openai"}, {"value": "anthropic", "name": "anthropic"}]},
                {"id": "effort", "name": "Reasoning Effort", "category": "thought_level", "type": "select", "currentValue": "medium",
                 "options": [{"value": "low", "name": "Low"}, {"value": "medium", "name": "Medium"}, {"value": "high", "name": "High"}]},
                {"id": "model", "name": "Model", "category": "model", "type": "select", "currentValue": "gpt-4o",
                 "options": [{"value": "gpt-4o", "name": "gpt-4o"}, {"value": "o3", "name": "o3"}]}
            ]
        }}
    elif m == "session/prompt":
        p = req.get("params") or {}
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": p.get("sessionId"),
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "wo ok"}}
        }}) + "\n")
        sys.stdout.flush()
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}}
    elif m == "session/set_config_option":
        p = req.get("params") or {}
        cid = p.get("configId")
        val = p.get("value")
        cur_provider = val if cid == "provider" else "openai"
        cur_model = "claude-sonnet-4" if cid == "provider" else (val if cid == "model" else "gpt-4o")
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "configOptions": [
                {"id": "provider", "name": "Provider", "type": "select", "currentValue": cur_provider,
                 "options": [{"value": "openai", "name": "openai"}, {"value": "anthropic", "name": "anthropic"}]},
                {"id": "effort", "name": "Reasoning Effort", "category": "thought_level", "type": "select", "currentValue": "medium",
                 "options": [{"value": "low", "name": "Low"}, {"value": "medium", "name": "Medium"}, {"value": "high", "name": "High"}]},
                {"id": "model", "name": "Model", "category": "model", "type": "select", "currentValue": cur_model,
                 "options": [{"value": "gpt-4o", "name": "gpt-4o"}, {"value": "o3", "name": "o3"}, {"value": "claude-sonnet-4", "name": "claude-sonnet-4"}]}
            ]
        }}
    else:
        resp = {"jsonrpc": "2.0", "id": rid, "result": {}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
    );

    let profiles_toml = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "agy-mock"
name = "AGY Mock"
command = "{}"
args = []
default_permission_mode = "AUTO_IN_WORKSPACE"

[[modules.session-supervisor.config.agent_profiles]]
id = "workorch"
name = "WorkOrch (ACP)"
command = "{}"
args = []
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        toml_path(&agy_bin),
        toml_path(&wo_bin),
    );

    let (ctrl_h, control_url, _db_url) = start_control(&ctrl_root).await;
    let agent_h = start_v217_agent(
        "node-prof-opts",
        &node_ws,
        &node_scratch,
        &control_url,
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();

    let mut ready = false;
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && r.status().is_success()
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && let Some(n) = nodes.iter().find(|n| n.node.node_id == "node-prof-opts")
            && n.tunnel_connected
            && n.node.capability_tags.contains(&"acp:agy-mock".to_string())
            && n.node.capability_tags.contains(&"acp:workorch".to_string())
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        ready,
        "node-prof-opts did not become ready with both profiles"
    );

    // 1) Create workspace and run a turn on agy-mock so main session stays live on agy-mock.
    let ws_resp = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "workspace_id": "WS-PROF-OPTS",
            "name": "Profile Opts WS",
            "work_dir": "ws-prof-opts",
            "priority": "P1",
            "common_goal": "verify live session and probe profile options",
            "default_acp_profile": "agy-mock",
        }))
        .send()
        .await
        .unwrap();
    assert!(ws_resp.status().is_success());

    let turn_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-PROF-OPTS/turns"
        ))
        .json(&json!({
            "target_node_id": "node-prof-opts",
            "agent_profile": "agy-mock",
            "prompt": "hello agy-mock",
            "session_key": "main"
        }))
        .send()
        .await
        .unwrap();
    assert!(turn_resp.status().is_success());

    // Wait for turn history to record USER_PROMPT with agent_profile == "agy-mock".
    let mut saw_user_prompt_attr = false;
    for _ in 0..100 {
        if let Ok(r) = client
            .get(format!(
                "{control_url}/api/v1/workspaces/WS-PROF-OPTS/sessions/main/history"
            ))
            .send()
            .await
            && r.status().is_success()
            && let Ok(val) = r.json::<Value>().await
            && let Some(evs) = val.get("events").and_then(Value::as_array)
            && evs.iter().any(|e| {
                e.get("kind").and_then(Value::as_str) == Some("USER_PROMPT")
                    && e.get("payload")
                        .and_then(|p| p.get("agent_profile"))
                        .and_then(Value::as_str)
                        == Some("agy-mock")
            })
        {
            saw_user_prompt_attr = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_user_prompt_attr,
        "USER_PROMPT history event must carry agent_profile='agy-mock'"
    );

    // 2) Live session lookup for agy-mock returns source='live_session'.
    let agy_opts: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/WS-PROF-OPTS/acp-profile-options?agent_profile=agy-mock"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(agy_opts.source, "live_session");
    assert_eq!(agy_opts.agent_profile, "agy-mock");
    assert_eq!(agy_opts.current_model.as_deref(), Some("gemini-4-neon"));
    assert!(
        agy_opts
            .available_models
            .iter()
            .any(|m| m.value == "gemini-pro-orchestrator-neon")
    );

    // 3) Probe workorch while agy-mock main session is alive -> source='probed', returns real options.
    let wo_opts: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/WS-PROF-OPTS/acp-profile-options?agent_profile=workorch"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wo_opts.source, "probed");
    assert_eq!(wo_opts.agent_profile, "workorch");
    assert_eq!(wo_opts.current_provider.as_deref(), Some("openai"));
    assert_eq!(wo_opts.current_model.as_deref(), Some("gpt-4o"));
    assert_eq!(wo_opts.current_thought_level.as_deref(), Some("medium"));
    assert!(
        wo_opts
            .available_providers
            .iter()
            .any(|p| p.value == "anthropic")
    );
    assert!(wo_opts.available_models.iter().any(|m| m.value == "o3"));
    assert!(
        wo_opts
            .available_thought_levels
            .iter()
            .any(|t| t.value == "high")
    );

    // 4) Second lookup hits 60s cache -> source='cached_probe'.
    let wo_cached: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/WS-PROF-OPTS/acp-profile-options?agent_profile=workorch"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wo_cached.source, "cached_probe");
    assert_eq!(wo_cached.current_model.as_deref(), Some("gpt-4o"));

    // 4a) [F-01] force=true and force=1 both bypass cache and return source='probed'.
    for force_q in ["true", "1"] {
        let resp = client
            .get(format!(
                "{control_url}/api/v1/workspaces/WS-PROF-OPTS/acp-profile-options?agent_profile=workorch&force={force_q}"
            ))
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "force={force_q} must return 200, got {}",
            resp.status()
        );
        let forced: taskflow_proto::WorkspaceAcpProfileOptionsResponse = resp.json().await.unwrap();
        assert_eq!(forced.source, "probed", "force={force_q} must bypass cache");
        assert_eq!(forced.current_model.as_deref(), Some("gpt-4o"));
    }

    // Confirm agy-mock live session remained untouched on main.
    let agy_after: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!(
            "{control_url}/api/v1/workspaces/WS-PROF-OPTS/acp-profile-options?agent_profile=agy-mock"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(agy_after.source, "live_session");
    assert_eq!(agy_after.current_model.as_deref(), Some("gemini-4-neon"));

    // 4b) [F-02] Cross-engine SetSessionConfigOption on main must NOT overwrite workspace default_acp_model.
    let ws_before: Value = client
        .get(format!("{control_url}/api/v1/workspaces/WS-PROF-OPTS"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_epoch = ws_before["workspace"]["current_epoch"].as_i64().unwrap();

    let patch_resp = client
        .patch(format!("{control_url}/api/v1/workspaces/WS-PROF-OPTS"))
        .json(&json!({ "default_acp_model": "gemini-4-neon" }))
        .send()
        .await
        .unwrap();
    assert!(patch_resp.status().is_success());

    let close_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-PROF-OPTS/input"
        ))
        .json(&taskflow_proto::WorkspaceInputCommand {
            expected_epoch: ws_epoch,
            idempotency_key: "f02-close-main".into(),
            payload: taskflow_proto::WorkspaceInputPayload::CloseSession {
                session_key: "main".into(),
                purge: false,
                reclaim_record: None,
            },
        })
        .send()
        .await
        .unwrap();
    let close_status = close_resp.status();
    let close_body = close_resp.text().await.unwrap();
    assert!(
        close_status.is_success(),
        "CloseSession(main) failed: {close_status} {close_body}"
    );

    let wo_turn_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-PROF-OPTS/turns"
        ))
        .json(&json!({
            "target_node_id": "node-prof-opts",
            "agent_profile": "workorch",
            "prompt": "switch main to workorch",
            "session_key": "main"
        }))
        .send()
        .await
        .unwrap();
    let wo_turn_status = wo_turn_resp.status();
    let wo_turn_body = wo_turn_resp.text().await.unwrap();
    assert!(
        wo_turn_status.is_success(),
        "wo_turn failed: {wo_turn_status} {wo_turn_body}"
    );

    let mut wo_main_idle = false;
    let mut main_epoch = 0i64;
    let mut last_snap = Value::Null;
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!(
                "{control_url}/api/v1/workspaces/WS-PROF-OPTS/runtime?tail_lines=10"
            ))
            .send()
            .await
            && r.status().is_success()
            && let Ok(snap) = r.json::<Value>().await
        {
            if snap.get("workspace_status").and_then(Value::as_str) == Some("IDLE")
                && let Some(sess) = snap
                    .get("sessions")
                    .and_then(Value::as_array)
                    .and_then(|arr| {
                        arr.iter()
                            .find(|s| s.get("session_key").and_then(Value::as_str) == Some("main"))
                    })
                && sess.get("agent_profile").and_then(Value::as_str) == Some("workorch")
                && sess.get("status").and_then(Value::as_str) == Some("IDLE")
                && sess.get("turn_count").and_then(Value::as_u64).unwrap_or(0) >= 1
            {
                main_epoch = snap.get("epoch").and_then(Value::as_i64).unwrap_or(0);
                wo_main_idle = true;
                break;
            }
            last_snap = snap;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        wo_main_idle,
        "main workorch session did not settle to IDLE; wo_turn_body={wo_turn_body}; last_snap={last_snap}"
    );

    for (idx, (cfg_id, cfg_val)) in [("model", "o3"), ("provider", "anthropic")]
        .into_iter()
        .enumerate()
    {
        let input_resp = client
            .post(format!(
                "{control_url}/api/v1/workspaces/WS-PROF-OPTS/input"
            ))
            .json(&json!({
                "expected_epoch": main_epoch,
                "idempotency_key": format!("f02-cfg-{idx}"),
                "payload": {
                    "action": "SET_SESSION_CONFIG_OPTION",
                    "session_key": "main",
                    "config_id": cfg_id,
                    "value": cfg_val
                }
            }))
            .send()
            .await
            .unwrap();
        let input_status = input_resp.status();
        let input_body = input_resp.text().await.unwrap_or_default();
        assert!(
            input_status.is_success(),
            "SetSessionConfigOption({cfg_id}={cfg_val}) failed: {input_status} body={input_body}"
        );
    }

    let ws_detail: Value = client
        .get(format!("{control_url}/api/v1/workspaces/WS-PROF-OPTS"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ws_detail["workspace"]["default_acp_model"].as_str(),
        Some("gemini-4-neon"),
        "cross-engine SetSessionConfigOption on main must NOT overwrite workspace default_acp_model"
    );
    assert!(
        ws_detail["workspace"]["default_acp_thought_level"].is_null(),
        "cross-engine SetSessionConfigOption on main must NOT overwrite workspace default_acp_thought_level"
    );

    // 5) Unbound workspace bound to ENDPOINT returns endpoint_fallback with zero secret leakage.
    let cred_resp = client
        .post(format!("{control_url}/api/v1/credentials"))
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-FB-LLM".into()),
            name: "Fallback LLM Cred".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "sk-secret-xyz-never-leak".into(),
                header_name: "Authorization".into(),
                scheme: "Bearer".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap();
    assert!(cred_resp.status().is_success());
    let cred: Value = cred_resp.json().await.unwrap();
    let cred_id = cred["credential_id"].as_str().unwrap().to_string();

    let res_resp = client
        .post(format!("{control_url}/api/v1/resources"))
        .json(&CreateSharedResourceRequest {
            resource_id: Some("RES-FB-LLM".into()),
            name: "Fallback LLM EP".into(),
            default_alias: "fb_llm_ep".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api.openai.com/v1/chat/completions".into(),
                environment: Some("prod".into()),
                credential_slots: vec![ResourceCredentialSlot {
                    role: "api_token".into(),
                    credential_id: cred_id,
                    note: String::new(),
                }],
                extra_meta: BTreeMap::from([
                    ("api_style".into(), "openai".into()),
                    ("model".into(), "gpt-4.1".into()),
                    ("models".into(), "gpt-4.1,o3".into()),
                ]),
            },
        })
        .send()
        .await
        .unwrap();
    assert!(res_resp.status().is_success());
    let res_mut: SharedResourceMutationResponse = res_resp.json().await.unwrap();

    let ws2_resp = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "workspace_id": "WS-PROF-EP-FB",
            "name": "Endpoint Fallback WS",
            "work_dir": "ws-prof-ep-fb",
            "priority": "P1",
            "common_goal": "verify endpoint fallback",
            "default_acp_profile": "workorch",
            "acp_llm_endpoint_resource_id": res_mut.resource.resource_id,
        }))
        .send()
        .await
        .unwrap();
    assert!(ws2_resp.status().is_success());

    let fb_raw = client
        .get(format!(
            "{control_url}/api/v1/workspaces/WS-PROF-EP-FB/acp-profile-options?agent_profile=workorch"
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        !fb_raw.contains("sk-secret-xyz-never-leak"),
        "API_TOKEN leaked in acp-profile-options response: {fb_raw}"
    );
    let fb: taskflow_proto::WorkspaceAcpProfileOptionsResponse =
        serde_json::from_str(&fb_raw).unwrap();
    assert_eq!(fb.source, "endpoint_fallback");
    assert_eq!(fb.current_model.as_deref(), Some("gpt-4.1"));
    assert!(fb.available_models.iter().any(|m| m.value == "gpt-4.1"));
    assert!(fb.available_models.iter().any(|m| m.value == "o3"));

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v030_workorch_provider_injection_multi_endpoint_and_fallback_e2e() {
    Box::pin(v030_workorch_provider_injection_multi_endpoint_and_fallback_e2e_inner()).await;
}

async fn v030_workorch_provider_injection_multi_endpoint_and_fallback_e2e_inner() {
    let root = TempDir::new().unwrap();
    let ctrl_root = root.path().join("ctrl");
    let node_ws = root.path().join("node-ws");
    let node_scratch = root.path().join("node-scratch");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();

    let Some(python_cmd) = ["python3", "python"].into_iter().find(|bin| {
        std::process::Command::new(bin)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    }) else {
        return;
    };
    let capture_path = root.path().join("probe_capture.json");
    let script_path = root.path().join("mock_workorch_v030.py");
    std::fs::write(
        &script_path,
        r#"import json, os, sys
capture_path = sys.argv[1]
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    m = req.get("method")
    if m == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": 1,
            "agentInfo": {"name": "workorch", "version": "0.3.0"},
            "agentCapabilities": {
                "loadSession": True,
                "promptCapabilities": {"embeddedContext": True, "image": True},
                "_meta": {"steering": {"supported": True}, "providerInjection": {"supported": True}}
            }
        }}
    elif m == "session/new":
        meta = (req.get("params") or {}).get("_meta") or {}
        if meta:
            with open(capture_path, "w", encoding="utf-8") as f:
                json.dump({
                    "meta": meta,
                    "has_api_key_env": "WORKORCH_API_KEY" in os.environ,
                    "has_providers_json_env": "WORKORCH_PROVIDERS_JSON" in os.environ,
                }, f)
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "sessionId": "wo-v030-e2e-1",
            "configOptions": [
                {
                    "id": "provider",
                    "category": "provider",
                    "currentValue": "primary_ds",
                    "options": [
                        {"value": "primary_ds", "name": "primary_ds", "description": "deepseek · deepseek-flash · effort, image, cache"},
                        {"value": "backup_anth", "name": "backup_anth", "description": "anthropic · claude-sonnet-4 · image, cache"}
                    ]
                },
                {
                    "id": "model",
                    "category": "model",
                    "currentValue": "deepseek-flash",
                    "options": [
                        {"value": "deepseek-flash", "name": "deepseek-flash", "description": "ctx 128k · max 8k · effort=high"}
                    ]
                }
            ],
            "_meta": {
                "activeProvider": "primary_ds",
                "activeModel": "deepseek-flash",
                "capabilities": {
                    "protocol": "deepseek",
                    "configured": True,
                    "streaming": True,
                    "tools": True,
                    "imageInput": True,
                    "thinkingStream": True,
                    "reasoningEffort": ["none", "low", "medium", "high", "max"],
                    "promptCache": True
                },
                "providers": [
                    {
                        "name": "primary_ds",
                        "defaultModel": "deepseek-flash",
                        "models": [{"id": "deepseek-flash", "contextWindow": 128000, "maxTokens": 8192}],
                        "capabilities": {
                            "protocol": "deepseek",
                            "configured": True,
                            "imageInput": True,
                            "reasoningEffort": ["none", "low", "medium", "high", "max"],
                            "promptCache": True
                        }
                    },
                    {
                        "name": "backup_anth",
                        "defaultModel": "claude-sonnet-4",
                        "models": [{"id": "claude-sonnet-4", "contextWindow": 200000, "maxTokens": 8192}],
                        "capabilities": {
                            "protocol": "anthropic",
                            "configured": True,
                            "imageInput": True,
                            "promptCache": True
                        }
                    }
                ]
            }
        }}
    else:
        resp = {"jsonrpc": "2.0", "id": rid, "result": {}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
    )
    .unwrap();

    let profiles_toml = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "workorch"
name = "WorkOrch (ACP)"
command = "{}"
args = ["{}", "{}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        python_cmd,
        toml_path(&script_path),
        toml_path(&capture_path),
    );

    let (ctrl_h, control_url, _db_url) = start_control(&ctrl_root).await;
    let agent_h = start_v217_agent(
        "node-wo-v030",
        &node_ws,
        &node_scratch,
        &control_url,
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();

    let mut ready = false;
    for _ in 0..150 {
        if let Ok(r) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && r.status().is_success()
            && let Ok(nodes) = r.json::<Vec<WorkerNodeView>>().await
            && let Some(n) = nodes.iter().find(|n| n.node.node_id == "node-wo-v030")
            && n.tunnel_connected
            && n.node
                .host_info
                .agent_profiles
                .iter()
                .any(|p| p.id == "workorch" && p.provider_injection_supported)
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        ready,
        "node-wo-v030 did not report provider_injection_supported=true"
    );

    // Create 2 credentials + 2 ENDPOINT resources (DeepSeek primary + Anthropic extra).
    let make_cred = |id: &str, tok: &str| {
        let client = &client;
        let url = format!("{control_url}/api/v1/credentials");
        let id = id.to_string();
        let tok = tok.to_string();
        async move {
            let r: Value = client
                .post(url)
                .json(&CreateCredentialRequest {
                    credential_id: Some(id),
                    name: "Cred".into(),
                    owner_group: "ai".into(),
                    tags: vec![],
                    description: String::new(),
                    payload: CredentialSecretPayload::ApiToken {
                        token: tok,
                        header_name: "Authorization".into(),
                        scheme: "Bearer".into(),
                        endpoint_hint: None,
                    },
                })
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            r["credential_id"].as_str().unwrap().to_string()
        }
    };
    let c_ds = make_cred("CRED-V030-DS", "sk-v030-ds-secret-111").await;
    let c_an = make_cred("CRED-V030-AN", "sk-v030-anth-secret-222").await;

    let ep_ds: SharedResourceMutationResponse = client
        .post(format!("{control_url}/api/v1/resources"))
        .json(&CreateSharedResourceRequest {
            resource_id: Some("RES-V030-DS".into()),
            name: "DeepSeek EP".into(),
            default_alias: "primary_ds".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api.deepseek.com/v1/chat/completions".into(),
                environment: Some("prod".into()),
                credential_slots: vec![ResourceCredentialSlot {
                    role: "api_token".into(),
                    credential_id: c_ds,
                    note: String::new(),
                }],
                extra_meta: BTreeMap::from([
                    ("model".into(), "deepseek-flash".into()),
                    (
                        "models".into(),
                        r#"[{"id":"deepseek-flash","contextWindow":128000,"maxTokens":8192}]"#
                            .into(),
                    ),
                    ("reasoning_effort".into(), "high".into()),
                ]),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ep_an: SharedResourceMutationResponse = client
        .post(format!("{control_url}/api/v1/resources"))
        .json(&CreateSharedResourceRequest {
            resource_id: Some("RES-V030-AN".into()),
            name: "Anthropic EP".into(),
            default_alias: "backup_anth".into(),
            owner_group: "ai".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api.anthropic.com/v1/messages".into(),
                environment: Some("prod".into()),
                credential_slots: vec![ResourceCredentialSlot {
                    role: "api_token".into(),
                    credential_id: c_an,
                    note: String::new(),
                }],
                extra_meta: BTreeMap::from([
                    ("api_style".into(), "anthropic".into()),
                    ("model".into(), "claude-sonnet-4".into()),
                    ("reasoning_effort".into(), "high".into()),
                ]),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // 1) Multi-endpoint workspace bound to node -> probe injects via _meta, zero API key env.
    let ws_resp = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "workspace_id": "WS-V030-LIVE",
            "name": "V030 Multi EP",
            "work_dir": "ws-v030-live",
            "priority": "P1",
            "common_goal": "verify v0.3.0 injection",
            "default_acp_profile": "workorch",
            "acp_llm_endpoint_resource_id": ep_ds.resource.resource_id,
            "acp_llm_extra_endpoint_resource_ids": [ep_an.resource.resource_id],
        }))
        .send()
        .await
        .unwrap();
    assert!(ws_resp.status().is_success());

    let act_resp = client
        .post(format!(
            "{control_url}/api/v1/workspaces/WS-V030-LIVE/migrate"
        ))
        .json(&json!({ "target_node_id": "node-wo-v030" }))
        .send()
        .await
        .unwrap();
    let act_status = act_resp.status();
    let act_body = act_resp.text().await.unwrap();
    assert!(
        act_status.is_success(),
        "migrate failed: status={act_status}, body={act_body}"
    );

    let mut synced = false;
    for _ in 0..100 {
        let d: Value = client
            .get(format!("{control_url}/api/v1/workspaces/WS-V030-LIVE"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d["workspace"]["node_synced_resource_digest"].is_string() {
            synced = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(synced, "workspace resources did not sync to node-wo-v030");

    let opts_raw = client
        .get(format!("{control_url}/api/v1/workspaces/WS-V030-LIVE/acp-profile-options?agent_profile=workorch&force=true"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!opts_raw.contains("sk-v030-ds-secret-111"));
    assert!(!opts_raw.contains("sk-v030-anth-secret-222"));
    let opts: taskflow_proto::WorkspaceAcpProfileOptionsResponse =
        serde_json::from_str(&opts_raw).unwrap();
    assert_eq!(opts.source, "probed");
    assert_eq!(
        opts.available_providers[0].description.as_deref(),
        Some("deepseek · deepseek-flash · effort, image, cache")
    );
    assert_eq!(
        opts.available_models[0].description.as_deref(),
        Some("ctx 128k · max 8k · effort=high")
    );
    assert_eq!(
        opts.active_provider_capabilities
            .as_ref()
            .map(|c| c.protocol.as_str()),
        Some("deepseek")
    );
    assert_eq!(opts.provider_descriptors.len(), 2);

    let captured: Value = serde_json::from_slice(&std::fs::read(&capture_path).unwrap()).unwrap();
    assert_eq!(captured["has_api_key_env"], false);
    assert_eq!(captured["has_providers_json_env"], false);
    assert_eq!(captured["meta"]["defaultProvider"], "primary_ds");
    assert_eq!(captured["meta"]["providers"].as_array().unwrap().len(), 2);

    // 2) Offline anthropic primary + deepseek extra fallback omits current_thought_level & exposes 2 descriptors.
    let fb_ws_resp = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "workspace_id": "WS-V030-FB-ANTH",
            "name": "V030 Fallback Anth",
            "work_dir": "ws-v030-fb-anth",
            "priority": "P1",
            "common_goal": "verify anthropic offline fallback",
            "default_acp_profile": "workorch",
            "acp_llm_endpoint_resource_id": ep_an.resource.resource_id,
            "acp_llm_extra_endpoint_resource_ids": [ep_ds.resource.resource_id],
        }))
        .send()
        .await
        .unwrap();
    assert!(fb_ws_resp.status().is_success());

    let fb_raw = client
        .get(format!("{control_url}/api/v1/workspaces/WS-V030-FB-ANTH/acp-profile-options?agent_profile=workorch"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!fb_raw.contains("sk-v030-anth-secret-222"));
    assert!(!fb_raw.contains("sk-v030-ds-secret-111"));
    let fb: taskflow_proto::WorkspaceAcpProfileOptionsResponse =
        serde_json::from_str(&fb_raw).unwrap();
    assert_eq!(fb.source, "endpoint_fallback");
    assert_eq!(fb.current_provider.as_deref(), Some("backup_anth"));
    assert!(
        fb.current_thought_level.is_none(),
        "anthropic fallback must omit current_thought_level"
    );
    assert_eq!(fb.provider_descriptors.len(), 2);
    assert!(
        fb.active_provider_capabilities
            .as_ref()
            .is_some_and(|c| c.protocol == "anthropic" && c.reasoning_effort.is_empty())
    );

    // [G-04 & G-06.2] Single-primary endpoint uses default_alias ('primary_ds') on v0.3+/offline nodes,
    // falls back to protocol ('deepseek') when assigned node explicitly reports legacy v0.2,
    // and recognizes custom WorkOrch profile ID ('workorch-cn', is_workorch=true).
    let g04_ws_resp = client
        .post(format!("{control_url}/api/v1/workspaces"))
        .json(&json!({
            "workspace_id": "WS-G04-SINGLE",
            "name": "G04 Single",
            "work_dir": "ws-g04-single",
            "priority": "P1",
            "common_goal": "single primary alias check",
            "default_acp_profile": "workorch",
            "acp_llm_endpoint_resource_id": ep_ds.resource.resource_id,
        }))
        .send()
        .await
        .unwrap();
    let g04_st = g04_ws_resp.status();
    let g04_body = g04_ws_resp.text().await.unwrap();
    assert!(g04_st.is_success(), "status={g04_st}, body={g04_body}");
    let g04_fb: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!("{control_url}/api/v1/workspaces/WS-G04-SINGLE/acp-profile-options?agent_profile=workorch"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(g04_fb.source, "endpoint_fallback");
    assert_eq!(g04_fb.current_provider.as_deref(), Some("primary_ds"));

    // Custom WorkOrch profile ID via registered simulated node.
    let reg_custom = client
        .post(format!("{control_url}/api/v1/nodes"))
        .json(&json!({
            "node_id": "NODE-WO-CUSTOM",
            "name": "Custom WO Node",
            "endpoint": "sim://node-wo-custom",
            "zone": "default",
            "max_slots": 2,
            "capability_tags": ["acp:workorch-cn"],
        }))
        .send()
        .await
        .unwrap();
    let reg_custom_st = reg_custom.status();
    let reg_custom_body = reg_custom.text().await.unwrap();
    assert!(
        reg_custom_st.is_success(),
        "status={reg_custom_st}, body={reg_custom_body}"
    );
    let hb_custom = client
        .post(format!(
            "{control_url}/internal/v1/nodes/NODE-WO-CUSTOM/heartbeat"
        ))
        .json(&NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 10000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: Some(HostInfo {
                os_family: "linux".into(),
                agent_profiles: vec![AgentProfileInfo {
                    id: "workorch-cn".into(),
                    name: "WorkOrch CN".into(),
                    driver: "ACP_AGENT".into(),
                    version: Some("0.3.1".into()),
                    available: true,
                    source: "custom".into(),
                    default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                    load_session: true,
                    resume_session: true,
                    embedded_context: true,
                    steering_supported: true,
                    provider_injection_supported: true,
                    is_workorch: true,
                }],
                ..Default::default()
            }),
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap();
    assert!(hb_custom.status().is_success());
    let g06_fb: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!("{control_url}/api/v1/workspaces/WS-G04-SINGLE/acp-profile-options?agent_profile=workorch-cn"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(g06_fb.source, "endpoint_fallback");
    assert_eq!(g06_fb.current_provider.as_deref(), Some("primary_ds"));

    // Explicitly legacy node (available=true, provider_injection_supported=false) falls back to protocol ('deepseek').
    let hb_legacy = client
        .post(format!(
            "{control_url}/internal/v1/nodes/NODE-WO-CUSTOM/heartbeat"
        ))
        .json(&NodeHeartbeatRequest {
            report_seq: 2,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 10000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: Some(HostInfo {
                os_family: "linux".into(),
                agent_profiles: vec![AgentProfileInfo {
                    id: "workorch-legacy".into(),
                    name: "WorkOrch Legacy".into(),
                    driver: "ACP_AGENT".into(),
                    version: Some("0.2.0".into()),
                    available: true,
                    source: "custom".into(),
                    default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                    load_session: true,
                    resume_session: true,
                    embedded_context: true,
                    steering_supported: true,
                    provider_injection_supported: false,
                    is_workorch: true,
                }],
                ..Default::default()
            }),
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap();
    assert!(hb_legacy.status().is_success());
    let g04_legacy_fb: taskflow_proto::WorkspaceAcpProfileOptionsResponse = client
        .get(format!("{control_url}/api/v1/workspaces/WS-G04-SINGLE/acp-profile-options?agent_profile=workorch-legacy"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(g04_legacy_fb.source, "endpoint_fallback");
    assert_eq!(g04_legacy_fb.current_provider.as_deref(), Some("deepseek"));

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}
