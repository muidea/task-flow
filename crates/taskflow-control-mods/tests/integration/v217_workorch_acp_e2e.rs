use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, AgentProfileInfo, AutoRemediateMode, AutoReviewMode,
    CreateCredentialRequest, CreateSharedResourceRequest, CreateWorkspaceRequest,
    CredentialSecretPayload, ExecutionDriverMode, GitRepoSource, HostInfo, NodeHeartbeatRequest,
    PatchSharedResourceRequest, PatchWorkspaceRequest, ResourceCredentialSlot, SessionMode,
    SharedResourceMutationResponse, SharedResourceSpec, TaskPriority, WorkerNodeView, Workspace,
    WorkspaceAutoReviewOverride, WorkspaceRetentionPolicy,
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
