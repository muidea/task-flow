#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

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
    ContextInspectorResponse, CreateCredentialRequest, CreateSharedResourceRequest,
    CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceRequest, CredentialSecretPayload,
    CredentialSummary, ExecutionDriverMode, GitRepoSource, MigrateWorkspaceRequest, MigrationMode,
    MigrationOrder, MigrationPhase, NodeAdminStatus, NodeHealthStatus, PatchSharedResourceRequest,
    PreviewWorkspaceResourcesRequest, ProcessDataStoreConfig, ResourceBindingTarget,
    ResourceCredentialSlot, RotateCredentialRequest, RotateCredentialResponse, SharedResourceKind,
    SharedResourceMutationResponse, SharedResourceSpec, TaskItem, TaskPriority, WorkTask,
    WorkerNodeView, Workspace, WorkspaceResourceBindingInput, WorkspaceResourcesView,
    WorkspaceRetentionPolicy, WorkspaceStatus, derive_kv_env_segment,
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
name = "taskflow-control-res-e2e"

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
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-res-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-res-e2e");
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
    cluster_token: Option<&str>,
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

    let handle = builder
        .selection(comp.selection().unwrap())
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(512, 128)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap_or_else(|err| panic!("start_agent({node_id}) failed: {err:?}"));
    (handle, endpoint)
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

async fn wait_migration_succeeded(
    client: &reqwest::Client,
    ctrl: &str,
    token: &str,
    order_id: &str,
) -> MigrationOrder {
    let mut last_phase: Option<MigrationPhase> = None;
    let mut last_err: Option<String> = None;
    for _ in 0..600 {
        if let Ok(resp) = client
            .get(format!("{ctrl}/api/v1/migrations/{order_id}"))
            .bearer_auth(token)
            .send()
            .await
            && let Ok(ord) = resp.json::<MigrationOrder>().await
        {
            last_phase = Some(ord.phase);
            last_err = ord.error_detail.clone();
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
    panic!("migration {order_id} timed out (last_phase={last_phase:?}, last_error={last_err:?})");
}

async fn wait_for_ws_status(
    client: &reqwest::Client,
    ctrl: &str,
    token: &str,
    ws_id: &str,
    target: WorkspaceStatus,
) -> Workspace {
    for _ in 0..80 {
        if let Ok(resp) = client
            .get(format!("{ctrl}/api/v1/workspaces/{ws_id}"))
            .bearer_auth(token)
            .send()
            .await
            && let Ok(val) = resp.json::<Value>().await
            && let Ok(ws) = serde_json::from_value::<Workspace>(
                val.get("workspace").cloned().unwrap_or(Value::Null),
            )
            && ws.status == target
        {
            return ws;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("workspace {ws_id} did not reach status {:?}", target);
}

#[tokio::test]
async fn t1_t2_credentials_aead_never_echoed_multi_slots_conflicts_and_delete_guard() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-secret-t1";
    let (ctrl_h, ctrl_url) = start_control(dir.path(), Some(adm), Some("cls-t1")).await;
    let client = no_proxy_client();

    let cf_secret = "cf_live_token_super_secret_9a8b";
    let gh_secret = "ghp_multi_token_super_secret_7c6d";

    let c1: CredentialSummary = client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-CF".into()),
            name: "Cloudflare API".into(),
            owner_group: "api".into(),
            tags: vec!["dns".into()],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: cf_secret.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!c1.masked_preview.contains("super_secret"));
    assert!(c1.masked_preview.contains("****9a8b"));

    let _c2: CredentialSummary = client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-GH".into()),
            name: "GitHub API".into(),
            owner_group: "api".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: gh_secret.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let _c_ssh: CredentialSummary = client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-SSH".into()),
            name: "Prod SSH".into(),
            owner_group: "infra".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::SshKey {
                username: "ops".into(),
                private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nmyprivatekeydata12345\n-----END OPENSSH PRIVATE KEY-----".into(),
                passphrase: None,
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let _c_sudo: CredentialSummary = client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-SUDO".into()),
            name: "Prod Sudo".into(),
            owner_group: "infra".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::Password {
                username: "ops".into(),
                password: "sudo-secret-password-8899".into(),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // T1: Raw SQLite + WAL inspection confirms no plaintext secret exists on disk
    let mut raw_db_bytes = std::fs::read(dir.path().join("control.db")).unwrap_or_default();
    if let Ok(wal_bytes) = std::fs::read(dir.path().join("control.db-wal")) {
        raw_db_bytes.extend_from_slice(&wal_bytes);
    }
    let contains_bytes = |hay: &[u8], needle: &[u8]| hay.windows(needle.len()).any(|w| w == needle);
    assert!(!contains_bytes(&raw_db_bytes, cf_secret.as_bytes()));
    assert!(!contains_bytes(&raw_db_bytes, gh_secret.as_bytes()));
    assert!(!contains_bytes(&raw_db_bytes, b"myprivatekeydata12345"));

    // T1: GET /api/v1/credentials never leaks plaintext
    let list_text = client
        .get(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!list_text.contains(cf_secret));
    assert!(!list_text.contains(gh_secret));
    assert!(!list_text.contains("myprivatekeydata12345"));

    // Create Server with multi-credential slots (ssh + sudo + api)
    let res_resp: SharedResourceMutationResponse = client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-01".into()),
            name: "Prod Web 01".into(),
            default_alias: "prod_web_01".into(),
            owner_group: "prod".into(),
            tags: vec!["env:prod".into()],
            description: "".into(),
            spec: SharedResourceSpec::Server {
                host: "10.1.0.10".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: Some("x86_64".into()),
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![
                    ResourceCredentialSlot {
                        role: "ssh".into(),
                        credential_id: "CRED-SSH".into(),
                        note: "".into(),
                    },
                    ResourceCredentialSlot {
                        role: "sudo".into(),
                        credential_id: "CRED-SUDO".into(),
                        note: "".into(),
                    },
                    ResourceCredentialSlot {
                        role: "api".into(),
                        credential_id: "CRED-CF".into(),
                        note: "".into(),
                    },
                ],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_resp.resource.spec.credential_slots().len(), 3);

    // Create Workspace
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-T2".into()),
            name: "MultiCred WS".into(),
            owner_group: "default".into(),
            common_goal: "test multi cred".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: Default::default(),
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

    // T2: Colliding env_aliases returns 409 Conflict
    let clash_resp = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({
            "bindings": [
                {
                    "target": {
                        "mode": "DIRECT_CREDENTIAL",
                        "credential_id": "CRED-CF",
                        "alias": "cf",
                        "env_aliases": { "TOKEN": "SHARED_TOKEN" }
                    }
                },
                {
                    "target": {
                        "mode": "DIRECT_CREDENTIAL",
                        "credential_id": "CRED-GH",
                        "alias": "gh",
                        "env_aliases": { "TOKEN": "SHARED_TOKEN" }
                    }
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(clash_resp.status().as_u16(), 409);

    // Reserved env alias TASKFLOW_* returns 400
    let reserved_resp = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({
            "bindings": [{
                "target": {
                    "mode": "DIRECT_CREDENTIAL",
                    "credential_id": "CRED-CF",
                    "alias": "cf",
                    "env_aliases": { "TOKEN": "TASKFLOW_SECRET" }
                }
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reserved_resp.status().as_u16(), 400);

    // Delete referenced CRED-SSH returns 409 Conflict
    let del_cred_resp = client
        .delete(format!("{ctrl_url}/api/v1/credentials/CRED-SSH"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert_eq!(del_cred_resp.status().as_u16(), 409);

    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn t3_t4_dynamic_selector_autosync_and_cross_node_migration_without_secret_leaks() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-secret-t3";
    let cls = "cls-t3";
    let (ctrl_h, ctrl_url) = start_control(dir.path(), Some(adm), Some(cls)).await;
    let node_a_root = dir.path().join("node-a");
    let node_b_root = dir.path().join("node-b");
    let (agent_a, _ep_a) = start_agent(
        "node-a",
        &node_a_root.join("ws"),
        &node_a_root.join("scratch"),
        &ctrl_url,
        Some(cls),
    )
    .await;
    let (agent_b, _ep_b) = start_agent(
        "node-b",
        &node_b_root.join("ws"),
        &node_b_root.join("scratch"),
        &ctrl_url,
        Some(cls),
    )
    .await;

    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-a").await;
    wait_for_node(&client, &ctrl_url, adm, "node-b").await;

    let ssh_secret = "-----BEGIN OPENSSH PRIVATE KEY-----\nt4privatekeycontent999888\n-----END OPENSSH PRIVATE KEY-----";
    client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-PROD-SSH".into()),
            name: "Prod Key".into(),
            owner_group: "prod".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::SshKey {
                username: "ops".into(),
                private_key: ssh_secret.into(),
                passphrase: None,
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-JUMP".into()),
            name: "Jump Host".into(),
            default_alias: "jump_hz".into(),
            owner_group: "prod".into(),
            tags: vec!["role:bastion".into()],
            description: "".into(),
            spec: SharedResourceSpec::Server {
                host: "47.98.10.2".into(),
                port: 2222,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: "CRED-PROD-SSH".into(),
                    note: "".into(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-PROD-1".into()),
            name: "Prod App 1".into(),
            default_alias: "prod_app_1".into(),
            owner_group: "prod".into(),
            tags: vec!["env:prod".into()],
            description: "".into(),
            spec: SharedResourceSpec::Server {
                host: "10.0.1.1".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: Some("SRV-JUMP".into()),
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: "CRED-PROD-SSH".into(),
                    note: "".into(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Create workspace with dynamic ResourceSelector (tags=["env:prod"])
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-T3T4".into()),
            name: "Dynamic Prod WS".into(),
            owner_group: "prod".into(),
            common_goal: "dynamic mount & migrate".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 1024,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("dyn-prod".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::ResourceSelector {
                    owner_group: Some("prod".into()),
                    required_tags: vec!["env:prod".into()],
                    kinds: vec![SharedResourceKind::Server],
                    alias_prefix: None,
                },
                read_only_notice: None,
            }],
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
    assert!(ws.resource_bundle_digest.is_some());

    // Assign to node-a
    let ord_a: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "initial bind".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord_a.order_id).await;

    let ws_a_dir = node_a_root.join("ws/workspaces/dyn-prod");
    let ws_a_tmp_dir = node_a_root
        .join("scratch/workspaces")
        .join(&ws.workspace_id);
    assert!(
        !ws_a_dir.join(".taskflow/runtime").exists(),
        "runtime must not materialize inside git workspace dir"
    );
    let a_manifest = std::fs::read_to_string(ws_a_tmp_dir.join("runtime/resources.json")).unwrap();
    assert!(a_manifest.contains("prod_app_1"));
    assert!(!a_manifest.contains("t4privatekeycontent999888"));

    // T3: Add a 2nd env:prod server while workspace is IDLE -> auto-synced immediately!
    let add_srv2: SharedResourceMutationResponse = client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-PROD-2".into()),
            name: "Prod App 2".into(),
            default_alias: "prod_app_2".into(),
            owner_group: "prod".into(),
            tags: vec!["env:prod".into()],
            description: "".into(),
            spec: SharedResourceSpec::Server {
                host: "10.0.1.2".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(add_srv2.dispatched_count, 1);

    let a_manifest_2 =
        std::fs::read_to_string(ws_a_tmp_dir.join("runtime/resources.json")).unwrap();
    assert!(a_manifest_2.contains("prod_app_1"));
    assert!(a_manifest_2.contains("prod_app_2"));

    // T4: Migrate node-a -> node-b: node-a wipes runtime dir, git context clean, node-b rebuilds
    let ord_b: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "migrate to b".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord_b.order_id).await;

    // Wait briefly for GC on node-a or verify runtime dir already wiped on quiesce
    for _ in 0..30 {
        if !ws_a_tmp_dir.join("runtime").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!ws_a_tmp_dir.join("runtime").exists());

    // Node B has full materialized runtime + ProxyJump ssh/config under scratch/workspaces/<ws>/runtime
    let ws_b_tmp_dir = node_b_root
        .join("scratch/workspaces")
        .join(&ws.workspace_id);
    let b_manifest = std::fs::read_to_string(ws_b_tmp_dir.join("runtime/resources.json")).unwrap();
    assert!(b_manifest.contains("prod_app_1"));
    assert!(b_manifest.contains("prod_app_2"));
    let b_ssh = std::fs::read_to_string(ws_b_tmp_dir.join("runtime/ssh/config")).unwrap();
    assert!(b_ssh.contains("ProxyJump jump_hz"));

    // Control Context Inspector must NOT contain secrets or runtime files
    let ctx_resp: ContextInspectorResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/context",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ctx_str = serde_json::to_string(&ctx_resp).unwrap();
    assert!(!ctx_str.contains("t4privatekeycontent999888"));
    assert!(!ctx_str.contains("resources.json"));

    let _ = agent_b.shutdown_checked(ShutdownOptions::default()).await;
    let _ = agent_a.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[cfg(unix)]
#[tokio::test]
async fn t5_t6_active_rotation_non_interruption_and_stream_redaction() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-secret-t5";
    let cls = "cls-t5";
    let (ctrl_h, ctrl_url) = start_control(dir.path(), Some(adm), Some(cls)).await;
    let node_root = dir.path().join("node-1");
    let (agent_h, _ep) = start_agent(
        "node-1",
        &node_root.join("ws"),
        &node_root.join("scratch"),
        &ctrl_url,
        Some(cls),
    )
    .await;

    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-1").await;

    let tok_v1 = "cf_tok_v1_alpha_112233";
    let tok_v2 = "cf_tok_v2_beta_445566";
    let gh_tok = "ghp_tok_gamma_778899";

    client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-CF".into()),
            name: "Cloudflare".into(),
            owner_group: "default".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: tok_v1.into(),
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

    client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-GH".into()),
            name: "GitHub".into(),
            owner_group: "default".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: gh_tok.into(),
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

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-T5T6".into()),
            name: "Rotation & Redact WS".into(),
            owner_group: "default".into(),
            common_goal: "test rotation and redaction".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P0,
            required_slots: 1,
            disk_quota_mb: 1024,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("rot-red".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![
                WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::DirectCredential {
                        credential_id: "CRED-CF".into(),
                        alias: "cloudflare".into(),
                        env_aliases: BTreeMap::from([(
                            "TOKEN".into(),
                            "CLOUDFLARE_API_TOKEN".into(),
                        )]),
                    },
                    read_only_notice: None,
                },
                WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::DirectCredential {
                        credential_id: "CRED-GH".into(),
                        alias: "github".into(),
                        env_aliases: BTreeMap::from([("TOKEN".into(), "GH_TOKEN".into())]),
                    },
                    read_only_notice: None,
                },
            ],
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

    // Create task + ITEM-1 + ITEM-2 (depends_on ITEM-1) BEFORE binding so ITEM-1 starts on activate
    // with tok_v1, and ITEM-2 auto-dispatches after ITEM-1 completes via state_ledger pre-dispatch sync!
    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(1),
            name: "Run".into(),
            goal_description: "test".into(),
            priority: TaskPriority::P0,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Item 1: prints tokens (must be redacted!) and sleeps briefly so rotation happens mid-run
    let _item1: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: Some("ITEM-1".into()),
            step_index: Some(1),
            depends_on: vec![],
            name: "Item1".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sh -c 'echo CF=$CLOUDFLARE_API_TOKEN GH=$GH_TOKEN; sleep 1.8; printf v1_done > artifacts/item1.txt'".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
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
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: Some("ITEM-2".into()),
            step_index: Some(2),
            depends_on: vec!["ITEM-1".into()],
            name: "Item2".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: format!(
                "sh -c 'if [ \"$CLOUDFLARE_API_TOKEN\" = \"{tok_v2}\" ]; then echo GOT_V2 > artifacts/item2.txt; else echo WRONG > artifacts/item2.txt; fi'"
            ),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let ord_1: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-1".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "host".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord_1.order_id).await;

    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Active,
    )
    .await;

    // T5: Rotate CRED-CF while ITEM-1 is ACTIVE -> must NOT interrupt, pending_sync_count == 1
    let rot: RotateCredentialResponse = client
        .post(format!("{ctrl_url}/api/v1/credentials/CRED-CF/rotate"))
        .bearer_auth(adm)
        .json(&RotateCredentialRequest {
            payload: CredentialSecretPayload::ApiToken {
                token: tok_v2.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rot.dispatched_count, 0);
    assert_eq!(rot.pending_sync_count, 1);

    let res_view_mid: WorkspaceResourcesView = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(res_view_mid.pending_sync);

    // T6: Verify Control runtime/output buffer redacted BOTH tok_v1 and gh_tok while ITEM-1 is active!
    let mut saw_redacted = false;
    let mut last_rt_str = String::new();
    for _ in 0..30 {
        let rt_json: Value = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime?tail=200",
                ws.workspace_id
            ))
            .bearer_auth(adm)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let rt_str = serde_json::to_string(&rt_json).unwrap();
        assert!(
            !rt_str.contains(tok_v1),
            "tok_v1 leaked in runtime output: {rt_str}"
        );
        assert!(
            !rt_str.contains(gh_tok),
            "gh_tok leaked in runtime output: {rt_str}"
        );
        if rt_str.contains("[REDACTED:") {
            saw_redacted = true;
            break;
        }
        last_rt_str = rt_str;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_redacted,
        "expected redaction placeholder in {last_rt_str}"
    );

    // Wait for both ITEM-1 and auto-dispatched ITEM-2 to finish (workspace becomes COMPLETED)
    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Completed,
    )
    .await;

    // Verify ITEM-1 did not get interrupted AND ITEM-2 received rotated tok_v2 via pre-dispatch sync!
    let ws_dir = node_root.join("ws/workspaces/rot-red");
    assert_eq!(
        std::fs::read_to_string(ws_dir.join("artifacts/item1.txt")).unwrap(),
        "v1_done"
    );
    assert_eq!(
        std::fs::read_to_string(ws_dir.join("artifacts/item2.txt"))
            .unwrap()
            .trim(),
        "GOT_V2"
    );

    let res_view_after: WorkspaceResourcesView = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!res_view_after.pending_sync);

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[cfg(unix)]
#[tokio::test]
async fn t7_sync_409_while_active_force_true_and_secret_file_guard() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-t7";
    let cls = "cls-t7";
    let (ctrl_h, ctrl_url) = start_control(dir.path(), Some(adm), Some(cls)).await;
    let node_root = dir.path().join("node-t7");
    let (agent_h, _ep) = start_agent(
        "node-t7",
        &node_root.join("ws"),
        &node_root.join("scratch"),
        &ctrl_url,
        Some(cls),
    )
    .await;

    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-t7").await;

    client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-T7-SSH".into()),
            name: "T7 Key".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::SshKey {
                username: "deploy".into(),
                private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nt7keydata123456\n-----END OPENSSH PRIVATE KEY-----".into(),
                passphrase: None,
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-T7".into()),
            name: "T7 Server".into(),
            default_alias: "t7_srv".into(),
            owner_group: "ops".into(),
            tags: vec!["env:test".into()],
            description: "".into(),
            spec: SharedResourceSpec::Server {
                host: "10.0.7.1".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("test".into()),
                bastion_resource_id: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: "CRED-T7-SSH".into(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-T7".into()),
            name: "Sync & Block Check".into(),
            work_dir: Some("sync-t7".into()),
            owner_group: "ops".into(),
            common_goal: "test force=false 409 and secret file blocks".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P0,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            seed_files: vec![],
            assigned_node_id: None,
            process_data_store: None,
            resource_bindings: vec![WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectResource {
                    resource_id: "SRV-T7".into(),
                    alias_override: None,
                    env_aliases: BTreeMap::new(),
                },
                read_only_notice: None,
            }],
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

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: Some("TSK-T7".into()),
            seq_order: Some(1),
            name: "Sleep".into(),
            goal_description: "Hold active".into(),
            priority: TaskPriority::P0,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let _item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: Some("ITEM-T7".into()),
            step_index: Some(1),
            depends_on: vec![],
            name: "Hold".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sh -c 'sleep 15'".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ord: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-t7".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "host".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord.order_id).await;
    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Active,
    )
    .await;

    // Rotate SSH credential while workspace is ACTIVE -> pending_sync becomes true
    let rotated_key =
        "-----BEGIN OPENSSH PRIVATE KEY-----\nt7key_rotated_v2\n-----END OPENSSH PRIVATE KEY-----";
    let rot: RotateCredentialResponse = client
        .post(format!("{ctrl_url}/api/v1/credentials/CRED-T7-SSH/rotate"))
        .bearer_auth(adm)
        .json(&RotateCredentialRequest {
            payload: CredentialSecretPayload::SshKey {
                username: "deploy".into(),
                private_key: rotated_key.into(),
                passphrase: None,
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
    assert_eq!(rot.pending_sync_count, 1);

    let view_before: WorkspaceResourcesView = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(view_before.pending_sync);

    // Non-forced sync while ACTIVE must return 409 Conflict
    let sync_conflict = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources/sync",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({ "force": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(sync_conflict.status(), reqwest::StatusCode::CONFLICT);

    // Forced sync while ACTIVE must succeed with 200 OK
    let sync_ok = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources/sync",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({ "force": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(sync_ok.status(), reqwest::StatusCode::OK);
    let view: WorkspaceResourcesView = sync_ok.json().await.unwrap();
    assert!(!view.pending_sync);

    let key_on_disk = node_root
        .join("scratch/workspaces")
        .join(&ws.workspace_id)
        .join("runtime/ssh/srv_t7_srv_ssh.key");
    assert!(
        key_on_disk.exists(),
        "expected materialized SSH key file on disk"
    );
    let key_contents = std::fs::read_to_string(&key_on_disk).unwrap();
    assert!(
        key_contents.contains("t7key_rotated_v2"),
        "expected force=true sync to overwrite on-disk SSH key"
    );

    // Control file preview & download must block private SSH keys (both scope=tmp and legacy paths) and runtime_state.json
    let key_preview = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .query(&[("scope", "tmp"), ("path", "runtime/ssh/srv_t7_srv_ssh.key")])
        .send()
        .await
        .unwrap();
    assert_eq!(key_preview.status(), reqwest::StatusCode::BAD_REQUEST);

    let legacy_key_preview = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .query(&[
            ("scope", "workspace"),
            ("path", ".taskflow/runtime/ssh/srv_t7_srv_ssh.key"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(
        legacy_key_preview.status(),
        reqwest::StatusCode::BAD_REQUEST
    );

    let rt_dl = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/download",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .query(&[
            ("scope", "workspace"),
            ("path", ".taskflow/runtime_state.json"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(rt_dl.status(), reqwest::StatusCode::BAD_REQUEST);

    // Non-secret resources.json remains readable via scope=tmp
    let manifest_preview = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/files/content",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .query(&[("scope", "tmp"), ("path", "runtime/resources.json")])
        .send()
        .await
        .unwrap();
    assert_eq!(manifest_preview.status(), reqwest::StatusCode::OK);

    // Pause workspace to terminate sleep cleanly before shutdown
    let pause_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({ "action": "PAUSE" }))
        .send()
        .await
        .unwrap();
    assert!(pause_resp.status().is_success());

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t8_kv_secret_endpoint_kv_config_preview_and_clear_bindings_e2e() {
    let dir = tempfile::tempdir().unwrap();
    let adm = "adm-t8";
    let cls = "cls-t8";
    let (ctrl_h, ctrl_url) = start_control(dir.path(), Some(adm), Some(cls)).await;
    let node_root = dir.path().join("node-t8");
    let (agent_h, _ep) = start_agent(
        "node-t8",
        &node_root.join("ws"),
        &node_root.join("scratch"),
        &ctrl_url,
        Some(cls),
    )
    .await;

    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-t8").await;

    client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-T8-KV".into()),
            name: "T8 KV Secret".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([
                    ("TOKEN".into(), "kv-secret-tok-88".into()),
                    ("APP_ID".into(), "app-88".into()),
                ]),
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-T8-PDS".into()),
            name: "T8 PDS Cred".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "pds-git-tok-88".into(),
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

    client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("EP-T8".into()),
            name: "T8 Endpoint".into(),
            default_alias: "t8_api".into(),
            owner_group: "ops".into(),
            tags: vec!["env:stage".into()],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api.t8.internal".into(),
                environment: Some("stage".into()),
                credential_slots: vec![ResourceCredentialSlot {
                    role: "api".into(),
                    credential_id: "CRED-T8-KV".into(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("KVC-T8".into()),
            name: "T8 Config".into(),
            default_alias: "t8_cfg".into(),
            owner_group: "ops".into(),
            tags: vec!["env:stage".into()],
            description: String::new(),
            spec: SharedResourceSpec::KvConfig {
                entries: BTreeMap::from([
                    ("LOG_LEVEL".into(), "debug".into()),
                    ("region".into(), "us-west-2".into()),
                ]),
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Draft preview with KV_SECRET & KV_CONFIG env_aliases must yield 0 conflicts and omit plaintext
    let draft_bindings = vec![
        WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectCredential {
                credential_id: "CRED-T8-KV".into(),
                alias: "t8_kv".into(),
                env_aliases: BTreeMap::from([("TOKEN".into(), "CUSTOM_KV_TOK".into())]),
            },
            read_only_notice: None,
        },
        WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectResource {
                resource_id: "EP-T8".into(),
                alias_override: None,
                env_aliases: BTreeMap::new(),
            },
            read_only_notice: None,
        },
        WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectResource {
                resource_id: "KVC-T8".into(),
                alias_override: None,
                env_aliases: BTreeMap::from([("LOG_LEVEL".into(), "CUSTOM_LOG_LVL".into())]),
            },
            read_only_notice: None,
        },
    ];
    let draft_preview: WorkspaceResourcesView = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/_draft/resources/preview"
        ))
        .bearer_auth(adm)
        .json(&PreviewWorkspaceResourcesRequest {
            bindings: draft_bindings.clone(),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        draft_preview.conflicts.is_empty(),
        "draft preview conflicts: {:?}",
        draft_preview.conflicts
    );
    assert!(
        draft_preview
            .env_vars
            .iter()
            .any(|v| v.name == "CUSTOM_KV_TOK")
    );
    assert!(
        draft_preview
            .env_vars
            .iter()
            .any(|v| v.name == "CUSTOM_LOG_LVL")
    );
    let preview_str = serde_json::to_string(&draft_preview).unwrap();
    assert!(!preview_str.contains("kv-secret-tok-88"));

    // PATCH shared resource & check /references after workspace creation with PDS cred:<id>
    client
        .patch(format!("{ctrl_url}/api/v1/resources/KVC-T8"))
        .bearer_auth(adm)
        .json(&PatchSharedResourceRequest {
            description: Some("patched config desc".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            workspace_id: Some("WS-T8".into()),
            name: "KV & Clear Check".into(),
            work_dir: Some("kv-t8".into()),
            owner_group: "ops".into(),
            common_goal: "test kv, pds ref, clear bindings".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P0,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            seed_files: vec![],
            assigned_node_id: None,
            process_data_store: Some(ProcessDataStoreConfig {
                enabled: false,
                git_repo_url: "http://127.0.0.1:9/repo.git".into(),
                base_ref: "main".into(),
                work_branch: None,
                credential_ref: Some("cred:CRED-T8-PDS".into()),
                sync_policy: Default::default(),
                clone_depth: None,
                required_disk_mb: 256,
                storage_tags: vec![],
                ..Default::default()
            }),
            resource_bindings: draft_bindings,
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
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ep_refs: Value = client
        .get(format!("{ctrl_url}/api/v1/resources/EP-T8/references"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        ep_refs["references"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["target_id"] == "WS-T8")
    );

    // Deleting CRED-T8-PDS while referenced by process_data_store must return 409 Conflict
    let del_pds = client
        .delete(format!("{ctrl_url}/api/v1/credentials/CRED-T8-PDS"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert_eq!(del_pds.status(), reqwest::StatusCode::CONFLICT);

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: Some("TSK-T8".into()),
            seq_order: Some(1),
            name: "Hold".into(),
            goal_description: "Hold active".into(),
            priority: TaskPriority::P0,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: Some("ITEM-T8".into()),
            step_index: Some(1),
            depends_on: vec![],
            name: "Sleep".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sh -c 'sleep 15'".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ord: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-t8".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "host".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord.order_id).await;
    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Active,
    )
    .await;

    let rt_dir = node_root
        .join("scratch/workspaces")
        .join(&ws.workspace_id)
        .join("runtime");
    let rt_manifest = rt_dir.join("resources.json");
    assert!(
        rt_manifest.exists(),
        "expected materialized resources.json on node-t8"
    );

    // Clear all bindings & force-sync while active -> wipes runtime dir
    let cleared: WorkspaceResourcesView = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&Vec::<WorkspaceResourceBindingInput>::new())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(cleared.pending_sync);

    let sync_cleared: WorkspaceResourcesView = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources/sync",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({ "force": true }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!sync_cleared.pending_sync);
    assert!(
        !rt_dir.exists(),
        "expected clearing bindings + force sync to wipe isolated runtime dir"
    );

    let pause_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/actions",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({ "action": "PAUSE" }))
        .send()
        .await
        .unwrap();
    assert!(pause_resp.status().is_success());

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[cfg(unix)]
#[tokio::test]
async fn t9_credential_vault_special_characters_roundtrip_sync_and_redaction_e2e() {
    let ctrl_tmp = TempDir::new().unwrap();
    let node_tmp = TempDir::new().unwrap();
    let node_root = node_tmp.path();
    std::fs::create_dir_all(node_root.join("ws")).unwrap();
    std::fs::create_dir_all(node_root.join("scratch")).unwrap();

    let adm = "adm-t9";
    let cls = "cls-t9";
    let (ctrl_h, ctrl_url) = start_control(ctrl_tmp.path(), Some(adm), Some(cls)).await;
    let (agent_h, _) = start_agent(
        "node-t9",
        &node_root.join("ws"),
        &node_root.join("scratch"),
        &ctrl_url,
        Some(cls),
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-t9").await;

    let special_user = r#"CORP\admin "ops" | $1 中文"#;
    let special_pw = r#"  p@$$w0rd "'`\ ~!#%^*() <tag> & 中文🔐  "#;
    let rotated_pw = r#"rotated'\ $ 新密码🔐"#;
    let special_tok = r#"  tok "$'`\ #%&|;:<> 中文🔐  "#;
    let special_ssh_user = r"CORP\ops$1";
    let special_ssh_key = "-----BEGIN OPENSSH PRIVATE KEY-----\nt9_special_key_material_012345\n-----END OPENSSH PRIVATE KEY-----";
    let special_pp = r#"  pass "'`\ $ 中文🔐  "#;
    let special_kv = " line1 \"'\\$`\nline2\t<tag> & 中文🔐 ";

    // Reject illegal control characters via HTTP API (400 Bad Request).
    for bad_payload in [
        CredentialSecretPayload::Password {
            username: "ops".into(),
            password: "bad\0pw".into(),
        },
        CredentialSecretPayload::Password {
            username: "ops\x1b".into(),
            password: "ok".into(),
        },
        CredentialSecretPayload::ApiToken {
            token: "bad\r\ntok".into(),
            scheme: "Bearer".into(),
            header_name: "Authorization".into(),
            endpoint_hint: None,
        },
    ] {
        let bad_resp = client
            .post(format!("{ctrl_url}/api/v1/credentials"))
            .bearer_auth(adm)
            .json(&CreateCredentialRequest {
                credential_id: None,
                name: "Bad".into(),
                owner_group: "default".into(),
                tags: vec![],
                description: String::new(),
                payload: bad_payload,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(bad_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    }

    // Create all 4 credential kinds with special characters.
    let pw_name = r#"DB "Prod" \ $1 中文🔐"#;
    let pw_group = r#"team\ops $prod"#;
    let pw_tags = vec![r#"env:prod"1"#.into(), "中文:标签".into()];
    let pw_desc = "line1 \"quoted\" \\ $var\nline2\t中文🔐";

    for req in [
        CreateCredentialRequest {
            credential_id: Some("CRED-SPEC-PW".into()),
            name: pw_name.into(),
            owner_group: pw_group.into(),
            tags: pw_tags.clone(),
            description: pw_desc.into(),
            payload: CredentialSecretPayload::Password {
                username: special_user.into(),
                password: special_pw.into(),
            },
        },
        CreateCredentialRequest {
            credential_id: Some("CRED-SPEC-TOK".into()),
            name: "Spec Token".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: special_tok.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: Some("https://api.example.com/v1?a=中文".into()),
            },
        },
        CreateCredentialRequest {
            credential_id: Some("CRED-SPEC-SSH".into()),
            name: "Spec SSH".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::SshKey {
                username: special_ssh_user.into(),
                private_key: special_ssh_key.into(),
                passphrase: Some(special_pp.into()),
            },
        },
        CreateCredentialRequest {
            credential_id: Some("CRED-SPEC-KV".into()),
            name: "Spec KV".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([("API.SECRET_1".into(), special_kv.into())]),
            },
        },
    ] {
        let resp = client
            .post(format!("{ctrl_url}/api/v1/credentials"))
            .bearer_auth(adm)
            .json(&req)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    }

    // PATCH preserves special-char metadata verbatim.
    let patched_desc = "patched \"q\" \\ $x\n中文🔐";
    let patched: CredentialSummary = client
        .patch(format!("{ctrl_url}/api/v1/credentials/CRED-SPEC-PW"))
        .bearer_auth(adm)
        .json(&json!({
            "name": pw_name,
            "owner_group": pw_group,
            "tags": pw_tags,
            "description": patched_desc,
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched.name, pw_name);
    assert_eq!(patched.owner_group, pw_group);
    assert_eq!(patched.tags, pw_tags);
    assert_eq!(patched.description, patched_desc);

    // GET /api/v1/credentials never leaks plaintext secrets.
    let list_text = client
        .get(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    for secret in [
        special_pw,
        special_tok,
        special_ssh_key,
        special_pp,
        special_kv,
    ] {
        assert!(
            !list_text.contains(secret),
            "GET /api/v1/credentials leaked plaintext secret"
        );
    }

    // Create SERVER with CORP\ops$1 SSH slot + special-char sudo PASSWORD slot.
    let srv_resp: SharedResourceMutationResponse = client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-SPEC".into()),
            name: "Special Server".into(),
            default_alias: "spec_srv".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Server {
                host: "10.0.9.10".into(),
                port: 22,
                os_family: Some("windows".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![
                    ResourceCredentialSlot {
                        role: "ssh".into(),
                        credential_id: "CRED-SPEC-SSH".into(),
                        note: String::new(),
                    },
                    ResourceCredentialSlot {
                        role: "sudo".into(),
                        credential_id: "CRED-SPEC-PW".into(),
                        note: String::new(),
                    },
                ],
                extra_meta: BTreeMap::new(),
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
    assert_eq!(srv_resp.resource.resource_id, "SRV-SPEC");

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-T9-SPEC".into()),
            name: "Special Chars WS".into(),
            owner_group: "default".into(),
            common_goal: "verify lossless special-char credential sync".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P0,
            required_slots: 1,
            disk_quota_mb: 1024,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("spec-chars".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![
                WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::DirectResource {
                        resource_id: "SRV-SPEC".into(),
                        alias_override: None,
                        env_aliases: BTreeMap::new(),
                    },
                    read_only_notice: None,
                },
                WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::DirectCredential {
                        credential_id: "CRED-SPEC-TOK".into(),
                        alias: "spec_tok".into(),
                        env_aliases: BTreeMap::new(),
                    },
                    read_only_notice: None,
                },
                WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::DirectCredential {
                        credential_id: "CRED-SPEC-KV".into(),
                        alias: "spec_kv".into(),
                        env_aliases: BTreeMap::new(),
                    },
                    read_only_notice: None,
                },
            ],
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

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: Some("TSK-T9".into()),
            seq_order: Some(1),
            name: "Verify Special Chars".into(),
            goal_description: "dump exact env bytes".into(),
            priority: TaskPriority::P0,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let _item1: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: Some("ITEM-T9-1".into()),
            step_index: Some(1),
            depends_on: vec![],
            name: "Dump Initial".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sh -c 'mkdir -p artifacts && printf \"%s\" \"$TF_SRV_SPEC_SRV_SUDO_USER\" > artifacts/sudo_user.bin && printf \"%s\" \"$TF_SRV_SPEC_SRV_SUDO_PASS\" > artifacts/sudo_pass.bin && printf \"%s\" \"$TF_CRED_SPEC_TOK_TOKEN\" > artifacts/spec_tok.bin && printf \"%s\" \"$TF_SRV_SPEC_SRV_SSH_USER\" > artifacts/ssh_user.bin && printf \"%s\" \"$TF_SRV_SPEC_SRV_SSH_PASSPHRASE\" > artifacts/ssh_pp.bin && printf \"%s\" \"$TF_CRED_SPEC_KV_API_SECRET_1\" > artifacts/spec_kv.bin && printf \"LEAK_PW=%s LEAK_TOK=%s LEAK_KV=%s\\n\" \"$TF_SRV_SPEC_SRV_SUDO_PASS\" \"$TF_CRED_SPEC_TOK_TOKEN\" \"$TF_CRED_SPEC_KV_API_SECRET_1\" && sleep 4'".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let _item2: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: Some("ITEM-T9-2".into()),
            step_index: Some(2),
            depends_on: vec!["ITEM-T9-1".into()],
            name: "Dump Rotated".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sh -c 'printf \"%s\" \"$TF_SRV_SPEC_SRV_SUDO_PASS\" > artifacts/sudo_pass_rotated.bin'".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ord: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-t9".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "host".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord.order_id).await;
    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Active,
    )
    .await;

    // Mounting a PASSWORD credential with unsafe SSH username onto SERVER ssh slot must return 400.
    let bad_ssh_srv = client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-SPEC-BAD".into()),
            name: "Bad SSH Server".into(),
            default_alias: "bad_ssh_srv".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Server {
                host: "10.0.9.99".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: "CRED-SPEC-PW".into(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_ssh_srv.status(), reqwest::StatusCode::BAD_REQUEST);

    // Verify stdout redacts special-char password, token, and multiline KV_SECRET (even under PTY ONLCR CRLF).
    let mut saw_redacted_kv = false;
    let mut saw_redacted_pw_or_tok = false;
    let mut last_rt = String::new();
    for _ in 0..60 {
        let rt_json: Value = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime?tail=200",
                ws.workspace_id
            ))
            .bearer_auth(adm)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let tail_text = rt_json
            .get("recent_output_tail")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        item.get("text")
                            .or_else(|| item.get("chunk"))
                            .and_then(Value::as_str)
                    })
                    .collect::<Vec<_>>()
                    .join("")
            })
            .unwrap_or_default();
        let rt_str = serde_json::to_string(&rt_json).unwrap();
        for check_text in [&tail_text, &rt_str] {
            assert!(
                !check_text.contains(special_pw),
                "special_pw leaked in runtime output: {rt_str}"
            );
            assert!(
                !check_text.contains(special_tok),
                "special_tok leaked in runtime output: {rt_str}"
            );
            assert!(
                !check_text.contains("line1 \"'\\$`"),
                "KV_SECRET line1 leaked in runtime output: {tail_text}"
            );
            assert!(
                !check_text.contains("line2\t<tag> & 中文🔐"),
                "KV_SECRET line2 leaked in runtime output: {tail_text}"
            );
        }
        if tail_text.contains("[REDACTED:spec_kv_api_secret_1]") {
            saw_redacted_kv = true;
        }
        if tail_text.contains("[REDACTED:spec_srv_password]")
            || tail_text.contains("[REDACTED:spec_tok_token]")
            || tail_text.contains("[REDACTED:")
        {
            saw_redacted_pw_or_tok = true;
        }
        if saw_redacted_kv && saw_redacted_pw_or_tok {
            break;
        }
        last_rt = rt_str;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_redacted_kv && saw_redacted_pw_or_tok,
        "expected redaction placeholders for special-char secrets & multiline KV_SECRET in {last_rt}"
    );

    // Rotating a SERVER ssh-bound PASSWORD credential to an unsafe SSH username must return 400.
    let c_ssh_pw_resp = client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-SPEC-SSH-PW".into()),
            name: "SSH PW".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::Password {
                username: "ops".into(),
                password: "secret | 1".into(),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(c_ssh_pw_resp.status(), reqwest::StatusCode::CREATED);
    let srv_ssh_pw_resp = client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-SPEC-SSH-PW".into()),
            name: "SSH PW Server".into(),
            default_alias: "srv_ssh_pw".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Server {
                host: "10.0.9.88".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: "CRED-SPEC-SSH-PW".into(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(srv_ssh_pw_resp.status(), reqwest::StatusCode::CREATED);
    let bad_rot = client
        .post(format!(
            "{ctrl_url}/api/v1/credentials/CRED-SPEC-SSH-PW/rotate"
        ))
        .bearer_auth(adm)
        .json(&RotateCredentialRequest {
            payload: CredentialSecretPayload::Password {
                username: "bad \"user\"; id".into(),
                password: "newpw".into(),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_rot.status(), reqwest::StatusCode::BAD_REQUEST);

    // Rotate PASSWORD to a new special-char value while ACTIVE -> ITEM-2 receives it via pre-dispatch resource_sync.
    let rot: RotateCredentialResponse = client
        .post(format!("{ctrl_url}/api/v1/credentials/CRED-SPEC-PW/rotate"))
        .bearer_auth(adm)
        .json(&RotateCredentialRequest {
            payload: CredentialSecretPayload::Password {
                username: special_user.into(),
                password: rotated_pw.into(),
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
    assert_eq!(rot.pending_sync_count, 1);

    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Completed,
    )
    .await;

    let art_dir = node_root.join("ws/workspaces/spec-chars/artifacts");
    assert_eq!(
        std::fs::read(art_dir.join("sudo_user.bin")).unwrap(),
        special_user.as_bytes()
    );
    assert_eq!(
        std::fs::read(art_dir.join("sudo_pass.bin")).unwrap(),
        special_pw.as_bytes()
    );
    assert_eq!(
        std::fs::read(art_dir.join("spec_tok.bin")).unwrap(),
        special_tok.as_bytes()
    );
    assert_eq!(
        std::fs::read(art_dir.join("ssh_user.bin")).unwrap(),
        special_ssh_user.as_bytes()
    );
    assert_eq!(
        std::fs::read(art_dir.join("ssh_pp.bin")).unwrap(),
        special_pp.as_bytes()
    );
    assert_eq!(
        std::fs::read(art_dir.join("spec_kv.bin")).unwrap(),
        special_kv.as_bytes()
    );
    assert_eq!(
        std::fs::read(art_dir.join("sudo_pass_rotated.bin")).unwrap(),
        rotated_pw.as_bytes()
    );

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[cfg(unix)]
#[tokio::test]
async fn t10_unicode_kv_keys_preview_sync_and_redaction_e2e() {
    let ctrl_tmp = TempDir::new().unwrap();
    let node_tmp = TempDir::new().unwrap();
    let node_root = node_tmp.path();
    std::fs::create_dir_all(node_root.join("ws")).unwrap();
    std::fs::create_dir_all(node_root.join("scratch")).unwrap();

    let adm = "adm-t10";
    let cls = "cls-t10";
    let (ctrl_h, ctrl_url) = start_control(ctrl_tmp.path(), Some(adm), Some(cls)).await;
    let (agent_h, _) = start_agent(
        "node-t10",
        &node_root.join("ws"),
        &node_root.join("scratch"),
        &ctrl_url,
        Some(cls),
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-t10").await;

    let initial_pw = "cn_pw_secret_value_1";
    let rotated_pw = "cn_pw_rotated_value_2";

    let create_cred = client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-CN-KV".into()),
            name: "中文秘钥".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([
                    ("密码".into(), initial_pw.into()),
                    ("账号".into(), "cn_acct_1".into()),
                ]),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(create_cred.status(), reqwest::StatusCode::CREATED);

    let rot_cred = client
        .post(format!("{ctrl_url}/api/v1/credentials/CRED-CN-KV/rotate"))
        .bearer_auth(adm)
        .json(&RotateCredentialRequest {
            payload: CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([
                    ("密码".into(), rotated_pw.into()),
                    ("账号".into(), "cn_acct_2".into()),
                ]),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(rot_cred.status(), reqwest::StatusCode::OK);

    let create_cfg = client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("CFG-CN".into()),
            name: "中文配置".into(),
            default_alias: "cn_cfg".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::KvConfig {
                entries: BTreeMap::from([("区域".into(), "cn-hangzhou".into())]),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(create_cfg.status(), reqwest::StatusCode::CREATED);

    let bindings = vec![
        WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectCredential {
                credential_id: "CRED-CN-KV".into(),
                alias: "cn_kv".into(),
                env_aliases: BTreeMap::from([("密码".into(), "PORTAL_PASS".into())]),
            },
            read_only_notice: None,
        },
        WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectResource {
                resource_id: "CFG-CN".into(),
                alias_override: None,
                env_aliases: BTreeMap::from([("区域".into(), "CUSTOM_REGION".into())]),
            },
            read_only_notice: None,
        },
    ];

    let seg_pw = derive_kv_env_segment("密码");
    let seg_region = derive_kv_env_segment("区域");
    let cred_pw_var = format!("TF_CRED_CN_KV_{seg_pw}");
    let cfg_region_var = format!("TF_CFG_CN_CFG_{seg_region}");

    let preview: WorkspaceResourcesView = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/_draft/resources/preview"
        ))
        .bearer_auth(adm)
        .json(&PreviewWorkspaceResourcesRequest {
            bindings: bindings.clone(),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        preview.conflicts.is_empty(),
        "unexpected preview conflicts: {:?}",
        preview.conflicts
    );
    assert_eq!(
        preview.resources_json_preview["credentials"][0]["key_envs"]["密码"].as_str(),
        Some(cred_pw_var.as_str())
    );
    assert_eq!(
        preview.resources_json_preview["kv_configs"][0]["key_envs"]["区域"].as_str(),
        Some(cfg_region_var.as_str())
    );
    let preview_str = serde_json::to_string(&preview).unwrap();
    assert!(!preview_str.contains(rotated_pw));

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-CN-KV".into()),
            name: "Unicode KV Keys".into(),
            work_dir: Some("unicode-kv".into()),
            owner_group: "ops".into(),
            common_goal: "verify unicode kv keys end-to-end".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P0,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            seed_files: vec![],
            assigned_node_id: None,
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

    let saved: WorkspaceResourcesView = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PreviewWorkspaceResourcesRequest { bindings })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        saved.conflicts.is_empty(),
        "put conflicts: {:?}",
        saved.conflicts
    );

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: Some("TSK-T10".into()),
            seq_order: Some(1),
            name: "Verify Unicode KV".into(),
            goal_description: "dump derived and aliased env vars".into(),
            priority: TaskPriority::P0,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let exec_cmd = format!(
        "sh -c 'mkdir -p artifacts && cp \"$TASKFLOW_RESOURCES_FILE\" artifacts/resources.json && printf \"%s\" \"${cred_pw_var}\" > artifacts/derived_pw.bin && printf \"%s\" \"$PORTAL_PASS\" > artifacts/alias_pw.bin && printf \"%s\" \"${cfg_region_var}\" > artifacts/derived_region.bin && printf \"%s\" \"$CUSTOM_REGION\" > artifacts/alias_region.bin && printf \"LEAK_CN_PW=%s\\n\" \"$PORTAL_PASS\" && sleep 4'"
    );
    let _item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: Some("ITEM-T10-1".into()),
            step_index: Some(1),
            depends_on: vec![],
            name: "Dump Unicode KV".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: exec_cmd,
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ord: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-t10".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "host".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord.order_id).await;
    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Active,
    )
    .await;

    let expected_placeholder = format!("[REDACTED:cn_kv_{}]", seg_pw.to_ascii_lowercase());
    let mut saw_redacted = false;
    let mut last_rt = String::new();
    for _ in 0..60 {
        let rt_json: Value = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/runtime?tail=200",
                ws.workspace_id
            ))
            .bearer_auth(adm)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let tail_text = rt_json
            .get("recent_output_tail")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        item.get("text")
                            .or_else(|| item.get("chunk"))
                            .and_then(Value::as_str)
                    })
                    .collect::<Vec<_>>()
                    .join("")
            })
            .unwrap_or_default();
        let rt_str = serde_json::to_string(&rt_json).unwrap();
        assert!(
            !tail_text.contains(rotated_pw) && !rt_str.contains(rotated_pw),
            "Chinese KV_SECRET value leaked in runtime output: {rt_str}"
        );
        if tail_text.contains(&expected_placeholder) {
            saw_redacted = true;
            break;
        }
        last_rt = rt_str;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_redacted,
        "expected {expected_placeholder} in runtime output: {last_rt}"
    );

    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Completed,
    )
    .await;

    let art_dir = node_root.join("ws/workspaces/unicode-kv/artifacts");
    assert_eq!(
        std::fs::read_to_string(art_dir.join("derived_pw.bin")).unwrap(),
        rotated_pw
    );
    assert_eq!(
        std::fs::read_to_string(art_dir.join("alias_pw.bin")).unwrap(),
        rotated_pw
    );
    assert_eq!(
        std::fs::read_to_string(art_dir.join("derived_region.bin")).unwrap(),
        "cn-hangzhou"
    );
    assert_eq!(
        std::fs::read_to_string(art_dir.join("alias_region.bin")).unwrap(),
        "cn-hangzhou"
    );
    let mat_manifest: Value =
        serde_json::from_slice(&std::fs::read(art_dir.join("resources.json")).unwrap()).unwrap();
    assert_eq!(
        mat_manifest["credentials"][0]["key_envs"]["密码"].as_str(),
        Some(cred_pw_var.as_str())
    );
    assert_eq!(
        mat_manifest["kv_configs"][0]["key_envs"]["区域"].as_str(),
        Some(cfg_region_var.as_str())
    );

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}

#[cfg(unix)]
#[tokio::test]
async fn t11_domain_and_hyphen_resource_aliases_e2e() {
    let ctrl_tmp = TempDir::new().unwrap();
    let node_tmp = TempDir::new().unwrap();
    let node_root = node_tmp.path();
    std::fs::create_dir_all(node_root.join("ws")).unwrap();
    std::fs::create_dir_all(node_root.join("scratch")).unwrap();

    let adm = "adm-t11";
    let cls = "cls-t11";
    let (ctrl_h, ctrl_url) = start_control(ctrl_tmp.path(), Some(adm), Some(cls)).await;
    let (agent_h, _) = start_agent(
        "node-t11",
        &node_root.join("ws"),
        &node_root.join("scratch"),
        &ctrl_url,
        Some(cls),
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-t11").await;

    let ssh_resp = client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-T11-SSH".into()),
            name: "T11 SSH".into(),
            owner_group: "web".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::SshKey {
                username: "ops".into(),
                private_key:
                    "-----BEGIN OPENSSH PRIVATE KEY-----\nt11_key_body_0123456\n-----END OPENSSH PRIVATE KEY-----"
                        .into(),
                passphrase: None,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(ssh_resp.status(), reqwest::StatusCode::CREATED);

    let srv_resp = client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("SRV-T11-WWW".into()),
            name: "WWW Muidea".into(),
            default_alias: "www.muidea.com".into(),
            owner_group: "web".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Server {
                host: "www.muidea.com".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: "CRED-T11-SSH".into(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(srv_resp.status(), reqwest::StatusCode::CREATED);

    let ep_resp = client
        .post(format!("{ctrl_url}/api/v1/resources"))
        .bearer_auth(adm)
        .json(&CreateSharedResourceRequest {
            resource_id: Some("EP-T11-API".into()),
            name: "API Muidea".into(),
            default_alias: "api-v2.muidea.com".into(),
            owner_group: "web".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api-v2.muidea.com/v1".into(),
                environment: Some("prod".into()),
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(ep_resp.status(), reqwest::StatusCode::CREATED);

    let bindings = vec![
        WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectResource {
                resource_id: "SRV-T11-WWW".into(),
                alias_override: None,
                env_aliases: BTreeMap::new(),
            },
            read_only_notice: None,
        },
        WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectResource {
                resource_id: "EP-T11-API".into(),
                alias_override: None,
                env_aliases: BTreeMap::new(),
            },
            read_only_notice: None,
        },
        WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectCredential {
                credential_id: "CRED-T11-SSH".into(),
                alias: "auth.muidea.com".into(),
                env_aliases: BTreeMap::new(),
            },
            read_only_notice: None,
        },
    ];

    let preview: WorkspaceResourcesView = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/_draft/resources/preview"
        ))
        .bearer_auth(adm)
        .json(&PreviewWorkspaceResourcesRequest {
            bindings: bindings.clone(),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        preview.conflicts.is_empty(),
        "conflicts: {:?}",
        preview.conflicts
    );

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-T11-DOM".into()),
            name: "Domain Aliases".into(),
            work_dir: Some("domain-aliases".into()),
            owner_group: "web".into(),
            common_goal: "verify domain and hyphen aliases e2e".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P0,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            seed_files: vec![],
            assigned_node_id: None,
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

    let saved: WorkspaceResourcesView = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/resources",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PreviewWorkspaceResourcesRequest { bindings })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        saved.conflicts.is_empty(),
        "put conflicts: {:?}",
        saved.conflicts
    );

    let task: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: Some("TSK-T11".into()),
            seq_order: Some(1),
            name: "Dump Domain Alias Env".into(),
            goal_description: "dump ssh config and env".into(),
            priority: TaskPriority::P0,
            task_params: json!({}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let _item: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws.workspace_id, task.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: Some("ITEM-T11-1".into()),
            step_index: Some(1),
            depends_on: vec![],
            name: "Capture".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "sh -c 'mkdir -p artifacts && cp \"$TASKFLOW_SSH_CONFIG\" artifacts/ssh_config && printf \"%s\" \"$TF_SRV_WWW_MUIDEA_COM_HOST\" > artifacts/srv_host.bin && printf \"%s\" \"$TF_EP_API_V2_MUIDEA_COM_URL\" > artifacts/ep_url.bin && printf \"%s\" \"$TF_CRED_AUTH_MUIDEA_COM_KEY_FILE\" > artifacts/cred_key_file.bin'".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ord: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-t11".into()),
            mode: MigrationMode::ColdTakeover,
            operator: "e2e".into(),
            reason: "host".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord.order_id).await;
    wait_for_ws_status(
        &client,
        &ctrl_url,
        adm,
        &ws.workspace_id,
        WorkspaceStatus::Completed,
    )
    .await;

    let art_dir = node_root.join("ws/workspaces/domain-aliases/artifacts");
    let ssh_cfg = std::fs::read_to_string(art_dir.join("ssh_config")).unwrap();
    assert!(ssh_cfg.contains("Host www.muidea.com"), "{ssh_cfg}");
    assert_eq!(
        std::fs::read_to_string(art_dir.join("srv_host.bin")).unwrap(),
        "www.muidea.com"
    );
    assert_eq!(
        std::fs::read_to_string(art_dir.join("ep_url.bin")).unwrap(),
        "https://api-v2.muidea.com/v1"
    );
    let key_file_path = std::fs::read_to_string(art_dir.join("cred_key_file.bin")).unwrap();
    assert!(
        key_file_path.ends_with("cred_auth.muidea.com.key"),
        "{key_file_path}"
    );
    assert!(Path::new(&key_file_path).exists(), "{key_file_path}");

    let _ = agent_h.shutdown_checked(ShutdownOptions::default()).await;
    let _ = ctrl_h.shutdown_checked(ShutdownOptions::default()).await;
}
