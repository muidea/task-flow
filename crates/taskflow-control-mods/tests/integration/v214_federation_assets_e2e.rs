use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Redirect, Response},
    routing::any,
};
use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path as StdPath,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    CreateCredentialRequest, CreateFederationMemberRequest, CreateFederationMemberTokenRequest,
    CreateFederationMemberTokenResponse, CreateGovernanceProfileRequest,
    CreateSharedKnowledgePackRequest, CreateSharedResourceRequest, CreateWorkspaceRequest,
    CredentialSecretPayload, FEDERATION_CHANNEL_AUTH_HEADER, FederationAbsorbExecuteRequest,
    FederationAbsorbMode, FederationAssetConflictResolution, FederationAssetKind,
    FederationAssetLink, FederationAssetLinksQuery, FederationAssetPreviewResponse,
    FederationAssetSelection, FederationAssetSyncStatus, FederationAssetTransferResponse,
    FederationConflictAction, FederationDistributeExecuteRequest,
    FederationDistributePreviewRequest, FederationHubChannelOpenRequest,
    FederationHubChannelStatusResponse, FederationLocalConfig, FederationMemberSummary,
    FederationOperationAudit, FederationOwnershipMode, FederationRole, FederationTokenScope,
    GitRepoSource, GovernanceProfileCategory, GovernanceProfileSpec, GovernanceVersionMode,
    InteractionTimeoutPolicy, KnowledgeVisibility, PatchCredentialRequest,
    PatchFederationMemberRequest, ResourceBindingTarget, ResourceCredentialSlot,
    RotateCredentialRequest, SharedContextBindingSource, SharedKnowledgeEntryInput,
    SharedKnowledgePack, SharedPackOriginMetadata, SharedResourceSpec, SharedVersionMode,
    TaskPriority, UpdateFederationConfigRequest, UpdateGovernanceProfileRequest,
    WorkspaceGovernanceBindingInput, WorkspaceResourceBindingInput, WorkspaceRetentionPolicy,
    WorkspaceSharedContextBindingInput,
};
use taskflow_storage::{StorageFactory, TaskFlowRepo};
use tempfile::TempDir;
use tokio::sync::Mutex;

const ADMIN_TOKEN: &str = "adm-v214-fed-secret-9988";
const CLUSTER_TOKEN: &str = "cls-v214-fed-secret-7766";

fn toml_path(p: &StdPath) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn no_proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

struct FedTestCluster {
    _tmp: TempDir,
    handle: ApplicationHandle,
    base_url: String,
    repo: TaskFlowRepo,
    client: reqwest::Client,
}

impl FedTestCluster {
    async fn start(name: &str) -> Self {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let db_path = root.join("control.db");
        let repos_dir = root.join("git-repos");
        let att_dir = root.join("draft-attachments");
        let upd_cache = root.join("updates/cache");
        let upd_backup = root.join("updates/backup");
        let upd_state = root.join("updates/state");
        for d in [&repos_dir, &att_dir, &upd_cache, &upd_backup, &upd_state] {
            fs::create_dir_all(d).unwrap();
        }
        let db_url = format!("sqlite://{}", toml_path(&db_path));
        let toml_text = format!(
            r#"
[application]
name = "{name}"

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
health_sweep_interval_secs = 5
suspect_after_secs = 30
unreachable_after_secs = 60

[modules.state-ledger]
enabled = true

[modules.hosting-proxy]
enabled = true
[modules.hosting-proxy.config]
cluster_token = "{CLUSTER_TOKEN}"

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = false
cluster_token = "{CLUSTER_TOKEN}"

[modules.auto-scheduler]
enabled = false

[modules.control-http]
enabled = true
[modules.control-http.config]
listen_addr = "127.0.0.1:0"
enable_ui = false
draft_attachments_dir = "{}"
update_cache_dir = "{}"
update_backup_dir = "{}"
update_state_dir = "{}"
update_check_interval_secs = 0
admin_api_token = "{ADMIN_TOKEN}"
cluster_token = "{CLUSTER_TOKEN}"

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 10
"#,
            toml_path(&repos_dir),
            toml_path(&att_dir),
            toml_path(&upd_cache),
            toml_path(&upd_backup),
            toml_path(&upd_state),
        );

        let mut comp = CompositionConfig::parse(&toml_text).unwrap();
        taskflow_control_mods::propagate_shared_control_config(&mut comp);
        let runtime_health = RuntimeHealthSlot::new(name);
        let http_factory = ControlHttpFactory::new(runtime_health.clone());
        let bound = http_factory.bound_addr.clone();

        let mut builder = ApplicationBuilder::new(name);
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
        let base_url = format!("http://{addr}");
        let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
        Self {
            _tmp: tmp,
            handle,
            base_url,
            repo,
            client: no_proxy_client(),
        }
    }

    fn auth(&self) -> String {
        format!("Bearer {ADMIN_TOKEN}")
    }

    async fn put_config(&self, req: UpdateFederationConfigRequest) -> FederationLocalConfig {
        let resp = self
            .client
            .put(format!("{}/api/v1/federation/config", self.base_url))
            .header("Authorization", self.auth())
            .json(&req)
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success(), "put_config: {}", resp.status());
        resp.json().await.unwrap()
    }

    async fn issue_token(
        &self,
        req: CreateFederationMemberTokenRequest,
    ) -> CreateFederationMemberTokenResponse {
        let resp = self
            .client
            .post(format!("{}/api/v1/federation/member/tokens", self.base_url))
            .header("Authorization", self.auth())
            .json(&req)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        resp.json().await.unwrap()
    }

    async fn register_member(&self, req: CreateFederationMemberRequest) -> FederationMemberSummary {
        let resp = self
            .client
            .post(format!("{}/api/v1/federation/hub/members", self.base_url))
            .header("Authorization", self.auth())
            .json(&req)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "register_member: {}",
            resp.text().await.unwrap()
        );
        resp.json().await.unwrap()
    }

    async fn open_channel(
        &self,
        member_id: &str,
        idle_secs: Option<u64>,
    ) -> FederationHubChannelStatusResponse {
        let resp = self
            .client
            .post(format!(
                "{}/api/v1/federation/hub/members/{member_id}/channel/open",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .json(&FederationHubChannelOpenRequest {
                requested_idle_secs: idle_secs,
            })
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "open_channel failed: {} {}",
            resp.status(),
            resp.text().await.unwrap()
        );
        resp.json().await.unwrap()
    }

    async fn close_channel(&self, member_id: &str) {
        let resp = self
            .client
            .post(format!(
                "{}/api/v1/federation/hub/members/{member_id}/channel/close",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
    }

    async fn distribute(
        &self,
        member_id: &str,
        req: FederationDistributeExecuteRequest,
    ) -> FederationAssetTransferResponse {
        let resp = self
            .client
            .post(format!(
                "{}/api/v1/federation/hub/members/{member_id}/assets/distribute",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .json(&req)
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "distribute failed: {} {}",
            resp.status(),
            resp.text().await.unwrap()
        );
        resp.json().await.unwrap()
    }

    async fn absorb(
        &self,
        member_id: &str,
        req: FederationAbsorbExecuteRequest,
    ) -> FederationAssetTransferResponse {
        let resp = self
            .client
            .post(format!(
                "{}/api/v1/federation/hub/members/{member_id}/assets/absorb",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .json(&req)
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "absorb failed: {} {}",
            resp.status(),
            resp.text().await.unwrap()
        );
        resp.json().await.unwrap()
    }

    async fn shutdown(self) {
        let _ = self
            .handle
            .shutdown_checked(ShutdownOptions::default())
            .await;
    }
}

fn base_create_ws_req(id: &str, name: &str) -> CreateWorkspaceRequest {
    CreateWorkspaceRequest {
        workspace_id: Some(id.into()),
        name: name.into(),
        owner_group: "core".into(),
        common_goal: format!("goal for {name}"),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "main".into(),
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
    }
}

async fn setup_pair(
    name: &str,
) -> (
    FedTestCluster,
    FedTestCluster,
    FederationMemberSummary,
    String,
) {
    let hub = FedTestCluster::start(&format!("{name}-hub")).await;
    let member = FedTestCluster::start(&format!("{name}-mem")).await;
    hub.put_config(UpdateFederationConfigRequest {
        cluster_name: Some("Hub Cluster".into()),
        role: Some(FederationRole::Hub),
        ..Default::default()
    })
    .await;
    member
        .put_config(UpdateFederationConfigRequest {
            cluster_name: Some("Member Cluster".into()),
            role: Some(FederationRole::Member),
            member_enabled: Some(true),
            default_channel_idle_secs: Some(900),
        })
        .await;
    let tok = member
        .issue_token(CreateFederationMemberTokenRequest {
            label: "hub-main".into(),
            scope: FederationTokenScope::AssetsSync,
            allowed_cidrs: vec!["127.0.0.0/8".into()],
            window_expires_at: None,
            window_ttl_secs: Some(3600),
        })
        .await;
    let registered = hub
        .register_member(CreateFederationMemberRequest {
            name: "member-a".into(),
            endpoint_url: member.base_url.clone(),
            peer_token: tok.plaintext_token,
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    (hub, member, registered, tok.token.token_id)
}

#[tokio::test]
async fn a1_ondemand_channel_open_refresh_close_and_idle_timeout_destroys_key() {
    let (hub, member, m, _tid) = setup_pair("fed-a1").await;

    // Open channel & refresh catalog
    let opened = hub.open_channel(&m.member_id, Some(900)).await;
    assert!(opened.channel_open);
    let sid = opened.channel_session_id.unwrap();
    assert!(opened.catalog.is_some());

    let refresh_resp = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/catalog/refresh",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(refresh_resp.status(), StatusCode::OK);
    let refreshed: FederationMemberSummary = refresh_resp.json().await.unwrap();
    assert!(refreshed.last_synced_at.is_some());

    // Close channel -> subsequent refresh fails (409)
    hub.close_channel(&m.member_id).await;
    let after_close = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/catalog/refresh",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(after_close.status(), StatusCode::CONFLICT);
    let closed_on_mem = member
        .client
        .get(format!(
            "{}/api/v1/federation/member/channel/{sid}/catalog",
            member.base_url
        ))
        .header(FEDERATION_CHANNEL_AUTH_HEADER, "stale")
        .send()
        .await
        .unwrap();
    assert_eq!(closed_on_mem.status(), StatusCode::UNAUTHORIZED);

    // Reopen with 1s idle timeout -> sleep -> expired & key destroyed
    let short_open = hub.open_channel(&m.member_id, Some(1)).await;
    let short_sid = short_open.channel_session_id.unwrap();
    tokio::time::sleep(Duration::from_millis(1250)).await;

    let expired_refresh = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/catalog/refresh",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(expired_refresh.status(), StatusCode::CONFLICT);

    let status_str = hub
        .repo
        .get_federation_channel_session_status("HUB", &short_sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status_str, "EXPIRED");

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a2_member_token_expiry_revocation_scope_guard_and_cidr_whitelist() {
    let hub = FedTestCluster::start("fed-a2-hub").await;
    let member = FedTestCluster::start("fed-a2-mem").await;
    hub.put_config(UpdateFederationConfigRequest {
        cluster_name: Some("Hub".into()),
        role: Some(FederationRole::Hub),
        ..Default::default()
    })
    .await;
    member
        .put_config(UpdateFederationConfigRequest {
            cluster_name: Some("Mem".into()),
            role: Some(FederationRole::Member),
            member_enabled: Some(true),
            ..Default::default()
        })
        .await;

    // SSRF & insecure URL rejection on hub registration
    for bad_url in [
        "http://member.example.com:19080",
        "http://169.254.169.254/latest/meta-data",
        "https://user:pass@member.example.com:19080",
        "http://127.0.0.1:19080", // without allow_insecure_loopback
    ] {
        let r = hub
            .client
            .post(format!("{}/api/v1/federation/hub/members", hub.base_url))
            .header("Authorization", hub.auth())
            .json(&CreateFederationMemberRequest {
                name: "bad".into(),
                endpoint_url: bad_url.into(),
                peer_token: "tfed_dummy".into(),
                allow_insecure_http: false,
                allow_insecure_loopback: bad_url.contains("169.254"),
            })
            .send()
            .await
            .unwrap();
        assert_eq!(
            r.status(),
            StatusCode::BAD_REQUEST,
            "should reject {bad_url}"
        );
    }

    // Redirect trap server must NOT forward Peer Token
    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_hits_clone = trap_hits.clone();
    let trap_app = Router::new()
        .route(
            "/api/v1/federation/member/channel/open",
            axum::routing::post(|| async { Redirect::temporary("/trap") }),
        )
        .route(
            "/trap",
            any(move |headers: HeaderMap| {
                let c = trap_hits_clone.clone();
                async move {
                    if headers.get("authorization").is_some() {
                        c.fetch_add(1, Ordering::SeqCst);
                    }
                    StatusCode::OK
                }
            }),
        );
    let trap_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trap_addr = trap_listener.local_addr().unwrap();
    let trap_task = tokio::spawn(async move {
        let _ = axum::serve(trap_listener, trap_app).await;
    });
    let redir_member = hub
        .register_member(CreateFederationMemberRequest {
            name: "redir".into(),
            endpoint_url: format!("http://{trap_addr}"),
            peer_token: "tfed_never_leak".into(),
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    let redir_open = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/channel/open",
            hub.base_url, redir_member.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(redir_open.status(), StatusCode::CONFLICT);
    assert_eq!(trap_hits.load(Ordering::SeqCst), 0);
    trap_task.abort();

    // Expired token -> 401
    let expired_tok = member
        .issue_token(CreateFederationMemberTokenRequest {
            label: "expired".into(),
            scope: FederationTokenScope::AssetsSync,
            allowed_cidrs: vec![],
            window_expires_at: Some("2020-01-01T00:00:00Z".into()),
            window_ttl_secs: None,
        })
        .await;
    let m_exp = hub
        .register_member(CreateFederationMemberRequest {
            name: "mem-exp".into(),
            endpoint_url: member.base_url.clone(),
            peer_token: expired_tok.plaintext_token,
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    let exp_open = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/channel/open",
            hub.base_url, m_exp.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(exp_open.status(), StatusCode::UNAUTHORIZED);

    // Mismatched CIDR -> 403
    let cidr_tok = member
        .issue_token(CreateFederationMemberTokenRequest {
            label: "bad-cidr".into(),
            scope: FederationTokenScope::CatalogOnly,
            allowed_cidrs: vec!["10.99.0.0/16".into()],
            window_expires_at: None,
            window_ttl_secs: Some(3600),
        })
        .await;
    let m_cidr = hub
        .register_member(CreateFederationMemberRequest {
            name: "mem-cidr".into(),
            endpoint_url: member.base_url.clone(),
            peer_token: cidr_tok.plaintext_token,
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    let cidr_open = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/channel/open",
            hub.base_url, m_cidr.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(cidr_open.status(), StatusCode::FORBIDDEN);

    // CATALOG_ONLY scope allows catalog but rejects assets/export & distribute -> 403
    let cat_tok = member
        .issue_token(CreateFederationMemberTokenRequest {
            label: "cat-only".into(),
            scope: FederationTokenScope::CatalogOnly,
            allowed_cidrs: vec!["127.0.0.0/8".into()],
            window_expires_at: None,
            window_ttl_secs: Some(3600),
        })
        .await;
    let m_cat = hub
        .register_member(CreateFederationMemberRequest {
            name: "mem-cat".into(),
            endpoint_url: member.base_url.clone(),
            peer_token: cat_tok.plaintext_token,
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    let _ = hub.open_channel(&m_cat.member_id, None).await;
    let blocked_abs = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/assets/absorb",
            hub.base_url, m_cat.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationAbsorbExecuteRequest {
            selections: vec![FederationAssetSelection {
                asset_kind: FederationAssetKind::Credential,
                asset_id: "CRED-NONE".into(),
            }],
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_abs.status(), StatusCode::FORBIDDEN);

    // Revoking token immediately evicts active session
    let rev = member
        .client
        .delete(format!(
            "{}/api/v1/federation/member/tokens/{}",
            member.base_url, cat_tok.token.token_id
        ))
        .header("Authorization", member.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(rev.status(), StatusCode::NO_CONTENT);
    let after_rev = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/catalog/refresh",
            hub.base_url, m_cat.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(after_rev.status(), StatusCode::UNAUTHORIZED);

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a3_x25519_hkdf_chacha20_credential_envelope_zero_plaintext_and_independent_master_key_reencrypt()
 {
    let hub = FedTestCluster::start("fed-a3-hub").await;
    let member = FedTestCluster::start("fed-a3-mem").await;
    hub.put_config(UpdateFederationConfigRequest {
        cluster_name: Some("Hub".into()),
        role: Some(FederationRole::Hub),
        ..Default::default()
    })
    .await;
    member
        .put_config(UpdateFederationConfigRequest {
            cluster_name: Some("Mem".into()),
            role: Some(FederationRole::Member),
            member_enabled: Some(true),
            ..Default::default()
        })
        .await;
    let tok = member
        .issue_token(CreateFederationMemberTokenRequest {
            label: "wire-proxy".into(),
            scope: FederationTokenScope::AssetsSync,
            allowed_cidrs: vec![],
            window_expires_at: None,
            window_ttl_secs: None,
        })
        .await;

    // Transparent wire-capturing HTTP proxy between Hub and Member
    type ProxyState = (String, reqwest::Client, Arc<Mutex<Vec<String>>>);
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let proxy_state: ProxyState = (member.base_url.clone(), no_proxy_client(), captured.clone());
    let proxy_app = Router::new()
        .route(
            "/{*rest}",
            any(
                |State((target, client, log)): State<ProxyState>,
                 Path(rest): Path<String>,
                 method: axum::http::Method,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    log.lock()
                        .await
                        .push(String::from_utf8_lossy(&body).to_string());
                    let url = format!("{target}/{rest}");
                    let mut req = client.request(method, &url).body(body.to_vec());
                    if let Some(a) = headers.get("authorization") {
                        req = req.header("authorization", a);
                    }
                    if let Some(c) = headers.get("content-type") {
                        req = req.header("content-type", c);
                    }
                    if let Some(f) = headers.get(FEDERATION_CHANNEL_AUTH_HEADER) {
                        req = req.header(FEDERATION_CHANNEL_AUTH_HEADER, f);
                    }
                    let resp = req.send().await.unwrap();
                    let status = resp.status();
                    let resp_bytes = resp.bytes().await.unwrap();
                    log.lock()
                        .await
                        .push(String::from_utf8_lossy(&resp_bytes).to_string());
                    Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(resp_bytes))
                        .unwrap()
                        .into_response()
                },
            ),
        )
        .with_state(proxy_state);
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let proxy_task = tokio::spawn(async move {
        let _ = axum::serve(proxy_listener, proxy_app).await;
    });

    let m = hub
        .register_member(CreateFederationMemberRequest {
            name: "member-via-proxy".into(),
            endpoint_url: format!("http://{proxy_addr}"),
            peer_token: tok.plaintext_token,
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    let secret = "sk-hub-x25519-ultra-secret-4242";
    let hub_cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "llm-key".into(),
            owner_group: "core".into(),
            tags: vec!["fed".into()],
            description: "encrypted envelope test".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: secret.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: Some("https://llm.example.com".into()),
            },
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;
    let res = hub
        .distribute(
            &m.member_id,
            FederationDistributeExecuteRequest {
                selections: vec![FederationAssetSelection {
                    asset_kind: FederationAssetKind::Credential,
                    asset_id: hub_cred.credential_id.clone(),
                }],
                ownership_mode: FederationOwnershipMode::HubManaged,
                ..Default::default()
            },
        )
        .await;
    let target_cid = res.results[0].target_asset_id.clone().unwrap();

    // Zero plaintext in captured wire traffic
    let wire_dump = captured.lock().await.join("\n");
    assert!(
        !wire_dump.contains(secret),
        "plaintext secret leaked on wire!"
    );

    // Zero plaintext in Hub & Member audits
    let hub_audits: Vec<FederationOperationAudit> = hub
        .client
        .get(format!("{}/api/v1/federation/hub/audits", hub.base_url))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!serde_json::to_string(&hub_audits).unwrap().contains(secret));

    // Member decrypts cleanly with its own independent MasterKey!
    let (_summary, decrypted) = member
        .repo
        .decrypt_credential_secret(&target_cid)
        .await
        .unwrap();
    match decrypted {
        CredentialSecretPayload::ApiToken { token, .. } => assert_eq!(token, secret),
        other => panic!("unexpected payload: {other:?}"),
    }

    proxy_task.abort();
    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a4_hub_managed_readonly_409_protection_and_emergency_detach_restores_local_edit() {
    let (hub, member, m, _) = setup_pair("fed-a4").await;
    let cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "managed-cred".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-managed-1111".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let (res, _) = hub
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: None,
            name: "managed-res".into(),
            default_alias: "managed_kv".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::KvConfig {
                entries: [("MODE".into(), "hub".into())].into_iter().collect(),
            },
        })
        .await
        .unwrap();
    let gov = hub
        .repo
        .create_governance_profile(CreateGovernanceProfileRequest {
            slug: "managed-custom-gov".into(),
            name: "Managed Custom Gov".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            enabled: true,
            spec: GovernanceProfileSpec::default(),
            auto_attach_rules: None,
        })
        .await
        .unwrap();
    let pack = hub
        .repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "managed-pack".into(),
            name: "Managed Pack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "guide.md".into(),
                title: "Guide".into(),
                content_markdown: "# Hello".into(),
            }],
            origin_metadata: None,
            auto_attach_rules: None,
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;
    let dist = hub
        .distribute(
            &m.member_id,
            FederationDistributeExecuteRequest {
                selections: vec![
                    FederationAssetSelection {
                        asset_kind: FederationAssetKind::Credential,
                        asset_id: cred.credential_id.clone(),
                    },
                    FederationAssetSelection {
                        asset_kind: FederationAssetKind::SharedResource,
                        asset_id: res.resource_id.clone(),
                    },
                    FederationAssetSelection {
                        asset_kind: FederationAssetKind::GovernanceProfile,
                        asset_id: gov.profile_id.clone(),
                    },
                    FederationAssetSelection {
                        asset_kind: FederationAssetKind::SharedKnowledgePack,
                        asset_id: pack.pack_id.clone(),
                    },
                ],
                ownership_mode: FederationOwnershipMode::HubManaged,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(dist.results.len(), 4);

    // Member local edits & deletes MUST return 409 Conflict
    assert_eq!(
        member
            .client
            .patch(format!(
                "{}/api/v1/credentials/{}",
                member.base_url, cred.credential_id
            ))
            .header("Authorization", member.auth())
            .json(&json!({ "name": "hacked" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        member
            .client
            .delete(format!(
                "{}/api/v1/credentials/{}",
                member.base_url, cred.credential_id
            ))
            .header("Authorization", member.auth())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        member
            .client
            .patch(format!(
                "{}/api/v1/resources/{}",
                member.base_url, res.resource_id
            ))
            .header("Authorization", member.auth())
            .json(&json!({ "name": "hacked" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        member
            .client
            .delete(format!(
                "{}/api/v1/governance/profiles/{}",
                member.base_url, gov.profile_id
            ))
            .header("Authorization", member.auth())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        member
            .client
            .delete(format!(
                "{}/api/v1/shared-knowledge/packs/{}",
                member.base_url, pack.pack_id
            ))
            .header("Authorization", member.auth())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );

    // Detach credential -> Member can now edit it locally!
    let mem_links: Vec<FederationAssetLink> = member
        .client
        .get(format!(
            "{}/api/v1/federation/member/assets/links",
            member.base_url
        ))
        .header("Authorization", member.auth())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cred_link = mem_links
        .iter()
        .find(|l| l.asset_kind == FederationAssetKind::Credential)
        .unwrap();
    let detach_resp = member
        .client
        .post(format!(
            "{}/api/v1/federation/member/assets/{}/detach",
            member.base_url, cred_link.link_id
        ))
        .header("Authorization", member.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(detach_resp.status(), StatusCode::OK);
    let patch_after = member
        .client
        .patch(format!(
            "{}/api/v1/credentials/{}",
            member.base_url, cred.credential_id
        ))
        .header("Authorization", member.auth())
        .json(&json!({ "name": "local-autonomous-cred" }))
        .send()
        .await
        .unwrap();
    assert_eq!(patch_after.status(), StatusCode::OK);

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a5_hub_rotate_and_profile_upgrade_marks_pending_push_without_outbound_and_pushes_on_demand()
 {
    let (hub, member, m, _) = setup_pair("fed-a5").await;
    let cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "rot-cred".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-v1-initial".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let gov = hub
        .repo
        .create_governance_profile(CreateGovernanceProfileRequest {
            slug: "upgrade-gov".into(),
            name: "Upgrade Gov".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            enabled: true,
            spec: GovernanceProfileSpec::default(),
            auto_attach_rules: None,
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;
    hub.distribute(
        &m.member_id,
        FederationDistributeExecuteRequest {
            selections: vec![
                FederationAssetSelection {
                    asset_kind: FederationAssetKind::Credential,
                    asset_id: cred.credential_id.clone(),
                },
                FederationAssetSelection {
                    asset_kind: FederationAssetKind::GovernanceProfile,
                    asset_id: gov.profile_id.clone(),
                },
            ],
            ownership_mode: FederationOwnershipMode::HubManaged,
            ..Default::default()
        },
    )
    .await;
    hub.close_channel(&m.member_id).await;

    // Bind a Member workspace to the managed credential & governance profile
    let mut ws_req = base_create_ws_req("WS-MEM-A5", "Mem WS");
    ws_req.resource_bindings = vec![WorkspaceResourceBindingInput {
        binding_id: None,
        target: ResourceBindingTarget::DirectCredential {
            credential_id: cred.credential_id.clone(),
            alias: "ROT_TOK".into(),
            env_aliases: Default::default(),
        },
        read_only_notice: None,
    }];
    ws_req.governance_bindings = vec![WorkspaceGovernanceBindingInput {
        profile_id: gov.profile_id.clone(),
        version_mode: GovernanceVersionMode::FollowLatest,
        pinned_revision: None,
        enabled: true,
        disabled_guard_rule_ids: vec![],
        extra_charter_rules: vec![],
        guard_overrides: vec![],
        extra_guard_rules: vec![],
        sort_order: 0,
    }];
    let (ws, _) = member.repo.create_workspace(ws_req, None).await.unwrap();
    let old_digest = ws.resource_bundle_digest.clone();
    let old_gov_rev = ws.governance_policy_revision;

    // Hub rotates credential & upgrades governance profile while channel is closed
    hub.repo
        .rotate_credential(
            &cred.credential_id,
            RotateCredentialRequest {
                payload: CredentialSecretPayload::ApiToken {
                    token: "tok-v2-rotated".into(),
                    scheme: "Bearer".into(),
                    header_name: "Authorization".into(),
                    endpoint_hint: None,
                },
            },
        )
        .await
        .unwrap();
    let mut upgraded_spec = gov.spec.clone();
    upgraded_spec.charter_rules.push("Rule v2".into());
    hub.repo
        .update_governance_profile(
            &gov.profile_id,
            UpdateGovernanceProfileRequest {
                name: "Upgrade Gov v2".into(),
                category: GovernanceProfileCategory::Custom,
                owner_group: "core".into(),
                tags: vec![],
                description: String::new(),
                enabled: true,
                spec: upgraded_spec,
                change_note: "bump to v2".into(),
                auto_sync: false,
                auto_attach_rules: None,
                clear_auto_attach_rules: false,
            },
        )
        .await
        .unwrap();

    // Hub marks both links PENDING_PUSH without pushing to Member
    let pending_links: Vec<FederationAssetLink> = hub
        .client
        .get(format!(
            "{}/api/v1/federation/hub/assets/links?sync_status=PENDING_PUSH",
            hub.base_url
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pending_links.len(), 2);

    // Member still has v1 secret before Hub opens channel
    let (_, before_sec) = member
        .repo
        .decrypt_credential_secret(&cred.credential_id)
        .await
        .unwrap();
    match before_sec {
        CredentialSecretPayload::ApiToken { token, .. } => assert_eq!(token, "tok-v1-initial"),
        _ => panic!("unexpected"),
    }

    // Open channel & push PENDING_PUSH on demand
    let _ = hub.open_channel(&m.member_id, None).await;
    hub.distribute(
        &m.member_id,
        FederationDistributeExecuteRequest {
            pending_push_only: true,
            ownership_mode: FederationOwnershipMode::HubManaged,
            ..Default::default()
        },
    )
    .await;

    let (_, after_sec) = member
        .repo
        .decrypt_credential_secret(&cred.credential_id)
        .await
        .unwrap();
    match after_sec {
        CredentialSecretPayload::ApiToken { token, .. } => assert_eq!(token, "tok-v2-rotated"),
        _ => panic!("unexpected"),
    }
    let ws_after = member.repo.get_workspace("WS-MEM-A5").await.unwrap();
    assert_ne!(ws_after.resource_bundle_digest, old_digest);
    assert!(ws_after.governance_policy_revision > old_gov_rev);

    let pending_after: Vec<FederationAssetLink> = hub
        .client
        .get(format!(
            "{}/api/v1/federation/hub/assets/links?sync_status=PENDING_PUSH",
            hub.base_url
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(pending_after.is_empty());

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a6_absorb_defaults_copy_to_hub_non_invasive_and_optional_promote_to_hub_managed() {
    let (hub, member, m, _) = setup_pair("fed-a6").await;
    let c1 = member
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "mem-local-1".into(),
            owner_group: "edge".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-edge-copy".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let c2 = member
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "mem-local-2".into(),
            owner_group: "edge".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-edge-promote".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;

    // Default absorb = COPY_TO_HUB: Member original remains editable!
    let abs1 = hub
        .absorb(
            &m.member_id,
            FederationAbsorbExecuteRequest {
                selections: vec![FederationAssetSelection {
                    asset_kind: FederationAssetKind::Credential,
                    asset_id: c1.credential_id.clone(),
                }],
                absorb_mode: FederationAbsorbMode::CopyToHub,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(abs1.promoted_count, 0);
    assert_eq!(
        member
            .client
            .patch(format!(
                "{}/api/v1/credentials/{}",
                member.base_url, c1.credential_id
            ))
            .header("Authorization", member.auth())
            .json(&json!({ "name": "mem-still-editable" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let (_, hub_dec1) = hub
        .repo
        .decrypt_credential_secret(abs1.results[0].target_asset_id.as_deref().unwrap())
        .await
        .unwrap();
    match hub_dec1 {
        CredentialSecretPayload::ApiToken { token, .. } => assert_eq!(token, "tok-edge-copy"),
        _ => panic!("unexpected"),
    }

    // Optional absorb = PROMOTE_TO_HUB_MANAGED: Member original becomes read-only 409!
    let abs2 = hub
        .absorb(
            &m.member_id,
            FederationAbsorbExecuteRequest {
                selections: vec![FederationAssetSelection {
                    asset_kind: FederationAssetKind::Credential,
                    asset_id: c2.credential_id.clone(),
                }],
                absorb_mode: FederationAbsorbMode::PromoteToHubManaged,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(abs2.promoted_count, 1);
    assert_eq!(
        member
            .client
            .patch(format!(
                "{}/api/v1/credentials/{}",
                member.base_url, c2.credential_id
            ))
            .header("Authorization", member.auth())
            .json(&json!({ "name": "blocked-now" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a7_resource_accompanied_credential_conflict_strategies_and_builtin_governance_alignment() {
    let (hub, member, m, _) = setup_pair("fed-a7").await;
    let cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "srv-ssh".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::Password {
                username: "deploy".into(),
                password: "pw-secret-accompanied".into(),
            },
        })
        .await
        .unwrap();
    let (res, _) = hub
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: None,
            name: "hub-server".into(),
            default_alias: "prod_srv".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Server {
                host: "10.1.2.3".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: Some("amd64".into()),
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: cred.credential_id.clone(),
                    note: String::new(),
                }],
                extra_meta: Default::default(),
            },
        })
        .await
        .unwrap();

    // Seed colliding alias on Member
    let (mem_existing, _) = member
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: None,
            name: "mem-existing-srv".into(),
            default_alias: "prod_srv".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::KvConfig {
                entries: [("EXISTING".into(), "yes".into())].into_iter().collect(),
            },
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;

    // Distribute resource with include_referenced_credentials=true + REMAP_NEW_ID + builtin governance profile
    let dist = hub
        .distribute(
            &m.member_id,
            FederationDistributeExecuteRequest {
                selections: vec![
                    FederationAssetSelection {
                        asset_kind: FederationAssetKind::SharedResource,
                        asset_id: res.resource_id.clone(),
                    },
                    FederationAssetSelection {
                        asset_kind: FederationAssetKind::GovernanceProfile,
                        asset_id: "gov-core-engineering".into(),
                    },
                    FederationAssetSelection {
                        asset_kind: FederationAssetKind::GovernanceProfile,
                        asset_id: "gov-rust-workspace".into(),
                    },
                ],
                include_referenced_credentials: true,
                ownership_mode: FederationOwnershipMode::HubManaged,
                conflict_resolutions: vec![FederationAssetConflictResolution {
                    asset_kind: Some(FederationAssetKind::SharedResource),
                    source_asset_id: res.resource_id.clone(),
                    action: FederationConflictAction::RemapNewId,
                    override_alias: Some("prod_srv_hub".into()),
                    override_slug: None,
                }],
                ..Default::default()
            },
        )
        .await;

    // Accompanied credential was included automatically!
    assert!(
        dist.results
            .iter()
            .any(|r| r.asset_kind == FederationAssetKind::Credential
                && r.source_asset_id == cred.credential_id)
    );
    let res_result = dist
        .results
        .iter()
        .find(|r| r.asset_kind == FederationAssetKind::SharedResource)
        .unwrap();
    assert_eq!(res_result.action_taken, "REMAPPED");
    let mem_res_id = res_result.target_asset_id.as_deref().unwrap();
    assert_ne!(mem_res_id, mem_existing.resource_id);
    let mem_res = member.repo.get_shared_resource(mem_res_id).await.unwrap();
    assert_eq!(mem_res.default_alias, "prod_srv_hub");
    // Built-in governance profiles are aligned and NEVER overwritten
    for pid in ["gov-core-engineering", "gov-rust-workspace"] {
        let g = dist
            .results
            .iter()
            .find(|r| r.source_asset_id == pid)
            .unwrap();
        assert_eq!(g.action_taken, "BUILTIN_ALIGNED");
    }

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a8_knowledge_pack_cross_cluster_cleans_allowed_workspaces_and_origin_metadata_no_false_drift()
 {
    let (hub, member, m, _) = setup_pair("fed-a8").await;
    let pack = hub
        .repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "origin-pack".into(),
            name: "Origin Pack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::ExplicitWorkspaces,
            allowed_workspace_ids: vec!["WS-HUB-ONLY".into()],
            entries: vec![SharedKnowledgeEntryInput {
                path: "arch.md".into(),
                title: "Arch".into(),
                content_markdown: "# Architecture".into(),
            }],
            origin_metadata: Some(SharedPackOriginMetadata {
                origin_workspace_id: "WS-HUB-ORIGIN".into(),
                origin_rel_paths: vec!["README.md".into()],
                origin_content_digest: "deadbeefdeadbeef".into(),
                synced_at: "2026-12-28T00:00:00Z".into(),
                sync_mode: Default::default(),
                last_auto_sync_error: None,
                auto_sync_paused: false,
            }),
            auto_attach_rules: None,
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;
    let dist = hub
        .distribute(
            &m.member_id,
            FederationDistributeExecuteRequest {
                selections: vec![FederationAssetSelection {
                    asset_kind: FederationAssetKind::SharedKnowledgePack,
                    asset_id: pack.pack_id.clone(),
                }],
                ownership_mode: FederationOwnershipMode::HubManaged,
                ..Default::default()
            },
        )
        .await;
    let target_pid = dist.results[0].target_asset_id.clone().unwrap();
    let mem_pack: SharedKnowledgePack = member
        .repo
        .get_shared_knowledge_pack(&target_pid)
        .await
        .unwrap()
        .unwrap();
    assert!(
        mem_pack.allowed_workspace_ids.is_empty(),
        "allowed_workspace_ids must be stripped across clusters"
    );
    assert!(
        mem_pack.origin_metadata.is_none(),
        "origin_metadata must be NULL across clusters"
    );

    // Run Member self-inspection and assert ZERO SHARED_PACK_ORIGIN_DRIFT findings
    let trig = member
        .client
        .post(format!("{}/api/v1/self-inspection/runs", member.base_url))
        .header("Authorization", member.auth())
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(trig.status(), StatusCode::ACCEPTED);
    let trig_body: Value = trig.json().await.unwrap();
    let run_id = trig_body["run_id"].as_str().unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let detail: Value = member
        .client
        .get(format!(
            "{}/api/v1/self-inspection/runs/{run_id}",
            member.base_url
        ))
        .header("Authorization", member.auth())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let dump = detail.to_string();
    assert!(
        !dump.contains("SHARED_PACK_ORIGIN_DRIFT"),
        "unexpected false SHARED_PACK_ORIGIN_DRIFT: {dump}"
    );

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a9_member_full_local_autonomy_when_hub_offline_or_channel_closed() {
    let (hub, member, m, _) = setup_pair("fed-a9").await;
    let cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "auto-cred".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-autonomous-888".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let pack = hub
        .repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "auto-pack".into(),
            name: "Auto Pack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "notes.md".into(),
                title: "Notes".into(),
                content_markdown: "Always autonomous".into(),
            }],
            origin_metadata: None,
            auto_attach_rules: None,
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;
    hub.distribute(
        &m.member_id,
        FederationDistributeExecuteRequest {
            selections: vec![
                FederationAssetSelection {
                    asset_kind: FederationAssetKind::Credential,
                    asset_id: cred.credential_id.clone(),
                },
                FederationAssetSelection {
                    asset_kind: FederationAssetKind::SharedKnowledgePack,
                    asset_id: pack.pack_id.clone(),
                },
            ],
            ownership_mode: FederationOwnershipMode::HubManaged,
            ..Default::default()
        },
    )
    .await;

    // Completely shut down Hub!
    hub.shutdown().await;

    // Member operates 100% autonomously using HUB_MANAGED assets
    let mut ws_req = base_create_ws_req("WS-AUTO-A9", "Autonomous WS");
    ws_req.resource_bindings = vec![WorkspaceResourceBindingInput {
        binding_id: None,
        target: ResourceBindingTarget::DirectCredential {
            credential_id: cred.credential_id.clone(),
            alias: "AUTO_TOK".into(),
            env_aliases: Default::default(),
        },
        read_only_notice: None,
    }];
    let (ws, _) = member.repo.create_workspace(ws_req, None).await.unwrap();
    member
        .repo
        .replace_workspace_shared_context_bindings(
            &ws.workspace_id,
            &[WorkspaceSharedContextBindingInput {
                alias: "auto_pack".into(),
                source: SharedContextBindingSource::KnowledgePack {
                    pack_id: pack.pack_id.clone(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_revision: None,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();
    let payload = member
        .repo
        .build_workspace_resources_payload(&ws.workspace_id)
        .await
        .unwrap();
    assert!(!payload.env_vars.is_empty());
    assert!(
        member
            .repo
            .resolve_credential_ref_for_git(Some(&format!("cred:{}", cred.credential_id)))
            .await
            .unwrap()
            .is_some()
    );

    member.shutdown().await;
}

#[tokio::test]
async fn a10_f03_patch_evicts_channel_and_duplicate_remote_cluster_id_returns_409() {
    let (hub, member, m, _) = setup_pair("fed-a10").await;
    let tok2 = member
        .issue_token(CreateFederationMemberTokenRequest {
            label: "hub-tok2".into(),
            scope: FederationTokenScope::AssetsSync,
            allowed_cidrs: vec!["127.0.0.0/8".into()],
            window_expires_at: None,
            window_ttl_secs: Some(3600),
        })
        .await;
    let _ = hub.open_channel(&m.member_id, None).await;

    // Duplicate member pointing at the SAME remote member must return 409 on channel/open
    // without leaving a live in-memory session or overwriting the existing member.
    let m2_resp = hub
        .client
        .post(format!("{}/api/v1/federation/hub/members", hub.base_url))
        .header("Authorization", hub.auth())
        .json(&CreateFederationMemberRequest {
            name: "dup-member".into(),
            endpoint_url: member.base_url.clone(),
            peer_token: tok2.plaintext_token.clone(),
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(m2_resp.status(), StatusCode::CREATED);
    let m2: FederationMemberSummary = m2_resp.json().await.unwrap();

    let open_dup = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/channel/open",
            hub.base_url, m2.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        open_dup.status(),
        StatusCode::CONFLICT,
        "duplicate remote_cluster_id must return 409 Conflict"
    );

    let m2_after: FederationMemberSummary = hub
        .client
        .get(format!("{}/api/v1/federation/hub/members", hub.base_url))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap()
        .json::<Vec<FederationMemberSummary>>()
        .await
        .unwrap()
        .into_iter()
        .find(|x| x.member_id == m2.member_id)
        .unwrap();
    assert!(
        !m2_after.channel_open,
        "failed channel/open must NOT leave residual in-memory channel"
    );
    assert!(m2_after.active_channel_session_id.is_none());

    // Patching peer_token on primary member MUST immediately evict and close its active channel.
    let patch_resp = hub
        .client
        .patch(format!(
            "{}/api/v1/federation/hub/members/{}",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&PatchFederationMemberRequest {
            peer_token: Some(tok2.plaintext_token),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(patch_resp.status(), StatusCode::OK);
    let m_after: FederationMemberSummary = patch_resp.json().await.unwrap();
    assert!(
        !m_after.channel_open,
        "patching peer_token must evict active channel"
    );
    assert!(m_after.active_channel_session_id.is_none());

    // Calling catalog refresh with evicted channel must fail with 409
    let cat_after = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/catalog/refresh",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(cat_after.status(), StatusCode::CONFLICT);

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a11_f04_detached_asset_not_overwritten_or_relocked_on_repush() {
    let (hub, member, m, _) = setup_pair("fed-a11").await;
    let cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "detach-cred".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: "v1".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-v1".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;
    hub.distribute(
        &m.member_id,
        FederationDistributeExecuteRequest {
            selections: vec![FederationAssetSelection {
                asset_kind: FederationAssetKind::Credential,
                asset_id: cred.credential_id.clone(),
            }],
            ownership_mode: FederationOwnershipMode::HubManaged,
            ..Default::default()
        },
    )
    .await;

    // Member emergency-detaches and edits locally
    let mem_links = member
        .repo
        .list_federation_asset_links("MEMBER", &Default::default())
        .await
        .unwrap();
    let link_id = mem_links[0].link_id.clone();
    let detach_resp = member
        .client
        .post(format!(
            "{}/api/v1/federation/member/assets/{link_id}/detach",
            member.base_url
        ))
        .header("Authorization", member.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(detach_resp.status(), StatusCode::OK);
    member
        .repo
        .patch_credential(
            &cred.credential_id,
            PatchCredentialRequest {
                description: Some("member-local-edit".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Hub updates & re-pushes without explicit OVERWRITE resolution
    hub.repo
        .patch_credential(
            &cred.credential_id,
            PatchCredentialRequest {
                description: Some("hub-v2".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let repush = hub
        .distribute(
            &m.member_id,
            FederationDistributeExecuteRequest {
                selections: vec![FederationAssetSelection {
                    asset_kind: FederationAssetKind::Credential,
                    asset_id: cred.credential_id.clone(),
                }],
                ownership_mode: FederationOwnershipMode::HubManaged,
                conflict_resolutions: vec![],
                ..Default::default()
            },
        )
        .await;
    assert_eq!(
        repush.results[0].action_taken, "SKIPPED",
        "detached asset must NOT be silently overwritten"
    );

    let mem_cred = member
        .repo
        .get_credential_summary(&cred.credential_id)
        .await
        .unwrap();
    assert_eq!(mem_cred.description, "member-local-edit");
    let mem_links_after = member
        .repo
        .list_federation_asset_links("MEMBER", &Default::default())
        .await
        .unwrap();
    assert_eq!(
        mem_links_after[0].sync_status,
        FederationAssetSyncStatus::Detached,
        "detached asset must NOT be silently re-locked"
    );

    // Hub preview must also reflect detached status rather than treating it as in-sync managed link
    let prev: FederationAssetPreviewResponse = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/assets/distribute/preview",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationDistributePreviewRequest {
            selections: vec![FederationAssetSelection {
                asset_kind: FederationAssetKind::Credential,
                asset_id: cred.credential_id.clone(),
            }],
            include_referenced_credentials: true,
            pending_push_only: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        prev.items[0].recommended_action,
        FederationConflictAction::Skip
    );

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a12_f05_delete_hub_asset_clears_pending_push_links_no_404() {
    let (hub, member, m, _) = setup_pair("fed-a12").await;
    let c_del = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "del-cred".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-del".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let c_keep = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "keep-cred".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-keep-v1".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;
    hub.distribute(
        &m.member_id,
        FederationDistributeExecuteRequest {
            selections: vec![
                FederationAssetSelection {
                    asset_kind: FederationAssetKind::Credential,
                    asset_id: c_del.credential_id.clone(),
                },
                FederationAssetSelection {
                    asset_kind: FederationAssetKind::Credential,
                    asset_id: c_keep.credential_id.clone(),
                },
            ],
            ownership_mode: FederationOwnershipMode::HubManaged,
            ..Default::default()
        },
    )
    .await;

    // Modify both to mark PENDING_PUSH, then delete c_del on Hub
    hub.repo
        .patch_credential(
            &c_del.credential_id,
            PatchCredentialRequest {
                description: Some("upd".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    hub.repo
        .patch_credential(
            &c_keep.credential_id,
            PatchCredentialRequest {
                description: Some("keep-upd".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    hub.repo
        .delete_credential(&c_del.credential_id)
        .await
        .unwrap();

    // Only 1 PENDING_PUSH link should remain, and pending_push_only must succeed without 404!
    let pending_links = hub
        .repo
        .list_federation_asset_links(
            "HUB",
            &FederationAssetLinksQuery {
                peer_member_id: Some(m.member_id.clone()),
                sync_status: Some(FederationAssetSyncStatus::PendingPush),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(pending_links.len(), 1);
    assert_eq!(pending_links[0].hub_asset_id, c_keep.credential_id);

    let push_resp = hub
        .distribute(
            &m.member_id,
            FederationDistributeExecuteRequest {
                pending_push_only: true,
                ownership_mode: FederationOwnershipMode::HubManaged,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(push_resp.results.len(), 1);
    assert_eq!(push_resp.results[0].source_asset_id, c_keep.credential_id);

    // Deleting the member also clears HUB asset links for that member
    let del_m = hub
        .client
        .delete(format!(
            "{}/api/v1/federation/hub/members/{}",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(del_m.status(), StatusCode::NO_CONTENT);
    let hub_links = hub
        .repo
        .list_federation_asset_links(
            "HUB",
            &FederationAssetLinksQuery {
                peer_member_id: Some(m.member_id.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(hub_links.is_empty());

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn a13_f06_server_and_bastion_roundtrip_preserves_bastion_resource_id() {
    let (hub, member, m, _) = setup_pair("fed-a13").await;
    // Create Bastion FIRST so its created_at < Server's created_at (reproduces DESC bug!)
    let (bastion, _) = hub
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: None,
            name: "bastion-jump".into(),
            default_alias: "bastion_jump".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Server {
                host: "10.0.0.1".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: Some("amd64".into()),
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![],
                extra_meta: Default::default(),
            },
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    let (app_srv, _) = hub
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: None,
            name: "app-backend".into(),
            default_alias: "app_backend".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Server {
                host: "10.0.1.50".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: Some("amd64".into()),
                environment: Some("prod".into()),
                bastion_resource_id: Some(bastion.resource_id.clone()),
                credential_slots: vec![],
                extra_meta: Default::default(),
            },
        })
        .await
        .unwrap();

    let _ = hub.open_channel(&m.member_id, None).await;
    // Select ONLY app_srv with include_referenced_credentials=true:
    // Bastion must be transitively accompanied AND bastion_resource_id preserved!
    let dist = hub
        .distribute(
            &m.member_id,
            FederationDistributeExecuteRequest {
                selections: vec![FederationAssetSelection {
                    asset_kind: FederationAssetKind::SharedResource,
                    asset_id: app_srv.resource_id.clone(),
                }],
                include_referenced_credentials: true,
                ownership_mode: FederationOwnershipMode::HubManaged,
                ..Default::default()
            },
        )
        .await;
    let bastion_res = dist
        .results
        .iter()
        .find(|r| r.source_asset_id == bastion.resource_id)
        .expect("bastion must be transitively included");
    let srv_res = dist
        .results
        .iter()
        .find(|r| r.source_asset_id == app_srv.resource_id)
        .expect("app server must be included");
    let mem_bastion_id = bastion_res.target_asset_id.as_deref().unwrap();
    let mem_srv_id = srv_res.target_asset_id.as_deref().unwrap();
    let mem_srv = member.repo.get_shared_resource(mem_srv_id).await.unwrap();
    assert_eq!(
        mem_srv.spec.bastion_resource_id(),
        Some(mem_bastion_id),
        "bastion_resource_id must be preserved on Server+Bastion sync"
    );

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn e2e_v214_http_member_opt_in_policy_and_live_flow() {
    let hub = FedTestCluster::start("hub-http").await;
    let member = FedTestCluster::start("member-http").await;
    hub.put_config(UpdateFederationConfigRequest {
        cluster_name: Some("HubHTTP".into()),
        role: Some(FederationRole::Hub),
        ..Default::default()
    })
    .await;
    member
        .put_config(UpdateFederationConfigRequest {
            cluster_name: Some("MemberHTTP".into()),
            role: Some(FederationRole::Member),
            member_enabled: Some(true),
            ..Default::default()
        })
        .await;

    // 1. Non-loopback http:// rejected without allow_insecure_http (even if loopback=true)
    for loopback in [false, true] {
        let r = hub
            .client
            .post(format!("{}/api/v1/federation/hub/members", hub.base_url))
            .header("Authorization", hub.auth())
            .json(&CreateFederationMemberRequest {
                name: "lan-denied".into(),
                endpoint_url: "http://192.168.11.186:8080".into(),
                peer_token: "tfed_dummy".into(),
                allow_insecure_http: false,
                allow_insecure_loopback: loopback,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    }

    // 2. Non-loopback http:// succeeds with allow_insecure_http=true, loopback=false
    let lan_resp = hub
        .client
        .post(format!("{}/api/v1/federation/hub/members", hub.base_url))
        .header("Authorization", hub.auth())
        .json(&CreateFederationMemberRequest {
            name: "lan-http".into(),
            endpoint_url: "http://192.168.11.186:8080".into(),
            peer_token: "tfed_lan_dummy".into(),
            allow_insecure_http: true,
            allow_insecure_loopback: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(lan_resp.status(), StatusCode::CREATED);
    let lan_member: FederationMemberSummary = lan_resp.json().await.unwrap();
    assert!(lan_member.allow_insecure_http);
    assert!(!lan_member.allow_insecure_loopback);

    // 3. Disabling allow_insecure_http while endpoint stays http:// returns 400
    let bad_patch = hub
        .client
        .patch(format!(
            "{}/api/v1/federation/hub/members/{}",
            hub.base_url, lan_member.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&PatchFederationMemberRequest {
            allow_insecure_http: Some(false),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_patch.status(), StatusCode::BAD_REQUEST);

    // 4. Upgrading endpoint to https:// and disabling allow_insecure_http succeeds
    let upgrade_patch = hub
        .client
        .patch(format!(
            "{}/api/v1/federation/hub/members/{}",
            hub.base_url, lan_member.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&PatchFederationMemberRequest {
            endpoint_url: Some("https://192.168.11.186:8443".into()),
            allow_insecure_http: Some(false),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(upgrade_patch.status(), StatusCode::OK);
    let upgraded: FederationMemberSummary = upgrade_patch.json().await.unwrap();
    assert!(!upgraded.allow_insecure_http);
    assert_eq!(upgraded.endpoint_url, "https://192.168.11.186:8443");

    // 5. Loopback http:// still rejected when only allow_insecure_http=true
    let lb_denied = hub
        .client
        .post(format!("{}/api/v1/federation/hub/members", hub.base_url))
        .header("Authorization", hub.auth())
        .json(&CreateFederationMemberRequest {
            name: "lb-denied".into(),
            endpoint_url: "http://127.0.0.1:19080".into(),
            peer_token: "tfed_dummy".into(),
            allow_insecure_http: true,
            allow_insecure_loopback: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(lb_denied.status(), StatusCode::BAD_REQUEST);

    // 6. Illegal schemes rejected even with both flags enabled
    for bad_scheme in [
        "ftp://192.168.11.186:21",
        "file:///etc/passwd",
        "ws://192.168.11.186:8080",
    ] {
        let r = hub
            .client
            .post(format!("{}/api/v1/federation/hub/members", hub.base_url))
            .header("Authorization", hub.auth())
            .json(&CreateFederationMemberRequest {
                name: "bad-scheme".into(),
                endpoint_url: bad_scheme.into(),
                peer_token: "tfed_dummy".into(),
                allow_insecure_http: true,
                allow_insecure_loopback: true,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(
            r.status(),
            StatusCode::BAD_REQUEST,
            "must reject {bad_scheme}"
        );
    }

    // 7. HTTPS default registration regression
    let https_resp = hub
        .client
        .post(format!("{}/api/v1/federation/hub/members", hub.base_url))
        .header("Authorization", hub.auth())
        .json(&CreateFederationMemberRequest {
            name: "prod-https".into(),
            endpoint_url: "https://member.example.com:19080".into(),
            peer_token: "tfed_https_dummy".into(),
            allow_insecure_http: false,
            allow_insecure_loopback: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(https_resp.status(), StatusCode::CREATED);

    // 8. Live HTTP member channel open + catalog refresh + PATCH allow_insecure_http evicts session
    let tok = member
        .issue_token(CreateFederationMemberTokenRequest {
            label: "http-live".into(),
            scope: FederationTokenScope::AssetsSync,
            allowed_cidrs: vec!["127.0.0.0/8".into()],
            window_expires_at: None,
            window_ttl_secs: Some(3600),
        })
        .await;
    let live_member = hub
        .register_member(CreateFederationMemberRequest {
            name: "live-http-member".into(),
            endpoint_url: member.base_url.clone(),
            peer_token: tok.plaintext_token,
            allow_insecure_http: true,
            allow_insecure_loopback: true,
        })
        .await;
    let opened = hub.open_channel(&live_member.member_id, None).await;
    assert!(opened.channel_open);
    let refreshed = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/catalog/refresh",
            hub.base_url, live_member.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(refreshed.status(), StatusCode::OK);

    let toggle_off = hub
        .client
        .patch(format!(
            "{}/api/v1/federation/hub/members/{}",
            hub.base_url, live_member.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&PatchFederationMemberRequest {
            allow_insecure_http: Some(false),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(toggle_off.status(), StatusCode::OK);
    let after_toggle: FederationMemberSummary = toggle_off.json().await.unwrap();
    assert!(!after_toggle.allow_insecure_http);
    assert!(
        !after_toggle.channel_open,
        "toggling allow_insecure_http must evict active channel"
    );
    assert!(after_toggle.active_channel_session_id.is_none());

    let cat_after = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/catalog/refresh",
            hub.base_url, live_member.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(cat_after.status(), StatusCode::CONFLICT);

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn v214_drf_9d2590_member_receiver_enablement_and_distinct_forbidden_diagnostics() {
    let hub = FedTestCluster::start("fed-9d2590-hub").await;
    let member = FedTestCluster::start("fed-9d2590-mem").await;
    hub.put_config(UpdateFederationConfigRequest {
        cluster_name: Some("Hub Cluster".into()),
        role: Some(FederationRole::Hub),
        ..Default::default()
    })
    .await;

    // 1. Default STANDALONE member rejects token issuance (409) and channel/open (403 with role diagnostic).
    let standalone_tok = member
        .client
        .post(format!(
            "{}/api/v1/federation/member/tokens",
            member.base_url
        ))
        .header("Authorization", member.auth())
        .json(&CreateFederationMemberTokenRequest {
            label: "should-fail".into(),
            scope: FederationTokenScope::AssetsSync,
            allowed_cidrs: vec![],
            window_expires_at: None,
            window_ttl_secs: Some(3600),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(standalone_tok.status(), StatusCode::CONFLICT);

    let standalone_open = member
        .client
        .post(format!(
            "{}/api/v1/federation/member/channel/open",
            member.base_url
        ))
        .bearer_auth("tfed_dummy")
        .json(&json!({
            "hub_cluster_id": "CLS-HUB",
            "hub_cluster_name": "Hub",
            "hub_ephemeral_pubkey_b64": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(standalone_open.status(), StatusCode::FORBIDDEN);
    let standalone_err_body = standalone_open.text().await.unwrap();
    assert!(
        standalone_err_body.contains("STANDALONE")
            && standalone_err_body.contains("must be MEMBER"),
        "expected role diagnostic for STANDALONE, got: {standalone_err_body}"
    );

    // 2. Switching STANDALONE -> MEMBER with member_enabled=None auto-enables receiver (Web role-save payload).
    let mem_cfg = member
        .put_config(UpdateFederationConfigRequest {
            cluster_name: Some("Member Auto".into()),
            role: Some(FederationRole::Member),
            member_enabled: None,
            default_channel_idle_secs: Some(900),
        })
        .await;
    assert_eq!(mem_cfg.role, FederationRole::Member);
    assert!(
        mem_cfg.member_enabled,
        "transition to MEMBER with member_enabled=None must auto-enable passive receiver"
    );

    let tok = member
        .issue_token(CreateFederationMemberTokenRequest {
            label: "hub-auto".into(),
            scope: FederationTokenScope::AssetsSync,
            allowed_cidrs: vec!["127.0.0.0/8".into()],
            window_expires_at: None,
            window_ttl_secs: Some(3600),
        })
        .await;
    let reg = hub
        .register_member(CreateFederationMemberRequest {
            name: "member-auto".into(),
            endpoint_url: member.base_url.clone(),
            peer_token: tok.plaintext_token,
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    let opened = hub.open_channel(&reg.member_id, None).await;
    assert!(opened.channel_open);

    // 3. Pausing member_enabled=false evicts channel and Hub channel/open returns distinct member_enabled=false 403.
    let paused = member
        .put_config(UpdateFederationConfigRequest {
            member_enabled: Some(false),
            ..Default::default()
        })
        .await;
    assert_eq!(paused.role, FederationRole::Member);
    assert!(!paused.member_enabled);

    // Updating cluster_name while paused keeps member_enabled=false.
    let renamed = member
        .put_config(UpdateFederationConfigRequest {
            cluster_name: Some("Member Auto Renamed".into()),
            ..Default::default()
        })
        .await;
    assert!(!renamed.member_enabled);

    let disabled_open = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/channel/open",
            hub.base_url, reg.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(disabled_open.status(), StatusCode::FORBIDDEN);
    let disabled_err_body = disabled_open.text().await.unwrap();
    assert!(
        disabled_err_body.contains("member federation receiver is not enabled on this cluster")
            && disabled_err_body.contains("member_enabled=false"),
        "expected distinct member_enabled=false diagnostic, got: {disabled_err_body}"
    );

    // 4. Re-enabling member_enabled=true restores channel/open.
    let reenabled = member
        .put_config(UpdateFederationConfigRequest {
            member_enabled: Some(true),
            ..Default::default()
        })
        .await;
    assert!(reenabled.member_enabled);
    let reopened = hub.open_channel(&reg.member_id, None).await;
    assert!(reopened.channel_open);

    // 5. Switching member to HUB forces member_enabled=false and Hub channel/open reports target role HUB.
    let switched_hub = member
        .put_config(UpdateFederationConfigRequest {
            role: Some(FederationRole::Hub),
            member_enabled: None,
            ..Default::default()
        })
        .await;
    assert_eq!(switched_hub.role, FederationRole::Hub);
    assert!(!switched_hub.member_enabled);

    let role_hub_open = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/channel/open",
            hub.base_url, reg.member_id
        ))
        .header("Authorization", hub.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(role_hub_open.status(), StatusCode::FORBIDDEN);
    let role_hub_err_body = role_hub_open.text().await.unwrap();
    assert!(
        role_hub_err_body.contains("target cluster role is HUB"),
        "expected HUB role diagnostic, got: {role_hub_err_body}"
    );

    hub.shutdown().await;
    member.shutdown().await;
}
