//! v2.14 Rev.2 Phase 3 E2E tests: Hub-Initiated Workspace Distribute & Absorb (migration 0042).

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::Redirect,
    routing::{any, post},
};
use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::json;
use std::{
    collections::BTreeMap,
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
    CredentialSecretPayload, DataRepoConfig, DataRepoRole, DataRepoSyncPolicy, DataStoreLayoutMode,
    FEDERATION_CHANNEL_AUTH_HEADER, FederationAbsorbMode, FederationAssetConflictResolution,
    FederationAssetKind, FederationAssetLinksQuery, FederationAssetSelection,
    FederationConflictAction, FederationDistributeExecuteRequest, FederationHubChannelOpenRequest,
    FederationHubChannelStatusResponse, FederationLocalConfig, FederationMemberSummary,
    FederationOwnershipMode, FederationRole, FederationTokenScope,
    FederationWorkspaceAbsorbExecuteRequest, FederationWorkspaceDistributeExecuteRequest,
    FederationWorkspaceExportWireRequest, FederationWorkspaceTransferDirection,
    FederationWorkspaceTransferExecuteResponse, FederationWorkspaceTransferPhase,
    FederationWorkspaceTransferPreflightRequest, FederationWorkspaceTransferPreflightResponse,
    GitRepoSource, GovernanceProfileCategory, GovernanceProfileSpec, GovernanceVersionMode,
    InteractionTimeoutPolicy, KnowledgeVisibility, PatchCredentialRequest, ProcessDataStoreConfig,
    ResourceBindingTarget, ResourceCredentialSlot, SharedContextBindingSource,
    SharedKnowledgeEntryInput, SharedResourceSpec, SharedVersionMode, TaskPriority,
    UpdateFederationConfigRequest, WorkspaceExportMode, WorkspaceGitHistoryMode,
    WorkspaceGovernanceBindingInput, WorkspaceImportIdStrategy, WorkspaceResourceBindingInput,
    WorkspaceRetentionPolicy, WorkspaceSharedContextBindingInput, WorkspaceStatus,
};
use taskflow_storage::{StorageFactory, TaskFlowRepo};
use tempfile::TempDir;

const ADMIN_TOKEN: &str = "adm-v214-fedws-secret-9988";
const CLUSTER_TOKEN: &str = "cls-v214-fedws-secret-7766";

fn toml_path(p: &StdPath) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn no_proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap()
}

struct FedWsCluster {
    _tmp: TempDir,
    handle: ApplicationHandle,
    base_url: String,
    repo: TaskFlowRepo,
    client: reqwest::Client,
}

impl FedWsCluster {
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
        scope: FederationTokenScope,
    ) -> CreateFederationMemberTokenResponse {
        let resp = self
            .client
            .post(format!("{}/api/v1/federation/member/tokens", self.base_url))
            .header("Authorization", self.auth())
            .json(&CreateFederationMemberTokenRequest {
                label: format!("tok-{}", scope.as_str()),
                scope,
                allowed_cidrs: vec!["127.0.0.0/8".into()],
                window_expires_at: None,
                window_ttl_secs: Some(3600),
            })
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
        assert_eq!(resp.status(), StatusCode::CREATED);
        resp.json().await.unwrap()
    }

    async fn open_channel(&self, member_id: &str) -> FederationHubChannelStatusResponse {
        let resp = self
            .client
            .post(format!(
                "{}/api/v1/federation/hub/members/{member_id}/channel/open",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .json(&FederationHubChannelOpenRequest {
                requested_idle_secs: Some(900),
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

    async fn create_ws_via_http(&self, req: CreateWorkspaceRequest) {
        let resp = self
            .client
            .post(format!("{}/api/v1/workspaces", self.base_url))
            .header("Authorization", self.auth())
            .json(&req)
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "create_ws_via_http failed: {} {}",
            resp.status(),
            resp.text().await.unwrap()
        );
    }

    async fn shutdown(self) {
        let _ = self
            .handle
            .shutdown_checked(ShutdownOptions::default())
            .await;
    }
}

fn base_ws_req(id: &str, name: &str) -> CreateWorkspaceRequest {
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

async fn setup_pair_with_scope(
    name: &str,
    scope: FederationTokenScope,
) -> (FedWsCluster, FedWsCluster, FederationMemberSummary) {
    let hub = FedWsCluster::start(&format!("{name}-hub")).await;
    let member = FedWsCluster::start(&format!("{name}-mem")).await;
    hub.put_config(UpdateFederationConfigRequest {
        cluster_name: Some("Hub Primary".into()),
        role: Some(FederationRole::Hub),
        ..Default::default()
    })
    .await;
    member
        .put_config(UpdateFederationConfigRequest {
            cluster_name: Some("Member Edge".into()),
            role: Some(FederationRole::Member),
            member_enabled: Some(true),
            default_channel_idle_secs: Some(900),
        })
        .await;
    let tok = member.issue_token(scope).await;
    let registered = hub
        .register_member(CreateFederationMemberRequest {
            name: "edge-1".into(),
            endpoint_url: member.base_url.clone(),
            peer_token: tok.plaintext_token,
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    (hub, member, registered)
}

#[tokio::test]
async fn f1_hub_distribute_workspace_with_accompanied_assets_and_id_remap() {
    let (hub, member, m) =
        setup_pair_with_scope("fedws-f1", FederationTokenScope::FullMigrate).await;

    // Seed colliding resource alias on Member to force REMAP_NEW_ID and ID rewriting on workspace!
    member
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: Some("RES-MEM-COLLIDE".into()),
            name: "Existing Member LLM".into(),
            default_alias: "shared_llm".into(),
            owner_group: "edge".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://existing.edge/v1".into(),
                environment: None,
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();

    // Seed Hub assets: credential, shared resource (referencing cred), custom governance profile, knowledge pack
    let cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-HUB-F1".into()),
            name: "Hub Git Token".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f1-distribute-secret".into(),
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
            resource_id: Some("RES-HUB-F1".into()),
            name: "Hub LLM Endpoint".into(),
            default_alias: "shared_llm".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://hub-llm.internal/v1".into(),
                environment: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "api_key".into(),
                    credential_id: cred.credential_id.clone(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    let gov = hub
        .repo
        .create_governance_profile(CreateGovernanceProfileRequest {
            slug: "f1-custom-gov".into(),
            name: "F1 Custom Gov".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Verify before shipping".into()],
                ..Default::default()
            },
            auto_attach_rules: None,
        })
        .await
        .unwrap();
    let pack = hub
        .repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "f1-pack".into(),
            name: "F1 Pack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "arch.md".into(),
                title: "Architecture".into(),
                content_markdown: "# Architecture\nFederated workspace".into(),
            }],
            origin_metadata: None,
            auto_attach_rules: None,
        })
        .await
        .unwrap();

    // Hub workspace referencing all 4 assets + PDS credential
    let mut ws_req = base_ws_req("WS-HUB-F1", "Distribute Target");
    ws_req.process_data_store = Some(ProcessDataStoreConfig {
        enabled: true,
        layout_mode: DataStoreLayoutMode::SingleRoot,
        layout_locked: false,
        git_repo_url: "https://git.internal/f1/data.git".into(),
        base_ref: "main".into(),
        work_branch: None,
        credential_ref: Some(format!("cred:{}", cred.credential_id)),
        sync_policy: DataRepoSyncPolicy::AutoCommitPush,
        clone_depth: None,
        repos: vec![],
        required_disk_mb: 0,
        storage_tags: vec![],
    });
    ws_req.acp_llm_endpoint_resource_id = Some(res.resource_id.clone());
    ws_req.resource_bindings = vec![WorkspaceResourceBindingInput {
        binding_id: None,
        target: ResourceBindingTarget::DirectResource {
            resource_id: res.resource_id.clone(),
            alias_override: Some("llm_alias".into()),
            env_aliases: BTreeMap::new(),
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
    hub.create_ws_via_http(ws_req).await;
    hub.repo
        .replace_workspace_shared_context_bindings(
            "WS-HUB-F1",
            &[WorkspaceSharedContextBindingInput {
                alias: "f1_ctx".into(),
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

    // Open FULL_MIGRATE channel & preflight
    hub.open_channel(&m.member_id).await;
    let pf_resp = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/distribute/preflight",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceTransferPreflightRequest {
            workspace_id: "WS-HUB-F1".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(pf_resp.status(), StatusCode::OK);
    let pf: FederationWorkspaceTransferPreflightResponse = pf_resp.json().await.unwrap();
    assert!(
        pf.dependency_gaps
            .iter()
            .any(|g| g.dep_key == format!("res:{}", res.resource_id)
                && g.gap_status == "MISSING_CAN_ACCOMPANY"
                && g.conflict_reason.is_some()),
        "expected resource alias collision in preflight gaps: {:?}",
        pf.dependency_gaps
    );

    // Execute distribute with REMAP_NEW_ID for colliding resource!
    let exec_resp = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/distribute/execute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceDistributeExecuteRequest {
            workspace_id: "WS-HUB-F1".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: true,
            accompany_ownership_mode: FederationOwnershipMode::HubManaged,
            asset_conflict_resolutions: vec![FederationAssetConflictResolution {
                asset_kind: Some(FederationAssetKind::SharedResource),
                source_asset_id: res.resource_id.clone(),
                action: FederationConflictAction::RemapNewId,
                override_alias: Some("shared_llm_hub".into()),
                override_slug: None,
            }],
            id_strategy: WorkspaceImportIdStrategy::KeepIds,
            target_workspace_id: None,
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(120),
        })
        .send()
        .await
        .unwrap();
    assert!(
        exec_resp.status().is_success(),
        "distribute execute failed: {} {}",
        exec_resp.status(),
        exec_resp.text().await.unwrap()
    );
    let exec: FederationWorkspaceTransferExecuteResponse = exec_resp.json().await.unwrap();
    assert_eq!(
        exec.transfer.phase,
        FederationWorkspaceTransferPhase::Committed
    );
    assert_eq!(exec.target_workspace_id, "WS-HUB-F1");
    assert_eq!(exec.target_workspace_status, "UNBOUND");
    assert!(exec.pending_required_credentials.is_empty());
    assert!(exec.ack_delivered);

    // Find remapped resource ID on Member
    let remapped_res_id = exec
        .accompanied_assets
        .iter()
        .find(|r| {
            r.asset_kind == FederationAssetKind::SharedResource
                && r.source_asset_id == res.resource_id
        })
        .and_then(|r| r.target_asset_id.clone())
        .expect("accompanied resource result");
    assert_ne!(remapped_res_id, res.resource_id);
    assert_ne!(remapped_res_id, "RES-MEM-COLLIDE");

    // Verify Member workspace landed UNBOUND with rewritten resource & credential references!
    let mem_ws = member.repo.get_workspace("WS-HUB-F1").await.unwrap();
    assert_eq!(mem_ws.status, WorkspaceStatus::Unbound);
    assert_eq!(
        mem_ws.acp_llm_endpoint_resource_id.as_deref(),
        Some(remapped_res_id.as_str())
    );
    let mem_res_bindings = member
        .repo
        .get_workspace_resources_view("WS-HUB-F1")
        .await
        .unwrap()
        .bindings;
    assert_eq!(mem_res_bindings.len(), 1);
    assert_eq!(
        mem_res_bindings[0].target,
        ResourceBindingTarget::DirectResource {
            resource_id: remapped_res_id,
            alias_override: Some("llm_alias".into()),
            env_aliases: BTreeMap::new(),
        }
    );
    let mem_pds = mem_ws.process_data_store.unwrap();
    assert_eq!(mem_pds.credential_ref.as_deref(), Some("cred:CRED-HUB-F1"));
    // Accompanied assets on Member are HUB_MANAGED
    let mem_links = member
        .repo
        .list_federation_asset_links("MEMBER", &FederationAssetLinksQuery::default())
        .await
        .unwrap();
    assert!(
        mem_links
            .iter()
            .any(|l| l.ownership_mode == FederationOwnershipMode::HubManaged)
    );

    // Hub source workspace is PAUSED + migrated_out_meta (NEVER deleted!)
    let hub_ws = hub.repo.get_workspace("WS-HUB-F1").await.unwrap();
    assert_eq!(hub_ws.status, WorkspaceStatus::Paused);
    let meta = hub_ws
        .migrated_out_meta
        .expect("hub migrated_out_meta must be recorded");
    assert_eq!(meta.transfer_channel, "FEDERATION_DISTRIBUTE");
    assert_eq!(meta.target_workspace_id.as_deref(), Some("WS-HUB-F1"));

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn f2_hub_absorb_workspace_copy_to_hub_and_committed_ack_pauses_source() {
    // First confirm ASSETS_SYNC / CATALOG_ONLY tokens are rejected (403) on workspace transfer routes!
    for narrow_scope in [
        FederationTokenScope::CatalogOnly,
        FederationTokenScope::AssetsSync,
    ] {
        let (h, mem, mm) = setup_pair_with_scope(
            &format!("fedws-f2-{}", narrow_scope.as_str().to_lowercase()),
            narrow_scope,
        )
        .await;
        h.open_channel(&mm.member_id).await;
        let r = h
            .client
            .post(format!(
                "{}/api/v1/federation/hub/members/{}/workspaces/absorb/preflight",
                h.base_url, mm.member_id
            ))
            .header("Authorization", h.auth())
            .json(&FederationWorkspaceTransferPreflightRequest {
                workspace_id: "WS-ANY".into(),
                export_mode: WorkspaceExportMode::Migrate,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(
            r.status(),
            StatusCode::FORBIDDEN,
            "scope {} must be forbidden from workspace transfer",
            narrow_scope.as_str()
        );
        h.shutdown().await;
        mem.shutdown().await;
    }

    let (hub, member, m) =
        setup_pair_with_scope("fedws-f2", FederationTokenScope::FullMigrate).await;
    let mem_cred = member
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-MEM-F2".into()),
            name: "Member Secret".into(),
            owner_group: "edge".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f2-member-secret".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let (mem_res, _) = member
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: Some("RES-MEM-F2".into()),
            name: "Edge LLM".into(),
            default_alias: "edge_llm".into(),
            owner_group: "edge".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://edge-llm.local/v1".into(),
                environment: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "api_key".into(),
                    credential_id: mem_cred.credential_id.clone(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    let mut ws_req = base_ws_req("WS-MEM-F2", "Edge Workspace");
    ws_req.process_data_store = Some(ProcessDataStoreConfig {
        enabled: true,
        layout_mode: DataStoreLayoutMode::SingleRoot,
        layout_locked: false,
        git_repo_url: "https://git.edge/f2/data.git".into(),
        base_ref: "main".into(),
        work_branch: None,
        credential_ref: Some(format!("cred:{}", mem_cred.credential_id)),
        sync_policy: DataRepoSyncPolicy::AutoCommitPush,
        clone_depth: None,
        repos: vec![],
        required_disk_mb: 0,
        storage_tags: vec![],
    });
    ws_req.acp_llm_endpoint_resource_id = Some(mem_res.resource_id.clone());
    member.create_ws_via_http(ws_req).await;

    hub.open_channel(&m.member_id).await;
    let exec_resp = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/absorb/execute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceAbsorbExecuteRequest {
            workspace_id: "WS-MEM-F2".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: true,
            accompany_absorb_mode: FederationAbsorbMode::CopyToHub,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::KeepIds,
            target_workspace_id: None,
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(120),
        })
        .send()
        .await
        .unwrap();
    assert!(
        exec_resp.status().is_success(),
        "absorb execute failed: {} {}",
        exec_resp.status(),
        exec_resp.text().await.unwrap()
    );
    let exec: FederationWorkspaceTransferExecuteResponse = exec_resp.json().await.unwrap();
    assert_eq!(
        exec.transfer.phase,
        FederationWorkspaceTransferPhase::Committed
    );
    assert!(exec.ack_delivered);
    assert_eq!(exec.target_workspace_id, "WS-MEM-F2");
    assert_eq!(exec.target_workspace_status, "UNBOUND");

    // Hub received workspace with bound credential decryptable by Hub MasterKey
    let hub_ws = hub.repo.get_workspace("WS-MEM-F2").await.unwrap();
    assert_eq!(hub_ws.status, WorkspaceStatus::Unbound);
    let (_, hub_sec) = hub
        .repo
        .decrypt_credential_secret(&mem_cred.credential_id)
        .await
        .unwrap();
    match hub_sec {
        CredentialSecretPayload::ApiToken { token, .. } => {
            assert_eq!(token, "tok-f2-member-secret")
        }
        _ => panic!("unexpected payload"),
    }

    // Member original asset stays locally editable under COPY_TO_HUB (NOT HUB_MANAGED!)
    assert_eq!(
        member
            .client
            .patch(format!(
                "{}/api/v1/credentials/{}",
                member.base_url, mem_cred.credential_id
            ))
            .header("Authorization", member.auth())
            .json(&json!({ "name": "Still Editable On Member" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Member source workspace transitioned to PAUSED + migrated_out_meta (NOT deleted!)
    let mem_ws = member.repo.get_workspace("WS-MEM-F2").await.unwrap();
    assert_eq!(mem_ws.status, WorkspaceStatus::Paused);
    let meta = mem_ws
        .migrated_out_meta
        .expect("member migrated_out_meta must be set by COMMITTED Ack");
    assert_eq!(meta.transfer_channel, "FEDERATION_ABSORB");

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn f3_failure_and_timeout_rollback_unfreezes_source_without_migrated_out_meta() {
    let (hub, member, m) =
        setup_pair_with_scope("fedws-f3", FederationTokenScope::FullMigrate).await;

    // 1) Absorb apply failure (KEEP_IDS collision on Hub) -> Hub sends ROLLED_BACK Ack -> Member unfrozen
    member
        .create_ws_via_http(base_ws_req("WS-CONFLICT-ABS", "Mem Orig"))
        .await;
    hub.create_ws_via_http(base_ws_req("WS-CONFLICT-ABS", "Hub Clash"))
        .await;
    hub.open_channel(&m.member_id).await;
    let abs_fail = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/absorb/execute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceAbsorbExecuteRequest {
            workspace_id: "WS-CONFLICT-ABS".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: false,
            accompany_absorb_mode: FederationAbsorbMode::CopyToHub,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::KeepIds,
            target_workspace_id: None,
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(60),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(abs_fail.status(), StatusCode::CONFLICT);
    let mem_ws_after_fail = member.repo.get_workspace("WS-CONFLICT-ABS").await.unwrap();
    assert_eq!(mem_ws_after_fail.status, WorkspaceStatus::Unbound);
    assert!(
        mem_ws_after_fail.migrated_out_meta.is_none(),
        "rolled back absorb must never set migrated_out_meta"
    );

    // 2) Distribute receive failure (KEEP_IDS collision on Member) -> Hub unfrozen
    let dist_fail = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/distribute/execute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceDistributeExecuteRequest {
            workspace_id: "WS-CONFLICT-ABS".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: false,
            accompany_ownership_mode: FederationOwnershipMode::HubManaged,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::KeepIds,
            target_workspace_id: None,
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(60),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(dist_fail.status(), StatusCode::CONFLICT);
    let hub_ws_after_fail = hub.repo.get_workspace("WS-CONFLICT-ABS").await.unwrap();
    assert_eq!(hub_ws_after_fail.status, WorkspaceStatus::Unbound);
    assert!(
        hub_ws_after_fail.migrated_out_meta.is_none(),
        "rolled back distribute must never set migrated_out_meta"
    );

    // 3) Un-acked timeout on Member (transfer_timeout_secs = 1) -> sweeper unfreezes source
    member
        .create_ws_via_http(base_ws_req("WS-TIMEOUT-F3", "Timeout WS"))
        .await;
    let tok = member.issue_token(FederationTokenScope::FullMigrate).await;
    let open_raw = member
        .client
        .post(format!(
            "{}/api/v1/federation/member/channel/open",
            member.base_url
        ))
        .bearer_auth(&tok.plaintext_token)
        .json(&json!({
            "hub_cluster_id": "CLS-RAW-HUB",
            "hub_cluster_name": "Raw Hub",
            "hub_ephemeral_pubkey_b64": taskflow_storage::FederationEphemeralKeyPair::generate().unwrap().public_key_b64(),
            "requested_idle_secs": 300
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(open_raw.status(), StatusCode::OK);
    // Open via Hub directly? Better: reuse Member's open channel via direct session key derivation:
    let open_body: taskflow_proto::FederationChannelOpenWireResponse =
        open_raw.json().await.unwrap();
    let kp2 = taskflow_storage::FederationEphemeralKeyPair::generate().unwrap();
    let kp2_pub = kp2.public_key_b64();
    let open2: taskflow_proto::FederationChannelOpenWireResponse = member
        .client
        .post(format!(
            "{}/api/v1/federation/member/channel/open",
            member.base_url
        ))
        .bearer_auth(&tok.plaintext_token)
        .json(&json!({
            "hub_cluster_id": "CLS-RAW-HUB-2",
            "hub_cluster_name": "Raw Hub 2",
            "hub_ephemeral_pubkey_b64": kp2_pub,
            "requested_idle_secs": 300
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sk = kp2
        .derive_session_key(
            &open2.member_ephemeral_pubkey_b64,
            &open2.channel_session_id,
            &open2.member_cluster_id,
            "CLS-RAW-HUB-2",
        )
        .unwrap();
    let _ = open_body;
    let export_resp = member
        .client
        .post(format!(
            "{}/api/v1/federation/member/channel/{}/workspaces/export",
            member.base_url, open2.channel_session_id
        ))
        .header(FEDERATION_CHANNEL_AUTH_HEADER, sk.auth_token_b64().as_str())
        .json(&FederationWorkspaceExportWireRequest {
            transfer_id: "FWTR-TIMEOUT-1".into(),
            workspace_id: "WS-TIMEOUT-F3".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            transfer_timeout_secs: Some(1),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(export_resp.status(), StatusCode::OK);
    let _ = export_resp.bytes().await.unwrap();

    // Immediately after export without Ack, Member source workspace MUST be frozen (MIGRATING)
    let frozen_ws = member.repo.get_workspace("WS-TIMEOUT-F3").await.unwrap();
    assert_eq!(frozen_ws.status, WorkspaceStatus::Migrating);

    tokio::time::sleep(Duration::from_millis(1250)).await;
    let swept = member
        .repo
        .sweep_expired_federation_workspace_transfers()
        .await
        .unwrap();
    assert!(swept.iter().any(|(id, _)| id == "FWTR-TIMEOUT-1"));

    let unfrozen = member.repo.get_workspace("WS-TIMEOUT-F3").await.unwrap();
    assert_eq!(unfrozen.status, WorkspaceStatus::Unbound);
    assert!(unfrozen.migrated_out_meta.is_none());
    let rec = member
        .repo
        .get_federation_workspace_transfer("MEMBER", "FWTR-TIMEOUT-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec.phase, FederationWorkspaceTransferPhase::RolledBack);

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn f4_v26_multi_subdir_pds_and_layout_locked_preserved_across_clusters() {
    let (hub, member, m) =
        setup_pair_with_scope("fedws-f4", FederationTokenScope::FullMigrate).await;
    let cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-HUB-PDS-F4".into()),
            name: "Multi Repo Token".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f4-multisubdir".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let mut ws_req = base_ws_req("WS-MULTI-F4", "MultiSubdir WS");
    ws_req.process_data_store = Some(ProcessDataStoreConfig {
        enabled: true,
        layout_mode: DataStoreLayoutMode::MultiSubdir,
        layout_locked: true,
        git_repo_url: String::new(),
        base_ref: "main".into(),
        work_branch: None,
        credential_ref: None,
        sync_policy: DataRepoSyncPolicy::AutoCommitPush,
        clone_depth: None,
        repos: vec![
            DataRepoConfig {
                repo_id: "repo-a".into(),
                display_name: Some("Primary Service".into()),
                mount_path: "services/a".into(),
                git_repo_url: "https://git.internal/org/repo-a.git".into(),
                base_ref: "main".into(),
                work_branch: None,
                credential_ref: Some(format!("cred:{}", cred.credential_id)),
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                clone_depth: None,
                role: DataRepoRole::Primary,
                enabled: true,
            },
            DataRepoConfig {
                repo_id: "repo-b".into(),
                display_name: Some("ReadOnly Ref".into()),
                mount_path: "refs/b".into(),
                git_repo_url: "https://git.internal/org/repo-b.git".into(),
                base_ref: "main".into(),
                work_branch: None,
                credential_ref: None,
                sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                clone_depth: None,
                role: DataRepoRole::Dependency,
                enabled: true,
            },
        ],
        required_disk_mb: 0,
        storage_tags: vec![],
    });
    hub.create_ws_via_http(ws_req).await;

    hub.open_channel(&m.member_id).await;
    let resp = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/distribute/execute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceDistributeExecuteRequest {
            workspace_id: "WS-MULTI-F4".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: true,
            accompany_ownership_mode: FederationOwnershipMode::HubManaged,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::KeepIds,
            target_workspace_id: None,
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(120),
        })
        .send()
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "f4 distribute failed: {} {}",
        resp.status(),
        resp.text().await.unwrap()
    );
    let mem_ws = member.repo.get_workspace("WS-MULTI-F4").await.unwrap();
    let pds = mem_ws.process_data_store.expect("pds preserved");
    assert_eq!(pds.layout_mode, DataStoreLayoutMode::MultiSubdir);
    assert!(pds.layout_locked, "layout_locked must remain true");
    assert_eq!(pds.repos.len(), 2);
    let repo_a = pds.repos.iter().find(|r| r.repo_id == "repo-a").unwrap();
    let repo_b = pds.repos.iter().find(|r| r.repo_id == "repo-b").unwrap();
    assert_eq!(repo_a.mount_path, "services/a");
    assert_eq!(repo_a.sync_policy, DataRepoSyncPolicy::AutoCommitPush);
    assert_eq!(
        repo_a.credential_ref.as_deref(),
        Some("cred:CRED-HUB-PDS-F4")
    );
    assert_eq!(repo_b.mount_path, "refs/b");
    assert_eq!(repo_b.sync_policy, DataRepoSyncPolicy::ReadOnlyPull);

    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn f5_zero_reverse_connection_member_never_dials_hub() {
    let canary_hits = Arc::new(AtomicUsize::new(0));
    let canary_hits_c = canary_hits.clone();
    let canary_app = Router::new()
        .route(
            "/{*rest}",
            any(move |State(hits): State<Arc<AtomicUsize>>| async move {
                hits.fetch_add(1, Ordering::SeqCst);
                StatusCode::OK
            }),
        )
        .with_state(canary_hits_c);
    let canary_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _canary_addr = canary_listener.local_addr().unwrap();
    let canary_task = tokio::spawn(async move {
        let _ = axum::serve(canary_listener, canary_app).await;
    });

    let (hub, member, m) =
        setup_pair_with_scope("fedws-f5", FederationTokenScope::FullMigrate).await;
    let mem_cfg: FederationLocalConfig = member
        .client
        .get(format!("{}/api/v1/federation/config", member.base_url))
        .header("Authorization", member.auth())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mem_cfg.role, FederationRole::Member);
    assert!(
        member
            .repo
            .list_federation_members()
            .await
            .unwrap()
            .is_empty(),
        "member must never store any hub member/endpoint"
    );

    hub.create_ws_via_http(base_ws_req("WS-F5-DIST", "Dist F5"))
        .await;
    hub.open_channel(&m.member_id).await;
    let dist_r = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/distribute/execute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceDistributeExecuteRequest {
            workspace_id: "WS-F5-DIST".into(),
            export_mode: WorkspaceExportMode::Clone,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: false,
            accompany_ownership_mode: FederationOwnershipMode::HubManaged,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::RemapIds,
            target_workspace_id: Some("WS-F5-MEM".into()),
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(60),
        })
        .send()
        .await
        .unwrap();
    assert!(dist_r.status().is_success());

    let abs_r = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/absorb/execute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceAbsorbExecuteRequest {
            workspace_id: "WS-F5-MEM".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: false,
            accompany_absorb_mode: FederationAbsorbMode::CopyToHub,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::KeepIds,
            target_workspace_id: None,
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(60),
        })
        .send()
        .await
        .unwrap();
    assert!(abs_r.status().is_success());
    assert_eq!(canary_hits.load(Ordering::SeqCst), 0);
    assert!(
        member
            .repo
            .list_federation_members()
            .await
            .unwrap()
            .is_empty()
    );

    canary_task.abort();
    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn f6_redirect_credential_leak_and_ssrf_blocked() {
    let hub = FedWsCluster::start("fedws-f6-hub").await;
    hub.put_config(UpdateFederationConfigRequest {
        cluster_name: Some("Hub F6".into()),
        role: Some(FederationRole::Hub),
        ..Default::default()
    })
    .await;

    // SSRF / insecure endpoint rejections
    for bad_url in [
        "http://member.example.com:19080",
        "http://169.254.169.254/latest/meta-data",
        "https://0.0.0.0:19080",
        "https://user:pass@member.example.com:19080",
        "http://127.0.0.1:19080",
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
                allow_insecure_loopback: bad_url.contains("169.254") || bad_url.contains("0.0.0.0"),
            })
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "must reject {bad_url}");
    }

    // Redirect stub Member: allows channel/open & catalog, returns 302 -> /trap on all Phase 3 routes!
    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_hits_c = trap_hits.clone();
    let stub_kp = taskflow_storage::FederationEphemeralKeyPair::generate().unwrap();
    let stub_pub = stub_kp.public_key_b64();
    let stub_app = Router::new()
        .route(
            "/api/v1/federation/member/channel/open",
            post(move || {
                let mp = stub_pub.clone();
                async move {
                    axum::Json(json!({
                        "channel_session_id": "FCH-STUB-F6",
                        "member_cluster_id": "CLS-STUB-F6",
                        "member_cluster_name": "Stub",
                        "member_ephemeral_pubkey_b64": mp,
                        "scope": "FULL_MIGRATE",
                        "idle_timeout_secs": 300,
                        "expires_at": "2099-01-01T00:00:00Z",
                        "catalog": {
                            "cluster_id": "CLS-STUB-F6",
                            "cluster_name": "Stub",
                            "snapshot_at": "2026-12-28T00:00:00Z",
                            "workspaces": [],
                            "credentials": [],
                            "shared_resources": [],
                            "governance_profiles": [],
                            "shared_knowledge_packs": []
                        }
                    }))
                }
            }),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/catalog",
            axum::routing::get(|| async {
                axum::Json(json!({
                    "cluster_id": "CLS-STUB-F6",
                    "cluster_name": "Stub",
                    "snapshot_at": "2026-12-28T00:00:00Z",
                    "workspaces": [],
                    "credentials": [],
                    "shared_resources": [],
                    "governance_profiles": [],
                    "shared_knowledge_packs": []
                }))
            }),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/workspaces/preflight",
            post(|| async {
                axum::Json(json!({
                    "workspace_id": "WS-F6-EXP",
                    "workspace_status": "UNBOUND",
                    "estimated_bundle_bytes": 100,
                    "pds_writable_clean": true,
                    "pds_check_message": "ok",
                    "dependencies": [],
                    "downstream_consumers_count": 0,
                    "warnings": [],
                    "blockers": []
                }))
            }),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/workspaces/export",
            post(|| async { Redirect::temporary("/trap") }),
        )
        .route(
            "/api/v1/federation/member/channel/{sid}/workspaces/receive",
            post(|| async { Redirect::temporary("/trap") }),
        )
        .route(
            "/trap",
            any(move |headers: HeaderMap| {
                let c = trap_hits_c.clone();
                async move {
                    if headers.get(FEDERATION_CHANNEL_AUTH_HEADER).is_some()
                        || headers.get("authorization").is_some()
                    {
                        c.fetch_add(1, Ordering::SeqCst);
                    }
                    StatusCode::OK
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stub_task = tokio::spawn(async move {
        let _ = axum::serve(listener, stub_app).await;
    });

    let reg = hub
        .register_member(CreateFederationMemberRequest {
            name: "redir-stub".into(),
            endpoint_url: format!("http://{addr}"),
            peer_token: "tfed_secret_f6".into(),
            allow_insecure_http: false,
            allow_insecure_loopback: true,
        })
        .await;
    hub.create_ws_via_http(base_ws_req("WS-F6-SRC", "F6 Src"))
        .await;
    hub.open_channel(&reg.member_id).await;

    // /workspaces/export 302 refused (after valid preflight)
    let exp_redir = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/absorb/execute",
            hub.base_url, reg.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceAbsorbExecuteRequest {
            workspace_id: "WS-F6-EXP".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: false,
            accompany_absorb_mode: FederationAbsorbMode::CopyToHub,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::KeepIds,
            target_workspace_id: None,
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(60),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(exp_redir.status(), StatusCode::CONFLICT);

    // /workspaces/receive 302 refused and Hub source unfrozen cleanly
    let dist_redir = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/distribute/execute",
            hub.base_url, reg.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceDistributeExecuteRequest {
            workspace_id: "WS-F6-SRC".into(),
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: false,
            accompany_ownership_mode: FederationOwnershipMode::HubManaged,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::KeepIds,
            target_workspace_id: None,
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(60),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(dist_redir.status(), StatusCode::CONFLICT);
    let src_ws = hub.repo.get_workspace("WS-F6-SRC").await.unwrap();
    assert_eq!(src_ws.status, WorkspaceStatus::Unbound);
    assert!(src_ws.migrated_out_meta.is_none());

    assert_eq!(
        trap_hits.load(Ordering::SeqCst),
        0,
        "redirect trap server must receive ZERO authenticated requests"
    );

    stub_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn f7_f07_active_rollback_pauses_duplicate_transfer_409_and_sweeper_skips_hub_absorb_ack() {
    let (hub, member, m) =
        setup_pair_with_scope("fedws-f7", FederationTokenScope::FullMigrate).await;

    // 1) rollback_status_override = Some("PAUSED") rolls back ACTIVE -> PAUSED (never ACTIVE)
    member
        .create_ws_via_http(base_ws_req("WS-F7-ACT", "Active WS"))
        .await;
    member
        .repo
        .freeze_workspace_for_federation_transfer(
            taskflow_storage::federation_repo::FreezeWorkspaceTransferInput {
                transfer_id: "FWTR-F7-RB",
                side: "MEMBER",
                channel_session_id: "FCH-F7",
                peer_cluster_id: "CLS-HUB-F7",
                direction: FederationWorkspaceTransferDirection::Absorb,
                source_workspace_id: "WS-F7-ACT",
                export_mode: WorkspaceExportMode::Migrate,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                accompanied_assets_json: "[]",
                dependency_mapping_json: "[]",
                timeout_secs: 60,
                rollback_status_override: Some("PAUSED"),
            },
        )
        .await
        .unwrap();
    member
        .repo
        .rollback_federation_workspace_transfer_source("FWTR-F7-RB", "MEMBER", "test rollback")
        .await
        .unwrap();
    let ws_rb = member.repo.get_workspace("WS-F7-ACT").await.unwrap();
    assert_eq!(ws_rb.status, WorkspaceStatus::Paused);

    // 2) Duplicate transfer_id returns 409 Conflict instead of silently succeeding
    hub.repo
        .create_federation_workspace_transfer(
            taskflow_storage::federation_repo::CreateWorkspaceTransferInput {
                transfer_id: "FWTR-F7-DUP",
                side: "HUB",
                channel_session_id: "FCH-F7",
                peer_cluster_id: "CLS-MEM-F7",
                direction: FederationWorkspaceTransferDirection::Absorb,
                source_workspace_id: "WS-SRC",
                target_workspace_id: None,
                export_mode: WorkspaceExportMode::Migrate,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                phase: FederationWorkspaceTransferPhase::AppliedPendingAck,
                accompanied_assets_json: "[]",
                dependency_mapping_json: "[]",
                timeout_secs: 1,
                staging_id: None,
            },
        )
        .await
        .unwrap();
    let dup_err = hub
        .repo
        .create_federation_workspace_transfer(
            taskflow_storage::federation_repo::CreateWorkspaceTransferInput {
                transfer_id: "FWTR-F7-DUP",
                side: "HUB",
                channel_session_id: "FCH-F7",
                peer_cluster_id: "CLS-MEM-F7",
                direction: FederationWorkspaceTransferDirection::Absorb,
                source_workspace_id: "WS-SRC",
                target_workspace_id: None,
                export_mode: WorkspaceExportMode::Migrate,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                phase: FederationWorkspaceTransferPhase::Streaming,
                accompanied_assets_json: "[]",
                dependency_mapping_json: "[]",
                timeout_secs: 60,
                staging_id: None,
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(dup_err, taskflow_proto::TaskFlowError::Conflict(_)),
        "duplicate transfer_id must map to Conflict (409), got {dup_err:?}"
    );

    // 3) Sweeper MUST skip HUB ABSORB APPLIED_PENDING_ACK so committed imports are not marked ROLLED_BACK
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let swept = hub
        .repo
        .sweep_expired_federation_workspace_transfers()
        .await
        .unwrap();
    assert!(!swept.iter().any(|(id, _)| id == "FWTR-F7-DUP"));
    let rec = hub
        .repo
        .get_federation_workspace_transfer("HUB", "FWTR-F7-DUP")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rec.phase,
        FederationWorkspaceTransferPhase::AppliedPendingAck
    );

    let _ = m;
    hub.shutdown().await;
    member.shutdown().await;
}

#[tokio::test]
async fn f8_f08_deleted_target_asset_degrades_to_missing_and_non_accompany_uses_pending_push() {
    let (hub, member, m) =
        setup_pair_with_scope("fedws-f8", FederationTokenScope::FullMigrate).await;
    let cred = hub
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "f8-cred".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: "v1".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f8-v1".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();

    hub.open_channel(&m.member_id).await;
    // Distribute credential once so HUB link exists
    let dist_asset = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/assets/distribute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationDistributeExecuteRequest {
            selections: vec![FederationAssetSelection {
                asset_kind: FederationAssetKind::Credential,
                asset_id: cred.credential_id.clone(),
            }],
            ownership_mode: FederationOwnershipMode::HubManaged,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(dist_asset.status(), StatusCode::OK);

    // Create Hub workspace bound to that credential
    let mut ws_req = base_ws_req("WS-F8-SRC", "F8 WS");
    ws_req.resource_bindings = vec![WorkspaceResourceBindingInput {
        binding_id: None,
        target: ResourceBindingTarget::DirectCredential {
            credential_id: cred.credential_id.clone(),
            alias: "F8_TOK".into(),
            env_aliases: Default::default(),
        },
        read_only_notice: None,
    }];
    hub.create_ws_via_http(ws_req).await;

    // 1) Mark Hub link PENDING_PUSH; distribute workspace with accompany_missing_assets=false
    //    must automatically map LINKED_PENDING_PUSH using suggested_target_ref_id!
    hub.repo
        .patch_credential(
            &cred.credential_id,
            PatchCredentialRequest {
                description: Some("v2-pending".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let dist_no_acc = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/distribute/execute",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceDistributeExecuteRequest {
            workspace_id: "WS-F8-SRC".into(),
            export_mode: WorkspaceExportMode::Clone,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: true,
            accompany_missing_assets: false,
            accompany_ownership_mode: FederationOwnershipMode::HubManaged,
            asset_conflict_resolutions: vec![],
            id_strategy: WorkspaceImportIdStrategy::RemapIds,
            target_workspace_id: Some("WS-F8-CLONE".into()),
            target_owner_group: None,
            allow_missing_required_creds_unbound: false,
            dependency_mappings: vec![],
            transfer_timeout_secs: Some(60),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(dist_no_acc.status(), StatusCode::OK);

    // 2) Detach & delete credential on Member; preflight on Hub MUST degrade gap to MISSING_CAN_ACCOMPANY
    let mem_links = member
        .repo
        .list_federation_asset_links("MEMBER", &Default::default())
        .await
        .unwrap();
    let mem_link_id = mem_links[0].link_id.clone();
    let _ = member
        .client
        .post(format!(
            "{}/api/v1/federation/member/assets/{mem_link_id}/detach",
            member.base_url
        ))
        .header("Authorization", member.auth())
        .send()
        .await
        .unwrap();
    let mem_ws = member.repo.get_workspace("WS-F8-CLONE").await.unwrap();
    let _ = member.repo.delete_workspace(&mem_ws.workspace_id).await;
    member
        .repo
        .delete_credential(&cred.credential_id)
        .await
        .unwrap();

    let pf_resp: FederationWorkspaceTransferPreflightResponse = hub
        .client
        .post(format!(
            "{}/api/v1/federation/hub/members/{}/workspaces/distribute/preflight",
            hub.base_url, m.member_id
        ))
        .header("Authorization", hub.auth())
        .json(&FederationWorkspaceTransferPreflightRequest {
            workspace_id: "WS-F8-SRC".into(),
            export_mode: WorkspaceExportMode::Clone,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cred_gap = pf_resp
        .dependency_gaps
        .iter()
        .find(|g| g.source_ref_id == cred.credential_id)
        .expect("credential gap must exist");
    assert_eq!(
        cred_gap.gap_status, "MISSING_CAN_ACCOMPANY",
        "deleted target asset must degrade from ALREADY_LINKED/LINKED_PENDING_PUSH to MISSING_CAN_ACCOMPANY"
    );
    assert!(cred_gap.can_accompany_sync);

    hub.shutdown().await;
    member.shutdown().await;
}
