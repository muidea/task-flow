#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use taskflow_agent_mods::{
    AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory, SessionSupervisorFactory,
};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    AutoRemediateMode, AutoReviewMode, CreateCredentialRequest, CreateDraftRequest,
    CreateGovernanceProfileRequest, CreateTaskItemRequest, CreateWorkTaskRequest,
    CreateWorkspaceRequest, CredentialSecretPayload, CredentialSummary, DispatchDraftRequest,
    DispatchDraftResponse, DraftDispatchMode, DraftDomain, DraftEntry, DraftKind, DraftSource,
    DraftStatus, DraftTriageMode, DraftTriageSettings, ExecutionDriverMode, GitRepoSource,
    GovernanceGuardRule, GovernanceProfile, GovernanceProfileCategory,
    GovernanceProfileDetailResponse, GovernanceProfileMutationResponse, GovernanceProfileSpec,
    GovernanceReviewPolicy, GovernanceVersionMode, GuardCwdScope, GuardEnforcementMode,
    GuardRunStatus, HarvestAuditLevel, InteractionTimeoutPolicy, MigrateWorkspaceRequest,
    MigrationMode, MigrationOrder, MigrationPhase, NodeAdminStatus, NodeHealthStatus,
    PatchWorkspaceRequest, PreviewEffectiveGovernanceRequest, PreviewEffectiveGovernanceResponse,
    PromoteGovernanceLessonRequest, PromoteGovernanceLessonResponse,
    PromoteGovernanceLessonSection, PromoteWorkspaceQueuedTurnDeliveryMode,
    PromoteWorkspaceQueuedTurnRequest, PromoteWorkspaceQueuedTurnResponse,
    PutWorkspaceGovernanceBindingsRequest, PutWorkspaceGovernanceBindingsResponse,
    ResourceBindingTarget, RunWorkspaceGuardsApiRequest, RunWorkspaceGuardsResponse,
    SessionUpdateKind, SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, TaskItem,
    TaskItemStatus, TaskPriority, ToggleGovernanceProfileRequest, UpdateDraftTriageSettingsRequest,
    UpdateGovernanceProfileRequest, WorkTask, WorkerNodeView, Workspace,
    WorkspaceAutoReviewOverride, WorkspaceDetailResponse, WorkspaceGovernanceBindingInput,
    WorkspaceGovernanceResponse, WorkspaceHarvestAuditReport, WorkspaceResourceBindingInput,
    WorkspaceRetentionPolicy, WorkspaceSessionHistoryResponse, WorkspaceStatus,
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

async fn shutdown_app(app: ApplicationHandle) {
    let _ = app.shutdown_checked(ShutdownOptions::default()).await;
}

async fn start_control_with_scheduler(
    root: &Path,
    admin_token: Option<&str>,
    cluster_token: Option<&str>,
    enable_auto_scheduler: bool,
) -> (ApplicationHandle, String) {
    let db_path = root.join("control.db");
    let git_dir = root.join("git-repos");
    let draft_att_dir = root.join("draft-attachments");
    let upd_cache = root.join("updates/cache");
    let upd_backup = root.join("updates/backup");
    let upd_state = root.join("updates/state");
    std::fs::create_dir_all(&git_dir).unwrap();
    std::fs::create_dir_all(&draft_att_dir).unwrap();
    std::fs::create_dir_all(&upd_cache).unwrap();
    std::fs::create_dir_all(&upd_backup).unwrap();
    std::fs::create_dir_all(&upd_state).unwrap();

    let adm_line = admin_token
        .map(|t| format!("admin_api_token = \"{t}\"\n"))
        .unwrap_or_default();
    let cls_line = cluster_token
        .map(|t| format!("cluster_token = \"{t}\"\n"))
        .unwrap_or_default();
    let scheduler_section = if enable_auto_scheduler {
        "[modules.auto-scheduler]\nenabled = true\n[modules.auto-scheduler.config]\nscan_interval_secs = 2\n"
    } else {
        "[modules.auto-scheduler]\nenabled = false\n"
    };

    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-v27-e2e"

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

{scheduler_section}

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
        toml_path(&draft_att_dir),
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v27-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v27-e2e");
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
    agent_profiles_toml: &str,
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
{agent_profiles_toml}

[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "{node_id}"
node_name = "Worker {node_id}"
advertise_endpoint = "{endpoint}"
zone = "AZ-Test"
max_slots = 12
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

fn base_ws_req(
    name: &str,
    bindings: Vec<WorkspaceGovernanceBindingInput>,
) -> CreateWorkspaceRequest {
    CreateWorkspaceRequest {
        workspace_id: None,
        name: name.to_string(),
        owner_group: "core".to_string(),
        common_goal: format!("Verify {name}"),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "main".to_string(),
        },
        default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
        allow_auto_plan_mutation: false,
        priority: TaskPriority::P1,
        required_slots: 1,
        disk_quota_mb: 512,
        affinity_tags: vec![],
        routing_keywords: vec![],
        assigned_node_id: None,
        work_dir: None,
        seed_files: vec![],
        process_data_store: None,
        resource_bindings: vec![],
        governance_bindings: bindings,
        default_acp_profile: None,
        acp_llm_endpoint_resource_id: None,
        acp_llm_extra_endpoint_resource_ids: vec![],
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        auto_review_override: None,
    }
}

#[tokio::test]
async fn v27_governance_profiles_crud_preview_modes_promote_and_409_protection() {
    let dir = TempDir::new().unwrap();
    let adm = "adm-gov-e2e-1";
    let (ctrl_h, ctrl_url) = start_control_with_scheduler(dir.path(), Some(adm), None, false).await;
    let client = no_proxy_client();

    // 1. Built-in 3 seeds exist cleanly.
    let initial: Vec<GovernanceProfile> = client
        .get(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ids: Vec<&str> = initial.iter().map(|p| p.profile_id.as_str()).collect();
    let slugs: Vec<&str> = initial.iter().map(|p| p.slug.as_str()).collect();
    assert!(ids.contains(&"gov-core-engineering"));
    assert!(ids.contains(&"gov-frontend-web"));
    assert!(ids.contains(&"gov-rust-workspace"));
    assert!(slugs.contains(&"core-engineering"));
    assert!(slugs.contains(&"frontend-web"));
    assert!(slugs.contains(&"rust-workspace"));

    // 2. Preview effective policy: 1600 unbound vs 1920 bound + Layer-2 extra_charter_rules.
    let unbound_preview: PreviewEffectiveGovernanceResponse = client
        .post(format!("{ctrl_url}/api/v1/governance/preview-effective"))
        .bearer_auth(adm)
        .json(&PreviewEffectiveGovernanceRequest::default())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unbound_preview.total_anchor_budget, 1600);
    assert!(unbound_preview.effective_policy.is_none());

    // Fresh workspace with zero bindings emits unescalated INFO on `governance_guards`
    // while keeping overall audit level Healthy.
    let ws_unbound: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&base_ws_req("ws-gov-unbound-audit", vec![]))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let unbound_audit: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
            ws_unbound.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unbound_audit.level, HarvestAuditLevel::Healthy);
    let unbound_gov_chk = unbound_audit
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .expect("6th check governance_guards must exist on unbound workspace");
    assert_eq!(unbound_gov_chk.status, "INFO");
    assert!(unbound_gov_chk.summary.contains("未挂载共享工程规程"));

    let core_profile = initial
        .iter()
        .find(|p| p.profile_id == "gov-core-engineering")
        .unwrap();
    let bound_preview: PreviewEffectiveGovernanceResponse = client
        .post(format!("{ctrl_url}/api/v1/governance/preview-effective"))
        .bearer_auth(adm)
        .json(&PreviewEffectiveGovernanceRequest {
            workspace_id: None,
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: core_profile.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec!["Layer-2 workspace redline must lead".into()],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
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
    assert_eq!(bound_preview.total_anchor_budget, 1920);
    let eff = bound_preview.effective_policy.unwrap();
    assert!(eff.t0_compiled_anchor.contains("[T0 Policy"));
    assert!(eff.charter_rules[0].contains("Layer-2 workspace redline"));
    assert!(bound_preview.t0_char_count <= bound_preview.t0_budget_max);

    // 3. Create custom profile + detail + bind to ws_follow (FOLLOW_LATEST) & ws_pinned (PINNED_REVISION rev 1).
    let created: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "custom-qa-suite".into(),
            name: "Custom QA Suite".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "qa".into(),
            tags: vec!["e2e".into()],
            description: "Reusable QA profile".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Baseline rule rev 1".into()],
                preflight_checklist: vec!["Check test suite before stop".into()],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "echo-ok".into(),
                    name: "Echo OK".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "echo ok".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: "# QA Playbook\nAlways check results.".into(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created.revision, 1);

    let ws_follow: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&base_ws_req(
            "ws-gov-follow",
            vec![WorkspaceGovernanceBindingInput {
                profile_id: created.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ws_pinned: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&base_ws_req(
            "ws-gov-pinned",
            vec![WorkspaceGovernanceBindingInput {
                profile_id: created.profile_id.clone(),
                version_mode: GovernanceVersionMode::PinnedRevision,
                pinned_revision: Some(1),
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // 4. Deleting a bound profile MUST return 409 Conflict with bound_workspaces.
    let del_conflict = client
        .delete(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}",
            created.profile_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert_eq!(del_conflict.status(), reqwest::StatusCode::CONFLICT);
    let conflict_json: Value = del_conflict.json().await.unwrap();
    assert_eq!(
        conflict_json["bound_workspaces"].as_array().unwrap().len(),
        2
    );

    // 5. Update custom profile to rev 2 -> FOLLOW_LATEST updates cleanly while PINNED_REVISION marks update_available.
    let updated: GovernanceProfileMutationResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&UpdateGovernanceProfileRequest {
            name: created.name.clone(),
            category: created.category,
            owner_group: created.owner_group.clone(),
            tags: created.tags.clone(),
            description: created.description.clone(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![
                    "Baseline rule rev 1".into(),
                    "Updated charter rule rev 2".into(),
                ],
                ..created.spec.clone()
            },
            change_note: "add rev 2 rule".into(),
            auto_sync: true,
            auto_attach_rules: None,
            clear_auto_attach_rules: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(updated.profile.revision, 2);
    assert_eq!(updated.pinned_workspace_count, 1);

    let follow_gov: WorkspaceGovernanceResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance",
            ws_follow.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(follow_gov.bindings[0].effective_revision, 2);
    assert!(!follow_gov.bindings[0].update_available);

    let pinned_gov: WorkspaceGovernanceResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance",
            ws_pinned.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pinned_gov.bindings[0].effective_revision, 1);
    assert!(pinned_gov.bindings[0].update_available);
    let rev_before_toggle = pinned_gov.governance_policy_revision;

    // Pinned workspace harvest-audit must emit INFO without escalating level.
    let pinned_audit: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit",
            ws_pinned.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let gov_chk = pinned_audit
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .expect("6th check governance_guards must exist");
    assert_eq!(gov_chk.status, "INFO");

    // 6. Toggle disable/enable MUST affect BOTH FOLLOW_LATEST and PINNED_REVISION workspaces.
    let toggled_off: GovernanceProfileMutationResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}/toggle",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&ToggleGovernanceProfileRequest {
            enabled: false,
            change_note: "temporarily pause profile".into(),
            auto_sync: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!toggled_off.profile.enabled);
    assert_eq!(toggled_off.synced_workspaces.len(), 2);
    assert_eq!(
        toggled_off.pinned_workspace_count, 0,
        "toggle affects pinned workspaces too and must not double-count them as skipped"
    );

    let pinned_after_toggle: WorkspaceGovernanceResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance",
            ws_pinned.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(pinned_after_toggle.governance_policy_revision > rev_before_toggle);

    // 7. Promote lesson dry_run preview + apply + duplicate detection.
    let dry_res: PromoteGovernanceLessonResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}/promote-lesson",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&PromoteGovernanceLessonRequest {
            source_workspace_id: ws_follow.workspace_id.clone(),
            source_task_id: None,
            section: PromoteGovernanceLessonSection::CharterRules,
            text_rule: Some("Promoted lesson: verify all callers after refactor".into()),
            guard_rule: None,
            change_note: "dry run check".into(),
            dry_run: true,
            auto_sync: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(dry_res.dry_run);
    assert!(!dry_res.duplicate);
    assert_eq!(dry_res.next_revision, 4);
    assert_eq!(dry_res.affected_workspaces.len(), 2);

    let detail_still_rev3: GovernanceProfileDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}",
            created.profile_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail_still_rev3.profile.revision, 3);

    let applied_res: PromoteGovernanceLessonResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}/promote-lesson",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&PromoteGovernanceLessonRequest {
            source_workspace_id: ws_follow.workspace_id.clone(),
            source_task_id: None,
            section: PromoteGovernanceLessonSection::CharterRules,
            text_rule: Some("Promoted lesson: verify all callers after refactor".into()),
            guard_rule: None,
            change_note: "commit promoted rule".into(),
            dry_run: false,
            auto_sync: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!applied_res.dry_run);
    assert_eq!(applied_res.next_revision, 4);
    assert_eq!(applied_res.profile.unwrap().revision, 4);
    assert!(
        applied_res.synced_workspaces.is_empty(),
        "promote-lesson on disabled profile must not auto-sync workspaces"
    );

    let dup_res: PromoteGovernanceLessonResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}/promote-lesson",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&PromoteGovernanceLessonRequest {
            source_workspace_id: ws_follow.workspace_id.clone(),
            source_task_id: None,
            section: PromoteGovernanceLessonSection::CharterRules,
            text_rule: Some("Promoted lesson: verify all callers after refactor".into()),
            guard_rule: None,
            change_note: "duplicate check".into(),
            dry_run: true,
            auto_sync: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(dup_res.duplicate);

    // RCY-399FCA66843D F-04: editing a disabled profile (staying disabled) or no-op toggle must NOT bump workspaces or sync.
    let follow_before_disabled_edit: WorkspaceGovernanceResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance",
            ws_follow.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let disabled_edit: GovernanceProfileMutationResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&UpdateGovernanceProfileRequest {
            name: created.name.clone(),
            category: created.category,
            owner_group: created.owner_group.clone(),
            tags: created.tags.clone(),
            description: "updated while disabled".into(),
            enabled: false,
            spec: created.spec.clone(),
            change_note: "edit disabled profile".into(),
            auto_sync: true,
            auto_attach_rules: None,
            clear_auto_attach_rules: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!disabled_edit.profile.enabled);
    assert!(disabled_edit.synced_workspaces.is_empty());
    assert_eq!(disabled_edit.pinned_workspace_count, 0);

    let noop_toggle: GovernanceProfileMutationResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}/toggle",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&ToggleGovernanceProfileRequest {
            enabled: false,
            change_note: "noop keep disabled".into(),
            auto_sync: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!noop_toggle.profile.enabled);
    assert!(noop_toggle.synced_workspaces.is_empty());
    assert_eq!(noop_toggle.pinned_workspace_count, 0);

    let follow_after_disabled_edit: WorkspaceGovernanceResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance",
            ws_follow.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        follow_after_disabled_edit.governance_policy_revision,
        follow_before_disabled_edit.governance_policy_revision,
        "editing or no-op toggling a disabled profile must not bump workspace governance_policy_revision"
    );

    // P2-3: promote-lesson with auto_sync=false emits PENDING_OFFLINE & sets pending_sync=true.
    let toggled_on: GovernanceProfileMutationResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}/toggle",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&ToggleGovernanceProfileRequest {
            enabled: true,
            change_note: "re-enable for no-sync check".into(),
            auto_sync: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(toggled_on.profile.enabled);

    let promote_no_sync: PromoteGovernanceLessonResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}/promote-lesson",
            created.profile_id
        ))
        .bearer_auth(adm)
        .json(&PromoteGovernanceLessonRequest {
            source_workspace_id: ws_follow.workspace_id.clone(),
            source_task_id: None,
            section: PromoteGovernanceLessonSection::CharterRules,
            text_rule: Some("Promoted offline: record pending sync".into()),
            guard_rule: None,
            change_note: "no auto sync".into(),
            dry_run: false,
            auto_sync: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!promote_no_sync.dry_run);
    assert_eq!(
        promote_no_sync.pinned_workspace_count, 1,
        "enabled promote-lesson must report skipped pinned workspace count"
    );
    assert!(
        promote_no_sync
            .synced_workspaces
            .iter()
            .any(|s| { s.workspace_id == ws_follow.workspace_id && s.status == "PENDING_OFFLINE" })
    );
    let pending_gov_view: WorkspaceGovernanceResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance",
            ws_follow.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(pending_gov_view.pending_sync);

    // 8. Unbind both workspaces -> DELETE succeeds with 204 No Content.
    for ws_id in [&ws_follow.workspace_id, &ws_pinned.workspace_id] {
        let _: PutWorkspaceGovernanceBindingsResponse = client
            .put(format!(
                "{ctrl_url}/api/v1/workspaces/{ws_id}/governance/bindings"
            ))
            .bearer_auth(adm)
            .json(&PutWorkspaceGovernanceBindingsRequest {
                bindings: vec![],
                sync_if_online: true,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
    }
    let del_ok = client
        .delete(format!(
            "{ctrl_url}/api/v1/governance/profiles/{}",
            created.profile_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert_eq!(del_ok.status(), reqwest::StatusCode::NO_CONTENT);

    // P2-2: deleting an unbound built-in profile returns 409 BUILTIN_PROFILE_PROTECTED.
    let del_builtin = client
        .delete(format!(
            "{ctrl_url}/api/v1/governance/profiles/gov-frontend-web"
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap();
    assert_eq!(del_builtin.status(), reqwest::StatusCode::CONFLICT);
    let del_builtin_json: Value = del_builtin.json().await.unwrap();
    assert_eq!(
        del_builtin_json["code"].as_str(),
        Some("BUILTIN_PROFILE_PROTECTED")
    );

    // P0-1: fe-csp-inline-scan built-in command has zero backslashes, passes on repo & fails on synthetic inline handler.
    let fe_detail: GovernanceProfileDetailResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/governance/profiles/gov-frontend-web"
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let csp_rule = fe_detail
        .profile
        .spec
        .guard_rules
        .iter()
        .find(|r| r.rule_id == "fe-csp-inline-scan")
        .expect("gov-frontend-web must contain fe-csp-inline-scan");
    assert!(csp_rule.command.contains("String.fromCharCode"));
    assert!(!csp_rule.command.contains('\\'));

    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let pass_out = taskflow_agent_mods::pty_driver::build_tokio_shell_command(
        &csp_rule.command,
        repo_root,
        &std::collections::BTreeMap::new(),
    )
    .output()
    .await
    .unwrap();
    assert!(
        pass_out.status.success(),
        "fe-csp-inline-scan should pass on clean repo, stderr={}",
        String::from_utf8_lossy(&pass_out.stderr)
    );

    let bad_dir = TempDir::new().unwrap();
    std::fs::create_dir_all(bad_dir.path().join("frontend/src")).unwrap();
    std::fs::write(
        bad_dir.path().join("frontend/index.html"),
        "<button onclick=\"alert(1)\">bad</button>",
    )
    .unwrap();
    let fail_out = taskflow_agent_mods::pty_driver::build_tokio_shell_command(
        &csp_rule.command,
        bad_dir.path(),
        &std::collections::BTreeMap::new(),
    )
    .output()
    .await
    .unwrap();
    assert!(
        !fail_out.status.success(),
        "fe-csp-inline-scan must fail on synthetic inline onclick attribute"
    );

    shutdown_app(ctrl_h).await;
}

#[tokio::test]
async fn v27_agent_guard_runner_required_veto_p2_info_awaiting_review_and_audit_warn() {
    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("ctrl");
    let node_ws = tmp.path().join("node-ws");
    let node_scratch = tmp.path().join("node-scratch");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();

    // Mock ACP agent:
    // - Round 0 (VETO_FIRST_PASS without 第 1 轮补充执行): modifies artifacts/work.txt WITHOUT creating
    //   artifacts/sentinel.ok and emits optimistic PASS harvest -> REQUIRED guard must veto!
    // - Round 1 (第 1 轮补充执行): creates artifacts/sentinel.ok and emits LGTM harvest with P2-only open item ->
    //   REQUIRED guard passes & auto-review marks PASSED while draft stays DISPATCHED + AWAITING_REVIEW.
    let mock_script = tmp.path().join("mock_gov_acp.py");
    let script_code = r#"#!/usr/bin/env python3
import sys, json, os, re

if hasattr(sys.stdin, "reconfigure"):
    sys.stdin.reconfigure(encoding="utf-8")
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

sid_counter = 0
session_cwds = {}
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}}})
    elif method == "session/new":
        sid_counter += 1
        sid = f"gov-sid-{sid_counter}"
        session_cwds[sid] = params.get("cwd") or os.getcwd()
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid}})
    elif method in ("session/load", "session/resume"):
        sid = params.get("sessionId") or "gov-sid-1"
        session_cwds[sid] = params.get("cwd") or session_cwds.get(sid) or os.getcwd()
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid}})
    elif method == "session/prompt":
        sid = params.get("sessionId", "gov-sid-1")
        cwd = session_cwds.get(sid) or os.getcwd()
        prompt_parts = params.get("prompt") or []
        text = " ".join(p.get("text", "") for p in prompt_parts if isinstance(p, dict))
        m = re.search(r"task=(TSK-[A-Za-z0-9-]+)", text)
        scope = m.group(1) if m else "TSK-GOV"
        art_dir = os.path.join(cwd, "artifacts")
        os.makedirs(art_dir, exist_ok=True)
        with open(os.path.join(art_dir, "work.txt"), "w", encoding="utf-8") as f:
            f.write("edited\n")
        sentinel = os.path.join(art_dir, "sentinel.ok")
        if "第 1 轮补充执行" in text:
            with open(sentinel, "w", encoding="utf-8") as f:
                f.write("sentinel-ready\n")
            harvest = {
                "scope": scope,
                "goal_alignment": "PASS",
                "review_verdict": "LGTM",
                "severity_counts": {"p0": 0, "p1": 0, "p2": 1},
                "summary": "Created sentinel file and fixed all blocking checks cleanly.",
                "deliverables": {"workspace_docs": ["artifacts/work.txt"], "data_repo_commit": None, "release_tag": None},
                "verification": ["sentinel-check passed"],
                "open_items": ["[P2] optional cosmetic refactor"]
            }
        else:
            if os.path.exists(sentinel):
                os.remove(sentinel)
            harvest = {
                "scope": scope,
                "goal_alignment": "PASS",
                "review_verdict": "LGTM",
                "severity_counts": {"p0": 0, "p1": 0, "p2": 0},
                "summary": "Claimed done optimistically without sentinel file.",
                "deliverables": {"workspace_docs": ["artifacts/work.txt"], "data_repo_commit": None, "release_tag": None},
                "verification": ["optimistic self-check"],
                "open_items": []
            }
        reply = "执行完毕。\n\n```taskflow-harvest\n" + json.dumps(harvest, ensure_ascii=False) + "\n```\n"
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": reply}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#;
    std::fs::write(&mock_script, script_code).unwrap();

    #[cfg(windows)]
    let py_cmd = "python";
    #[cfg(not(windows))]
    let py_cmd = "python3";
    let profiles_toml = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock Gov ACP"
command = "{py_cmd}"
args = ["-u", "{}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        toml_path(&mock_script)
    );

    let adm = "adm-gov-e2e-2";
    let cls = "cls-gov-e2e-2";
    let (ctrl_h, ctrl_url) =
        start_control_with_scheduler(&ctrl_root, Some(adm), Some(cls), true).await;
    let (agent_h, _) = start_agent(
        "node-gov-e2e",
        &node_ws,
        &node_scratch,
        &ctrl_url,
        Some(cls),
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-gov-e2e").await;

    // Profile 1: REQUIRED sentinel guard + p2_as_info=true + max_fix_rounds=2
    let sentinel_profile: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "sentinel-guard-prof".into(),
            name: "Sentinel Guard".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "Requires artifacts/sentinel.ok on artifact changes".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Always create artifacts/sentinel.ok".into()],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: true,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "sentinel-check".into(),
                    name: "Sentinel Check".into(),
                    file_globs: vec!["artifacts/**".into()],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: {
                        #[cfg(windows)]
                        {
                            "python -c \"import os,sys; sys.exit(0 if os.path.isfile('artifacts/sentinel.ok') else 1)\""
                        }
                        #[cfg(not(windows))]
                        {
                            "sh -c 'test -f artifacts/sentinel.ok'"
                        }
                    }
                    .into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Profile 2: zero fix rounds + always failing REQUIRED guard (for WARN harvest-audit check)
    let warn_profile: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "failing-warn-prof".into(),
            name: "Always Fail Guard".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "Forces WARN on harvest audit when required guard fails".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    max_fix_rounds: 0,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "always-fail-req".into(),
                    name: "Required Always Fail".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: {
                        #[cfg(windows)]
                        {
                            "echo missing required token=gov_secret_xyz_123_secret & exit /b 1"
                        }
                        #[cfg(not(windows))]
                        {
                            "sh -c 'echo missing required token=gov_secret_xyz_123_secret; exit 1'"
                        }
                    }
                    .into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Workspace 1: ACP auto-review loop + run-guards
    let ws1: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&base_ws_req(
            "ws-gov-autoreview",
            vec![WorkspaceGovernanceBindingInput {
                profile_id: sentinel_profile.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ord1: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws1.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-gov-e2e".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "tester".into(),
            reason: "host ws1".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord1.order_id).await;

    // Enable auto_review_enabled = true in RulesOnly mode.
    let _: DraftTriageSettings = client
        .put(format!("{ctrl_url}/api/v1/drafts/triage-settings"))
        .bearer_auth(adm)
        .json(&UpdateDraftTriageSettingsRequest {
            mode: DraftTriageMode::RulesOnly,
            auto_review_enabled: Some(true),
            auto_review_max_followups: Some(2),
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

    let draft: DraftEntry = client
        .post(format!("{ctrl_url}/api/v1/drafts"))
        .bearer_auth(adm)
        .json(&CreateDraftRequest {
            raw_content: "VETO_FIRST_PASS 验证客观门禁否决乐观收割与 P2 放行".into(),
            source: Some(DraftSource::WebQuick),
            title: Some("门禁否决闭环验证".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: None,
            priority: Some(TaskPriority::P1),
            auto_triage: Some(false),
            async_triage: Some(false),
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

    let disp: DispatchDraftResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/drafts/{}/dispatch",
            draft.draft_id
        ))
        .bearer_auth(adm)
        .json(&DispatchDraftRequest {
            workspace_id: ws1.workspace_id.clone(),
            mode: DraftDispatchMode::WorkTask,
            existing_task_id: None,
            task_name: Some("门禁闭环任务".into()),
            agent_profile: Some("mock-acp".into()),
            session_target: None,
            trigger_immediately: Some(true),
            handover_attachments: Some(false),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let round0_item_id = disp.created_item_id.unwrap();

    // Round 0 must fail REQUIRED guard -> trigger round 1 follow-up -> Round 1 passes REQUIRED guard + P2-only open item ->
    // draft reaches PASSED + stays DISPATCHED + AWAITING_REVIEW (T0 never auto-completes).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        let cur: DraftEntry = client
            .get(format!("{ctrl_url}/api/v1/drafts/{}", draft.draft_id))
            .bearer_auth(adm)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        if cur.followup_count == 1
            && cur.dispatched_item_id.as_deref() != Some(round0_item_id.as_str())
            && cur.last_review_status.as_deref() == Some("PASSED")
            && cur.execution.as_ref().and_then(|e| e.item_status) == Some(TaskItemStatus::Completed)
        {
            assert_eq!(cur.status, DraftStatus::Dispatched);
            assert_eq!(
                cur.execution.as_ref().map(|e| e.summary_state.as_str()),
                Some("AWAITING_REVIEW")
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for guard veto follow-up & PASSED AWAITING_REVIEW (followup={}, review={:?}, exec={:?})",
            cur.followup_count,
            cur.last_review_status,
            cur.execution
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // Remote manual run-guards via Control -> Agent RPC.
    let manual_run: RunWorkspaceGuardsResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/run-guards",
            ws1.workspace_id
        ))
        .bearer_auth(adm)
        .json(&RunWorkspaceGuardsApiRequest { rule_ids: vec![] })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(manual_run.guard_runs.len(), 1);
    assert_eq!(manual_run.guard_runs[0].rule_id, "sentinel-check");
    assert_eq!(manual_run.guard_runs[0].status, GuardRunStatus::Passed);

    // P1-4: ws1 reports node_synced_governance_revision matching governance_policy_revision and pending_sync=false.
    let gov1: WorkspaceGovernanceResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance",
            ws1.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(gov1.governance_policy_revision > 0);
    assert_eq!(
        gov1.node_synced_governance_revision,
        gov1.governance_policy_revision
    );
    assert!(!gov1.pending_sync);

    // P1-1: PATCH auto_review_override bumps governance_policy_revision, reflects in GET /governance,
    // and hot-syncs `_effective_playbook.md` on the hosted Agent.
    let patched_ws1: Workspace = client
        .patch(format!("{ctrl_url}/api/v1/workspaces/{}", ws1.workspace_id))
        .bearer_auth(adm)
        .json(&PatchWorkspaceRequest {
            auto_review_override: Some(WorkspaceAutoReviewOverride {
                auto_review_mode: Some(AutoReviewMode::OnRisky),
                auto_remediate_mode: Some(AutoRemediateMode::BlockingOnly),
                ..Default::default()
            }),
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
    assert_eq!(
        patched_ws1.governance_policy_revision,
        gov1.governance_policy_revision + 1
    );
    let gov1_after: WorkspaceGovernanceResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance",
            ws1.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        gov1_after.governance_policy_revision,
        gov1.governance_policy_revision + 1
    );
    assert_eq!(
        gov1_after.node_synced_governance_revision,
        gov1_after.governance_policy_revision
    );
    assert!(!gov1_after.pending_sync);
    assert_eq!(
        gov1_after
            .effective_policy
            .as_ref()
            .unwrap()
            .review_policy
            .auto_review_mode,
        AutoReviewMode::OnRisky
    );
    let playbook_path = node_scratch
        .join("workspaces")
        .join(&ws1.workspace_id)
        .join("runtime")
        .join("profiles")
        .join("_effective_playbook.md");
    let playbook_md = std::fs::read_to_string(&playbook_path).unwrap_or_else(|e| {
        panic!(
            "expected synced playbook at {}: {e}",
            playbook_path.display()
        )
    });
    assert!(
        playbook_md.contains("- Auto independent review mode: ON_RISKY"),
        "synced _effective_playbook.md did not reflect ON_RISKY override:\n{playbook_md}"
    );

    // Harvest-audit on ws1 shows OK governance_guards after sentinel passes.
    let audit1: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit",
            ws1.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let chk1 = audit1
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .unwrap();
    assert_eq!(chk1.status, "OK");

    // Workspace 2: PTY item commits failing REQUIRED guard -> harvest-audit reports WARN & escalates level,
    // and bound credential value is scrubbed from output_tail_redacted by SecretRedactor.
    let _cred: CredentialSummary = client
        .post(format!("{ctrl_url}/api/v1/credentials"))
        .bearer_auth(adm)
        .json(&CreateCredentialRequest {
            credential_id: Some("CRED-GOV-REDACT".into()),
            name: "Gov Test Secret".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: "redact test".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "gov_secret_xyz_123_secret".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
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

    let mut ws2_req = base_ws_req(
        "ws-gov-warn-audit",
        vec![WorkspaceGovernanceBindingInput {
            profile_id: warn_profile.profile_id.clone(),
            version_mode: GovernanceVersionMode::FollowLatest,
            pinned_revision: None,
            enabled: true,
            disabled_guard_rule_ids: vec![],
            extra_charter_rules: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
            sort_order: 0,
        }],
    );
    ws2_req.resource_bindings = vec![WorkspaceResourceBindingInput {
        binding_id: None,
        target: ResourceBindingTarget::DirectCredential {
            credential_id: "CRED-GOV-REDACT".into(),
            alias: "gov_redact".into(),
            env_aliases: std::collections::BTreeMap::from([(
                "TOKEN".into(),
                "GOV_REDACT_TOKEN".into(),
            )]),
        },
        read_only_notice: None,
    }];
    let ws2: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&ws2_req)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let ord2: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws2.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-gov-e2e".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "tester".into(),
            reason: "host ws2".into(),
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
    wait_migration_succeeded(&client, &ctrl_url, adm, &ord2.order_id).await;

    let wt: WorkTask = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks",
            ws2.workspace_id
        ))
        .bearer_auth(adm)
        .json(&CreateWorkTaskRequest {
            task_id: None,
            seq_order: None,
            name: "Warn Guard PTY".into(),
            goal_description: "run pty step with failing required guard".into(),
            priority: TaskPriority::P1,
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

    let it: TaskItem = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
            ws2.workspace_id, wt.task_id
        ))
        .bearer_auth(adm)
        .json(&CreateTaskItemRequest {
            item_id: None,
            step_index: Some(1),
            depends_on: vec![],
            name: "pty quick exit".into(),
            exec_type: "PTY".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            exec_command: "echo done".into(),
            quiesce_hook_cmd: None,
            env_overrides: Default::default(),
            resumable: true,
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

    let pty_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let items: Vec<TaskItem> = client
            .get(format!(
                "{ctrl_url}/api/v1/workspaces/{}/tasks/{}/items",
                ws2.workspace_id, wt.task_id
            ))
            .bearer_auth(adm)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let cur = items.iter().find(|x| x.item_id == it.item_id).unwrap();
        if cur.status == TaskItemStatus::Completed {
            assert_eq!(cur.guard_runs.len(), 1);
            assert_eq!(cur.guard_runs[0].status, GuardRunStatus::Failed);
            assert!(
                !cur.guard_runs[0]
                    .output_tail_redacted
                    .contains("gov_secret_xyz_123_secret")
            );
            break;
        }
        assert!(tokio::time::Instant::now() < pty_deadline);
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    let audit2: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit",
            ws2.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let chk2 = audit2
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .unwrap();
    assert_eq!(chk2.status, "WARN");

    // P1-4: Switching ws2 to a passing guard rule and running manual run-guards clears WARN -> OK.
    let passing_profile: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "passing-override-prof".into(),
            name: "Passing Guard Override".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "Allows manual re-run to clear stale WARN".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "override-pass".into(),
                    name: "Passing Override".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "exit 0".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let _: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws2.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: passing_profile.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 1,
            }],
            sync_if_online: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let manual_ws2: RunWorkspaceGuardsResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/run-guards",
            ws2.workspace_id
        ))
        .bearer_auth(adm)
        .json(&RunWorkspaceGuardsApiRequest { rule_ids: vec![] })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(manual_ws2.guard_runs.len(), 1);
    assert_eq!(manual_ws2.guard_runs[0].status, GuardRunStatus::Passed);

    let audit2_cleared: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit",
            ws2.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let chk2_cleared = audit2_cleared
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .unwrap();
    assert_eq!(chk2_cleared.status, "OK");

    shutdown_app(agent_h).await;
    shutdown_app(ctrl_h).await;
}

#[tokio::test]
async fn v27_host_env_preflight_on_binding_harvest_audit_and_guard_run() {
    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("ctrl");
    let node_ws = tmp.path().join("node-ws");
    let node_scratch = tmp.path().join("node-scratch");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();

    let adm = "adm-gov-pf-e2e";
    let cls = "cls-gov-pf-e2e";
    let (ctrl_h, ctrl_url) =
        start_control_with_scheduler(&ctrl_root, Some(adm), Some(cls), false).await;
    let (agent_h, _) = start_agent(
        "node-pf-e2e",
        &node_ws,
        &node_scratch,
        &ctrl_url,
        Some(cls),
        "",
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-pf-e2e").await;

    let missing_tool = "taskflow_preflight_missing_cli_e2e";
    let missing_prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "pf-missing-cli-prof".into(),
            name: "Preflight Missing CLI Profile".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description:
                "Verifies pre-use dependency preflight on binding, harvest audit & guard runner"
                    .into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "missing-cli-guard".into(),
                    name: "Missing CLI Check".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: format!("{missing_tool} --version"),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Create workspace & host it on node-pf-e2e before binding governance profile.
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&base_ws_req("ws-preflight-e2e", vec![]))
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
            target_node_id: Some("node-pf-e2e".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "tester".into(),
            reason: "host workspace for preflight e2e".into(),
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

    // 0. Prime the 30s harvest-audit DB cache before binding so we can prove PUT invalidates it.
    let primed_audit: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!primed_audit.cached);

    // 1. PUT governance bindings must probe node preflight & report missing CLI with guidance.
    let put_resp: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: missing_prof.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 1,
            }],
            sync_if_online: true,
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
        put_resp.sync_result.as_ref().map(|r| r.status.as_str()),
        Some("SYNCED"),
        "expected SYNCED governance hot sync on online node: {:?}",
        put_resp.sync_result
    );
    let pf = put_resp
        .preflight
        .expect("PUT governance bindings on online healthy node must include preflight report");
    assert!(!pf.ok);
    assert_eq!(pf.node_id, "node-pf-e2e");
    assert!(!pf.env_source.is_empty());
    assert!(pf.checked_tools.iter().any(|t| t == missing_tool));
    let missing_entry = pf
        .missing
        .iter()
        .find(|m| m.command == missing_tool)
        .expect("preflight must report missing tool");
    assert!(
        missing_entry
            .required_by
            .iter()
            .any(|r| r.contains("missing-cli-guard"))
    );
    assert!(!missing_entry.guidance.trim().is_empty());

    // 2. GET harvest-audit?refresh=false must observe cache invalidation from PUT and report
    //    live toolchain_preflight WARN & escalate overall level.
    let audit: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit?refresh=false",
            ws.workspace_id
        ))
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
        !audit.cached,
        "PUT bindings must invalidate 30s harvest-audit DB cache"
    );
    assert_eq!(audit.level, HarvestAuditLevel::Attention);
    let pf_chk = audit
        .checks
        .iter()
        .find(|c| c.key == "toolchain_preflight")
        .expect("harvest-audit must include toolchain_preflight check");
    assert_eq!(pf_chk.status, "WARN");
    assert!(pf_chk.summary.contains(missing_tool));
    assert!(pf_chk.details.iter().any(|d| d.contains(missing_tool)));

    // 3. POST run-guards must block BEFORE spawning shell (exit_code = None, status = ERROR)
    //    and include [PREFLIGHT_MISSING_DEPENDENCY] banner.
    let manual_run: RunWorkspaceGuardsResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/run-guards",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&RunWorkspaceGuardsApiRequest { rule_ids: vec![] })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(manual_run.guard_runs.len(), 1);
    assert_eq!(manual_run.guard_runs[0].status, GuardRunStatus::Error);
    assert_eq!(manual_run.guard_runs[0].exit_code, None);
    assert!(
        manual_run.guard_runs[0]
            .output_tail_redacted
            .contains("[PREFLIGHT_MISSING_DEPENDENCY]")
    );
    assert!(
        manual_run.guard_runs[0]
            .output_tail_redacted
            .contains(missing_tool)
    );

    // 4. Switch to an installed tool (`git --version`) -> preflight.ok=true, toolchain_preflight=OK,
    //    and harvest-audit converges to Healthy.
    let ok_prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "pf-ok-git-prof".into(),
            name: "Preflight OK Git Profile".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "Verifies green toolchain_preflight with installed git binary".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "git-version-guard".into(),
                    name: "Git Version Check".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "git --version".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec!["cargo".into()],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let put_ok: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: ok_prof.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 1,
            }],
            sync_if_online: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let pf_ok = put_ok
        .preflight
        .expect("PUT with installed git must return preflight");
    assert!(pf_ok.ok, "expected git to pass preflight: {pf_ok:?}");
    assert!(pf_ok.missing.is_empty());
    assert!(pf_ok.checked_tools.iter().any(|t| t == "git"));
    assert!(
        pf_ok.checked_tools.iter().any(|t| t == "cargo"),
        "explicit required_tools must flow into checked_tools: {pf_ok:?}"
    );

    let audit_ok: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(audit_ok.level, HarvestAuditLevel::Healthy);
    let pf_chk_ok = audit_ok
        .checks
        .iter()
        .find(|c| c.key == "toolchain_preflight")
        .expect("harvest-audit must report toolchain_preflight OK");
    assert_eq!(pf_chk_ok.status, "OK");

    shutdown_app(agent_h).await;
    shutdown_app(ctrl_h).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v27_multiturn_console_required_guard_autofix_loop_and_circuit_breaker() {
    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("ctrl");
    let node_ws = tmp.path().join("node-ws");
    let node_scratch = tmp.path().join("node-scratch");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();

    let mock_script = tmp.path().join("mock_multiturn_af_acp.py");
    let script_code = r#"#!/usr/bin/env python3
import sys, json, os, time

if hasattr(sys.stdin, "reconfigure"):
    sys.stdin.reconfigure(encoding="utf-8")
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

sid_counter = 0
turn_counter = 0
session_cwds = {}
stuck_mode = {}
two_round_remaining = {}
af_barrier = {}

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}}})
    elif method == "session/new":
        sid_counter += 1
        sid = f"af-sid-{sid_counter}"
        session_cwds[sid] = params.get("cwd") or os.getcwd()
        stuck_mode[sid] = False
        two_round_remaining[sid] = 0
        af_barrier[sid] = False
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid}})
    elif method in ("session/load", "session/resume"):
        sid = params.get("sessionId") or "af-sid-1"
        session_cwds[sid] = params.get("cwd") or session_cwds.get(sid) or os.getcwd()
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid}})
    elif method == "session/prompt":
        turn_counter += 1
        sid = params.get("sessionId", "af-sid-1")
        cwd = session_cwds.get(sid) or os.getcwd()
        prompt_parts = params.get("prompt") or []
        text = " ".join(p.get("text", "") for p in prompt_parts if isinstance(p, dict))
        art_dir = os.path.join(cwd, "artifacts")
        os.makedirs(art_dir, exist_ok=True)
        work_file = os.path.join(art_dir, "work.txt")
        sentinel = os.path.join(art_dir, "sentinel.ok")

        with open(work_file, "w", encoding="utf-8") as f:
            f.write(f"turn={turn_counter} ts={time.time()}\n")

        if "CASE_A_FAIL" in text:
            stuck_mode[sid] = False
            two_round_remaining[sid] = 0
            af_barrier[sid] = False
            if os.path.exists(sentinel):
                os.remove(sentinel)
            reply = "CASE_A_TURN1_DONE"
        elif "CASE_B_STUCK" in text:
            stuck_mode[sid] = True
            two_round_remaining[sid] = 0
            af_barrier[sid] = False
            if os.path.exists(sentinel):
                os.remove(sentinel)
            reply = "CASE_B_STUCK_DONE"
        elif "CASE_C_ADVISORY" in text:
            stuck_mode[sid] = False
            two_round_remaining[sid] = 0
            af_barrier[sid] = False
            if os.path.exists(sentinel):
                os.remove(sentinel)
            reply = "CASE_C_ADVISORY_DONE"
        elif "CASE_TWO_ROUNDS" in text:
            stuck_mode[sid] = False
            two_round_remaining[sid] = 1
            af_barrier[sid] = False
            if os.path.exists(sentinel):
                os.remove(sentinel)
            reply = "CASE_TWO_ROUNDS_TURN1"
        elif "CASE_AF_BARRIER_FAIL" in text:
            stuck_mode[sid] = False
            two_round_remaining[sid] = 0
            af_barrier[sid] = True
            if os.path.exists(sentinel):
                os.remove(sentinel)
            reply = "CASE_AF_BARRIER_TURN1"
        elif "CASE_E_MISSING_DEP" in text:
            stuck_mode[sid] = False
            two_round_remaining[sid] = 0
            af_barrier[sid] = False
            reply = "CASE_E_MISSING_DEP_DONE"
        elif "CASE_D_SLOW_FAIL" in text:
            stuck_mode[sid] = False
            two_round_remaining[sid] = 0
            af_barrier[sid] = False
            if os.path.exists(sentinel):
                os.remove(sentinel)
            started_flag = os.path.join(art_dir, "case_d_started")
            release_flag = os.path.join(art_dir, "case_d_release")
            with open(started_flag, "w", encoding="utf-8") as f:
                f.write("started\n")
            for _ in range(500):
                if os.path.exists(release_flag):
                    break
                time.sleep(0.02)
            reply = "CASE_D_SLOW_DONE"
        elif "CASE_D_QUEUED_USER" in text:
            with open(sentinel, "w", encoding="utf-8") as f:
                f.write("sentinel-ready\n")
            reply = "CASE_D_QUEUED_DONE"
        elif "[TaskFlow 门禁自动修复" in text:
            if af_barrier.get(sid):
                af_barrier[sid] = False
                af_started = os.path.join(art_dir, "af_started")
                af_release = os.path.join(art_dir, "af_release")
                with open(af_started, "w", encoding="utf-8") as f:
                    f.write("af_started\n")
                for _ in range(500):
                    if os.path.exists(af_release):
                        break
                    time.sleep(0.02)
                with open(sentinel, "w", encoding="utf-8") as f:
                    f.write("sentinel-ready\n")
                reply = "CASE_AF_BARRIER_AUTOFIX_DONE"
            elif stuck_mode.get(sid):
                if os.path.exists(sentinel):
                    os.remove(sentinel)
                reply = "AUTOFIX_STILL_FAILING"
            elif two_round_remaining.get(sid, 0) > 0:
                two_round_remaining[sid] -= 1
                if os.path.exists(sentinel):
                    os.remove(sentinel)
                reply = "CASE_TWO_ROUNDS_ROUND1_STILL_FAIL"
            else:
                with open(sentinel, "w", encoding="utf-8") as f:
                    f.write("sentinel-ready\n")
                reply = "CASE_A_AUTOFIX_DONE"
        else:
            reply = "DEFAULT_DONE"

        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": reply}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#;
    std::fs::write(&mock_script, script_code).unwrap();

    #[cfg(windows)]
    let py_cmd = "python";
    #[cfg(not(windows))]
    let py_cmd = "python3";
    let profiles_toml = format!(
        r#"
[[modules.session-supervisor.config.agent_profiles]]
id = "mock-acp"
name = "Mock MultiTurn AF ACP"
command = "{py_cmd}"
args = ["-u", "{}"]
default_permission_mode = "AUTO_IN_WORKSPACE"
"#,
        toml_path(&mock_script)
    );

    let adm = "adm-gov-af";
    let cls = "cls-gov-af";
    let (ctrl_h, ctrl_url) =
        start_control_with_scheduler(&ctrl_root, Some(adm), Some(cls), true).await;
    let (agent_h, _) = start_agent(
        "node-gov-af",
        &node_ws,
        &node_scratch,
        &ctrl_url,
        Some(cls),
        &profiles_toml,
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-gov-af").await;

    let guard_cmd = {
        #[cfg(windows)]
        {
            "python -c \"import os,sys; sys.exit(0 if os.path.isfile('artifacts/sentinel.ok') else 1)\""
        }
        #[cfg(not(windows))]
        {
            "sh -c 'test -f artifacts/sentinel.ok'"
        }
    };

    let req_profile: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "af-required-prof".into(),
            name: "AutoFix Required Sentinel".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "REQUIRED sentinel with max_fix_rounds=1".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Create artifacts/sentinel.ok".into()],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 1,
                    recheck_scope_freeze: true,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "sentinel-check".into(),
                    name: "Sentinel Check".into(),
                    file_globs: vec!["artifacts/**".into()],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: guard_cmd.into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let adv_profile: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "af-advisory-prof".into(),
            name: "AutoFix Advisory Sentinel".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "ADVISORY sentinel with max_fix_rounds=1".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Advisory sentinel check".into()],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 1,
                    recheck_scope_freeze: true,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "sentinel-adv".into(),
                    name: "Advisory Sentinel".into(),
                    file_globs: vec!["artifacts/**".into()],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: guard_cmd.into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    async fn create_and_host_ws(
        client: &reqwest::Client,
        ctrl_url: &str,
        adm: &str,
        name: &str,
        profile_id: &str,
        node_id: &str,
    ) -> Workspace {
        let ws: Workspace = client
            .post(format!("{ctrl_url}/api/v1/workspaces"))
            .bearer_auth(adm)
            .json(&base_ws_req(
                name,
                vec![WorkspaceGovernanceBindingInput {
                    profile_id: profile_id.to_string(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 0,
                }],
            ))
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
                target_node_id: Some(node_id.to_string()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "tester".into(),
                reason: format!("host {name}"),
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
        wait_migration_succeeded(client, ctrl_url, adm, &ord.order_id).await;
        ws
    }

    async fn submit_turn(
        client: &reqwest::Client,
        ctrl_url: &str,
        adm: &str,
        ws_id: &str,
        prompt: &str,
        queue_if_busy: bool,
        idem: &str,
    ) -> SubmitWorkspaceTurnResponse {
        let resp = client
            .post(format!("{ctrl_url}/api/v1/workspaces/{ws_id}/turns"))
            .bearer_auth(adm)
            .json(&SubmitWorkspaceTurnRequest {
                prompt: prompt.to_string(),
                session_key: Some("main".into()),
                agent_profile: Some("mock-acp".into()),
                permission_mode: None,
                model: None,
                thought_level: None,
                target_node_id: None,
                idempotency_key: Some(idem.to_string()),
                attachments: Vec::new(),
                queue_if_busy,
                urgent: false,
                append_if_active: false,
            })
            .send()
            .await
            .unwrap();
        let st = resp.status();
        let txt = resp.text().await.unwrap();
        assert!(st.is_success(), "POST /turns failed ({st}): {txt}");
        serde_json::from_str(&txt).unwrap()
    }

    async fn wait_for_idle_turn_count(
        client: &reqwest::Client,
        ctrl_url: &str,
        adm: &str,
        ws_id: &str,
        expected_turns: u64,
    ) -> (WorkspaceDetailResponse, WorkspaceSessionHistoryResponse) {
        for _ in 0..160 {
            let detail: WorkspaceDetailResponse = client
                .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
                .bearer_auth(adm)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let hist: WorkspaceSessionHistoryResponse = client
                .get(format!(
                    "{ctrl_url}/api/v1/workspaces/{ws_id}/sessions/main/history"
                ))
                .bearer_auth(adm)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let meta_turns = hist
                .meta
                .as_ref()
                .and_then(|m| m.get("turn_count"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let done_events = hist
                .events
                .iter()
                .filter(|e| e.kind == SessionUpdateKind::TurnCompleted)
                .count() as u64;
            let all_session_idle = !detail.items.is_empty()
                && detail
                    .items
                    .iter()
                    .all(|it| it.status == TaskItemStatus::SessionIdle);
            let committed_turns = detail
                .items
                .iter()
                .filter_map(|it| {
                    it.structured_outcome
                        .as_ref()
                        .and_then(|v| v.get("turn_count"))
                        .and_then(|v| v.as_u64())
                })
                .max()
                .unwrap_or(0);
            if detail.workspace.status == WorkspaceStatus::Idle
                && all_session_idle
                && meta_turns >= expected_turns
                && done_events >= expected_turns
                && committed_turns >= expected_turns
            {
                return (detail, hist);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("timed out waiting for workspace {ws_id} idle with {expected_turns} turns");
    }

    // === Case A & Case B: REQUIRED auto-fix 1 round succeeds + subsequent stuck failure hits circuit breaker ===
    let ws1 = create_and_host_ws(
        &client,
        &ctrl_url,
        adm,
        "ws-af-main",
        &req_profile.profile_id,
        "node-gov-af",
    )
    .await;

    let sub_a = submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws1.workspace_id,
        "CASE_A_FAIL create work without sentinel",
        false,
        "af-case-a-1",
    )
    .await;
    assert_eq!(sub_a.dispatched_action, "DISPATCH_ITEM");

    let (det_a, hist_a) =
        wait_for_idle_turn_count(&client, &ctrl_url, adm, &ws1.workspace_id, 2).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let hist_a_stable: WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
            ws1.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        hist_a_stable
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64()),
        Some(2),
        "Case A must stop cleanly at turn 2 after auto-fix passes: {hist_a_stable:?}"
    );
    let u2 = hist_a
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::UserPrompt && e.turn_index == 2)
        .expect("Turn 2 UserPrompt must exist");
    assert_eq!(u2.payload["guard_auto_fix"]["round"], 1);
    assert_eq!(u2.payload["guard_auto_fix"]["max_rounds"], 1);
    assert_eq!(u2.payload["guard_auto_fix"]["source_turn_count"], 1);
    assert_eq!(
        u2.payload["guard_auto_fix"]["failed_rule_ids"],
        json!(["sentinel-check"])
    );
    let d1 = hist_a
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::TurnCompleted && e.turn_index == 1)
        .expect("Turn 1 TurnCompleted must exist");
    assert_eq!(d1.payload["guard_runs"][0]["rule_id"], "sentinel-check");
    assert_eq!(d1.payload["guard_runs"][0]["status"], "FAILED");
    let d2 = hist_a
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::TurnCompleted && e.turn_index == 2)
        .expect("Turn 2 TurnCompleted must exist");
    assert_eq!(d2.payload["guard_runs"][0]["rule_id"], "sentinel-check");
    assert_eq!(d2.payload["guard_runs"][0]["status"], "PASSED");
    let item1 = det_a
        .items
        .iter()
        .find(|i| i.item_id == sub_a.item_id)
        .unwrap();
    assert_eq!(item1.guard_runs[0].status, GuardRunStatus::Passed);

    // Case B: Next normal user turn resets auto-fix counter, then auto-fix round fails again -> stops at round 1
    let _sub_b = submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws1.workspace_id,
        "CASE_B_STUCK break sentinel and keep broken",
        false,
        "af-case-b-3",
    )
    .await;
    let (det_b, hist_b) =
        wait_for_idle_turn_count(&client, &ctrl_url, adm, &ws1.workspace_id, 4).await;
    tokio::time::sleep(Duration::from_millis(450)).await;
    let hist_b_stable: WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
            ws1.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        hist_b_stable
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64()),
        Some(4),
        "Case B circuit breaker must stop at Turn 4 (1 auto-fix round): {hist_b_stable:?}"
    );
    let u3 = hist_b
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::UserPrompt && e.turn_index == 3)
        .unwrap();
    assert!(u3.payload.get("guard_auto_fix").is_none());
    let u4 = hist_b
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::UserPrompt && e.turn_index == 4)
        .unwrap();
    assert_eq!(u4.payload["guard_auto_fix"]["round"], 1);
    assert_eq!(u4.payload["guard_auto_fix"]["max_rounds"], 1);
    assert_eq!(u4.payload["guard_auto_fix"]["source_turn_count"], 3);
    assert_eq!(det_b.workspace.status, WorkspaceStatus::Idle);
    assert_eq!(
        det_b
            .items
            .iter()
            .find(|i| i.item_id == sub_a.item_id)
            .unwrap()
            .guard_runs[0]
            .status,
        GuardRunStatus::Failed
    );

    // === Case C: ADVISORY guard failure must NOT trigger auto-fix ===
    let ws_adv = create_and_host_ws(
        &client,
        &ctrl_url,
        adm,
        "ws-af-advisory",
        &adv_profile.profile_id,
        "node-gov-af",
    )
    .await;
    submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws_adv.workspace_id,
        "CASE_C_ADVISORY fail only advisory guard",
        false,
        "af-case-c-1",
    )
    .await;
    let (det_c, _) =
        wait_for_idle_turn_count(&client, &ctrl_url, adm, &ws_adv.workspace_id, 1).await;
    tokio::time::sleep(Duration::from_millis(450)).await;
    let hist_c_stable: WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
            ws_adv.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        hist_c_stable
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64()),
        Some(1),
        "ADVISORY guard failure must NOT dispatch auto-fix turn"
    );
    assert_eq!(
        det_c.items[0].guard_runs[0].enforcement,
        GuardEnforcementMode::Advisory
    );
    assert_eq!(det_c.items[0].guard_runs[0].status, GuardRunStatus::Failed);

    // === Case D: User queued turn takes priority ahead of auto-fix ===
    let ws_q = create_and_host_ws(
        &client,
        &ctrl_url,
        adm,
        "ws-af-queue-prio",
        &req_profile.profile_id,
        "node-gov-af",
    )
    .await;
    let ws_q_art = node_ws
        .join("workspaces")
        .join(&ws_q.workspace_id)
        .join("artifacts");
    let sub_d1 = submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws_q.workspace_id,
        "CASE_D_SLOW_FAIL",
        false,
        "af-case-d-1",
    )
    .await;
    assert_eq!(sub_d1.dispatched_action, "DISPATCH_ITEM");

    let d_started = ws_q_art.join("case_d_started");
    for _ in 0..100 {
        if d_started.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        d_started.exists(),
        "Case D Turn 1 must reach barrier before queueing"
    );

    // Queue a user turn while Turn 1 is actively running
    let sub_d2 = submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws_q.workspace_id,
        "CASE_D_QUEUED_USER",
        true,
        "af-case-d-2",
    )
    .await;
    assert_eq!(sub_d2.dispatched_action, "QUEUED");
    std::fs::write(ws_q_art.join("case_d_release"), "release\n").unwrap();

    let (_det_d, _hist_d) =
        wait_for_idle_turn_count(&client, &ctrl_url, adm, &ws_q.workspace_id, 2).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let hist_d_stable: WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
            ws_q.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        hist_d_stable
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64()),
        Some(2),
        "Case D must remain at turn_count=2 after queued user turn resolves failure"
    );
    let u_d2 = hist_d_stable
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::UserPrompt && e.turn_index == 2)
        .expect("Turn 2 UserPrompt must exist");
    assert!(
        u_d2.payload["prompt"]
            .as_str()
            .unwrap_or("")
            .contains("CASE_D_QUEUED_USER"),
        "queued user turn must preempt auto-fix: {u_d2:?}"
    );
    assert!(u_d2.payload.get("guard_auto_fix").is_none());

    // === Case E: max_fix_rounds == 2 increments round 1 -> round 2 and stops cleanly ===
    let req_profile_2: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "af-required-prof-2r".into(),
            name: "AutoFix Required 2 Rounds".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "REQUIRED sentinel with max_fix_rounds=2".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Create artifacts/sentinel.ok".into()],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: true,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "sentinel-check-2r".into(),
                    name: "Sentinel Check 2R".into(),
                    file_globs: vec!["artifacts/**".into()],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: guard_cmd.into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_2r = create_and_host_ws(
        &client,
        &ctrl_url,
        adm,
        "ws-af-two-rounds",
        &req_profile_2.profile_id,
        "node-gov-af",
    )
    .await;
    submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws_2r.workspace_id,
        "CASE_TWO_ROUNDS",
        false,
        "af-case-e-1",
    )
    .await;
    let (det_2r, _) =
        wait_for_idle_turn_count(&client, &ctrl_url, adm, &ws_2r.workspace_id, 3).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let hist_2r_stable: WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
            ws_2r.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        hist_2r_stable
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64()),
        Some(3),
        "max_fix_rounds=2 must execute round 1 and round 2 and stop at Turn 3: {hist_2r_stable:?}"
    );
    let u2_2r = hist_2r_stable
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::UserPrompt && e.turn_index == 2)
        .unwrap();
    assert_eq!(u2_2r.payload["guard_auto_fix"]["round"], 1);
    assert_eq!(u2_2r.payload["guard_auto_fix"]["max_rounds"], 2);
    assert_eq!(u2_2r.payload["guard_auto_fix"]["source_turn_count"], 1);
    let u3_2r = hist_2r_stable
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::UserPrompt && e.turn_index == 3)
        .unwrap();
    assert_eq!(u3_2r.payload["guard_auto_fix"]["round"], 2);
    assert_eq!(u3_2r.payload["guard_auto_fix"]["max_rounds"], 2);
    assert_eq!(u3_2r.payload["guard_auto_fix"]["source_turn_count"], 2);
    assert_eq!(det_2r.items[0].guard_runs[0].status, GuardRunStatus::Passed);

    // === Case F: max_fix_rounds == 0 suppresses auto-fix completely ===
    let req_profile_0: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "af-required-prof-0r".into(),
            name: "AutoFix Disabled 0 Rounds".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "REQUIRED sentinel with max_fix_rounds=0".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 0,
                    recheck_scope_freeze: true,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "sentinel-check-0r".into(),
                    name: "Sentinel Check 0R".into(),
                    file_globs: vec!["artifacts/**".into()],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: guard_cmd.into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_0r = create_and_host_ws(
        &client,
        &ctrl_url,
        adm,
        "ws-af-zero-rounds",
        &req_profile_0.profile_id,
        "node-gov-af",
    )
    .await;
    submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws_0r.workspace_id,
        "CASE_A_FAIL",
        false,
        "af-case-f-1",
    )
    .await;
    let (det_0r, _) =
        wait_for_idle_turn_count(&client, &ctrl_url, adm, &ws_0r.workspace_id, 1).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let hist_0r_stable: WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
            ws_0r.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        hist_0r_stable
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64()),
        Some(1)
    );
    assert_eq!(det_0r.items[0].guard_runs[0].status, GuardRunStatus::Failed);

    // === Case G: [PREFLIGHT_MISSING_DEPENDENCY] suppresses auto-fix ===
    let missing_cli_prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "af-missing-cli-e2e".into(),
            name: "AutoFix Missing CLI".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "Missing CLI preflight suppression E2E".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec![],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".into(), "P1".into()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: true,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "missing-dep-guard".into(),
                    name: "Missing Dep".into(),
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "taskflow_e2e_missing_af_cli_xyz --version".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                playbook_markdown: String::new(),
                p0_invariants: vec![],
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_miss = create_and_host_ws(
        &client,
        &ctrl_url,
        adm,
        "ws-af-missing-cli",
        &missing_cli_prof.profile_id,
        "node-gov-af",
    )
    .await;
    submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws_miss.workspace_id,
        "CASE_E_MISSING_DEP",
        false,
        "af-case-g-1",
    )
    .await;
    let (det_miss, _) =
        wait_for_idle_turn_count(&client, &ctrl_url, adm, &ws_miss.workspace_id, 1).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let hist_miss_stable: WorkspaceSessionHistoryResponse = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/sessions/main/history",
            ws_miss.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        hist_miss_stable
            .meta
            .as_ref()
            .and_then(|m| m.get("turn_count"))
            .and_then(|v| v.as_u64()),
        Some(1)
    );
    assert_eq!(
        det_miss.items[0].guard_runs[0].status,
        GuardRunStatus::Error
    );
    assert!(
        det_miss.items[0].guard_runs[0]
            .output_tail_redacted
            .contains("[PREFLIGHT_MISSING_DEPENDENCY]")
    );

    // === Case H: Promote(APPEND_ACTIVE) during active auto-fix falls back to QUEUED safely ===
    let ws_af_app = create_and_host_ws(
        &client,
        &ctrl_url,
        adm,
        "ws-af-append-reject",
        &req_profile.profile_id,
        "node-gov-af",
    )
    .await;
    let ws_h_art = node_ws
        .join("workspaces")
        .join(&ws_af_app.workspace_id)
        .join("artifacts");
    submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws_af_app.workspace_id,
        "CASE_AF_BARRIER_FAIL",
        false,
        "af-case-h-1",
    )
    .await;
    let af_started_flag = ws_h_art.join("af_started");
    for _ in 0..200 {
        if af_started_flag.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        af_started_flag.exists(),
        "auto-fix turn must enter active barrier"
    );

    let sub_h_q = submit_turn(
        &client,
        &ctrl_url,
        adm,
        &ws_af_app.workspace_id,
        "CASE_D_QUEUED_USER",
        true,
        "af-case-h-2",
    )
    .await;
    assert_eq!(sub_h_q.dispatched_action, "QUEUED");
    let queue_id = sub_h_q
        .queued_turn
        .expect("queued_turn metadata present")
        .queue_id;

    let promote_resp: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/queued-turns/{queue_id}/promote",
            ws_af_app.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PromoteWorkspaceQueuedTurnRequest {
            interrupt_active: false,
            delivery_mode: Some(PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive),
            cancel_review_cycle: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(promote_resp.action, "PROMOTED_FALLBACK_QUEUED");
    assert!(
        promote_resp
            .fallback_reason
            .as_deref()
            .unwrap_or("")
            .contains("门禁修复"),
        "unexpected promote fallback reason during auto-fix: {:?}",
        promote_resp.fallback_reason
    );

    std::fs::write(ws_h_art.join("af_release"), "release\n").unwrap();
    let (_det_h, hist_h) =
        wait_for_idle_turn_count(&client, &ctrl_url, adm, &ws_af_app.workspace_id, 3).await;
    let u_h2 = hist_h
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::UserPrompt && e.turn_index == 2)
        .unwrap();
    assert_eq!(u_h2.payload["guard_auto_fix"]["round"], 1);
    let u_h3 = hist_h
        .events
        .iter()
        .find(|e| e.kind == SessionUpdateKind::UserPrompt && e.turn_index == 3)
        .unwrap();
    assert!(
        u_h3.payload["prompt"]
            .as_str()
            .unwrap_or("")
            .contains("CASE_D_QUEUED_USER")
    );
    assert!(u_h3.payload.get("guard_auto_fix").is_none());

    shutdown_app(agent_h).await;
    shutdown_app(ctrl_h).await;
}

#[tokio::test]
async fn v216_node_web_project_seed_and_all_skipped_guards_warn() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("ctrl");
    let node_ws = tmp.path().join("node-ws");
    let node_scratch = tmp.path().join("node-scratch");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();
    let adm = "adm-v216-a1";
    let cls = "cls-v216-a1";
    let (ctrl_app, ctrl_url) =
        start_control_with_scheduler(&ctrl_dir, Some(adm), Some(cls), false).await;
    let (agent_h, _) = start_agent(
        "node-v216-a1",
        &node_ws,
        &node_scratch,
        &ctrl_url,
        Some(cls),
        "",
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-v216-a1").await;

    let profiles: Vec<GovernanceProfile> = client
        .get(format!("{ctrl_url}/api/v1/governance/profiles"))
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
        profiles
            .iter()
            .any(|p| p.profile_id == "gov-node-web-project" && p.slug == "node-web-project"),
        "gov-node-web-project builtin must be seeded"
    );
    assert!(
        profiles.iter().any(|p| p.profile_id == "gov-frontend-web"),
        "gov-frontend-web builtin must remain intact"
    );

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "v216 Misbound Guard Warn".into(),
            owner_group: "core".into(),
            common_goal: "Verify all-skipped guard drift warning".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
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
            governance_bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: "gov-frontend-web".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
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

    let ord: MigrationOrder = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/migrate",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("node-v216-a1".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "tester".into(),
            reason: "host v216 ws".into(),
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

    let repo = taskflow_storage::TaskFlowRepo::connect(&format!(
        "sqlite://{}",
        toml_path(&ctrl_dir.join("control.db"))
    ))
    .await
    .unwrap();
    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Code turns".into(),
                goal_description: "Two turns with skipped marker guard runs".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let skipped_runs = vec![
        taskflow_proto::GuardRunEvidence {
            rule_id: "fe-syntax-and-tests".into(),
            rule_name: "FE Syntax".into(),
            source_profile_slug: "frontend-web".into(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::SkippedNoMatch,
            exit_code: None,
            duration_ms: 0,
            matched_files: vec![],
            repo_id: None,
            output_tail_redacted: "no writable data repos matched rule/markers/file_globs".into(),
            executed_at: "2026-12-24T06:00:00Z".into(),
            rule_fingerprint: None,
            skip_reason: None,
        },
        taskflow_proto::GuardRunEvidence {
            rule_id: "fe-csp-inline-scan".into(),
            rule_name: "FE CSP".into(),
            source_profile_slug: "frontend-web".into(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::SkippedNoMatch,
            exit_code: None,
            duration_ms: 0,
            matched_files: vec![],
            repo_id: None,
            output_tail_redacted: "no writable data repos matched rule/markers/file_globs".into(),
            executed_at: "2026-12-24T06:00:00Z".into(),
            rule_fingerprint: None,
            skip_reason: None,
        },
    ];
    for idx in 1..=2 {
        let it = repo
            .create_task_item(
                &ws.workspace_id,
                &task.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    name: format!("Turn {idx}"),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({ "agent_profile": "agy", "prompt": "edit" })),
                    exec_command: "edit".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: std::collections::BTreeMap::new(),
                    depends_on: vec![],
                    step_index: Some(idx),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let ws_live = repo.get_workspace(&ws.workspace_id).await.unwrap();
        let outcome = json!({
            "stop_reason": "end_turn",
            "guard_runs": skipped_runs,
        });
        repo.commit_authoritative_state(
            &ws.workspace_id,
            taskflow_proto::CommitWorkspaceStateRequest {
                epoch: ws_live.current_epoch,
                context_revision: ws_live.context_revision + 1,
                instance_token: ws_live.instance_token.clone().unwrap(),
                git_branch: "master".into(),
                git_commit_sha: format!("{idx}").repeat(40),
                context_digest_sha256: format!("{idx}").repeat(64),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(it.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-v216-a1".into()),
                commit_reason: taskflow_proto::CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: Some(outcome),
                guard_runs: skipped_runs.clone(),
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                data_repo_dirty_count: None,
                data_repos_state: vec![],
                runtime_seq: idx as u64,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                turn_telemetry: None,
                diagnostic_snapshot: None,
                data_repo_export_snapshots: vec![],
            },
        )
        .await
        .unwrap();
    }
    let audit: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let gov_chk = audit
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .unwrap();
    assert_eq!(gov_chk.status, "WARN", "expected WARN: {gov_chk:?}");
    assert!(gov_chk.summary.contains("SKIPPED_NO_MATCH"));

    shutdown_app(agent_h).await;
    shutdown_app(ctrl_app).await;
}

#[tokio::test]
async fn v27_stale_guard_failure_marked_info_after_override_without_clearing_unmodified_rule() {
    let tmp = TempDir::new().unwrap();
    let ctrl_dir = tmp.path().join("ctrl");
    std::fs::create_dir_all(&ctrl_dir).unwrap();
    let adm = "adm-v27-stale";
    let (ctrl_app, ctrl_url) =
        start_control_with_scheduler(&ctrl_dir, Some(adm), Some("cls-v27-stale"), false).await;
    let client = no_proxy_client();

    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: None,
            name: "v27 Stale Guard Fingerprint".into(),
            owner_group: "core".into(),
            common_goal: "Verify stale guard failures downgrade to INFO after rule edit".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P1,
            required_slots: 1,
            disk_quota_mb: 256,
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
            governance_bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: "gov-rust-workspace".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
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

    let repo = taskflow_storage::TaskFlowRepo::connect(&format!(
        "sqlite://{}",
        toml_path(&ctrl_dir.join("control.db"))
    ))
    .await
    .unwrap();
    let eff = repo
        .compile_effective_governance_policy(&ws.workspace_id)
        .await
        .unwrap()
        .unwrap();
    let r_fmt = eff
        .guard_rules
        .iter()
        .find(|r| r.rule_id == "rust-fmt")
        .unwrap();
    let r_clippy = eff
        .guard_rules
        .iter()
        .find(|r| r.rule_id == "rust-clippy")
        .unwrap();
    let fail_runs = vec![
        taskflow_proto::GuardRunEvidence {
            rule_id: r_fmt.rule_id.clone(),
            rule_name: r_fmt.name.clone(),
            source_profile_slug: r_fmt.source_profile_slug.clone(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::Failed,
            exit_code: Some(1),
            duration_ms: 500,
            matched_files: vec!["src/lib.rs".into()],
            repo_id: None,
            output_tail_redacted: "fmt failed".into(),
            executed_at: "2026-12-27T01:00:00Z".into(),
            rule_fingerprint: Some(r_fmt.spec_fingerprint()),
            skip_reason: None,
        },
        taskflow_proto::GuardRunEvidence {
            rule_id: r_clippy.rule_id.clone(),
            rule_name: r_clippy.name.clone(),
            source_profile_slug: r_clippy.source_profile_slug.clone(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::Failed,
            exit_code: Some(101),
            duration_ms: 1200,
            matched_files: vec!["src/lib.rs".into()],
            repo_id: None,
            output_tail_redacted: "clippy failed".into(),
            executed_at: "2026-12-27T01:00:00Z".into(),
            rule_fingerprint: Some(r_clippy.spec_fingerprint()),
            skip_reason: None,
        },
    ];
    repo.record_manual_workspace_guard_runs(
        &ws.workspace_id,
        &fail_runs,
        &[],
        "2026-12-27T01:00:00Z",
    )
    .await
    .unwrap();

    // Before override: both REQUIRED rules are active failures -> WARN.
    let audit0: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let g0 = audit0
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .unwrap();
    assert_eq!(g0.status, "WARN");
    assert!(g0.summary.contains("2 条 REQUIRED"));

    // Override ONLY rust-fmt via alias + timeout_secs + unknown field -> warning returned;
    // rust-fmt becomes stale while rust-clippy remains active REQUIRED failure.
    let ov1: serde_json::Value = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/apply-suggestion",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({
            "kind": "OVERRIDE_GUARD",
            "target_profile_id": "rust-workspace",
            "rule_id": "rust-fmt",
            "suggested_patch": { "timeout_secs": 240, "globs": ["src/**/*.rs"], "cwd_scope": "DATA_ROOT" },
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
        ov1["warnings"].as_array().is_some_and(|arr| arr
            .iter()
            .any(|w| w.as_str().unwrap_or("").contains("cwd_scope"))),
        "expected warning for unsupported cwd_scope on profile override: {ov1}"
    );
    let audit1: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let g1 = audit1
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .unwrap();
    assert_eq!(g1.status, "WARN");
    assert!(g1.summary.contains("1 条 REQUIRED"), "unexpected: {g1:?}");
    assert!(
        g1.details
            .iter()
            .any(|d| d.contains("规程已更新·待复测") && d.contains("rust-fmt")),
        "expected rust-fmt marked stale: {g1:?}"
    );

    // Override rust-clippy as well -> no active REQUIRED failure -> drops to INFO.
    let _: serde_json::Value = client
        .post(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/apply-suggestion",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&json!({
            "kind": "OVERRIDE_GUARD",
            "target_profile_id": "rust-workspace",
            "rule_id": "rust-clippy",
            "suggested_patch": { "timeout_secs": 420 },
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
    let audit2: WorkspaceHarvestAuditReport = client
        .get(format!(
            "{ctrl_url}/api/v1/workspaces/{}/harvest-audit?refresh=true",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let g2 = audit2
        .checks
        .iter()
        .find(|c| c.key == "governance_guards")
        .unwrap();
    assert_eq!(
        g2.status, "INFO",
        "expected INFO when all failures stale: {g2:?}"
    );
    assert_ne!(audit2.level, HarvestAuditLevel::Attention);
    assert!(
        g2.summary.contains("2 条历史失败待复测"),
        "unexpected: {g2:?}"
    );

    shutdown_app(ctrl_app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v27_bind_time_marker_warnings_detects_frontend_mismatch_and_clears() {
    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("ctrl");
    let node_ws = tmp.path().join("node-ws");
    let node_scratch = tmp.path().join("node-scratch");
    let seed_repo = tmp.path().join("seed-node-repo");
    let data_bare = tmp.path().join("data-bare.git");
    std::fs::create_dir_all(&ctrl_root).unwrap();
    std::fs::create_dir_all(&node_ws).unwrap();
    std::fs::create_dir_all(&node_scratch).unwrap();
    std::fs::create_dir_all(&seed_repo).unwrap();

    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .output()
            .expect("git command failed");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(tmp.path(), &["init", "--bare", data_bare.to_str().unwrap()]);
    run_git(&seed_repo, &["init", "-b", "main"]);
    run_git(&seed_repo, &["config", "user.email", "t@example.com"]);
    run_git(&seed_repo, &["config", "user.name", "Test"]);
    std::fs::write(
        seed_repo.join("package.json"),
        r#"{"name":"astro-site","scripts":{"build":"echo ok"}}"#,
    )
    .unwrap();
    run_git(&seed_repo, &["add", "."]);
    run_git(&seed_repo, &["commit", "-m", "init package.json"]);
    run_git(
        &seed_repo,
        &["remote", "add", "origin", data_bare.to_str().unwrap()],
    );
    run_git(&seed_repo, &["push", "-u", "origin", "main"]);

    let adm = "adm-gov-mw-e2e";
    let cls = "cls-gov-mw-e2e";
    let (ctrl_h, ctrl_url) =
        start_control_with_scheduler(&ctrl_root, Some(adm), Some(cls), false).await;
    let (agent_h, _) = start_agent(
        "node-mw-e2e",
        &node_ws,
        &node_scratch,
        &ctrl_url,
        Some(cls),
        "",
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-mw-e2e").await;

    let mut req = base_ws_req("ws-marker-warn-e2e", vec![]);
    req.process_data_store = Some(taskflow_proto::ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: data_bare.to_string_lossy().to_string(),
        base_ref: "main".into(),
        work_branch: Some("main".into()),
        sync_policy: taskflow_proto::DataRepoSyncPolicy::ManualPushOnly,
        ..Default::default()
    });
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&req)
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
            target_node_id: Some("node-mw-e2e".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "tester".into(),
            reason: "host workspace for marker warning e2e".into(),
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

    // 1. Same-named markers in $WS must NOT mask missing files in $DATA.
    let ws_dir = node_ws.join("workspaces").join(&ws.work_dir);
    std::fs::create_dir_all(ws_dir.join("frontend/tests")).unwrap();
    std::fs::write(ws_dir.join("frontend/index.html"), "<html></html>").unwrap();
    std::fs::write(ws_dir.join("frontend/tests/run.mjs"), "console.log('ws')").unwrap();

    // Binding gov-frontend-web on a package.json-only repo emits non-blocking marker warning.
    let put_warn: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: "gov-frontend-web".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            sync_if_online: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(put_warn.marker_warnings.len(), 1, "{put_warn:?}");
    assert_eq!(put_warn.marker_warnings[0].profile_id, "gov-frontend-web");
    assert_eq!(
        put_warn.marker_warnings[0].suggested_profile_id.as_deref(),
        Some("gov-node-web-project")
    );
    assert_eq!(
        put_warn.marker_warnings[0].rule_ids,
        vec!["fe-syntax-and-tests", "fe-csp-inline-scan"]
    );

    // 2a. Vite/SPA partial mismatch: frontend/index.html + frontend/package.json (with root package.json)
    //     must NOT mask missing frontend/tests/run.mjs.
    let data_dir = node_ws.join(".workdata").join(&ws.work_dir);
    std::fs::create_dir_all(data_dir.join("frontend")).unwrap();
    std::fs::write(data_dir.join("frontend/index.html"), "<html></html>").unwrap();
    std::fs::write(data_dir.join("frontend/package.json"), "{}").unwrap();
    let put_partial_with_root: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: "gov-frontend-web".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            sync_if_online: true,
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
        put_partial_with_root.marker_warnings.len(),
        1,
        "{put_partial_with_root:?}"
    );
    assert_eq!(
        put_partial_with_root.marker_warnings[0].rule_ids,
        vec!["fe-syntax-and-tests"]
    );
    assert!(
        put_partial_with_root.marker_warnings[0]
            .message
            .contains("1/2"),
        "{put_partial_with_root:?}"
    );
    assert_eq!(
        put_partial_with_root.marker_warnings[0]
            .suggested_profile_id
            .as_deref(),
        Some("gov-node-web-project")
    );

    // 2b. Without root package.json, frontend/package.json must NOT suggest gov-node-web-project.
    std::fs::remove_file(data_dir.join("package.json")).unwrap();
    let put_partial_fe_pkg: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: "gov-frontend-web".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            sync_if_online: true,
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
        put_partial_fe_pkg.marker_warnings.len(),
        1,
        "{put_partial_fe_pkg:?}"
    );
    assert_eq!(
        put_partial_fe_pkg.marker_warnings[0].rule_ids,
        vec!["fe-syntax-and-tests"]
    );
    assert!(
        put_partial_fe_pkg.marker_warnings[0]
            .message
            .contains("frontend/package.json"),
        "{put_partial_fe_pkg:?}"
    );
    assert!(
        put_partial_fe_pkg.marker_warnings[0]
            .suggested_profile_id
            .is_none(),
        "must not suggest gov-node-web-project without root package.json: {:?}",
        put_partial_fe_pkg.marker_warnings[0]
    );

    // 2c. Adding frontend/tests/run.mjs in $DATA clears marker_warnings on re-bind.
    std::fs::create_dir_all(data_dir.join("frontend/tests")).unwrap();
    std::fs::write(data_dir.join("frontend/tests/run.mjs"), "console.log('ok')").unwrap();
    let put_clean: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: "gov-frontend-web".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            sync_if_online: true,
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
        put_clean.marker_warnings.is_empty(),
        "expected empty marker_warnings after seeding frontend markers: {:?}",
        put_clean.marker_warnings
    );

    // 3. Removing $DATA directory exempts bind-time probe via root unavailable (no false warning).
    std::fs::remove_dir_all(&data_dir).unwrap();
    let put_missing_data: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: "gov-frontend-web".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
            sync_if_online: true,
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
        put_missing_data.marker_warnings.is_empty(),
        "expected unmaterialized $DATA dir to be exempt from marker_warnings: {:?}",
        put_missing_data.marker_warnings
    );

    shutdown_app(agent_h).await;
    shutdown_app(ctrl_h).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v27_bind_time_marker_warnings_multisubdir_selector_and_data_root() {
    let tmp = TempDir::new().unwrap();
    let ctrl_root = tmp.path().join("ctrl");
    let node_ws = tmp.path().join("node-ws");
    let node_scratch = tmp.path().join("node-scratch");
    let seed_web = tmp.path().join("seed-web");
    let seed_api = tmp.path().join("seed-api");
    let bare_web = tmp.path().join("web.git");
    let bare_api = tmp.path().join("api.git");
    for d in [&ctrl_root, &node_ws, &node_scratch, &seed_web, &seed_api] {
        std::fs::create_dir_all(d).unwrap();
    }
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .output()
            .expect("git command failed");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    for (seed, bare, file, body) in [
        (&seed_web, &bare_web, "package.json", r#"{"name":"web"}"#),
        (&seed_api, &bare_api, "go.mod", "module example.com/api\n"),
    ] {
        run_git(tmp.path(), &["init", "--bare", bare.to_str().unwrap()]);
        run_git(seed, &["init", "-b", "main"]);
        run_git(seed, &["config", "user.email", "t@example.com"]);
        run_git(seed, &["config", "user.name", "Test"]);
        std::fs::write(seed.join(file), body).unwrap();
        run_git(seed, &["add", "."]);
        run_git(seed, &["commit", "-m", "init"]);
        run_git(seed, &["remote", "add", "origin", bare.to_str().unwrap()]);
        run_git(seed, &["push", "-u", "origin", "main"]);
    }

    let adm = "adm-gov-ms-mw";
    let cls = "cls-gov-ms-mw";
    let (ctrl_h, ctrl_url) =
        start_control_with_scheduler(&ctrl_root, Some(adm), Some(cls), false).await;
    let (agent_h, _) = start_agent(
        "node-ms-mw",
        &node_ws,
        &node_scratch,
        &ctrl_url,
        Some(cls),
        "",
    )
    .await;
    let client = no_proxy_client();
    wait_for_node(&client, &ctrl_url, adm, "node-ms-mw").await;

    let mut req = base_ws_req("ws-ms-marker-e2e", vec![]);
    req.process_data_store = Some(taskflow_proto::ProcessDataStoreConfig {
        enabled: true,
        layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
        repos: vec![
            taskflow_proto::DataRepoConfig {
                repo_id: "web-app".into(),
                mount_path: "web-app".into(),
                git_repo_url: bare_web.to_string_lossy().to_string(),
                base_ref: "main".into(),
                work_branch: Some("main".into()),
                sync_policy: taskflow_proto::DataRepoSyncPolicy::ManualPushOnly,
                ..Default::default()
            },
            taskflow_proto::DataRepoConfig {
                repo_id: "api-go".into(),
                mount_path: "api-go".into(),
                git_repo_url: bare_api.to_string_lossy().to_string(),
                base_ref: "main".into(),
                work_branch: Some("main".into()),
                sync_policy: taskflow_proto::DataRepoSyncPolicy::ManualPushOnly,
                ..Default::default()
            },
        ],
        ..Default::default()
    });
    let ws: Workspace = client
        .post(format!("{ctrl_url}/api/v1/workspaces"))
        .bearer_auth(adm)
        .json(&req)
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
            target_node_id: Some("node-ms-mw".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "tester".into(),
            reason: "host multisubdir ws".into(),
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

    let sel_prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "api-pkg-selector-mismatch".into(),
            name: "API Selector Mismatch".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "Checks repo_selector=api-go does not match web-app/package.json".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "api-pkg-rule".into(),
                    name: "API Pkg Rule".into(),
                    file_globs: vec!["**/*.json".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: Some("api-go".into()),
                    repo_marker_files: vec!["package.json".into()],
                    command: "echo ok".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                ..Default::default()
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let root_prof: GovernanceProfile = client
        .post(format!("{ctrl_url}/api/v1/governance/profiles"))
        .bearer_auth(adm)
        .json(&CreateGovernanceProfileRequest {
            slug: "data-root-only-marker".into(),
            name: "Data Root Only Marker".into(),
            category: GovernanceProfileCategory::Custom,
            owner_group: "core".into(),
            tags: vec![],
            description: "Checks DataRoot marker checks $DATA root only".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "root-pkg-rule".into(),
                    name: "Root Pkg Rule".into(),
                    file_globs: vec!["**/*.json".into()],
                    cwd_scope: GuardCwdScope::DataRoot,
                    repo_selector: None,
                    repo_marker_files: vec!["package.json".into()],
                    command: "echo ok".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    timeout_secs: 30,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                ..Default::default()
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let put_ms: PutWorkspaceGovernanceBindingsResponse = client
        .put(format!(
            "{ctrl_url}/api/v1/workspaces/{}/governance/bindings",
            ws.workspace_id
        ))
        .bearer_auth(adm)
        .json(&PutWorkspaceGovernanceBindingsRequest {
            bindings: vec![
                WorkspaceGovernanceBindingInput {
                    profile_id: sel_prof.profile_id.clone(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 0,
                },
                WorkspaceGovernanceBindingInput {
                    profile_id: root_prof.profile_id.clone(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 1,
                },
            ],
            sync_if_online: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let warn_ids: Vec<&str> = put_ms
        .marker_warnings
        .iter()
        .map(|w| w.profile_id.as_str())
        .collect();
    assert!(
        warn_ids.contains(&sel_prof.profile_id.as_str()),
        "repo_selector=api-go must not match web-app/package.json: {:?}",
        put_ms.marker_warnings
    );
    assert!(
        warn_ids.contains(&root_prof.profile_id.as_str()),
        "DataRoot marker must check $DATA root only, not web-app/package.json: {:?}",
        put_ms.marker_warnings
    );

    shutdown_app(agent_h).await;
    shutdown_app(ctrl_h).await;
}
