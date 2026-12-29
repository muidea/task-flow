use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::json;
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    ApplyProposalRequest, AutomationPolicySettings, AutonomyLevel, CreateGovernanceProfileRequest,
    CreateSharedKnowledgePackRequest, FreshnessBarrierFailurePolicy, GovernanceKnowledgeProposal,
    GovernanceKnowledgeProposalKind, GovernanceProfile, GovernanceProfileCategory,
    GovernanceProfileDetailResponse, GovernanceProfileSpec, KnowledgeVisibility,
    ListProposalsResponse, ProposalDryRunResult, ProposalStatus, ProposalTargetKind,
    RejectProposalRequest, SharedKnowledgeEntryInput, UpdateAutomationPolicySettingsRequest,
    UpsertPendingProposalInput,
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

async fn start_control(root: &Path, admin_token: &str) -> (ApplicationHandle, String) {
    let db_path = root.join("control.db");
    let git_dir = root.join("git-repos");
    let upd_cache = root.join("updates/cache");
    let upd_backup = root.join("updates/backup");
    let upd_state = root.join("updates/state");
    std::fs::create_dir_all(&git_dir).unwrap();
    std::fs::create_dir_all(&upd_cache).unwrap();
    std::fs::create_dir_all(&upd_backup).unwrap();
    std::fs::create_dir_all(&upd_state).unwrap();

    let cluster_token = "v221-cluster-token";
    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-v221-e2e"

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
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v221-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v221-e2e");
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

#[tokio::test]
async fn v221_proposals_lifecycle_concurrency_rollback_cooldown_and_settings() {
    let tmp = TempDir::new().unwrap();
    let admin = "v221-admin-token";
    let (handle, base_url) = start_control(tmp.path(), admin).await;
    let client = no_proxy_client();
    let auth = format!("Bearer {admin}");

    let db_url = format!("sqlite://{}", toml_path(&tmp.path().join("control.db")));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // 1. Create a cap-full governance profile (6 charter rules).
    let orig_rules: Vec<String> = (1..=6).map(|i| format!("Charter rule {i}")).collect();
    let prof_resp = client
        .post(format!("{base_url}/api/v1/governance/profiles"))
        .header("Authorization", &auth)
        .json(&CreateGovernanceProfileRequest {
            slug: "v221-cap-full".into(),
            name: "V221 Cap Full Profile".into(),
            category: GovernanceProfileCategory::Core,
            owner_group: "core".into(),
            tags: vec![],
            description: "cap full test".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                p0_invariants: vec![],
                charter_rules: orig_rules.clone(),
                preflight_checklist: vec![],
                guard_rules: vec![],
                playbook_markdown: String::new(),
                review_policy: Default::default(),
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(prof_resp.status(), reqwest::StatusCode::CREATED);
    let profile: GovernanceProfile = prof_resp.json().await.unwrap();

    // Insert a pending GovRuleMergeOrAdd proposal targeting the cap-full charter_rules.
    let (prop, created) = repo
        .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
            fingerprint: "v221-cap-fp".into(),
            kind: GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd,
            autonomy_level: AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::GovernanceProfile,
            target_id: profile.profile_id.clone(),
            title: "Add charter rule 7".into(),
            summary: "Should require replace_target_index when full".into(),
            diff_json: json!({
                "section": "charter_rules",
                "item": "Charter rule 7 replacement"
            }),
            affected_workspace_ids: vec![],
            budget_impact_json: json!({}),
            reason_evidence_json: json!({}),
            base_revision: profile.revision,
        })
        .await
        .unwrap()
        .unwrap();
    assert!(created);

    // dry-run without replace_target_index flags requires_replace_target=true, ok=false.
    let dr_fail: ProposalDryRunResult = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/dry-run",
            prop.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!dr_fail.ok);
    assert!(dr_fail.requires_replace_target);

    // apply without replace_target_index returns 400.
    let apply_bad = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/apply",
            prop.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(apply_bad.status(), reqwest::StatusCode::BAD_REQUEST);

    // dry-run WITH replace_target_index=0 succeeds.
    let dr_ok: ProposalDryRunResult = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/dry-run",
            prop.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: Some(0),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(dr_ok.ok);
    assert!(!dr_ok.requires_replace_target);

    // 2. Concurrent apply: exactly 1 succeeds (200), 1 returns 409 Conflict.
    let url_apply = format!(
        "{base_url}/api/v1/governance-knowledge/proposals/{}/apply",
        prop.proposal_id
    );
    let c1 = client
        .post(&url_apply)
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: Some(0),
        });
    let c2 = client
        .post(&url_apply)
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: Some(0),
        });
    let (r1, r2) = tokio::join!(c1.send(), c2.send());
    let s1 = r1.unwrap().status();
    let s2 = r2.unwrap().status();
    assert!(
        (s1 == reqwest::StatusCode::OK && s2 == reqwest::StatusCode::CONFLICT)
            || (s2 == reqwest::StatusCode::OK && s1 == reqwest::StatusCode::CONFLICT),
        "expected one 200 and one 409, got {s1} and {s2}"
    );

    let after_apply: GovernanceProfileDetailResponse = client
        .get(format!(
            "{base_url}/api/v1/governance/profiles/{}",
            profile.profile_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        after_apply.profile.spec.charter_rules[0],
        "Charter rule 7 replacement"
    );

    // Rollback restores exact original rule content and sets ROLLED_BACK.
    let rb_resp = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/rollback",
            prop.proposal_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(rb_resp.status(), reqwest::StatusCode::OK);
    let rb_prop: GovernanceKnowledgeProposal = rb_resp.json().await.unwrap();
    assert_eq!(rb_prop.status, ProposalStatus::RolledBack);

    let after_rb: GovernanceProfileDetailResponse = client
        .get(format!(
            "{base_url}/api/v1/governance/profiles/{}",
            profile.profile_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_rb.profile.spec.charter_rules, orig_rules);

    // 3. Reject sets cooldown_until and suppresses duplicate creation on the same fingerprint.
    let (rej_p, _) = repo
        .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
            fingerprint: "v221-rej-fp".into(),
            kind: GovernanceKnowledgeProposalKind::GovRuleMarkerFix,
            autonomy_level: AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::GovernanceProfile,
            target_id: profile.profile_id.clone(),
            title: "Marker fix".into(),
            summary: "reject test".into(),
            diff_json: json!({}),
            affected_workspace_ids: vec![],
            budget_impact_json: json!({}),
            reason_evidence_json: json!({}),
            base_revision: after_rb.profile.revision,
        })
        .await
        .unwrap()
        .unwrap();
    let rej_resp = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/reject",
            rej_p.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&RejectProposalRequest {
            cooldown_hours: Some(24),
            reason: Some("defer".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(rej_resp.status(), reqwest::StatusCode::OK);
    let rej_done: GovernanceKnowledgeProposal = rej_resp.json().await.unwrap();
    assert_eq!(rej_done.status, ProposalStatus::Rejected);
    assert!(rej_done.cooldown_until.is_some());

    let suppressed = repo
        .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
            fingerprint: "v221-rej-fp".into(),
            kind: GovernanceKnowledgeProposalKind::GovRuleMarkerFix,
            autonomy_level: AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::GovernanceProfile,
            target_id: profile.profile_id.clone(),
            title: "Marker fix dup".into(),
            summary: "should be suppressed".into(),
            diff_json: json!({}),
            affected_workspace_ids: vec![],
            budget_impact_json: json!({}),
            reason_evidence_json: json!({}),
            base_revision: after_rb.profile.revision,
        })
        .await
        .unwrap();
    assert!(suppressed.is_none());

    // 4. PUT automation-settings rejects mandatory-L2 downgrade with 400 and persists valid values.
    let mut bad_overrides = BTreeMap::new();
    bad_overrides.insert(
        "P0_INVARIANTS".to_string(),
        AutonomyLevel::L1AutoVerifiedRollbackable,
    );
    let bad_set = client
        .put(format!(
            "{base_url}/api/v1/governance-knowledge/automation-settings"
        ))
        .header("Authorization", &auth)
        .json(&UpdateAutomationPolicySettingsRequest {
            kind_autonomy_overrides: bad_overrides,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_set.status(), reqwest::StatusCode::BAD_REQUEST);

    let ok_set_resp = client
        .put(format!(
            "{base_url}/api/v1/governance-knowledge/automation-settings"
        ))
        .header("Authorization", &auth)
        .json(&UpdateAutomationPolicySettingsRequest {
            per_binding_max_bytes: Some(262_144),
            cold_binding_zero_hit_turns: Some(20),
            freshness_barrier_failure_policy: Some(
                FreshnessBarrierFailurePolicy::BlockOnRequiredGov,
            ),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(ok_set_resp.status(), reqwest::StatusCode::OK);
    let ok_set: AutomationPolicySettings = ok_set_resp.json().await.unwrap();
    assert_eq!(ok_set.per_binding_max_bytes, 262_144);
    assert_eq!(ok_set.cold_binding_zero_hit_turns, 20);
    assert_eq!(
        ok_set.freshness_barrier_failure_policy,
        FreshnessBarrierFailurePolicy::BlockOnRequiredGov
    );

    // 5. Origin pack Fail-Closed pause emits deduped PENDING SharedPackAutoRefreshBlocked (L2).
    let pack = repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "v221-blocked-pack".into(),
            name: "Blocked Origin Pack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "guide.md".into(),
                title: "Guide".into(),
                content_markdown: "# Guide".into(),
            }],
            origin_metadata: None,
            auto_attach_rules: None,
        })
        .await
        .unwrap();
    taskflow_control_mods::proposals::emit_pack_auto_refresh_blocked_proposal(
        &repo,
        &pack,
        "secret redaction hit (1)",
        vec![],
    )
    .await;
    taskflow_control_mods::proposals::emit_pack_auto_refresh_blocked_proposal(
        &repo,
        &pack,
        "secret redaction hit (2)",
        vec![],
    )
    .await;

    let list_resp: ListProposalsResponse = client
        .get(format!(
            "{base_url}/api/v1/governance-knowledge/proposals?status=PENDING&kind=SHARED_PACK_AUTO_REFRESH_BLOCKED"
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list_resp.total, 1);
    assert_eq!(
        list_resp.proposals[0].autonomy_level,
        AutonomyLevel::L2HumanApprovalRequired
    );
    assert!(
        list_resp.proposals[0]
            .summary
            .contains("secret redaction hit (2)")
    );
    assert_eq!(list_resp.summary.pending_l2, 1);

    drop(repo);
    handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn rcy_055e_f03_f04_f05_f08_f10_regressions() {
    use taskflow_proto::{
        CreateNodeRequest, CreateWorkspaceRequest, GitRepoSource, GovernanceGuardRule,
        GovernanceVersionMode, GuardCwdScope, GuardEnforcementMode, HostInfo,
        MigrateWorkspaceRequest, MigrationMode, OriginSyncMode, PutWorkspaceFileContentRequest,
        SharedContextBindingSource, SharedPackOriginMetadata, SharedVersionMode,
        SubmitWorkspaceTurnRequest, WorkspaceGovernanceBindingInput,
        WorkspaceSharedContextBindingInput, WorkspaceStatus,
    };

    let tmp = TempDir::new().unwrap();
    let admin = "v221-rcy-admin-token";
    let (handle, base_url) = start_control(tmp.path(), admin).await;
    let client = no_proxy_client();
    let auth = format!("Bearer {admin}");
    let db_url = format!("sqlite://{}", toml_path(&tmp.path().join("control.db")));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // --- F-03: concurrent apply + reject on the same PENDING proposal ---
    let prof_f03: GovernanceProfile = client
        .post(format!("{base_url}/api/v1/governance/profiles"))
        .header("Authorization", &auth)
        .json(&CreateGovernanceProfileRequest {
            slug: "rcy-f03-prof".into(),
            name: "RCY F03 Profile".into(),
            category: GovernanceProfileCategory::Core,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Rule 1".into()],
                ..Default::default()
            },
            auto_attach_rules: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let (prop_f03, _) = repo
        .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
            fingerprint: "rcy-f03-race-fp".into(),
            kind: GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd,
            autonomy_level: AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::GovernanceProfile,
            target_id: prof_f03.profile_id.clone(),
            title: "Race rule add".into(),
            summary: "concurrent apply vs reject".into(),
            diff_json: json!({
                "section": "charter_rules",
                "item": "Rule 2 from race"
            }),
            affected_workspace_ids: vec![],
            budget_impact_json: json!({}),
            reason_evidence_json: json!({}),
            base_revision: prof_f03.revision,
        })
        .await
        .unwrap()
        .unwrap();

    let (r_apply, r_reject) = tokio::join!(
        client
            .post(format!(
                "{base_url}/api/v1/governance-knowledge/proposals/{}/apply",
                prop_f03.proposal_id
            ))
            .header("Authorization", &auth)
            .json(&ApplyProposalRequest {
                replace_target_index: None,
            })
            .send(),
        client
            .post(format!(
                "{base_url}/api/v1/governance-knowledge/proposals/{}/reject",
                prop_f03.proposal_id
            ))
            .header("Authorization", &auth)
            .json(&RejectProposalRequest {
                cooldown_hours: Some(1),
                reason: Some("race reject".into()),
            })
            .send()
    );
    let sa = r_apply.unwrap().status();
    let sr = r_reject.unwrap().status();
    assert!(
        (sa == reqwest::StatusCode::OK && sr == reqwest::StatusCode::CONFLICT)
            || (sr == reqwest::StatusCode::OK && sa == reqwest::StatusCode::CONFLICT),
        "expected one 200 and one 409 for apply vs reject race, got apply={sa}, reject={sr}"
    );
    let prop_after = repo
        .get_governance_knowledge_proposal(&prop_f03.proposal_id)
        .await
        .unwrap()
        .unwrap();
    let prof_after = repo
        .get_governance_profile_detail(&prof_f03.profile_id)
        .await
        .unwrap()
        .unwrap()
        .profile;
    if sa == reqwest::StatusCode::OK {
        assert_eq!(prop_after.status, ProposalStatus::ApprovedApplied);
        assert!(
            prof_after
                .spec
                .charter_rules
                .iter()
                .any(|r| r == "Rule 2 from race")
        );
    } else {
        assert_eq!(prop_after.status, ProposalStatus::Rejected);
        assert!(
            !prof_after
                .spec
                .charter_rules
                .iter()
                .any(|r| r == "Rule 2 from race")
        );
    }

    // --- F-08: referenced CREATED_KNOWLEDGE_PACK rollback -> 409, stays APPROVED_APPLIED ---
    let create_req = CreateSharedKnowledgePackRequest {
        slug: "rcy-f08-promoted".into(),
        name: "RCY F08 Promoted".into(),
        owner_group: Some("core".into()),
        tags: vec![],
        description: String::new(),
        visibility: KnowledgeVisibility::AllWorkspaces,
        allowed_workspace_ids: vec![],
        entries: vec![SharedKnowledgeEntryInput {
            path: "spec.md".into(),
            title: "Spec".into(),
            content_markdown: "# Spec".into(),
        }],
        origin_metadata: None,
        auto_attach_rules: None,
    };
    let (prop_f08, _) = repo
        .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
            fingerprint: "rcy-f08-promote-fp".into(),
            kind: GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport,
            autonomy_level: AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::KnowledgePack,
            target_id: "new".into(),
            title: "Promote pack".into(),
            summary: "promote test".into(),
            diff_json: json!({ "create_request": create_req }),
            affected_workspace_ids: vec![],
            budget_impact_json: json!({}),
            reason_evidence_json: json!({}),
            base_revision: 0,
        })
        .await
        .unwrap()
        .unwrap();
    let app_f08 = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/apply",
            prop_f08.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(app_f08.status(), reqwest::StatusCode::OK);
    let created_pack = repo
        .list_shared_knowledge_packs(None, None)
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.slug == "rcy-f08-promoted")
        .unwrap();
    repo.create_workspace(
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-F08-CONS".into()),
            name: "F08 Consumer".into(),
            work_dir: None,
            owner_group: "core".into(),
            common_goal: "test".into(),
            retention_policy: Default::default(),
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: Default::default(),
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            process_data_store: None,
            seed_files: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            auto_review_override: None,
            context_manifest: None,
            governance_bindings: vec![],
            resource_bindings: vec![],
        },
        None,
    )
    .await
    .unwrap();
    repo.replace_workspace_shared_context_bindings(
        "WS-F08-CONS",
        &[WorkspaceSharedContextBindingInput {
            alias: "promo".into(),
            source: SharedContextBindingSource::KnowledgePack {
                pack_id: created_pack.pack_id.clone(),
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
    let rb_f08 = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/rollback",
            prop_f08.proposal_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(rb_f08.status(), reqwest::StatusCode::CONFLICT);
    let prop_f08_after = repo
        .get_governance_knowledge_proposal(&prop_f08.proposal_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prop_f08_after.status, ProposalStatus::ApprovedApplied);

    // --- F-05: BlockOnRequiredGov on IDLE workspace rejects turn (409) with zero orphan TaskItem ---
    let prof_req = repo
        .create_governance_profile(CreateGovernanceProfileRequest {
            slug: "rcy-f05-req".into(),
            name: "RCY F05 Required".into(),
            category: GovernanceProfileCategory::Core,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            enabled: true,
            spec: GovernanceProfileSpec {
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "g-req".into(),
                    name: "Req Check".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: GuardCwdScope::Workspace,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "cargo check".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                ..Default::default()
            },
            auto_attach_rules: None,
        })
        .await
        .unwrap();
    repo.update_automation_policy_settings(&UpdateAutomationPolicySettingsRequest {
        freshness_barrier_failure_policy: Some(FreshnessBarrierFailurePolicy::BlockOnRequiredGov),
        ..Default::default()
    })
    .await
    .unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-f05-off".into()),
        name: "Offline Node".into(),
        endpoint: "tunnel://node-f05-off".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50_000,
        disk_used_mb: 1_000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let mock_tunnel_task = {
        use futures_util::{SinkExt, StreamExt};
        use taskflow_proto::{
            TUNNEL_INITIAL_STREAM_WINDOW, TUNNEL_PROTOCOL_VERSION, TunnelFrame,
            decode_tunnel_frame, encode_tunnel_frame,
        };
        use tokio_tungstenite::{connect_async, tungstenite::Message as WsMsg};

        let ws_url = format!(
            "{}/internal/v1/nodes/node-f05-off/tunnel",
            base_url.replacen("http://", "ws://", 1)
        );
        let mut ws_req =
            tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
                ws_url.as_str(),
            )
            .unwrap();
        ws_req.headers_mut().insert(
            "X-TaskFlow-Cluster-Token",
            axum::http::HeaderValue::from_static("v221-cluster-token"),
        );
        let (mut mock_ws, _) = connect_async(ws_req).await.unwrap();
        let hello = encode_tunnel_frame(&TunnelFrame::Hello {
            node_id: "node-f05-off".into(),
            protocol_version: TUNNEL_PROTOCOL_VERSION,
            agent_version: "0.2.0-test".into(),
            control_base_url: None,
            max_concurrent_streams: 16,
            initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
        })
        .unwrap();
        mock_ws.send(WsMsg::Binary(hello.into())).await.unwrap();
        let _ack = mock_ws.next().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        tokio::spawn(async move {
            while let Some(Ok(WsMsg::Binary(bytes))) = mock_ws.next().await {
                if let Ok(TunnelFrame::OpenStream { stream_id, .. }) = decode_tunnel_frame(&bytes) {
                    let resp = encode_tunnel_frame(&TunnelFrame::RespHead {
                        stream_id,
                        status: 503,
                        headers: vec![],
                        end_stream: true,
                    })
                    .unwrap();
                    let _ = mock_ws.send(WsMsg::Binary(resp.into())).await;
                }
            }
        })
    };
    let (ws_f05, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some("WS-F05-IDLE".into()),
                name: "F05 Idle".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "test".into(),
                retention_policy: Default::default(),
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: Default::default(),
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                process_data_store: None,
                seed_files: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                auto_review_override: None,
                context_manifest: None,
                governance_bindings: vec![WorkspaceGovernanceBindingInput {
                    profile_id: prof_req.profile_id.clone(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 0,
                }],
                resource_bindings: vec![],
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws_f05.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-f05-off".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "assign".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &ws_f05.workspace_id,
        &ord.order_id,
        Some("node-f05-off"),
        WorkspaceStatus::Idle,
    )
    .await
    .unwrap();
    let (gov_rev, _) = repo
        .get_workspace_governance_sync_revisions(&ws_f05.workspace_id)
        .await
        .unwrap();
    repo.mark_workspace_governance_synced(&ws_f05.workspace_id, gov_rev + 1)
        .await
        .unwrap();

    let turn_resp = client
        .post(format!("{base_url}/api/v1/workspaces/WS-F05-IDLE/turns"))
        .header("Authorization", &auth)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "hello".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    let turn_status = turn_resp.status();
    let turn_body = turn_resp.text().await.unwrap_or_default();
    assert_eq!(
        turn_status,
        reqwest::StatusCode::CONFLICT,
        "expected 409 Conflict from freshness barrier, got {turn_status}: {turn_body}"
    );
    let items_after = repo.list_workspace_items("WS-F05-IDLE").await.unwrap();
    assert!(
        items_after.is_empty(),
        "expected zero orphan TaskItems after freshness block, got {}",
        items_after.len()
    );

    // --- F-04: queued-turn promote on the same drifted IDLE workspace defers cleanly without spinning or orphan TaskItems ---
    let (qt_f04, qt_created) = repo
        .enqueue_workspace_queued_turn(
            "WS-F05-IDLE",
            taskflow_storage::EnqueueWorkspaceQueuedTurnInput {
                session_key: "main".into(),
                agent_profile: "codex".into(),
                permission_mode: taskflow_proto::AcpPermissionMode::default(),
                prompt: "queued f04".into(),
                model: None,
                thought_level: None,
                target_node_id: None,
                attachments: vec![],
                idempotency_key: None,
                urgent: false,
            },
        )
        .await
        .unwrap();
    assert!(qt_created);
    let promote_resp = client
        .post(format!(
            "{base_url}/api/v1/workspaces/WS-F05-IDLE/queued-turns/{}/promote",
            qt_f04.queue_id
        ))
        .header("Authorization", &auth)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(promote_resp.status(), reqwest::StatusCode::OK);
    let promoted: taskflow_proto::PromoteWorkspaceQueuedTurnResponse =
        promote_resp.json().await.unwrap();
    assert_ne!(
        promoted.action, "PROMOTED_AND_DISPATCHED",
        "expected queued turn to stay deferred, got {promoted:?}"
    );
    let remaining_q = repo
        .list_workspace_queued_turns("WS-F05-IDLE")
        .await
        .unwrap();
    assert_eq!(remaining_q.len(), 1);
    assert_eq!(remaining_q[0].queue_id, qt_f04.queue_id);
    assert_eq!(
        remaining_q[0].status,
        taskflow_proto::WorkspaceQueuedTurnStatus::Queued
    );
    assert!(
        remaining_q[0]
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("pre-turn freshness barrier blocked")),
        "expected freshness block reason on queued turn, got {:?}",
        remaining_q[0].last_error
    );
    let items_after_f04 = repo.list_workspace_items("WS-F05-IDLE").await.unwrap();
    assert!(
        items_after_f04.is_empty(),
        "expected zero orphan TaskItems after queued-turn freshness block, got {}",
        items_after_f04.len()
    );
    mock_tunnel_task.abort();

    // --- F-10: real BuiltinGit origin pack secret blocks dry-run/apply (400); fix refreshes & rolls back ---
    let ws_orig_resp = client
        .post(format!("{base_url}/api/v1/workspaces"))
        .header("Authorization", &auth)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-F10-ORIG".into()),
            name: "F10 Origin".into(),
            work_dir: None,
            owner_group: "core".into(),
            common_goal: "origin".into(),
            retention_policy: Default::default(),
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: Default::default(),
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            process_data_store: None,
            seed_files: vec![taskflow_proto::WorkspaceSeedFile {
                path: "docs/guide.md".into(),
                content: "# Guide\nv1".into(),
            }],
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
    assert_eq!(ws_orig_resp.status(), reqwest::StatusCode::CREATED);

    let orig_pack = repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "rcy-f10-origin-pack".into(),
            name: "RCY F10 Origin Pack".into(),
            owner_group: Some("core".into()),
            tags: vec![],
            description: String::new(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "docs/guide.md".into(),
                title: "Guide".into(),
                content_markdown: "# Guide\nv1".into(),
            }],
            origin_metadata: Some(SharedPackOriginMetadata {
                origin_workspace_id: "WS-F10-ORIG".into(),
                origin_rel_paths: vec!["docs/guide.md".into()],
                origin_content_digest: "old-digest".into(),
                synced_at: "2026-12-29T00:00:00Z".into(),
                sync_mode: OriginSyncMode::AutoOnCommit,
                last_auto_sync_error: None,
                auto_sync_paused: false,
            }),
            auto_attach_rules: None,
        })
        .await
        .unwrap();

    let secret = repo.derive_orchestrator_token("WS-F10-ORIG");
    let put_sec = client
        .put(format!(
            "{base_url}/api/v1/workspaces/WS-F10-ORIG/files/content"
        ))
        .header("Authorization", &auth)
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/guide.md".into(),
            content: format!("# Guide\nv2 secret={secret}"),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("inject secret".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(put_sec.status(), reqwest::StatusCode::OK);

    // Wait briefly if upstream commit hook runs asynchronously.
    let mut blocked_prop = None;
    for _ in 0..30 {
        let listed = repo
            .list_governance_knowledge_proposals(
                Some(ProposalStatus::Pending),
                Some(GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked),
                Some(&orig_pack.pack_id),
                None,
                5,
                0,
            )
            .await
            .unwrap();
        if let Some(p) = listed.proposals.into_iter().next() {
            blocked_prop = Some(p);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let blocked_prop = blocked_prop.expect("expected SharedPackAutoRefreshBlocked proposal");

    let dr_sec: ProposalDryRunResult = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/dry-run",
            blocked_prop.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!dr_sec.ok);
    assert!(dr_sec.redaction_hits >= 1);

    let apply_sec = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/apply",
            blocked_prop.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(apply_sec.status(), reqwest::StatusCode::BAD_REQUEST);

    // Commit clean v2 fix.
    let put_clean = client
        .put(format!(
            "{base_url}/api/v1/workspaces/WS-F10-ORIG/files/content"
        ))
        .header("Authorization", &auth)
        .json(&PutWorkspaceFileContentRequest {
            path: "docs/guide.md".into(),
            content: "# Guide\nv2 clean".into(),
            base_sha256: None,
            base_commit_sha: None,
            message: Some("clean fix".into()),
            auto_dispatch: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(put_clean.status(), reqwest::StatusCode::OK);

    let dr_clean: ProposalDryRunResult = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/dry-run",
            blocked_prop.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(dr_clean.ok, "expected clean dry-run ok, got {dr_clean:?}");

    let apply_clean = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/apply",
            blocked_prop.proposal_id
        ))
        .header("Authorization", &auth)
        .json(&ApplyProposalRequest {
            replace_target_index: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(apply_clean.status(), reqwest::StatusCode::OK);

    let refreshed_pack = repo
        .get_shared_knowledge_pack(&orig_pack.pack_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        refreshed_pack.entries[0].content_markdown,
        "# Guide\nv2 clean"
    );
    assert_ne!(
        refreshed_pack
            .origin_metadata
            .as_ref()
            .unwrap()
            .origin_content_digest,
        "old-digest"
    );
    assert!(
        !refreshed_pack
            .origin_metadata
            .as_ref()
            .unwrap()
            .auto_sync_paused
    );

    let rb_f10 = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/rollback",
            blocked_prop.proposal_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(rb_f10.status(), reqwest::StatusCode::OK);
    let restored_pack = repo
        .get_shared_knowledge_pack(&orig_pack.pack_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored_pack.entries[0].content_markdown, "# Guide\nv1");
    assert!(
        restored_pack
            .origin_metadata
            .as_ref()
            .unwrap()
            .auto_sync_paused
    );

    drop(repo);
    handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn v221_auto_attach_create_patch_origin_default_and_freshness_warning_e2e() {
    use taskflow_proto::{
        AutoAttachRules, CreateWorkspaceRequest, DataRepoConfig, DataRepoSyncPolicy,
        DataStoreLayoutMode, GitRepoSource, GovernanceGuardRule, GuardCwdScope,
        GuardEnforcementMode, OriginSyncMode, PatchWorkspaceRequest, ProcessDataStoreConfig,
        SharedKnowledgePack, WorkspaceSeedFile,
    };

    let tmp = TempDir::new().unwrap();
    let admin = "v221-gap-admin-token";
    let (handle, base_url) = start_control(tmp.path(), admin).await;
    let client = no_proxy_client();
    let auth = format!("Bearer {admin}");
    let db_url = format!("sqlite://{}", toml_path(&tmp.path().join("control.db")));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // 1. origin_default_sync_mode = AUTO_ON_COMMIT applies when POST omits sync_mode; explicit MANUAL wins.
    let set_resp = client
        .put(format!(
            "{base_url}/api/v1/governance-knowledge/automation-settings"
        ))
        .header("Authorization", &auth)
        .json(&UpdateAutomationPolicySettingsRequest {
            origin_default_sync_mode: Some(OriginSyncMode::AutoOnCommit),
            auto_bind_autonomy_level: Some(AutonomyLevel::L2HumanApprovalRequired),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(set_resp.status(), reqwest::StatusCode::OK);

    let orig_ws_resp = client
        .post(format!("{base_url}/api/v1/workspaces"))
        .header("Authorization", &auth)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-DEF-ORIG".into()),
            name: "Origin Default".into(),
            work_dir: None,
            owner_group: "core".into(),
            common_goal: "origin".into(),
            retention_policy: Default::default(),
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: Default::default(),
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            process_data_store: None,
            seed_files: vec![WorkspaceSeedFile {
                path: "docs/a.md".into(),
                content: "# A".into(),
            }],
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
    assert_eq!(orig_ws_resp.status(), reqwest::StatusCode::CREATED);

    let pack_default_resp = client
        .post(format!("{base_url}/api/v1/shared-knowledge/packs"))
        .header("Authorization", &auth)
        .json(&json!({
            "slug": "default-sync-mode-pack",
            "name": "Default Sync Pack",
            "owner_group": "core",
            "visibility": "ALL_WORKSPACES",
            "entries": [{ "path": "docs/a.md", "title": "A", "content_markdown": "# A" }],
            "origin_metadata": {
                "origin_workspace_id": "WS-DEF-ORIG",
                "origin_rel_paths": ["docs/a.md"],
                "origin_content_digest": "",
                "synced_at": ""
            }
        }))
        .send()
        .await
        .unwrap();
    let pd_st = pack_default_resp.status();
    let pd_txt = pack_default_resp.text().await.unwrap();
    assert_eq!(
        pd_st,
        reqwest::StatusCode::CREATED,
        "pack_default failed: {pd_txt}"
    );
    let pack_default: SharedKnowledgePack = serde_json::from_str(&pd_txt).unwrap();
    assert_eq!(
        pack_default.origin_metadata.as_ref().unwrap().sync_mode,
        OriginSyncMode::AutoOnCommit
    );

    let pack_manual_resp = client
        .post(format!("{base_url}/api/v1/shared-knowledge/packs"))
        .header("Authorization", &auth)
        .json(&json!({
            "slug": "explicit-manual-pack",
            "name": "Explicit Manual Pack",
            "owner_group": "core",
            "visibility": "ALL_WORKSPACES",
            "entries": [{ "path": "docs/b.md", "title": "B", "content_markdown": "# B" }],
            "origin_metadata": {
                "origin_workspace_id": "WS-DEF-ORIG",
                "origin_rel_paths": ["docs/b.md"],
                "origin_content_digest": "",
                "synced_at": "",
                "sync_mode": "MANUAL"
            }
        }))
        .send()
        .await
        .unwrap();
    let pm_st = pack_manual_resp.status();
    let pm_txt = pack_manual_resp.text().await.unwrap();
    assert_eq!(
        pm_st,
        reqwest::StatusCode::CREATED,
        "pack_manual failed: {pm_txt}"
    );
    let pack_manual: SharedKnowledgePack = serde_json::from_str(&pm_txt).unwrap();
    assert_eq!(
        pack_manual.origin_metadata.as_ref().unwrap().sync_mode,
        OriginSyncMode::Manual
    );

    // 2. Create governance profile with auto_attach_rules (stack marker = Cargo.toml, REQUIRED clamped to ADVISORY under L1).
    let prof_aa = repo
        .create_governance_profile(CreateGovernanceProfileRequest {
            slug: "gap-aa-rust".into(),
            name: "Gap AA Rust".into(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            enabled: true,
            spec: GovernanceProfileSpec {
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "aa-fmt".into(),
                    name: "Fmt".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "cargo fmt --check".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: vec![],
                }],
                ..Default::default()
            },
            auto_attach_rules: Some(AutoAttachRules {
                enabled: true,
                owner_groups: vec!["core".into()],
                stack_markers: vec!["Cargo.toml".into()],
                repo_url_globs: vec!["github.com/muidea/gap-api".into()],
                default_enforcement: Some(GuardEnforcementMode::Required),
            }),
        })
        .await
        .unwrap();

    // Under L2 (default), creating a workspace with seed_files=[Cargo.toml] produces a PENDING GovAutoBindWorkspace proposal.
    let ws_l2_resp = client
        .post(format!("{base_url}/api/v1/workspaces"))
        .header("Authorization", &auth)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-AA-L2".into()),
            name: "AA L2".into(),
            work_dir: None,
            owner_group: "core".into(),
            common_goal: "l2".into(),
            retention_policy: Default::default(),
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: Default::default(),
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            process_data_store: None,
            seed_files: vec![WorkspaceSeedFile {
                path: "Cargo.toml".into(),
                content: "[package]\nname = \"demo\"\n".into(),
            }],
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
    assert_eq!(ws_l2_resp.status(), reqwest::StatusCode::CREATED);
    let l2_props = repo
        .list_governance_knowledge_proposals(
            Some(ProposalStatus::Pending),
            Some(GovernanceKnowledgeProposalKind::GovAutoBindWorkspace),
            Some("WS-AA-L2"),
            None,
            10,
            0,
        )
        .await
        .unwrap();
    assert_eq!(l2_props.total, 1);

    // Switch auto_bind_autonomy_level to L1; patch_workspace(pds_patched) auto-applies GovAutoBindWorkspace as AUTO_APPLIED (clamped ADVISORY) with rollback!
    let l1_set = client
        .put(format!(
            "{base_url}/api/v1/governance-knowledge/automation-settings"
        ))
        .header("Authorization", &auth)
        .json(&UpdateAutomationPolicySettingsRequest {
            auto_bind_autonomy_level: Some(AutonomyLevel::L1AutoVerifiedRollbackable),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(l1_set.status(), reqwest::StatusCode::OK);

    let ws_l1_resp = client
        .post(format!("{base_url}/api/v1/workspaces"))
        .header("Authorization", &auth)
        .json(&CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-AA-L1".into()),
            name: "AA L1".into(),
            work_dir: None,
            owner_group: "core".into(),
            common_goal: "l1".into(),
            retention_policy: Default::default(),
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: Default::default(),
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            process_data_store: None,
            seed_files: vec![],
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
    assert_eq!(ws_l1_resp.status(), reqwest::StatusCode::CREATED);

    let patch_resp = client
        .patch(format!("{base_url}/api/v1/workspaces/WS-AA-L1"))
        .header("Authorization", &auth)
        .json(&PatchWorkspaceRequest {
            process_data_store: Some(ProcessDataStoreConfig {
                enabled: true,
                layout_mode: DataStoreLayoutMode::MultiSubdir,
                repos: vec![DataRepoConfig {
                    repo_id: "gap-api".into(),
                    mount_path: "gap-api".into(),
                    git_repo_url: "https://github.com/muidea/gap-api.git".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    enabled: true,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(patch_resp.status(), reqwest::StatusCode::OK);

    let l1_props = repo
        .list_governance_knowledge_proposals(
            Some(ProposalStatus::AutoApplied),
            Some(GovernanceKnowledgeProposalKind::GovAutoBindWorkspace),
            Some("WS-AA-L1"),
            None,
            10,
            0,
        )
        .await
        .unwrap();
    assert_eq!(l1_props.total, 1);
    let gov_l1 = repo.get_workspace_governance("WS-AA-L1").await.unwrap();
    assert_eq!(gov_l1.bindings.len(), 1);
    assert_eq!(gov_l1.bindings[0].profile_id, prof_aa.profile_id);
    assert_eq!(
        gov_l1.bindings[0].guard_overrides[0].enforcement,
        Some(GuardEnforcementMode::Advisory)
    );
    assert_eq!(
        gov_l1.bindings[0].guard_overrides[0]
            .repo_selector
            .as_deref(),
        Some("gap-api")
    );

    let rb_l1 = client
        .post(format!(
            "{base_url}/api/v1/governance-knowledge/proposals/{}/rollback",
            l1_props.proposals[0].proposal_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(rb_l1.status(), reqwest::StatusCode::OK);
    let gov_after_rb = repo.get_workspace_governance("WS-AA-L1").await.unwrap();
    assert!(gov_after_rb.bindings.is_empty());

    // 3. Pre-Turn Freshness Barrier warning helper formats [Shared Sync Warning] cleanly.
    let merged =
        taskflow_control_mods::shared_context_sync::append_freshness_warnings_to_system_context(
            Some("[Subsessions] idle".into()),
            &[
                "gov_drifted=true (503)".into(),
                "shared_drifted=true".into(),
            ],
        )
        .unwrap();
    assert!(merged.contains(
        "[Subsessions] idle\n[Shared Sync Warning] gov_drifted=true (503); shared_drifted=true"
    ));

    drop(repo);
    handle
        .shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}
