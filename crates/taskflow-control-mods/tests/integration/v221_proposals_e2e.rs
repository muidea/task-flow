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
