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
    CommitReason, CommitWorkspaceStateRequest, CreateNodeRequest, CreateTaskItemRequest,
    CreateWorkTaskRequest, CreateWorkspaceRequest, ExecutionDriverMode, GitRepoSource,
    GuardEnforcementMode, GuardRunEvidence, GuardRunStatus, InteractionTimeoutPolicy,
    ListSelfInspectionRunsResponse, MigrateWorkspaceRequest, MigrationMode, MigrationPhase,
    SelfInspectionFindingStatus, SelfInspectionRunDetail, SelfInspectionSettings,
    SelfInspectionSummaryResponse, SelfInspectionTriggerKind, SessionMode, TaskItemStatus,
    TaskPriority, TriggerSelfInspectionRunResponse, TurnTelemetry, Workspace, WorkspaceStatus,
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

async fn start_legacy_control(
    root: &Path,
    admin_token: &str,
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
    // Intentionally omit any [modules.self-inspection] section to prove legacy control.toml compat.
    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-v220-e2e"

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
cluster_token = "cls-v220"

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = false
cluster_token = "cls-v220"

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
cluster_token = "cls-v220"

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
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v220-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v220-e2e");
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

async fn bind_ws_to_node(repo: &TaskFlowRepo, ws_id: &str) -> Workspace {
    let _ = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-v220".into()),
            name: "Node V220".into(),
            endpoint: "http://127.0.0.1:19998".into(),
            zone: "AZ-1".into(),
            capability_tags: vec![],
            max_slots: 16,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: None,
        })
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            ws_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-v220".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "e2e bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            ws_id,
            &order.order_id,
            Some("node-v220"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &order.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    ws
}

async fn seed_ws_with_item(repo: &TaskFlowRepo, name: &str) -> (Workspace, String, String) {
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: name.into(),
                owner_group: "default".into(),
                common_goal: format!("goal for {name}"),
                retention_policy: Default::default(),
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
            },
            None,
        )
        .await
        .unwrap();
    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "console".into(),
                goal_description: String::new(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                name: "main".into(),
                exec_type: "ACP_TURN".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "session_mode": SessionMode::MultiTurn,
                    "session_key": "main"
                })),
                exec_command: "hi".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                depends_on: vec![],
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    let ws = bind_ws_to_node(repo, &ws.workspace_id).await;
    (ws, task.task_id, item.item_id)
}

#[tokio::test]
async fn v220_self_inspection_phase1_e2e() {
    let tmp = TempDir::new().unwrap();
    let admin = "adm-v220";
    let (handle, base_url, db_url) = start_legacy_control(tmp.path(), admin).await;
    let client = no_proxy_client();
    let auth = format!("Bearer {admin}");

    // 1. Legacy control.toml automatically serves self-inspection routes.
    let settings: SelfInspectionSettings = client
        .get(format!("{base_url}/api/v1/self-inspection/settings"))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(settings.enabled);
    assert!(settings.last_watermark_at.is_none());

    // 2. Reject invalid auto_min_severity = P2.
    let bad_resp = client
        .put(format!("{base_url}/api/v1/self-inspection/settings"))
        .header("Authorization", &auth)
        .json(&json!({ "auto_min_severity": "P2" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resp.status().as_u16(), 400);

    // 3. Seed 2 workspaces with MultiTurn telemetry events triggering A/B/D rules.
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let (ws_a_obj, t_a, i_a) = seed_ws_with_item(&repo, "ws-alpha").await;
    let (ws_b_obj, t_b, i_b) = seed_ws_with_item(&repo, "ws-beta").await;
    let ws_a = ws_a_obj.workspace_id.clone();
    let ws_b = ws_b_obj.workspace_id.clone();
    let tok_a = ws_a_obj.instance_token.clone().unwrap_or_default();
    let tok_b = ws_b_obj.instance_token.clone().unwrap_or_default();
    let mut fp_clippy = "fp-clippy".to_string();
    for wid in [&ws_a, &ws_b] {
        let gov = repo
            .put_workspace_governance_bindings(
                wid,
                &[taskflow_proto::WorkspaceGovernanceBindingInput {
                    profile_id: "gov-rust-workspace".into(),
                    version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 0,
                }],
            )
            .await
            .unwrap();
        if let Some(r) = gov.effective_policy.and_then(|p| {
            p.guard_rules
                .into_iter()
                .find(|g| g.rule_id == "rust-clippy")
        }) {
            fp_clippy = r.spec_fingerprint();
        }
    }
    for rev in 1..=6i64 {
        let failed = rev >= 5;
        repo.commit_authoritative_state(
            &ws_a,
            CommitWorkspaceStateRequest {
                epoch: ws_a_obj.current_epoch,
                context_revision: ws_a_obj.context_revision + rev,
                instance_token: tok_a.clone(),
                git_branch: "master".into(),
                git_commit_sha: format!("{rev:040x}"),
                context_digest_sha256: format!("{rev:064x}"),
                trigger_task_id: Some(t_a.clone()),
                trigger_item_id: Some(i_a.clone()),
                active_item_cursor: json!({ "turn_count": rev }),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("N1".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(if failed {
                    TaskItemStatus::Failed
                } else {
                    TaskItemStatus::SessionIdle
                }),
                item_progress_pct: Some(100),
                structured_outcome: Some(
                    json!({ "status": if failed { "failed" } else { "idle" } }),
                ),
                guard_runs: vec![GuardRunEvidence {
                    rule_id: "rust-clippy".into(),
                    rule_name: "clippy".into(),
                    source_profile_slug: "rust".into(),
                    enforcement: GuardEnforcementMode::Required,
                    status: GuardRunStatus::SkippedNoMatch,
                    exit_code: Some(0),
                    duration_ms: 15,
                    matched_files: vec![],
                    repo_id: None,
                    output_tail_redacted: String::new(),
                    executed_at: chrono::Utc::now()
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    rule_fingerprint: Some(fp_clippy.clone()),
                    skip_reason: None,
                }],
                item_error: failed.then(|| "internal panic on WS-ALPHA:9000".into()),
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                data_repo_dirty_count: None,
                data_repos_state: vec![],
                runtime_seq: rev as u64,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                turn_telemetry: Some(TurnTelemetry {
                    reanchor_triggered: rev <= 3,
                    session_open_kind: if failed {
                        "fallback_session_new".into()
                    } else {
                        "reused_live".into()
                    },
                    t0_policy_folded_count: 10,
                    t1_matched_features_count: 0,
                    ..Default::default()
                }),
                diagnostic_snapshot: None,
                data_repo_export_snapshots: vec![],
            },
        )
        .await
        .unwrap();
    }
    for rev in 1..=3i64 {
        repo.commit_authoritative_state(
            &ws_b,
            CommitWorkspaceStateRequest {
                epoch: ws_b_obj.current_epoch,
                context_revision: ws_b_obj.context_revision + rev,
                instance_token: tok_b.clone(),
                git_branch: "master".into(),
                git_commit_sha: format!("{rev:040x}"),
                context_digest_sha256: format!("{rev:064x}"),
                trigger_task_id: Some(t_b.clone()),
                trigger_item_id: Some(i_b.clone()),
                active_item_cursor: json!({ "turn_count": rev }),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("N1".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Failed),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({ "status": "failed" })),
                guard_runs: vec![GuardRunEvidence {
                    rule_id: "rust-clippy".into(),
                    rule_name: "clippy".into(),
                    source_profile_slug: "rust".into(),
                    enforcement: GuardEnforcementMode::Required,
                    status: GuardRunStatus::SkippedNoMatch,
                    exit_code: Some(0),
                    duration_ms: 15,
                    matched_files: vec![],
                    repo_id: None,
                    output_tail_redacted: String::new(),
                    executed_at: chrono::Utc::now()
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    rule_fingerprint: Some(fp_clippy.clone()),
                    skip_reason: None,
                }],
                item_error: Some("internal panic on WS-BETA:9001".into()),
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                data_repo_dirty_count: None,
                data_repos_state: vec![],
                runtime_seq: rev as u64,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                turn_telemetry: Some(TurnTelemetry::default()),
                diagnostic_snapshot: None,
                data_repo_export_snapshots: vec![],
            },
        )
        .await
        .unwrap();
    }
    assert_eq!(
        repo.count_workspace_telemetry_events(&ws_a).await.unwrap(),
        6
    );
    assert_eq!(
        repo.count_workspace_telemetry_events(&ws_b).await.unwrap(),
        3
    );

    // 4. Trigger manual run -> 202, wait for completion, verify findings & no watermark advance.
    let trig: TriggerSelfInspectionRunResponse = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "SKIP", "window_hours": 24 }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut run_detail: Option<SelfInspectionRunDetail> = None;
    for _ in 0..50 {
        let d: SelfInspectionRunDetail = client
            .get(format!(
                "{base_url}/api/v1/self-inspection/runs/{}",
                trig.run_id
            ))
            .header("Authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status.is_terminal() {
            run_detail = Some(d);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let detail = run_detail.expect("manual run should finish");
    assert_eq!(detail.active_turns_count, 9);
    assert!(detail.stage1_health_score < 100);
    assert!(
        detail
            .findings
            .iter()
            .any(|f| f.code == "EXEC_HIGH_FAILURE_RATE")
    );
    assert!(
        detail
            .findings
            .iter()
            .any(|f| f.code == "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED")
    );
    assert!(
        detail
            .findings
            .iter()
            .any(|f| f.code == "PLATFORM_CROSS_WS_INTERNAL_ERROR")
    );

    let settings_after: SelfInspectionSettings = client
        .get(format!("{base_url}/api/v1/self-inspection/settings"))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        settings_after.last_watermark_at.is_none(),
        "MANUAL must never overwrite watermark"
    );

    // 5. Overlap check: second MANUAL run with window_to inside/equal doesn't inflate when window_to <= prev.
    let fp = detail
        .findings
        .iter()
        .find(|f| f.code == "EXEC_HIGH_FAILURE_RATE")
        .unwrap()
        .finding_fingerprint
        .clone();
    let score_before = detail.stage1_health_score;
    let patched: Value = client
        .patch(format!("{base_url}/api/v1/self-inspection/findings/{fp}"))
        .header("Authorization", &auth)
        .json(&json!({ "action": "SNOOZE", "snooze_days": 7, "note": "known" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched["status"], "SNOOZED");

    let summary_snoozed: SelfInspectionSummaryResponse = client
        .get(format!("{base_url}/api/v1/self-inspection/summary"))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        summary_snoozed.health_score.unwrap() > score_before,
        "snoozing an open finding must immediately raise summary health_score"
    );
    assert_eq!(
        summary_snoozed
            .latest_run
            .as_ref()
            .map(|r| r.stage1_health_score),
        summary_snoozed.health_score,
        "summary.latest_run.stage1_health_score must match live summary.health_score after SNOOZE"
    );
    let run_after_snooze: SelfInspectionRunDetail = client
        .get(format!(
            "{base_url}/api/v1/self-inspection/runs/{}",
            detail.run_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        Some(run_after_snooze.stage1_health_score),
        summary_snoozed.health_score,
        "run detail live health score must match summary after SNOOZE"
    );
    assert_eq!(
        run_after_snooze.stage1_metrics["health_score_breakdown"]["score"].as_i64(),
        Some(i64::from(run_after_snooze.stage1_health_score)),
        "run detail live breakdown score must match stage1_health_score after SNOOZE"
    );

    // 6. Create draft (TRIAGED + DONE + SELF_INSPECTION + dedup 409).
    let fp_draft = detail
        .findings
        .iter()
        .find(|f| f.code == "PLATFORM_CROSS_WS_INTERNAL_ERROR")
        .unwrap()
        .finding_fingerprint
        .clone();
    let draft_resp: Value = client
        .post(format!(
            "{base_url}/api/v1/self-inspection/findings/{fp_draft}/create-draft"
        ))
        .header("Authorization", &auth)
        .json(&json!({ "workspace_id": ws_a }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(draft_resp["source"], "SELF_INSPECTION");
    assert_eq!(draft_resp["status"], "TRIAGED");
    assert_eq!(draft_resp["triage_provider"], "SELF_INSPECTION");
    let created_draft_id = draft_resp["draft_id"].as_str().unwrap();
    let draft_detail: Value = client
        .get(format!("{base_url}/api/v1/drafts/{created_draft_id}"))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(draft_detail["triage_provider"], "SELF_INSPECTION");
    let run_after_draft: SelfInspectionRunDetail = client
        .get(format!(
            "{base_url}/api/v1/self-inspection/runs/{}",
            detail.run_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let f_after_draft = run_after_draft
        .findings
        .iter()
        .find(|f| f.finding_fingerprint == fp_draft)
        .unwrap();
    assert_eq!(
        f_after_draft.status,
        SelfInspectionFindingStatus::DraftCreated
    );
    assert_eq!(
        f_after_draft.linked_draft_id.as_deref(),
        Some(created_draft_id)
    );
    let summary_after_draft: SelfInspectionSummaryResponse = client
        .get(format!("{base_url}/api/v1/self-inspection/summary"))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        summary_after_draft.auto_drafts_created_24h, 0,
        "manual create-draft must NOT increment auto_drafts_created_24h quota counter"
    );
    assert_eq!(
        summary_after_draft.in_progress_findings_total, 1,
        "manual create-draft must move finding into in_progress_findings_total"
    );
    assert_eq!(
        summary_after_draft.action_required_findings_total
            + summary_after_draft.in_progress_findings_total,
        summary_after_draft.open_findings_total,
        "action_required + in_progress must equal open_findings_total"
    );
    let bad_triage_status = client
        .put(format!("{base_url}/api/v1/drafts/triage-settings"))
        .header("Authorization", &auth)
        .json(&json!({ "mode": "SELF_INSPECTION" }))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(bad_triage_status.as_u16(), 400);
    let dup_draft_status = client
        .post(format!(
            "{base_url}/api/v1/self-inspection/findings/{fp_draft}/create-draft"
        ))
        .header("Authorization", &auth)
        .json(&json!({ "workspace_id": ws_a }))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(dup_draft_status.as_u16(), 409);

    // 6b. Control-plane-only finding rejects default create-draft with 400 and allows force=true.
    let fp_ctrl_only = "fp-ctrl-manifest-only";
    let mut ctrl_finding = vec![taskflow_proto::SelfInspectionFinding {
        finding_fingerprint: fp_ctrl_only.into(),
        dimension: taskflow_proto::SelfInspectionDimension::Governance,
        code: "CONTEXT_MANIFEST_UNINITIALIZED_OR_STALE".into(),
        severity: taskflow_proto::SelfInspectionSeverity::P2,
        status: taskflow_proto::SelfInspectionFindingStatus::Open,
        title: "manifest missing".into(),
        summary: "feature_context_map=0".into(),
        affected_workspace_ids: vec![ws_a.clone()],
        occurrences: 5,
        occurrence_count: 5,
        recommended_action: Some("OPEN_CONTEXT_REFRESH".into()),
        evidence: json!({}),
        classification: None,
        confidence: None,
        evidence_refs: vec![],
        snoozed_until: None,
        note: None,
        linked_draft_id: None,
        linked_todo_id: None,
        reopened_from_draft_id: None,
    }];
    repo.reconcile_self_inspection_finding_states_after_run(
        &detail.run_id,
        SelfInspectionTriggerKind::Manual,
        "2026-12-27T00:30:00.000Z",
        std::slice::from_ref(&ws_a),
        &mut ctrl_finding,
    )
    .await
    .unwrap();
    let blocked_status = client
        .post(format!(
            "{base_url}/api/v1/self-inspection/findings/{fp_ctrl_only}/create-draft"
        ))
        .header("Authorization", &auth)
        .json(&json!({ "workspace_id": ws_a }))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(blocked_status.as_u16(), 400);
    let forced_status = client
        .post(format!(
            "{base_url}/api/v1/self-inspection/findings/{fp_ctrl_only}/create-draft"
        ))
        .header("Authorization", &auth)
        .json(&json!({ "workspace_id": ws_a, "force": true }))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(forced_status.as_u16(), 201);

    // 7. Create todo (MANUAL_FOLLOWUP + SELF_INSPECTION) and confirm user turn on `main` does NOT auto-resolve it.
    let fp_todo = detail
        .findings
        .iter()
        .find(|f| f.code == "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED")
        .unwrap()
        .finding_fingerprint
        .clone();
    let todo_resp: Value = client
        .post(format!(
            "{base_url}/api/v1/self-inspection/findings/{fp_todo}/create-todo"
        ))
        .header("Authorization", &auth)
        .json(&json!({ "workspace_id": ws_a }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(todo_resp["kind"], "MANUAL_FOLLOWUP");
    assert_eq!(todo_resp["created_by"], "SELF_INSPECTION");
    let todo_id = todo_resp["todo_id"].as_str().unwrap().to_string();
    let future_ts = (chrono::Utc::now() + chrono::Duration::minutes(5))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let resolved_by_chat = repo
        .auto_resolve_session_soft_todos_on_user_turn(&ws_a, "main", &future_ts)
        .await
        .unwrap();
    assert!(
        !resolved_by_chat.contains(&todo_id),
        "ManualFollowup self-inspection todo must NOT be auto-resolved by user chat"
    );

    // 8. K=2 consecutive clean SCHEDULED runs auto-resolve OPEN finding and cascade close its todo.
    let r2 = repo
        .create_self_inspection_run(
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T01:00:00.000Z",
            "2026-12-27T02:00:00.000Z",
            detail.stage2_mode,
        )
        .await
        .unwrap();
    let o1 = repo
        .reconcile_self_inspection_finding_states_after_run(
            &r2.run_id,
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T02:00:00.000Z",
            &[ws_a.clone(), ws_b.clone()],
            &mut [],
        )
        .await
        .unwrap();
    assert!(o1.resolved_fingerprints.is_empty());
    let r3 = repo
        .create_self_inspection_run(
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T02:00:00.000Z",
            "2026-12-27T03:00:00.000Z",
            detail.stage2_mode,
        )
        .await
        .unwrap();
    let o2 = repo
        .reconcile_self_inspection_finding_states_after_run(
            &r3.run_id,
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T03:00:00.000Z",
            &[ws_a.clone(), ws_b.clone()],
            &mut [],
        )
        .await
        .unwrap();
    assert!(o2.resolved_fingerprints.contains(&fp_todo));
    assert!(o2.cascade_closed_todo_ids.contains(&todo_id));
    let st_after = repo
        .get_self_inspection_finding_state(&fp_todo)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(st_after.status, SelfInspectionFindingStatus::Resolved);

    // Confirm runs listing works.
    let runs_list: ListSelfInspectionRunsResponse = client
        .get(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(runs_list.total >= 3);

    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn v220_phase3_stage2_deferred_busy_releases_lock_and_allows_manual_run() {
    let dir = TempDir::new().unwrap();
    let token = "tok-v220-p3";
    let auth = format!("Bearer {token}");
    let (handle, base_url, db_url) = start_legacy_control(dir.path(), token).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let (ws_a, _task_a, _item_a) = seed_ws_with_item(&repo, "Self-Dev").await;
    // ws_a is ACTIVE on offline node -> Stage 2b READONLY_ACP_ON_SELF_WS must DEFER_BUSY.
    let put_resp = client
        .put(format!("{base_url}/api/v1/self-inspection/settings"))
        .header("Authorization", &auth)
        .json(&json!({
            "stage2_mode": "READONLY_ACP_ON_SELF_WS",
            "self_dev_workspace_id": ws_a.workspace_id,
            "idle_quiet_mins": 15,
            "auto_action_mode": "SUGGEST_ONLY"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status(), 200);

    // 1. Trigger FORCE Stage 2b run -> enters PARTIAL_STAGE1_ONLY + DEFERRED_BUSY and sets pending slot.
    let trig1 = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "FORCE", "window_hours": 6 }))
        .send()
        .await
        .unwrap();
    assert_eq!(trig1.status(), 202);
    let trig1_body: TriggerSelfInspectionRunResponse = trig1.json().await.unwrap();

    let mut run1: Option<SelfInspectionRunDetail> = None;
    for _ in 0..40 {
        let d: SelfInspectionRunDetail = client
            .get(format!(
                "{base_url}/api/v1/self-inspection/runs/{}",
                trig1_body.run_id
            ))
            .header("Authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status.is_terminal() {
            run1 = Some(d);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let run1 = run1.expect("first run must terminate quickly on DEFERRED_BUSY");
    assert_eq!(
        run1.status,
        taskflow_proto::SelfInspectionRunStatus::PartialStage1Only
    );
    assert_eq!(
        run1.stage2_status,
        taskflow_proto::SelfInspectionStage2Status::DeferredBusy
    );
    let summary: SelfInspectionSummaryResponse = client
        .get(format!("{base_url}/api/v1/self-inspection/summary"))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        summary.pending_stage2_run_id.as_deref(),
        Some(run1.run_id.as_str())
    );
    assert!(
        !summary.is_running,
        "run lock must be released on DEFERRED_BUSY"
    );

    // 2. Manual trigger while pending_stage2_run_id is waiting succeeds with 202 (no 409!).
    let trig2 = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "SKIP", "window_hours": 6 }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        trig2.status(),
        202,
        "DEFERRED_BUSY must not block subsequent manual runs with 409"
    );

    // 3. A newer SCHEDULED run on the still-busy node supersedes run1 (DEFERRED_BUSY -> SUPERSEDED).
    let settings_now = repo.get_or_init_self_inspection_settings().await.unwrap();
    let run_sup = repo
        .create_self_inspection_run(
            SelfInspectionTriggerKind::Scheduled,
            "2026-12-27T01:00:00.000Z",
            "2026-12-27T07:00:00.000Z",
            settings_now.stage2_mode,
        )
        .await
        .unwrap();
    assert!(
        repo.mark_self_inspection_run_stage2_superseded(
            &run1.run_id,
            taskflow_proto::SelfInspectionStage2Status::Superseded,
            Some("已被新周期定时自检覆盖。"),
        )
        .await
        .unwrap()
    );
    repo.set_pending_stage2_run_id(Some(&run_sup.run_id))
        .await
        .unwrap();
    let run1_after: SelfInspectionRunDetail = client
        .get(format!(
            "{base_url}/api/v1/self-inspection/runs/{}",
            run1.run_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        run1_after.stage2_status,
        taskflow_proto::SelfInspectionStage2Status::Superseded
    );

    // 4. Cancel pending run clears pending_stage2_run_id.
    let cancel_resp = client
        .post(format!(
            "{base_url}/api/v1/self-inspection/runs/{}/cancel",
            run_sup.run_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_resp.status(), 200);
    let summary2: SelfInspectionSummaryResponse = client
        .get(format!("{base_url}/api/v1/self-inspection/summary"))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(summary2.pending_stage2_run_id.is_none());

    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

fn commit_single_doc_to_bare_repo(
    bare_repo: &Path,
    branch: &str,
    rel_path: &str,
    content: &str,
) -> String {
    let git_out = |args: &[&str], stdin_bytes: Option<&[u8]>| -> String {
        use std::io::Write as _;
        let mut cmd = std::process::Command::new("git");
        cmd.arg("-C").arg(bare_repo).args(args);
        cmd.env("GIT_AUTHOR_NAME", "test");
        cmd.env("GIT_AUTHOR_EMAIL", "test@example.com");
        cmd.env("GIT_COMMITTER_NAME", "test");
        cmd.env("GIT_COMMITTER_EMAIL", "test@example.com");
        if stdin_bytes.is_some() {
            cmd.stdin(std::process::Stdio::piped());
        }
        cmd.stdout(std::process::Stdio::piped());
        cmd.stderr(std::process::Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        if let Some(bytes) = stdin_bytes {
            child.stdin.as_mut().unwrap().write_all(bytes).unwrap();
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    if !bare_repo.exists() {
        std::fs::create_dir_all(bare_repo).unwrap();
        let st = std::process::Command::new("git")
            .args(["init", "--bare"])
            .arg(bare_repo)
            .status()
            .unwrap();
        assert!(st.success());
    }
    let blob_sha = git_out(&["hash-object", "-w", "--stdin"], Some(content.as_bytes()));
    let dir_name = rel_path.split('/').next().unwrap();
    let file_name = rel_path.split('/').nth(1).unwrap();
    let sub_tree_input = format!("100644 blob {blob_sha}\t{file_name}\n");
    let sub_tree_sha = git_out(&["mktree"], Some(sub_tree_input.as_bytes()));
    let root_tree_input = format!("040000 tree {sub_tree_sha}\t{dir_name}\n");
    let root_tree_sha = git_out(&["mktree"], Some(root_tree_input.as_bytes()));
    let commit_sha = git_out(&["commit-tree", &root_tree_sha, "-m", "update doc"], None);
    git_out(
        &["update-ref", &format!("refs/heads/{branch}"), &commit_sha],
        None,
    );
    commit_sha
}

#[tokio::test]
async fn v220_rcy_7a60_f03_pack_update_refreshes_origin_digest_and_converges_drift() {
    let dir = TempDir::new().unwrap();
    let token = "tok-v220-f03";
    let auth = format!("Bearer {token}");
    let (handle, base_url, db_url) = start_legacy_control(dir.path(), token).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // Create an unbound workspace so record_control_context_commit can advance BuiltinGit commits directly.
    let (ws_a, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Origin-WS".into(),
                owner_group: "default".into(),
                common_goal: "origin drift test".into(),
                retention_policy: Default::default(),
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
            },
            None,
        )
        .await
        .unwrap();
    let bare_repo = dir
        .path()
        .join("git-repos")
        .join(format!("{}.git", ws_a.workspace_id));
    let sha_v1 =
        commit_single_doc_to_bare_repo(&bare_repo, "master", "artifacts/spec.md", "# v1\n");
    repo.record_control_context_commit(
        &ws_a.workspace_id,
        ws_a.current_epoch,
        ws_a.context_revision + 1,
        "master",
        &sha_v1,
        &taskflow_proto::compute_sha256_hex(b"v1"),
        CommitReason::ManualEdit,
    )
    .await
    .unwrap();

    // Create pack with empty origin_content_digest -> Control computes digest for v1.
    let created: Value = client
        .post(format!("{base_url}/api/v1/shared-knowledge/packs"))
        .header("Authorization", &auth)
        .json(&json!({
            "slug": "origin-drift-pack",
            "name": "Origin Drift Pack",
            "owner_group": "default",
            "visibility": "OWNER_GROUP",
            "entries": [{ "path": "spec.md", "title": "Spec", "content_markdown": "# v1\n" }],
            "origin_metadata": {
                "origin_workspace_id": ws_a.workspace_id,
                "origin_rel_paths": ["artifacts/spec.md"],
                "origin_content_digest": "",
                "synced_at": ""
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
    let pack_id = created["pack_id"].as_str().unwrap().to_string();
    let digest_v1 = created["origin_metadata"]["origin_content_digest"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(digest_v1.len(), 16);

    // Advance origin workspace to v2.
    let sha_v2 =
        commit_single_doc_to_bare_repo(&bare_repo, "master", "artifacts/spec.md", "# v2\n");
    let ws_cur = repo.get_workspace(&ws_a.workspace_id).await.unwrap();
    repo.record_control_context_commit(
        &ws_a.workspace_id,
        ws_cur.current_epoch,
        ws_cur.context_revision + 1,
        "master",
        &sha_v2,
        &taskflow_proto::compute_sha256_hex(b"v2"),
        CommitReason::ManualEdit,
    )
    .await
    .unwrap();

    // Backdate drift ts > 24h so Stage 1 emits SHARED_PACK_ORIGIN_DRIFT.
    let mut snap = BTreeMap::new();
    snap.insert(
        format!("__pack_drift_ts__:{pack_id}"),
        chrono::Utc::now().timestamp() - 26 * 3600,
    );
    repo.advance_self_inspection_watermark_and_snapshot("2026-12-26T00:00:00.000Z", &snap, false)
        .await
        .unwrap();
    let trig1: TriggerSelfInspectionRunResponse = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "SKIP", "window_hours": 6 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut run1_detail: Option<SelfInspectionRunDetail> = None;
    for _ in 0..40 {
        let d: SelfInspectionRunDetail = client
            .get(format!(
                "{base_url}/api/v1/self-inspection/runs/{}",
                trig1.run_id
            ))
            .header("Authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status.is_terminal() {
            run1_detail = Some(d);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        run1_detail
            .unwrap()
            .findings
            .iter()
            .any(|f| f.code == "SHARED_PACK_ORIGIN_DRIFT"),
        "expected SHARED_PACK_ORIGIN_DRIFT before pack update"
    );

    // 1. PUT omitting origin_metadata while updating entries must recompute digest_v2!
    let upd1: Value = client
        .put(format!(
            "{base_url}/api/v1/shared-knowledge/packs/{pack_id}"
        ))
        .header("Authorization", &auth)
        .json(&json!({
            "entries": [{ "path": "spec.md", "title": "Spec", "content_markdown": "# v2\n" }]
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let digest_v2 = upd1["pack"]["origin_metadata"]["origin_content_digest"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(
        digest_v1, digest_v2,
        "PUT without origin_metadata must refresh digest"
    );

    // 2. PUT passing stale UI origin_metadata (v1 digest) must STILL refresh to digest_v2!
    let sha_v3 =
        commit_single_doc_to_bare_repo(&bare_repo, "master", "artifacts/spec.md", "# v3\n");
    let ws_cur2 = repo.get_workspace(&ws_a.workspace_id).await.unwrap();
    repo.record_control_context_commit(
        &ws_a.workspace_id,
        ws_cur2.current_epoch,
        ws_cur2.context_revision + 1,
        "master",
        &sha_v3,
        &taskflow_proto::compute_sha256_hex(b"v3"),
        CommitReason::ManualEdit,
    )
    .await
    .unwrap();
    let upd2: Value = client
        .put(format!(
            "{base_url}/api/v1/shared-knowledge/packs/{pack_id}"
        ))
        .header("Authorization", &auth)
        .json(&json!({
            "entries": [{ "path": "spec.md", "title": "Spec", "content_markdown": "# v3\n" }],
            "origin_metadata": {
                "origin_workspace_id": ws_a.workspace_id,
                "origin_rel_paths": ["artifacts/spec.md"],
                "origin_content_digest": digest_v1,
                "synced_at": "2026-12-20T00:00:00.000Z"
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
    let digest_v3 = upd2["pack"]["origin_metadata"]["origin_content_digest"]
        .as_str()
        .unwrap()
        .to_string();
    let synced_v3 = upd2["pack"]["origin_metadata"]["synced_at"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(digest_v3, digest_v1);
    assert_ne!(digest_v3, digest_v2);
    assert_ne!(synced_v3, "2026-12-20T00:00:00.000Z");

    // Stage 1 re-run must converge (zero SHARED_PACK_ORIGIN_DRIFT).
    let trig2: TriggerSelfInspectionRunResponse = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "SKIP", "window_hours": 6 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut run2_detail: Option<SelfInspectionRunDetail> = None;
    for _ in 0..40 {
        let d: SelfInspectionRunDetail = client
            .get(format!(
                "{base_url}/api/v1/self-inspection/runs/{}",
                trig2.run_id
            ))
            .header("Authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status.is_terminal() {
            run2_detail = Some(d);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !run2_detail
            .unwrap()
            .findings
            .iter()
            .any(|f| f.code == "SHARED_PACK_ORIGIN_DRIFT"),
        "SHARED_PACK_ORIGIN_DRIFT must converge after pack update refreshes digest"
    );

    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn v220_rcy_7a60_f01_f02_cancel_stage2_and_zero_activity_pending_retry() {
    let dir = TempDir::new().unwrap();
    let token = "tok-v220-f01f02";
    let auth = format!("Bearer {token}");
    let (handle, base_url, db_url) = start_legacy_control(dir.path(), token).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let (ws_a, _t, _i) = seed_ws_with_item(&repo, "Self-Dev-Cancel").await;
    // Set ws_a ACTIVE (busy) and trigger FORCE -> DEFERRED_BUSY.
    client
        .put(format!("{base_url}/api/v1/self-inspection/settings"))
        .header("Authorization", &auth)
        .json(&json!({
            "stage2_mode": "READONLY_ACP_ON_SELF_WS",
            "self_dev_workspace_id": ws_a.workspace_id,
            "auto_action_mode": "AUTO_CREATE_DRAFTS_AND_TODOS"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let trig1: TriggerSelfInspectionRunResponse = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "FORCE", "window_hours": 6 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut r1: Option<SelfInspectionRunDetail> = None;
    for _ in 0..120 {
        let d: SelfInspectionRunDetail = client
            .get(format!(
                "{base_url}/api/v1/self-inspection/runs/{}",
                trig1.run_id
            ))
            .header("Authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status.is_terminal() {
            r1 = Some(d);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let r1 = r1.expect("trig1 must reach terminal status");
    assert_eq!(
        r1.stage2_status,
        taskflow_proto::SelfInspectionStage2Status::DeferredBusy
    );

    // Cancel pending run returns FRESH stage2_status = SKIPPED (not stale DEFERRED_BUSY!).
    let cancel_out: SelfInspectionRunDetail = client
        .post(format!(
            "{base_url}/api/v1/self-inspection/runs/{}/cancel",
            r1.run_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        cancel_out.stage2_status,
        taskflow_proto::SelfInspectionStage2Status::Skipped,
        "cancel_run on pending DEFERRED_BUSY run must return refreshed SKIPPED status"
    );

    // Second FORCE run also defers and supersedes; then verify manual run without FORCE does NOT create premature auto-actions on DEFERRED_BUSY.
    let trig2: TriggerSelfInspectionRunResponse = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "FORCE", "window_hours": 6 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut r2: Option<SelfInspectionRunDetail> = None;
    for _ in 0..120 {
        let d: SelfInspectionRunDetail = client
            .get(format!(
                "{base_url}/api/v1/self-inspection/runs/{}",
                trig2.run_id
            ))
            .header("Authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status.is_terminal() {
            r2 = Some(d);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let r2 = r2.expect("trig2 must reach terminal status");
    assert_eq!(
        r2.stage2_status,
        taskflow_proto::SelfInspectionStage2Status::DeferredBusy
    );
    assert!(r2.auto_actions.is_empty());

    let trig3: TriggerSelfInspectionRunResponse = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "FORCE", "window_hours": 6 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut r3: Option<SelfInspectionRunDetail> = None;
    for _ in 0..120 {
        let d: SelfInspectionRunDetail = client
            .get(format!(
                "{base_url}/api/v1/self-inspection/runs/{}",
                trig3.run_id
            ))
            .header("Authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status.is_terminal() {
            r3 = Some(d);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let r3 = r3.expect("trig3 must reach terminal status");
    assert_eq!(
        r3.stage2_status,
        taskflow_proto::SelfInspectionStage2Status::DeferredBusy
    );
    let r2_after: SelfInspectionRunDetail = client
        .get(format!(
            "{base_url}/api/v1/self-inspection/runs/{}",
            r2.run_id
        ))
        .header("Authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        r2_after.stage2_status,
        taskflow_proto::SelfInspectionStage2Status::Superseded,
        "newer manual DEFERRED_BUSY run must supersede older pending slot"
    );

    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn v220_self_inspection_skip_reason_convergence_e2e() {
    let tmp = TempDir::new().unwrap();
    let admin = "adm-v220-skip";
    let (handle, base_url, db_url) = start_legacy_control(tmp.path(), admin).await;
    let client = no_proxy_client();
    let auth = format!("Bearer {admin}");
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let commit_guard =
        |ws_obj: &Workspace,
         task_id: &str,
         item_id: &str,
         rev: i64,
         status: GuardRunStatus,
         fp: &str,
         skip_reason: Option<taskflow_proto::GuardSkipReason>| {
            let tok = ws_obj.instance_token.clone().unwrap_or_default();
            let ws_id = ws_obj.workspace_id.clone();
            let epoch = ws_obj.current_epoch;
            let base_rev = ws_obj.context_revision;
            let task_id = task_id.to_string();
            let item_id = item_id.to_string();
            let fp = fp.to_string();
            let repo = repo.clone();
            async move {
                repo.commit_authoritative_state(
                    &ws_id,
                    CommitWorkspaceStateRequest {
                        epoch,
                        context_revision: base_rev + rev,
                        instance_token: tok,
                        git_branch: "master".into(),
                        git_commit_sha: format!("{rev:040x}"),
                        context_digest_sha256: format!("{rev:064x}"),
                        trigger_task_id: Some(task_id),
                        trigger_item_id: Some(item_id),
                        active_item_cursor: json!({ "turn_count": rev }),
                        purged_ephemeral_count: 0,
                        purged_ephemeral_paths: vec![],
                        committed_by_node: Some("N1".into()),
                        commit_reason: CommitReason::TaskOutcome,
                        item_status: Some(TaskItemStatus::SessionIdle),
                        item_progress_pct: Some(100),
                        structured_outcome: Some(json!({ "status": "idle" })),
                        guard_runs: vec![GuardRunEvidence {
                            rule_id: "rust-lib-unit".into(),
                            rule_name: "Rust Lib Unit".into(),
                            source_profile_slug: "rust-workspace".into(),
                            enforcement: GuardEnforcementMode::Required,
                            status,
                            exit_code: Some(0),
                            duration_ms: 5,
                            matched_files: vec![],
                            repo_id: None,
                            output_tail_redacted: String::new(),
                            executed_at: chrono::Utc::now()
                                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                            rule_fingerprint: Some(fp),
                            skip_reason,
                        }],
                        item_error: None,
                        data_repo_branch: None,
                        data_repo_commit_sha: None,
                        data_repos_snapshot: vec![],
                        data_repo_dirty_count: None,
                        data_repos_state: vec![],
                        runtime_seq: rev as u64,
                        item_status_already_reported: false,
                        turn_changed_files: vec![],
                        turn_telemetry: Some(TurnTelemetry::default()),
                        diagnostic_snapshot: None,
                        data_repo_export_snapshots: vec![],
                    },
                )
                .await
                .unwrap();
            }
        };

    // Multi-stack healthy workspaces: 3x NoChangedFiles + 2x NoAffectedTarget + 1x Passed.
    for name in ["ws-ok-1", "ws-ok-2"] {
        let (ws, t, i) = seed_ws_with_item(&repo, name).await;
        let mut rev = 1i64;
        for _ in 0..3 {
            commit_guard(
                &ws,
                &t,
                &i,
                rev,
                GuardRunStatus::SkippedNoMatch,
                "fp-ok",
                Some(taskflow_proto::GuardSkipReason::NoChangedFiles),
            )
            .await;
            rev += 1;
        }
        for _ in 0..2 {
            commit_guard(
                &ws,
                &t,
                &i,
                rev,
                GuardRunStatus::SkippedNoMatch,
                "fp-ok",
                Some(taskflow_proto::GuardSkipReason::NoAffectedTarget),
            )
            .await;
            rev += 1;
        }
        commit_guard(&ws, &t, &i, rev, GuardRunStatus::Passed, "fp-ok", None).await;
    }

    // Misbound workspaces: 3x MarkerMismatch.
    let mut mm_ws_ids = Vec::new();
    let mut fp_mm = String::new();
    for name in ["ws-mm-1", "ws-mm-2"] {
        let (ws, t, i) = seed_ws_with_item(&repo, name).await;
        let gov = repo
            .put_workspace_governance_bindings(
                &ws.workspace_id,
                &[taskflow_proto::WorkspaceGovernanceBindingInput {
                    profile_id: "gov-rust-workspace".into(),
                    version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 0,
                }],
            )
            .await
            .unwrap();
        fp_mm = gov
            .effective_policy
            .and_then(|p| {
                p.guard_rules
                    .into_iter()
                    .find(|g| g.rule_id == "rust-lib-unit")
            })
            .expect("gov-rust-workspace must contain rust-lib-unit")
            .spec_fingerprint();
        mm_ws_ids.push(ws.workspace_id.clone());
        for rev in 1..=3i64 {
            commit_guard(
                &ws,
                &t,
                &i,
                rev,
                GuardRunStatus::SkippedNoMatch,
                &fp_mm,
                Some(taskflow_proto::GuardSkipReason::MarkerMismatch),
            )
            .await;
        }
    }

    let trig: TriggerSelfInspectionRunResponse = client
        .post(format!("{base_url}/api/v1/self-inspection/runs"))
        .header("Authorization", &auth)
        .json(&json!({ "run_stage2": "SKIP", "window_hours": 24 }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut detail: Option<SelfInspectionRunDetail> = None;
    for _ in 0..50 {
        let d: SelfInspectionRunDetail = client
            .get(format!(
                "{base_url}/api/v1/self-inspection/runs/{}",
                trig.run_id
            ))
            .header("Authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status.is_terminal() {
            detail = Some(d);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let detail = detail.expect("self-inspection run must finish");
    assert!(
        !detail.findings.iter().any(|f| {
            f.code == "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED"
                && f.evidence["rule_fingerprint"] == "fp-ok"
        }),
        "healthy multi-stack rust-lib-unit must not trigger finding: {:?}",
        detail.findings
    );
    let f_mm = detail
        .findings
        .iter()
        .find(|f| {
            f.code == "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED"
                && f.evidence["rule_fingerprint"] == fp_mm
        })
        .expect("misbound marker_mismatch workspaces must trigger finding");
    let ws1 = &mm_ws_ids[0];
    assert_eq!(
        f_mm.evidence["workspace_skip_stats"][ws1]["basis"],
        "marker_mismatch"
    );
    assert_eq!(
        f_mm.evidence["workspace_skip_stats"][ws1]["skip_reason_counts"]["MARKER_MISMATCH"],
        3
    );
    assert!(detail.findings.iter().any(|f| {
        f.code == "PLATFORM_BUILTIN_PROFILE_MISMATCH_PATTERN"
            && f.evidence["builtin_rules"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|v| v == "rust-lib-unit"))
    }));

    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

#[tokio::test]
async fn v220_batch_diagnostic_snapshot_piggyback_clearing_and_health_breakdown_e2e() {
    let tmp = tempfile::tempdir().unwrap();
    let admin = "adm-v220-batch";
    let (handle, base_url, db_url) = start_legacy_control(tmp.path(), admin).await;
    let client = no_proxy_client();
    let auth = format!("Bearer {admin}");
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let (ws, task_id, item_id) = seed_ws_with_item(&repo, "WS-DIAG-PIGGYBACK").await;
    let tok = ws.instance_token.clone().unwrap_or_default();

    // Also register a sim:// node + hosted workspace to confirm sim:// is exempt from tunnel_lost.
    let _ = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-v220-sim".into()),
            name: "Node V220 Sim".into(),
            endpoint: "sim://v220-sim".into(),
            zone: "AZ-1".into(),
            capability_tags: vec![],
            max_slots: 16,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: None,
        })
        .await
        .unwrap();
    let (ws_sim, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "WS-DIAG-SIM".into(),
                owner_group: "default".into(),
                common_goal: "goal for WS-DIAG-SIM".into(),
                retention_policy: Default::default(),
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
            },
            None,
        )
        .await
        .unwrap();
    let sim_order = repo
        .create_migration_order(
            &ws_sim.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-v220-sim".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "e2e sim bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &ws_sim.workspace_id,
        &sim_order.order_id,
        Some("node-v220-sim"),
        WorkspaceStatus::Active,
    )
    .await
    .unwrap();
    repo.update_migration_phase(
        &sim_order.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();

    // 1) Piggyback diagnostic_snapshot via CommitWorkspaceStateRequest merges all new fields.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: ws.context_revision + 1,
            instance_token: tok,
            git_branch: "master".into(),
            git_commit_sha: format!("{:040x}", 77),
            context_digest_sha256: format!("{:064x}", 77),
            trigger_task_id: Some(task_id),
            trigger_item_id: Some(item_id),
            active_item_cursor: json!({ "turn_count": 1 }),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("N1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({ "status": "idle" })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: Some(taskflow_proto::WorkspaceDiagnosticSnapshot {
                tmp_dir_bytes: Some(60 * 1024 * 1024),
                git_dir_bytes: Some(1024),
                unassigned_core_docs_count: None,
                session_jsonl_bytes: Some(25 * 1024 * 1024),
                t2_docs_bytes: Some(195 * 1024),
                seq_wrap_detected: Some(true),
                readonly_bound_profiles: None,
                missing_marker_rule_ids: None,
                agent_captured_at: None,
                context_refresh_captured_at: None,
                captured_at: String::new(),
            }),
            data_repo_export_snapshots: vec![],
        },
    )
    .await
    .unwrap();

    // 2) Control caches governance diagnostics; later empty Some(vec![]) clears them cleanly.
    repo.merge_workspace_diagnostic_snapshot_full(
        &ws.workspace_id,
        &taskflow_proto::WorkspaceDiagnosticSnapshot {
            readonly_bound_profiles: Some(vec!["rust-workspace".into()]),
            missing_marker_rule_ids: Some(vec!["go-unit-tests".into()]),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let run_once = || async {
        let trig: TriggerSelfInspectionRunResponse = client
            .post(format!("{base_url}/api/v1/self-inspection/runs"))
            .header("Authorization", &auth)
            .json(&json!({ "run_stage2": "SKIP", "window_hours": 6 }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        for _ in 0..40 {
            let d: SelfInspectionRunDetail = client
                .get(format!(
                    "{base_url}/api/v1/self-inspection/runs/{}",
                    trig.run_id
                ))
                .header("Authorization", &auth)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if d.status.is_terminal() {
                return d;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("self-inspection run did not finish");
    };

    let d1 = run_once().await;
    let codes1: std::collections::BTreeSet<&str> =
        d1.findings.iter().map(|f| f.code.as_str()).collect();
    for expected in [
        "STORAGE_TMP_OR_GIT_BLOAT",
        "T2_INDEX_DOCS_BLOAT",
        "SESSION_JSONL_BLOAT_OR_SEQ_WRAP",
        "MISSING_REPO_MARKER_FILES_OR_READONLY_PROFILE",
    ] {
        assert!(
            codes1.contains(expected),
            "missing {expected} in {codes1:?}"
        );
    }
    assert!(
        d1.findings.iter().any(|f| {
            f.code == "NODE_OFFLINE_OR_GIT_SYNC_STALLED"
                && f.evidence["node_id"] == "node-v220"
                && f.evidence["tunnel_connected"] == false
        }),
        "non-sim offline tunnel node-v220 must trigger NODE_OFFLINE_OR_GIT_SYNC_STALLED: {:?}",
        d1.findings
    );
    assert!(
        !d1.findings.iter().any(|f| {
            f.code == "NODE_OFFLINE_OR_GIT_SYNC_STALLED" && f.evidence["node_id"] == "node-v220-sim"
        }),
        "sim:// node must not false-trigger NODE_OFFLINE_OR_GIT_SYNC_STALLED: {:?}",
        d1.findings
    );
    let bd = &d1.stage1_metrics["health_score_breakdown"];
    assert_eq!(bd["base"].as_i64(), Some(100));
    assert_eq!(
        bd["score"].as_i64(),
        Some(i64::from(d1.stage1_health_score))
    );

    // 3) Clearing readonly_bound_profiles & missing_marker_rule_ids with Some(vec![]) drops finding.
    repo.merge_workspace_diagnostic_snapshot_full(
        &ws.workspace_id,
        &taskflow_proto::WorkspaceDiagnosticSnapshot {
            readonly_bound_profiles: Some(vec![]),
            missing_marker_rule_ids: Some(vec![]),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let d2 = run_once().await;
    assert!(
        !d2.findings
            .iter()
            .any(|f| f.code == "MISSING_REPO_MARKER_FILES_OR_READONLY_PROFILE"),
        "explicit empty Vec must clear cached governance diagnostic"
    );

    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}
