use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, time::Duration};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, CommitReason, CommitWorkspaceStateRequest,
    CreateNodeRequest, CreateTaskItemRequest, CreateWorkTaskRequest,
    CreateWorkspaceHandoffDraftRequest, CreateWorkspaceHandoffDraftResponse,
    CreateWorkspaceRequest, DispatchDraftRequest, DispatchDraftResponse, DraftDispatchMode,
    DraftDomain, DraftEntry, DraftKind, DraftListResponse, DraftOriginMetadata, DraftSource,
    DraftStatus, DraftTriageMode, ExecutionDriverMode, GitRepoSource, InteractionTimeoutPolicy,
    MigrateWorkspaceRequest, MigrationMode, MigrationPhase, ReportWorkspaceStatusRequest,
    SessionMode, TaskItemStatus, TaskPriority, TurnHandoffDraftItem, TurnHarvestDeliverables,
    TurnHarvestRecord, UpdateDraftTriageSettingsRequest, Workspace, WorkspaceStatus,
};
use taskflow_storage::{
    StorageFactory, TaskFlowRepo,
    drafts_repo::{CreateDraftRecord, DraftDispatchRecord},
};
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

async fn start_control(
    root: &Path,
    admin_token: &str,
    cluster_token: &str,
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
    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-v222-e2e"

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
cluster_token = "{cluster_token}"

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = false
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
grace_period_secs = 10
"#,
        toml_path(&git_dir),
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v222-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v222-e2e");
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

fn make_ws_req(name: &str, goal: &str, routing_keywords: Vec<&str>) -> CreateWorkspaceRequest {
    CreateWorkspaceRequest {
        workspace_id: None,
        name: name.into(),
        owner_group: "default".into(),
        common_goal: goal.into(),
        retention_policy: Default::default(),
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "main".into(),
        },
        default_input_timeout: InteractionTimeoutPolicy::default(),
        allow_auto_plan_mutation: false,
        priority: TaskPriority::P1,
        required_slots: 1,
        disk_quota_mb: 1024,
        affinity_tags: vec![],
        routing_keywords: routing_keywords.into_iter().map(str::to_string).collect(),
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

fn make_acp_item_req(name: &str, session_key: &str) -> CreateTaskItemRequest {
    CreateTaskItemRequest {
        item_id: None,
        step_index: Some(1),
        depends_on: vec![],
        name: name.into(),
        exec_type: "ACP_AGENT".into(),
        driver_mode: ExecutionDriverMode::AcpAgent,
        driver_config: Some(
            serde_json::to_value(AcpDriverConfig {
                session_key: Some(session_key.into()),
                session_mode: SessionMode::MultiTurn,
                permission_mode: AcpPermissionMode::AutoInWorkspace,
                ..Default::default()
            })
            .unwrap(),
        ),
        exec_command: "run acp turn".into(),
        quiesce_hook_cmd: None,
        env_overrides: BTreeMap::new(),
        resumable: true,
        cross_platform: true,
    }
}

async fn bind_ws_to_node(repo: &TaskFlowRepo, ws_id: &str) -> Workspace {
    let _ = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-v222".into()),
            name: "Node V222".into(),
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
                target_node_id: Some("node-v222".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "v222 e2e bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            ws_id,
            &order.order_id,
            Some("node-v222"),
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

async fn shutdown(handle: ApplicationHandle) {
    let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
}

async fn wait_draft_triaged(
    client: &reqwest::Client,
    base_url: &str,
    admin_tok: &str,
    draft_id: &str,
) -> DraftEntry {
    for _ in 0..50 {
        let d: DraftEntry = client
            .get(format!("{base_url}/api/v1/drafts/{draft_id}"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if d.status == DraftStatus::Triaged {
            return d;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("draft {draft_id} did not reach TRIAGED within 5s");
}

fn make_harvest_with_handoffs(scope: &str, items: Vec<TurnHandoffDraftItem>) -> TurnHarvestRecord {
    TurnHarvestRecord {
        scope: Some(scope.into()),
        goal_alignment: Some("PASS".into()),
        summary: "completed local scope".into(),
        deliverables: TurnHarvestDeliverables::default(),
        verification: vec![],
        open_items: vec![],
        source_kind: "STRUCTURED_BLOCK".into(),
        review_verdict: None,
        severity_counts: None,
        change_kind: None,
        needs_human_action: None,
        handoff_drafts: items,
        delegated_subsessions: vec![],
    }
}

#[tokio::test]
async fn v222_handoff_api_auth_redaction_idempotency_triage_exclusion_and_dispatch_handover() {
    let tmp = TempDir::new().unwrap();
    let admin_tok = "admin-v222-tok";
    let cluster_tok = "cluster-v222-tok";
    let (handle, base_url, db_url) = start_control(tmp.path(), admin_tok, cluster_tok).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let ws_a: Workspace = client
        .post(format!("{base_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&make_ws_req(
            "OriginBackend",
            "Backend API",
            vec!["origin-kw"],
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_b: Workspace = client
        .post(format!("{base_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&make_ws_req(
            "TargetPayments",
            "Payments service",
            vec!["payments-api"],
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let tok_a = repo.derive_orchestrator_token(&ws_a.workspace_id);
    let tok_b = repo.derive_orchestrator_token(&ws_b.workspace_id);
    let url_a = format!(
        "{base_url}/api/v1/workspaces/{}/handoff-drafts",
        ws_a.workspace_id
    );

    // 1. Wrong-workspace orchestrator token -> 403 FORBIDDEN.
    let bad_auth = client
        .post(&url_a)
        .bearer_auth(&tok_b)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Bad auth".into(),
            summary: "Should fail".into(),
            reason_outside_workspace: "belongs elsewhere".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_auth.status(), reqwest::StatusCode::FORBIDDEN);

    // 2. review-1 session key with orchestrator token -> 400 BAD_REQUEST.
    let bad_sk = client
        .post(&url_a)
        .bearer_auth(&tok_a)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "From review subsession".into(),
            summary: "Should fail".into(),
            reason_outside_workspace: "belongs elsewhere".into(),
            session_key: Some("review-1".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_sk.status(), reqwest::StatusCode::BAD_REQUEST);

    // 3. Missing reason_outside_workspace -> 400 BAD_REQUEST.
    let missing_reason = client
        .post(&url_a)
        .bearer_auth(&tok_a)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Missing reason".into(),
            summary: "Details".into(),
            reason_outside_workspace: "   ".into(),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(missing_reason.status(), reqwest::StatusCode::BAD_REQUEST);

    // 4. Self-target hint -> 400 BAD_REQUEST.
    let self_target = client
        .post(&url_a)
        .bearer_auth(&tok_a)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Self target".into(),
            summary: "Details".into(),
            reason_outside_workspace: "Should reject self target".into(),
            target_workspace_hint: Some(ws_a.workspace_id.clone()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(self_target.status(), reqwest::StatusCode::BAD_REQUEST);

    // 5. Valid create with real task/item on ws_a and leaked orchestrator token -> 201, redacted, idempotent retry -> 200.
    let task_origin = repo
        .create_work_task(
            &ws_a.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Origin Task".into(),
                goal_description: String::new(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item_origin = repo
        .create_task_item(
            &ws_a.workspace_id,
            &task_origin.task_id,
            make_acp_item_req("Origin Item", "main"),
        )
        .await
        .unwrap();
    let valid_req = CreateWorkspaceHandoffDraftRequest {
        title: "Adjust payments-api timeout".into(),
        summary: format!("Found origin-kw caller hitting payments-api with token={tok_a}"),
        reason_outside_workspace: "Owned by TargetPayments repository".into(),
        target_workspace_hint: None,
        action_items: vec!["Bump timeout in payments-api config".into()],
        priority: Some(TaskPriority::P1),
        kind: Some(DraftKind::Issue),
        tags: vec!["timeout".into()],
        task_id: Some(task_origin.task_id.clone()),
        item_id: Some(item_origin.item_id.clone()),
        session_key: Some("main".into()),
        turn_index: Some(3),
        source_open_item: Some("payments-api timeout outside OriginBackend".into()),
        idempotency_key: Some("idem-payments-timeout-1".into()),
    };
    let r1 = client
        .post(&url_a)
        .bearer_auth(&tok_a)
        .json(&valid_req)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), reqwest::StatusCode::CREATED);
    let body1: CreateWorkspaceHandoffDraftResponse = r1.json().await.unwrap();
    assert!(body1.created);
    assert!(body1.triage_enqueued);
    assert_eq!(body1.draft.source, DraftSource::WorkspaceHandoff);
    let origin = body1
        .draft
        .origin
        .as_ref()
        .expect("origin metadata must exist");
    assert_eq!(origin.origin_workspace_id, ws_a.workspace_id);
    assert_eq!(origin.handoff_depth, 1);
    assert_eq!(origin.source_channel.as_deref(), Some("ORCHESTRATOR_API"));
    assert!(!body1.draft.raw_content.contains(&tok_a));
    assert!(body1.draft.raw_content.contains("[REDACTED]"));

    let r2 = client
        .post(&url_a)
        .bearer_auth(&tok_a)
        .json(&valid_req)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), reqwest::StatusCode::OK);
    let body2: CreateWorkspaceHandoffDraftResponse = r2.json().await.unwrap();
    assert!(!body2.created);
    assert_eq!(body2.draft.draft_id, body1.draft.draft_id);

    // 6. Async L1 triage excludes ws_a and matches ws_b without auto-dispatching.
    let triaged = wait_draft_triaged(&client, &base_url, admin_tok, &body1.draft.draft_id).await;
    assert_eq!(triaged.status, DraftStatus::Triaged);
    assert_eq!(
        triaged.matched_workspace_id.as_deref(),
        Some(ws_b.workspace_id.as_str())
    );
    assert!(
        triaged
            .match_candidates
            .iter()
            .all(|c| c.workspace_id != ws_a.workspace_id)
    );

    // 7. origin_workspace_id filter returns the draft only for ws_a.
    let list_a: DraftListResponse = client
        .get(format!(
            "{base_url}/api/v1/drafts?status=ALL&origin_workspace_id={}",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list_a.entries.len(), 1);
    assert_eq!(list_a.entries[0].draft_id, body1.draft.draft_id);

    let list_b: DraftListResponse = client
        .get(format!(
            "{base_url}/api/v1/drafts?status=ALL&origin_workspace_id={}",
            ws_b.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(list_b.entries.is_empty());

    // 8. Dispatch to ws_b hands over DRAFT.md containing ## 跨工作区交接来源.
    let disp_resp = client
        .post(format!(
            "{base_url}/api/v1/drafts/{}/dispatch",
            body1.draft.draft_id
        ))
        .bearer_auth(admin_tok)
        .json(&DispatchDraftRequest {
            workspace_id: ws_b.workspace_id.clone(),
            mode: DraftDispatchMode::WorkTask,
            existing_task_id: None,
            task_name: Some("Handle payments timeout".into()),
            agent_profile: None,
            session_target: None,
            trigger_immediately: Some(false),
            handover_attachments: Some(true),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(disp_resp.status(), reqwest::StatusCode::OK);
    let disp: DispatchDraftResponse = disp_resp.json().await.unwrap();
    assert_eq!(disp.draft.status, DraftStatus::Dispatched);
    assert!(disp.created_task_id.is_some());

    let md_resp = client
        .get(format!(
            "{base_url}/api/v1/workspaces/{}/files/content?path=drafts/{}/DRAFT.md",
            ws_b.workspace_id, body1.draft.draft_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    if md_resp.status().is_success() {
        let md_text = md_resp.text().await.unwrap();
        assert!(md_text.contains("跨工作区交接来源"));
        assert!(md_text.contains(&ws_a.workspace_id));
    } else {
        // Fallback check directly inside builtin-git bare repo.
        let bare_path = tmp
            .path()
            .join("git-repos")
            .join(format!("{}.git", ws_b.workspace_id));
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(&bare_path)
            .arg("show")
            .arg(format!("main:drafts/{}/DRAFT.md", body1.draft.draft_id))
            .output()
            .unwrap();
        assert!(out.status.success(), "git show DRAFT.md failed: {:?}", out);
        let md_text = String::from_utf8_lossy(&out.stdout);
        assert!(md_text.contains("跨工作区交接来源"));
        assert!(md_text.contains(&ws_a.workspace_id));
    }

    // 9. Turning auto_handoff_drafts_enabled=false blocks ORCHESTRATOR_API (409) but allows MANUAL_UI (201).
    let put_cfg = client
        .put(format!("{base_url}/api/v1/drafts/triage-settings"))
        .bearer_auth(admin_tok)
        .json(&UpdateDraftTriageSettingsRequest {
            mode: DraftTriageMode::RulesOnly,
            auto_handoff_drafts_enabled: Some(false),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(put_cfg.status(), reqwest::StatusCode::OK);

    let blocked_api = client
        .post(&url_a)
        .bearer_auth(&tok_a)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Blocked auto handoff".into(),
            summary: "Should be blocked when toggle is off".into(),
            reason_outside_workspace: "Owned by TargetPayments".into(),
            idempotency_key: Some("idem-blocked-when-off".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_api.status(), reqwest::StatusCode::CONFLICT);

    let manual_ok = client
        .post(&url_a)
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Manual UI fallback".into(),
            summary: "Allowed even when auto toggle is off".into(),
            reason_outside_workspace: "Owned by TargetPayments".into(),
            idempotency_key: Some("idem-manual-fallback".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(manual_ok.status(), reqwest::StatusCode::CREATED);
    let manual_body: CreateWorkspaceHandoffDraftResponse = manual_ok.json().await.unwrap();
    assert_eq!(
        manual_body
            .draft
            .origin
            .as_ref()
            .and_then(|o| o.source_channel.as_deref()),
        Some("MANUAL_UI")
    );

    shutdown(handle).await;
}

#[tokio::test]
async fn v222_turn_harvest_handoff_drafts_auto_ingest_caps_skip_rules_and_depth_limit() {
    let tmp = TempDir::new().unwrap();
    let admin_tok = "admin-v222-h-tok";
    let cluster_tok = "cluster-v222-h-tok";
    let (handle, base_url, db_url) = start_control(tmp.path(), admin_tok, cluster_tok).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let (ws_a, _) = repo
        .create_workspace(
            make_ws_req("OriginWeb", "Frontend console", vec!["origin-web"]),
            None,
        )
        .await
        .unwrap();
    let (ws_b, _) = repo
        .create_workspace(
            make_ws_req("TargetDb", "Database schema", vec!["db-migration"]),
            None,
        )
        .await
        .unwrap();
    let ws_a = bind_ws_to_node(&repo, &ws_a.workspace_id).await;
    let ws_b = bind_ws_to_node(&repo, &ws_b.workspace_id).await;

    let task_a = repo
        .create_work_task(
            &ws_a.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Task A".into(),
                goal_description: String::new(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item_main = repo
        .create_task_item(
            &ws_a.workspace_id,
            &task_a.task_id,
            make_acp_item_req("Main item", "main"),
        )
        .await
        .unwrap();
    let item_review = repo
        .create_task_item(
            &ws_a.workspace_id,
            &task_a.task_id,
            make_acp_item_req("Review item", "review-1"),
        )
        .await
        .unwrap();
    let item_failed = repo
        .create_task_item(
            &ws_a.workspace_id,
            &task_a.task_id,
            make_acp_item_req("Failed item", "main"),
        )
        .await
        .unwrap();

    let mut rev_a = ws_a.context_revision;
    let mut seq_a = 0u64;
    let mk_handoff = |idx: usize| TurnHandoffDraftItem {
        title: format!("Add db-migration #{idx}"),
        summary: format!("origin-web needs db-migration #{idx}"),
        reason_outside_workspace: "Schema belongs to TargetDb".into(),
        target_workspace_hint: None,
        action_items: vec![format!("Create migration #{idx}")],
        priority: Some(TaskPriority::P2),
        kind: Some(DraftKind::Issue),
    };

    // 1. Valid TaskOutcome with 4 handoff_drafts -> capped at MAX_HANDOFF_DRAFTS_PER_TURN = 3.
    rev_a += 1;
    seq_a += 1;
    let commit_4 = client
        .post(format!(
            "{base_url}/internal/v1/workspaces/{}/states",
            ws_a.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&CommitWorkspaceStateRequest {
            epoch: ws_a.current_epoch,
            context_revision: rev_a,
            instance_token: ws_a.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: "0123456789abcdef0123456789abcdef01234567".into(),
            context_digest_sha256:
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
            trigger_task_id: Some(task_a.task_id.clone()),
            trigger_item_id: Some(item_main.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: None,
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "session_key": "main",
                "turn_index": 2,
                "turn_harvest": make_harvest_with_handoffs(
                    &task_a.task_id,
                    vec![mk_handoff(1), mk_handoff(2), mk_handoff(3), mk_handoff(4)],
                ),
            })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: seq_a,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(commit_4.status(), reqwest::StatusCode::CREATED);

    let list_a: DraftListResponse = client
        .get(format!(
            "{base_url}/api/v1/drafts?status=ALL&origin_workspace_id={}",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list_a.entries.len(), 3);
    for d in &list_a.entries {
        assert_eq!(d.source, DraftSource::WorkspaceHandoff);
        assert_eq!(
            d.origin.as_ref().and_then(|o| o.source_channel.as_deref()),
            Some("TURN_HARVEST")
        );
        let triaged = wait_draft_triaged(&client, &base_url, admin_tok, &d.draft_id).await;
        assert_eq!(
            triaged.matched_workspace_id.as_deref(),
            Some(ws_b.workspace_id.as_str())
        );
        assert_ne!(triaged.status, DraftStatus::Dispatched);
    }

    // 2. Skip rules: review-1 item and Failed item create 0 new drafts.
    for (item_id, sk, status, turn_idx) in [
        (
            &item_review.item_id,
            "review-1",
            TaskItemStatus::SessionIdle,
            3,
        ),
        (&item_failed.item_id, "main", TaskItemStatus::Failed, 4),
    ] {
        rev_a += 1;
        seq_a += 1;
        let r = client
            .post(format!(
                "{base_url}/internal/v1/workspaces/{}/states",
                ws_a.workspace_id
            ))
            .header("X-TaskFlow-Cluster-Token", cluster_tok)
            .json(&CommitWorkspaceStateRequest {
                epoch: ws_a.current_epoch,
                context_revision: rev_a,
                instance_token: ws_a.instance_token.clone().unwrap_or_default(),
                git_branch: "master".into(),
                git_commit_sha: "0123456789abcdef0123456789abcdef01234567".into(),
                context_digest_sha256:
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
                trigger_task_id: Some(task_a.task_id.clone()),
                trigger_item_id: Some(item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: None,
                commit_reason: CommitReason::IdleSuspend,
                item_status: Some(status),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({
                    "session_key": sk,
                    "turn_index": turn_idx,
                    "turn_harvest": make_harvest_with_handoffs(
                        &task_a.task_id,
                        vec![mk_handoff(10 + turn_idx as usize)],
                    ),
                })),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                data_repo_dirty_count: None,
                data_repos_state: vec![],
                runtime_seq: seq_a,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                turn_telemetry: None,
                diagnostic_snapshot: None,
                data_repo_export_snapshots: vec![],
            })
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::CREATED);
    }

    // 3. Skip rule: auto_handoff_drafts_enabled = false prevents harvest creation.
    let put_off = client
        .put(format!("{base_url}/api/v1/drafts/triage-settings"))
        .bearer_auth(admin_tok)
        .json(&UpdateDraftTriageSettingsRequest {
            mode: DraftTriageMode::RulesOnly,
            auto_handoff_drafts_enabled: Some(false),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(put_off.status(), reqwest::StatusCode::OK);
    rev_a += 1;
    seq_a += 1;
    let r_off = client
        .post(format!(
            "{base_url}/internal/v1/workspaces/{}/states",
            ws_a.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&CommitWorkspaceStateRequest {
            epoch: ws_a.current_epoch,
            context_revision: rev_a,
            instance_token: ws_a.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: "0123456789abcdef0123456789abcdef01234567".into(),
            context_digest_sha256:
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
            trigger_task_id: Some(task_a.task_id.clone()),
            trigger_item_id: Some(item_main.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: None,
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "session_key": "main",
                "turn_index": 5,
                "turn_harvest": make_harvest_with_handoffs(&task_a.task_id, vec![mk_handoff(99)]),
            })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: seq_a,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_off.status(), reqwest::StatusCode::CREATED);

    let list_a_after: DraftListResponse = client
        .get(format!(
            "{base_url}/api/v1/drafts?status=ALL&origin_workspace_id={}",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list_a_after.entries.len(), 3);

    // 4. Chain depth cap: task dispatched from depth-2 draft cannot auto-create depth-3 handoff.
    let put_on = client
        .put(format!("{base_url}/api/v1/drafts/triage-settings"))
        .bearer_auth(admin_tok)
        .json(&UpdateDraftTriageSettingsRequest {
            mode: DraftTriageMode::RulesOnly,
            auto_handoff_drafts_enabled: Some(true),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(put_on.status(), reqwest::StatusCode::OK);

    let depth2_draft = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-V222-DEPTH2".into()),
            raw_content: "depth 2 handoff".into(),
            source: DraftSource::WorkspaceHandoff,
            source_token_id: Some(format!("ws-handoff:{}", ws_a.workspace_id)),
            external_ref: Some("depth2-seed".into()),
            title: Some("Depth 2".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Issue),
            tags: vec!["handoff".into()],
            priority: Some(TaskPriority::P2),
            origin: Some(DraftOriginMetadata {
                origin_workspace_id: ws_a.workspace_id.clone(),
                origin_workspace_name: Some(ws_a.name.clone()),
                reason_outside_workspace: "Forwarded twice".into(),
                handoff_depth: 2,
                source_channel: Some("TURN_HARVEST".into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let task_b2 = repo
        .create_work_task(
            &ws_b.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Depth 2 Task".into(),
                goal_description: String::new(),
                priority: TaskPriority::P2,
                task_params: json!({ "source_draft_id": depth2_draft.draft_id }),
            },
        )
        .await
        .unwrap();
    let item_b2 = repo
        .create_task_item(
            &ws_b.workspace_id,
            &task_b2.task_id,
            make_acp_item_req("Depth 2 Item", "main"),
        )
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: depth2_draft.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: ws_b.workspace_id.clone(),
        task_id: Some(task_b2.task_id.clone()),
        item_id: Some(item_b2.item_id.clone()),
        session_key: Some("main".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();

    let commit_depth3 = client
        .post(format!(
            "{base_url}/internal/v1/workspaces/{}/states",
            ws_b.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&CommitWorkspaceStateRequest {
            epoch: ws_b.current_epoch,
            context_revision: ws_b.context_revision + 1,
            instance_token: ws_b.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: "0123456789abcdef0123456789abcdef01234567".into(),
            context_digest_sha256:
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
            trigger_task_id: Some(task_b2.task_id.clone()),
            trigger_item_id: Some(item_b2.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: None,
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "session_key": "main",
                "turn_index": 1,
                "turn_harvest": make_harvest_with_handoffs(
                    &task_b2.task_id,
                    vec![TurnHandoffDraftItem {
                        title: "Depth 3 blocked".into(),
                        summary: "Must be rejected by chain depth cap".into(),
                        reason_outside_workspace: "Beyond depth 2".into(),
                        target_workspace_hint: None,
                        action_items: vec![],
                        priority: Some(TaskPriority::P2),
                        kind: Some(DraftKind::Issue),
                    }],
                ),
            })),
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
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(commit_depth3.status(), reqwest::StatusCode::CREATED);

    let list_b_after: DraftListResponse = client
        .get(format!(
            "{base_url}/api/v1/drafts?status=ALL&origin_workspace_id={}",
            ws_b.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(list_b_after.entries.is_empty());

    shutdown(handle).await;
}

#[tokio::test]
async fn v222_rcy_1de6_orchestrator_depth_backfill_autofix_gates_and_completed_acp_recovery() {
    let tmp = TempDir::new().unwrap();
    let admin_tok = "admin-v222-rcy-tok";
    let cluster_tok = "cluster-v222-rcy-tok";
    let (handle, base_url, db_url) = start_control(tmp.path(), admin_tok, cluster_tok).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let (ws_a, _) = repo
        .create_workspace(
            make_ws_req("AlphaOrigin", "Alpha backend", vec!["alpha-svc"]),
            None,
        )
        .await
        .unwrap();
    let (ws_b, _) = repo
        .create_workspace(
            make_ws_req("BetaMain", "Beta core", vec!["beta-core"]),
            None,
        )
        .await
        .unwrap();
    let ws_b = bind_ws_to_node(&repo, &ws_b.workspace_id).await;
    let tok_b = repo.derive_orchestrator_token(&ws_b.workspace_id);
    let url_b = format!(
        "{base_url}/api/v1/workspaces/{}/handoff-drafts",
        ws_b.workspace_id
    );

    let task_a = repo
        .create_work_task(
            &ws_a.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Task A".into(),
                goal_description: String::new(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item_a = repo
        .create_task_item(
            &ws_a.workspace_id,
            &task_a.task_id,
            make_acp_item_req("Item A", "main"),
        )
        .await
        .unwrap();

    // Persistent main task + item on ws_b (reused across ACP_TURN dispatches).
    let main_task_b = repo
        .create_work_task(
            &ws_b.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "ACP 常会话任务".into(),
                goal_description: "persistent main".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let main_item_b = repo
        .create_task_item(
            &ws_b.workspace_id,
            &main_task_b.task_id,
            make_acp_item_req("Main ACP", "main"),
        )
        .await
        .unwrap();
    let guard_fix_item_b = repo
        .create_task_item(
            &ws_b.workspace_id,
            &main_task_b.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(2),
                depends_on: vec![],
                name: "Guard AutoFix".into(),
                exec_type: "ACP_AGENT".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(
                    serde_json::to_value(AcpDriverConfig {
                        session_key: Some("main".into()),
                        session_mode: SessionMode::MultiTurn,
                        permission_mode: AcpPermissionMode::AutoInWorkspace,
                        guard_auto_fix: Some(taskflow_proto::GuardAutoFixMeta {
                            round: 1,
                            max_rounds: 2,
                            failed_rule_ids: vec!["rust-clippy".into()],
                            source_turn_count: Some(1),
                        }),
                        ..Default::default()
                    })
                    .unwrap(),
                ),
                exec_command: "run guard fix".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let review_fix_item_b = repo
        .create_task_item(
            &ws_b.workspace_id,
            &main_task_b.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(3),
                depends_on: vec![],
                name: "Review AutoFix".into(),
                exec_type: "ACP_AGENT".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(
                    serde_json::to_value(AcpDriverConfig {
                        session_key: Some("main".into()),
                        session_mode: SessionMode::MultiTurn,
                        permission_mode: AcpPermissionMode::AutoInWorkspace,
                        review_auto_fix: Some(taskflow_proto::ReviewAutoFixMeta {
                            cycle_id: "RCY-TEST".into(),
                            round: 1,
                            max_rounds: 2,
                            blocking_finding_ids: vec!["F-01".into()],
                            p0_count: 0,
                            p1_count: 1,
                            p2_count: 0,
                            source_turn_count: Some(1),
                        }),
                        ..Default::default()
                    })
                    .unwrap(),
                ),
                exec_command: "run review fix".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let review_sub_item_b = repo
        .create_task_item(
            &ws_b.workspace_id,
            &main_task_b.task_id,
            make_acp_item_req("Review Subsession", "review-1"),
        )
        .await
        .unwrap();

    // Seed a depth=2 ACP_TURN draft actively DISPATCHED to ws_b's main task+item.
    let d2 = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-RCY-1DE6-D2".into()),
            raw_content: "depth 2 acp turn".into(),
            source: DraftSource::WorkspaceHandoff,
            source_token_id: Some(format!("ws-handoff:{}", ws_a.workspace_id)),
            external_ref: Some("rcy-1de6-d2".into()),
            title: Some("Depth 2 ACP Turn".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Issue),
            tags: vec!["handoff".into()],
            priority: Some(TaskPriority::P2),
            origin: Some(DraftOriginMetadata {
                origin_workspace_id: ws_a.workspace_id.clone(),
                origin_workspace_name: Some(ws_a.name.clone()),
                reason_outside_workspace: "Forwarded twice".into(),
                handoff_depth: 2,
                source_channel: Some("ORCHESTRATOR_API".into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d2.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::AcpTurn,
        workspace_id: ws_b.workspace_id.clone(),
        task_id: Some(main_task_b.task_id.clone()),
        item_id: Some(main_item_b.item_id.clone()),
        session_key: Some("main".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();

    // Set ws_b active pointers to the persistent main task+item via real /report API.
    let mut seq_b = 0u64;
    let mut set_ws_b_active = |task_id: &str, item_id: &str| {
        seq_b += 1;
        let cur_seq = seq_b;
        let url = format!(
            "{base_url}/internal/v1/workspaces/{}/report",
            ws_b.workspace_id
        );
        let tok = ws_b.instance_token.clone().unwrap_or_default();
        let client_c = client.clone();
        let tid = task_id.to_string();
        let iid = item_id.to_string();
        let epoch = ws_b.current_epoch;
        async move {
            let r = client_c
                .post(url)
                .header("X-TaskFlow-Cluster-Token", cluster_tok)
                .json(&ReportWorkspaceStatusRequest {
                    epoch,
                    instance_token: tok,
                    status: Some(WorkspaceStatus::Active),
                    active_task_id: Some(tid),
                    active_item_id: Some(iid),
                    item_status: Some(TaskItemStatus::Running),
                    item_progress_pct: Some(10),
                    pending_interaction: None,
                    clear_pending_interaction: false,
                    last_error: None,
                    disk_quota_exceeded: false,
                    runtime_seq: cur_seq,
                    pre_checkpoint: false,
                })
                .send()
                .await
                .unwrap();
            assert!(r.status().is_success(), "report failed: {}", r.status());
        }
    };
    set_ws_b_active(&main_task_b.task_id, &main_item_b.item_id).await;

    // [F-01] 1. Omitting task_id & item_id backfills active_item_id/active_task_id -> depth=3 -> 409.
    let omit_ids = client
        .post(&url_b)
        .bearer_auth(&tok_b)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Bypass attempt without IDs".into(),
            summary: "Should be blocked by active depth=2".into(),
            reason_outside_workspace: "Owned by AlphaOrigin".into(),
            idempotency_key: Some("rcy-omit-ids".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(omit_ids.status(), reqwest::StatusCode::CONFLICT);

    // [F-01] 2. Passing only item_id (omitting task_id) backfills task_id -> depth=3 -> 409.
    let item_only = client
        .post(&url_b)
        .bearer_auth(&tok_b)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Item only depth=3".into(),
            summary: "Should backfill task_id and hit depth=3".into(),
            reason_outside_workspace: "Owned by AlphaOrigin".into(),
            item_id: Some(main_item_b.item_id.clone()),
            idempotency_key: Some("rcy-item-only".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(item_only.status(), reqwest::StatusCode::CONFLICT);

    // [F-01] 3. Cross-workspace item_id -> 400 BAD_REQUEST.
    let cross_ws_item = client
        .post(&url_b)
        .bearer_auth(&tok_b)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Cross ws item".into(),
            summary: "Should reject item from ws_a".into(),
            reason_outside_workspace: "Owned by AlphaOrigin".into(),
            item_id: Some(item_a.item_id.clone()),
            idempotency_key: Some("rcy-cross-ws-item".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(cross_ws_item.status(), reqwest::StatusCode::BAD_REQUEST);

    // [F-01] 4. guard_auto_fix active item (omitted IDs) -> 409; review_auto_fix item -> 409.
    set_ws_b_active(&main_task_b.task_id, &guard_fix_item_b.item_id).await;
    let guard_fix_resp = client
        .post(&url_b)
        .bearer_auth(&tok_b)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "During guard autofix".into(),
            summary: "Should be blocked".into(),
            reason_outside_workspace: "Owned by AlphaOrigin".into(),
            idempotency_key: Some("rcy-guard-fix".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(guard_fix_resp.status(), reqwest::StatusCode::CONFLICT);

    let review_fix_resp = client
        .post(&url_b)
        .bearer_auth(&tok_b)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "During review autofix".into(),
            summary: "Should be blocked".into(),
            reason_outside_workspace: "Owned by AlphaOrigin".into(),
            item_id: Some(review_fix_item_b.item_id.clone()),
            idempotency_key: Some("rcy-review-fix".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(review_fix_resp.status(), reqwest::StatusCode::CONFLICT);

    // [F-01] 5. Active item in review-1 subsession (even when session_key omitted) -> 400.
    set_ws_b_active(&main_task_b.task_id, &review_sub_item_b.item_id).await;
    let review_sub_resp = client
        .post(&url_b)
        .bearer_auth(&tok_b)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "From active review-1".into(),
            summary: "Should be rejected".into(),
            reason_outside_workspace: "Owned by AlphaOrigin".into(),
            idempotency_key: Some("rcy-review-sub".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(review_sub_resp.status(), reqwest::StatusCode::BAD_REQUEST);

    // Restore ws_b active_item_id to main_item_b.
    set_ws_b_active(&main_task_b.task_id, &main_item_b.item_id).await;

    // [F-02] Complete the depth=2 ACP_TURN draft -> main session auto handoff recovers cleanly.
    let comp = client
        .post(format!("{base_url}/api/v1/drafts/{}/complete", d2.draft_id))
        .bearer_auth(admin_tok)
        .json(&json!({
            "resolution_summary": "completed depth=2 acp turn",
            "complete_acp_session": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(comp.status(), reqwest::StatusCode::OK);

    let recovered = client
        .post(&url_b)
        .bearer_auth(&tok_b)
        .json(&CreateWorkspaceHandoffDraftRequest {
            title: "Recovered after completion".into(),
            summary: "Now depth resets to 1".into(),
            reason_outside_workspace: "Owned by AlphaOrigin".into(),
            idempotency_key: Some("rcy-recovered-after-complete".into()),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(recovered.status(), reqwest::StatusCode::CREATED);
    let rec_body: CreateWorkspaceHandoffDraftResponse = recovered.json().await.unwrap();
    assert_eq!(
        rec_body.draft.origin.as_ref().map(|o| o.handoff_depth),
        Some(1)
    );
    assert_eq!(
        rec_body
            .draft
            .origin
            .as_ref()
            .and_then(|o| o.origin_item_id.as_deref()),
        Some(main_item_b.item_id.as_str())
    );
    assert_eq!(
        rec_body
            .draft
            .origin
            .as_ref()
            .and_then(|o| o.origin_task_id.as_deref()),
        Some(main_task_b.task_id.as_str())
    );

    shutdown(handle).await;
}
