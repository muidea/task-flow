use axum::{
    Json, Router,
    extract::{Path as AxumPath, State as AxumState},
    http::StatusCode,
    routing::{get, post},
};
use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use taskflow_agent_mods::agent_tunnel_client::{AgentTunnelClientConfig, run_tunnel_client_loop};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory,
};
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, ActivateWorkspaceRequest, ActivateWorkspaceResponse,
    AgentWorkspaceActionRequest, AgentWorkspaceActionResponse, CommitReason,
    CommitWorkspaceStateRequest, CompleteDraftRequest, CreateCredentialRequest, CreateNodeRequest,
    CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceRequest,
    CreateWorkspaceTodoRequest, CredentialSecretPayload, DraftDispatchMode, DraftKind, DraftSource,
    ExecuteWorkspaceItemRequest, ExecutionDriverMode, GitRepoSource, HostedWorkspaceSnapshot,
    InteractionPromptKind, InteractionTimeoutPolicy, ListControlTodosResponse,
    MigrateWorkspaceRequest, MigrationMode, MigrationPhase, NodeConnectionMode, NodeHealthStatus,
    NodeHeartbeatRequest, OverviewResponse, PendingInteraction, PromoteWorkspaceQueuedTurnResponse,
    ReportWorkspaceStatusRequest, ResourceBindingTarget, ReviewTriggerTier, SessionMode,
    SubmitWorkspaceTurnRequest, SubmitWorkspaceTurnResponse, TaskItemStatus, TaskPriority,
    TodoCreatedBy, TodoKind, TodoResolutionKind, TodoSourceLayer, TodoStatus,
    TurnHarvestDeliverables, TurnHarvestRecord, TurnHumanActionNotice, WorkerNodeView, Workspace,
    WorkspaceAction, WorkspaceDetailResponse, WorkspaceInputAck, WorkspaceInputCommand,
    WorkspaceInputPayload, WorkspaceResourceBindingInput, WorkspaceReviewCycle,
    WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind, WorkspaceStatus, WorkspaceTodoRecord,
};
use taskflow_storage::{
    StorageFactory, TaskFlowRepo,
    drafts_repo::{CreateDraftRecord, DraftDispatchRecord},
};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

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
name = "taskflow-control-v215-e2e"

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
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v215-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-v215-e2e");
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

fn make_ws_req(
    name: &str,
    goal: &str,
    bindings: Vec<WorkspaceResourceBindingInput>,
) -> CreateWorkspaceRequest {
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
        routing_keywords: vec![],
        assigned_node_id: None,
        work_dir: None,
        seed_files: vec![],
        process_data_store: None,
        resource_bindings: bindings,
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

fn now_utc_str() -> String {
    chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

fn make_acp_item_req(name: &str, cfg: AcpDriverConfig) -> CreateTaskItemRequest {
    CreateTaskItemRequest {
        item_id: None,
        step_index: Some(1),
        depends_on: vec![],
        name: name.into(),
        exec_type: "ACP_AGENT".into(),
        driver_mode: ExecutionDriverMode::AcpAgent,
        driver_config: Some(serde_json::to_value(cfg).unwrap()),
        exec_command: "run acp turn".into(),
        quiesce_hook_cmd: None,
        env_overrides: BTreeMap::new(),
        resumable: true,
        cross_platform: true,
    }
}

fn make_harvest_with_notice(
    scope: &str,
    kind: TodoKind,
    title: &str,
    summary: &str,
) -> TurnHarvestRecord {
    TurnHarvestRecord {
        scope: Some(scope.into()),
        goal_alignment: Some("PASS".into()),
        summary: "done".into(),
        deliverables: TurnHarvestDeliverables::default(),
        verification: vec![],
        open_items: vec![],
        source_kind: "STRUCTURED_BLOCK".into(),
        review_verdict: None,
        severity_counts: None,
        change_kind: None,
        needs_human_action: Some(TurnHumanActionNotice {
            kind,
            title: title.into(),
            summary: summary.into(),
            options: vec!["opt-1".into(), "opt-2".into()],
            priority: Some(TaskPriority::P1),
        }),
        handoff_drafts: vec![],
        delegated_subsessions: vec![],
    }
}

async fn bind_ws_to_node(repo: &TaskFlowRepo, ws_id: &str) -> Workspace {
    let _ = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-v215".into()),
            name: "Node V215".into(),
            endpoint: "http://127.0.0.1:19999".into(),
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
                target_node_id: Some("node-v215".into()),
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
            Some("node-v215"),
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

#[tokio::test]
async fn v215_multi_workspace_persisted_and_four_derived_signals_aggregation() {
    let tmp = TempDir::new().unwrap();
    let admin_tok = "admin-v215-tok";
    let cluster_tok = "cluster-v215-tok";
    let (handle, base_url, db_url) = start_control(tmp.path(), admin_tok, cluster_tok).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // Create two workspaces and bind them to a real node/epoch/instance_token.
    let (ws_a, _) = repo
        .create_workspace(make_ws_req("Alpha", "Goal A", vec![]), None)
        .await
        .unwrap();
    let (ws_b, _) = repo
        .create_workspace(make_ws_req("Beta", "Goal B", vec![]), None)
        .await
        .unwrap();
    let ws_a = bind_ws_to_node(&repo, &ws_a.workspace_id).await;
    let ws_b = bind_ws_to_node(&repo, &ws_b.workspace_id).await;

    // 1. Persisted PLAN_CONFIRM via Admin POST on ws_a + idempotent dedup.
    let create_req = CreateWorkspaceTodoRequest {
        kind: TodoKind::PlanConfirm,
        title: "Confirm rollout plan".into(),
        summary: "Pick A or B".into(),
        options: vec!["A".into(), "B".into()],
        priority: Some(TaskPriority::P1),
        session_key: Some("main".into()),
        task_id: None,
        item_id: None,
        turn_index: Some(12),
        draft_id: None,
        dedup_key: Some("k-plan-12".into()),
    };
    let r1 = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&create_req)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), reqwest::StatusCode::CREATED);
    let td1: WorkspaceTodoRecord = r1.json().await.unwrap();
    assert_eq!(td1.created_by, TodoCreatedBy::AdminUi);

    let r2 = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&create_req)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), reqwest::StatusCode::OK);
    let td2: WorkspaceTodoRecord = r2.json().await.unwrap();
    assert_eq!(td2.todo_id, td1.todo_id);

    // 2. Persisted INFO_SUPPLEMENT via STATE_COMMIT TurnHarvest.needs_human_action on ws_b (turn_count=5).
    let task_b = repo
        .create_work_task(
            &ws_b.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Task B".into(),
                goal_description: String::new(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item_b = repo
        .create_task_item(
            &ws_b.workspace_id,
            &task_b.task_id,
            make_acp_item_req(
                "Main Turn B",
                AcpDriverConfig {
                    session_key: Some("main".into()),
                    session_mode: SessionMode::MultiTurn,
                    permission_mode: AcpPermissionMode::AutoInWorkspace,
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();
    let commit_req = CommitWorkspaceStateRequest {
        epoch: ws_b.current_epoch,
        context_revision: ws_b.context_revision + 1,
        instance_token: ws_b.instance_token.clone().unwrap_or_default(),
        git_branch: "master".into(),
        git_commit_sha: "0123456789abcdef0123456789abcdef01234567".into(),
        context_digest_sha256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            .into(),
        trigger_task_id: Some(task_b.task_id.clone()),
        trigger_item_id: Some(item_b.item_id.clone()),
        active_item_cursor: json!({}),
        purged_ephemeral_count: 0,
        purged_ephemeral_paths: vec![],
        committed_by_node: None,
        commit_reason: CommitReason::IdleSuspend,
        item_status: Some(TaskItemStatus::SessionIdle),
        item_progress_pct: Some(100),
        structured_outcome: Some(json!({
            "session_key": "main",
            "turn_count": 5,
            "turn_harvest": make_harvest_with_notice(
                &task_b.task_id,
                TodoKind::InfoSupplement,
                "Need sandbox DSN",
                "Please supply test DB URL",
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
    };
    let cr = client
        .post(format!(
            "{base_url}/internal/v1/workspaces/{}/states",
            ws_b.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&commit_req)
        .send()
        .await
        .unwrap();
    assert_eq!(cr.status(), reqwest::StatusCode::CREATED);

    // 3. Derived hard signal 1: AWAITING_INPUT on ws_a.
    let rep_a = client
        .post(format!(
            "{base_url}/internal/v1/workspaces/{}/report",
            ws_a.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&ReportWorkspaceStatusRequest {
            epoch: ws_a.current_epoch,
            instance_token: ws_a.instance_token.clone().unwrap_or_default(),
            status: Some(WorkspaceStatus::AwaitingInput),
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            item_progress_pct: Some(50),
            pending_interaction: Some(PendingInteraction {
                interaction_id: "INT-E2E-1".into(),
                workspace_id: ws_a.workspace_id.clone(),
                task_id: "TSK-X".into(),
                item_id: "ITM-X".into(),
                prompt_message: "Approve deploy?".into(),
                prompt_kind: InteractionPromptKind::ConfirmChoice {
                    options: vec!["yes".into(), "no".into()],
                    default_option: None,
                },
                timeout_policy: InteractionTimeoutPolicy::default(),
                requested_at: now_utc_str(),
                deadline_at: None,
            }),
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap();
    assert!(rep_a.status().is_success());

    // 4. Derived hard signal 2: WORKSPACE_BLOCKED on ws_b (via real Failed item rollup).
    let task_b_blk = repo
        .create_work_task(
            &ws_b.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(2),
                name: "Task B Block".into(),
                goal_description: String::new(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item_b_blk = repo
        .create_task_item(
            &ws_b.workspace_id,
            &task_b_blk.task_id,
            make_acp_item_req("Item B Block", AcpDriverConfig::default()),
        )
        .await
        .unwrap();
    let rep_b = client
        .post(format!(
            "{base_url}/internal/v1/workspaces/{}/report",
            ws_b.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&ReportWorkspaceStatusRequest {
            epoch: ws_b.current_epoch,
            instance_token: ws_b.instance_token.clone().unwrap_or_default(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(task_b_blk.task_id),
            active_item_id: Some(item_b_blk.item_id),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(20),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("guard circuit breaker".into()),
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap();
    assert!(rep_b.status().is_success());

    // 5. Derived hard signals 3 & 4: REVIEW_AWAITING_HUMAN + DRAFT_AWAITING_REVIEW on ws_a.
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
    let item_a = repo
        .create_task_item(
            &ws_a.workspace_id,
            &task_a.task_id,
            make_acp_item_req("Item A", AcpDriverConfig::default()),
        )
        .await
        .unwrap();
    let now = now_utc_str();
    let cyc = WorkspaceReviewCycle {
        cycle_id: "RCY-E2E-1".into(),
        workspace_id: ws_a.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::WorkTask,
        source_task_id: task_a.task_id.clone(),
        source_item_id: item_a.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::PendingReview,
        trigger_tier: ReviewTriggerTier::Tier1,
        trigger_reasons: vec!["code_change".into()],
        review_base_commits: BTreeMap::new(),
        review_target_commits: BTreeMap::new(),
        dirty_fingerprint_before: Some("fp".into()),
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 1,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 0,
        initial_p2_count: 0,
        round_metrics: Vec::new(),
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws_a.current_epoch,
        context_revision: ws_a.context_revision,
        created_at: now.clone(),
        updated_at: now,
        finished_at: None,
    };
    repo.create_review_cycle_if_clear(&cyc).await.unwrap();
    repo.mark_review_cycle_awaiting_human_from(
        &ws_a.workspace_id,
        &cyc.cycle_id,
        &[WorkspaceReviewCycleStatus::PendingReview],
        "p1 finding",
        None,
        0,
        1,
        0,
        vec![],
    )
    .await
    .unwrap();

    let ws_a_cur = repo.get_workspace(&ws_a.workspace_id).await.unwrap();
    repo.commit_authoritative_state(
        &ws_a.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_a_cur.current_epoch,
            context_revision: ws_a_cur.context_revision + 1,
            instance_token: ws_a_cur.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: "fedcba9876543210fedcba9876543210fedcba98".into(),
            context_digest_sha256:
                "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210".into(),
            trigger_task_id: Some(task_a.task_id.clone()),
            trigger_item_id: Some(item_a.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: None,
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({ "summary": "done" })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: 99,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        },
    )
    .await
    .unwrap();
    let draft = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "awaiting review draft".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Draft Ready".into()),
            domain: None,
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            matched_workspace_id: None,
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            matched_catalog_rev: None,
            initial_locked_fields: None,
            origin: None,
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: draft.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: ws_a.workspace_id.clone(),
        task_id: Some(task_a.task_id.clone()),
        item_id: Some(item_a.item_id.clone()),
        session_key: Some("main".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();

    // Poll GET /api/v1/todos until async STATE_COMMIT todo lands (total = 6).
    let mut todos_resp: Option<ListControlTodosResponse> = None;
    for _ in 0..50 {
        let resp: ListControlTodosResponse = client
            .get(format!("{base_url}/api/v1/todos"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if resp.open_total == 6 {
            todos_resp = Some(resp);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let resp = todos_resp.expect("expected 6 open todos (2 persisted + 4 derived)");
    assert_eq!(resp.by_workspace_counts.get(&ws_a.workspace_id), Some(&4));
    assert_eq!(resp.by_workspace_counts.get(&ws_b.workspace_id), Some(&2));
    assert_eq!(resp.items[0].kind, TodoKind::AwaitingInput);
    assert_eq!(resp.items[0].priority, TaskPriority::P0);
    let harvest_todo = resp
        .items
        .iter()
        .find(|x| x.kind == TodoKind::InfoSupplement)
        .expect("harvest todo present");
    assert_eq!(harvest_todo.turn_index, Some(5));
    assert_eq!(harvest_todo.created_by, Some(TodoCreatedBy::TurnHarvest));

    // include_derived=false returns only persisted items.
    let soft_only: ListControlTodosResponse = client
        .get(format!("{base_url}/api/v1/todos?include_derived=false"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(soft_only.open_total, 2);
    assert!(
        soft_only
            .items
            .iter()
            .all(|t| t.source_layer == TodoSourceLayer::Persisted)
    );

    // Overview counts match GET /api/v1/todos exactly.
    let ov: OverviewResponse = client
        .get(format!("{base_url}/api/v1/overview"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov.open_todos_total, 6);
    assert_eq!(ov.open_todos_by_workspace.get(&ws_a.workspace_id), Some(&4));
    assert_eq!(ov.open_todos_by_workspace.get(&ws_b.workspace_id), Some(&2));

    // Draft todo promotes real business title and keeps draft_id in summary/field.
    let draft_todo = resp
        .items
        .iter()
        .find(|x| x.kind == TodoKind::DraftAwaitingReview)
        .expect("draft todo present");
    assert_eq!(draft_todo.title, "Draft Ready");
    assert_eq!(
        draft_todo.draft_id.as_deref(),
        Some(draft.draft_id.as_str())
    );
    assert!(draft_todo.summary.contains(&draft.draft_id));

    // Deferred (barrier_released=true) AWAITING_HUMAN superseded by a newer PASSED cycle
    // disappears from both /api/v1/todos and /api/v1/overview while latest stays visible.
    repo.release_review_cycle_barrier(&ws_a.workspace_id, &cyc.cycle_id)
        .await
        .unwrap();
    let todos_latest_deferred: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={}",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        todos_latest_deferred
            .items
            .iter()
            .any(|i| i.review_cycle_id.as_deref() == Some("RCY-E2E-1"))
    );

    let newer_passed = WorkspaceReviewCycle {
        cycle_id: "RCY-E2E-PASS".into(),
        workspace_id: ws_a.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::WorkTask,
        source_task_id: task_a.task_id.clone(),
        source_item_id: item_a.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Reviewing,
        trigger_tier: ReviewTriggerTier::Tier1,
        trigger_reasons: vec!["code_change".into()],
        review_base_commits: BTreeMap::new(),
        review_target_commits: BTreeMap::new(),
        dirty_fingerprint_before: Some("fp2".into()),
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 1,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        initial_p0_count: 0,
        initial_p1_count: 0,
        initial_p2_count: 0,
        round_metrics: Vec::new(),
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws_a.current_epoch,
        context_revision: ws_a.context_revision,
        created_at: now_utc_str(),
        updated_at: now_utc_str(),
        finished_at: None,
    };
    repo.create_review_cycle_if_clear(&newer_passed)
        .await
        .unwrap();
    repo.complete_review_cycle_passed_and_advance_commits(
        &ws_a.workspace_id,
        &newer_passed.cycle_id,
        taskflow_proto::ReviewVerdict::Lgtm,
        0,
        0,
        0,
        vec![],
        &BTreeMap::new(),
    )
    .await
    .unwrap();

    let todos_after_pass: ListControlTodosResponse = client
        .get(format!("{base_url}/api/v1/todos"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(todos_after_pass.open_total, 5);
    assert!(
        todos_after_pass
            .items
            .iter()
            .all(|i| i.review_cycle_id.as_deref() != Some("RCY-E2E-1"))
    );
    let ov_after_pass: OverviewResponse = client
        .get(format!("{base_url}/api/v1/overview"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov_after_pass.open_todos_total, 5);
    assert_eq!(
        ov_after_pass
            .open_todos_by_workspace
            .get(&ws_a.workspace_id),
        Some(&3)
    );

    shutdown(handle).await;
}

#[tokio::test]
async fn v215_auto_supersede_auto_on_user_turn_and_exclusions() {
    let tmp = TempDir::new().unwrap();
    let admin_tok = "admin-v215-tok";
    let cluster_tok = "cluster-v215-tok";
    let (handle, base_url, db_url) = start_control(tmp.path(), admin_tok, cluster_tok).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let (ws, _) = repo
        .create_workspace(make_ws_req("Lifecycle", "Goal", vec![]), None)
        .await
        .unwrap();
    let ws = bind_ws_to_node(&repo, &ws.workspace_id).await;

    // Seed soft todo #1 + MANUAL_FOLLOWUP.
    let t1: WorkspaceTodoRecord = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::PlanConfirm,
            title: "Old plan".into(),
            summary: String::new(),
            options: vec![],
            priority: Some(TaskPriority::P1),
            session_key: Some("main".into()),
            task_id: None,
            item_id: None,
            turn_index: Some(1),
            draft_id: None,
            dedup_key: Some("plan-1".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let manual: WorkspaceTodoRecord = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::ManualFollowup,
            title: "Keep me".into(),
            summary: String::new(),
            options: vec![],
            priority: Some(TaskPriority::P2),
            session_key: Some("main".into()),
            task_id: None,
            item_id: None,
            turn_index: Some(1),
            draft_id: None,
            dedup_key: Some("manual-1".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Newer soft todo supersedes t1 while keeping manual OPEN.
    let t2: WorkspaceTodoRecord = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::InfoSupplement,
            title: "New info".into(),
            summary: String::new(),
            options: vec![],
            priority: Some(TaskPriority::P1),
            session_key: Some("main".into()),
            task_id: None,
            item_id: None,
            turn_index: Some(2),
            draft_id: None,
            dedup_key: Some("info-2".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let all: ListControlTodosResponse = client
        .get(format!("{base_url}/api/v1/todos?status=ALL"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t1_after = all.items.iter().find(|x| x.todo_id == t1.todo_id).unwrap();
    assert_eq!(t1_after.status, TodoStatus::Superseded);
    assert_eq!(
        t1_after.resolution_kind,
        Some(TodoResolutionKind::AutoSuperseded)
    );

    // Excluded STATE_COMMIT sources must NOT create new todos or resolve t2/manual.
    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Task Excl".into(),
                goal_description: String::new(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let review_item = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            make_acp_item_req(
                "Review Sub",
                AcpDriverConfig {
                    session_key: Some("review-cyc-9".into()),
                    session_mode: SessionMode::MultiTurn,
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();
    let guard_fix_item = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            make_acp_item_req(
                "Guard Fix",
                AcpDriverConfig {
                    session_key: Some("main".into()),
                    session_mode: SessionMode::MultiTurn,
                    guard_auto_fix: Some(taskflow_proto::GuardAutoFixMeta {
                        round: 1,
                        max_rounds: 1,
                        failed_rule_ids: vec!["rust-clippy".into()],
                        source_turn_count: Some(2),
                    }),
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();
    let review_fix_item = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            make_acp_item_req(
                "Review Fix",
                AcpDriverConfig {
                    session_key: Some("main".into()),
                    session_mode: SessionMode::MultiTurn,
                    review_auto_fix: Some(taskflow_proto::ReviewAutoFixMeta {
                        cycle_id: "RCY-9".into(),
                        round: 1,
                        max_rounds: 1,
                        blocking_finding_ids: vec!["F-01".into()],
                        p0_count: 0,
                        p1_count: 1,
                        p2_count: 0,
                        source_turn_count: Some(2),
                    }),
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();

    let tok = ws.instance_token.clone().unwrap_or_default();
    let mut rev = ws.context_revision;
    for (item, reason, st, title) in [
        (
            &review_item,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            "Bad review todo",
        ),
        (
            &guard_fix_item,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            "Bad guard fix todo",
        ),
        (
            &review_fix_item,
            CommitReason::IdleSuspend,
            TaskItemStatus::SessionIdle,
            "Bad review fix todo",
        ),
        (
            &review_fix_item,
            CommitReason::PeriodicSafepoint,
            TaskItemStatus::SessionIdle,
            "Bad safepoint todo",
        ),
    ] {
        rev += 1;
        let r = client
            .post(format!("{base_url}/internal/v1/workspaces/{}/states", ws.workspace_id))
            .header("X-TaskFlow-Cluster-Token", cluster_tok)
            .json(&CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: rev,
                instance_token: tok.clone(),
                git_branch: "master".into(),
                git_commit_sha: "0123456789abcdef0123456789abcdef01234567".into(),
                context_digest_sha256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: None,
                commit_reason: reason,
                item_status: Some(st),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({
                    "turn_count": 3,
                    "turn_harvest": make_harvest_with_notice(&task.task_id, TodoKind::PlanConfirm, title, ""),
                })),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                data_repo_dirty_count: None,
                data_repos_state: vec![],
                runtime_seq: rev as u64,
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
    tokio::time::sleep(Duration::from_millis(350)).await;

    let open_after_excl: ListControlTodosResponse = client
        .get(format!("{base_url}/api/v1/todos?status=OPEN"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        open_after_excl.open_total, 2,
        "excluded sources must not create todos"
    );

    // Pre-todo timestamp does not resolve t2; current timestamp resolves t2 only.
    assert!(
        repo.auto_resolve_session_soft_todos_on_user_turn(
            &ws.workspace_id,
            "main",
            "2000-01-01T00:00:00Z"
        )
        .await
        .unwrap()
        .is_empty()
    );
    let resolved = repo
        .auto_resolve_session_soft_todos_on_user_turn(&ws.workspace_id, "main", &now_utc_str())
        .await
        .unwrap();
    assert_eq!(resolved, vec![t2.todo_id.clone()]);

    let final_open: ListControlTodosResponse = client
        .get(format!("{base_url}/api/v1/todos?status=OPEN"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(final_open.open_total, 1);
    assert_eq!(final_open.items[0].todo_id, manual.todo_id);

    let all_final: ListControlTodosResponse = client
        .get(format!("{base_url}/api/v1/todos?status=ALL"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t2_final = all_final
        .items
        .iter()
        .find(|x| x.todo_id == t2.todo_id)
        .unwrap();
    assert_eq!(t2_final.status, TodoStatus::Resolved);
    assert_eq!(
        t2_final.resolution_kind,
        Some(TodoResolutionKind::AutoOnUserTurn)
    );

    shutdown(handle).await;
}

#[tokio::test]
async fn v215_draft_awaiting_review_manual_completion_invariant() {
    let tmp = TempDir::new().unwrap();
    let admin_tok = "admin-v215-tok";
    let (handle, base_url, db_url) = start_control(tmp.path(), admin_tok, "cluster-v215-tok").await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let (ws, _) = repo
        .create_workspace(make_ws_req("DraftWS", "Goal", vec![]), None)
        .await
        .unwrap();
    let ws = bind_ws_to_node(&repo, &ws.workspace_id).await;
    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Task D".into(),
                goal_description: String::new(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            make_acp_item_req("Item D", AcpDriverConfig::default()),
        )
        .await
        .unwrap();
    let ws_cur = repo.get_workspace(&ws.workspace_id).await.unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_cur.current_epoch,
            context_revision: ws_cur.context_revision + 1,
            instance_token: ws_cur.instance_token.clone().unwrap_or_default(),
            git_branch: "master".into(),
            git_commit_sha: "fedcba9876543210fedcba9876543210fedcba98".into(),
            context_digest_sha256:
                "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210".into(),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: None,
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({ "summary": "done" })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: 99,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        },
    )
    .await
    .unwrap();

    let draft = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "draft body".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Need Manual Acceptance".into()),
            domain: None,
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            matched_workspace_id: None,
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            matched_catalog_rev: None,
            initial_locked_fields: None,
            origin: None,
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: draft.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: ws.workspace_id.clone(),
        task_id: Some(task.task_id.clone()),
        item_id: Some(item.item_id.clone()),
        session_key: Some("main".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();

    let derived_id = format!("derived:DRAFT_AWAITING_REVIEW:{}", draft.draft_id);
    for act in ["resolve", "dismiss"] {
        let r = client
            .post(format!(
                "{base_url}/api/v1/workspaces/{}/todos/{derived_id}/{act}",
                ws.workspace_id
            ))
            .bearer_auth(admin_tok)
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::BAD_REQUEST);
    }

    // Still present until explicit manual draft completion.
    let before: ListControlTodosResponse = client
        .get(format!("{base_url}/api/v1/todos"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(before.open_total, 1);
    assert_eq!(before.items[0].todo_id, derived_id);

    let comp = client
        .post(format!(
            "{base_url}/api/v1/drafts/{}/complete",
            draft.draft_id
        ))
        .bearer_auth(admin_tok)
        .json(&CompleteDraftRequest {
            resolution_summary: Some("human verified".into()),
            complete_acp_session: Some(false),
        })
        .send()
        .await
        .unwrap();
    assert!(comp.status().is_success());

    let after: ListControlTodosResponse = client
        .get(format!("{base_url}/api/v1/todos"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after.open_total, 0);

    shutdown(handle).await;
}

#[tokio::test]
async fn v215_auth_scoped_orchestrator_token_redaction_and_cascade_delete() {
    let tmp = TempDir::new().unwrap();
    let admin_tok = "admin-v215-tok";
    let cluster_tok = "cluster-v215-tok";
    let (handle, base_url, db_url) = start_control(tmp.path(), admin_tok, cluster_tok).await;
    let client = no_proxy_client();
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // Create secret credential and bind to ws_a.
    let secret_val = "sk-super-secret-todo-99999";
    let cred = repo
        .create_credential(CreateCredentialRequest {
            credential_id: None,
            name: "Todo Secret".into(),
            owner_group: "default".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: secret_val.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let (ws_a, _) = repo
        .create_workspace(
            make_ws_req(
                "SecA",
                "Goal A",
                vec![WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::DirectCredential {
                        credential_id: cred.credential_id,
                        alias: "MY_API_TOK".into(),
                        env_aliases: BTreeMap::new(),
                    },
                    read_only_notice: None,
                }],
            ),
            None,
        )
        .await
        .unwrap();
    let (ws_b, _) = repo
        .create_workspace(make_ws_req("SecB", "Goal B", vec![]), None)
        .await
        .unwrap();
    let ws_a = bind_ws_to_node(&repo, &ws_a.workspace_id).await;

    let tok_a = repo.derive_orchestrator_token(&ws_a.workspace_id);

    // Own-workspace orchestrator token creates soft todo with secret + tfo_* token redaction.
    let ok_resp = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws_a.workspace_id
        ))
        .bearer_auth(&tok_a)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::PlanConfirm,
            title: format!("Confirm key {secret_val} and {tok_a}"),
            summary: format!("details with {secret_val} and {tok_a}"),
            options: vec![format!("use {secret_val} / {tok_a}")],
            priority: Some(TaskPriority::P1),
            session_key: Some("main".into()),
            task_id: None,
            item_id: None,
            turn_index: Some(1),
            draft_id: None,
            dedup_key: Some("sec-1".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), reqwest::StatusCode::CREATED);
    let created_txt = ok_resp.text().await.unwrap();
    assert!(
        !created_txt.contains(secret_val),
        "persisted todo leaked secret"
    );
    assert!(
        !created_txt.contains(&tok_a),
        "persisted todo leaked tfo_* orchestrator token"
    );
    let created_td: WorkspaceTodoRecord = serde_json::from_str(&created_txt).unwrap();
    assert_eq!(created_td.created_by, TodoCreatedBy::OrchestratorApi);

    // Resolution note also redacts both bound secrets and tfo_* orchestrator token.
    let resolve_resp = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos/{}/resolve",
            ws_a.workspace_id, created_td.todo_id
        ))
        .bearer_auth(admin_tok)
        .json(&json!({ "note": format!("resolved with {secret_val} and {tok_a}") }))
        .send()
        .await
        .unwrap();
    assert_eq!(resolve_resp.status(), reqwest::StatusCode::OK);
    let resolved_txt = resolve_resp.text().await.unwrap();
    assert!(
        !resolved_txt.contains(secret_val) && !resolved_txt.contains(&tok_a),
        "resolve note leaked secret or orchestrator token: {resolved_txt}"
    );

    // Orchestrator token cannot create MANUAL_FOLLOWUP -> 403 Forbidden.
    let manual_denied = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws_a.workspace_id
        ))
        .bearer_auth(&tok_a)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::ManualFollowup,
            title: "nope".into(),
            summary: String::new(),
            options: vec![],
            priority: None,
            session_key: Some("main".into()),
            task_id: None,
            item_id: None,
            turn_index: None,
            draft_id: None,
            dedup_key: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(manual_denied.status(), reqwest::StatusCode::FORBIDDEN);

    // Cross-workspace orchestrator token -> 403 Forbidden.
    let cross_denied = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws_b.workspace_id
        ))
        .bearer_auth(&tok_a)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::PlanConfirm,
            title: "cross".into(),
            summary: String::new(),
            options: vec![],
            priority: None,
            session_key: Some("main".into()),
            task_id: None,
            item_id: None,
            turn_index: None,
            draft_id: None,
            dedup_key: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(cross_denied.status(), reqwest::StatusCode::FORBIDDEN);

    // review-* session key rejected -> 400.
    let rev_denied = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{}/todos",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::PlanConfirm,
            title: "bad".into(),
            summary: String::new(),
            options: vec![],
            priority: None,
            session_key: Some("review-cyc-1".into()),
            task_id: None,
            item_id: None,
            turn_index: None,
            draft_id: None,
            dedup_key: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(rev_denied.status(), reqwest::StatusCode::BAD_REQUEST);

    // Derived BLOCKED item carrying secret must also be redacted on GET /api/v1/todos.
    let task_sec = repo
        .create_work_task(
            &ws_a.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Task Sec".into(),
                goal_description: String::new(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item_sec = repo
        .create_task_item(
            &ws_a.workspace_id,
            &task_sec.task_id,
            make_acp_item_req("Item Sec", AcpDriverConfig::default()),
        )
        .await
        .unwrap();
    let rep_sec = client
        .post(format!(
            "{base_url}/internal/v1/workspaces/{}/report",
            ws_a.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&ReportWorkspaceStatusRequest {
            epoch: ws_a.current_epoch,
            instance_token: ws_a.instance_token.clone().unwrap_or_default(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(task_sec.task_id),
            active_item_id: Some(item_sec.item_id),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(5),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some(format!("boom {secret_val} {tok_a}")),
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        })
        .send()
        .await
        .unwrap();
    assert!(rep_sec.status().is_success());
    let list_txt = client
        .get(format!("{base_url}/api/v1/todos"))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        list_txt.contains("WORKSPACE_BLOCKED"),
        "expected derived WORKSPACE_BLOCKED todo in response: {list_txt}"
    );
    assert!(
        !list_txt.contains(secret_val),
        "GET /api/v1/todos leaked secret"
    );
    assert!(
        !list_txt.contains(&tok_a),
        "GET /api/v1/todos leaked tfo_* orchestrator token"
    );

    // DELETE workspace cascades persisted todos cleanly.
    let del = client
        .delete(format!(
            "{base_url}/api/v1/workspaces/{}",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert!(del.status().is_success());

    let after_del: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={}&status=ALL",
            ws_a.workspace_id
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(after_del.items.is_empty());

    shutdown(handle).await;

    // Open local mode (empty admin_api_token) must still fail-closed (403) on cross-workspace orchestrator token!
    let tmp_open = TempDir::new().unwrap();
    let (h_open, url_open, db_open) = start_control(tmp_open.path(), "", "").await;
    let repo_open = TaskFlowRepo::connect(&db_open).await.unwrap();
    let (w1, _) = repo_open
        .create_workspace(make_ws_req("Open1", "G1", vec![]), None)
        .await
        .unwrap();
    let (w2, _) = repo_open
        .create_workspace(make_ws_req("Open2", "G2", vec![]), None)
        .await
        .unwrap();
    let tok_w1 = repo_open.derive_orchestrator_token(&w1.workspace_id);
    let soft_body = CreateWorkspaceTodoRequest {
        kind: TodoKind::PlanConfirm,
        title: "cross open".into(),
        summary: String::new(),
        options: vec![],
        priority: None,
        session_key: Some("main".into()),
        task_id: None,
        item_id: None,
        turn_index: None,
        draft_id: None,
        dedup_key: None,
    };
    let manual_body = CreateWorkspaceTodoRequest {
        kind: TodoKind::ManualFollowup,
        title: "manual open".into(),
        summary: String::new(),
        options: vec![],
        priority: None,
        session_key: Some("main".into()),
        task_id: None,
        item_id: None,
        turn_index: None,
        draft_id: None,
        dedup_key: None,
    };
    // Case-insensitive BEARER cross-workspace -> 403.
    let open_cross = client
        .post(format!(
            "{url_open}/api/v1/workspaces/{}/todos",
            w2.workspace_id
        ))
        .header("Authorization", format!("BEARER {tok_w1}"))
        .json(&soft_body)
        .send()
        .await
        .unwrap();
    assert_eq!(open_cross.status(), reqwest::StatusCode::FORBIDDEN);
    // Case-insensitive BEARER valid own-workspace token cannot create MANUAL_FOLLOWUP -> 403.
    let open_manual_denied = client
        .post(format!(
            "{url_open}/api/v1/workspaces/{}/todos",
            w1.workspace_id
        ))
        .header("Authorization", format!("BEARER {tok_w1}"))
        .json(&manual_body)
        .send()
        .await
        .unwrap();
    assert_eq!(open_manual_denied.status(), reqwest::StatusCode::FORBIDDEN);
    // Arbitrary/empty Bearer and empty/wrong X-TaskFlow-Orchestrator-Token in open mode -> 403.
    for (hdr, val) in [
        ("Authorization", "Bearer wrong-token"),
        ("Authorization", "Bearer "),
        ("X-TaskFlow-Orchestrator-Token", ""),
        ("X-TaskFlow-Orchestrator-Token", "wrong-token"),
    ] {
        let resp = client
            .post(format!(
                "{url_open}/api/v1/workspaces/{}/todos",
                w1.workspace_id
            ))
            .header(hdr, val)
            .json(&manual_body)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::FORBIDDEN,
            "expected 403 for {hdr}: {val:?} in open mode"
        );
    }
    // No auth headers in open local mode still allows AdminUi MANUAL_FOLLOWUP -> 201.
    let open_admin_ok = client
        .post(format!(
            "{url_open}/api/v1/workspaces/{}/todos",
            w1.workspace_id
        ))
        .json(&manual_body)
        .send()
        .await
        .unwrap();
    assert_eq!(open_admin_ok.status(), reqwest::StatusCode::CREATED);
    let open_admin_td: WorkspaceTodoRecord = open_admin_ok.json().await.unwrap();
    assert_eq!(open_admin_td.created_by, TodoCreatedBy::AdminUi);
    shutdown(h_open).await;
}

#[derive(Clone, Default)]
struct MockTodoAgentRecorder {
    events: Arc<Mutex<Vec<(String, String)>>>,
}

impl MockTodoAgentRecorder {
    fn prompts(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k != "append_turn")
            .map(|(_, p)| p.clone())
            .collect()
    }

    fn append_prompts(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k == "append_turn")
            .map(|(_, p)| p.clone())
            .collect()
    }
}

struct MockTodoTunnelGuard {
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for MockTodoTunnelGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn spawn_mock_todo_agent_tunnel(
    client: &reqwest::Client,
    ctrl_url: &str,
    node_id: &str,
    admin_tok: &str,
    cluster_tok: &str,
) -> (MockTodoAgentRecorder, MockTodoTunnelGuard) {
    let rec = MockTodoAgentRecorder::default();
    let rt_node_id = node_id.to_string();

    async fn handle_activate(
        AxumState(rec): AxumState<MockTodoAgentRecorder>,
        Json(req): Json<ActivateWorkspaceRequest>,
    ) -> Json<ActivateWorkspaceResponse> {
        if let Some(ref item) = req.runtime_spec.active_item
            && let Some(cfg) = item.acp_driver_config()
        {
            rec.events
                .lock()
                .unwrap()
                .push(("activate".to_string(), cfg.prompt));
        }
        let status = if req.runtime_spec.active_item.is_some() {
            WorkspaceStatus::Active
        } else {
            WorkspaceStatus::Idle
        };
        Json(ActivateWorkspaceResponse {
            workspace_id: req.workspace_id,
            epoch: req.new_epoch,
            git_branch: req.source_branch.unwrap_or_else(|| "main".to_string()),
            checked_out_sha: req.checkout_sha.unwrap_or_else(|| "a".repeat(40)),
            context_digest_sha256: req
                .expected_context_digest
                .unwrap_or_else(|| "b".repeat(64)),
            context_revision: req.expected_context_revision.unwrap_or(1),
            status,
            pid: None,
            active_data_dir: None,
            data_repo_branch: None,
            checked_out_data_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: Vec::new(),
        })
    }

    async fn handle_action(
        AxumPath(ws_id): AxumPath<String>,
        Json(req): Json<AgentWorkspaceActionRequest>,
    ) -> Json<AgentWorkspaceActionResponse> {
        let target_status = if req.action == WorkspaceAction::Pause {
            WorkspaceStatus::Paused
        } else {
            WorkspaceStatus::Idle
        };
        Json(AgentWorkspaceActionResponse {
            workspace_id: ws_id,
            status: target_status,
            commit_sha: Some("deadbeef".to_string()),
            context_digest_sha256: None,
        })
    }

    async fn handle_execute(
        AxumState(rec): AxumState<MockTodoAgentRecorder>,
        AxumPath(_ws_id): AxumPath<String>,
        Json(req): Json<ExecuteWorkspaceItemRequest>,
    ) -> (StatusCode, Json<Value>) {
        let prompt = req
            .item
            .acp_driver_config()
            .map(|c| c.prompt)
            .unwrap_or_else(|| req.item.exec_command.clone());
        rec.events
            .lock()
            .unwrap()
            .push(("execute".to_string(), prompt));
        (StatusCode::ACCEPTED, Json(json!({ "accepted": true })))
    }

    async fn handle_input(
        AxumState(rec): AxumState<MockTodoAgentRecorder>,
        AxumPath(_ws_id): AxumPath<String>,
        Json(cmd): Json<WorkspaceInputCommand>,
    ) -> (StatusCode, Json<Value>) {
        match cmd.payload {
            WorkspaceInputPayload::SendTurn { prompt, .. } => {
                rec.events
                    .lock()
                    .unwrap()
                    .push(("send_turn".to_string(), prompt));
            }
            WorkspaceInputPayload::AppendTurn {
                session_key,
                prompt,
                ..
            } => {
                rec.events
                    .lock()
                    .unwrap()
                    .push(("append_turn".to_string(), format!("{session_key}:{prompt}")));
            }
            _ => {}
        }
        (
            StatusCode::OK,
            Json(
                serde_json::to_value(WorkspaceInputAck {
                    accepted: true,
                    deduplicated: false,
                    epoch: cmd.expected_epoch,
                    created_item_ids: Vec::new(),
                })
                .unwrap(),
            ),
        )
    }

    let handle_runtime = move |AxumPath(ws_id): AxumPath<String>| {
        let nid = rt_node_id.clone();
        async move {
            Json(HostedWorkspaceSnapshot {
                workspace_id: ws_id,
                node_id: nid,
                epoch: 1,
                workspace_status: WorkspaceStatus::Idle,
                local_context_revision: 1,
                active_task_id: None,
                active_item_id: None,
                active_stage_name: None,
                live_progress_pct: 0,
                driver_mode: Some(ExecutionDriverMode::AcpAgent),
                child_pid: None,
                oldest_buffered_seq: 0,
                latest_output_seq: 0,
                recent_output_tail: Vec::new(),
                pending_interaction: None,
                items_runtime_summary: Default::default(),
                sessions: Vec::new(),
                shared_facts_pending: None,
                last_activity_at: "2026-12-23T10:00:00Z".to_string(),
            })
        }
    };

    let app = Router::new()
        .route("/agent/v1/workspaces/activate", post(handle_activate))
        .route("/agent/v1/workspaces/{ws_id}/action", post(handle_action))
        .route(
            "/agent/v1/workspaces/{ws_id}/items/execute",
            post(handle_execute),
        )
        .route("/agent/v1/workspaces/{ws_id}/input", post(handle_input))
        .route("/agent/v1/workspaces/{ws_id}/runtime", get(handle_runtime))
        .with_state(rec.clone());

    client
        .post(format!("{ctrl_url}/api/v1/nodes"))
        .bearer_auth(admin_tok)
        .json(&json!({
            "node_id": node_id,
            "name": "Mock ACP Tunnel V215",
            "endpoint": format!("tunnel://{node_id}"),
            "zone": "AZ-1",
            "capability_tags": ["Process", "acp:agy"],
            "max_slots": 4,
            "disk_total_mb": 50000,
            "disk_used_mb": 1000
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    client
        .post(format!("{ctrl_url}/internal/v1/nodes/{node_id}/heartbeat"))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: Vec::new(),
            host_info: None,
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let cancel = CancellationToken::new();
    let cfg = AgentTunnelClientConfig {
        control_url: ctrl_url.to_string(),
        node_id: node_id.to_string(),
        cluster_token: cluster_tok.to_string(),
        agent_version: "0.2.0-test".to_string(),
    };
    let cancel_child = cancel.clone();
    let task = tokio::spawn(async move {
        run_tunnel_client_loop(cfg, app, cancel_child).await;
    });

    for _ in 0..80 {
        let nodes: Vec<WorkerNodeView> = client
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if nodes.iter().any(|n| {
            n.node.node_id == node_id
                && n.connection_mode == NodeConnectionMode::Tunnel
                && n.tunnel_connected
                && n.node.health_status == NodeHealthStatus::Healthy
        }) {
            return (
                rec,
                MockTodoTunnelGuard {
                    cancel,
                    task: Some(task),
                },
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("mock tunnel agent {node_id} did not connect tunnel in time");
}

async fn wait_for_running_item_v215(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws_id: &str,
    admin_tok: &str,
) -> (Workspace, String, String) {
    for _ in 0..80 {
        let detail: WorkspaceDetailResponse = client
            .get(format!("{ctrl_url}/api/v1/workspaces/{ws_id}"))
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(it) = detail
            .items
            .iter()
            .find(|it| it.status == TaskItemStatus::Running)
        {
            return (detail.workspace, it.task_id.clone(), it.item_id.clone());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for Running item in workspace {ws_id}");
}

#[allow(clippy::too_many_arguments)]
async fn commit_idle_harvest_v215(
    client: &reqwest::Client,
    ctrl_url: &str,
    ws: &Workspace,
    cluster_tok: &str,
    task_id: &str,
    item_id: &str,
    turn_count: u32,
    stop_reason: &str,
    notice_kind: TodoKind,
    title: &str,
) {
    let rev = ws.context_revision + 1;
    let resp = client
        .post(format!(
            "{ctrl_url}/internal/v1/workspaces/{}/states",
            ws.workspace_id
        ))
        .header("X-TaskFlow-Cluster-Token", cluster_tok)
        .json(&CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: rev,
            instance_token: ws.instance_token.clone().unwrap_or_default(),
            git_branch: "main".into(),
            git_commit_sha: "a".repeat(40),
            context_digest_sha256: "b".repeat(64),
            trigger_task_id: Some(task_id.to_string()),
            trigger_item_id: Some(item_id.to_string()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: ws.assigned_node_id.clone(),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "turn_count": turn_count,
                "stop_reason": stop_reason,
                "turn_harvest": make_harvest_with_notice(task_id, notice_kind, title, "choose option"),
            })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![],
            runtime_seq: ws.runtime_seq + 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            turn_telemetry: None,
            diagnostic_snapshot: None,
            data_repo_export_snapshots: vec![],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
}

#[tokio::test]
async fn v215_real_http_turns_and_queued_dispatch_auto_resolve_e2e() {
    let tmp = TempDir::new().unwrap();
    let admin_tok = "admin-v215-turns";
    let cluster_tok = "cluster-v215-turns";
    let (handle, base_url, _db_url) = start_control(tmp.path(), admin_tok, cluster_tok).await;
    let client = no_proxy_client();
    let (rec, _tunnel) = spawn_mock_todo_agent_tunnel(
        &client,
        &base_url,
        "node-v215-tunnel",
        admin_tok,
        cluster_tok,
    )
    .await;

    let mut ws_req = make_ws_req("LiveTodoWS", "Verify v2.15 HTTP turns auto-resolve", vec![]);
    ws_req.affinity_tags = vec!["Process".into()];
    let ws_created: Workspace = client
        .post(format!("{base_url}/api/v1/workspaces"))
        .bearer_auth(admin_tok)
        .json(&ws_req)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_id = ws_created.workspace_id.clone();

    // 1. stop_reason = "cancelled" must NOT create a soft todo.
    let turn1: SubmitWorkspaceTurnResponse = client
        .post(format!("{base_url}/api/v1/workspaces/{ws_id}/turns"))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "turn 1".into(),
            session_key: Some("main".into()),
            agent_profile: Some("agy".into()),
            permission_mode: Some(AcpPermissionMode::AutoInWorkspace),
            model: None,
            thought_level: None,
            target_node_id: Some("node-v215-tunnel".into()),
            idempotency_key: None,
            attachments: vec![],
            queue_if_busy: false,
            urgent: false,
            append_if_active: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws1, task_id, item_id) =
        wait_for_running_item_v215(&client, &base_url, &ws_id, admin_tok).await;
    assert_eq!(task_id, turn1.task_id);
    assert_eq!(item_id, turn1.item_id);
    commit_idle_harvest_v215(
        &client,
        &base_url,
        &ws1,
        cluster_tok,
        &task_id,
        &item_id,
        1,
        "cancelled",
        TodoKind::PlanConfirm,
        "Cancelled ghost todo",
    )
    .await;
    let after_cancel: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={ws_id}&status=OPEN"
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        after_cancel.open_total, 0,
        "cancelled stop_reason must not persist a soft todo"
    );

    // 2. Zero-race STATE_COMMIT -> immediate GET & POST /turns resolves soft todo while keeping MANUAL_FOLLOWUP.
    let manual_td: WorkspaceTodoRecord = client
        .post(format!("{base_url}/api/v1/workspaces/{ws_id}/todos"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::ManualFollowup,
            title: "Keep manual reminder".into(),
            summary: String::new(),
            options: vec![],
            priority: Some(TaskPriority::P2),
            session_key: Some("main".into()),
            task_id: None,
            item_id: None,
            turn_index: None,
            draft_id: None,
            dedup_key: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let _turn2: SubmitWorkspaceTurnResponse = client
        .post(format!("{base_url}/api/v1/workspaces/{ws_id}/turns"))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "turn 2".into(),
            session_key: Some("main".into()),
            agent_profile: Some("agy".into()),
            permission_mode: Some(AcpPermissionMode::AutoInWorkspace),
            model: None,
            thought_level: None,
            target_node_id: Some("node-v215-tunnel".into()),
            idempotency_key: None,
            attachments: vec![],
            queue_if_busy: false,
            urgent: false,
            append_if_active: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let (ws2, _, _) = wait_for_running_item_v215(&client, &base_url, &ws_id, admin_tok).await;
    commit_idle_harvest_v215(
        &client,
        &base_url,
        &ws2,
        cluster_tok,
        &task_id,
        &item_id,
        2,
        "end_turn",
        TodoKind::PlanConfirm,
        "Confirm Plan 2",
    )
    .await;

    // NO sleep: todo must already be visible immediately after STATE_COMMIT 201.
    let imm_open: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={ws_id}&status=OPEN"
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        imm_open.open_total, 2,
        "expected soft + manual open right after STATE_COMMIT"
    );
    let plan2_id = imm_open
        .items
        .iter()
        .find(|i| i.title == "Confirm Plan 2")
        .expect("Confirm Plan 2 missing right after STATE_COMMIT")
        .todo_id
        .clone();

    // Immediately submit Turn 3 -> auto-resolves Confirm Plan 2, preserves MANUAL_FOLLOWUP.
    let _turn3: SubmitWorkspaceTurnResponse = client
        .post(format!("{base_url}/api/v1/workspaces/{ws_id}/turns"))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "approve plan 2".into(),
            session_key: Some("main".into()),
            agent_profile: Some("agy".into()),
            permission_mode: Some(AcpPermissionMode::AutoInWorkspace),
            model: None,
            thought_level: None,
            target_node_id: Some("node-v215-tunnel".into()),
            idempotency_key: None,
            attachments: vec![],
            queue_if_busy: false,
            urgent: false,
            append_if_active: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let after_turn3_open: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={ws_id}&status=OPEN"
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_turn3_open.open_total, 1);
    assert_eq!(after_turn3_open.items[0].todo_id, manual_td.todo_id);
    let after_turn3_all: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={ws_id}&status=ALL"
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let plan2_rec = after_turn3_all
        .items
        .iter()
        .find(|i| i.todo_id == plan2_id)
        .unwrap();
    assert_eq!(plan2_rec.status, TodoStatus::Resolved);
    assert_eq!(
        plan2_rec.resolution_kind,
        Some(TodoResolutionKind::AutoOnUserTurn)
    );

    // 3. Pre-queued turn submitted before Turn 3 ends must NOT auto-resolve Turn 3's new soft todo.
    let (ws3, _, _) = wait_for_running_item_v215(&client, &base_url, &ws_id, admin_tok).await;
    let prompts_before_queue = rec.prompts().len();
    let queued_resp: SubmitWorkspaceTurnResponse = client
        .post(format!("{base_url}/api/v1/workspaces/{ws_id}/turns"))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "pre-queued turn 3b".into(),
            session_key: Some("main".into()),
            agent_profile: Some("agy".into()),
            permission_mode: Some(AcpPermissionMode::AutoInWorkspace),
            model: None,
            thought_level: None,
            target_node_id: Some("node-v215-tunnel".into()),
            idempotency_key: None,
            attachments: vec![],
            queue_if_busy: true,
            urgent: false,
            append_if_active: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(queued_resp.dispatched_action, "QUEUED");
    let qt_created_at = queued_resp.queued_turn.as_ref().unwrap().created_at.clone();

    tokio::time::sleep(Duration::from_millis(15)).await;
    commit_idle_harvest_v215(
        &client,
        &base_url,
        &ws3,
        cluster_tok,
        &task_id,
        &item_id,
        3,
        "end_turn",
        TodoKind::PlanConfirm,
        "Confirm Plan 3",
    )
    .await;

    // Wait for the pre-queued turn to auto-dispatch to the mock Agent.
    let mut dispatched = false;
    for _ in 0..80 {
        if rec.prompts().len() > prompts_before_queue {
            dispatched = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(dispatched, "pre-queued turn 3b did not auto-dispatch");
    let _ = wait_for_running_item_v215(&client, &base_url, &ws_id, admin_tok).await;

    let open_after_prequeued: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={ws_id}&status=OPEN"
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let plan3_item = open_after_prequeued
        .items
        .iter()
        .find(|i| i.title == "Confirm Plan 3")
        .expect("pre-queued turn must NOT auto-resolve newer soft todo Confirm Plan 3");
    assert!(
        chrono::DateTime::parse_from_rfc3339(&qt_created_at).unwrap()
            < chrono::DateTime::parse_from_rfc3339(&plan3_item.created_at).unwrap(),
        "expected queued_turn.created_at ({qt_created_at}) < plan3.created_at ({})",
        plan3_item.created_at
    );
    let plan3_id = plan3_item.todo_id.clone();

    // 4a. APPENDED_ACTIVE auto-resolves Confirm Plan 3 while preserving MANUAL_FOLLOWUP.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let append_resp: SubmitWorkspaceTurnResponse = client
        .post(format!("{base_url}/api/v1/workspaces/{ws_id}/turns"))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "append live answer 3".into(),
            session_key: Some("main".into()),
            agent_profile: Some("agy".into()),
            permission_mode: Some(AcpPermissionMode::AutoInWorkspace),
            model: None,
            thought_level: None,
            target_node_id: Some("node-v215-tunnel".into()),
            idempotency_key: None,
            attachments: vec![],
            queue_if_busy: true,
            urgent: false,
            append_if_active: true,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(append_resp.dispatched_action, "APPENDED_ACTIVE");
    assert!(
        rec.append_prompts()
            .iter()
            .any(|p| p == "main:append live answer 3")
    );
    let after_append_all: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={ws_id}&status=ALL"
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let plan3_after = after_append_all
        .items
        .iter()
        .find(|i| i.todo_id == plan3_id)
        .unwrap();
    assert_eq!(plan3_after.status, TodoStatus::Resolved);
    assert_eq!(
        plan3_after.resolution_kind,
        Some(TodoResolutionKind::AutoOnUserTurn)
    );
    assert!(
        after_append_all
            .items
            .iter()
            .any(|i| i.todo_id == manual_td.todo_id && i.status == TodoStatus::Open)
    );

    // 4b. PROMOTED_AND_APPENDED auto-resolves prior soft todo while preserving MANUAL_FOLLOWUP.
    let info4: WorkspaceTodoRecord = client
        .post(format!("{base_url}/api/v1/workspaces/{ws_id}/todos"))
        .bearer_auth(admin_tok)
        .json(&CreateWorkspaceTodoRequest {
            kind: TodoKind::InfoSupplement,
            title: "Need info 4".into(),
            summary: String::new(),
            options: vec![],
            priority: Some(TaskPriority::P1),
            session_key: Some("main".into()),
            task_id: None,
            item_id: None,
            turn_index: Some(4),
            draft_id: None,
            dedup_key: Some("info-4".into()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let queued4: SubmitWorkspaceTurnResponse = client
        .post(format!("{base_url}/api/v1/workspaces/{ws_id}/turns"))
        .bearer_auth(admin_tok)
        .json(&SubmitWorkspaceTurnRequest {
            prompt: "promote me live 4".into(),
            session_key: Some("main".into()),
            agent_profile: Some("agy".into()),
            permission_mode: Some(AcpPermissionMode::AutoInWorkspace),
            model: None,
            thought_level: None,
            target_node_id: Some("node-v215-tunnel".into()),
            idempotency_key: None,
            attachments: vec![],
            queue_if_busy: true,
            urgent: false,
            append_if_active: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(queued4.dispatched_action, "QUEUED");
    let qid4 = queued4.queued_turn.unwrap().queue_id;
    let promoted: PromoteWorkspaceQueuedTurnResponse = client
        .post(format!(
            "{base_url}/api/v1/workspaces/{ws_id}/queued-turns/{qid4}/promote"
        ))
        .bearer_auth(admin_tok)
        .json(&json!({ "delivery_mode": "APPEND_ACTIVE" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(promoted.action, "PROMOTED_AND_APPENDED");
    let after_promote_all: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={ws_id}&status=ALL"
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let info4_after = after_promote_all
        .items
        .iter()
        .find(|i| i.todo_id == info4.todo_id)
        .unwrap();
    assert_eq!(info4_after.status, TodoStatus::Resolved);
    assert_eq!(
        info4_after.resolution_kind,
        Some(TodoResolutionKind::AutoOnUserTurn)
    );
    let open_final: ListControlTodosResponse = client
        .get(format!(
            "{base_url}/api/v1/todos?workspace_id={ws_id}&status=OPEN"
        ))
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(open_final.open_total, 1);
    assert_eq!(open_final.items[0].todo_id, manual_td.todo_id);

    shutdown(handle).await;
}
