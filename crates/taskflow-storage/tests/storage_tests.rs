use serde_json::json;
use std::collections::{BTreeMap, HashSet};
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, ArtifactEntry, CommitReason, CommitWorkspaceStateRequest,
    CreateCredentialRequest, CreateNodeRequest, CreateTaskItemRequest, CreateWorkTaskRequest,
    CreateWorkspaceRequest, CredentialSecretPayload, DataRepoConfig, DataRepoRole,
    DataRepoRuntimeState, DataRepoSyncPolicy, DataRootInfo, DataStoreLayoutMode, DiskPartitionInfo,
    DraftDispatchMode, DraftDomain, DraftKind, DraftSource, ExecutionDriverMode, GitRepoSource,
    GuardAutoFixMeta, GuardEnforcementMode, GuardRunEvidence, GuardRunStatus, HostInfo,
    HostedWorkspaceReport, HostingMode, InteractionPromptKind, InteractionTimeoutPolicy,
    MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES, MAX_QUEUED_TURN_PROMPT_BYTES, MigrateWorkspaceRequest,
    MigrationMode, MigrationPhase, NodeAdminStatus, NodeHealthStatus, NodeHeartbeatRequest,
    PatchNodeRequest, PatchWorkspaceRequest, PendingInteraction, PlatformArtifacts,
    ProcessDataStoreConfig, ProposedTaskItem, ReleaseManifest, ReportWorkspaceStatusRequest,
    RolloutStrategy, SessionMode, TaskFlowError, TaskItemAction, TaskItemStatus, TaskPriority,
    TaskStatus, TurnAttachmentRef, TurnHarvestDeliverables, TurnHarvestRecord, UpdateJob,
    UpdateJobStatus, UpdateRole, UpdateRollout, UpdateRolloutStatus, WorkspaceAction,
    WorkspaceQueuedTurnStatus, WorkspaceRetentionPolicy, WorkspaceStatus,
};
use taskflow_storage::{
    AtomicAcpTurnDraftDispatch, CreateDraftRecord, DeliveryMdClearTarget, DeliveryMdClearTargetEx,
    DraftDispatchRecord, EnqueueWorkspaceQueuedTurnInput, TaskFlowRepo,
};

fn sha1_hex(ch: char) -> String {
    std::iter::repeat_n(ch, 40).collect()
}

fn sha256_hex(ch: char) -> String {
    std::iter::repeat_n(ch, 64).collect()
}

struct TempDirGuard(std::path::PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("{prefix}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn workspace_three_tier_dag_rollup_migration_and_fencing() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // Register Linux and Windows healthy nodes.
    let node_a = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-a".into()),
            name: "Node A Linux".into(),
            endpoint: "http://127.0.0.1:9001".into(),
            zone: "AZ-1".into(),
            capability_tags: vec!["GPU".into()],
            max_slots: 4,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo {
                os_family: "linux".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();
    assert_eq!(node_a.available_slots, 4);

    let node_b = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-b".into()),
            name: "Node B Linux".into(),
            endpoint: "http://127.0.0.1:9002".into(),
            zone: "AZ-2".into(),
            capability_tags: vec!["GPU".into()],
            max_slots: 2,
            disk_total_mb: 20000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo {
                os_family: "linux".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();
    assert_eq!(node_b.available_slots, 2);

    let node_win = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-win".into()),
            name: "Node Windows".into(),
            endpoint: "http://127.0.0.1:9003".into(),
            zone: "AZ-WIN".into(),
            capability_tags: vec![],
            max_slots: 2,
            disk_total_mb: 20000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo {
                os_family: "windows".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();
    assert_eq!(node_win.available_slots, 2);

    // Create Workspace with retention policy validation & idempotency key.
    let bad_ws = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Bad Path".into(),
                owner_group: "default".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
                    allow_globs: vec!["../secret.txt".into()],
                    deny_globs: vec![],
                    max_file_size_bytes: None,
                    total_max_bytes: None,
                    max_file_count: None,
                },
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await;
    assert!(matches!(bad_ws, Err(TaskFlowError::InvalidRequest(_))));

    let ws_req = CreateWorkspaceRequest {
        workspace_id: Some("WS-TEST-001".into()),
        name: "Rule Engine Workspace".into(),
        owner_group: "risk".into(),
        common_goal: "Build & validate risk engine".into(),
        retention_policy: WorkspaceRetentionPolicy::GoalDeclaredFiles {
            allow_globs: vec!["deliverables/*.json".into()],
            deny_globs: vec!["**/*.tmp".into()],
            max_file_size_bytes: Some(1024 * 1024),
            total_max_bytes: Some(10 * 1024 * 1024),
            max_file_count: Some(10),
        },
        git_source: GitRepoSource::BuiltinManaged {
            base_ref: "main".into(),
        },
        default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
        allow_auto_plan_mutation: false,
        priority: TaskPriority::P1,
        required_slots: 2,
        disk_quota_mb: 2048,
        affinity_tags: vec!["GPU".into()],
        routing_keywords: vec![],
        assigned_node_id: None,
        work_dir: None,
        seed_files: vec![],
        process_data_store: None,
        resource_bindings: vec![],
        governance_bindings: vec![],
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        auto_review_override: None,
    };
    let (ws, created1) = repo
        .create_workspace(ws_req.clone(), Some("req-ws-1"))
        .await
        .unwrap();
    assert!(created1);
    let (ws_dup, created2) = repo
        .create_workspace(ws_req, Some("req-ws-1"))
        .await
        .unwrap();
    assert!(!created2);
    assert_eq!(ws.workspace_id, ws_dup.workspace_id);
    assert_eq!(ws.status, WorkspaceStatus::Unbound);

    // L2 WorkTask + L3 TaskItem DAG validation.
    let task1 = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: Some("TSK-1".into()),
                seq_order: Some(1),
                name: "Stage 1".into(),
                goal_description: "Prepare".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();

    let item1 = repo
        .create_task_item(
            &ws.workspace_id,
            &task1.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "Init step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::StructuredIpc,
                driver_config: None,
                exec_command: "step1".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(item1.status, TaskItemStatus::Ready);

    let item2 = repo
        .create_task_item(
            &ws.workspace_id,
            &task1.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-2".into()),
                step_index: Some(2),
                depends_on: vec!["ITM-1".into()],
                name: "Run benchmark".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "step2".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(item2.status, TaskItemStatus::Pending);

    // Cycle check: ITM-1 -> ITM-2 -> ITM-1 must fail.
    let cycle_err = repo
        .patch_task_item(
            "ITM-1",
            taskflow_proto::PatchTaskItemRequest {
                depends_on: Some(vec!["ITM-2".into()]),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(cycle_err, Err(TaskFlowError::InvalidRequest(_))));

    // Next runnable item is strictly ITM-1.
    let (_, next) = repo
        .next_runnable_item(&ws.workspace_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.item_id, "ITM-1");

    // Dispatch to node-a -> epoch 1.
    let order1 = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-a".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "initial dispatch".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order1.order_id,
            Some("node-a"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &order1.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(ws.current_epoch, 1);
    let tok1 = ws.instance_token.clone().unwrap();

    // Cross-OS migration to Windows while cross_platform=false items remain must fail!
    let cross_os_err = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-win".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bad os".into(),
                force_takeover: false,
            },
        )
        .await;
    assert!(matches!(
        cross_os_err,
        Err(TaskFlowError::CrossOsIncompatible(_))
    ));

    // Commit ITM-1 completion -> promotes ITM-2 to READY and rolls up task progress to 50%.
    let st1 = repo
        .commit_authoritative_state(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: 1,
                context_revision: 1,
                instance_token: tok1.clone(),
                git_branch: "ws/WS-TEST-001/epoch-1".into(),
                git_commit_sha: sha1_hex('a'),
                context_digest_sha256: sha256_hex('b'),
                trigger_task_id: Some("TSK-1".into()),
                trigger_item_id: Some("ITM-1".into()),
                active_item_cursor: json!({ "done": true }),
                purged_ephemeral_count: 3,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-a".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({"tps": 55000})),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 0,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(st1.purged_ephemeral_count, 3);
    let item2_after = repo.get_task_item("ITM-2").await.unwrap();
    assert_eq!(item2_after.status, TaskItemStatus::Ready);
    let task1_after = repo.get_work_task("TSK-1").await.unwrap();
    assert_eq!(task1_after.progress_pct, 50);
    assert_eq!(task1_after.status, TaskStatus::InProgress);

    // Submit proposal & approve it -> creates ITM-3 and clears pending interaction.
    repo.submit_proposals(
        &ws.workspace_id,
        1,
        &tok1,
        &PendingInteraction {
            interaction_id: "INT-PROP-1".into(),
            workspace_id: ws.workspace_id.clone(),
            task_id: "TSK-1".into(),
            item_id: "ITM-2".into(),
            prompt_message: "Approve extra validation step?".into(),
            prompt_kind: InteractionPromptKind::ApproveProposedItems {
                proposed_items: vec![ProposedTaskItem {
                    proposal_key: "extra_check".into(),
                    target_task_id: Some("TSK-1".into()),
                    name: "Extra Verification".into(),
                    exec_command: "verify_extra".into(),
                    driver_mode: ExecutionDriverMode::PtyConsole,
                    driver_config: None,
                    depends_on: vec!["ITM-2".into()],
                    reason: "Recommended".into(),
                    resumable: false,
                    cross_platform: true,
                }],
            },
            timeout_policy: InteractionTimeoutPolicy::KeepWaiting,
            requested_at: "2026-12-05T00:00:00Z".into(),
            deadline_at: None,
        },
    )
    .await
    .unwrap();
    let ws_await = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_await.status, WorkspaceStatus::AwaitingInput);

    let approved = repo
        .accept_proposed_items(
            &ws.workspace_id,
            "TSK-1",
            &[ProposedTaskItem {
                proposal_key: "extra_check".into(),
                target_task_id: Some("TSK-1".into()),
                name: "Extra Verification".into(),
                exec_command: "verify_extra".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                depends_on: vec!["ITM-2".into()],
                reason: "Recommended".into(),
                resumable: false,
                cross_platform: true,
            }],
            &["extra_check".into()],
        )
        .await
        .unwrap();
    assert_eq!(approved.len(), 1);

    // Pause ITM-2 then skip ITM-2 & new item -> Task & Workspace become COMPLETED.
    repo.apply_task_item_action("ITM-2", TaskItemAction::Pause, None)
        .await
        .unwrap();
    repo.apply_task_item_action("ITM-2", TaskItemAction::Skip, None)
        .await
        .unwrap();
    repo.apply_task_item_action(&approved[0].item_id, TaskItemAction::Skip, None)
        .await
        .unwrap();
    let ws_done = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_done.status, WorkspaceStatus::Completed);

    // Node A heartbeat fencing check on stale epoch.
    let hb = repo
        .record_heartbeat(
            "node-a",
            NodeHeartbeatRequest {
                report_seq: 1,
                cpu_usage_pct: 10.0,
                mem_usage_pct: 20.0,
                disk_total_mb: 50000,
                disk_used_mb: 2000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: 1,
                    instance_token: tok1.clone(),
                    status: WorkspaceStatus::Active,
                    active_item_id: Some("ITM-2".into()),
                    local_context_revision: 1,
                    local_head_sha: Some(sha1_hex('a')),
                    has_active_execution: true,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    // Since workspace reached COMPLETED, node-a's running report should be fenced!
    assert_eq!(
        hb.response.fenced_workspace_ids,
        vec![ws.workspace_id.clone()]
    );
}

#[tokio::test]
async fn migration_handover_gc_and_slot_checks() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n1".into()),
        name: "N1".into(),
        endpoint: "http://127.0.0.1:9101".into(),
        zone: "Z1".into(),
        capability_tags: vec![],
        max_slots: 2,
        disk_total_mb: 10000,
        disk_used_mb: 1000,
        host_info: None,
    })
    .await
    .unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n2".into()),
        name: "N2".into(),
        endpoint: "http://127.0.0.1:9102".into(),
        zone: "Z1".into(),
        capability_tags: vec![],
        max_slots: 2,
        disk_total_mb: 10000,
        disk_used_mb: 1000,
        host_info: None,
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-MIG-1".into()),
                name: "MigWS".into(),
                owner_group: "ops".into(),
                common_goal: "Migrate cleanly".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let d_order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n1".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "dispatch".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &d_order.order_id,
            Some("n1"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &d_order.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();

    // Migrate n1 -> n2
    let m_order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n2".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "drain".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws2, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &m_order.order_id,
            Some("n2"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    assert_eq!(ws2.current_epoch, 2);

    // n2 heartbeat closes ACTIVATING_TARGET -> SUCCEEDED + schedules source GC.
    let hb = repo
        .record_heartbeat(
            "n2",
            NodeHeartbeatRequest {
                report_seq: 1,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 5.0,
                disk_total_mb: 10000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: 2,
                    instance_token: ws2.instance_token.clone().unwrap(),
                    status: WorkspaceStatus::Active,
                    active_item_id: None,
                    local_context_revision: 0,
                    local_head_sha: None,
                    has_active_execution: false,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hb.response.completed_migrations,
        vec![m_order.order_id.clone()]
    );
    assert_eq!(hb.gc_targets.len(), 1);
    assert_eq!(hb.gc_targets[0].from_epoch, 1);

    // Workspace action pause/resume check.
    repo.apply_workspace_action(&ws.workspace_id, WorkspaceAction::Pause, None, None)
        .await
        .unwrap();
    let ws_p = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_p.status, WorkspaceStatus::Paused);
    repo.apply_workspace_action(&ws.workspace_id, WorkspaceAction::Resume, None, None)
        .await
        .unwrap();
    let ws_r = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_r.status, WorkspaceStatus::Active);

    // Patch node offline -> pauses workspaces on that node.
    repo.patch_node(
        "n2",
        PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Offline),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ws_off = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_off.status, WorkspaceStatus::Paused);
}

#[tokio::test]
async fn update_jobs_and_host_info_roundtrip() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let mut host = HostInfo {
        hostname: "worker-01".into(),
        os_name: "Ubuntu".into(),
        os_family: "linux".into(),
        os_version: "24.04".into(),
        arch: "x86_64".into(),
        cpu_cores: 8,
        mem_total_mb: 16384,
        agent_version: "0.2.0-rc.8".into(),
        hosting_mode: "systemd".into(),
        disks: vec![DiskPartitionInfo {
            name: "/dev/sda1".into(),
            mount_point: "/".into(),
            fs_type: "ext4".into(),
            total_mb: 50000,
            used_mb: 12000,
            is_workspace: true,
        }],
        ..Default::default()
    };
    let node = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-upd".into()),
            name: "Upd Node".into(),
            endpoint: "http://127.0.0.1:9201".into(),
            zone: "AZ".into(),
            capability_tags: vec![],
            max_slots: 4,
            disk_total_mb: 50000,
            disk_used_mb: 12000,
            host_info: Some(host.clone()),
        })
        .await
        .unwrap();
    assert_eq!(node.node.host_info.hostname, "worker-01");

    let mut artifacts = BTreeMap::new();
    artifacts.insert(
        "linux-x86_64".to_string(),
        PlatformArtifacts {
            control: None,
            agent: Some(ArtifactEntry {
                filename: "taskflow-agent-linux-x86_64.tar.gz".into(),
                url: "https://example.invalid/agent.tar.gz".into(),
                sha256: "abc".into(),
                size_bytes: 123,
            }),
        },
    );
    repo.save_release_cache(&ReleaseManifest {
        tag: "v0.2.0".into(),
        version: "0.2.0".into(),
        artifacts,
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        repo.get_latest_release_cache()
            .await
            .unwrap()
            .unwrap()
            .0
            .version,
        "0.2.0"
    );

    let job = repo
        .create_update_job(&UpdateJob {
            job_id: "UPD-1".into(),
            role: UpdateRole::Agent,
            target_id: "node-upd".into(),
            from_version: "0.2.0-rc.8".into(),
            to_version: "0.2.0".into(),
            platform: "linux-x86_64".into(),
            hosting_mode: HostingMode::Systemd,
            status: UpdateJobStatus::Applying,
            package_sha256: "abc".into(),
            backup_path: Some("/tmp/bak".into()),
            restore_admin_status: Some("ONLINE".into()),
            error_detail: None,
            started_at: "2026-12-05T00:00:00Z".into(),
            finished_at: None,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(job.status, UpdateJobStatus::Applying);

    host.agent_version = "0.2.0".into();
    repo.reconcile_restarted_agent_job("node-upd", "0.2.0")
        .await
        .unwrap();
    let done_job = repo.get_update_job("UPD-1").await.unwrap();
    assert_eq!(done_job.status, UpdateJobStatus::Succeeded);
    let _ = (
        ReportWorkspaceStatusRequest {
            epoch: 0,
            instance_token: String::new(),
            status: None,
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            item_progress_pct: None,
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
        NodeHealthStatus::Healthy,
    );
}

#[tokio::test]
async fn accept_proposed_items_idempotent_compensation_and_skip_from_running() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-prop".into()),
        name: "Prop Node".into(),
        endpoint: "http://127.0.0.1:19111".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50_000,
        disk_used_mb: 1_000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PROP-IDEM".into()),
                name: "Proposal Idempotency Test".into(),
                owner_group: "qa".into(),
                common_goal: "Verify idempotency, compensation, and skip".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: true,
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
                governance_bindings: vec![],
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
                task_id: Some("TSK-PROP-1".into()),
                seq_order: Some(1),
                name: "Task 1".into(),
                goal_description: "Goal".into(),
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
                item_id: Some("ITM-PROP-1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "Step 1".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::StructuredIpc,
                driver_config: None,
                exec_command: "echo step1".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-prop".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-prop"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let started = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(started.status, TaskItemStatus::Running);

    let item_skip_running = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-PROP-RUN-SKIP".into()),
                step_index: Some(2),
                depends_on: vec![],
                name: "Skip Running Item".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::StructuredIpc,
                driver_config: None,
                exec_command: "echo skip_me".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_skip_running.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(20),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let skipped_running = repo
        .apply_task_item_action(
            &item_skip_running.item_id,
            TaskItemAction::Skip,
            Some("skip active"),
        )
        .await
        .unwrap();
    assert_eq!(skipped_running.status, TaskItemStatus::Skipped);

    let proposals = vec![
        ProposedTaskItem {
            proposal_key: "p-step-a".into(),
            target_task_id: Some(task.task_id.clone()),
            name: "Proposed Step A".into(),
            exec_command: "echo a".into(),
            driver_mode: ExecutionDriverMode::StructuredIpc,
            driver_config: None,
            depends_on: vec![],
            reason: "extra check".into(),
            resumable: false,
            cross_platform: true,
        },
        ProposedTaskItem {
            proposal_key: "p-step-b".into(),
            target_task_id: Some(task.task_id.clone()),
            name: "Proposed Step B".into(),
            exec_command: "echo b".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: None,
            depends_on: vec![],
            reason: "rejected check".into(),
            resumable: false,
            cross_platform: true,
        },
    ];
    let interaction = PendingInteraction {
        interaction_id: "INT-PROP-1".into(),
        workspace_id: ws.workspace_id.clone(),
        task_id: task.task_id.clone(),
        item_id: item.item_id.clone(),
        prompt_message: "Approve proposed items?".into(),
        prompt_kind: InteractionPromptKind::ApproveProposedItems {
            proposed_items: proposals.clone(),
        },
        timeout_policy: InteractionTimeoutPolicy::KeepWaiting,
        requested_at: "2026-12-05T00:00:00Z".into(),
        deadline_at: None,
    };
    repo.submit_proposals(&ws.workspace_id, ws.current_epoch, &tok, &interaction)
        .await
        .unwrap();

    let (created1, replay1) = repo
        .accept_proposed_items_idempotent(
            &ws.workspace_id,
            &task.task_id,
            Some("idem-key-1"),
            &proposals,
            &["p-step-a".to_string()],
        )
        .await
        .unwrap();
    assert!(!replay1);
    assert_eq!(created1.len(), 1);
    assert_eq!(created1[0].name, "Proposed Step A");

    // Repeating with the same idempotency_key returns cached result without creating duplicates.
    let (created2, replay2) = repo
        .accept_proposed_items_idempotent(
            &ws.workspace_id,
            &task.task_id,
            Some("idem-key-1"),
            &proposals,
            &["p-step-a".to_string()],
        )
        .await
        .unwrap();
    assert!(replay2);
    assert_eq!(created2.len(), 1);
    assert_eq!(created2[0].item_id, created1[0].item_id);

    let items_before_comp = repo.list_task_items(&task.task_id).await.unwrap();
    assert_eq!(items_before_comp.len(), 3);

    // Compensating deletes newly created items + idempotency key and restores AWAITING_INPUT.
    let created_ids: Vec<String> = created1.iter().map(|i| i.item_id.clone()).collect();
    repo.compensate_proposed_items(
        &ws.workspace_id,
        Some("idem-key-1"),
        &created_ids,
        &interaction,
    )
    .await
    .unwrap();

    let ws_restored = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_restored.status, WorkspaceStatus::AwaitingInput);
    assert!(ws_restored.pending_interaction.is_some());
    let items_after_comp = repo.list_task_items(&task.task_id).await.unwrap();
    assert_eq!(items_after_comp.len(), 2);

    // TaskItemAction::Skip must also be permitted from AwaitingInput / Running!
    let skipped = repo
        .apply_task_item_action(&item.item_id, TaskItemAction::Skip, Some("operator skip"))
        .await
        .unwrap();
    assert_eq!(skipped.status, TaskItemStatus::Skipped);
}

#[tokio::test]
async fn delete_workspace_rejects_active_migration_in_prefetch_phase() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n1".into()),
        name: "N1".into(),
        endpoint: "http://127.0.0.1:9201".into(),
        zone: "Z1".into(),
        capability_tags: vec![],
        max_slots: 2,
        disk_total_mb: 10000,
        disk_used_mb: 1000,
        host_info: None,
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-DEL-GUARD".into()),
                name: "DelGuard".into(),
                owner_group: "ops".into(),
                common_goal: "Guard delete while PRE_FETCHING".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n1".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "dispatch".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();

    // Order is in PRE_FETCHING while workspace.status is still UNBOUND; delete must still be rejected.
    let del_err = repo.delete_workspace(&ws.workspace_id).await.unwrap_err();
    assert!(
        matches!(del_err, TaskFlowError::MigrationInProgress(_)),
        "expected MigrationInProgress, got {del_err:?}"
    );

    repo.update_migration_phase(
        &order.order_id,
        MigrationPhase::Failed,
        None,
        None,
        None,
        Some("aborted"),
    )
    .await
    .unwrap();
    repo.delete_workspace(&ws.workspace_id).await.unwrap();
}

#[tokio::test]
async fn heartbeat_completes_activating_migration_even_after_fast_workspace_completion() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-fast".into()),
        name: "Fast Node".into(),
        endpoint: "http://127.0.0.1:8081".into(),
        zone: "AZ-A".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 8192,
        disk_used_mb: 0,
        host_info: None,
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-FAST-DONE".into()),
                name: "FastDone".into(),
                owner_group: "ops".into(),
                common_goal: "Finish before heartbeat".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-fast".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "dispatch".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();

    let (ws_after, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("n-fast"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws_after.instance_token.clone().unwrap();

    // Fast item finishes and marks workspace COMPLETED before target heartbeat arrives.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Completed, None)
        .await
        .unwrap();

    let hb = repo
        .record_heartbeat(
            "n-fast",
            NodeHeartbeatRequest {
                report_seq: 1,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 10.0,
                disk_total_mb: 8192,
                disk_used_mb: 100,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: ws_after.current_epoch,
                    instance_token: tok,
                    status: WorkspaceStatus::Completed,
                    active_item_id: None,
                    local_context_revision: 1,
                    local_head_sha: None,
                    has_active_execution: false,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(
        hb.response.completed_migrations,
        vec![order.order_id.clone()]
    );
    assert_eq!(
        hb.response.fenced_workspace_ids,
        vec![ws.workspace_id.clone()]
    );
    let updated_order = repo.get_migration(&order.order_id).await.unwrap();
    assert_eq!(updated_order.phase, MigrationPhase::Succeeded);
}

#[tokio::test]
async fn concurrent_wal_writes_and_work_dir_and_running_status_guard() {
    let tmp_dir = TempDirGuard::new("tf-wal-test");
    let db_path = tmp_dir.path().join("taskflow_wal_test.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // 1. Concurrent WAL writers (BEGIN IMMEDIATE + busy_timeout) must NOT hit SQLITE_BUSY_SNAPSHOT (517).
    let mut handles = Vec::new();
    for idx in 0..8usize {
        let r = repo.clone();
        handles.push(tokio::spawn(async move {
            let node_id = format!("wal-node-{idx}");
            r.upsert_node(CreateNodeRequest {
                node_id: Some(node_id.clone()),
                name: format!("Node {idx}"),
                endpoint: format!("http://127.0.0.1:{}", 19100 + idx),
                zone: "AZ-WAL".into(),
                capability_tags: vec!["Process".into()],
                max_slots: 4,
                disk_total_mb: 8192,
                disk_used_mb: 0,
                host_info: None,
            })
            .await
            .unwrap();

            let (ws, _) = r
                .create_workspace(
                    CreateWorkspaceRequest {
                        workspace_id: Some(format!("WS-WAL-{idx}")),
                        name: format!("WAL {idx}"),
                        owner_group: "qa".into(),
                        common_goal: "Concurrent WAL stress".into(),
                        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                        git_source: GitRepoSource::default(),
                        default_input_timeout: InteractionTimeoutPolicy::default(),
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
                        governance_bindings: vec![],
                        default_acp_model: None,
                        default_acp_thought_level: None,
                        context_manifest: None,
                        auto_review_override: None,
                    },
                    None,
                )
                .await
                .unwrap();

            let task = r
                .create_work_task(
                    &ws.workspace_id,
                    CreateWorkTaskRequest {
                        task_id: None,
                        seq_order: Some(1),
                        name: "T1".into(),
                        goal_description: "WAL task".into(),
                        priority: TaskPriority::P1,
                        task_params: serde_json::json!({}),
                    },
                )
                .await
                .unwrap();

            let item = r
                .create_task_item(
                    &ws.workspace_id,
                    &task.task_id,
                    CreateTaskItemRequest {
                        item_id: None,
                        step_index: Some(1),
                        depends_on: vec![],
                        name: "I1".into(),
                        exec_type: "PROCESS".into(),
                        driver_mode: ExecutionDriverMode::PtyConsole,
                        driver_config: None,
                        exec_command: "echo ok".into(),
                        quiesce_hook_cmd: None,
                        env_overrides: BTreeMap::new(),
                        resumable: false,
                        cross_platform: false,
                    },
                )
                .await
                .unwrap();

            let _ = r
                .record_heartbeat(
                    &node_id,
                    NodeHeartbeatRequest {
                        report_seq: 1,
                        cpu_usage_pct: 10.0,
                        mem_usage_pct: 20.0,
                        disk_total_mb: 8192,
                        disk_used_mb: 100,
                        hosted_workspaces: vec![],
                        host_info: None,
                        activating_workspace_ids: None,
                    },
                )
                .await
                .unwrap();

            (ws, item)
        }));
    }
    let mut created = Vec::new();
    for h in handles {
        created.push(h.await.unwrap());
    }
    assert_eq!(created[0].0.work_dir, created[0].0.workspace_id);

    // 2. work_dir validation, case-insensitive uniqueness, and patch lock after assignment.
    let (custom_ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-CUSTOM-DIR".into()),
                name: "CustomDir".into(),
                owner_group: "qa".into(),
                common_goal: "Custom work_dir".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P1,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: Some("./team-a\\proj-1".into()),
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(custom_ws.work_dir, "team-a/proj-1");

    let dup_err = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-CUSTOM-DUP".into()),
                name: "DupDir".into(),
                owner_group: "qa".into(),
                common_goal: "Dup".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P1,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: Some("TEAM-A/proj-1".into()),
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(dup_err, TaskFlowError::Conflict(_)), "{dup_err:?}");

    for bad in ["../escape", "tmp/bad", "CON", "a/b/c/d"] {
        let bad_err = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "BadDir".into(),
                    owner_group: "qa".into(),
                    common_goal: "Bad".into(),
                    retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                    git_source: GitRepoSource::default(),
                    default_input_timeout: InteractionTimeoutPolicy::default(),
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P1,
                    required_slots: 1,
                    disk_quota_mb: 512,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    work_dir: Some(bad.into()),
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(bad_err, TaskFlowError::InvalidRequest(_)),
            "bad={bad} -> {bad_err:?}"
        );
    }

    let patched_unbound = repo
        .patch_workspace(
            &custom_ws.workspace_id,
            PatchWorkspaceRequest {
                work_dir: Some("team-a/proj-2".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched_unbound.work_dir, "team-a/proj-2");

    // 3. Running status report sets started_at, and late Running report does NOT regress COMPLETED item.
    let (wal0_ws, wal0_item) = &created[0];
    let order = repo
        .create_migration_order(
            &wal0_ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("wal-node-0".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "dispatch".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_active, _) = repo
        .atomic_handover_epoch(
            &wal0_ws.workspace_id,
            &order.order_id,
            Some("wal-node-0"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws_active.instance_token.clone().unwrap();

    // Once bound, patch_workspace cannot change work_dir.
    let bound_patch_err = repo
        .patch_workspace(
            &wal0_ws.workspace_id,
            PatchWorkspaceRequest {
                work_dir: Some("rebound".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(bound_patch_err, TaskFlowError::Conflict(_)),
        "{bound_patch_err:?}"
    );

    repo.report_workspace_status(
        &wal0_ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_active.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(wal0_item.task_id.clone()),
            active_item_id: Some(wal0_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(0),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let mid_items = repo
        .list_workspace_items(&wal0_ws.workspace_id)
        .await
        .unwrap();
    let mid_item = mid_items
        .iter()
        .find(|i| i.item_id == wal0_item.item_id)
        .unwrap();
    assert_eq!(mid_item.status, TaskItemStatus::Running);
    assert!(mid_item.started_at.is_some());

    // Mark Completed, then send an out-of-order late Running report -> must stay Completed!
    repo.report_workspace_status(
        &wal0_ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_active.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Completed),
            active_task_id: Some(wal0_item.task_id.clone()),
            active_item_id: Some(wal0_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &wal0_ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_active.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(wal0_item.task_id.clone()),
            active_item_id: Some(wal0_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(0),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    // Out-of-order late Paused report after node restart must NOT downgrade Completed -> Paused!
    repo.report_workspace_status(
        &wal0_ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_active.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Paused),
            active_task_id: Some(wal0_item.task_id.clone()),
            active_item_id: Some(wal0_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Paused),
            item_progress_pct: None,
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("node restarted; non-resumable item paused for confirmation".into()),
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let final_ws = repo.get_workspace(&wal0_ws.workspace_id).await.unwrap();
    let final_items = repo
        .list_workspace_items(&wal0_ws.workspace_id)
        .await
        .unwrap();
    let final_item = final_items
        .iter()
        .find(|i| i.item_id == wal0_item.item_id)
        .unwrap();
    assert_eq!(final_item.status, TaskItemStatus::Completed);
    assert_eq!(final_ws.status, WorkspaceStatus::Completed);
    assert!(final_ws.last_error.is_none());

    drop(repo);
}

#[tokio::test]
async fn pause_resume_reconciles_completed_and_resets_paused_items() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-res".into()),
        name: "N-Res".into(),
        endpoint: "http://127.0.0.1:9199".into(),
        zone: "Z1".into(),
        capability_tags: vec![],
        max_slots: 2,
        disk_total_mb: 10000,
        disk_used_mb: 1000,
        host_info: None,
    })
    .await
    .unwrap();

    // Case 1: PAUSED workspace with a PAUSED item resets item to READY and resumes to ACTIVE.
    let (ws1, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-RES-1".into()),
                name: "ResumeReset".into(),
                owner_group: "ops".into(),
                common_goal: "Resume resets paused items".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let t1 = repo
        .create_work_task(
            &ws1.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "T1".into(),
                goal_description: "G".into(),
                priority: TaskPriority::P2,
                task_params: serde_json::json!({}),
            },
        )
        .await
        .unwrap();
    let it1 = repo
        .create_task_item(
            &ws1.workspace_id,
            &t1.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "I1".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "sleep 1".into(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let o1 = repo
        .create_migration_order(
            &ws1.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-res".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "dispatch".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws1_act, _) = repo
        .atomic_handover_epoch(
            &ws1.workspace_id,
            &o1.order_id,
            Some("n-res"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok1 = ws1_act.instance_token.clone().unwrap();
    repo.report_workspace_status(
        &ws1.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws1_act.current_epoch,
            instance_token: tok1.clone(),
            status: Some(WorkspaceStatus::Paused),
            active_task_id: Some(t1.task_id.clone()),
            active_item_id: Some(it1.item_id.clone()),
            item_status: Some(TaskItemStatus::Paused),
            item_progress_pct: None,
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("paused".into()),
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let resumed1 = repo
        .apply_workspace_action(&ws1.workspace_id, WorkspaceAction::Resume, None, None)
        .await
        .unwrap();
    assert_eq!(resumed1.status, WorkspaceStatus::Active);
    assert!(resumed1.last_error.is_none());
    let items1 = repo.list_workspace_items(&ws1.workspace_id).await.unwrap();
    assert_eq!(items1[0].status, TaskItemStatus::Ready);

    // Case 2: PAUSED workspace where all items are already COMPLETED reconciles to COMPLETED on Resume.
    let (ws2, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-RES-2".into()),
                name: "ResumeReconcile".into(),
                owner_group: "ops".into(),
                common_goal: "Reconcile completed".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let t2 = repo
        .create_work_task(
            &ws2.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "T2".into(),
                goal_description: "G".into(),
                priority: TaskPriority::P2,
                task_params: serde_json::json!({}),
            },
        )
        .await
        .unwrap();
    let it2 = repo
        .create_task_item(
            &ws2.workspace_id,
            &t2.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "I2".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let o2 = repo
        .create_migration_order(
            &ws2.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-res".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "dispatch".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws2_act, _) = repo
        .atomic_handover_epoch(
            &ws2.workspace_id,
            &o2.order_id,
            Some("n-res"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok2 = ws2_act.instance_token.clone().unwrap();
    repo.report_workspace_status(
        &ws2.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws2_act.current_epoch,
            instance_token: tok2,
            status: Some(WorkspaceStatus::Paused),
            active_task_id: Some(t2.task_id.clone()),
            active_item_id: Some(it2.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("stale pause".into()),
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let resumed2 = repo
        .apply_workspace_action(&ws2.workspace_id, WorkspaceAction::Resume, None, None)
        .await
        .unwrap();
    assert_eq!(resumed2.status, WorkspaceStatus::Completed);
    assert!(resumed2.last_error.is_none());
}

#[tokio::test]
async fn acp_driver_config_persists_and_ensure_session_turn_reuses_idle_item() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-acp".into()),
        name: "ACP Node".into(),
        endpoint: "http://127.0.0.1:9010".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "ACP Workspace".into(),
                owner_group: "dev".into(),
                common_goal: "Test ACP items".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let t = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "T-ACP".into(),
                goal_description: "Run ACP item".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();

    // Empty exec_command is allowed for AcpAgent when driver_config provides prompt.
    let created = repo
        .create_task_item(
            &ws.workspace_id,
            &t.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "ACP Step 1".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "dev-main",
                    "session_mode": "MULTI_TURN",
                    "permission_mode": "AUTO_IN_WORKSPACE",
                    "prompt": "Analyze workspace structure"
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let fetched = repo.get_task_item(&created.item_id).await.unwrap();
    assert_eq!(fetched.driver_mode, ExecutionDriverMode::AcpAgent);
    let parsed_cfg = fetched.acp_driver_config().unwrap();
    assert_eq!(parsed_cfg.agent_profile, "agy");
    assert_eq!(parsed_cfg.session_key.as_deref(), Some("dev-main"));
    assert_eq!(parsed_cfg.session_mode, SessionMode::MultiTurn);
    assert_eq!(
        parsed_cfg.permission_mode,
        AcpPermissionMode::AutoInWorkspace
    );
    assert_eq!(parsed_cfg.prompt, "Analyze workspace structure");

    // Create a second workspace to test ensure_session_turn_item end-to-end.
    let (ws2, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "ACP Turn WS".into(),
                owner_group: "dev".into(),
                common_goal: "Multi-turn".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let (task1, item1, reused1) = repo
        .ensure_session_turn_item(
            &ws2.workspace_id,
            "chat-1",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "Turn 1 prompt",
        )
        .await
        .unwrap();
    assert!(!reused1);
    assert_eq!(item1.status, TaskItemStatus::Ready);
    assert_eq!(
        item1.acp_driver_config().unwrap().session_mode,
        SessionMode::MultiTurn
    );

    // Move workspace onto n-acp and transition item1 to SESSION_IDLE.
    let ord = repo
        .create_migration_order(
            &ws2.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-acp".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws2_act, _) = repo
        .atomic_handover_epoch(
            &ws2.workspace_id,
            &ord.order_id,
            Some("n-acp"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws2_act.instance_token.unwrap();
    repo.commit_authoritative_state(
        &ws2.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws2_act.current_epoch,
            context_revision: 1,
            instance_token: tok,
            git_branch: "ws/ep1".into(),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('d'),
            trigger_task_id: Some(task1.task_id.clone()),
            trigger_item_id: Some(item1.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-acp".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let ws2_idle = repo.get_workspace(&ws2.workspace_id).await.unwrap();
    assert_eq!(ws2_idle.status, WorkspaceStatus::Idle);

    let (task2, item2, reused2) = repo
        .ensure_session_turn_item(
            &ws2.workspace_id,
            "chat-1",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "Turn 2 follow-up",
        )
        .await
        .unwrap();
    assert!(reused2);
    assert_eq!(task2.task_id, task1.task_id);
    assert_eq!(item2.item_id, item1.item_id);

    // A different session_key allocates a separate item.
    let (_task3, item3, reused3) = repo
        .ensure_session_turn_item(
            &ws2.workspace_id,
            "chat-2",
            "agy",
            AcpPermissionMode::ApproveWrites,
            "Separate session",
        )
        .await
        .unwrap();
    assert!(!reused3);
    assert_ne!(item3.item_id, item1.item_id);
}

#[tokio::test]
async fn next_runnable_item_preferring_and_pending_acp_turn_reuse() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PREF-01".into()),
                name: "Preferred item & ACP turn reuse".into(),
                owner_group: "dev".into(),
                common_goal: "Ensure ACP turn is preferred over earlier READY PTY item".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                seed_files: vec![],
                affinity_tags: vec![],
                routing_keywords: vec![],
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 1024,
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                assigned_node_id: None,
                work_dir: None,
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    // Task 1 (seq_order = 1): earlier READY PTY item (e.g. on-demand shell never opened).
    let task_pty = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Initial workflow".into(),
                goal_description: "Has a READY PTY item".into(),
                priority: taskflow_proto::TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let pty_item = repo
        .create_task_item(
            &ws.workspace_id,
            &task_pty.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-PTY-OLD".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "按需终端: bash -l".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "bash -l".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(pty_item.status, TaskItemStatus::Ready);

    // Also create a user-authored SingleTurn DAG ACP item under task_pty (defaulting to session_key="main")
    // and ensure ensure_session_turn_item NEVER overwrites or reuses it.
    let dag_acp_item = repo
        .create_task_item(
            &ws.workspace_id,
            &task_pty.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-DAG-ACP".into()),
                step_index: Some(2),
                depends_on: vec!["ITM-PTY-OLD".into()],
                name: "Planned DAG ACP step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "Original DAG prompt"
                })),
                exec_command: "Original DAG prompt".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    // 1) First ACP turn allocates a new MultiTurn item under "ACP 常会话任务", leaving the
    // DAG SingleTurn item untouched.
    let (acp_task, acp_item1, reused1) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "First prompt",
        )
        .await
        .unwrap();
    assert!(!reused1);
    assert_ne!(acp_item1.item_id, dag_acp_item.item_id);
    assert_ne!(acp_task.task_id, task_pty.task_id);
    let unchanged_dag = repo.get_task_item(&dag_acp_item.item_id).await.unwrap();
    assert_eq!(unchanged_dag.exec_command, "Original DAG prompt");

    // 2) Submitting again while the previous turn item is still PENDING/READY must reuse and
    // update it in place instead of creating a duplicate item.
    let (acp_task2, acp_item2, reused2) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::ApproveWrites,
            "Retry prompt",
        )
        .await
        .unwrap();
    assert!(!reused2);
    assert_eq!(acp_task2.task_id, acp_task.task_id);
    assert_eq!(acp_item2.item_id, acp_item1.item_id);
    assert_eq!(acp_item2.exec_command, "Retry prompt");
    let cfg = acp_item2.acp_driver_config().unwrap();
    assert_eq!(cfg.prompt, "Retry prompt");
    assert_eq!(cfg.permission_mode, AcpPermissionMode::ApproveWrites);

    // 3) Generic next_runnable_item picks the older PTY item, while
    // next_runnable_item_preferring picks the preferred ACP item.
    let (_, generic_next) = repo
        .next_runnable_item(&ws.workspace_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(generic_next.item_id, pty_item.item_id);

    let (_, preferred_next) = repo
        .next_runnable_item_preferring(&ws.workspace_id, Some(&acp_item2.item_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(preferred_next.item_id, acp_item2.item_id);
}

#[tokio::test]
async fn node_view_distinguishes_hosted_vs_busy_workspaces() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-busy-test".into()),
        name: "Busy Gate Test Node".into(),
        endpoint: "http://127.0.0.1:9199".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 8,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    // Workspace 1: IDLE (with SessionIdle ACP item)
    let (ws_idle, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-IDLE-UPG".into()),
                name: "Idle WS".into(),
                owner_group: "dev".into(),
                common_goal: "Idle".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-busy-test".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws_idle.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-busy-test".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_idle, _) = repo
        .atomic_handover_epoch(
            &ws_idle.workspace_id,
            &order.order_id,
            Some("n-busy-test"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_idle.instance_token.clone().unwrap();
    let (_t1, acp_item, _) = repo
        .ensure_session_turn_item(
            &ws_idle.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "turn 1",
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws_idle.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_idle.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: None,
            active_item_id: Some(acp_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    // Workspace 2: BLOCKED (not actively running)
    let (ws_blocked, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-BLK-UPG".into()),
                name: "Blocked WS".into(),
                owner_group: "dev".into(),
                common_goal: "Blocked".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-busy-test".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    repo.set_workspace_status(
        &ws_blocked.workspace_id,
        WorkspaceStatus::Blocked,
        Some("failed"),
    )
    .await
    .unwrap();
    let order_blk = repo
        .create_migration_order(
            &ws_blocked.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-busy-test".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind-blk".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let _ = repo
        .atomic_handover_epoch(
            &ws_blocked.workspace_id,
            &order_blk.order_id,
            Some("n-busy-test"),
            WorkspaceStatus::Blocked,
        )
        .await
        .unwrap();

    // Both IDLE and BLOCKED count as hosted (2), while busy_workspace_count MUST be 0.
    let v0 = repo.get_node("n-busy-test").await.unwrap();
    assert_eq!(v0.hosted_workspace_count, 2);
    assert_eq!(v0.busy_workspace_count, 0);

    // Turning one item RUNNING makes busy_workspace_count == 1.
    repo.report_workspace_status(
        &ws_idle.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_idle.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Active),
            active_task_id: None,
            active_item_id: Some(acp_item.item_id),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let v1 = repo.get_node("n-busy-test").await.unwrap();
    assert_eq!(v1.hosted_workspace_count, 2);
    assert_eq!(v1.busy_workspace_count, 1);
}

#[tokio::test]
async fn failed_item_with_ready_sibling_rolls_up_to_blocked_and_heartbeat_heals_stale_active() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-heal".into()),
        name: "Heal Test Node".into(),
        endpoint: "http://127.0.0.1:9299".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 8,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-HEAL-BLK".into()),
                name: "Blocked Heal WS".into(),
                owner_group: "dev".into(),
                common_goal: "Verify Blocked rollup with coexisting Ready ACP item".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-heal".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let t_pty = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Pty Task".into(),
                goal_description: "Run command".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let i_pty = repo
        .create_task_item(
            &ws.workspace_id,
            &t_pty.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Adhoc PTY".into(),
                exec_type: "PTY".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "bash -l".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: false,
            },
        )
        .await
        .unwrap();

    // Coexisting READY ACP item (same combination as WS-20261205-077CC1)
    let _ = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "idle ready acp",
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-heal".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-heal"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    // Reporting i_pty as FAILED must roll up workspace status to BLOCKED even though ACP item is READY.
    let ws_after_fail = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Active),
                active_task_id: Some(t_pty.task_id.clone()),
                active_item_id: Some(i_pty.item_id.clone()),
                item_status: Some(TaskItemStatus::Failed),
                item_progress_pct: Some(0),
                pending_interaction: None,
                clear_pending_interaction: false,
                last_error: Some("exit code 1".into()),
                disk_quota_exceeded: false,
                runtime_seq: 0,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_after_fail.status, WorkspaceStatus::Blocked);
    assert_eq!(
        repo.get_node("n-heal").await.unwrap().busy_workspace_count,
        0
    );

    // Simulate a legacy drifted DB row stuck in ACTIVE while agent reports BLOCKED (has_active_execution=false).
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Active, None)
        .await
        .unwrap();
    assert_eq!(
        repo.get_node("n-heal").await.unwrap().busy_workspace_count,
        1
    );

    repo.record_heartbeat(
        "n-heal",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 20.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: ws.current_epoch,
                instance_token: tok,
                status: WorkspaceStatus::Blocked,
                active_item_id: Some(i_pty.item_id.clone()),
                local_context_revision: 0,
                local_head_sha: None,
                has_active_execution: false,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    let ws_healed = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_healed.status, WorkspaceStatus::Blocked);
    assert_eq!(
        repo.get_node("n-heal").await.unwrap().busy_workspace_count,
        0
    );

    // Retrying the failed item clears the failure and transitions BLOCKED -> IDLE (ready for dispatch).
    repo.apply_task_item_action(&i_pty.item_id, TaskItemAction::Retry, Some("retry"))
        .await
        .unwrap();
    let ws_retried = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_retried.status, WorkspaceStatus::Idle);
}

#[tokio::test]
async fn pds_admission_patch_guards_and_authoritative_data_sha_persistence() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // Register node without matching data_roots and node with nvme data_root.
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-plain".into()),
        name: "Plain Node".into(),
        endpoint: "http://127.0.0.1:41001".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 10_000,
        disk_used_mb: 1_000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-nvme".into()),
        name: "NVMe Node".into(),
        endpoint: "http://127.0.0.1:41002".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 100_000,
        disk_used_mb: 1_000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            data_roots: vec![DataRootInfo {
                path: "/nvme/data".into(),
                total_mb: 100_000,
                available_mb: 50_000,
                priority: 10,
                writable: true,
                tags: vec!["nvme".into()],
                mount_point: "/nvme".into(),
                active_workspace_count: 0,
            }],
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let bad_cred_pds = ProcessDataStoreConfig {
        enabled: true,
        layout_mode: Default::default(),
        git_repo_url: "https://token-secret@example.com/team/data.git".into(),
        base_ref: "main".into(),
        work_branch: Some("ws/data".into()),
        credential_ref: None,
        sync_policy: DataRepoSyncPolicy::AutoCommitPush,
        required_disk_mb: 2048,
        clone_depth: Some(1),
        repos: vec![],
        storage_tags: vec!["nvme".into()],
        ..Default::default()
    };
    assert!(matches!(
        repo.create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PDS-BAD-URL".into()),
                work_dir: None,
                name: "Bad URL WS".into(),
                owner_group: "default".into(),
                priority: TaskPriority::P1,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                common_goal: "reject embedded creds".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(bad_cred_pds),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await,
        Err(TaskFlowError::InvalidRequest(_))
    ));

    let pds = ProcessDataStoreConfig {
        enabled: true,
        layout_mode: Default::default(),
        git_repo_url: "https://example.com/team/data.git".into(),
        base_ref: "main".into(),
        work_branch: Some("ws/data".into()),
        credential_ref: Some("tok-123".into()),
        sync_policy: DataRepoSyncPolicy::AutoCommitPush,
        required_disk_mb: 2048,
        clone_depth: Some(1),
        repos: vec![],
        storage_tags: vec!["nvme".into()],
        ..Default::default()
    };
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PDS-GUARD".into()),
                work_dir: None,
                name: "PDS Guard WS".into(),
                owner_group: "default".into(),
                priority: TaskPriority::P1,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                common_goal: "test pds guards".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(pds.clone()),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let stored_pds = ws.process_data_store.as_ref().unwrap();
    assert_eq!(stored_pds.git_repo_url, "https://example.com/team/data.git");

    // Admission check rejects n-plain and allows n-nvme.
    let plain_view = repo.get_node("n-plain").await.unwrap();
    assert!(
        taskflow_storage::node_satisfies_process_data_store(&plain_view, Some(stored_pds)).is_err()
    );
    let nvme_view = repo.get_node("n-nvme").await.unwrap();
    assert!(
        taskflow_storage::node_satisfies_process_data_store(&nvme_view, Some(stored_pds)).is_ok()
    );

    assert!(matches!(
        repo.create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-plain".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "op".into(),
                reason: "bad".into(),
                force_takeover: false,
            },
        )
        .await,
        Err(TaskFlowError::NodeNotSchedulable(_))
    ));

    // Bind workspace onto n-nvme via migration order + atomic handover.
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-nvme".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "op".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &ws.workspace_id,
        &ord.order_id,
        Some("n-nvme"),
        WorkspaceStatus::Idle,
    )
    .await
    .unwrap();
    repo.update_migration_phase(
        &ord.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();

    // Hosted workspace rejects structural PDS changes, allows sync_policy changes.
    let bad_url_patch = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    git_repo_url: "https://example.com/other/repo.git".into(),
                    ..stored_pds.clone()
                }),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(bad_url_patch, Err(TaskFlowError::Conflict(_))));

    let ok_policy_patch = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                    ..stored_pds.clone()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        ok_policy_patch
            .process_data_store
            .as_ref()
            .unwrap()
            .sync_policy,
        DataRepoSyncPolicy::ManualPushOnly
    );

    // Authoritative commit persists data_repo_branch and data_repo_commit_sha.
    let data_sha = sha1_hex('d');
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ok_policy_patch.current_epoch,
            instance_token: ok_policy_patch.instance_token.clone().unwrap(),
            git_branch: format!(
                "ws/{}/epoch-{}",
                ws.workspace_id, ok_policy_patch.current_epoch
            ),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('e'),
            context_revision: 2,
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-nvme".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: Some("ws/data".into()),
            data_repo_commit_sha: Some(data_sha.clone()),
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ws_committed = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(
        ws_committed.data_repo_head_sha.as_deref(),
        Some(data_sha.as_str())
    );
    assert_eq!(ws_committed.data_repo_branch.as_deref(), Some("ws/data"));

    // Once unbound, disabling process_data_store clears stale data repo metadata.
    let ord_unbind = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: None,
                mode: MigrationMode::ColdTakeover,
                operator: "op".into(),
                reason: "unbind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &ws.workspace_id,
        &ord_unbind.order_id,
        None,
        WorkspaceStatus::Unbound,
    )
    .await
    .unwrap();
    let disabled = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: false,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!disabled.process_data_store.as_ref().unwrap().enabled);
    assert!(disabled.data_repo_head_sha.is_none());
    assert!(disabled.data_repo_branch.is_none());
    assert!(disabled.active_data_dir.is_none());
}

#[tokio::test]
async fn pds_blank_work_branch_follows_base_ref_and_allows_non_active_branch_patch() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-branch".into()),
        name: "Branch Node".into(),
        endpoint: "http://127.0.0.1:41009".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 100_000,
        disk_used_mb: 1_000,
        host_info: None,
    })
    .await
    .unwrap();

    // Creating a workspace with blank work_branch keeps work_branch == None (no synthetic taskflow/* branch)
    // and follows base_ref ("master").
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PDS-MAINLINE".into()),
                work_dir: Some("mainline-proj".into()),
                name: "Mainline WS".into(),
                owner_group: "default".into(),
                priority: TaskPriority::P1,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                common_goal: "test blank work_branch follows base_ref".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: Default::default(),
                    git_repo_url: "https://example.com/team/mainline.git".into(),
                    base_ref: "master".into(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    repos: vec![],
                    required_disk_mb: 64,
                    storage_tags: vec![],
                    ..Default::default()
                }),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let created_pds = ws.process_data_store.as_ref().unwrap();
    assert!(
        created_pds.work_branch.is_none(),
        "blank work_branch must remain None, got {:?}",
        created_pds.work_branch
    );
    assert_eq!(ws.data_repo_branch.as_deref(), Some("master"));

    // Host workspace on n-branch as Idle, then set an explicit work_branch and commit a data SHA.
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-branch".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "op".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &ws.workspace_id,
        &ord.order_id,
        Some("n-branch"),
        WorkspaceStatus::Idle,
    )
    .await
    .unwrap();

    let patched_feature = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    work_branch: Some("feature/temp".into()),
                    ..created_pds.clone()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        patched_feature
            .process_data_store
            .as_ref()
            .unwrap()
            .work_branch
            .as_deref(),
        Some("feature/temp")
    );
    assert_eq!(
        patched_feature.data_repo_branch.as_deref(),
        Some("feature/temp")
    );

    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: patched_feature.current_epoch,
            instance_token: patched_feature.instance_token.clone().unwrap(),
            git_branch: format!(
                "ws/{}/epoch-{}",
                ws.workspace_id, patched_feature.current_epoch
            ),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            context_revision: 2,
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-branch".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: Some("feature/temp".into()),
            data_repo_commit_sha: Some(sha1_hex('f')),
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    // Clearing work_branch on a hosted Idle/Paused workspace must stick, fall back to base_ref ("master"),
    // and clear the previous branch's stale data_repo_head_sha.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Paused, None)
        .await
        .unwrap();
    let cleared = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    work_branch: None,
                    ..created_pds.clone()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        cleared
            .process_data_store
            .as_ref()
            .unwrap()
            .work_branch
            .is_none(),
        "clearing work_branch must persist None instead of re-filling taskflow/*"
    );
    assert_eq!(cleared.data_repo_branch.as_deref(), Some("master"));
    assert!(cleared.data_repo_head_sha.is_none());

    // Changing branch while workspace is Active must still be rejected with Conflict.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Active, None)
        .await
        .unwrap();
    let active_conflict = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    work_branch: Some("other/branch".into()),
                    ..created_pds.clone()
                }),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(active_conflict, Err(TaskFlowError::Conflict(_))));
}

#[tokio::test]
async fn blocked_workspace_recovery_restores_failed_acp_and_pty_items() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-blk".into()),
        name: "Blocked Recovery Node".into(),
        endpoint: "http://127.0.0.1:9022".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    // Case 1 & 2: BLOCKED workspace with FAILED MultiTurn ACP_AGENT item under "ACP 常会话任务".
    let (ws_acp, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Blocked ACP Workspace".into(),
                owner_group: "dev".into(),
                common_goal: "Recover failed multiturn ACP item".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-blk".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord_acp = repo
        .create_migration_order(
            &ws_acp.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-blk".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind-acp".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_acp, _) = repo
        .atomic_handover_epoch(
            &ws_acp.workspace_id,
            &ord_acp.order_id,
            Some("n-blk"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();

    let (t_acp, it_acp, reused) = repo
        .ensure_session_turn_item(
            &ws_acp.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "Turn 1 prompt",
        )
        .await
        .unwrap();
    assert!(!reused);

    let tok_acp = ws_acp.instance_token.clone().unwrap();
    repo.report_workspace_status(
        &ws_acp.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_acp.current_epoch,
            instance_token: tok_acp.clone(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(t_acp.task_id.clone()),
            active_item_id: Some(it_acp.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("git sync failed: terminal prompts disabled".into()),
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    // Case 1: Start action unblocks ACP workspace cleanly into IDLE and restores SessionIdle.
    let recovered = repo
        .apply_workspace_action(&ws_acp.workspace_id, WorkspaceAction::Start, None, None)
        .await
        .unwrap();
    assert_eq!(recovered.status, WorkspaceStatus::Idle);
    assert!(recovered.last_error.is_none());
    let it_after_start = repo.get_task_item(&it_acp.item_id).await.unwrap();
    assert_eq!(it_after_start.status, TaskItemStatus::SessionIdle);
    assert!(it_after_start.last_error.is_none());
    let task_after_start = repo.get_work_task(&t_acp.task_id).await.unwrap();
    assert_ne!(task_after_start.status, TaskStatus::Failed);

    // Case 2: Fail the item again, then send next turn -> ensure_session_turn_item reuses & resets it.
    repo.report_workspace_status(
        &ws_acp.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: recovered.current_epoch,
            instance_token: recovered.instance_token.unwrap(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(t_acp.task_id.clone()),
            active_item_id: Some(it_acp.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("git sync failed again".into()),
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let (_, reused_failed, reused_idle) = repo
        .ensure_session_turn_item(
            &ws_acp.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "Turn 2 prompt",
        )
        .await
        .unwrap();
    assert!(!reused_idle);
    assert_eq!(reused_failed.item_id, it_acp.item_id);
    assert_eq!(reused_failed.status, TaskItemStatus::Ready);
    assert!(reused_failed.last_error.is_none());
    assert_eq!(reused_failed.exec_command, "Turn 2 prompt");
    let ws_after_reuse = repo.get_workspace(&ws_acp.workspace_id).await.unwrap();
    assert!(ws_after_reuse.last_error.is_none());
    assert_ne!(ws_after_reuse.status, WorkspaceStatus::Blocked);

    // Case 3: BLOCKED workspace with FAILED PtyConsole item -> Start resets item to READY and workspace to ACTIVE.
    let (ws_pty, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Blocked PTY Workspace".into(),
                owner_group: "dev".into(),
                common_goal: "Recover failed PTY item".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-blk".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord_pty = repo
        .create_migration_order(
            &ws_pty.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-blk".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind-pty".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_pty, _) = repo
        .atomic_handover_epoch(
            &ws_pty.workspace_id,
            &ord_pty.order_id,
            Some("n-blk"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let t_pty = repo
        .create_work_task(
            &ws_pty.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "T-PTY".into(),
                goal_description: "Run CLI step".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let it_pty = repo
        .create_task_item(
            &ws_pty.workspace_id,
            &t_pty.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "PTY Step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo hi".into(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: false,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws_pty.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_pty.current_epoch,
            instance_token: ws_pty.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(t_pty.task_id.clone()),
            active_item_id: Some(it_pty.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("temporary failure".into()),
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let recovered_pty = repo
        .apply_workspace_action(&ws_pty.workspace_id, WorkspaceAction::Start, None, None)
        .await
        .unwrap();
    assert_eq!(recovered_pty.status, WorkspaceStatus::Active);
    assert!(recovered_pty.last_error.is_none());
    let it_pty_after = repo.get_task_item(&it_pty.item_id).await.unwrap();
    assert_eq!(it_pty_after.status, TaskItemStatus::Ready);
    assert!(it_pty_after.last_error.is_none());
}

#[tokio::test]
async fn workspace_routing_keywords_persist_and_patch() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-rk".into()),
                name: "Routing Test".into(),
                owner_group: "core".into(),
                common_goal: "test routing keywords".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec!["rust".into()],
                routing_keywords: vec![" 草案 ".into(), "收件箱".into(), "草案".into(), "".into()],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(ws.routing_keywords, vec!["草案", "收件箱"]);

    let patched = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                routing_keywords: Some(vec!["气泡".into(), "立即发送".into()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched.routing_keywords, vec!["气泡", "立即发送"]);
}

#[tokio::test]
async fn draft_crud_locked_fields_triage_and_merge_roundtrip() {
    use taskflow_proto::{
        DraftDispatchMode, DraftDomain, DraftKind, DraftListQuery, DraftMatchCandidate,
        DraftSource, DraftStatus, DraftTriageMode, DraftTriageStatus, MergeDraftsRequest,
        PatchDraftRequest,
    };
    use taskflow_storage::{CreateDraftRecord, DraftTriageUpdate, NewDraftAttachmentRecord};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    let d1 = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "first draft content".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: None,
            domain: None,
            kind: None,
            tags: vec!["acp".into()],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(d1.status, DraftStatus::Captured);

    let att1 = repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: None,
            draft_id: d1.draft_id.clone(),
            original_filename: "snap.png".into(),
            mime_type: "image/png".into(),
            size_bytes: 1200,
            sha256: sha256_hex('a'),
            storage_rel_path: format!("{}/att1", d1.draft_id),
        })
        .await
        .unwrap();

    // User edits & locks `title` and `domain`.
    let edited = repo
        .patch_draft(
            &d1.draft_id,
            PatchDraftRequest {
                title: Some("用户锁定标题".into()),
                domain: Some(DraftDomain::Life),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(edited.user_locked_fields.contains(&"title".to_string()));
    assert!(edited.user_locked_fields.contains(&"domain".to_string()));

    // Normal triage preserves locked fields.
    let triaged = repo
        .apply_draft_triage_result(
            &d1.draft_id,
            DraftTriageUpdate {
                title: Some("AI 生成标题".into()),
                organized_summary: Some("整理摘要".into()),
                action_items: vec!["核对".into()],
                domain: Some(DraftDomain::Work),
                kind: Some(DraftKind::Issue),
                tags: vec!["acp".into(), "气泡".into()],
                priority: Some(TaskPriority::P1),
                triage_status: DraftTriageStatus::Done,
                triage_provider: DraftTriageMode::RulesOnly,
                triage_error: None,
                matched_workspace_id: Some("ws-1".into()),
                match_confidence: Some(0.92),
                match_reason: Some("keyword hit".into()),
                match_candidates: vec![DraftMatchCandidate {
                    workspace_id: "ws-1".into(),
                    workspace_name: "WS 1".into(),
                    confidence: 0.92,
                    reason: "keyword hit".into(),
                }],
                suggested_dispatch_mode: Some(DraftDispatchMode::WorkTask),
                matched_catalog_rev: None,
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(triaged.status, DraftStatus::Triaged);
    assert_eq!(triaged.title.as_deref(), Some("用户锁定标题"));
    assert_eq!(triaged.domain, Some(DraftDomain::Life));
    assert_eq!(triaged.kind, Some(DraftKind::Issue));

    // Force overwrite clears locks and applies new values.
    let forced = repo
        .apply_draft_triage_result(
            &d1.draft_id,
            DraftTriageUpdate {
                title: Some("强制刷新标题".into()),
                organized_summary: None,
                action_items: vec![],
                domain: Some(DraftDomain::Work),
                kind: Some(DraftKind::Idea),
                tags: vec!["气泡".into()],
                priority: Some(TaskPriority::P2),
                triage_status: DraftTriageStatus::Done,
                triage_provider: DraftTriageMode::LlmApi,
                triage_error: None,
                matched_workspace_id: None,
                match_confidence: None,
                match_reason: None,
                match_candidates: vec![],
                suggested_dispatch_mode: None,
                matched_catalog_rev: None,
            },
            true,
        )
        .await
        .unwrap();
    assert_eq!(forced.title.as_deref(), Some("强制刷新标题"));
    assert_eq!(forced.domain, Some(DraftDomain::Work));
    assert!(forced.user_locked_fields.is_empty());

    // Create second draft with P0 + attachment and merge both.
    let d2 = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "second draft content".into(),
            source: DraftSource::Webhook,
            source_token_id: None,
            external_ref: None,
            title: None,
            domain: None,
            kind: None,
            tags: vec!["日志".into(), "气泡".into()],
            priority: Some(TaskPriority::P0),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();

    let (merged, copy_pairs) = repo
        .merge_drafts(&MergeDraftsRequest {
            draft_ids: vec![d1.draft_id.clone(), d2.draft_id.clone()],
            title: Some("合并测试标题".into()),
            raw_content_override: None,
            auto_triage: None,
            async_triage: None,
        })
        .await
        .unwrap();
    assert_eq!(merged.source, DraftSource::Merge);
    assert_eq!(merged.priority, Some(TaskPriority::P0));
    assert_eq!(merged.merged_from_ids.len(), 2);
    assert_eq!(merged.attachments.len(), 1);
    assert_eq!(
        merged.attachments[0].original_filename,
        att1.original_filename
    );
    assert_eq!(copy_pairs.len(), 1);
    assert!(copy_pairs[0].0.contains(&d1.draft_id));
    assert!(copy_pairs[0].1.contains(&merged.draft_id));

    let src1_after = repo.get_draft(&d1.draft_id).await.unwrap();
    assert_eq!(src1_after.status, DraftStatus::Merged);
    assert_eq!(
        src1_after.merged_into_draft_id.as_deref(),
        Some(merged.draft_id.as_str())
    );

    let list_merged = repo
        .list_drafts(&DraftListQuery {
            status: Some("MERGED".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(list_merged.entries.len(), 2);
    assert_eq!(list_merged.counts.merged, 2);
}

#[tokio::test]
async fn draft_dispatch_handover_triage_settings_and_ingest_tokens() {
    use taskflow_proto::{
        AttachmentHandoverStatus, CreateDraftIngestTokenRequest, DraftDomain, DraftKind,
        DraftSource, DraftStatus, DraftTriageMode, PatchDraftIngestTokenRequest,
        UpdateDraftTriageSettingsRequest,
    };
    use taskflow_storage::{
        AttachmentHandoverUpdate, CreateDraftRecord, DraftDispatchRecord, NewDraftAttachmentRecord,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // Triage settings roundtrip.
    let initial_cfg = repo.get_draft_triage_settings().await.unwrap();
    assert_eq!(initial_cfg.mode, DraftTriageMode::RulesOnly);
    let updated_cfg = repo
        .update_draft_triage_settings(UpdateDraftTriageSettingsRequest {
            mode: DraftTriageMode::LlmApi,
            llm_endpoint_resource_id: Some("res-llm-1".into()),
            llm_model_override: Some("gpt-4.1-mini".into()),
            llm_timeout_secs: Some(30),
            enable_vision_for_images: Some(true),
            acp_agent_profile: Some("agy".into()),
            acp_preferred_node_id: None,
            auto_review_enabled: Some(true),
            auto_review_max_followups: Some(2),
        })
        .await
        .unwrap();
    assert_eq!(updated_cfg.mode, DraftTriageMode::LlmApi);
    assert!(updated_cfg.enable_vision_for_images);
    assert_eq!(updated_cfg.llm_timeout_secs, 30);
    assert!(updated_cfg.auto_review_enabled);
    assert_eq!(updated_cfg.auto_review_max_followups, 2);

    // Ingest token lifecycle & verification.
    let created_tok = repo
        .create_draft_ingest_token(CreateDraftIngestTokenRequest {
            name: "iOS Shortcut".into(),
            default_source: Some(DraftSource::Shortcut),
            default_domain: Some(DraftDomain::Life),
            default_kind: Some(DraftKind::Todo),
            default_tags: Some(vec!["mobile".into()]),
            default_workspace_hint: Some("ws-app".into()),
            allow_direct_dispatch: None,
        })
        .await
        .unwrap();
    assert!(created_tok.plaintext_token.starts_with("tf_in_"));
    let verified = repo
        .verify_draft_ingest_token(&created_tok.plaintext_token)
        .await
        .unwrap()
        .expect("token should verify");
    assert_eq!(verified.token_id, created_tok.token.token_id);

    // Deduplicated lookup on (source_token_id, external_ref).
    let d_in = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "from shortcut".into(),
            source: DraftSource::Shortcut,
            source_token_id: Some(verified.token_id.clone()),
            external_ref: Some("ext-001".into()),
            title: None,
            domain: None,
            kind: None,
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let dup = repo
        .find_draft_by_ingest_ref(&verified.token_id, "ext-001")
        .await
        .unwrap()
        .expect("dedup lookup hit");
    assert_eq!(dup.draft_id, d_in.draft_id);

    // Rotate invalidates old token; patch disables token.
    let rotated = repo
        .rotate_draft_ingest_token(&verified.token_id)
        .await
        .unwrap();
    assert_ne!(rotated.plaintext_token, created_tok.plaintext_token);
    assert!(
        repo.verify_draft_ingest_token(&created_tok.plaintext_token)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repo.verify_draft_ingest_token(&rotated.plaintext_token)
            .await
            .unwrap()
            .is_some()
    );
    repo.patch_draft_ingest_token(
        &verified.token_id,
        PatchDraftIngestTokenRequest {
            enabled: Some(false),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        repo.verify_draft_ingest_token(&rotated.plaintext_token)
            .await
            .unwrap()
            .is_none()
    );

    // Attachment handover & deletion guard after formal dispatch.
    let att = repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: None,
            draft_id: d_in.draft_id.clone(),
            original_filename: "bug.png".into(),
            mime_type: "image/png".into(),
            size_bytes: 2048,
            sha256: sha256_hex('b'),
            storage_rel_path: format!("{}/att_bug", d_in.draft_id),
        })
        .await
        .unwrap();

    let (dispatched, cleanup_paths) = repo
        .mark_draft_dispatched(DraftDispatchRecord {
            draft_id: d_in.draft_id.clone(),
            dispatched_mode: taskflow_proto::DraftDispatchMode::WorkTask,
            workspace_id: "ws-target".into(),
            task_id: Some("WT-1".into()),
            item_id: Some("TI-1".into()),
            session_key: None,
            commit_sha: Some(sha1_hex('c')),
            attachment_updates: vec![AttachmentHandoverUpdate {
                attachment_id: att.attachment_id.clone(),
                handover_status: AttachmentHandoverStatus::HandedOver,
                handover_workspace_id: Some("ws-target".into()),
                handover_rel_path: Some(format!("drafts/{}/bug.png", d_in.draft_id)),
                handover_commit_sha: Some(sha1_hex('c')),
            }],
        })
        .await
        .unwrap();
    assert_eq!(dispatched.status, DraftStatus::Dispatched);
    assert_eq!(cleanup_paths, vec![format!("{}/att_bug", d_in.draft_id)]);
    assert_eq!(
        dispatched.attachments[0].handover_status,
        AttachmentHandoverStatus::HandedOver
    );

    let (att_after, rel_after) = repo
        .get_draft_attachment_with_path(&d_in.draft_id, &att.attachment_id)
        .await
        .unwrap();
    assert_eq!(
        att_after.handover_rel_path.as_deref(),
        Some(format!("drafts/{}/bug.png", d_in.draft_id).as_str())
    );
    assert!(rel_after.is_none());

    let del_err = repo
        .delete_draft_attachment(&d_in.draft_id, &att.attachment_id)
        .await
        .unwrap_err();
    assert!(matches!(del_err, TaskFlowError::InvalidRequest(_)));
}

#[tokio::test]
async fn draft_security_locking_atomicity_and_query_edge_cases() {
    use taskflow_proto::{
        CreateDraftIngestTokenRequest, DraftDomain, DraftKind, DraftListQuery, DraftSource,
        DraftStatus, PatchDraftIngestTokenRequest, PatchDraftRequest, TaskPriority,
    };
    use taskflow_storage::{CreateDraftRecord, DraftDispatchRecord};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // 1. Atomic ingest idempotency & empty external_ref normalization + unlocked token defaults.
    let tok = repo
        .create_draft_ingest_token(CreateDraftIngestTokenRequest {
            name: "Hook".into(),
            default_source: Some(DraftSource::Webhook),
            default_domain: Some(DraftDomain::Life),
            default_kind: Some(DraftKind::Todo),
            default_tags: Some(vec!["default-tag".into()]),
            default_workspace_hint: None,
            allow_direct_dispatch: None,
        })
        .await
        .unwrap();
    assert_eq!(tok.plaintext_token.len(), "tf_in_".len() + 64);

    let (d1, dedup1) = repo
        .create_or_get_draft_by_ingest_ref(CreateDraftRecord {
            draft_id: None,
            raw_content: "100% latency spike in foo_bar".into(),
            source: DraftSource::Webhook,
            source_token_id: Some(tok.token.token_id.clone()),
            external_ref: Some("idem-atomic-1".into()),
            title: None,
            domain: Some(DraftDomain::Life),
            kind: Some(DraftKind::Todo),
            tags: vec!["default-tag".into()],
            priority: None,
            initial_locked_fields: Some(vec![]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!dedup1);
    assert!(d1.user_locked_fields.is_empty());

    let (d1_again, dedup2) = repo
        .create_or_get_draft_by_ingest_ref(CreateDraftRecord {
            draft_id: None,
            raw_content: "duplicate retry".into(),
            source: DraftSource::Webhook,
            source_token_id: Some(tok.token.token_id.clone()),
            external_ref: Some("idem-atomic-1".into()),
            title: None,
            domain: None,
            kind: None,
            tags: vec![],
            priority: None,
            initial_locked_fields: Some(vec![]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(dedup2);
    assert_eq!(d1_again.draft_id, d1.draft_id);

    // Empty external_ref normalized to None does not conflict across two calls.
    let (_, e1) = repo
        .create_or_get_draft_by_ingest_ref(CreateDraftRecord {
            draft_id: None,
            raw_content: "empty ref one".into(),
            source: DraftSource::Webhook,
            source_token_id: Some(tok.token.token_id.clone()),
            external_ref: Some("   ".into()),
            title: None,
            domain: None,
            kind: None,
            tags: vec![],
            priority: None,
            initial_locked_fields: Some(vec![]),
            ..Default::default()
        })
        .await
        .unwrap();
    let (_, e2) = repo
        .create_or_get_draft_by_ingest_ref(CreateDraftRecord {
            draft_id: None,
            raw_content: "empty ref two".into(),
            source: DraftSource::Webhook,
            source_token_id: Some(tok.token.token_id.clone()),
            external_ref: Some("".into()),
            title: None,
            domain: None,
            kind: None,
            tags: vec![],
            priority: None,
            initial_locked_fields: Some(vec![]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!e1 && !e2);

    // 2. Patch only locks fields that actually changed.
    let patched = repo
        .patch_draft(
            &d1.draft_id,
            PatchDraftRequest {
                title: Some("Only Title Edited".into()),
                domain: d1.domain,
                kind: d1.kind,
                tags: Some(d1.tags.clone()),
                lock_edited_fields: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched.user_locked_fields, vec!["title".to_string()]);

    // 3. LIKE wildcard escaping + invalid status/domain filter error.
    let wild_pct = repo
        .list_drafts(&DraftListQuery {
            q: Some("%".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(wild_pct.entries.len(), 1);
    assert_eq!(wild_pct.entries[0].draft_id, d1.draft_id);

    let bad_status = repo
        .list_drafts(&DraftListQuery {
            status: Some("NOT_A_STATUS".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(bad_status, TaskFlowError::InvalidRequest(_)));

    // 4. Token PATCH rejects whitespace-only name and supports clearing default_domain.
    let bad_tok_patch = repo
        .patch_draft_ingest_token(
            &tok.token.token_id,
            PatchDraftIngestTokenRequest {
                name: Some("   ".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(bad_tok_patch, TaskFlowError::InvalidRequest(_)));

    let cleared_tok = repo
        .patch_draft_ingest_token(
            &tok.token.token_id,
            PatchDraftIngestTokenRequest {
                clear_default_domain: Some(true),
                clear_default_kind: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(cleared_tok.default_domain.is_none());
    assert!(cleared_tok.default_kind.is_none());

    // 5. Double dispatch & editing finalized drafts are rejected with Conflict.
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d1.draft_id.clone(),
        dispatched_mode: taskflow_proto::DraftDispatchMode::AcpTurn,
        workspace_id: "ws-x".into(),
        task_id: None,
        item_id: None,
        session_key: Some("main".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();

    let double_disp = repo
        .mark_draft_dispatched(DraftDispatchRecord {
            draft_id: d1.draft_id.clone(),
            dispatched_mode: taskflow_proto::DraftDispatchMode::WorkTask,
            workspace_id: "ws-x".into(),
            task_id: None,
            item_id: None,
            session_key: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(double_disp, TaskFlowError::Conflict(_)));

    let edit_final = repo
        .patch_draft(
            &d1.draft_id,
            PatchDraftRequest {
                title: Some("Should Fail".into()),
                priority: Some(TaskPriority::P0),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(edit_final, TaskFlowError::Conflict(_)));

    let ok_archive = repo
        .patch_draft(
            &d1.draft_id,
            PatchDraftRequest {
                status: Some(DraftStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ok_archive.status, DraftStatus::Archived);
}

#[tokio::test]
async fn draft_lifecycle_auto_completion_reopen_checklist_and_terminal_cleanup() {
    use taskflow_proto::{
        AttachmentHandoverStatus, CommitReason, CommitWorkspaceStateRequest, CreateTaskItemRequest,
        CreateWorkTaskRequest, DraftCleanupRequest, DraftDispatchMode, DraftDomain, DraftKind,
        DraftListQuery, DraftSource, DraftStatus, ExecutionDriverMode, MigrateWorkspaceRequest,
        MigrationMode, PatchDraftRequest, TaskItemAction, UpdateDraftCleanupSettingsRequest,
    };
    use taskflow_storage::{
        AttachmentHandoverUpdate, CreateDraftRecord, DraftDispatchRecord, NewDraftAttachmentRecord,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-1".into()),
        name: "n1".into(),
        endpoint: "http://127.0.0.1:19999".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50_000,
        disk_used_mb: 1_000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-life".into()),
                name: "lifecycle-ws".into(),
                owner_group: "core".into(),
                common_goal: "test draft lifecycle".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    // 1. Checklist persistence & alignment
    let d_work = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "修复对账精度问题".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("对账精度修复".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Issue),
            tags: vec!["billing".into()],
            priority: Some(TaskPriority::P1),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let d_work = repo
        .patch_draft(
            &d_work.draft_id,
            PatchDraftRequest {
                action_items: Some(vec!["补充单测".into(), "更新文档".into()]),
                action_items_done: Some(vec![true, false]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(d_work.action_items_done, vec![true, false]);

    // 2. Dispatch WORK_TASK -> execution snapshot -> auto-complete on TaskItem terminal
    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "对账修复".into(),
                goal_description: "goal".into(),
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
                step_index: None,
                name: "步骤1".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let (disp_work, _) = repo
        .mark_draft_dispatched(DraftDispatchRecord {
            draft_id: d_work.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            task_id: Some(task.task_id.clone()),
            item_id: Some(item.item_id.clone()),
            session_key: None,
            commit_sha: Some(sha1_hex('1')),
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    assert_eq!(
        disp_work
            .execution
            .as_ref()
            .map(|e| e.summary_state.as_str()),
        Some("QUEUED")
    );

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-1".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-1"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    // Mark item FAILED -> dispatched_attention == 1
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: Some("compile failed".into()),
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let list_failed = repo
        .list_drafts(&DraftListQuery {
            status: Some("DISPATCHED".into()),
            exec_state: Some("FAILED".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(list_failed.entries.len(), 1);
    assert_eq!(list_failed.counts.dispatched_attention, 1);

    // Retry the failed item before committing authoritative COMPLETED state.
    repo.apply_task_item_action(&item.item_id, TaskItemAction::Retry, None)
        .await
        .unwrap();

    // Now commit authoritative state COMPLETED with structured_outcome -> draft stays DISPATCHED + AWAITING_REVIEW!
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 1,
            instance_token: tok.clone(),
            git_branch: "ws/ws-life/epoch-1".into(),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(
                json!({"response_preview": "所有对账单测已通过并修复舍入误差"}),
            ),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    // P1-1: Even when completing the sole item rolls the workspace up to COMPLETED via
    // recompute_rollup_tx, WORK_TASK drafts must NOT auto-complete; they remain DISPATCHED +
    // AWAITING_REVIEW until human sign-off or explicit workspace completion.
    let sole_item_review = repo.get_draft(&d_work.draft_id).await.unwrap();
    assert_eq!(sole_item_review.status, DraftStatus::Dispatched);
    assert_eq!(
        sole_item_review
            .execution
            .as_ref()
            .map(|e| e.summary_state.as_str()),
        Some("AWAITING_REVIEW")
    );
    let counts_review = repo
        .list_drafts(&DraftListQuery::default())
        .await
        .unwrap()
        .counts;
    assert_eq!(counts_review.dispatched_awaiting_review, 1);

    // Explicitly completing the workspace (human/operator action) DOES auto-complete dispatched drafts.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Completed, None)
        .await
        .unwrap();
    let completed_draft = repo.get_draft(&d_work.draft_id).await.unwrap();
    assert_eq!(completed_draft.status, DraftStatus::Completed);
    assert_eq!(
        completed_draft.completed_by.as_deref(),
        Some("AUTO_WORKSPACE_COMPLETED")
    );
    assert!(
        completed_draft
            .resolution_summary
            .as_deref()
            .unwrap_or("")
            .contains("舍入误差")
    );

    // 2b. WORK_TASK item completing while workspace stays open (sibling unfinished item)
    //     must NOT auto-complete the draft; it stays DISPATCHED + AWAITING_REVIEW for human sign-off.
    let d_work_review = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "调研缓存一致性方案并输出设计文档".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("缓存一致性调研".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let item_work_review = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "输出设计文档".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-review",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "调研缓存一致性",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let item_sibling_open = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "主对话保持活跃".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "main",
                    "session_mode": "MULTI_TURN",
                    "prompt": "keep workspace open",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let _ = repo
        .mark_draft_dispatched(DraftDispatchRecord {
            draft_id: d_work_review.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            task_id: Some(task.task_id.clone()),
            item_id: Some(item_work_review.item_id.clone()),
            session_key: Some("draft-review".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 2,
            instance_token: tok.clone(),
            git_branch: "ws/ws-life/epoch-1".into(),
            git_commit_sha: sha1_hex('e'),
            context_digest_sha256: sha256_hex('f'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item_work_review.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"response_preview": "已完成设计方案，请审阅确认"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let review_draft = repo.get_draft(&d_work_review.draft_id).await.unwrap();
    assert_eq!(
        review_draft.status,
        DraftStatus::Dispatched,
        "WORK_TASK item completion while workspace is still open must stay DISPATCHED"
    );
    assert_eq!(
        review_draft
            .execution
            .as_ref()
            .map(|e| e.summary_state.as_str()),
        Some("AWAITING_REVIEW")
    );
    assert!(
        review_draft
            .execution
            .as_ref()
            .and_then(|e| e.outcome_preview.as_deref())
            .unwrap_or("")
            .contains("设计方案")
    );
    // P1-1 & P2-2: record_draft_followup enforces expected_item_id CAS and overwrites last_review_note
    // rather than leaking stale GAPS_FOUND notes into a new MANUAL_FOLLOWUP round.
    let cas_err = repo
        .record_draft_followup(
            &d_work_review.draft_id,
            Some("ITM-WRONG-EXPECTED"),
            &task.task_id,
            "ITM-NEXT",
            "draft-review-r1",
            Some("MANUAL_FOLLOWUP"),
            Some("不会生效"),
        )
        .await
        .unwrap_err();
    assert!(matches!(cas_err, TaskFlowError::Conflict(_)));
    let _ = repo
        .record_draft_review_result(
            &d_work_review.draft_id,
            &item_work_review.item_id,
            "GAPS_FOUND",
            Some("上一轮旧遗漏说明"),
        )
        .await
        .unwrap();
    let fu_updated = repo
        .record_draft_followup(
            &d_work_review.draft_id,
            Some(&item_work_review.item_id),
            &task.task_id,
            &item_work_review.item_id,
            "draft-review-r1",
            Some("MANUAL_FOLLOWUP"),
            None,
        )
        .await
        .unwrap();
    assert_eq!(fu_updated.followup_count, 1);
    assert_eq!(
        fu_updated.last_review_status.as_deref(),
        Some("MANUAL_FOLLOWUP")
    );
    assert_eq!(
        fu_updated.last_review_note, None,
        "new review status with empty note must not retain stale previous review note"
    );

    // P2-1: Completing a DISPATCHED draft with no manual summary & default "MANUAL" source
    // normalizes completed_by -> MANUAL_REVIEW and backfills outcome_preview into resolution_summary.
    let review_completed = repo
        .complete_draft(&d_work_review.draft_id, None, "MANUAL")
        .await
        .unwrap();
    assert_eq!(review_completed.status, DraftStatus::Completed);
    assert_eq!(
        review_completed.completed_by.as_deref(),
        Some("MANUAL_REVIEW")
    );
    assert!(
        review_completed
            .resolution_summary
            .as_deref()
            .unwrap_or("")
            .contains("设计方案"),
        "expected outcome_preview fallback in resolution_summary, got {:?}",
        review_completed.resolution_summary
    );
    let _ = repo.delete_draft(&d_work_review.draft_id).await.unwrap();
    repo.delete_task_item(&item_sibling_open.item_id)
        .await
        .unwrap();
    // COMPLETED guard: rejects metadata edit, status rollback, attachment upload, and merge; allows resolution_summary
    let comp_meta_err = repo
        .patch_draft(
            &d_work.draft_id,
            PatchDraftRequest {
                title: Some("不允许修改".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(comp_meta_err, TaskFlowError::Conflict(_)));
    let comp_rollback_err = repo
        .patch_draft(
            &d_work.draft_id,
            PatchDraftRequest {
                status: Some(DraftStatus::Kept),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(comp_rollback_err, TaskFlowError::Conflict(_)));
    let comp_att_err = repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: None,
            draft_id: d_work.draft_id.clone(),
            original_filename: "late.txt".into(),
            mime_type: "text/plain".into(),
            size_bytes: 16,
            sha256: sha256_hex('l'),
            storage_rel_path: format!("{}/late", d_work.draft_id),
        })
        .await
        .unwrap_err();
    assert!(matches!(comp_att_err, TaskFlowError::Conflict(_)));
    let comp_res_ok = repo
        .patch_draft(
            &d_work.draft_id,
            PatchDraftRequest {
                resolution_summary: Some("所有对账单测已通过并修复舍入误差（已复核）".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        comp_res_ok
            .resolution_summary
            .as_deref()
            .unwrap_or("")
            .contains("已复核")
    );

    // 3. ACP_TURN draft entering SESSION_IDLE must NOT auto-complete; stays AWAITING_REVIEW
    let d_acp = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "排查慢 SQL".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("慢 SQL 排查".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Issue),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let item_acp = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "ACP 排查".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-acp",
                    "prompt": "排查慢 SQL",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let _ = repo
        .mark_draft_dispatched(DraftDispatchRecord {
            draft_id: d_acp.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::AcpTurn,
            workspace_id: ws.workspace_id.clone(),
            task_id: Some(task.task_id.clone()),
            item_id: Some(item_acp.item_id.clone()),
            session_key: Some("draft-acp".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    // Reset workspace to Active via action and commit SESSION_IDLE
    let _ = repo
        .apply_task_item_action(&item_acp.item_id, TaskItemAction::Retry, None)
        .await;
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 3,
            instance_token: tok.clone(),
            git_branch: "ws/ws-life/epoch-1".into(),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('d'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item_acp.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(
                json!({"response_preview": "已定位索引缺失，建议添加联合索引"}),
            ),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let acp_after_idle = repo.get_draft(&d_acp.draft_id).await.unwrap();
    assert_eq!(acp_after_idle.status, DraftStatus::Dispatched);
    assert_eq!(
        acp_after_idle
            .execution
            .as_ref()
            .map(|e| e.summary_state.as_str()),
        Some("AWAITING_REVIEW")
    );
    // DISPATCHED draft cannot be deleted directly
    let del_disp_err = repo.delete_draft(&d_acp.draft_id).await.unwrap_err();
    assert!(matches!(del_disp_err, TaskFlowError::Conflict(_)));

    // Manual complete & reopen
    let acp_done = repo
        .complete_draft(&d_acp.draft_id, Some("已人工验收".into()), "MANUAL_REVIEW")
        .await
        .unwrap();
    assert_eq!(acp_done.status, DraftStatus::Completed);
    let acp_reopened = repo.reopen_draft(&d_acp.draft_id).await.unwrap();
    assert_eq!(acp_reopened.status, DraftStatus::Triaged);
    assert_eq!(acp_reopened.reopen_count, 1);
    assert!(acp_reopened.completed_at.is_none());

    // 4. Terminal cleanup safety boundaries
    let d_kept = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "长期备忘".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("备忘".into()),
            domain: Some(DraftDomain::Life),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.patch_draft(
        &d_kept.draft_id,
        PatchDraftRequest {
            status: Some(DraftStatus::Kept),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Empty statuses or non-terminal status in cleanup request must fail with InvalidRequest
    let empty_cleanup = repo
        .preview_cleanup_drafts(&DraftCleanupRequest {
            statuses: vec![],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(empty_cleanup, TaskFlowError::InvalidRequest(_)));

    let bad_cleanup = repo
        .preview_cleanup_drafts(&DraftCleanupRequest {
            statuses: vec![DraftStatus::Kept],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(bad_cleanup, TaskFlowError::InvalidRequest(_)));

    // Create archived draft with RETAINED_FALLBACK attachment vs CONTROL_LOCAL attachment
    let d_fallback = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "外部仓归档草案".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("外部仓归档".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let att_fb = repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: None,
            draft_id: d_fallback.draft_id.clone(),
            original_filename: "sole.log".into(),
            mime_type: "text/plain".into(),
            size_bytes: 512,
            sha256: sha256_hex('f'),
            storage_rel_path: format!("{}/sole", d_fallback.draft_id),
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_fallback.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: "ws-ext".into(),
        task_id: None,
        item_id: None,
        session_key: None,
        commit_sha: None,
        attachment_updates: vec![AttachmentHandoverUpdate {
            attachment_id: att_fb.attachment_id.clone(),
            handover_status: AttachmentHandoverStatus::RetainedFallback,
            handover_workspace_id: Some("ws-ext".into()),
            handover_rel_path: None,
            handover_commit_sha: None,
        }],
    })
    .await
    .unwrap();
    repo.patch_draft(
        &d_fallback.draft_id,
        PatchDraftRequest {
            status: Some(DraftStatus::Archived),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Preview with preserve_retained_fallback_attachments = true skips d_fallback, matches d_work
    let prev = repo
        .preview_cleanup_drafts(&DraftCleanupRequest {
            statuses: vec![DraftStatus::Completed, DraftStatus::Archived],
            older_than_days: None,
            domain: None,
            preserve_retained_fallback_attachments: Some(true),
            draft_ids: None,
        })
        .await
        .unwrap();
    assert_eq!(prev.matched_count, 1);
    assert_eq!(prev.skipped_protected_attachment_count, 1);
    assert_eq!(prev.by_status.completed, 1);

    // Execute cleanup: d_work deleted, d_fallback & d_kept preserved
    let (res, _paths) = repo
        .execute_cleanup_drafts(&DraftCleanupRequest {
            statuses: vec![DraftStatus::Completed, DraftStatus::Archived],
            older_than_days: None,
            domain: None,
            preserve_retained_fallback_attachments: Some(true),
            draft_ids: None,
        })
        .await
        .unwrap();
    assert_eq!(res.deleted_count, 1);
    assert!(repo.get_draft(&d_work.draft_id).await.is_err());
    assert!(repo.get_draft(&d_fallback.draft_id).await.is_ok());
    assert!(repo.get_draft(&d_kept.draft_id).await.is_ok());

    // Execute cleanup with preserve_retained_fallback_attachments = false deletes d_fallback & returns its path
    let (res2, paths2) = repo
        .execute_cleanup_drafts(&DraftCleanupRequest {
            statuses: vec![DraftStatus::Archived],
            older_than_days: None,
            domain: None,
            preserve_retained_fallback_attachments: Some(false),
            draft_ids: Some(vec![d_fallback.draft_id.clone(), d_kept.draft_id.clone()]),
        })
        .await
        .unwrap();
    assert_eq!(res2.deleted_count, 1);
    assert_eq!(res2.skipped_non_terminal_count, 1);
    assert_eq!(paths2, vec![format!("{}/sole", d_fallback.draft_id)]);
    assert!(repo.get_draft(&d_kept.draft_id).await.is_ok());

    // 5. Cleanup settings roundtrip & run recording
    let cfg = repo
        .update_draft_cleanup_settings(UpdateDraftCleanupSettingsRequest {
            enabled: true,
            statuses: vec![DraftStatus::Completed, DraftStatus::Merged],
            retention_days: Some(14),
            preserve_retained_fallback_attachments: Some(true),
        })
        .await
        .unwrap();
    assert!(cfg.enabled);
    assert_eq!(cfg.retention_days, 14);
    let recorded = repo.record_draft_cleanup_run(5, 4096).await.unwrap();
    assert!(recorded.last_run_at.is_some());
    assert_eq!(recorded.last_deleted_count, 5);
    assert_eq!(recorded.last_freed_bytes, 4096);
}

#[tokio::test]
async fn test_next_runnable_item_allows_ready_item_when_other_session_is_idle() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-idle-test".into()),
        name: "Idle Test Node".into(),
        endpoint: "http://127.0.0.1:9123".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "session-idle-ws".into(),
                owner_group: "core".into(),
                common_goal: "verify SessionIdle does not block independent READY items".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-idle-test".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("node-idle-test"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    // Create a multi-turn ACP session item and park it in SESSION_IDLE.
    let (chat_task, chat_item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "hello",
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(chat_task.task_id.clone()),
            active_item_id: Some(chat_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    // Create an independent WorkTask READY item and another READY item that depends on chat_item.
    let wt = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Dispatched Draft Task".into(),
                goal_description: "run while main chat is idle".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let dep_item = repo
        .create_task_item(
            &ws.workspace_id,
            &wt.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                name: "Depends on chat session".into(),
                depends_on: vec![chat_item.item_id.clone()],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::default(),
                driver_config: None,
                exec_command: "echo dep".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let indep_item = repo
        .create_task_item(
            &ws.workspace_id,
            &wt.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(2),
                name: "Independent draft item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::default(),
                driver_config: None,
                exec_command: "echo indep".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    // Independent item MUST be runnable even though chat_item is SESSION_IDLE.
    let picked = repo
        .next_runnable_item(&ws.workspace_id)
        .await
        .unwrap()
        .expect("independent READY item should not be blocked by SessionIdle");
    assert_eq!(picked.1.item_id, indep_item.item_id);

    // Dependent item explicitly depending on the SESSION_IDLE item must remain blocked.
    let picked_pref = repo
        .next_runnable_item_preferring(&ws.workspace_id, Some(&dep_item.item_id))
        .await
        .unwrap()
        .expect("fallback to independent item when preferred depends on SessionIdle");
    assert_eq!(picked_pref.1.item_id, indep_item.item_id);

    // While chat_item is actively RUNNING, no other item may be scheduled.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(chat_task.task_id.clone()),
            active_item_id: Some(chat_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(60),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert!(
        repo.next_runnable_item(&ws.workspace_id)
            .await
            .unwrap()
            .is_none(),
        "RUNNING item must still enforce strict serial execution"
    );

    // Once chat_item returns to SESSION_IDLE, independent item becomes runnable again.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(chat_task.task_id),
            active_item_id: Some(chat_item.item_id),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(65),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let picked_again = repo
        .next_runnable_item(&ws.workspace_id)
        .await
        .unwrap()
        .expect("independent READY item should be runnable once turn yields to SessionIdle");
    assert_eq!(picked_again.1.item_id, indep_item.item_id);
}

#[tokio::test]
async fn test_session_config_option_sync_and_background_reclaim_status_cleanup() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-reclaim-db".into()),
        name: "Reclaim DB Node".into(),
        endpoint: "http://127.0.0.1:9124".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "reclaim-db-ws".into(),
                owner_group: "core".into(),
                common_goal: "verify config sync and subsession cleanup".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-reclaim-db".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("node-reclaim-db"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    // Park both a main session item and a background draft-* sub-session item in SESSION_IDLE.
    let (main_task, main_item, _) = repo
        .ensure_session_turn_item_with_options(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "main turn",
            Some("gemini-4-neon"),
            Some("high"),
            &[],
        )
        .await
        .unwrap();
    let (draft_task, draft_item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "draft-sub1",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "draft turn",
        )
        .await
        .unwrap();

    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(draft_task.task_id.clone()),
            active_item_id: Some(draft_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(main_task.task_id.clone()),
            active_item_id: Some(main_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    // 1. Hot-switch config option persistence: switching to orchestrator clears thought_level.
    let updated_cnt = repo
        .update_session_idle_item_config_option(
            &ws.workspace_id,
            "main",
            "model",
            "gemini-pro-orchestrator-neon",
        )
        .await
        .unwrap();
    assert_eq!(updated_cnt, 1);
    let main_after_orch = repo.get_task_item(&main_item.item_id).await.unwrap();
    let cfg_orch: taskflow_proto::AcpDriverConfig =
        serde_json::from_value(main_after_orch.driver_config.unwrap()).unwrap();
    assert_eq!(
        cfg_orch.model.as_deref(),
        Some("gemini-pro-orchestrator-neon")
    );
    assert_eq!(cfg_orch.thought_level, None);

    // Switching thought_level updates driver_config.thought_level.
    let updated_tl = repo
        .update_session_idle_item_config_option(&ws.workspace_id, "main", "thought_level", "xhigh")
        .await
        .unwrap();
    assert_eq!(updated_tl, 1);
    let main_after_tl = repo.get_task_item(&main_item.item_id).await.unwrap();
    let cfg_tl: taskflow_proto::AcpDriverConfig =
        serde_json::from_value(main_after_tl.driver_config.unwrap()).unwrap();
    assert_eq!(cfg_tl.thought_level.as_deref(), Some("xhigh"));

    // 2. Background reaper terminal report (status: None) completes draft_item WITHOUT overwriting workspace active_item_id (main_item).
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: None,
            active_task_id: Some(draft_task.task_id.clone()),
            active_item_id: Some(draft_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let draft_item_now = repo.get_task_item(&draft_item.item_id).await.unwrap();
    assert_eq!(draft_item_now.status, TaskItemStatus::Completed);
    let ws_after_bg = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(
        ws_after_bg.active_item_id.as_deref(),
        Some(main_item.item_id.as_str()),
        "background terminal item report must not overwrite workspace active_item_id"
    );

    // 3. Explicit complete_session_idle_items_for_session on main completes main_item AND clears workspace active_item_id.
    let closed_cnt = repo
        .complete_session_idle_items_for_session(&ws.workspace_id, "main")
        .await
        .unwrap();
    assert_eq!(closed_cnt, 1);
    let main_item_now = repo.get_task_item(&main_item.item_id).await.unwrap();
    assert_eq!(main_item_now.status, TaskItemStatus::Completed);
    let ws_after_close = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(
        ws_after_close.active_item_id, None,
        "closing active SESSION_IDLE session must clear workspace active_item_id"
    );
}

#[tokio::test]
async fn ensure_session_turn_item_handles_attachment_only_and_clears_stale_attachments() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-att-turn".into()),
                name: "Attachment Turn WS".into(),
                owner_group: "core".into(),
                common_goal: "verify attachment-only turn and stale attachment clearing".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let att = taskflow_proto::TurnAttachmentRef {
        attachment_id: "att-1".into(),
        filename: "shot.png".into(),
        mime_type: "image/png".into(),
        size_bytes: 42,
        rel_path: "tmp/chat-attachments/att-1/shot.png".into(),
        sha256: "abc123".into(),
    };

    // 1) Attachment-only turn (empty prompt) must succeed and store attachment on the created item.
    let (_task, item1, reused1) = repo
        .ensure_session_turn_item_with_options(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "   ",
            None,
            None,
            std::slice::from_ref(&att),
        )
        .await
        .unwrap();
    assert!(!reused1);
    let cfg1 = item1.acp_driver_config().unwrap();
    assert_eq!(cfg1.attachments.len(), 1);
    assert_eq!(cfg1.attachments[0].filename, "shot.png");

    // 2) Subsequent text-only turn reusing the PENDING/READY item must overwrite (clear) stale attachments.
    let (_task2, item2, reused2) = repo
        .ensure_session_turn_item_with_options(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "follow up without files",
            None,
            None,
            &[],
        )
        .await
        .unwrap();
    assert!(!reused2);
    assert_eq!(item2.item_id, item1.item_id);
    let cfg2 = item2.acp_driver_config().unwrap();
    assert!(
        cfg2.attachments.is_empty(),
        "stale attachments from previous turn must be cleared on text-only reuse"
    );
    assert_eq!(cfg2.prompt, "follow up without files");
}

#[tokio::test]
async fn workspace_acp_defaults_create_patch_clear_and_orchestrator_normalization() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-acp-defaults".into()),
                name: "ACP Defaults WS".into(),
                owner_group: "core".into(),
                common_goal: "verify workspace default_acp_model & thought_level".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: Some("  gemini-pro-orchestrator-neon  ".into()),
                default_acp_thought_level: Some("high".into()),
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    assert_eq!(
        ws.default_acp_model.as_deref(),
        Some("gemini-pro-orchestrator-neon")
    );
    assert_eq!(
        ws.default_acp_thought_level, None,
        "orchestrator model must auto-clear thought_level on create"
    );

    let patched_non_orch = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                default_acp_model: Some("gemini-4-neon".into()),
                default_acp_thought_level: Some("medium".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        patched_non_orch.default_acp_model.as_deref(),
        Some("gemini-4-neon")
    );
    assert_eq!(
        patched_non_orch.default_acp_thought_level.as_deref(),
        Some("medium")
    );

    let cleared = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                default_acp_model: Some("   ".into()),
                default_acp_thought_level: Some("".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(cleared.default_acp_model, None);
    assert_eq!(cleared.default_acp_thought_level, None);

    // Seed non-orchestrator + effort again, then switch model only to orchestrator.
    let seeded = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                default_acp_model: Some("gemini-4-neon".into()),
                default_acp_thought_level: Some("high".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(seeded.default_acp_thought_level.as_deref(), Some("high"));

    let switched_orch = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                default_acp_model: Some("gemini-pro-orchestrator".into()),
                default_acp_thought_level: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        switched_orch.default_acp_model.as_deref(),
        Some("gemini-pro-orchestrator")
    );
    assert_eq!(
        switched_orch.default_acp_thought_level, None,
        "switching to orchestrator with thought_level=None must clear previous thought_level"
    );

    // Verify patch_workspace syncs/clears non-terminal `main` ACP items without touching sub-sessions,
    // and update_session_idle_item_config_option handles `"reasoning_effort"`.
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-acp-sync".into()),
        name: "ACP Sync Node".into(),
        endpoint: "http://127.0.0.1:9124".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-acp-sync".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (bound_ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("node-acp-sync"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = bound_ws.instance_token.clone().unwrap();

    let (main_task, main_item, _) = repo
        .ensure_session_turn_item_with_options(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "initial turn",
            Some("gemini-pro-orchestrator"),
            None,
            &[],
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: bound_ws.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(main_task.task_id.clone()),
            active_item_id: Some(main_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let (_, sub_item, _) = repo
        .ensure_session_turn_item_with_options(
            &ws.workspace_id,
            "draft-sub",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "sub turn",
            Some("claude-sonnet-5-5"),
            None,
            &[],
        )
        .await
        .unwrap();

    repo.patch_workspace(
        &ws.workspace_id,
        PatchWorkspaceRequest {
            default_acp_model: Some("gemini-4-neon".into()),
            default_acp_thought_level: Some("low".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let main_after_patch = repo.get_task_item(&main_item.item_id).await.unwrap();
    let main_cfg_after = main_after_patch.acp_driver_config().unwrap();
    assert_eq!(main_cfg_after.model.as_deref(), Some("gemini-4-neon"));
    assert_eq!(main_cfg_after.thought_level.as_deref(), Some("low"));

    let sub_after_patch = repo.get_task_item(&sub_item.item_id).await.unwrap();
    assert_eq!(
        sub_after_patch
            .acp_driver_config()
            .unwrap()
            .model
            .as_deref(),
        Some("claude-sonnet-5-5"),
        "patch_workspace must not overwrite sub-session items"
    );

    let eff_cnt = repo
        .update_session_idle_item_config_option(
            &ws.workspace_id,
            "main",
            "reasoning_effort",
            "high",
        )
        .await
        .unwrap();
    assert_eq!(eff_cnt, 1);
    let main_after_eff = repo.get_task_item(&main_item.item_id).await.unwrap();
    assert_eq!(
        main_after_eff
            .acp_driver_config()
            .unwrap()
            .thought_level
            .as_deref(),
        Some("high")
    );

    repo.patch_workspace(
        &ws.workspace_id,
        PatchWorkspaceRequest {
            default_acp_model: Some("".into()),
            default_acp_thought_level: Some("".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let main_after_clear = repo.get_task_item(&main_item.item_id).await.unwrap();
    let main_cfg_cleared = main_after_clear.acp_driver_config().unwrap();
    assert_eq!(main_cfg_cleared.model, None);
    assert_eq!(main_cfg_cleared.thought_level, None);
}

#[tokio::test]
async fn draft_subsession_lifecycle_state_machine_and_recovery() {
    use taskflow_proto::{
        DraftDispatchMode, DraftDomain, DraftKind, DraftSource, DraftStatus,
        SubsessionReclaimStatus,
    };
    use taskflow_storage::{CreateDraftRecord, DraftDispatchRecord};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    let d_passed = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "已通过自动核验的派生草案".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Passed Subsession Draft".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_passed.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: "ws-sub".into(),
        task_id: Some("tsk-a".into()),
        item_id: Some("item-a".into()),
        session_key: Some("draft-a".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    repo.record_draft_review_result(
        &d_passed.draft_id,
        "item-a",
        "PASSED",
        Some("auto review ok"),
    )
    .await
    .unwrap();

    let d_plain = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "未配置自动核验的派生草案".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Plain Subsession Draft".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_plain.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: "ws-sub".into(),
        task_id: Some("tsk-b".into()),
        item_id: Some("item-b".into()),
        session_key: Some("draft-b".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();

    assert!(
        !repo
            .mark_draft_subsession_pending_reclaim(&d_passed.draft_id, "wrong-item")
            .await
            .unwrap()
    );
    assert!(
        repo.mark_draft_subsession_pending_reclaim(&d_passed.draft_id, "item-a")
            .await
            .unwrap()
    );
    assert!(
        repo.mark_draft_subsession_pending_reclaim(&d_plain.draft_id, "item-b")
            .await
            .unwrap()
    );

    let pending_ws = repo
        .list_workspaces_with_pending_subsession_work()
        .await
        .unwrap();
    assert_eq!(pending_ws, vec!["ws-sub".to_string()]);

    let claimed_one = repo
        .claim_pending_main_reclaim_drafts("ws-sub", Some(std::slice::from_ref(&d_passed.draft_id)))
        .await
        .unwrap();
    assert_eq!(claimed_one.len(), 1);
    assert_eq!(claimed_one[0].draft_id, d_passed.draft_id);
    assert_eq!(
        claimed_one[0].subsession_reclaim_status,
        Some(SubsessionReclaimStatus::MainReclaiming)
    );

    let claimed_two = repo
        .claim_pending_main_reclaim_drafts("ws-sub", None)
        .await
        .unwrap();
    assert_eq!(claimed_two.len(), 1);
    assert_eq!(claimed_two[0].draft_id, d_plain.draft_id);

    repo.rollback_main_reclaim_to_pending(std::slice::from_ref(&d_plain.draft_id))
        .await
        .unwrap();
    assert_eq!(
        repo.get_draft(&d_plain.draft_id)
            .await
            .unwrap()
            .subsession_reclaim_status,
        Some(SubsessionReclaimStatus::PendingMainReclaim)
    );

    repo.set_drafts_main_review_item_id(
        std::slice::from_ref(&d_passed.draft_id),
        "main-item-1",
        None,
    )
    .await
    .unwrap();
    let reclaimed = repo
        .complete_main_subsession_reclaim(
            "ws-sub",
            "main-item-1",
            None,
            Some("main verified and organized deliverables"),
        )
        .await
        .unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(
        reclaimed[0].subsession_reclaim_status,
        Some(SubsessionReclaimStatus::Reclaimed)
    );
    assert!(reclaimed[0].subsession_reclaimed_at.is_some());
    assert_eq!(
        reclaimed[0].main_review_summary.as_deref(),
        Some("main verified and organized deliverables")
    );
    assert_eq!(
        reclaimed[0].last_review_status.as_deref(),
        Some("PASSED"),
        "existing auto-review PASSED verdict must be preserved"
    );
    assert_eq!(
        reclaimed[0].last_review_note.as_deref(),
        Some("auto review ok")
    );

    let claimed_plain = repo
        .claim_pending_main_reclaim_drafts("ws-sub", None)
        .await
        .unwrap();
    assert_eq!(claimed_plain.len(), 1);
    repo.set_drafts_main_review_item_id(
        std::slice::from_ref(&d_plain.draft_id),
        "main-item-2",
        None,
    )
    .await
    .unwrap();
    let reclaimed_plain = repo
        .complete_main_subsession_reclaim("ws-sub", "main-item-2", None, Some("plain accepted"))
        .await
        .unwrap();
    assert_eq!(
        reclaimed_plain[0].last_review_status.as_deref(),
        Some("MAIN_REVIEWED"),
        "unset last_review_status should populate MAIN_REVIEWED"
    );

    let destroyable = repo
        .list_drafts_needing_subsession_destroy("ws-sub")
        .await
        .unwrap();
    assert_eq!(destroyable.len(), 2);

    assert!(
        repo.mark_draft_subsession_destroyed(&d_passed.draft_id, Some("draft-a"))
            .await
            .unwrap()
    );
    let d_passed_after = repo.get_draft(&d_passed.draft_id).await.unwrap();
    assert_eq!(
        d_passed_after.subsession_reclaim_status,
        Some(SubsessionReclaimStatus::Destroyed)
    );
    assert!(d_passed_after.subsession_destroyed_at.is_some());
    assert_eq!(d_passed_after.status, DraftStatus::Dispatched);

    assert_eq!(
        repo.mark_draft_subsession_destroyed_by_session_key("ws-sub", "main")
            .await
            .unwrap(),
        0,
        "main session key must never be marked destroyed"
    );
    assert_eq!(
        repo.mark_draft_subsession_destroyed_by_session_key("ws-sub", "draft-b")
            .await
            .unwrap(),
        1
    );
    assert!(
        repo.list_workspace_active_subsession_drafts("ws-sub")
            .await
            .unwrap()
            .is_empty()
    );

    // Fail reclaim transitions to RECLAIM_FAILED and stops pending auto-retry.
    let d_fail = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "回收失败测试".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Fail Reclaim Draft".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_fail.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: "ws-sub".into(),
        task_id: Some("tsk-fail".into()),
        item_id: Some("item-fail".into()),
        session_key: Some("draft-fail".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    repo.mark_draft_subsession_pending_reclaim(&d_fail.draft_id, "item-fail")
        .await
        .unwrap();
    repo.claim_pending_main_reclaim_drafts("ws-sub", None)
        .await
        .unwrap();
    repo.set_drafts_main_review_item_id(
        std::slice::from_ref(&d_fail.draft_id),
        "main-item-fail",
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        repo.fail_main_subsession_reclaim("ws-sub", "main-item-fail", "simulated error")
            .await
            .unwrap(),
        1
    );
    let d_fail_after = repo.get_draft(&d_fail.draft_id).await.unwrap();
    assert_eq!(
        d_fail_after.subsession_reclaim_status,
        Some(SubsessionReclaimStatus::ReclaimFailed)
    );
    assert!(
        repo.list_workspaces_with_pending_subsession_work()
            .await
            .unwrap()
            .is_empty()
    );

    // Stale MAIN_RECLAIMING recovery rolls back to PENDING_MAIN_RECLAIM.
    let d_stale = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "超时恢复测试".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Stale Reclaim Draft".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_stale.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: "ws-sub".into(),
        task_id: Some("tsk-stale".into()),
        item_id: Some("item-stale".into()),
        session_key: Some("draft-stale".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    repo.mark_draft_subsession_pending_reclaim(&d_stale.draft_id, "item-stale")
        .await
        .unwrap();
    repo.claim_pending_main_reclaim_drafts("ws-sub", None)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert_eq!(
        repo.recover_stale_main_reclaiming_drafts("ws-sub", 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        repo.get_draft(&d_stale.draft_id)
            .await
            .unwrap()
            .subsession_reclaim_status,
        Some(SubsessionReclaimStatus::PendingMainReclaim)
    );
}

#[tokio::test]
async fn draft_subsession_reopen_followup_main_and_idle_running_helpers() {
    use taskflow_proto::{
        DraftDispatchMode, DraftDomain, DraftKind, DraftSource, DraftStatus,
        SubsessionReclaimStatus,
    };
    use taskflow_storage::{CreateDraftRecord, DraftDispatchRecord};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // 1. Followup onto "main" clears subsession_reclaim_status; followup onto "draft-*" sets Active.
    let d_fu = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "补充执行会话切换测试".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Followup Session Switch".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_fu.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: "ws-fu".into(),
        task_id: Some("tsk-fu".into()),
        item_id: Some("itm-fu-1".into()),
        session_key: Some("draft-fu-1".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    let d_fu_main = repo
        .record_draft_followup(
            &d_fu.draft_id,
            Some("itm-fu-1"),
            "tsk-fu",
            "itm-fu-2",
            "main",
            Some("MANUAL_FOLLOWUP"),
            Some("run in main"),
        )
        .await
        .unwrap();
    assert_eq!(
        d_fu_main.subsession_reclaim_status, None,
        "followup into main must clear ephemeral subsession_reclaim_status"
    );
    let d_fu_draft = repo
        .record_draft_followup(
            &d_fu.draft_id,
            Some("itm-fu-2"),
            "tsk-fu",
            "itm-fu-3",
            "draft-fu-2",
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        d_fu_draft.subsession_reclaim_status,
        Some(SubsessionReclaimStatus::Active)
    );

    // 2. Reopening from MAIN_RECLAIMING removes it from active subsessions, retries physical destroy,
    //    and leaves pending work empty once destroyed (even with mixed-case/padded session key).
    let d_reopen = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "Reopen 清理状态测试".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Reopen Cleanup Draft".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_reopen.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: "ws-reopen-sub".into(),
        task_id: Some("tsk-r".into()),
        item_id: Some("itm-r".into()),
        session_key: Some("draft-reopen1".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    repo.mark_draft_subsession_pending_reclaim(&d_reopen.draft_id, "itm-r")
        .await
        .unwrap();
    repo.claim_pending_main_reclaim_drafts("ws-reopen-sub", None)
        .await
        .unwrap();
    repo.set_drafts_main_review_item_id(
        std::slice::from_ref(&d_reopen.draft_id),
        "main-itm-r",
        None,
    )
    .await
    .unwrap();

    let reopened = repo.reopen_draft(&d_reopen.draft_id).await.unwrap();
    assert_eq!(reopened.status, DraftStatus::Triaged);
    assert_eq!(reopened.subsession_reclaim_status, None);
    assert_eq!(reopened.main_review_item_id, None);
    assert!(
        repo.list_workspace_active_subsession_drafts("ws-reopen-sub")
            .await
            .unwrap()
            .is_empty(),
        "reopened TRIAGED draft must not appear in active subsession context"
    );
    assert_eq!(
        repo.list_drafts_needing_subsession_destroy("ws-reopen-sub")
            .await
            .unwrap()
            .len(),
        1,
        "reopened draft with un-destroyed draft-* session must still be queued for physical sweep"
    );
    assert_eq!(
        repo.list_workspaces_with_pending_subsession_work()
            .await
            .unwrap(),
        vec!["ws-reopen-sub".to_string()]
    );
    assert!(
        repo.mark_draft_subsession_destroyed(&d_reopen.draft_id, Some("  DRAFT-REOPEN1  "))
            .await
            .unwrap(),
        "case-insensitive trimmed session key should match"
    );
    assert!(
        repo.list_workspaces_with_pending_subsession_work()
            .await
            .unwrap()
            .is_empty()
    );

    // 3. mark_session_idle_item_running & revert_running_item_to_session_idle helpers.
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-idle-run".into()),
        name: "Idle Run Node".into(),
        endpoint: "http://127.0.0.1:19999".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 2,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-idle-run".into()),
                name: "Idle Run Helper".into(),
                owner_group: "default".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-idle-run".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("node-idle-run"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();
    let (task, item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "hello",
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: ws.context_revision + 1,
            instance_token: tok,
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('d'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-idle-run".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            structured_outcome: Some(json!({"response_preview": "stale turn outcome"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert!(
        repo.get_task_item(&item.item_id)
            .await
            .unwrap()
            .structured_outcome
            .is_some()
    );

    assert!(
        repo.mark_session_idle_item_running(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
    );
    let reused_running = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(reused_running.status, TaskItemStatus::Running);
    assert!(
        reused_running.structured_outcome.is_none(),
        "mark_session_idle_item_running must clear stale structured_outcome_json"
    );
    assert!(
        !repo
            .mark_session_idle_item_running(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
    );
    assert!(
        repo.revert_running_item_to_session_idle(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
    );
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );
}

#[tokio::test]
async fn report_workspace_status_only_bumps_version_on_state_change() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-ver-test".into()),
        name: "node-ver-test".into(),
        endpoint: "http://127.0.0.1:19998".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-ver-test".into()),
                name: "Version Churn Guard".into(),
                owner_group: "default".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-ver-test".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("node-ver-test"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();

    let (task, item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "hello",
        )
        .await
        .unwrap();

    // First ACTIVE transition bumps version.
    let ws_active = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_bound.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Active),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::Running),
                item_progress_pct: Some(10),
                pending_interaction: None,
                clear_pending_interaction: false,
                disk_quota_exceeded: false,
                last_error: None,
                runtime_seq: 0,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    let v_active = ws_active.version;

    // Telemetry-only progress update while still ACTIVE must NOT bump version.
    let ws_tele = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_active.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Active),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: None,
                item_progress_pct: Some(42),
                pending_interaction: None,
                clear_pending_interaction: false,
                disk_quota_exceeded: false,
                last_error: None,
                runtime_seq: 0,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_tele.version, v_active);

    // State/error transition (`Blocked` + error) MUST bump version.
    let ws_blocked = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_active.current_epoch,
                instance_token: tok,
                status: Some(WorkspaceStatus::Blocked),
                active_task_id: Some(task.task_id),
                active_item_id: Some(item.item_id),
                item_status: Some(TaskItemStatus::Failed),
                item_progress_pct: Some(42),
                pending_interaction: None,
                clear_pending_interaction: false,
                disk_quota_exceeded: false,
                last_error: Some("boom".into()),
                runtime_seq: 0,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_blocked.version, v_active + 1);

    let err = repo
        .apply_workspace_action(
            &ws.workspace_id,
            WorkspaceAction::Resume,
            Some(v_active),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, taskflow_proto::TaskFlowError::Conflict(_)));

    let resumed = repo
        .apply_workspace_action(
            &ws.workspace_id,
            WorkspaceAction::Resume,
            Some(v_active + 1),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resumed.status, WorkspaceStatus::Idle);
    assert!(resumed.last_error.is_none());
}

#[tokio::test]
async fn draft_dispatch_work_task_atomic_commits_and_rolls_back_cleanly() {
    use taskflow_proto::{
        AttachmentHandoverStatus, DraftDispatchMode, DraftDomain, DraftKind, DraftSource,
        DraftStatus, SubsessionReclaimStatus,
    };
    use taskflow_storage::{
        AtomicWorkTaskDraftDispatch, AttachmentHandoverUpdate, CreateDraftRecord,
        DraftDispatchRecord, NewDraftAttachmentRecord,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-wt-atomic".into()),
                name: "WorkTask Atomic".into(),
                owner_group: "default".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let draft = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-WT-ATOMIC-1".into()),
            raw_content: "原子派发测试".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("原子派发".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let att = repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: None,
            draft_id: draft.draft_id.clone(),
            original_filename: "spec.md".into(),
            mime_type: "text/markdown".into(),
            size_bytes: 128,
            sha256: sha256_hex('a'),
            storage_rel_path: format!("{}/spec.md", draft.draft_id),
        })
        .await
        .unwrap();

    // 1. Missing attachment update mid-transaction MUST roll back work_tasks & task_items completely.
    let err = repo
        .dispatch_draft_work_task_atomic(AtomicWorkTaskDraftDispatch {
            draft_id: draft.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Will Rollback".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({ "source_draft_id": draft.draft_id }),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Will Rollback Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-1",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "【来自 L0 临时草案 DRF-WT-ATOMIC-1 的正式分派】",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-1".into()),
            commit_sha: Some(sha1_hex('1')),
            attachment_updates: vec![AttachmentHandoverUpdate {
                attachment_id: "ATT-MISSING".into(),
                handover_status: AttachmentHandoverStatus::HandedOver,
                handover_workspace_id: Some(ws.workspace_id.clone()),
                handover_rel_path: Some("drafts/DRF-WT-ATOMIC-1/missing.md".into()),
                handover_commit_sha: Some(sha1_hex('1')),
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(err, TaskFlowError::NotFound(_)));
    assert!(
        repo.list_work_tasks(&ws.workspace_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        repo.list_workspace_items(&ws.workspace_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        repo.get_draft(&draft.draft_id).await.unwrap().status,
        DraftStatus::Captured
    );

    // 2. Migrating workspace MUST reject and create 0 tasks/items.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Migrating, None)
        .await
        .unwrap();
    let err_mig = repo
        .dispatch_draft_work_task_atomic(AtomicWorkTaskDraftDispatch {
            draft_id: draft.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Migrating Reject".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({ "source_draft_id": draft.draft_id }),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Migrating Reject Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-1",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "【来自 L0 临时草案 DRF-WT-ATOMIC-1 的正式分派】",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-1".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(err_mig, TaskFlowError::Conflict(_)));
    assert!(
        repo.list_work_tasks(&ws.workspace_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        repo.list_workspace_items(&ws.workspace_id)
            .await
            .unwrap()
            .is_empty()
    );
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Unbound, None)
        .await
        .unwrap();

    // 3. Happy path commits WorkTask, READY TaskItem, DISPATCHED draft, and HANDED_OVER attachment atomically.
    let res = repo
        .dispatch_draft_work_task_atomic(AtomicWorkTaskDraftDispatch {
            draft_id: draft.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Atomic Success".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({ "source_draft_id": draft.draft_id }),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Atomic Success Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-1",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "【来自 L0 临时草案 DRF-WT-ATOMIC-1 的正式分派】",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-1".into()),
            commit_sha: Some(sha1_hex('2')),
            attachment_updates: vec![AttachmentHandoverUpdate {
                attachment_id: att.attachment_id.clone(),
                handover_status: AttachmentHandoverStatus::HandedOver,
                handover_workspace_id: Some(ws.workspace_id.clone()),
                handover_rel_path: Some("drafts/DRF-WT-ATOMIC-1/spec.md".into()),
                handover_commit_sha: Some(sha1_hex('2')),
            }],
        })
        .await
        .unwrap();
    assert_eq!(res.draft.status, DraftStatus::Dispatched);
    assert_eq!(res.item.status, TaskItemStatus::Ready);
    assert_eq!(
        res.draft.dispatched_item_id.as_deref(),
        Some(res.item.item_id.as_str())
    );
    assert_eq!(
        res.draft.subsession_reclaim_status,
        Some(SubsessionReclaimStatus::Active)
    );
    assert_eq!(
        res.cleanup_paths,
        vec![format!("{}/spec.md", draft.draft_id)]
    );
    assert_eq!(
        res.draft.attachments[0].handover_status,
        AttachmentHandoverStatus::HandedOver
    );

    // 4. Already-dispatched draft on second draft_id check -> rejected cleanly, duplicate dispatch impossible.
    let err_dup = repo
        .mark_draft_dispatched(DraftDispatchRecord {
            draft_id: draft.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            task_id: None,
            item_id: None,
            session_key: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(err_dup, TaskFlowError::Conflict(_)));
}

#[tokio::test]
async fn draft_dispatch_acp_turn_atomic_commits_and_rolls_back_cleanly() {
    use taskflow_proto::{
        AttachmentHandoverStatus, DraftDispatchMode, DraftDomain, DraftKind, DraftSource,
        DraftStatus,
    };
    use taskflow_storage::{
        AtomicAcpTurnDraftDispatch, AttachmentHandoverUpdate, CreateDraftRecord,
        NewDraftAttachmentRecord,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-acp-atomic".into()),
        name: "Node ACP".into(),
        endpoint: "sim://node-acp-atomic".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 10000,
        disk_used_mb: 100,
        host_info: None,
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-acp-atomic".into()),
                name: "ACP Atomic".into(),
                owner_group: "default".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-acp-atomic".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("node-acp-atomic"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    // 1. Missing attachment rolls back newly created ACP work_task + task_item.
    let d1 = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-ACP-A1".into()),
            raw_content: "acp turn 1".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("ACP 1".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let err_att = repo
        .dispatch_draft_acp_turn_atomic(AtomicAcpTurnDraftDispatch {
            draft_id: d1.draft_id.clone(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "draft-a1".into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "【来自 L0 临时草案 DRF-ACP-A1 的正式分派】".into(),
            model: None,
            thought_level: None,
            attachments: vec![],
            main_system_context: None,
            commit_sha: None,
            attachment_updates: vec![AttachmentHandoverUpdate {
                attachment_id: "ATT-NONEXISTENT".into(),
                handover_status: AttachmentHandoverStatus::HandedOver,
                handover_workspace_id: Some(ws.workspace_id.clone()),
                handover_rel_path: Some("drafts/DRF-ACP-A1/x.txt".into()),
                handover_commit_sha: None,
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(err_att, TaskFlowError::NotFound(_)));
    assert!(
        repo.list_work_tasks(&ws.workspace_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        repo.list_workspace_items(&ws.workspace_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        repo.get_draft(&d1.draft_id).await.unwrap().status,
        DraftStatus::Captured
    );

    // 2. Fresh isolated `draft-*` atomic dispatch succeeds.
    let att1 = repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: None,
            draft_id: d1.draft_id.clone(),
            original_filename: "notes.txt".into(),
            mime_type: "text/plain".into(),
            size_bytes: 32,
            sha256: sha256_hex('n'),
            storage_rel_path: format!("{}/notes.txt", d1.draft_id),
        })
        .await
        .unwrap();
    let res1 = repo
        .dispatch_draft_acp_turn_atomic(AtomicAcpTurnDraftDispatch {
            draft_id: d1.draft_id.clone(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "draft-a1".into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "【来自 L0 临时草案 DRF-ACP-A1 的正式分派】".into(),
            model: None,
            thought_level: None,
            attachments: vec![],
            main_system_context: None,
            commit_sha: Some(sha1_hex('a')),
            attachment_updates: vec![AttachmentHandoverUpdate {
                attachment_id: att1.attachment_id.clone(),
                handover_status: AttachmentHandoverStatus::HandedOver,
                handover_workspace_id: Some(ws.workspace_id.clone()),
                handover_rel_path: Some("drafts/DRF-ACP-A1/notes.txt".into()),
                handover_commit_sha: Some(sha1_hex('a')),
            }],
        })
        .await
        .unwrap();
    assert_eq!(res1.draft.status, DraftStatus::Dispatched);
    assert_eq!(res1.draft.dispatched_mode, Some(DraftDispatchMode::AcpTurn));
    assert_eq!(res1.item.status, TaskItemStatus::Ready);
    assert!(!res1.reused_idle);
    assert!(!res1.needs_start_or_resume);
    assert_eq!(
        res1.cleanup_paths,
        vec![format!("{}/notes.txt", d1.draft_id)]
    );

    // 3. When an item is actively RUNNING, ACP_TURN atomic dispatch rejects cleanly without mutating the draft.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(res1.task.task_id.clone()),
            active_item_id: Some(res1.item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(25),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let d2 = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-ACP-A2".into()),
            raw_content: "acp busy test".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("ACP Busy".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let err_busy = repo
        .dispatch_draft_acp_turn_atomic(AtomicAcpTurnDraftDispatch {
            draft_id: d2.draft_id.clone(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "draft-a2".into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "【来自 L0 临时草案 DRF-ACP-A2 的正式分派】".into(),
            model: None,
            thought_level: None,
            attachments: vec![],
            main_system_context: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(err_busy, TaskFlowError::Conflict(_)));
    assert_eq!(
        repo.get_draft(&d2.draft_id).await.unwrap().status,
        DraftStatus::Captured
    );

    // 4. Transition `draft-a1` to SESSION_IDLE; reusing `main` or `draft-a1` via atomic dispatch preserves SessionIdle when Idle and resets to Ready when Paused.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            context_revision: 1,
            git_branch: "ws/ws-acp-atomic/epoch-1".into(),
            git_commit_sha: sha1_hex('b'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(res1.task.task_id.clone()),
            trigger_item_id: Some(res1.item.item_id.clone()),
            active_item_cursor: Default::default(),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-acp-atomic".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    repo.reopen_draft(&d1.draft_id).await.unwrap();
    let res_reused_idle = repo
        .dispatch_draft_acp_turn_atomic(AtomicAcpTurnDraftDispatch {
            draft_id: d1.draft_id.clone(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "draft-a1".into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "【来自 L0 临时草案 DRF-ACP-A1 的正式分派】reused on idle".into(),
            model: None,
            thought_level: None,
            attachments: vec![],
            main_system_context: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    assert!(res_reused_idle.reused_idle);
    assert!(!res_reused_idle.needs_start_or_resume);
    assert_eq!(res_reused_idle.item.item_id, res1.item.item_id);
    assert_eq!(res_reused_idle.item.status, TaskItemStatus::SessionIdle);

    // Pause workspace and reuse `draft-a1` -> item must atomically transition SessionIdle -> Ready inside tx.
    repo.apply_workspace_action(&ws.workspace_id, WorkspaceAction::Pause, None, None)
        .await
        .unwrap();
    repo.reopen_draft(&d1.draft_id).await.unwrap();
    let res_reused_paused = repo
        .dispatch_draft_acp_turn_atomic(AtomicAcpTurnDraftDispatch {
            draft_id: d1.draft_id.clone(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "draft-a1".into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "【来自 L0 临时草案 DRF-ACP-A1 的正式分派】reused on paused".into(),
            model: None,
            thought_level: None,
            attachments: vec![],
            main_system_context: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    assert!(res_reused_paused.reused_idle);
    assert!(res_reused_paused.needs_start_or_resume);
    assert_eq!(res_reused_paused.item.status, TaskItemStatus::Ready);
}

#[tokio::test]
async fn draft_followup_atomic_rolls_back_on_cas_mismatch() {
    use taskflow_proto::{DraftDispatchMode, DraftDomain, DraftKind, DraftSource, DraftStatus};
    use taskflow_storage::{
        AtomicDraftFollowupInput, AtomicWorkTaskDraftDispatch, CreateDraftRecord,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-fu-atomic".into()),
                name: "Followup Atomic".into(),
                owner_group: "default".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let draft = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-FU-ATOMIC".into()),
            raw_content: "followup test".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Followup".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let disp = repo
        .dispatch_draft_work_task_atomic(AtomicWorkTaskDraftDispatch {
            draft_id: draft.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Followup Base".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({ "source_draft_id": draft.draft_id }),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Base Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-fu",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "【来自 L0 临时草案 DRF-FU-ATOMIC 的正式分派】",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-fu".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();

    // CAS mismatch on expected_item_id MUST roll back the newly inserted follow-up item.
    let err = repo
        .create_draft_followup_atomic(AtomicDraftFollowupInput {
            draft_id: draft.draft_id.clone(),
            expected_item_id: Some("ITM-STALE-ITEM".into()),
            workspace_id: ws.workspace_id.clone(),
            existing_task_id: Some(disp.task.task_id.clone()),
            create_task_req: None,
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Orphan Followup Should Rollback".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-fu-r1",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "followup round 1",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
            session_key: "draft-fu-r1".into(),
            review_status: Some("MANUAL_FOLLOWUP".into()),
            review_note: Some("note".into()),
            supersede_failed_item_id: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, TaskFlowError::Conflict(_)));
    let items_after_err = repo.list_workspace_items(&ws.workspace_id).await.unwrap();
    assert_eq!(items_after_err.len(), 1);
    assert_eq!(items_after_err[0].item_id, disp.item.item_id);

    // Valid follow-up commits atomically.
    let ok_res = repo
        .create_draft_followup_atomic(AtomicDraftFollowupInput {
            draft_id: draft.draft_id.clone(),
            expected_item_id: Some(disp.item.item_id.clone()),
            workspace_id: ws.workspace_id.clone(),
            existing_task_id: Some(disp.task.task_id.clone()),
            create_task_req: None,
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Followup Round 1".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-fu-r1",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "followup round 1",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
            session_key: "draft-fu-r1".into(),
            review_status: Some("MANUAL_FOLLOWUP".into()),
            review_note: Some("note".into()),
            supersede_failed_item_id: None,
        })
        .await
        .unwrap();
    assert_eq!(ok_res.draft.status, DraftStatus::Dispatched);
    assert_eq!(ok_res.draft.followup_count, 1);
    assert_eq!(
        ok_res.draft.dispatched_item_id.as_deref(),
        Some(ok_res.item.item_id.as_str())
    );
    assert_eq!(
        repo.list_workspace_items(&ws.workspace_id)
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn draft_dispatch_consistency_audit_and_reconcile_repairs_orphans_without_false_positives() {
    use taskflow_proto::{
        DraftDispatchAudit, DraftDispatchMode, DraftDomain, DraftKind, DraftSource, DraftStatus,
        SubsessionReclaimStatus,
    };
    use taskflow_storage::{CreateDraftRecord, DraftDispatchRecord};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-recon".into()),
        name: "Node Recon".into(),
        endpoint: "sim://node-recon".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 10000,
        disk_used_mb: 100,
        host_info: None,
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-recon".into()),
                name: "Reconcile WS".into(),
                owner_group: "default".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-recon".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("node-recon"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    // Orphan 1: WorkTask draft stuck in CAPTURED/TRIAGED with a COMPLETED ephemeral `draft-*` item.
    let d_orphan_wt = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-ORPHAN-WT".into()),
            raw_content: "orphan wt".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Orphan WT".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Issue),
            tags: vec![],
            priority: Some(TaskPriority::P1),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let wt_orphan = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Orphan WT".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P1,
                task_params: json!({ "source_draft_id": d_orphan_wt.draft_id }),
            },
        )
        .await
        .unwrap();
    let item_orphan_wt = repo
        .create_task_item(
            &ws.workspace_id,
            &wt_orphan.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Orphan WT Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-orphanwt",
                    "session_mode": "SINGLE_TURN",
                    "prompt": format!("【来自 L0 临时草案 {} 的正式分派】\n正文", d_orphan_wt.draft_id),
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            context_revision: 1,
            git_branch: "ws/ws-recon/epoch-1".into(),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('c'),
            trigger_task_id: Some(wt_orphan.task_id.clone()),
            trigger_item_id: Some(item_orphan_wt.item_id.clone()),
            active_item_cursor: Default::default(),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-recon".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    // Orphan 2: AcpTurn draft whose `ensure_session_turn_item_with_options` committed but draft was not marked DISPATCHED.
    let d_orphan_acp = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-ORPHAN-ACP".into()),
            raw_content: "orphan acp".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Orphan ACP".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let (acp_task, acp_item, _) = repo
        .ensure_session_turn_item_with_options(
            &ws.workspace_id,
            "draft-orphanacp",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            &format!(
                "【来自 L0 临时草案 {} 的正式分派】\n正文",
                d_orphan_acp.draft_id
            ),
            None,
            None,
            &[],
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(acp_task.task_id.clone()),
            active_item_id: Some(acp_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(30),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    // Negative control 1: Reopened draft (retains dispatched_item_id, status = TRIAGED) MUST NOT be auto-re-dispatched.
    let d_reopened = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-NEG-REOPENED".into()),
            raw_content: "reopened".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Neg Reopened".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let wt_reopen = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Neg Reopen".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({ "source_draft_id": d_reopened.draft_id }),
            },
        )
        .await
        .unwrap();
    let it_reopen = repo
        .create_task_item(
            &ws.workspace_id,
            &wt_reopen.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Neg Reopen Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-negreopen",
                    "session_mode": "SINGLE_TURN",
                    "prompt": format!("【来自 L0 临时草案 {} 的正式分派】", d_reopened.draft_id),
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_reopened.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: ws.workspace_id.clone(),
        task_id: Some(wt_reopen.task_id),
        item_id: Some(it_reopen.item_id),
        session_key: Some("draft-negreopen".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    repo.reopen_draft(&d_reopened.draft_id).await.unwrap();

    // Negative control 2: Draft prepared for reroute whose old item is in `dispatch_history` MUST NOT match that old item.
    let d_rerouted = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-NEG-REROUTE".into()),
            raw_content: "reroute".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Neg Reroute".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let wt_rr = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Neg RR".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({ "source_draft_id": d_rerouted.draft_id }),
            },
        )
        .await
        .unwrap();
    let it_rr = repo
        .create_task_item(
            &ws.workspace_id,
            &wt_rr.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Neg RR Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-negrr",
                    "session_mode": "SINGLE_TURN",
                    "prompt": format!("【来自 L0 临时草案 {} 的正式分派】", d_rerouted.draft_id),
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_rerouted.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: ws.workspace_id.clone(),
        task_id: Some(wt_rr.task_id.clone()),
        item_id: Some(it_rr.item_id.clone()),
        session_key: Some("draft-negrr".into()),
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    repo.prepare_draft_for_reroute(
        &d_rerouted.draft_id,
        DraftDispatchAudit {
            from_workspace_id: ws.workspace_id.clone(),
            to_workspace_id: ws.workspace_id.clone(),
            from_task_id: Some(wt_rr.task_id),
            from_item_id: Some(it_rr.item_id),
            from_session_key: Some("draft-negrr".into()),
            reason: Some("reroute mid-flight".into()),
            rerouted_at: "2026-12-10T00:00:00Z".into(),
        },
    )
    .await
    .unwrap();

    // Negative control 3: SKIPPED item matching a CAPTURED draft MUST NOT match.
    let d_skipped = repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-NEG-SKIP".into()),
            raw_content: "skip".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Neg Skip".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Note),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let wt_skip = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Neg Skip".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({ "source_draft_id": d_skipped.draft_id }),
            },
        )
        .await
        .unwrap();
    let it_skip = repo
        .create_task_item(
            &ws.workspace_id,
            &wt_skip.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Neg Skip Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-negskip",
                    "session_mode": "SINGLE_TURN",
                    "prompt": format!("【来自 L0 临时草案 {} 的正式分派】", d_skipped.draft_id),
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.apply_task_item_action(&it_skip.item_id, TaskItemAction::Skip, Some("cancelled"))
        .await
        .unwrap();

    // Read-only audit detects exactly the 2 real orphans without mutating them.
    let audit = repo
        .audit_and_reconcile_orphaned_draft_dispatches(false)
        .await
        .unwrap();
    assert_eq!(audit.anomalies_found, 2);
    assert_eq!(audit.anomalies_repaired, 0);
    assert!(audit.anomalies.iter().all(|a| !a.repaired));
    assert_eq!(
        repo.get_draft(&d_orphan_wt.draft_id).await.unwrap().status,
        DraftStatus::Captured
    );
    assert_eq!(
        repo.get_draft(&d_orphan_acp.draft_id).await.unwrap().status,
        DraftStatus::Captured
    );

    // Repair mode advances the 2 orphans and leaves all 3 negative controls untouched.
    let repaired = repo
        .audit_and_reconcile_orphaned_draft_dispatches(true)
        .await
        .unwrap();
    assert_eq!(repaired.anomalies_found, 2);
    assert_eq!(repaired.anomalies_repaired, 2);

    let wt_after = repo.get_draft(&d_orphan_wt.draft_id).await.unwrap();
    assert_eq!(wt_after.status, DraftStatus::Dispatched);
    assert_eq!(wt_after.dispatched_mode, Some(DraftDispatchMode::WorkTask));
    assert_eq!(
        wt_after.dispatched_item_id.as_deref(),
        Some(item_orphan_wt.item_id.as_str())
    );
    assert_eq!(
        wt_after.subsession_reclaim_status,
        Some(SubsessionReclaimStatus::PendingMainReclaim)
    );

    let acp_after = repo.get_draft(&d_orphan_acp.draft_id).await.unwrap();
    assert_eq!(acp_after.status, DraftStatus::Dispatched);
    assert_eq!(acp_after.dispatched_mode, Some(DraftDispatchMode::AcpTurn));
    assert_eq!(
        acp_after.dispatched_item_id.as_deref(),
        Some(acp_item.item_id.as_str())
    );
    assert_eq!(
        acp_after.dispatched_session_key.as_deref(),
        Some("draft-orphanacp")
    );
    assert_eq!(
        acp_after.subsession_reclaim_status,
        Some(SubsessionReclaimStatus::Active)
    );

    assert_eq!(
        repo.get_draft(&d_reopened.draft_id).await.unwrap().status,
        DraftStatus::Triaged
    );
    assert_eq!(
        repo.get_draft(&d_rerouted.draft_id).await.unwrap().status,
        DraftStatus::Triaged
    );
    assert_eq!(
        repo.get_draft(&d_skipped.draft_id).await.unwrap().status,
        DraftStatus::Captured
    );

    let clean_audit = repo
        .audit_and_reconcile_orphaned_draft_dispatches(false)
        .await
        .unwrap();
    assert_eq!(clean_audit.anomalies_found, 0);
}

#[tokio::test]
async fn item_dispatched_running_heartbeat_reconcile_subsessions_and_branch_normalization() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-sync".into()),
        name: "Sync Node".into(),
        endpoint: "http://127.0.0.1:9099".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();

    let (ws, created) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-SYNC-TEST".into()),
                name: "Sync Test".into(),
                owner_group: "default".into(),
                work_dir: Some("sync-test".into()),
                common_goal: "verify sync & subsessions".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    git_repo_url: "http://127.0.0.1/data.git".into(),
                    base_ref: "master".into(),
                    work_branch: Some("taskflow/WS-SYNC-TEST".into()),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                }),
                assigned_node_id: None,
                affinity_tags: vec![],
                routing_keywords: vec![],
                required_slots: 1,
                disk_quota_mb: 1024,
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                seed_files: vec![],
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                priority: TaskPriority::P2,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    assert!(created);

    // 1) Legacy work_branch normalization clears `taskflow/*` onto configured mainline `master`.
    let (norm_ws, changed) = repo
        .normalize_legacy_data_repo_branch(&ws.workspace_id)
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(
        norm_ws
            .process_data_store
            .as_ref()
            .and_then(|p| p.work_branch.as_deref()),
        None
    );

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-sync".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bind for sync test".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-sync"),
            WorkspaceStatus::Idle,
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
    let tok = ws.instance_token.clone().unwrap();

    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Sync Task".into(),
                goal_description: "goal".into(),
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
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: "Run Item".into(),
                depends_on: vec![],
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "main",
                    "session_mode": "MULTI_TURN",
                    "prompt": "do work",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    // 2) `mark_item_dispatched_running` immediately marks Idle -> Active and Ready -> Running.
    assert!(
        repo.mark_item_dispatched_running(&ws.workspace_id, &item.item_id, ws.current_epoch)
            .await
            .unwrap()
    );
    let ws_after_dispatch = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_after_dispatch.status, WorkspaceStatus::Active);
    assert_eq!(
        ws_after_dispatch.active_item_id.as_deref(),
        Some(item.item_id.as_str())
    );
    let item_after_dispatch = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(item_after_dispatch.status, TaskItemStatus::Running);

    // 3) Transition item/workspace to SessionIdle/IDLE, then verify heartbeat reconciles IDLE -> ACTIVE.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle
    );

    // Stale Active heartbeat referencing a SESSION_IDLE item must NOT revert SESSION_IDLE -> RUNNING or IDLE -> ACTIVE.
    repo.record_heartbeat(
        "node-sync",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: WorkspaceStatus::Active,
                active_item_id: Some(item.item_id.clone()),
                local_context_revision: 1,
                local_head_sha: None,
                has_active_execution: true,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle
    );

    // Under single-writer discipline, an Active heartbeat referencing a READY item
    // must NOT directly mutate task_items.status or force IDLE -> ACTIVE;
    // explicit dispatch marking via `mark_item_dispatched_running` transitions READY -> RUNNING.
    let ready_task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(2),
                name: "Ready Sync Task".into(),
                goal_description: "test single-writer dispatch & heartbeat discipline".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let ready_item = repo
        .create_task_item(
            &ws.workspace_id,
            &ready_task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Ready Item".into(),
                exec_type: "ACP".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "main",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "do ready work",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.record_heartbeat(
        "node-sync",
        NodeHeartbeatRequest {
            report_seq: 2,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: WorkspaceStatus::Active,
                active_item_id: Some(ready_item.item_id.clone()),
                local_context_revision: 1,
                local_head_sha: None,
                has_active_execution: true,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_task_item(&ready_item.item_id)
            .await
            .unwrap()
            .status,
        TaskItemStatus::Ready
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle
    );
    assert!(
        repo.mark_item_dispatched_running(&ws.workspace_id, &ready_item.item_id, ws.current_epoch)
            .await
            .unwrap()
    );
    assert_eq!(
        repo.get_task_item(&ready_item.item_id)
            .await
            .unwrap()
            .status,
        TaskItemStatus::Running
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Active
    );
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(ready_task.task_id.clone()),
            active_item_id: Some(ready_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    // 4) Controlled managed subsession CRUD & rework -> accept -> destroy lifecycle.
    let sub = repo
        .create_managed_subsession(taskflow_storage::CreateManagedSubsessionRecord {
            subsession_id: "SUB-TEST-1".into(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "sub-test1".into(),
            parent_session_key: "main".into(),
            title: "Sub Helper".into(),
            goal: "verify subsession repo".into(),
            context_brief: "subsessions/SUB-TEST-1/BRIEF.md".into(),
            context_files: vec!["subsessions/SUB-TEST-1/BRIEF.md".into()],
            focus_repos: vec![],
            task_id: task.task_id.clone(),
            item_id: "ITM-SUB-1".into(),
        })
        .await
        .unwrap();
    assert_eq!(sub.status, taskflow_proto::ManagedSubsessionStatus::Pending);
    assert!(
        repo.mark_managed_subsession_running(&ws.workspace_id, "SUB-TEST-1")
            .await
            .unwrap()
    );
    assert!(
        repo.mark_managed_subsession_pending_review(
            &ws.workspace_id,
            "SUB-TEST-1",
            "ITM-SUB-1",
            Some("output ok"),
        )
        .await
        .unwrap()
    );
    assert!(
        repo.mark_managed_subsession_reviewing(&ws.workspace_id, "SUB-TEST-1", "ITM-REV-1")
            .await
            .unwrap()
    );
    let reworked = repo
        .record_managed_subsession_rework(
            &ws.workspace_id,
            "SUB-TEST-1",
            "ITM-SUB-2",
            Some("needs fixes"),
            Some("fix edge case"),
        )
        .await
        .unwrap();
    assert_eq!(
        reworked.status,
        taskflow_proto::ManagedSubsessionStatus::ReworkRequested
    );
    assert_eq!(reworked.rework_count, 1);
    assert_eq!(
        reworked.review_decision,
        Some(taskflow_proto::ManagedSubsessionReviewDecision::Rework)
    );

    let accepted = repo
        .mark_managed_subsession_accepted(&ws.workspace_id, "SUB-TEST-1", Some("LGTM"))
        .await
        .unwrap();
    assert_eq!(
        accepted.status,
        taskflow_proto::ManagedSubsessionStatus::Accepted
    );
    let destroyed = repo
        .mark_managed_subsession_destroyed(&ws.workspace_id, "SUB-TEST-1")
        .await
        .unwrap();
    assert_eq!(
        destroyed.status,
        taskflow_proto::ManagedSubsessionStatus::Destroyed
    );
    assert!(destroyed.destroyed_at.is_some());

    // 5) Heartbeat stale-guard on IDLE + non-fencing idle-owner guard on COMPLETED.
    let sibling_item = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(2),
                depends_on: vec![item.item_id.clone()],
                name: "Pending Sibling".into(),
                exec_type: "ACP".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "main",
                    "session_mode": "MULTI_TURN",
                    "prompt": "follow up",
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle
    );

    // Delayed heartbeat referencing the already-COMPLETED item must NOT revert IDLE -> ACTIVE.
    repo.record_heartbeat(
        "node-sync",
        NodeHeartbeatRequest {
            report_seq: 3,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: WorkspaceStatus::Active,
                active_item_id: Some(item.item_id.clone()),
                local_context_revision: 1,
                local_head_sha: None,
                has_active_execution: true,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle
    );

    // Complete remaining item -> workspace COMPLETED; idle owner heartbeat must NOT be fenced.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(sibling_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            disk_quota_exceeded: false,
            last_error: None,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Completed
    );
    let hb_completed_idle = repo
        .record_heartbeat(
            "node-sync",
            NodeHeartbeatRequest {
                report_seq: 4,
                cpu_usage_pct: 2.0,
                mem_usage_pct: 8.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: ws.current_epoch,
                    instance_token: tok.clone(),
                    status: WorkspaceStatus::Idle,
                    active_item_id: None,
                    local_context_revision: 1,
                    local_head_sha: None,
                    has_active_execution: false,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert!(
        hb_completed_idle.response.fenced_workspace_ids.is_empty(),
        "idle owner on COMPLETED workspace (without migration completion) must not be fenced: {:?}",
        hb_completed_idle.response.fenced_workspace_ids
    );

    // Idle owner on COMPLETED workspace with in-flight OutcomeCommitGuard (has_active_execution=true) must also NOT be fenced.
    let hb_completed_idle_committing = repo
        .record_heartbeat(
            "node-sync",
            NodeHeartbeatRequest {
                report_seq: 5,
                cpu_usage_pct: 2.0,
                mem_usage_pct: 8.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: ws.current_epoch,
                    instance_token: tok.clone(),
                    status: WorkspaceStatus::Idle,
                    active_item_id: None,
                    local_context_revision: 1,
                    local_head_sha: None,
                    has_active_execution: true,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert!(
        hb_completed_idle_committing
            .response
            .fenced_workspace_ids
            .is_empty(),
        "idle owner on COMPLETED workspace with has_active_execution=true (committing outcome) must not be fenced: {:?}",
        hb_completed_idle_committing.response.fenced_workspace_ids
    );

    // Active report on a COMPLETED workspace must still be fenced.
    let hb_completed_active = repo
        .record_heartbeat(
            "node-sync",
            NodeHeartbeatRequest {
                report_seq: 6,
                cpu_usage_pct: 2.0,
                mem_usage_pct: 8.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: ws.current_epoch,
                    instance_token: tok,
                    status: WorkspaceStatus::Active,
                    active_item_id: None,
                    local_context_revision: 1,
                    local_head_sha: None,
                    has_active_execution: true,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hb_completed_active.response.fenced_workspace_ids,
        vec![ws.workspace_id.clone()],
        "active execution report on COMPLETED workspace must be fenced"
    );

    // 6) Rework on an already-DESTROYED subsession returns Conflict, and delete_workspace cascades rows.
    let rework_err = repo
        .record_managed_subsession_rework(
            &ws.workspace_id,
            "SUB-TEST-1",
            "ITM-ORPHAN",
            Some("too late"),
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(rework_err, taskflow_proto::TaskFlowError::Conflict(_)),
        "expected Conflict when reworking DESTROYED subsession, got {rework_err:?}"
    );
    repo.delete_workspace(&ws.workspace_id).await.unwrap();
    let remaining_subs = repo
        .list_workspace_managed_subsessions(&ws.workspace_id)
        .await
        .unwrap();
    assert!(
        remaining_subs.is_empty(),
        "delete_workspace must cascade-delete workspace_managed_subsessions, got {remaining_subs:?}"
    );
}

#[tokio::test]
async fn causal_runtime_seq_centralized_fsm_and_pre_checkpoint_completion_atomicity() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-causal".into()),
        name: "Causal Node".into(),
        endpoint: "http://127.0.0.1:9199".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-CAUSAL-1".into()),
                name: "Causal Test".into(),
                owner_group: "default".into(),
                work_dir: Some("causal-test".into()),
                common_goal: "verify causal runtime_seq and pre_checkpoint deferral".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                process_data_store: None,
                assigned_node_id: None,
                affinity_tags: vec![],
                routing_keywords: vec![],
                required_slots: 1,
                disk_quota_mb: 1024,
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                seed_files: vec![],
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                priority: TaskPriority::P2,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let order1 = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-causal".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bind causal test".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order1.order_id,
            Some("node-causal"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &order1.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let tok = ws.instance_token.clone().unwrap();
    assert_eq!(ws.runtime_seq, 0);

    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Causal Task".into(),
                goal_description: "test causal sequence".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();

    let mk_acp_item = |name: &str, step_index: u32, deps: Vec<String>| CreateTaskItemRequest {
        item_id: None,
        step_index: Some(step_index),
        depends_on: deps,
        name: name.into(),
        exec_type: "ACP".into(),
        driver_mode: ExecutionDriverMode::AcpAgent,
        driver_config: Some(json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": "MULTI_TURN",
            "prompt": "work",
        })),
        exec_command: String::new(),
        quiesce_hook_cmd: None,
        env_overrides: Default::default(),
        resumable: true,
        cross_platform: true,
    };

    let item1 = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_item("Step 1", 1, vec![]),
        )
        .await
        .unwrap();
    let item_skip = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_item("Step Skip", 2, vec![]),
        )
        .await
        .unwrap();
    let item_fail = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_item("Step Fail", 3, vec![]),
        )
        .await
        .unwrap();

    // 1) Causal sequence advances cleanly: seq=1 Running -> seq=2 SessionIdle; stale seq=1 report/commit/hb ignored.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item1.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(0),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let ws_s2 = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Idle),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item1.item_id.clone()),
                item_status: Some(TaskItemStatus::SessionIdle),
                item_progress_pct: Some(50),
                pending_interaction: None,
                clear_pending_interaction: true,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 2,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_s2.runtime_seq, 2);
    assert_eq!(ws_s2.status, WorkspaceStatus::Idle);

    // Out-of-order report with seq=1 (< 2) must be cleanly ignored (no revert to Active/Running).
    let ws_stale = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Active),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item1.item_id.clone()),
                item_status: Some(TaskItemStatus::Running),
                item_progress_pct: Some(10),
                pending_interaction: None,
                clear_pending_interaction: false,
                last_error: Some("stale err".into()),
                disk_quota_exceeded: false,
                runtime_seq: 1,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_stale.runtime_seq, 2);
    assert_eq!(ws_stale.status, WorkspaceStatus::Idle);
    assert_eq!(
        repo.get_task_item(&item1.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );

    // Out-of-order STATE_COMMIT with seq=1 (< 2) must NOT overwrite SessionIdle back to Running, nor drop runtime_seq.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 1,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
            git_commit_sha: sha1_hex('1'),
            context_digest_sha256: sha256_hex('1'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item1.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-causal".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(15),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .runtime_seq,
        2
    );
    assert_eq!(
        repo.get_task_item(&item1.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );

    // Stale heartbeat (runtime_seq=1 < 2) skips telemetry overwrite cleanly.
    repo.record_heartbeat(
        "node-causal",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 5.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: WorkspaceStatus::Active,
                active_item_id: Some(item1.item_id.clone()),
                local_context_revision: 1,
                has_active_execution: true,
                synced_commit_sha: Some(sha1_hex('9')),
                runtime_seq: 1,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .node_synced_commit_sha
            .as_deref(),
        Some(sha1_hex('1').as_str())
    );

    // 2) Legacy (runtime_seq=0) centralized FSM blocks illegal transitions on SKIPPED / FAILED / COMPLETED.
    repo.apply_task_item_action(&item_skip.item_id, TaskItemAction::Skip, Some("skip"))
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: None,
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_skip.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(20),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_task_item(&item_skip.item_id).await.unwrap().status,
        TaskItemStatus::Skipped
    );

    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_fail.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(30),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: Some("boom".into()),
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_fail.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 0,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_task_item(&item_fail.item_id).await.unwrap().status,
        TaskItemStatus::Failed
    );
    // Skip failed item so remaining item1 becomes the last item before workspace completion.
    repo.apply_task_item_action(&item_fail.item_id, TaskItemAction::Skip, Some("skip fail"))
        .await
        .unwrap();

    // 3) pre_checkpoint=true keeps completing item at SessionIdle and workspace Idle instead of
    //    prematurely entering COMPLETED; checkpoint_push failure falls back cleanly to Failed/Blocked;
    //    and subsequent STATE_COMMIT atomically transitions to COMPLETED + commits outcome/data_sha.
    let ws_pre_ckpt = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Idle),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item1.item_id.clone()),
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                pending_interaction: None,
                clear_pending_interaction: true,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 3,
                pre_checkpoint: true,
            },
        )
        .await
        .unwrap();
    let item1_pre_ckpt = repo.get_task_item(&item1.item_id).await.unwrap();
    assert_eq!(item1_pre_ckpt.status, TaskItemStatus::SessionIdle);
    assert_eq!(item1_pre_ckpt.progress_pct, 99);
    assert_eq!(
        ws_pre_ckpt.status,
        WorkspaceStatus::Idle,
        "pre_checkpoint=true fast report must defer COMPLETED until STATE_COMMIT"
    );
    assert_eq!(ws_pre_ckpt.runtime_seq, 3);

    // Heartbeat during pre_checkpoint window must NOT prematurely promote workspace to COMPLETED.
    repo.record_heartbeat(
        "node-causal",
        NodeHeartbeatRequest {
            report_seq: 2,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 5.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: WorkspaceStatus::Idle,
                active_item_id: None,
                local_context_revision: 1,
                has_active_execution: false,
                runtime_seq: 3,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle
    );

    // Simulate checkpoint_push failure fallback after pre_checkpoint=true: item MUST become Failed
    // and workspace MUST become Blocked (never flipped to Completed by leftover COMPLETED item state).
    let ws_ckpt_fail = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Blocked),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item1.item_id.clone()),
                item_status: Some(TaskItemStatus::Failed),
                item_progress_pct: Some(99),
                pending_interaction: None,
                clear_pending_interaction: true,
                last_error: Some("checkpoint push failed".into()),
                disk_quota_exceeded: false,
                runtime_seq: 4,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_ckpt_fail.status, WorkspaceStatus::Blocked);
    assert_eq!(
        repo.get_task_item(&item1.item_id).await.unwrap().status,
        TaskItemStatus::Failed
    );

    // Retry and rerun to completion: pre_checkpoint=true (seq=6) -> STATE_COMMIT (seq=6).
    repo.apply_task_item_action(&item1.item_id, TaskItemAction::Retry, None)
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item1.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 5,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item1.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 6,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();

    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 2,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
            git_commit_sha: sha1_hex('2'),
            context_digest_sha256: sha256_hex('2'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item1.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-causal".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"summary": "done cleanly"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: Some("main".into()),
            data_repo_commit_sha: Some(sha1_hex('d')),
            data_repos_snapshot: vec![],
            runtime_seq: 6,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ws_completed = repo.get_workspace(&ws.workspace_id).await.unwrap();
    let item1_done = repo.get_task_item(&item1.item_id).await.unwrap();
    assert_eq!(ws_completed.status, WorkspaceStatus::Completed);
    assert_eq!(ws_completed.runtime_seq, 6);
    assert_eq!(
        ws_completed.data_repo_head_sha.as_deref(),
        Some(sha1_hex('d').as_str())
    );
    assert_eq!(
        item1_done.structured_outcome,
        Some(json!({"summary": "done cleanly"}))
    );

    // Delayed IdleSuspend STATE_COMMIT (both seq=5 < 6 and legacy seq=0 FSM rejection) must NOT
    // regress item1 COMPLETED -> SESSION_IDLE or overwrite structured_outcome/last_error.
    for stale_seq in [5u64, 0u64] {
        let rev = if stale_seq == 5 { 3 } else { 4 };
        repo.commit_authoritative_state(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: rev,
                instance_token: tok.clone(),
                git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
                git_commit_sha: sha1_hex('3'),
                context_digest_sha256: sha256_hex('3'),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item1.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-causal".into()),
                commit_reason: CommitReason::IdleSuspend,
                item_status: Some(TaskItemStatus::SessionIdle),
                item_progress_pct: Some(50),
                structured_outcome: Some(json!({"stale": true})),
                guard_runs: vec![],
                item_error: Some("stale error".into()),
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: stale_seq,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    }
    let item1_after_stale = repo.get_task_item(&item1.item_id).await.unwrap();
    assert_eq!(item1_after_stale.status, TaskItemStatus::Completed);
    assert_eq!(
        item1_after_stale.structured_outcome,
        Some(json!({"summary": "done cleanly"}))
    );
    assert_eq!(item1_after_stale.last_error, None);

    // 4) Stale Active heartbeat (runtime_seq=5 < 6) on COMPLETED workspace does NOT fence,
    //    while non-stale Active heartbeat (runtime_seq=6 >= 6) DOES fence.
    let hb_stale_completed = repo
        .record_heartbeat(
            "node-causal",
            NodeHeartbeatRequest {
                report_seq: 3,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 5.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: ws.current_epoch,
                    instance_token: tok.clone(),
                    status: WorkspaceStatus::Active,
                    active_item_id: Some(item1.item_id.clone()),
                    local_context_revision: 1,
                    has_active_execution: true,
                    runtime_seq: 5,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert!(
        hb_stale_completed.response.fenced_workspace_ids.is_empty(),
        "stale pre-completion heartbeat must not fence completed owner: {:?}",
        hb_stale_completed.response.fenced_workspace_ids
    );

    let hb_nonstale_active = repo
        .record_heartbeat(
            "node-causal",
            NodeHeartbeatRequest {
                report_seq: 4,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 5.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: ws.current_epoch,
                    instance_token: tok.clone(),
                    status: WorkspaceStatus::Active,
                    active_item_id: None,
                    local_context_revision: 2,
                    has_active_execution: true,
                    runtime_seq: 6,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hb_nonstale_active.response.fenced_workspace_ids,
        vec![ws.workspace_id.clone()]
    );

    // 5) atomic_handover_epoch resets runtime_seq back to 0 on an active workspace.
    let (ws2, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-CAUSAL-2".into()),
                name: "Causal Handover Test".into(),
                owner_group: "default".into(),
                work_dir: Some("causal-test-2".into()),
                common_goal: "verify atomic_handover_epoch resets runtime_seq".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                process_data_store: None,
                assigned_node_id: None,
                affinity_tags: vec![],
                routing_keywords: vec![],
                required_slots: 1,
                disk_quota_mb: 1024,
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                seed_files: vec![],
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                priority: TaskPriority::P2,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order2a = repo
        .create_migration_order(
            &ws2.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-causal".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "initial bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws2_bound, _) = repo
        .atomic_handover_epoch(
            &ws2.workspace_id,
            &order2a.order_id,
            Some("node-causal"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &order2a.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let tok2 = ws2_bound.instance_token.clone().unwrap();
    let ws2_seq5 = repo
        .report_workspace_status(
            &ws2.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws2_bound.current_epoch,
                instance_token: tok2,
                status: Some(WorkspaceStatus::Idle),
                active_task_id: None,
                active_item_id: None,
                item_status: None,
                item_progress_pct: None,
                pending_interaction: None,
                clear_pending_interaction: false,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 5,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws2_seq5.runtime_seq, 5);

    let order2b = repo
        .create_migration_order(
            &ws2.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-causal".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "admin".into(),
                reason: "reset seq check".into(),
                force_takeover: true,
            },
        )
        .await
        .unwrap();
    let (ws_handover, _) = repo
        .atomic_handover_epoch(
            &ws2.workspace_id,
            &order2b.order_id,
            Some("node-causal"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    assert_eq!(ws_handover.runtime_seq, 0);
    assert_eq!(ws_handover.current_epoch, ws2_bound.current_epoch + 1);
}

#[tokio::test]
async fn draft_creation_workspace_binding_and_ingest_token_direct_dispatch() {
    use taskflow_proto::{
        CreateDraftIngestTokenRequest, DraftDispatchMode, DraftDomain, DraftKind,
        DraftMatchCandidate, DraftSource, DraftTriageMode, DraftTriageStatus,
        PatchDraftIngestTokenRequest, TaskPriority,
    };
    use taskflow_storage::{CreateDraftRecord, DraftTriageUpdate};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // 1. Creating a draft with matched_workspace_id locks it by default against L2 overwrite.
    let locked_draft = repo
        .create_draft(CreateDraftRecord {
            raw_content: "#WS-DIRECT check lock".into(),
            source: DraftSource::WebQuick,
            matched_workspace_id: Some("WS-DIRECT".into()),
            match_confidence: Some(1.0),
            match_reason: Some("提交指定工作区".into()),
            match_candidates: vec![DraftMatchCandidate {
                workspace_id: "WS-DIRECT".into(),
                workspace_name: "Direct WS".into(),
                confidence: 1.0,
                reason: "提交指定工作区".into(),
            }],
            matched_catalog_rev: Some(5),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        locked_draft.matched_workspace_id.as_deref(),
        Some("WS-DIRECT")
    );
    assert_eq!(locked_draft.match_confidence, Some(1.0));
    assert_eq!(locked_draft.matched_catalog_rev, 5);
    assert!(
        locked_draft
            .user_locked_fields
            .contains(&"matched_workspace_id".to_string())
    );

    let after_triage = repo
        .apply_draft_triage_result(
            &locked_draft.draft_id,
            DraftTriageUpdate {
                title: Some("Check Lock".into()),
                organized_summary: Some("Summary".into()),
                action_items: vec!["Step 1".into()],
                domain: Some(DraftDomain::Work),
                kind: Some(DraftKind::Todo),
                tags: vec!["tag".into()],
                priority: Some(TaskPriority::P2),
                triage_status: DraftTriageStatus::Done,
                triage_provider: DraftTriageMode::LlmApi,
                triage_error: None,
                matched_workspace_id: Some("WS-OTHER".into()),
                match_confidence: Some(0.88),
                match_reason: Some("LLM suggestion".into()),
                match_candidates: vec![],
                suggested_dispatch_mode: Some(DraftDispatchMode::WorkTask),
                matched_catalog_rev: Some(6),
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        after_triage.matched_workspace_id.as_deref(),
        Some("WS-DIRECT"),
        "LLM triage must not overwrite locked matched_workspace_id"
    );
    assert_eq!(
        after_triage
            .match_candidates
            .first()
            .map(|c| c.workspace_id.as_str()),
        Some("WS-DIRECT"),
        "locked matched_workspace_id candidate must stay first when incoming candidates are empty"
    );

    let after_other_cand = repo
        .apply_draft_triage_result(
            &locked_draft.draft_id,
            DraftTriageUpdate {
                title: Some("Check Lock 2".into()),
                organized_summary: Some("Summary 2".into()),
                action_items: vec!["Step 1".into()],
                domain: Some(DraftDomain::Work),
                kind: Some(DraftKind::Todo),
                tags: vec!["tag".into()],
                priority: Some(TaskPriority::P2),
                triage_status: DraftTriageStatus::Done,
                triage_provider: DraftTriageMode::LlmApi,
                triage_error: None,
                matched_workspace_id: Some("WS-OTHER".into()),
                match_confidence: Some(0.99),
                match_reason: Some("LLM override attempt".into()),
                match_candidates: vec![DraftMatchCandidate {
                    workspace_id: "WS-OTHER".into(),
                    workspace_name: "Other WS".into(),
                    confidence: 0.99,
                    reason: "LLM override attempt".into(),
                }],
                suggested_dispatch_mode: Some(DraftDispatchMode::WorkTask),
                matched_catalog_rev: Some(6),
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        after_other_cand.matched_workspace_id.as_deref(),
        Some("WS-DIRECT")
    );
    assert_eq!(after_other_cand.match_candidates.len(), 2);
    assert_eq!(
        after_other_cand.match_candidates[0].workspace_id,
        "WS-DIRECT"
    );
    assert_eq!(
        after_other_cand.match_candidates[1].workspace_id,
        "WS-OTHER"
    );

    // 2. Explicit empty initial_locked_fields leaves matched_workspace_id unlocked.
    let unlocked_draft = repo
        .create_draft(CreateDraftRecord {
            raw_content: "unlocked initial ws".into(),
            source: DraftSource::Webhook,
            matched_workspace_id: Some("WS-CAND".into()),
            match_confidence: Some(0.6),
            initial_locked_fields: Some(vec![]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        !unlocked_draft
            .user_locked_fields
            .contains(&"matched_workspace_id".to_string())
    );

    // 3. Ingest token allow_direct_dispatch defaults to false and toggles cleanly.
    let tok = repo
        .create_draft_ingest_token(CreateDraftIngestTokenRequest {
            name: "Restricted Hook".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!tok.token.allow_direct_dispatch);
    let verified = repo
        .verify_draft_ingest_token(&tok.plaintext_token)
        .await
        .unwrap()
        .unwrap();
    assert!(!verified.allow_direct_dispatch);

    let patched = repo
        .patch_draft_ingest_token(
            &tok.token.token_id,
            PatchDraftIngestTokenRequest {
                allow_direct_dispatch: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(patched.allow_direct_dispatch);
    let listed = repo.list_draft_ingest_tokens().await.unwrap();
    assert!(
        listed
            .iter()
            .any(|t| t.token_id == tok.token.token_id && t.allow_direct_dispatch)
    );
}

#[tokio::test]
async fn single_turn_session_idle_blocks_serial_dispatch_while_late_distinct_outcome_finalizes() {
    let mk_proto_item = |id: &str,
                         driver_mode: ExecutionDriverMode,
                         session_mode: Option<SessionMode>,
                         status: TaskItemStatus| {
        let driver_config = session_mode.map(|sm| {
            json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": sm,
                "prompt": "work",
            })
        });
        taskflow_proto::TaskItem {
            item_id: id.into(),
            task_id: "TSK-HELPER".into(),
            workspace_id: "WS-HELPER".into(),
            step_index: 1,
            depends_on: vec![],
            name: id.into(),
            exec_type: "PROCESS".into(),
            driver_mode,
            driver_config,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
            status,
            progress_pct: 0,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: vec![],
            last_error: None,
            started_at: None,
            updated_at: "2026-12-11T00:00:00Z".into(),
            completed_at: None,
        }
    };

    let single_idle = mk_proto_item(
        "I1",
        ExecutionDriverMode::AcpAgent,
        Some(SessionMode::SingleTurn),
        TaskItemStatus::SessionIdle,
    );
    assert!(!single_idle.is_multiturn_acp());
    assert!(single_idle.is_blocking_serial_dispatch());

    let pty_idle = mk_proto_item(
        "I2",
        ExecutionDriverMode::PtyConsole,
        None,
        TaskItemStatus::SessionIdle,
    );
    assert!(!pty_idle.is_multiturn_acp());
    assert!(pty_idle.is_blocking_serial_dispatch());

    let multi_idle = mk_proto_item(
        "I3",
        ExecutionDriverMode::AcpAgent,
        Some(SessionMode::MultiTurn),
        TaskItemStatus::SessionIdle,
    );
    assert!(multi_idle.is_multiturn_acp());
    assert!(!multi_idle.is_blocking_serial_dispatch());

    let single_done = mk_proto_item(
        "I4",
        ExecutionDriverMode::AcpAgent,
        Some(SessionMode::SingleTurn),
        TaskItemStatus::Completed,
    );
    assert!(!single_done.is_blocking_serial_dispatch());

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-serial".into()),
        name: "Serial Node".into(),
        endpoint: "http://127.0.0.1:9198".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-SERIAL-GUARD".into()),
                name: "Serial Guard Test".into(),
                owner_group: "default".into(),
                work_dir: Some("serial-guard".into()),
                common_goal: "verify pre_checkpoint SessionIdle blocking and late distinct outcome"
                    .into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                process_data_store: None,
                assigned_node_id: None,
                affinity_tags: vec![],
                routing_keywords: vec![],
                required_slots: 1,
                disk_quota_mb: 1024,
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                seed_files: vec![],
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                priority: TaskPriority::P2,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-serial".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bind serial test".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-serial"),
            WorkspaceStatus::Idle,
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
    let tok = ws.instance_token.clone().unwrap();

    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Serial Drafts".into(),
                goal_description: "test single turn blocking".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();

    let mk_req = |name: &str, step: u32, sm: SessionMode| CreateTaskItemRequest {
        item_id: None,
        step_index: Some(step),
        depends_on: vec![],
        name: name.into(),
        exec_type: "ACP".into(),
        driver_mode: ExecutionDriverMode::AcpAgent,
        driver_config: Some(json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": sm,
            "prompt": name,
        })),
        exec_command: String::new(),
        quiesce_hook_cmd: None,
        env_overrides: Default::default(),
        resumable: true,
        cross_platform: true,
    };

    let item_a = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_req("Single A", 1, SessionMode::SingleTurn),
        )
        .await
        .unwrap();
    let item_b = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_req("Single B", 2, SessionMode::SingleTurn),
        )
        .await
        .unwrap();
    let item_mt = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_req("MultiTurn Chat", 3, SessionMode::MultiTurn),
        )
        .await
        .unwrap();

    // 1) Item A starts and enters pre_checkpoint SessionIdle (99%): must block next item & chat turn!
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_a.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(0),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_a.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_task_item(&item_a.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );
    assert!(
        repo.next_runnable_item_preferring(&ws.workspace_id, Some(&item_b.item_id))
            .await
            .unwrap()
            .is_none(),
        "pre_checkpoint SessionIdle on SingleTurn item_a must block item_b"
    );
    assert!(
        repo.next_auto_dispatchable_item(&ws.workspace_id)
            .await
            .unwrap()
            .is_none(),
        "pre_checkpoint SessionIdle on SingleTurn item_a must block auto dispatch"
    );
    assert!(matches!(
        repo.ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "hello",
        )
        .await,
        Err(TaskFlowError::Conflict(_))
    ));

    // Finalizing Item A via STATE_COMMIT unblocks Item B.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 1,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
            git_commit_sha: sha1_hex('1'),
            context_digest_sha256: sha256_hex('1'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item_a.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-serial".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"turn": 1})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 2,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let (_, picked) = repo
        .next_runnable_item_preferring(&ws.workspace_id, Some(&item_b.item_id))
        .await
        .unwrap()
        .expect("item_b must become runnable once item_a STATE_COMMIT lands");
    assert_eq!(picked.item_id, item_b.item_id);

    // 2) If Item B is in pre_checkpoint SessionIdle (seq=4) and another item (Item MT) advances
    //    workspace runtime_seq to 6 + active_item_id=ITM-MT, Item B's late distinct terminal
    //    TaskOutcome (seq=4 < 6) must still finalize Item B cleanly without touching Item MT's active pointer!
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_b.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(0),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 3,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_b.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 4,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_mt.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 6,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    // Stale TaskOutcome for currently active item_mt (seq=4 < 6) must STILL be ignored.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 2,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
            git_commit_sha: sha1_hex('2'),
            context_digest_sha256: sha256_hex('2'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item_mt.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-serial".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"stale_active": true})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 4,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_task_item(&item_mt.item_id).await.unwrap().status,
        TaskItemStatus::Running
    );

    // Late TaskOutcome for distinct superseded item_b (seq=4 < 6) MUST finalize item_b!
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 3,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
            git_commit_sha: sha1_hex('3'),
            context_digest_sha256: sha256_hex('3'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item_b.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-serial".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"answer": 42})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 4,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let item_b_after = repo.get_task_item(&item_b.item_id).await.unwrap();
    assert_eq!(item_b_after.status, TaskItemStatus::Completed);
    assert_eq!(item_b_after.progress_pct, 100);
    assert!(item_b_after.completed_at.is_some());
    assert_eq!(item_b_after.structured_outcome, Some(json!({"answer": 42})));
    let ws_after = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(
        ws_after.active_item_id.as_deref(),
        Some(item_mt.item_id.as_str())
    );
    assert_eq!(ws_after.runtime_seq, 6);

    // 3) MultiTurn item resting in SessionIdle must NOT block independent WorkTask dispatch.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_mt.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 7,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let item_wt = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_req("Followup Work", 4, SessionMode::SingleTurn),
        )
        .await
        .unwrap();
    let (_, picked_wt) = repo
        .next_runnable_item_preferring(&ws.workspace_id, None)
        .await
        .unwrap()
        .expect("MultiTurn SessionIdle must still allow independent READY item_wt");
    assert_eq!(picked_wt.item_id, item_wt.item_id);
}

#[tokio::test]
async fn next_auto_dispatchable_item_skips_failed_dependents_but_allows_independent_ready_items() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-FAIL-IND".into()),
                name: "Failed Sibling Independent Dispatch WS".into(),
                owner_group: "dev".into(),
                common_goal: "Independent queued items auto-dispatch past unrelated Failed items"
                    .into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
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
                name: "Mixed items".into(),
                goal_description: "test failure isolation".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();

    let item_failed = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Failed Item".into(),
                exec_type: "PTY".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "false".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-fail-ind".into()),
        name: "Fail Test Node".into(),
        endpoint: "http://127.0.0.1:9298".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 8,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-fail-ind".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-fail-ind"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: ws.instance_token.clone().unwrap(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_failed.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(0),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: Some("exit 1".into()),
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let _item_dep = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(2),
                depends_on: vec![item_failed.item_id.clone()],
                name: "Dependent Item".into(),
                exec_type: "PTY".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo dep".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let _item_manual = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(3),
                depends_on: vec![],
                name: "Manual Only Item".into(),
                exec_type: "PTY".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({"auto_dispatch": false})),
                exec_command: "echo manual".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let item_independent = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(4),
                depends_on: vec![],
                name: "Independent Ready Item".into(),
                exec_type: "PTY".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo ind".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let (_, picked) = repo
        .next_auto_dispatchable_item(&ws.workspace_id)
        .await
        .unwrap()
        .expect(
            "independent ready item must remain auto-dispatchable despite unrelated Failed item",
        );
    assert_eq!(picked.item_id, item_independent.item_id);
}

#[tokio::test]
async fn reconcile_restarted_control_jobs_clears_orphaned_agent_draining_and_applying_jobs() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    for (node_id, admin_status) in [
        ("node-drain", NodeAdminStatus::Draining),
        ("node-apply", NodeAdminStatus::Draining),
        ("node-restarting", NodeAdminStatus::Draining),
        ("node-manual-off", NodeAdminStatus::Offline),
    ] {
        repo.upsert_node(CreateNodeRequest {
            node_id: Some(node_id.into()),
            name: node_id.into(),
            endpoint: format!("http://127.0.0.1:9300/{node_id}"),
            zone: "AZ".into(),
            capability_tags: vec![],
            max_slots: 4,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo {
                hostname: node_id.into(),
                os_family: "linux".into(),
                arch: "x86_64".into(),
                agent_version: "0.2.0-rc.46".into(),
                hosting_mode: "systemd".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();
        repo.patch_node(
            node_id,
            PatchNodeRequest {
                admin_status: Some(admin_status),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    for (job_id, target_id, status) in [
        ("UPD-DRAIN", "node-drain", UpdateJobStatus::Draining),
        ("UPD-APPLY", "node-apply", UpdateJobStatus::Applying),
        (
            "UPD-RESTART",
            "node-restarting",
            UpdateJobStatus::Restarting,
        ),
        ("UPD-OFF", "node-manual-off", UpdateJobStatus::Draining),
    ] {
        repo.create_update_job(&UpdateJob {
            job_id: job_id.into(),
            role: UpdateRole::Agent,
            target_id: target_id.into(),
            from_version: "0.2.0-rc.46".into(),
            to_version: "0.2.0-rc.49".into(),
            platform: "linux-x86_64".into(),
            hosting_mode: HostingMode::Systemd,
            status,
            package_sha256: "abc".into(),
            backup_path: None,
            restore_admin_status: Some("ONLINE".into()),
            error_detail: None,
            started_at: "2026-12-11T00:00:00Z".into(),
            finished_at: None,
            ..Default::default()
        })
        .await
        .unwrap();
    }

    let cleaned = repo
        .reconcile_restarted_control_jobs("0.2.0-rc.49", None)
        .await
        .unwrap();
    assert_eq!(cleaned, 3);

    for job_id in ["UPD-DRAIN", "UPD-APPLY", "UPD-OFF"] {
        let j = repo.get_update_job(job_id).await.unwrap();
        assert_eq!(j.status, UpdateJobStatus::Failed);
        assert!(j.finished_at.is_some());
        assert!(j.error_detail.is_some());
    }
    let restarting = repo.get_update_job("UPD-RESTART").await.unwrap();
    assert_eq!(restarting.status, UpdateJobStatus::Restarting);

    assert_eq!(
        repo.get_node("node-drain").await.unwrap().node.admin_status,
        NodeAdminStatus::Online
    );
    assert_eq!(
        repo.get_node("node-apply").await.unwrap().node.admin_status,
        NodeAdminStatus::Online
    );
    assert_eq!(
        repo.get_node("node-manual-off")
            .await
            .unwrap()
            .node
            .admin_status,
        NodeAdminStatus::Offline
    );
    assert_eq!(
        repo.get_node("node-restarting")
            .await
            .unwrap()
            .node
            .admin_status,
        NodeAdminStatus::Draining
    );
}

#[tokio::test]
async fn reconcile_restarted_agent_job_expires_stale_draining_and_applying_jobs_past_grace() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    for node_id in [
        "node-fresh",
        "node-stale-drain",
        "node-stale-apply",
        "node-stale-restart",
        "node-stale-oob",
    ] {
        repo.upsert_node(CreateNodeRequest {
            node_id: Some(node_id.into()),
            name: node_id.into(),
            endpoint: format!("http://127.0.0.1:9310/{node_id}"),
            zone: "AZ".into(),
            capability_tags: vec![],
            max_slots: 4,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo {
                hostname: node_id.into(),
                os_family: "linux".into(),
                arch: "x86_64".into(),
                agent_version: "0.2.0-rc.46".into(),
                hosting_mode: "systemd".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();
        repo.patch_node(
            node_id,
            PatchNodeRequest {
                admin_status: Some(NodeAdminStatus::Draining),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    let now_iso = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let stale_iso = (chrono::Utc::now() - chrono::Duration::minutes(10))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();

    for (job_id, target_id, status, started_at) in [
        (
            "UPD-FRESH",
            "node-fresh",
            UpdateJobStatus::Draining,
            now_iso,
        ),
        (
            "UPD-STALE-DRAIN",
            "node-stale-drain",
            UpdateJobStatus::Draining,
            stale_iso.clone(),
        ),
        (
            "UPD-STALE-APPLY",
            "node-stale-apply",
            UpdateJobStatus::Applying,
            stale_iso.clone(),
        ),
        (
            "UPD-STALE-RESTART",
            "node-stale-restart",
            UpdateJobStatus::Restarting,
            stale_iso.clone(),
        ),
        (
            "UPD-STALE-OOB",
            "node-stale-oob",
            UpdateJobStatus::Draining,
            stale_iso,
        ),
    ] {
        repo.create_update_job(&UpdateJob {
            job_id: job_id.into(),
            role: UpdateRole::Agent,
            target_id: target_id.into(),
            from_version: "0.2.0-rc.46".into(),
            to_version: "0.2.0-rc.49".into(),
            platform: "linux-x86_64".into(),
            hosting_mode: HostingMode::Systemd,
            status,
            package_sha256: "abc".into(),
            backup_path: None,
            restore_admin_status: Some("ONLINE".into()),
            error_detail: None,
            started_at,
            finished_at: None,
            ..Default::default()
        })
        .await
        .unwrap();
    }

    assert!(
        !repo
            .reconcile_restarted_agent_job_with_grace("node-fresh", "0.2.0-rc.46", 180)
            .await
            .unwrap()
    );
    assert_eq!(
        repo.get_update_job("UPD-FRESH").await.unwrap().status,
        UpdateJobStatus::Draining
    );

    assert!(
        repo.reconcile_restarted_agent_job_with_grace("node-stale-drain", "0.2.0-rc.46", 180)
            .await
            .unwrap()
    );
    let j_drain = repo.get_update_job("UPD-STALE-DRAIN").await.unwrap();
    assert_eq!(j_drain.status, UpdateJobStatus::Failed);
    assert!(j_drain.finished_at.is_some());
    assert_eq!(
        repo.get_node("node-stale-drain")
            .await
            .unwrap()
            .node
            .admin_status,
        NodeAdminStatus::Online
    );

    assert!(
        repo.reconcile_restarted_agent_job_with_grace("node-stale-apply", "0.2.0-rc.46", 180)
            .await
            .unwrap()
    );
    let j_apply = repo.get_update_job("UPD-STALE-APPLY").await.unwrap();
    assert_eq!(j_apply.status, UpdateJobStatus::Failed);
    assert!(j_apply.finished_at.is_some());
    assert_eq!(
        repo.get_node("node-stale-apply")
            .await
            .unwrap()
            .node
            .admin_status,
        NodeAdminStatus::Online
    );

    assert!(
        repo.reconcile_restarted_agent_job_with_grace("node-stale-restart", "0.2.0-rc.46", 180)
            .await
            .unwrap()
    );
    let j_restart = repo.get_update_job("UPD-STALE-RESTART").await.unwrap();
    assert_eq!(j_restart.status, UpdateJobStatus::RolledBack);
    assert!(j_restart.finished_at.is_some());
    assert_eq!(
        repo.get_node("node-stale-restart")
            .await
            .unwrap()
            .node
            .admin_status,
        NodeAdminStatus::Online
    );

    // Out-of-band manual upgrade to a third version (neither from_version nor to_version)
    // must also clear a stale Draining job once past grace.
    assert!(
        repo.reconcile_restarted_agent_job_with_grace("node-stale-oob", "0.2.0-rc.50", 180)
            .await
            .unwrap()
    );
    let j_oob = repo.get_update_job("UPD-STALE-OOB").await.unwrap();
    assert_eq!(j_oob.status, UpdateJobStatus::Failed);
    assert!(j_oob.finished_at.is_some());
    assert_eq!(
        repo.get_node("node-stale-oob")
            .await
            .unwrap()
            .node
            .admin_status,
        NodeAdminStatus::Online
    );
}

#[tokio::test]
async fn recompute_rollup_skips_unchanged_completed_task_updates() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-rollup-1".into()),
        name: "Rollup Node".into(),
        endpoint: "http://127.0.0.1:9101".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-ROLLUP-SKIP".into()),
                name: "Rollup Skip".into(),
                owner_group: "core".into(),
                common_goal: "Preserve unchanged completed task timestamps".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let task_a = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: Some("TSK-ROLLUP-A".into()),
                seq_order: Some(1),
                name: "Task A".into(),
                goal_description: "Completed first".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item_a = repo
        .create_task_item(
            &ws.workspace_id,
            &task_a.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-ROLLUP-A1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "Step A1".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::StructuredIpc,
                driver_config: None,
                exec_command: "true".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let task_b = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: Some("TSK-ROLLUP-B".into()),
                seq_order: Some(2),
                name: "Task B".into(),
                goal_description: "Completed later".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item_b = repo
        .create_task_item(
            &ws.workspace_id,
            &task_b.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-ROLLUP-B1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "Step B1".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::StructuredIpc,
                driver_config: None,
                exec_command: "true".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-rollup-1".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "assign".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-rollup-1"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 1,
            instance_token: tok.clone(),
            git_branch: "ws/WS-ROLLUP-SKIP/epoch-1".into(),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(task_a.task_id.clone()),
            trigger_item_id: Some(item_a.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-rollup-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let task_a_before = repo.get_work_task(&task_a.task_id).await.unwrap();
    assert_eq!(task_a_before.status, TaskStatus::Completed);
    assert_eq!(task_a_before.progress_pct, 100);
    assert!(task_a_before.completed_at.is_some());

    // Wait >1s so RFC3339 seconds tick over before Task B settles.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;

    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 2,
            instance_token: tok,
            git_branch: "ws/WS-ROLLUP-SKIP/epoch-1".into(),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('d'),
            trigger_task_id: Some(task_b.task_id.clone()),
            trigger_item_id: Some(item_b.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-rollup-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let task_a_after = repo.get_work_task(&task_a.task_id).await.unwrap();
    let task_b_after = repo.get_work_task(&task_b.task_id).await.unwrap();
    assert_eq!(task_b_after.status, TaskStatus::Completed);
    assert_eq!(task_a_after.updated_at, task_a_before.updated_at);
    assert_eq!(task_a_after.completed_at, task_a_before.completed_at);
}

#[tokio::test]
async fn main_review_turn_id_isolates_concurrent_and_same_second_reclaims() {
    use taskflow_proto::{
        DraftDispatchMode, DraftDomain, DraftKind, DraftSource, SubsessionReclaimStatus,
    };
    use taskflow_storage::{CreateDraftRecord, DraftDispatchRecord};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    repo.create_workspace(
        CreateWorkspaceRequest {
            workspace_id: Some("ws-turn-iso".into()),
            name: "Turn Isolation".into(),
            owner_group: "default".into(),
            common_goal: "Verify UUID turn_id isolation".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: InteractionTimeoutPolicy::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        },
        None,
    )
    .await
    .unwrap();

    let mk_reclaiming = |title: &str, sk: &str| {
        let repo = &repo;
        let title = title.to_string();
        let sk = sk.to_string();
        async move {
            let d = repo
                .create_draft(CreateDraftRecord {
                    draft_id: None,
                    raw_content: format!("{title} raw"),
                    source: DraftSource::WebQuick,
                    source_token_id: None,
                    external_ref: None,
                    title: Some(title),
                    domain: Some(DraftDomain::Work),
                    kind: Some(DraftKind::Todo),
                    tags: vec![],
                    priority: None,
                    initial_locked_fields: None,
                    ..Default::default()
                })
                .await
                .unwrap();
            repo.mark_draft_dispatched(DraftDispatchRecord {
                draft_id: d.draft_id.clone(),
                dispatched_mode: DraftDispatchMode::WorkTask,
                workspace_id: "ws-turn-iso".into(),
                task_id: Some("tsk-sub".into()),
                item_id: Some(format!("itm-{sk}")),
                session_key: Some(sk.clone()),
                commit_sha: None,
                attachment_updates: vec![],
            })
            .await
            .unwrap();
            repo.mark_draft_subsession_pending_reclaim(&d.draft_id, &format!("itm-{sk}"))
                .await
                .unwrap();
            repo.claim_pending_main_reclaim_drafts(
                "ws-turn-iso",
                Some(std::slice::from_ref(&d.draft_id)),
            )
            .await
            .unwrap();
            d.draft_id
        }
    };

    let d_a = mk_reclaiming("Draft Turn A", "draft-ta").await;
    let d_b = mk_reclaiming("Draft Turn B", "draft-tb").await;

    // Both drafts share the persistent `main` review item ID in the same second, but carry
    // distinct UUID `main_review_turn_id` values.
    repo.set_drafts_main_review_item_id(std::slice::from_ref(&d_a), "main-shared", Some("trv_a"))
        .await
        .unwrap();
    repo.set_drafts_main_review_item_id(std::slice::from_ref(&d_b), "main-shared", Some("trv_b"))
        .await
        .unwrap();

    // Missing `turn_id` MUST NOT settle drafts carrying a specific `main_review_turn_id`.
    let settled_none = repo
        .complete_main_subsession_reclaim("ws-turn-iso", "main-shared", None, Some("stale turn"))
        .await
        .unwrap();
    assert!(settled_none.is_empty());

    // Unknown `turn_id` settles neither.
    let settled_other = repo
        .complete_main_subsession_reclaim(
            "ws-turn-iso",
            "main-shared",
            Some("trv_other"),
            Some("other turn"),
        )
        .await
        .unwrap();
    assert!(settled_other.is_empty());

    // Turn A completion settles ONLY Draft A with Summary A.
    let settled_a = repo
        .complete_main_subsession_reclaim(
            "ws-turn-iso",
            "main-shared",
            Some("trv_a"),
            Some("Summary for Turn A"),
        )
        .await
        .unwrap();
    assert_eq!(settled_a.len(), 1);
    assert_eq!(settled_a[0].draft_id, d_a);
    assert_eq!(
        settled_a[0].main_review_summary.as_deref(),
        Some("Summary for Turn A")
    );
    assert_eq!(settled_a[0].main_review_turn_id, None);

    let b_mid = repo.get_draft(&d_b).await.unwrap();
    assert_eq!(
        b_mid.subsession_reclaim_status,
        Some(SubsessionReclaimStatus::MainReclaiming)
    );
    assert_eq!(b_mid.main_review_turn_id.as_deref(), Some("trv_b"));
    assert_eq!(b_mid.main_review_summary, None);

    // Turn B completion settles Draft B with Summary B.
    let settled_b = repo
        .complete_main_subsession_reclaim(
            "ws-turn-iso",
            "main-shared",
            Some("trv_b"),
            Some("Summary for Turn B"),
        )
        .await
        .unwrap();
    assert_eq!(settled_b.len(), 1);
    assert_eq!(settled_b[0].draft_id, d_b);
    assert_eq!(
        settled_b[0].main_review_summary.as_deref(),
        Some("Summary for Turn B")
    );
    assert_eq!(settled_b[0].main_review_turn_id, None);
}

#[tokio::test]
async fn v25_delivery_sync_metadata_reclaim_isolation_manifest_caps_and_audit_invalidation() {
    use taskflow_proto::{
        DraftDispatchAudit, DraftDispatchMode, DraftDomain, DraftKind, DraftSource, DraftStatus,
        FeatureContextEntry, HarvestAuditLevel, PatchWorkspaceRequest, SubsessionReclaimStatus,
        WorkspaceContextManifest, WorkspaceHarvestAuditReport,
    };
    use taskflow_storage::{CreateDraftRecord, CreateManagedSubsessionRecord, DraftDispatchRecord};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.create_workspace(
        CreateWorkspaceRequest {
            workspace_id: Some("ws-v25-reg".into()),
            name: "v25 Regression".into(),
            owner_group: "default".into(),
            common_goal: "Verify v2.5 delivery, reclaim & manifest invariants".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            git_source: GitRepoSource::default(),
            default_input_timeout: InteractionTimeoutPolicy::default(),
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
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
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        },
        None,
    )
    .await
    .unwrap();

    let mk_dispatched = |title: &str, sk: &str| {
        let repo = &repo;
        let title = title.to_string();
        let sk = sk.to_string();
        async move {
            let d = repo
                .create_draft(CreateDraftRecord {
                    draft_id: None,
                    raw_content: format!("{title} raw"),
                    source: DraftSource::WebQuick,
                    source_token_id: None,
                    external_ref: None,
                    title: Some(title),
                    domain: Some(DraftDomain::Work),
                    kind: Some(DraftKind::Todo),
                    tags: vec![],
                    priority: None,
                    initial_locked_fields: None,
                    ..Default::default()
                })
                .await
                .unwrap();
            repo.mark_draft_dispatched(DraftDispatchRecord {
                draft_id: d.draft_id.clone(),
                dispatched_mode: DraftDispatchMode::WorkTask,
                workspace_id: "ws-v25-reg".into(),
                task_id: Some(format!("tsk-{sk}")),
                item_id: Some(format!("itm-{sk}")),
                session_key: Some(sk),
                commit_sha: None,
                attachment_updates: vec![],
            })
            .await
            .unwrap();
            d.draft_id
        }
    };

    let d1 = mk_dispatched("Reg 1", "draft-r1").await;
    let d2 = mk_dispatched("Reg 2", "draft-r2").await;
    let d3 = mk_dispatched("Reg 3", "draft-r3").await;
    let d4 = mk_dispatched("Reg 4", "draft-r4").await;

    // 1. delivery_md_pending + delivery_sync_note lifecycle
    let updated = repo
        .record_drafts_delivery_state(
            "ws-v25-reg",
            &[d1.clone(), d2.clone()],
            Some("abc1234"),
            Some("v0.2.0-rc.50"),
            Some("  shipped cleanly  "),
        )
        .await
        .unwrap();
    assert_eq!(updated.len(), 2);
    assert!(updated.iter().all(|d| d.delivery_md_pending));
    assert!(
        updated
            .iter()
            .all(|d| d.delivery_sync_note.as_deref() == Some("shipped cleanly"))
    );

    let pending = repo
        .list_workspace_drafts_pending_delivery_md_flush("ws-v25-reg")
        .await
        .unwrap();
    assert_eq!(pending.len(), 2);

    assert_eq!(
        repo.clear_drafts_delivery_md_pending("ws-v25-reg", std::slice::from_ref(&d1))
            .await
            .unwrap(),
        1
    );
    let pending_after = repo
        .list_workspace_drafts_pending_delivery_md_flush("ws-v25-reg")
        .await
        .unwrap();
    assert_eq!(pending_after.len(), 1);
    assert_eq!(pending_after[0].draft_id, d2);

    // Followup clears stale delivery columns on d2
    let d2_followup = repo
        .record_draft_followup(
            &d2,
            None,
            "tsk-fup",
            "itm-fup",
            "draft-fup",
            Some("GAPS_FOUND"),
            Some("needs fix"),
        )
        .await
        .unwrap();
    assert_eq!(d2_followup.delivered_commit_sha, None);
    assert_eq!(d2_followup.delivered_release_tag, None);
    assert!(!d2_followup.delivery_md_pending);
    assert_eq!(d2_followup.delivery_sync_note, None);

    // Reopen clears delivery columns on d3
    repo.record_drafts_delivery_state(
        "ws-v25-reg",
        std::slice::from_ref(&d3),
        Some("deadbeef"),
        Some("v0.2.0-rc.51"),
        Some("done note"),
    )
    .await
    .unwrap();
    repo.complete_draft(&d3, Some("signed off".into()), "admin")
        .await
        .unwrap();
    let d3_reopened = repo.reopen_draft(&d3).await.unwrap();
    assert_eq!(d3_reopened.status, DraftStatus::Triaged);
    assert_eq!(d3_reopened.delivered_commit_sha, None);
    assert_eq!(d3_reopened.delivered_release_tag, None);
    assert!(!d3_reopened.delivery_md_pending);
    assert_eq!(d3_reopened.delivery_sync_note, None);

    // Prepare reroute clears delivery columns on d4
    repo.record_drafts_delivery_state(
        "ws-v25-reg",
        std::slice::from_ref(&d4),
        Some("feedcafe"),
        None,
        Some("reroute note"),
    )
    .await
    .unwrap();
    let d4_reroute = repo
        .prepare_draft_for_reroute(
            &d4,
            DraftDispatchAudit {
                from_workspace_id: "ws-v25-reg".into(),
                to_workspace_id: "ws-other".into(),
                from_task_id: Some("tsk-draft-r4".into()),
                from_item_id: Some("itm-draft-r4".into()),
                from_session_key: Some("draft-r4".into()),
                reason: Some("move".into()),
                rerouted_at: "2026-12-12T00:00:00Z".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(d4_reroute.delivered_commit_sha, None);
    assert!(!d4_reroute.delivery_md_pending);
    assert_eq!(d4_reroute.delivery_sync_note, None);

    // 2. complete_main_subsession_reclaim_for_draft_ids handles explicit draft IDs even when turn_id is stamped
    repo.mark_draft_subsession_pending_reclaim(&d1, "itm-draft-r1")
        .await
        .unwrap();
    repo.claim_pending_main_reclaim_drafts("ws-v25-reg", Some(std::slice::from_ref(&d1)))
        .await
        .unwrap();
    repo.set_drafts_main_review_item_id(std::slice::from_ref(&d1), "main-legacy", Some("trv_v25"))
        .await
        .unwrap();
    assert!(
        repo.complete_main_subsession_reclaim("ws-v25-reg", "main-legacy", None, Some("skip"))
            .await
            .unwrap()
            .is_empty()
    );
    let settled = repo
        .complete_main_subsession_reclaim_for_draft_ids(
            "ws-v25-reg",
            "main-legacy",
            std::slice::from_ref(&d1),
            Some("legacy agent settled"),
        )
        .await
        .unwrap();
    assert_eq!(settled.len(), 1);
    assert_eq!(
        settled[0].subsession_reclaim_status,
        Some(SubsessionReclaimStatus::Reclaimed)
    );
    assert_eq!(settled[0].main_review_turn_id, None);
    assert_eq!(
        settled[0].main_review_summary.as_deref(),
        Some("legacy agent settled")
    );

    // 3. harvest audit invalidation across subsession & delivery mutations
    let report = WorkspaceHarvestAuditReport {
        workspace_id: "ws-v25-reg".into(),
        level: HarvestAuditLevel::Healthy,
        audited_at: "2026-12-12T00:00:00Z".into(),
        cached: false,
        node_online: true,
        pending_dispatched_drafts: 0,
        awaiting_review_drafts: 0,
        tmp_reclaimable_bytes: 0,
        checks: vec![],
    };
    repo.update_workspace_harvest_audit("ws-v25-reg", Some(&report))
        .await
        .unwrap();
    assert!(
        repo.get_workspace("ws-v25-reg")
            .await
            .unwrap()
            .last_harvest_audit
            .is_some()
    );
    repo.create_managed_subsession(CreateManagedSubsessionRecord {
        subsession_id: "SUB-INV-1".into(),
        workspace_id: "ws-v25-reg".into(),
        session_key: "sub-inv1".into(),
        parent_session_key: "main".into(),
        title: "t".into(),
        goal: "g".into(),
        context_brief: "b".into(),
        context_files: vec![],
        focus_repos: vec![],
        task_id: "tsk-sub".into(),
        item_id: "itm-sub".into(),
    })
    .await
    .unwrap();
    assert!(
        repo.get_workspace("ws-v25-reg")
            .await
            .unwrap()
            .last_harvest_audit
            .is_none(),
        "subsession creation must invalidate cached harvest audit"
    );

    // 4. validate_context_manifest rejects traversal, control chars, long paths, and tier caps
    let bad_manifests = vec![
        WorkspaceContextManifest {
            tier0_charter_files: vec!["docs/../secret.md".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier0_charter_files: vec!["docs/bad\x07.md".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier0_charter_files: vec![format!("{}.md", "a".repeat(255))],
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier0_charter_files: (0..33).map(|i| format!("docs/t0_{i}.md")).collect(),
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier2_index_files: (0..33).map(|i| format!("docs/t2_{i}.md")).collect(),
            ..Default::default()
        },
        WorkspaceContextManifest {
            feature_context_map: (0..65)
                .map(|i| FeatureContextEntry {
                    feature_key: format!("feat-{i}"),
                    match_keywords: vec!["kw".into()],
                    spec_files: vec!["docs/spec.md".into()],
                    test_commands: vec![],
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "too-many-kw".into(),
                match_keywords: (0..25).map(|i| format!("kw-{i}")).collect(),
                spec_files: vec!["docs/spec.md".into()],
                test_commands: vec![],
                ..Default::default()
            }],
            ..Default::default()
        },
    ];
    for m in bad_manifests {
        let err = repo
            .patch_workspace(
                "ws-v25-reg",
                PatchWorkspaceRequest {
                    context_manifest: Some(m),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, TaskFlowError::InvalidRequest(_)),
            "got {err:?}"
        );
    }
    let kw_24_manifest = WorkspaceContextManifest {
        feature_context_map: vec![FeatureContextEntry {
            feature_key: "kw-24-ok".into(),
            match_keywords: (0..24).map(|i| format!("kw-{i}")).collect(),
            spec_files: vec!["docs/spec.md".into()],
            test_commands: vec![],
            ..Default::default()
        }],
        ..Default::default()
    };
    taskflow_storage::validate_context_manifest(&kw_24_manifest).unwrap();
    let ok_manifest = WorkspaceContextManifest {
        tier0_charter_files: vec!["artifacts/charter.md".into()],
        tier2_index_files: vec!["README.md".into()],
        feature_context_map: vec![FeatureContextEntry {
            feature_key: "core".into(),
            match_keywords: vec!["core".into()],
            spec_files: vec!["docs/core.md".into()],
            test_commands: vec!["cargo test".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let patched_ws = repo
        .patch_workspace(
            "ws-v25-reg",
            PatchWorkspaceRequest {
                context_manifest: Some(ok_manifest),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched_ws.metadata_version, 2);

    // 5. Second-pass regressions: CAS delivery_md_pending clear, eligible flush workspace list,
    //    control-char path validation, and harvest audit cache invalidations.
    let d_cas = mk_dispatched("CAS Flush", "draft-cas").await;
    repo.record_drafts_delivery_state(
        "ws-v25-reg",
        std::slice::from_ref(&d_cas),
        Some("1111aaaa"),
        Some("v0.2.0-rc.50"),
        Some("initial note"),
    )
    .await
    .unwrap();

    // Workspace ws-v25-reg starts Unbound; test list_workspaces_with_pending_delivery_md_flush
    // excludes Active & Migrating while including Idle & Completed.
    repo.set_workspace_status("ws-v25-reg", WorkspaceStatus::Active, None)
        .await
        .unwrap();
    assert!(
        !repo
            .list_workspaces_with_pending_delivery_md_flush()
            .await
            .unwrap()
            .contains(&"ws-v25-reg".to_string())
    );
    repo.set_workspace_status("ws-v25-reg", WorkspaceStatus::Migrating, None)
        .await
        .unwrap();
    assert!(
        !repo
            .list_workspaces_with_pending_delivery_md_flush()
            .await
            .unwrap()
            .contains(&"ws-v25-reg".to_string())
    );
    repo.set_workspace_status("ws-v25-reg", WorkspaceStatus::Idle, None)
        .await
        .unwrap();
    assert!(
        repo.list_workspaces_with_pending_delivery_md_flush()
            .await
            .unwrap()
            .contains(&"ws-v25-reg".to_string())
    );

    // Stale CAS target after concurrent update must NOT clear delivery_md_pending
    let stale_target = taskflow_storage::DeliveryMdClearTarget {
        draft_id: d_cas.clone(),
        delivered_commit_sha: Some("1111aaaa".into()),
        delivered_release_tag: Some("v0.2.0-rc.50".into()),
        delivery_sync_note: Some("initial note".into()),
    };
    repo.record_drafts_delivery_state(
        "ws-v25-reg",
        std::slice::from_ref(&d_cas),
        Some("2222bbbb"),
        Some("v0.2.0-rc.51"),
        Some("newer note"),
    )
    .await
    .unwrap();
    assert_eq!(
        repo.clear_drafts_delivery_md_pending_cas("ws-v25-reg", &[stale_target])
            .await
            .unwrap(),
        0
    );
    assert!(repo.get_draft(&d_cas).await.unwrap().delivery_md_pending);

    // Matching CAS target clears delivery_md_pending and invalidates harvest audit
    repo.update_workspace_harvest_audit("ws-v25-reg", Some(&report))
        .await
        .unwrap();
    let fresh_target = taskflow_storage::DeliveryMdClearTarget {
        draft_id: d_cas.clone(),
        delivered_commit_sha: Some("2222bbbb".into()),
        delivered_release_tag: Some("v0.2.0-rc.51".into()),
        delivery_sync_note: Some("newer note".into()),
    };
    assert_eq!(
        repo.clear_drafts_delivery_md_pending_cas("ws-v25-reg", &[fresh_target])
            .await
            .unwrap(),
        1
    );
    assert!(!repo.get_draft(&d_cas).await.unwrap().delivery_md_pending);
    assert!(
        repo.get_workspace("ws-v25-reg")
            .await
            .unwrap()
            .last_harvest_audit
            .is_none()
    );

    // validate_safe_rel_path must reject leading/trailing control characters before trim()
    for bad_path in ["\ndocs/a.md", "docs/a.md\r"] {
        let err = repo
            .patch_workspace(
                "ws-v25-reg",
                PatchWorkspaceRequest {
                    context_manifest: Some(WorkspaceContextManifest {
                        tier0_charter_files: vec![bad_path.into()],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, TaskFlowError::InvalidRequest(_)),
            "got {err:?}"
        );
    }

    // patch_draft status change + execute_cleanup_drafts + apply_task_item_action all invalidate harvest audit
    let d_patch = repo
        .create_draft(CreateDraftRecord {
            draft_id: None,
            raw_content: "audit inv patch".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Audit Inv".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d_patch.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: "ws-v25-reg".into(),
        task_id: Some("tsk-inv".into()),
        item_id: Some("itm-inv".into()),
        session_key: None,
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    repo.update_workspace_harvest_audit("ws-v25-reg", Some(&report))
        .await
        .unwrap();
    repo.patch_draft(
        &d_patch.draft_id,
        taskflow_proto::PatchDraftRequest {
            status: Some(DraftStatus::Completed),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        repo.get_workspace("ws-v25-reg")
            .await
            .unwrap()
            .last_harvest_audit
            .is_none(),
        "patch_draft status change must invalidate harvest audit"
    );

    repo.update_workspace_harvest_audit("ws-v25-reg", Some(&report))
        .await
        .unwrap();
    repo.execute_cleanup_drafts(&taskflow_proto::DraftCleanupRequest {
        statuses: vec![DraftStatus::Completed],
        older_than_days: None,
        domain: None,
        preserve_retained_fallback_attachments: Some(false),
        draft_ids: Some(vec![d_patch.draft_id.clone()]),
    })
    .await
    .unwrap();
    assert!(
        repo.get_workspace("ws-v25-reg")
            .await
            .unwrap()
            .last_harvest_audit
            .is_none(),
        "execute_cleanup_drafts must invalidate harvest audit for affected workspaces"
    );

    repo.create_work_task(
        "ws-v25-reg",
        CreateWorkTaskRequest {
            task_id: Some("tsk-act-inv".into()),
            seq_order: None,
            name: "act inv".into(),
            goal_description: "test".into(),
            priority: TaskPriority::P2,
            task_params: json!({}),
        },
    )
    .await
    .unwrap();
    let act_item = repo
        .create_task_item(
            "ws-v25-reg",
            "tsk-act-inv",
            CreateTaskItemRequest {
                item_id: Some("itm-act-inv".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::default(),
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: std::collections::BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.update_workspace_harvest_audit("ws-v25-reg", Some(&report))
        .await
        .unwrap();
    repo.apply_task_item_action(&act_item.item_id, TaskItemAction::Pause, None)
        .await
        .unwrap();
    assert!(
        repo.get_workspace("ws-v25-reg")
            .await
            .unwrap()
            .last_harvest_audit
            .is_none(),
        "apply_task_item_action status change must invalidate harvest audit"
    );
}

#[tokio::test]
async fn heartbeat_detects_metadata_version_drift_and_skips_legacy_none() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-mv".into()),
        name: "Node MV".into(),
        endpoint: "http://127.0.0.1:9901".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 2,
        disk_total_mb: 10_000,
        disk_used_mb: 100,
        host_info: None,
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-mv".into()),
                name: "MV Drift".into(),
                owner_group: "core".into(),
                common_goal: "v1".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("node-mv".into()),
                work_dir: Some("ws-mv".into()),
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-mv".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "initial bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-mv"),
            WorkspaceStatus::Idle,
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
    let tok = ws.instance_token.clone().unwrap_or_default();
    repo.patch_workspace(
        "ws-mv",
        PatchWorkspaceRequest {
            common_goal: Some("v2 goal".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace("ws-mv").await.unwrap().metadata_version,
        2
    );

    // Legacy agent without metadata_version (None) must NOT report drift.
    let hb_none = repo
        .record_heartbeat(
            "node-mv",
            NodeHeartbeatRequest {
                report_seq: 1,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 10.0,
                disk_total_mb: 10_000,
                disk_used_mb: 100,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: "ws-mv".into(),
                    epoch: ws.current_epoch,
                    instance_token: tok.clone(),
                    status: WorkspaceStatus::Idle,
                    active_item_id: None,
                    local_context_revision: 0,
                    has_active_execution: false,
                    metadata_version: None,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert!(hb_none.metadata_drift_workspace_ids.is_empty());

    // Stale reported metadata_version (1 < 2) MUST be flagged in metadata_drift_workspace_ids.
    let hb_stale = repo
        .record_heartbeat(
            "node-mv",
            NodeHeartbeatRequest {
                report_seq: 2,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 10.0,
                disk_total_mb: 10_000,
                disk_used_mb: 100,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: "ws-mv".into(),
                    epoch: ws.current_epoch,
                    instance_token: tok.clone(),
                    status: WorkspaceStatus::Idle,
                    active_item_id: None,
                    local_context_revision: 0,
                    has_active_execution: false,
                    metadata_version: Some(1),
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hb_stale.metadata_drift_workspace_ids,
        vec!["ws-mv".to_string()]
    );

    // Offline restart recovery reporting metadata_version=0 must trigger drift even when DB is still v1.
    repo.create_workspace(
        CreateWorkspaceRequest {
            workspace_id: Some("ws-mv-v1".into()),
            name: "MV v1 Offline".into(),
            owner_group: "core".into(),
            common_goal: "v1".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("ws-mv-v1".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: Some(taskflow_proto::WorkspaceContextManifest {
                feature_context_map: vec![taskflow_proto::FeatureContextEntry {
                    feature_key: "f1".into(),
                    match_keywords: vec!["k1".into()],
                    spec_files: vec!["README.md".into()],
                    test_commands: vec![],
                    ..Default::default()
                }],
                ..Default::default()
            }),
            auto_review_override: None,
        },
        None,
    )
    .await
    .unwrap();
    let order_v1 = repo
        .create_migration_order(
            "ws-mv-v1",
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-mv".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bind v1 completed".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_v1, _) = repo
        .atomic_handover_epoch(
            "ws-mv-v1",
            &order_v1.order_id,
            Some("node-mv"),
            WorkspaceStatus::Completed,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &order_v1.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let tok_v1 = ws_v1.instance_token.clone().unwrap();

    // Matching reported metadata_version (2 == 2) reports zero drift on ws-mv,
    // while Completed idle ws-mv-v1 reporting metadata_version=Some(0) MUST trigger drift!
    let hb_ok = repo
        .record_heartbeat(
            "node-mv",
            NodeHeartbeatRequest {
                report_seq: 3,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 10.0,
                disk_total_mb: 10_000,
                disk_used_mb: 100,
                hosted_workspaces: vec![
                    HostedWorkspaceReport {
                        workspace_id: "ws-mv".into(),
                        epoch: ws.current_epoch,
                        instance_token: tok,
                        status: WorkspaceStatus::Idle,
                        active_item_id: None,
                        local_context_revision: 0,
                        has_active_execution: false,
                        metadata_version: Some(2),
                        ..Default::default()
                    },
                    HostedWorkspaceReport {
                        workspace_id: "ws-mv-v1".into(),
                        epoch: ws_v1.current_epoch,
                        instance_token: tok_v1,
                        status: WorkspaceStatus::Idle,
                        active_item_id: None,
                        local_context_revision: 0,
                        has_active_execution: false,
                        metadata_version: Some(0),
                        ..Default::default()
                    },
                ],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hb_ok.metadata_drift_workspace_ids,
        vec!["ws-mv-v1".to_string()]
    );

    // Duplicate feature_key (case-insensitive) in context_manifest must be rejected.
    let dup_err = repo
        .patch_workspace(
            "ws-mv",
            PatchWorkspaceRequest {
                context_manifest: Some(taskflow_proto::WorkspaceContextManifest {
                    feature_context_map: vec![
                        taskflow_proto::FeatureContextEntry {
                            feature_key: "DupKey".into(),
                            match_keywords: vec![],
                            spec_files: vec![],
                            test_commands: vec![],
                            ..Default::default()
                        },
                        taskflow_proto::FeatureContextEntry {
                            feature_key: "dupkey".into(),
                            match_keywords: vec![],
                            spec_files: vec![],
                            test_commands: vec![],
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(dup_err, TaskFlowError::InvalidRequest(_)));
}

#[tokio::test]
async fn dispatched_data_repo_head_sha_capture_backfill_followup_and_reset() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.create_workspace(
        CreateWorkspaceRequest {
            workspace_id: Some("ws-dsha".into()),
            name: "WS DSHA".into(),
            owner_group: "core".into(),
            common_goal: "track data sha".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("ws-dsha".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        },
        None,
    )
    .await
    .unwrap();
    repo.update_workspace_data_repo_state(
        "ws-dsha",
        None,
        Some("master"),
        Some("11223344556677889900aabbccddeeff00112233"),
        0,
        12,
    )
    .await
    .unwrap();

    let draft1 = repo
        .create_draft(taskflow_storage::CreateDraftRecord {
            draft_id: None,
            raw_content: "feature A".into(),
            source: taskflow_proto::DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("Feature A".into()),
            domain: Some(taskflow_proto::DraftDomain::Work),
            kind: Some(taskflow_proto::DraftKind::Todo),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let res = repo
        .dispatch_draft_work_task_atomic(taskflow_storage::AtomicWorkTaskDraftDispatch {
            draft_id: draft1.draft_id.clone(),
            dispatched_mode: taskflow_proto::DraftDispatchMode::WorkTask,
            workspace_id: "ws-dsha".into(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Task A".into(),
                goal_description: "Goal A".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Item A".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "session_key": "draft-1", "prompt": "go" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-1".into()),
            commit_sha: Some("aaaabbbb".into()),
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    assert_eq!(
        res.draft.dispatched_data_repo_head_sha.as_deref(),
        Some("11223344556677889900aabbccddeeff00112233")
    );

    // Follow-up preserves original dispatched_data_repo_head_sha
    repo.update_workspace_data_repo_state(
        "ws-dsha",
        None,
        Some("master"),
        Some("9999888877776666"),
        0,
        12,
    )
    .await
    .unwrap();
    let fu = repo
        .create_draft_followup_atomic(taskflow_storage::AtomicDraftFollowupInput {
            draft_id: draft1.draft_id.clone(),
            expected_item_id: Some(res.item.item_id.clone()),
            workspace_id: "ws-dsha".into(),
            existing_task_id: Some(res.task.task_id.clone()),
            create_task_req: None,
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: Some(2),
                depends_on: vec![res.item.item_id.clone()],
                name: "Item A followup".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "session_key": "draft-1", "prompt": "followup" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
            session_key: "draft-1".into(),
            review_status: Some("AUTO_FOLLOWUP_TRIGGERED".into()),
            review_note: Some("note".into()),
            supersede_failed_item_id: None,
        })
        .await
        .unwrap();
    assert_eq!(
        fu.draft.dispatched_data_repo_head_sha.as_deref(),
        Some("11223344556677889900aabbccddeeff00112233")
    );

    // Reopen clears dispatched_data_repo_head_sha
    let reopened = repo.reopen_draft(&draft1.draft_id).await.unwrap();
    assert!(reopened.dispatched_data_repo_head_sha.is_none());

    // Backfill fills when missing (and rejects invalid hex), does not overwrite existing.
    repo.create_workspace(
        CreateWorkspaceRequest {
            workspace_id: Some("ws-dsha-2".into()),
            name: "WS DSHA 2".into(),
            owner_group: "core".into(),
            common_goal: "track missing data sha backfill".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("ws-dsha-2".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        },
        None,
    )
    .await
    .unwrap();
    let disp_none = repo
        .dispatch_draft_work_task_atomic(taskflow_storage::AtomicWorkTaskDraftDispatch {
            draft_id: draft1.draft_id.clone(),
            dispatched_mode: taskflow_proto::DraftDispatchMode::WorkTask,
            workspace_id: "ws-dsha-2".into(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Task B".into(),
                goal_description: "Goal B".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Item B".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "session_key": "draft-2", "prompt": "go2" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-2".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    assert!(disp_none.draft.dispatched_data_repo_head_sha.is_none());
    assert_eq!(
        repo.backfill_draft_dispatched_data_sha_if_missing(
            "ws-dsha-2",
            &disp_none.item.item_id,
            "not-a-sha!"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        repo.backfill_draft_dispatched_data_sha_if_missing(
            "ws-dsha-2",
            &disp_none.item.item_id,
            "abcdef123456"
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        repo.backfill_draft_dispatched_data_sha_if_missing(
            "ws-dsha-2",
            &disp_none.item.item_id,
            "fedcba987654"
        )
        .await
        .unwrap(),
        0
    );
    // Hex SHAs must be normalized to lowercase when stored.
    repo.update_workspace_data_repo_state(
        "ws-dsha-2",
        None,
        Some("master"),
        Some("AABBCCDDEEFF001122"),
        0,
        12,
    )
    .await
    .unwrap();
    // Reroute resets dispatched_data_repo_head_sha back to None.
    let rerouted = repo
        .prepare_draft_for_reroute(
            &draft1.draft_id,
            taskflow_proto::DraftDispatchAudit {
                from_workspace_id: "ws-dsha-2".into(),
                to_workspace_id: "ws-dsha-2".into(),
                from_task_id: Some(disp_none.task.task_id.clone()),
                from_item_id: Some(disp_none.item.item_id.clone()),
                from_session_key: Some("draft-2".into()),
                reason: Some("reroute test".into()),
                rerouted_at: "2026-12-12T00:00:00Z".into(),
            },
        )
        .await
        .unwrap();
    assert!(rerouted.dispatched_data_repo_head_sha.is_none());

    // sync_draft_dispatched_data_sha_on_first_start refreshes queued followup_count==0 before started_at is set,
    // and preserves baseline once item started_at is stamped.
    let disp_sync = repo
        .dispatch_draft_work_task_atomic(taskflow_storage::AtomicWorkTaskDraftDispatch {
            draft_id: draft1.draft_id.clone(),
            dispatched_mode: taskflow_proto::DraftDispatchMode::WorkTask,
            workspace_id: "ws-dsha-2".into(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Task C".into(),
                goal_description: "Goal C".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Item C".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "session_key": "draft-3", "prompt": "go3" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-3".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    assert_eq!(
        disp_sync.draft.dispatched_data_repo_head_sha.as_deref(),
        Some("aabbccddeeff001122")
    );
    assert_eq!(
        repo.sync_draft_dispatched_data_sha_on_first_start(
            "ws-dsha-2",
            &disp_sync.item.item_id,
            "1234567ABCDEF",
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        repo.get_draft(&draft1.draft_id)
            .await
            .unwrap()
            .dispatched_data_repo_head_sha
            .as_deref(),
        Some("1234567abcdef")
    );

    // Stamp started_at by binding ws-dsha-2 and marking item running -> first_start sync must NOT overwrite.
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-dsha".into()),
        name: "Node DSHA".into(),
        endpoint: "http://127.0.0.1:9902".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 2,
        disk_total_mb: 10_000,
        disk_used_mb: 100,
        host_info: None,
    })
    .await
    .unwrap();
    let ord_dsha = repo
        .create_migration_order(
            "ws-dsha-2",
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-dsha".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_dsha2, _) = repo
        .atomic_handover_epoch(
            "ws-dsha-2",
            &ord_dsha.order_id,
            Some("node-dsha"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    repo.mark_item_dispatched_running("ws-dsha-2", &disp_sync.item.item_id, ws_dsha2.current_epoch)
        .await
        .unwrap();
    assert_eq!(
        repo.sync_draft_dispatched_data_sha_on_first_start(
            "ws-dsha-2",
            &disp_sync.item.item_id,
            "9999999999",
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        repo.get_draft(&draft1.draft_id)
            .await
            .unwrap()
            .dispatched_data_repo_head_sha
            .as_deref(),
        Some("1234567abcdef")
    );
}

#[tokio::test]
async fn draft_completed_session_idle_guards_and_harvest_audit_cache_invalidations() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.create_workspace(
        CreateWorkspaceRequest {
            workspace_id: Some("ws-dguard".into()),
            name: "WS Draft Guards".into(),
            owner_group: "core".into(),
            common_goal: "verify draft guards and audit invalidations".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("ws-dguard".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        },
        None,
    )
    .await
    .unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-dg".into()),
        name: "Node DG".into(),
        endpoint: "http://127.0.0.1:9903".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 2,
        disk_total_mb: 10_000,
        disk_used_mb: 100,
        host_info: None,
    })
    .await
    .unwrap();

    let mk_draft = |raw: &str| {
        repo.create_draft(taskflow_storage::CreateDraftRecord {
            draft_id: None,
            raw_content: raw.into(),
            source: taskflow_proto::DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some(raw.into()),
            domain: Some(taskflow_proto::DraftDomain::Work),
            kind: Some(taskflow_proto::DraftKind::Todo),
            tags: vec![],
            priority: None,
            initial_locked_fields: None,
            ..Default::default()
        })
    };

    let d1 = mk_draft("guard draft 1").await.unwrap();
    let disp1 = repo
        .dispatch_draft_work_task_atomic(taskflow_storage::AtomicWorkTaskDraftDispatch {
            draft_id: d1.draft_id.clone(),
            dispatched_mode: taskflow_proto::DraftDispatchMode::WorkTask,
            workspace_id: "ws-dguard".into(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Task DG 1".into(),
                goal_description: "Goal DG 1".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Item DG 1".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "session_key": "draft-dg-1", "prompt": "go" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-dg-1".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();

    // 1. QUEUED DISPATCHED draft cannot be archived directly via patch_draft
    let err_arch_queued = repo
        .patch_draft(
            &d1.draft_id,
            taskflow_proto::PatchDraftRequest {
                status: Some(taskflow_proto::DraftStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err_arch_queued, TaskFlowError::Conflict(_)));

    // 2. RUNNING DISPATCHED draft rejects both ARCHIVED and COMPLETED
    let ord = repo
        .create_migration_order(
            "ws-dguard",
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-dg".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_act, _) = repo
        .atomic_handover_epoch(
            "ws-dguard",
            &ord.order_id,
            Some("node-dg"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws_act.instance_token.clone().unwrap();
    repo.mark_item_dispatched_running("ws-dguard", &disp1.item.item_id, ws_act.current_epoch)
        .await
        .unwrap();
    assert!(matches!(
        repo.patch_draft(
            &d1.draft_id,
            taskflow_proto::PatchDraftRequest {
                status: Some(taskflow_proto::DraftStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .unwrap_err(),
        TaskFlowError::Conflict(_)
    ));
    assert!(matches!(
        repo.patch_draft(
            &d1.draft_id,
            taskflow_proto::PatchDraftRequest {
                status: Some(taskflow_proto::DraftStatus::Completed),
                ..Default::default()
            },
        )
        .await
        .unwrap_err(),
        TaskFlowError::Conflict(_)
    ));

    // 3. Commit SessionIdle -> AWAITING_REVIEW; ARCHIVED still blocked, COMPLETED allowed with MANUAL_REVIEW
    repo.commit_authoritative_state(
        "ws-dguard",
        CommitWorkspaceStateRequest {
            epoch: ws_act.current_epoch,
            context_revision: 1,
            instance_token: tok,
            git_branch: "ws/ep1".into(),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('d'),
            trigger_task_id: Some(disp1.task.task_id.clone()),
            trigger_item_id: Some(disp1.item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-dg".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({ "response_preview": "idle done" })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_draft(&d1.draft_id)
            .await
            .unwrap()
            .execution
            .unwrap()
            .summary_state,
        "AWAITING_REVIEW"
    );
    assert!(matches!(
        repo.patch_draft(
            &d1.draft_id,
            taskflow_proto::PatchDraftRequest {
                status: Some(taskflow_proto::DraftStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .unwrap_err(),
        TaskFlowError::Conflict(_)
    ));

    let done1 = repo
        .patch_draft(
            &d1.draft_id,
            taskflow_proto::PatchDraftRequest {
                status: Some(taskflow_proto::DraftStatus::Completed),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(done1.status, taskflow_proto::DraftStatus::Completed);
    assert_eq!(done1.completed_by.as_deref(), Some("MANUAL_REVIEW"));
    // COMPLETED draft with SessionIdle item must report summary_state == COMPLETED and be excluded from AWAITING_REVIEW filter
    assert_eq!(
        done1.execution.as_ref().map(|e| e.summary_state.as_str()),
        Some("COMPLETED")
    );
    let rev_list = repo
        .list_drafts(&taskflow_proto::DraftListQuery {
            status: Some("ALL".into()),
            exec_state: Some("AWAITING_REVIEW".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        !rev_list.entries.iter().any(|e| e.draft_id == d1.draft_id),
        "COMPLETED draft must not leak into exec_state=AWAITING_REVIEW list"
    );

    // 4. complete_session_idle_items_for_session & delete_task_item invalidate harvest audit,
    //    and archiving TARGET_DELETED draft clears delivery_md_pending
    let report = taskflow_proto::WorkspaceHarvestAuditReport {
        workspace_id: "ws-dguard".into(),
        level: taskflow_proto::HarvestAuditLevel::Healthy,
        audited_at: "2026-12-12T00:00:00Z".into(),
        cached: false,
        node_online: true,
        pending_dispatched_drafts: 0,
        awaiting_review_drafts: 0,
        tmp_reclaimable_bytes: 0,
        checks: vec![],
    };
    repo.update_workspace_harvest_audit("ws-dguard", Some(&report))
        .await
        .unwrap();
    assert_eq!(
        repo.complete_session_idle_items_for_session("ws-dguard", "draft-dg-1")
            .await
            .unwrap(),
        1
    );
    assert!(
        repo.get_workspace("ws-dguard")
            .await
            .unwrap()
            .last_harvest_audit
            .is_none(),
        "complete_session_idle_items_for_session must invalidate harvest audit"
    );

    let d2 = mk_draft("guard draft 2").await.unwrap();
    let disp2 = repo
        .dispatch_draft_work_task_atomic(taskflow_storage::AtomicWorkTaskDraftDispatch {
            draft_id: d2.draft_id.clone(),
            dispatched_mode: taskflow_proto::DraftDispatchMode::WorkTask,
            workspace_id: "ws-dguard".into(),
            existing_task_id: None,
            create_task_req: Some(CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Task DG 2".into(),
                goal_description: "Goal DG 2".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            }),
            create_item_req: CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Item DG 2".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "session_key": "draft-dg-2", "prompt": "go2" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
            session_key: Some("draft-dg-2".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    repo.record_drafts_delivery_state(
        "ws-dguard",
        std::slice::from_ref(&d2.draft_id),
        Some("deadbeef"),
        None,
        None,
    )
    .await
    .unwrap();
    assert!(
        repo.get_draft(&d2.draft_id)
            .await
            .unwrap()
            .delivery_md_pending
    );

    repo.update_workspace_harvest_audit("ws-dguard", Some(&report))
        .await
        .unwrap();
    repo.delete_task_item(&disp2.item.item_id).await.unwrap();
    assert!(
        repo.get_workspace("ws-dguard")
            .await
            .unwrap()
            .last_harvest_audit
            .is_none(),
        "delete_task_item must invalidate harvest audit"
    );
    assert_eq!(
        repo.get_draft(&d2.draft_id)
            .await
            .unwrap()
            .execution
            .unwrap()
            .summary_state,
        "TARGET_DELETED"
    );
    let arch2 = repo
        .patch_draft(
            &d2.draft_id,
            taskflow_proto::PatchDraftRequest {
                status: Some(taskflow_proto::DraftStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(arch2.status, taskflow_proto::DraftStatus::Archived);
    assert!(!arch2.delivery_md_pending);
}

#[tokio::test]
async fn report_workspace_status_protects_paused_and_migrating_from_stale_active_reports() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-pause-protect".into()),
        name: "node-pause-protect".into(),
        endpoint: "http://127.0.0.1:19997".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-pause-protect".into()),
                name: "Pause Protect Test".into(),
                owner_group: "default".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-pause-protect".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("node-pause-protect"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();

    let (task, item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "hello",
        )
        .await
        .unwrap();

    let ws_paused = repo
        .apply_workspace_action(&ws.workspace_id, WorkspaceAction::Pause, None, None)
        .await
        .unwrap();
    assert_eq!(ws_paused.status, WorkspaceStatus::Paused);

    // Delayed async Active/Running report after Pause must NOT flip PAUSED -> ACTIVE or Ready -> RUNNING.
    let after_stale_active = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_bound.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Active),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::Running),
                item_progress_pct: Some(0),
                pending_interaction: None,
                clear_pending_interaction: false,
                disk_quota_exceeded: false,
                last_error: None,
                runtime_seq: 10,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(after_stale_active.status, WorkspaceStatus::Paused);
    assert_ne!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Running
    );

    // Status-less Running item report while PAUSED must also be ignored.
    let after_statusless_running = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_bound.current_epoch,
                instance_token: tok.clone(),
                status: None,
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::Running),
                item_progress_pct: Some(0),
                pending_interaction: None,
                clear_pending_interaction: false,
                disk_quota_exceeded: false,
                last_error: None,
                runtime_seq: 10,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(after_statusless_running.status, WorkspaceStatus::Paused);
    assert_ne!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Running
    );

    // (Some(Paused), Some(Running / AwaitingInput)) while PAUSED must be rejected with applied == false.
    let (after_paused_running, applied_running) = repo
        .report_workspace_status_checked(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_bound.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Paused),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::Running),
                item_progress_pct: Some(50),
                pending_interaction: None,
                clear_pending_interaction: false,
                disk_quota_exceeded: false,
                last_error: None,
                runtime_seq: 11,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert!(!applied_running);
    assert_eq!(after_paused_running.status, WorkspaceStatus::Paused);
    assert_ne!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Running
    );

    let (after_paused_wait, applied_wait) = repo
        .report_workspace_status_checked(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_bound.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Paused),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::AwaitingInput),
                item_progress_pct: Some(50),
                pending_interaction: None,
                clear_pending_interaction: false,
                disk_quota_exceeded: false,
                last_error: None,
                runtime_seq: 11,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert!(!applied_wait);
    assert_eq!(after_paused_wait.status, WorkspaceStatus::Paused);
    assert_ne!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::AwaitingInput
    );

    // Recovery report preserving PAUSED with last_error & Paused item status MUST still apply.
    let (after_paused_recovery, applied_recovery) = repo
        .report_workspace_status_checked(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_bound.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Paused),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::Paused),
                item_progress_pct: None,
                pending_interaction: None,
                clear_pending_interaction: true,
                disk_quota_exceeded: false,
                last_error: Some(
                    "node restarted; non-resumable item paused for confirmation".into(),
                ),
                runtime_seq: 11,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert!(applied_recovery);
    assert_eq!(after_paused_recovery.status, WorkspaceStatus::Paused);
    assert_eq!(
        after_paused_recovery.last_error.as_deref(),
        Some("node restarted; non-resumable item paused for confirmation")
    );
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Paused
    );

    // Migrating status must likewise be protected from stale Active reports.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Migrating, None)
        .await
        .unwrap();
    let after_migrating_active = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_bound.current_epoch,
                instance_token: tok,
                status: Some(WorkspaceStatus::Active),
                active_task_id: None,
                active_item_id: None,
                item_status: None,
                item_progress_pct: None,
                pending_interaction: None,
                clear_pending_interaction: false,
                disk_quota_exceeded: false,
                last_error: None,
                runtime_seq: 12,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(after_migrating_active.status, WorkspaceStatus::Migrating);
}

#[tokio::test]
async fn context_manifest_weights_notes_archive_validation_and_bump_metadata_version() {
    use taskflow_proto::{ContextTierWeights, FeatureContextEntry, WorkspaceContextManifest};

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-ctx-val".into()),
                name: "ctx-val".into(),
                owner_group: "core".into(),
                common_goal: "Goal".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: Some("ws-ctx-val".into()),
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let bad_manifests = vec![
        WorkspaceContextManifest {
            tier_weights: ContextTierWeights {
                t0: 79,
                t1: 70,
                t2: 40,
                t3: 10,
            },
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier_weights: ContextTierWeights {
                t0: 90,
                t1: 90,
                t2: 50,
                t3: 10,
            },
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier_weights: ContextTierWeights {
                t0: 100,
                t1: 60,
                t2: 60,
                t3: 10,
            },
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier_weights: ContextTierWeights {
                t0: 100,
                t1: 80,
                t2: 20,
                t3: 20,
            },
            ..Default::default()
        },
        WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "bad-w".into(),
                weight: 0,
                ..Default::default()
            }],
            ..Default::default()
        },
        WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "bad-w-hi".into(),
                weight: 101,
                ..Default::default()
            }],
            ..Default::default()
        },
        WorkspaceContextManifest {
            charter_notes: (0..6).map(|i| format!("note {i}")).collect(),
            ..Default::default()
        },
        WorkspaceContextManifest {
            pinned_t2_notes: vec!["x".repeat(121)],
            ..Default::default()
        },
        WorkspaceContextManifest {
            charter_notes: vec!["   ".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier3_archive_files: vec!["../escape/".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            locked_paths: vec!["///".into()],
            ..Default::default()
        },
        // P1-3: raw >256 whitespace/slash padding bypass & forbidden segments (.git / .taskflow / .)
        WorkspaceContextManifest {
            tier_weights: ContextTierWeights {
                t0: 101,
                t1: 80,
                t2: 50,
                t3: 10,
            },
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier3_archive_files: vec![format!("docs/{}", "/".repeat(300))],
            ..Default::default()
        },
        WorkspaceContextManifest {
            locked_paths: vec![format!("{}docs/a.md{}", " ".repeat(200), " ".repeat(100))],
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier0_charter_files: vec![".git/config".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier3_archive_files: vec![".TASKFLOW/context.json".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            locked_paths: vec!["./docs/a.md".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier3_archive_files: (0..65).map(|i| format!("artifacts/rep_{i}.md")).collect(),
            ..Default::default()
        },
        // P2-2: duplicate notes/paths, raw whitespace padding on notes, invalid timestamp & mode
        WorkspaceContextManifest {
            charter_notes: vec![format!("{}ok", " ".repeat(120))],
            ..Default::default()
        },
        WorkspaceContextManifest {
            charter_notes: vec!["Rule\tA".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            charter_notes: vec!["Keep ReadOnly".into(), "keep readonly".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            tier3_archive_files: vec!["drafts/DRF-1/".into(), "drafts\\drf-1".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            locked_paths: vec!["artifacts/a.md".into(), "ARTIFACTS/a.md/".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            last_refreshed_at: Some("not-rfc3339".into()),
            ..Default::default()
        },
        WorkspaceContextManifest {
            last_refresh_mode: Some("ARBITRARY".into()),
            ..Default::default()
        },
        WorkspaceContextManifest {
            last_auto_calibrated_at: Some("bad-ts".into()),
            ..Default::default()
        },
        WorkspaceContextManifest {
            drift_hints: (0..9).map(|i| format!("hint {i}")).collect(),
            ..Default::default()
        },
        WorkspaceContextManifest {
            drift_hints: vec!["   ".into()],
            ..Default::default()
        },
        WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "bad-pref".into(),
                path_prefixes: vec!["../outside".into()],
                ..Default::default()
            }],
            ..Default::default()
        },
        WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "dup-pref".into(),
                path_prefixes: vec!["frontend/src/".into(), "FRONTEND\\src".into()],
                ..Default::default()
            }],
            ..Default::default()
        },
        WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "empty-seg".into(),
                path_prefixes: vec!["frontend//src".into()],
                ..Default::default()
            }],
            ..Default::default()
        },
        WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "space-seg".into(),
                path_prefixes: vec!["frontend/src /".into()],
                ..Default::default()
            }],
            ..Default::default()
        },
        WorkspaceContextManifest {
            last_refresh_mode: Some(format!("{}AUTO", " ".repeat(40))),
            ..Default::default()
        },
    ];
    for m in bad_manifests {
        let err = repo
            .patch_workspace(
                &ws.workspace_id,
                PatchWorkspaceRequest {
                    context_manifest: Some(m),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, TaskFlowError::InvalidRequest(_)),
            "expected InvalidRequest, got {err:?}"
        );
    }

    let ok_manifest = WorkspaceContextManifest {
        tier_weights: ContextTierWeights {
            t0: 100,
            t1: 85,
            t2: 45,
            t3: 5,
        },
        charter_notes: vec!["Never mutate migrations 0001..0019".into()],
        pinned_t2_notes: vec!["Release rc.55 deployed cleanly".into()],
        tier3_archive_files: vec!["drafts/DRF-20261212-EC4D02/".into()],
        locked_paths: vec!["artifacts/product_spec_and_ui_invariants.md".into()],
        last_refreshed_at: Some("2026-12-12T12:00:00Z".into()),
        last_refresh_mode: Some("AUTO".into()),
        last_auto_calibrated_at: Some("2026-12-12T12:30:00Z".into()),
        drift_hints: vec!["检测到未纳管设计文档 artifacts/design_v2.8.md".into()],
        feature_context_map: vec![FeatureContextEntry {
            feature_key: "wizard".into(),
            weight: 95,
            locked: true,
            path_prefixes: vec!["frontend/src".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    // CAS mismatch returns Conflict without overwriting
    let stale_cas = repo
        .patch_workspace_with_expected_metadata_version(
            &ws.workspace_id,
            Some(99),
            PatchWorkspaceRequest {
                context_manifest: Some(ok_manifest.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(stale_cas, TaskFlowError::Conflict(_)));

    let patched = repo
        .patch_workspace_with_expected_metadata_version(
            &ws.workspace_id,
            Some(ws.metadata_version),
            PatchWorkspaceRequest {
                context_manifest: Some(ok_manifest.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched.metadata_version, 2);
    assert_eq!(patched.context_manifest.as_ref(), Some(&ok_manifest));

    // Seed harvest audit cache and confirm bump_workspace_metadata_version clears it and bumps version.
    let audit = taskflow_proto::WorkspaceHarvestAuditReport {
        workspace_id: ws.workspace_id.clone(),
        level: taskflow_proto::HarvestAuditLevel::Healthy,
        audited_at: "2026-12-12T00:00:00Z".into(),
        cached: false,
        node_online: false,
        pending_dispatched_drafts: 0,
        awaiting_review_drafts: 0,
        tmp_reclaimable_bytes: 0,
        checks: vec![],
    };
    repo.update_workspace_harvest_audit(&ws.workspace_id, Some(&audit))
        .await
        .unwrap();
    assert!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .last_harvest_audit
            .is_some()
    );

    let stale_bump = repo
        .bump_workspace_metadata_version_cas(&ws.workspace_id, Some(1))
        .await
        .unwrap_err();
    assert!(matches!(stale_bump, TaskFlowError::Conflict(_)));

    let bumped = repo
        .bump_workspace_metadata_version_cas(&ws.workspace_id, Some(2))
        .await
        .unwrap();
    assert_eq!(bumped.metadata_version, 3);
    assert!(bumped.last_harvest_audit.is_none());

    let missing_bump = repo
        .bump_workspace_metadata_version("WS-DOES-NOT-EXIST")
        .await
        .unwrap_err();
    assert!(matches!(missing_bump, TaskFlowError::NotFound(_)));

    // Legacy v2.5 manifest JSON deserializes with exact expected defaults.
    let legacy_json = r#"{
        "tier0_charter_files": ["artifacts/charter.md"],
        "tier2_index_files": ["README.md"],
        "feature_context_map": [{"feature_key": "legacy", "match_keywords": ["a"]}],
        "reanchor_turn_interval": 10,
        "reanchor_delta_bytes": 131072
    }"#;
    let legacy_manifest: WorkspaceContextManifest = serde_json::from_str(legacy_json).unwrap();
    assert_eq!(legacy_manifest.tier_weights, ContextTierWeights::default());
    assert_eq!(legacy_manifest.feature_context_map[0].weight, 80);
    assert!(!legacy_manifest.feature_context_map[0].locked);
}

#[tokio::test]
async fn patch_workspace_forbids_layout_mode_switch_and_guards_dirty_removal() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-multi".into()),
        name: "Multi Node".into(),
        endpoint: "http://127.0.0.1:9199".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50_000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    // Mixed top-level git_repo_url + MULTI_SUBDIR and invalid .//foo mount_path are both rejected.
    let mixed_err = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-MULTI-BAD-MIX".into()),
                name: "Bad Mixed".into(),
                work_dir: None,
                owner_group: "default".into(),
                priority: TaskPriority::P2,
                git_source: GitRepoSource::default(),
                common_goal: "bad mixed".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    git_repo_url: "https://github.com/acme/mixed.git".into(),
                    repos: vec![DataRepoConfig {
                        repo_id: "api".into(),
                        git_repo_url: "https://github.com/acme/api.git".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(mixed_err, TaskFlowError::InvalidRequest(_)));

    let slash_err = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-MULTI-BAD-SLASH".into()),
                name: "Bad Slash".into(),
                work_dir: None,
                owner_group: "default".into(),
                priority: TaskPriority::P2,
                git_source: GitRepoSource::default(),
                common_goal: "bad slash".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    repos: vec![DataRepoConfig {
                        repo_id: "api".into(),
                        mount_path: ".//api".into(),
                        git_repo_url: "https://github.com/acme/api.git".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(slash_err, TaskFlowError::InvalidRequest(_)));

    // Single-root workspace cannot switch to MULTI_SUBDIR once enabled (C1).
    let (single_ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-SINGLE-LOCK".into()),
                name: "Single Lock".into(),
                work_dir: None,
                owner_group: "default".into(),
                priority: TaskPriority::P2,
                git_source: GitRepoSource::default(),
                common_goal: "single lock".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    git_repo_url: "https://github.com/acme/single.git".into(),
                    ..Default::default()
                }),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let single_to_multi_err = repo
        .patch_workspace(
            &single_ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    repos: vec![DataRepoConfig {
                        repo_id: "api".into(),
                        git_repo_url: "https://github.com/acme/api.git".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        single_to_multi_err,
        TaskFlowError::Conflict(ref msg) if msg.contains("LAYOUT_MODE_IMMUTABLE")
    ));

    // Create valid MULTI_SUBDIR workspace with container-level default credential_ref inheritance.
    let (multi_ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-MULTI-PATCH".into()),
                name: "Multi Patch".into(),
                work_dir: None,
                owner_group: "default".into(),
                priority: TaskPriority::P2,
                git_source: GitRepoSource::default(),
                common_goal: "multi repo portfolio".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    credential_ref: Some("cred:default-shared".into()),
                    repos: vec![
                        DataRepoConfig {
                            repo_id: "shared-proto".into(),
                            git_repo_url: "https://github.com/acme/proto.git".into(),
                            sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                            ..Default::default()
                        },
                        DataRepoConfig {
                            repo_id: "api".into(),
                            mount_path: "./services/api/".into(),
                            git_repo_url: "https://github.com/acme/api.git".into(),
                            base_ref: "master".into(),
                            ..Default::default()
                        },
                        DataRepoConfig {
                            repo_id: "web".into(),
                            git_repo_url: "https://github.com/acme/web.git".into(),
                            credential_ref: Some("cred:web-override".into()),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let stored = multi_ws.process_data_store.as_ref().unwrap();
    assert_eq!(stored.layout_mode, DataStoreLayoutMode::MultiSubdir);
    assert!(stored.credential_ref.is_none());
    assert_eq!(stored.repos[0].role, DataRepoRole::Dependency);
    assert_eq!(
        stored.repos[0].credential_ref.as_deref(),
        Some("cred:default-shared")
    );
    assert_eq!(stored.repos[1].role, DataRepoRole::Primary);
    assert_eq!(stored.repos[1].mount_path, "services/api");
    assert_eq!(stored.repos[2].role, DataRepoRole::Component);
    assert_eq!(
        stored.repos[2].credential_ref.as_deref(),
        Some("cred:web-override")
    );

    // Reverse direction MULTI_SUBDIR -> SINGLE_ROOT also forbidden (C1).
    let multi_to_single_err = repo
        .patch_workspace(
            &multi_ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::SingleRoot,
                    git_repo_url: "https://github.com/acme/single.git".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        multi_to_single_err,
        TaskFlowError::Conflict(ref msg) if msg.contains("LAYOUT_MODE_IMMUTABLE")
    ));

    // Host on n-multi as Active via handover + status update.
    let ord = repo
        .create_migration_order(
            &multi_ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-multi".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "op".into(),
                reason: "host".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &multi_ws.workspace_id,
        &ord.order_id,
        Some("n-multi"),
        WorkspaceStatus::Active,
    )
    .await
    .unwrap();
    repo.update_migration_phase(
        &ord.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();

    // C3: Active workspace rejects adding/removing sub-repos or branch edits.
    let mut add_while_active = stored.clone();
    add_while_active.repos.push(DataRepoConfig {
        repo_id: "worker".into(),
        git_repo_url: "https://github.com/acme/worker.git".into(),
        ..Default::default()
    });
    let active_err = repo
        .patch_workspace(
            &multi_ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(add_while_active),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        active_err,
        TaskFlowError::Conflict(ref msg) if msg.contains("TOPOLOGY_LOCKED_WHILE_ACTIVE")
    ));

    // Report api as dirty (dirty_count = 2) while Active via heartbeat, then pause workspace.
    let hosted_ws = repo.get_workspace(&multi_ws.workspace_id).await.unwrap();
    let tok = hosted_ws.instance_token.clone().unwrap();
    repo.record_heartbeat(
        "n-multi",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50_000,
            disk_used_mb: 2000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: multi_ws.workspace_id.clone(),
                epoch: hosted_ws.current_epoch,
                instance_token: tok.clone(),
                status: WorkspaceStatus::Active,
                active_item_id: None,
                local_context_revision: 0,
                local_head_sha: None,
                has_active_execution: false,
                active_data_dir: Some("/data/ws-multi".into()),
                data_repo_branch: Some("master".into()),
                data_repo_head_sha: Some(sha1_hex('1')),
                data_repo_dirty_count: 2,
                data_disk_used_mb: 12,
                data_repos_state: vec![
                    DataRepoRuntimeState {
                        repo_id: "shared-proto".into(),
                        mount_path: "shared-proto".into(),
                        branch: Some("main".into()),
                        head_sha: Some(sha1_hex('2')),
                        dirty_count: 0,
                        disk_used_mb: 4,
                        archive_warning: None,
                    },
                    DataRepoRuntimeState {
                        repo_id: "api".into(),
                        mount_path: "services/api".into(),
                        branch: Some("master".into()),
                        head_sha: Some(sha1_hex('1')),
                        dirty_count: 2,
                        disk_used_mb: 5,
                        archive_warning: None,
                    },
                    DataRepoRuntimeState {
                        repo_id: "web".into(),
                        mount_path: "web".into(),
                        branch: Some("main".into()),
                        head_sha: Some(sha1_hex('3')),
                        dirty_count: 0,
                        disk_used_mb: 3,
                        archive_warning: None,
                    },
                ],
                runtime_seq: 1,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &multi_ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: hosted_ws.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Paused),
            active_task_id: None,
            active_item_id: None,
            item_status: None,
            item_progress_pct: None,
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    // Removing dirty `api` without `force_remove_dirty` fails with DIRTY_REPO_REMOVAL_GUARD.
    let mut remove_api = stored.clone();
    remove_api.repos.retain(|r| r.repo_id != "api");
    let dirty_err = repo
        .patch_workspace(
            &multi_ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(remove_api.clone()),
                force_remove_dirty: false,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        dirty_err,
        TaskFlowError::Conflict(ref msg) if msg.contains("DIRTY_REPO_REMOVAL_GUARD")
    ));

    // Passing `force_remove_dirty: true` allows removal and promotes `web` as Primary.
    let force_ok = repo
        .patch_workspace(
            &multi_ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(remove_api),
                force_remove_dirty: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let after_pds = force_ok.process_data_store.as_ref().unwrap();
    assert_eq!(after_pds.repos.len(), 2);
    assert_eq!(after_pds.repos[0].repo_id, "shared-proto");
    assert_eq!(after_pds.repos[1].repo_id, "web");
    assert_eq!(after_pds.repos[1].role, DataRepoRole::Primary);
}

#[tokio::test]
async fn multi_repo_credential_ref_protection_blocks_delete() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.create_credential(CreateCredentialRequest {
        credential_id: Some("cred-multi-shared".into()),
        name: "Multi Shared".into(),
        owner_group: "dev".into(),
        tags: vec![],
        description: String::new(),
        payload: CredentialSecretPayload::ApiToken {
            token: "tok-multi-shared".into(),
            scheme: "Bearer".into(),
            header_name: "Authorization".into(),
            endpoint_hint: None,
        },
    })
    .await
    .unwrap();
    repo.create_credential(CreateCredentialRequest {
        credential_id: Some("cred-multi-api".into()),
        name: "Multi API".into(),
        owner_group: "dev".into(),
        tags: vec![],
        description: String::new(),
        payload: CredentialSecretPayload::Password {
            username: "git".into(),
            password: "secret-password".into(),
        },
    })
    .await
    .unwrap();

    repo.create_workspace(
        CreateWorkspaceRequest {
            workspace_id: Some("WS-MULTI-CRED".into()),
            name: "Multi Cred".into(),
            work_dir: None,
            owner_group: "dev".into(),
            priority: TaskPriority::P2,
            git_source: GitRepoSource::default(),
            common_goal: "cred guard".into(),
            retention_policy: WorkspaceRetentionPolicy::default(),
            default_input_timeout: InteractionTimeoutPolicy::default(),
            allow_auto_plan_mutation: false,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            seed_files: vec![],
            process_data_store: Some(ProcessDataStoreConfig {
                enabled: true,
                layout_mode: DataStoreLayoutMode::MultiSubdir,
                credential_ref: Some("cred:cred-multi-shared".into()),
                repos: vec![
                    DataRepoConfig {
                        repo_id: "api".into(),
                        git_repo_url: "https://github.com/acme/api.git".into(),
                        credential_ref: Some("cred:cred-multi-api".into()),
                        ..Default::default()
                    },
                    DataRepoConfig {
                        repo_id: "docs".into(),
                        git_repo_url: "https://github.com/acme/docs.git".into(),
                        sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        },
        None,
    )
    .await
    .unwrap();

    assert!(matches!(
        repo.delete_credential("cred-multi-shared").await,
        Err(TaskFlowError::Conflict(_))
    ));
    assert!(matches!(
        repo.delete_credential("cred-multi-api").await,
        Err(TaskFlowError::Conflict(_))
    ));
}

#[tokio::test]
async fn multi_repo_draft_dispatched_heads_and_delivery_sync() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-MULTI-DRF".into()),
                name: "Multi Drafts".into(),
                work_dir: None,
                owner_group: "default".into(),
                priority: TaskPriority::P2,
                git_source: GitRepoSource::default(),
                common_goal: "draft multi heads".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    repos: vec![
                        DataRepoConfig {
                            repo_id: "api".into(),
                            git_repo_url: "https://github.com/acme/api.git".into(),
                            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                            ..Default::default()
                        },
                        DataRepoConfig {
                            repo_id: "shared-ref".into(),
                            git_repo_url: "https://github.com/acme/shared.git".into(),
                            sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    repo.update_workspace_data_repos_state(
        &ws.workspace_id,
        Some("/data/multi"),
        Some("main"),
        Some(&sha1_hex('a')),
        0,
        10,
        Some(&[
            DataRepoRuntimeState {
                repo_id: "api".into(),
                mount_path: "api".into(),
                branch: Some("main".into()),
                head_sha: Some(sha1_hex('a')),
                dirty_count: 0,
                disk_used_mb: 5,
                archive_warning: None,
            },
            DataRepoRuntimeState {
                repo_id: "shared-ref".into(),
                mount_path: "shared-ref".into(),
                branch: Some("main".into()),
                head_sha: Some(sha1_hex('b')),
                dirty_count: 0,
                disk_used_mb: 5,
                archive_warning: None,
            },
        ]),
    )
    .await
    .unwrap();

    let draft = repo
        .create_draft(CreateDraftRecord {
            raw_content: "ship api multi repo change".into(),
            source: DraftSource::WebQuick,
            title: Some("Ship API".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            priority: Some(TaskPriority::P2),
            ..Default::default()
        })
        .await
        .unwrap();
    let wt = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: Some("TSK-MULTI-1".into()),
                seq_order: None,
                name: "Multi Task".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item = repo
        .create_task_item(
            &ws.workspace_id,
            &wt.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-MULTI-1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::default(),
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let (dispatched, _) = repo
        .mark_draft_dispatched(DraftDispatchRecord {
            draft_id: draft.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            task_id: Some(wt.task_id.clone()),
            item_id: Some(item.item_id.clone()),
            session_key: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    assert_eq!(
        dispatched.dispatched_data_repo_head_sha.as_deref(),
        Some(sha1_hex('a').as_str())
    );
    assert_eq!(dispatched.dispatched_data_repo_heads.len(), 1);
    assert_eq!(
        dispatched
            .dispatched_data_repo_heads
            .get("api")
            .map(String::as_str),
        Some(sha1_hex('a').as_str())
    );
    assert!(
        !dispatched
            .dispatched_data_repo_heads
            .contains_key("shared-ref")
    );

    let mut commit_shas = BTreeMap::new();
    commit_shas.insert("api".to_string(), sha1_hex('c'));
    let synced = repo
        .record_drafts_delivery_state_ex(
            &ws.workspace_id,
            std::slice::from_ref(&draft.draft_id),
            Some(&sha1_hex('c')),
            Some(&commit_shas),
            Some("v0.3.0-rc.1"),
            Some("multi sync"),
        )
        .await
        .unwrap();
    assert_eq!(synced.len(), 1);
    assert_eq!(synced[0].delivered_commits, commit_shas);
    assert!(synced[0].delivery_md_pending);

    let mismatch_cleared = repo
        .clear_drafts_delivery_md_pending_cas_ex(
            &ws.workspace_id,
            &[DeliveryMdClearTargetEx {
                base: DeliveryMdClearTarget {
                    draft_id: draft.draft_id.clone(),
                    delivered_commit_sha: Some(sha1_hex('c')),
                    delivered_release_tag: Some("v0.3.0-rc.1".into()),
                    delivery_sync_note: Some("multi sync".into()),
                },
                delivered_commits_json: Some("{}".into()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(mismatch_cleared, 0);

    let exact_json = serde_json::to_string(&commit_shas).unwrap();
    let matched_cleared = repo
        .clear_drafts_delivery_md_pending_cas_ex(
            &ws.workspace_id,
            &[DeliveryMdClearTargetEx {
                base: DeliveryMdClearTarget {
                    draft_id: draft.draft_id.clone(),
                    delivered_commit_sha: Some(sha1_hex('c')),
                    delivered_release_tag: Some("v0.3.0-rc.1".into()),
                    delivery_sync_note: Some("multi sync".into()),
                },
                delivered_commits_json: Some(exact_json),
            }],
        )
        .await
        .unwrap();
    assert_eq!(matched_cleared, 1);
    assert!(
        !repo
            .get_draft(&draft.draft_id)
            .await
            .unwrap()
            .delivery_md_pending
    );
}

#[tokio::test]
async fn multi_repo_storage_hardening_c1_migrating_branch_guard_merge_and_focus_repos() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-hard".into()),
        name: "Hard Node".into(),
        endpoint: "http://127.0.0.1:9200".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50_000,
        disk_used_mb: 1000,
        host_info: None,
    })
    .await
    .unwrap();

    // 1) Never-enabled UNBOUND workspace can switch between SingleRoot(disabled) and MultiSubdir(disabled) before first enable.
    let (never_en, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-NEVER-EN".into()),
                name: "Never Enabled".into(),
                work_dir: None,
                owner_group: "default".into(),
                priority: TaskPriority::P2,
                git_source: GitRepoSource::default(),
                common_goal: "test symmetric switch".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: false,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    ..Default::default()
                }),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let switched_to_single = repo
        .patch_workspace(
            &never_en.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::SingleRoot,
                    git_repo_url: "https://github.com/acme/single.git".into(),
                    base_ref: "main".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        switched_to_single
            .process_data_store
            .as_ref()
            .unwrap()
            .layout_mode,
        DataStoreLayoutMode::SingleRoot
    );

    // 2) Once enabled on UNBOUND, 2-step disable-and-switch (enabled=false + layout switch) is rejected with LAYOUT_MODE_IMMUTABLE.
    let two_step_err = repo
        .patch_workspace(
            &never_en.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: false,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        two_step_err,
        TaskFlowError::Conflict(ref msg) if msg.contains("LAYOUT_MODE_IMMUTABLE")
    ));

    // 2b) Two-step UNBOUND bypass attack: disable while keeping SingleRoot, then re-enable switching to MultiSubdir -> still blocked by persistent layout_locked.
    let disabled_ws = repo
        .patch_workspace(
            &never_en.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: false,
                    layout_mode: DataStoreLayoutMode::SingleRoot,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let disabled_pds = disabled_ws.process_data_store.as_ref().unwrap();
    assert!(!disabled_pds.enabled);
    assert!(disabled_pds.layout_locked);
    assert_eq!(disabled_pds.layout_mode, DataStoreLayoutMode::SingleRoot);

    let reenable_switch_err = repo
        .patch_workspace(
            &never_en.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    repos: vec![taskflow_proto::DataRepoConfig {
                        repo_id: "backend".into(),
                        mount_path: "backend".into(),
                        git_repo_url: "https://github.com/acme/backend.git".into(),
                        base_ref: "main".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        reenable_switch_err,
        TaskFlowError::Conflict(ref msg) if msg.contains("LAYOUT_MODE_IMMUTABLE")
    ));

    let reenable_same_ok = repo
        .patch_workspace(
            &never_en.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::SingleRoot,
                    git_repo_url: "https://github.com/acme/single.git".into(),
                    base_ref: "main".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        reenable_same_ok
            .process_data_store
            .as_ref()
            .unwrap()
            .layout_locked
    );

    // 3) Multi-repo workspace: test MIGRATING lock (blocks sync_policy/cred edits), IDLE dirty base_ref guard,
    // normalize_legacy_data_repo_branch_for_repo clearing Primary SHA, incremental delivered_commits merge, and focus_repos round-trip.
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-HARD-MULTI".into()),
                name: "Hard Multi".into(),
                work_dir: None,
                owner_group: "default".into(),
                priority: TaskPriority::P2,
                git_source: GitRepoSource::default(),
                common_goal: "hardening".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    layout_mode: DataStoreLayoutMode::MultiSubdir,
                    repos: vec![
                        DataRepoConfig {
                            repo_id: "api".into(),
                            git_repo_url: "https://github.com/acme/api.git".into(),
                            base_ref: "master".into(),
                            work_branch: Some("taskflow/old-api".into()),
                            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                            ..Default::default()
                        },
                        DataRepoConfig {
                            repo_id: "web".into(),
                            git_repo_url: "https://github.com/acme/web.git".into(),
                            base_ref: "main".into(),
                            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-hard".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "op".into(),
                reason: "test".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &ws.workspace_id,
        &ord.order_id,
        Some("n-hard"),
        WorkspaceStatus::Idle,
    )
    .await
    .unwrap();
    repo.update_migration_phase(
        &ord.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();

    repo.update_workspace_data_repos_state(
        &ws.workspace_id,
        Some("/data/hard"),
        Some("taskflow/old-api"),
        Some(&sha1_hex('1')),
        2,
        10,
        Some(&[
            DataRepoRuntimeState {
                repo_id: "api".into(),
                mount_path: "api".into(),
                branch: Some("taskflow/old-api".into()),
                head_sha: Some(sha1_hex('1')),
                dirty_count: 2,
                disk_used_mb: 5,
                archive_warning: None,
            },
            DataRepoRuntimeState {
                repo_id: "web".into(),
                mount_path: "web".into(),
                branch: Some("main".into()),
                head_sha: Some(sha1_hex('2')),
                dirty_count: 0,
                disk_used_mb: 5,
                archive_warning: None,
            },
        ]),
    )
    .await
    .unwrap();

    // Normalize Primary `api` branch -> scalar data_repo_head_sha must clear to None!
    let (norm_ws, changed) = repo
        .normalize_legacy_data_repo_branch_for_repo(&ws.workspace_id, Some("api"))
        .await
        .unwrap();
    assert!(changed);
    assert!(norm_ws.data_repo_head_sha.is_none());
    let api_st = norm_ws
        .data_repos_state
        .iter()
        .find(|s| s.repo_id == "api")
        .unwrap();
    assert!(api_st.head_sha.is_none());

    // IDLE dirty base_ref change on `api` rejected by DIRTY_REPO_BRANCH_CHANGE_GUARD.
    let mut br_pds = norm_ws.process_data_store.clone().unwrap();
    br_pds.repos[0].base_ref = "develop".into();
    let br_err = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(br_pds),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        br_err,
        TaskFlowError::Conflict(ref msg) if msg.contains("DIRTY_REPO_BRANCH_CHANGE_GUARD")
    ));

    // MIGRATING blocks even sync_policy changes.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Migrating, None)
        .await
        .unwrap();
    let mut pol_pds = repo
        .get_workspace(&ws.workspace_id)
        .await
        .unwrap()
        .process_data_store
        .unwrap();
    pol_pds.repos[1].sync_policy = DataRepoSyncPolicy::ReadOnlyPull;
    let mig_err = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(pol_pds),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        mig_err,
        TaskFlowError::Conflict(ref msg) if msg.contains("TOPOLOGY_LOCKED_WHILE_ACTIVE")
    ));

    // Return to IDLE for remaining delivery sync & focus_repos checks.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Idle, None)
        .await
        .unwrap();

    // Incremental delivery commit sync merges without clobbering existing sibling repo commit.
    let wt = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: Some("TSK-MERGE-1".into()),
                seq_order: None,
                name: "Merge".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let it = repo
        .create_task_item(
            &ws.workspace_id,
            &wt.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-MERGE-1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::default(),
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let drf = repo
        .create_draft(CreateDraftRecord {
            raw_content: "incremental sync".into(),
            source: DraftSource::WebQuick,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: drf.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: ws.workspace_id.clone(),
        task_id: Some(wt.task_id.clone()),
        item_id: Some(it.item_id.clone()),
        session_key: None,
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    let mut m1 = BTreeMap::new();
    m1.insert("api".into(), sha1_hex('a'));
    repo.record_drafts_delivery_state_ex(
        &ws.workspace_id,
        std::slice::from_ref(&drf.draft_id),
        None,
        Some(&m1),
        None,
        None,
    )
    .await
    .unwrap();
    let mut m2 = BTreeMap::new();
    m2.insert("web".into(), sha1_hex('b'));
    let synced2 = repo
        .record_drafts_delivery_state_ex(
            &ws.workspace_id,
            std::slice::from_ref(&drf.draft_id),
            None,
            Some(&m2),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        synced2[0].delivered_commits.get("api").map(String::as_str),
        Some(sha1_hex('a').as_str())
    );
    assert_eq!(
        synced2[0].delivered_commits.get("web").map(String::as_str),
        Some(sha1_hex('b').as_str())
    );

    // Subsession focus_repos persistence round-trip.
    let sub = repo
        .create_managed_subsession(taskflow_storage::CreateManagedSubsessionRecord {
            subsession_id: "SUB-FOCUS-1".into(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "sub-focus1".into(),
            parent_session_key: "main".into(),
            title: "Focus".into(),
            goal: "focus api".into(),
            context_brief: "brief".into(),
            context_files: vec![],
            focus_repos: vec!["api".into()],
            task_id: wt.task_id.clone(),
            item_id: it.item_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(sub.focus_repos, vec!["api".to_string()]);
    let loaded_sub = repo
        .get_managed_subsession(&ws.workspace_id, "SUB-FOCUS-1")
        .await
        .unwrap();
    assert_eq!(loaded_sub.focus_repos, vec!["api".to_string()]);
}

#[tokio::test]
async fn blocked_start_deduplicates_failed_multiturn_items_per_session_key() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-dedup".into()),
        name: "Dedup Node".into(),
        endpoint: "http://127.0.0.1:9023".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Dedup Blocked ACP Workspace".into(),
                owner_group: "dev".into(),
                common_goal: "Deduplicate failed multiturn items".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-dedup".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-dedup".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-dedup"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    let (task, item_old, reused) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "Old turn",
        )
        .await
        .unwrap();
    assert!(!reused);

    // Create a second MultiTurn item for the same session_key="main" at step 2.
    let item_new = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(2),
                depends_on: vec![],
                name: "ACP 会话 (main)".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "main",
                    "session_mode": "MULTI_TURN",
                    "permission_mode": "AUTO_IN_WORKSPACE",
                    "prompt": "New turn"
                })),
                exec_command: "New turn".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    // Fail the older item first, then fail the newer active item and mark workspace BLOCKED.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_old.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("old timeout".into()),
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_new.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(25),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("checkpoint failed".into()),
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let recovered = repo
        .apply_workspace_action(&ws.workspace_id, WorkspaceAction::Start, None, None)
        .await
        .unwrap();
    assert_eq!(recovered.status, WorkspaceStatus::Idle);
    assert!(recovered.last_error.is_none());

    let new_after = repo.get_task_item(&item_new.item_id).await.unwrap();
    assert_eq!(new_after.status, TaskItemStatus::SessionIdle);
    assert!(new_after.last_error.is_none());

    let old_after = repo.get_task_item(&item_old.item_id).await.unwrap();
    assert_eq!(old_after.status, TaskItemStatus::Completed);
    assert!(old_after.last_error.is_none());
    assert!(old_after.completed_at.is_some());
}

#[tokio::test]
async fn ensure_session_turn_item_prefers_active_item_when_multiple_session_idle_exist() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-pref".into()),
        name: "Prefer Active Node".into(),
        endpoint: "http://127.0.0.1:9024".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Prefer Active ACP Workspace".into(),
                owner_group: "dev".into(),
                common_goal: "Prefer active item".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-pref".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-pref".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-pref"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    let (task, item_old, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "Turn 1",
        )
        .await
        .unwrap();
    let item_new = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(2),
                depends_on: vec![],
                name: "ACP 会话 (main)".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "main",
                    "session_mode": "MULTI_TURN",
                    "permission_mode": "AUTO_IN_WORKSPACE",
                    "prompt": "Turn 2"
                })),
                exec_command: "Turn 2".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_old.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(25),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_new.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(25),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let (_, selected, reused_idle) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "Turn 3",
        )
        .await
        .unwrap();
    assert!(reused_idle);
    assert_eq!(selected.item_id, item_new.item_id);
}

#[tokio::test]
async fn same_seq_session_idle_state_commit_does_not_overwrite_premarked_running_turn() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-seq".into()),
        name: "Seq Guard Node".into(),
        endpoint: "http://127.0.0.1:9025".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Seq Guard Workspace".into(),
                owner_group: "dev".into(),
                common_goal: "Guard premarked running turn".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-seq".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-seq".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-seq"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    let (task, item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "Turn 1",
        )
        .await
        .unwrap();

    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(25),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 5,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let marked_seq = repo
        .mark_session_idle_item_running_seq(&ws.workspace_id, &item.item_id)
        .await
        .unwrap();
    assert_eq!(marked_seq, Some(6));
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Running
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .runtime_seq,
        6
    );

    // 1) Delayed Turn 1 checkpoint STATE_COMMIT arrives with commit_seq = end_seq + 1 = 6:
    //    because mark_session_idle_item_running bumped db_runtime_seq from 5 -> 6,
    //    same_seq_session_idle_over_premarked_running blocks overwriting Running -> SessionIdle.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 1,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-1", ws.workspace_id),
            git_commit_sha: sha1_hex('e'),
            context_digest_sha256: sha256_hex('f'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-seq".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(25),
            structured_outcome: Some(json!({"turn_count": 1})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 6,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let item_after_delayed = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(item_after_delayed.status, TaskItemStatus::Running);
    assert!(item_after_delayed.structured_outcome.is_none());

    // 2) Stale Turn 1 STATE_COMMIT (runtime_seq = 5 < db_runtime_seq = 6) also must not overwrite.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 2,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-1", ws.workspace_id),
            git_commit_sha: sha1_hex('1'),
            context_digest_sha256: sha256_hex('2'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-seq".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(25),
            structured_outcome: Some(json!({"turn_count": 1})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 5,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let item_after_stale = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(item_after_stale.status, TaskItemStatus::Running);
    assert!(item_after_stale.structured_outcome.is_none());

    // 3) If dispatch fails before reaching Agent, revert_running_item_to_session_idle_with_seq restores
    //    SESSION_IDLE and decrements runtime_seq back from 6 -> 5 cleanly when still at 6.
    let reverted = repo
        .revert_running_item_to_session_idle_with_seq(&ws.workspace_id, &item.item_id, marked_seq)
        .await
        .unwrap();
    assert!(reverted);
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .runtime_seq,
        5
    );

    // Subsequent Turn 2 startup report with runtime_seq = 6 transitions SessionIdle -> Running.
    let (_ws_after_turn2, changed) = repo
        .report_workspace_status_checked(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Active),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::Running),
                item_progress_pct: Some(0),
                pending_interaction: None,
                clear_pending_interaction: true,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 6,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Running
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .runtime_seq,
        6
    );

    // 4) Even if a delayed Turn 1 STATE_COMMIT arrives with a higher runtime_seq (99 > 6) because
    //    sync_workspace_files or context_revision retry bumped Agent's runtime_seq,
    //    item_status_already_reported = true still prevents clobbering Running -> SessionIdle.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 3,
            instance_token: tok,
            git_branch: format!("ws/{}/epoch-1", ws.workspace_id),
            git_commit_sha: sha1_hex('3'),
            context_digest_sha256: sha256_hex('4'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-seq".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(25),
            structured_outcome: Some(json!({"turn_count": 1})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 99,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let item_after_prereported = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(item_after_prereported.status, TaskItemStatus::Running);
    assert!(item_after_prereported.structured_outcome.is_none());

    // 5) Once runtime_seq has moved forward to 99 concurrently, reverting with stale expected_seq=Some(6)
    //    must restore SESSION_IDLE without regressing workspaces.runtime_seq below 99.
    let reverted_no_regress = repo
        .revert_running_item_to_session_idle_with_seq(&ws.workspace_id, &item.item_id, marked_seq)
        .await
        .unwrap();
    assert!(reverted_no_regress);
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .runtime_seq,
        99
    );
}

#[tokio::test]
async fn paused_workspace_heartbeat_grace_protects_in_flight_quiesce_then_fences_once_paused() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-pause".into()),
        name: "Pause Grace Node".into(),
        endpoint: "http://127.0.0.1:9026".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Pause Grace Workspace".into(),
                owner_group: "dev".into(),
                common_goal: "Protect in-flight Pause quiesce from heartbeat fencing".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-pause".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-pause".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-pause"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    repo.apply_workspace_action(
        &ws.workspace_id,
        WorkspaceAction::Pause,
        None,
        Some("test pause"),
    )
    .await
    .unwrap();

    // While Agent has not yet finished quiescing (report.status == Active), matching owner
    // gets the 15s grace window so Pause/NodeQuiesce can complete.
    let hb_active = repo
        .record_heartbeat(
            "n-pause",
            NodeHeartbeatRequest {
                report_seq: 1,
                cpu_usage_pct: 10.0,
                mem_usage_pct: 20.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: ws.current_epoch,
                    instance_token: tok.clone(),
                    status: WorkspaceStatus::Active,
                    active_item_id: None,
                    local_context_revision: 1,
                    local_head_sha: None,
                    has_active_execution: true,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert!(
        hb_active.response.fenced_workspace_ids.is_empty(),
        "recent PAUSED workspace still quiescing must not be fenced: {:?}",
        hb_active.response.fenced_workspace_ids
    );

    // Once Agent finishes quiescing and reports status == Paused, fence immediately.
    let hb_paused = repo
        .record_heartbeat(
            "n-pause",
            NodeHeartbeatRequest {
                report_seq: 2,
                cpu_usage_pct: 10.0,
                mem_usage_pct: 20.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws.workspace_id.clone(),
                    epoch: ws.current_epoch,
                    instance_token: tok,
                    status: WorkspaceStatus::Paused,
                    active_item_id: None,
                    local_context_revision: 2,
                    local_head_sha: None,
                    has_active_execution: false,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hb_paused.response.fenced_workspace_ids,
        vec![ws.workspace_id]
    );
}

#[tokio::test]
async fn create_workspace_validates_explicit_node_pds_and_commit_syncs_data_repos_state() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-hdd".into()),
        name: "HDD Node".into(),
        endpoint: "http://127.0.0.1:9027".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            data_roots: vec![DataRootInfo {
                path: "/data/hdd".into(),
                priority: 1,
                tags: vec!["hdd".into()],
                total_mb: 50000,
                available_mb: 40000,
                writable: true,
                mount_point: "/data".into(),
                active_workspace_count: 0,
            }],
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    // Missing required storage_tag ("nvme") on explicit assigned_node_id must fail upfront.
    let mut pds = ProcessDataStoreConfig {
        enabled: true,
        layout_mode: DataStoreLayoutMode::MultiSubdir,
        storage_tags: vec!["nvme".into()],
        required_disk_mb: 1024,
        repos: vec![DataRepoConfig {
            repo_id: "backend".into(),
            git_repo_url: "https://example.com/backend.git".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    pds.normalize_and_derive_roles();

    let reject_err = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Tag Mismatch WS".into(),
                owner_group: "dev".into(),
                common_goal: "Verify explicit node PDS check".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-hdd".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: Some(pds.clone()),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            reject_err,
            TaskFlowError::InsufficientDisk(_) | TaskFlowError::NodeNotSchedulable(_)
        ),
        "unexpected error: {reject_err:?}"
    );

    // Matching tag ("hdd") succeeds and commit_authoritative_state syncs data_repos_snapshot -> workspaces.data_repos_state.
    pds.storage_tags = vec!["hdd".into()];
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Tag Match WS".into(),
                owner_group: "dev".into(),
                common_goal: "Verify commit_authoritative_state syncs data_repos_state".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-hdd".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: Some(pds),
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-hdd".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-hdd"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();

    // Seed initial runtime dirty/disk metrics via heartbeat so we also confirm preservation.
    repo.record_heartbeat(
        "n-hdd",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: ws_bound.current_epoch,
                instance_token: tok.clone(),
                status: WorkspaceStatus::Active,
                active_item_id: None,
                local_context_revision: 1,
                local_head_sha: None,
                has_active_execution: false,
                data_repos_state: vec![DataRepoRuntimeState {
                    repo_id: "backend".into(),
                    mount_path: "backend".into(),
                    branch: Some("master".into()),
                    head_sha: Some(sha1_hex('1')),
                    dirty_count: 2,
                    disk_used_mb: 64,
                    archive_warning: None,
                }],
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();

    let new_sha = sha1_hex('9');
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: 1,
            instance_token: tok,
            git_branch: format!("ws/{}/epoch-1", ws.workspace_id),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-hdd".into()),
            commit_reason: CommitReason::PeriodicSafepoint,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: Some("main".into()),
            data_repo_commit_sha: Some(new_sha.clone()),
            data_repos_snapshot: vec![taskflow_proto::DataRepoAnchor {
                repo_id: "backend".into(),
                mount_path: "backend".into(),
                git_repo_url: "https://example.com/backend.git".into(),
                branch: "main".into(),
                head_sha: Some(new_sha.clone()),
            }],
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let ws_after = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_after.data_repos_state.len(), 1);
    assert_eq!(ws_after.data_repos_state[0].repo_id, "backend");
    assert_eq!(ws_after.data_repos_state[0].branch.as_deref(), Some("main"));
    assert_eq!(
        ws_after.data_repos_state[0].head_sha.as_deref(),
        Some(new_sha.as_str())
    );
    assert_eq!(ws_after.data_repos_state[0].dirty_count, 2);
    assert_eq!(ws_after.data_repos_state[0].disk_used_mb, 64);
}

#[tokio::test]
async fn pause_active_pty_item_clears_active_item_and_returns_workspace_to_idle() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-pty".into()),
        name: "PTY Node".into(),
        endpoint: "http://127.0.0.1:9099".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 2,
        disk_total_mb: 10000,
        disk_used_mb: 500,
        host_info: None,
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PTY-PAUSE".into()),
                name: "PtyPauseStorage".into(),
                owner_group: "qa".into(),
                common_goal: "Pause active PTY clears active_item_id and converges IDLE".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-pty".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind node".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("n-pty"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();

    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Interactive Shell".into(),
                goal_description: "Run on-demand PTY shell".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();

    let pty_item = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-PTY-SOLE".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "按需终端: bash -i".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({ "on_demand_pty": true })),
                exec_command: "bash -i".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();

    assert!(
        repo.mark_item_dispatched_running(
            &ws.workspace_id,
            &pty_item.item_id,
            ws_bound.current_epoch,
        )
        .await
        .unwrap()
    );

    let ws_running = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_running.status, WorkspaceStatus::Active);
    assert_eq!(
        ws_running.active_item_id.as_deref(),
        Some(pty_item.item_id.as_str())
    );

    // Pause sole running PTY item: item becomes PAUSED, active_item_id clears, workspace converges IDLE (not ACTIVE/COMPLETED).
    let paused = repo
        .apply_task_item_action(
            &pty_item.item_id,
            TaskItemAction::Pause,
            Some("switch to ACP"),
        )
        .await
        .unwrap();
    assert_eq!(paused.status, TaskItemStatus::Paused);

    let ws_after = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_after.status, WorkspaceStatus::Idle);
    assert_eq!(ws_after.active_item_id, None);

    // Pausing a READY decoy item while another item is RUNNING must NOT touch workspace status or active_item_id.
    repo.apply_task_item_action(&pty_item.item_id, TaskItemAction::Resume, None)
        .await
        .unwrap();
    assert!(
        repo.mark_item_dispatched_running(
            &ws.workspace_id,
            &pty_item.item_id,
            ws_after.current_epoch,
        )
        .await
        .unwrap()
    );
    let decoy = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-DECOY".into()),
                step_index: Some(2),
                depends_on: vec![],
                name: "Ready Decoy".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo decoy".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(decoy.status, TaskItemStatus::Ready);

    repo.apply_task_item_action(&decoy.item_id, TaskItemAction::Pause, Some("hold decoy"))
        .await
        .unwrap();
    let ws_decoy = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_decoy.status, WorkspaceStatus::Active);
    assert_eq!(
        ws_decoy.active_item_id.as_deref(),
        Some(pty_item.item_id.as_str())
    );
}

#[tokio::test]
async fn blocked_start_does_not_resurrect_unrelated_failed_items_and_bumps_version_once() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-blk-scope".into()),
        name: "Blocked Scope Node".into(),
        endpoint: "http://127.0.0.1:9199".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into(), "Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();

    let (ws_created, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-BLK-SCOPE".into()),
                name: "Blocked Scope Test".into(),
                owner_group: "core".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws_created.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-blk-scope".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind node".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws_created.workspace_id,
            &order.order_id,
            Some("n-blk-scope"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();

    let t_hist = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Historical Task".into(),
                goal_description: "older task".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let old_failed_single = repo
        .create_task_item(
            &ws.workspace_id,
            &t_hist.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-OLD-FAIL".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "Older Failed Draft".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "session_key": "draft-old",
                    "session_mode": "SINGLE_TURN",
                    "prompt": "old"
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let dep_on_old = repo
        .create_task_item(
            &ws.workspace_id,
            &t_hist.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-DEP-OLD".into()),
                step_index: Some(2),
                depends_on: vec![old_failed_single.item_id.clone()],
                name: "Depends On Older Failed".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo dep".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let (t_main, item_main, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "run main",
        )
        .await
        .unwrap();

    let tok = ws.instance_token.clone().unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws.current_epoch,
            context_revision: 1,
            instance_token: tok.clone(),
            git_branch: "ws/WS-BLK-SCOPE/epoch-1".into(),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(t_hist.task_id.clone()),
            trigger_item_id: Some(old_failed_single.item_id.clone()),
            active_item_cursor: json!({ "done": false }),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-blk-scope".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(50),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: Some("older draft failed".into()),
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 0,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let ws_blk = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws.current_epoch,
                instance_token: tok,
                status: Some(WorkspaceStatus::Blocked),
                active_task_id: Some(t_main.task_id.clone()),
                active_item_id: Some(item_main.item_id.clone()),
                item_status: Some(TaskItemStatus::Failed),
                item_progress_pct: Some(10),
                pending_interaction: None,
                clear_pending_interaction: true,
                last_error: Some("ACP timeout".into()),
                disk_quota_exceeded: false,
                runtime_seq: 2,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_blk.status, WorkspaceStatus::Blocked);
    let ver_before = ws_blk.version;

    let recovered = repo
        .apply_workspace_action(
            &ws.workspace_id,
            WorkspaceAction::Start,
            Some(ver_before),
            None,
        )
        .await
        .unwrap();
    assert_eq!(recovered.status, WorkspaceStatus::Idle);
    assert!(recovered.last_error.is_none());
    assert_eq!(
        recovered.version,
        ver_before + 1,
        "BLOCKED -> START must bump version cleanly once"
    );

    let main_after = repo.get_task_item(&item_main.item_id).await.unwrap();
    assert_eq!(main_after.status, TaskItemStatus::SessionIdle);

    let old_after = repo
        .get_task_item(&old_failed_single.item_id)
        .await
        .unwrap();
    assert_eq!(
        old_after.status,
        TaskItemStatus::Paused,
        "unrelated historical failed item must be quarantined to PAUSED, not resurrected to READY"
    );
    assert_eq!(old_after.last_error.as_deref(), Some("older draft failed"));

    let dep_after = repo.get_task_item(&dep_on_old.item_id).await.unwrap();
    assert_eq!(
        dep_after.status,
        TaskItemStatus::Pending,
        "dependent of quarantined PAUSED item must remain PENDING"
    );

    // Ensure non-default task ('主执行序列') FAILED MultiTurn item is also reused when sending a turn.
    let (ws_def_created, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-DEF-MULTITURN".into()),
                name: "Default Task Fail Recovery".into(),
                owner_group: "core".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order_def = repo
        .create_migration_order(
            &ws_def_created.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-blk-scope".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind def".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_def, _) = repo
        .atomic_handover_epoch(
            &ws_def_created.workspace_id,
            &order_def.order_id,
            Some("n-blk-scope"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let t_def = repo
        .create_work_task(
            &ws_def.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "主执行序列".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    repo.create_task_item(
        &ws_def.workspace_id,
        &t_def.task_id,
        CreateTaskItemRequest {
            item_id: Some("ITM-DEF-MAIN".into()),
            step_index: Some(1),
            depends_on: vec![],
            name: "Primary ACP".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(json!({
                "agent_profile": "agy",
                "session_key": "main",
                "session_mode": "MULTI_TURN",
                "prompt": "init"
            })),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
        },
    )
    .await
    .unwrap();
    let def_tok = ws_def.instance_token.clone().unwrap();
    repo.report_workspace_status(
        &ws_def.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_def.current_epoch,
            instance_token: def_tok,
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(t_def.task_id.clone()),
            active_item_id: Some("ITM-DEF-MAIN".into()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(20),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: Some("acp failed".into()),
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let (_, reused_item, reused_idle) = repo
        .ensure_session_turn_item(
            &ws_def.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "retry on main",
        )
        .await
        .unwrap();
    assert!(!reused_idle);
    assert_eq!(reused_item.item_id, "ITM-DEF-MAIN");
    assert_eq!(reused_item.status, TaskItemStatus::Ready);
    let ws_reused = repo.get_workspace(&ws_def.workspace_id).await.unwrap();
    assert!(ws_reused.last_error.is_none());
}

#[tokio::test]
async fn heartbeat_heals_phantom_active_when_no_running_items() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-phantom".into()),
        name: "Phantom Heal Node".into(),
        endpoint: "http://127.0.0.1:9200".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();

    let (ws_created, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PHANTOM".into()),
                name: "Phantom Active".into(),
                owner_group: "core".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws_created.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-phantom".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind phantom".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws_created.workspace_id,
            &order.order_id,
            Some("n-phantom"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let t_seq = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Seq".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    repo.create_task_item(
        &ws.workspace_id,
        &t_seq.task_id,
        CreateTaskItemRequest {
            item_id: Some("ITM-MANUAL".into()),
            step_index: Some(1),
            depends_on: vec![],
            name: "Manual Only Item".into(),
            exec_type: "PROCESS".into(),
            driver_mode: ExecutionDriverMode::PtyConsole,
            driver_config: Some(json!({ "auto_dispatch": false })),
            exec_command: "echo manual".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
        },
    )
    .await
    .unwrap();

    // Manually starting an IDLE workspace with only auto_dispatch=false leaves it Active in apply_workspace_action
    let active_ws = repo
        .apply_workspace_action(&ws.workspace_id, WorkspaceAction::Start, None, None)
        .await
        .unwrap();
    assert_eq!(active_ws.status, WorkspaceStatus::Active);

    // Heartbeat reporting Idle + has_active_execution=false must heal phantom ACTIVE -> IDLE
    repo.record_heartbeat(
        "n-phantom",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: active_ws.current_epoch,
                instance_token: active_ws.instance_token.clone().unwrap(),
                status: WorkspaceStatus::Idle,
                active_item_id: None,
                local_context_revision: 1,
                local_head_sha: None,
                has_active_execution: false,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();

    let healed = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(healed.status, WorkspaceStatus::Idle);
}

#[tokio::test]
async fn delayed_runtime_reports_cannot_revive_paused_item_and_proposals_enforce_guards() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-pause-fence".into()),
        name: "Pause Fence Node".into(),
        endpoint: "http://127.0.0.1:9211".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();

    let (ws_created, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PAUSE-FENCE".into()),
                name: "Pause Fence".into(),
                owner_group: "qa".into(),
                common_goal: "test delayed report fencing and proposal guards".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: true,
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws_created.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-pause-fence".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_active, _) = repo
        .atomic_handover_epoch(
            &ws_created.workspace_id,
            &order.order_id,
            Some("n-pause-fence"),
            WorkspaceStatus::Active,
        )
        .await
        .unwrap();
    let tok = ws_active.instance_token.clone().unwrap();

    let t = repo
        .create_work_task(
            &ws_active.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "PTY Switch Task".into(),
                goal_description: "pause fence".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item = repo
        .create_task_item(
            &ws_active.workspace_id,
            &t.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-PTY-1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "Interactive PTY".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({ "on_demand_pty": true })),
                exec_command: "bash -i".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    repo.report_workspace_status(
        &ws_active.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_active.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(t.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let paused_item = repo
        .apply_task_item_action(&item.item_id, TaskItemAction::Pause, Some("switch to ACP"))
        .await
        .unwrap();
    assert_eq!(paused_item.status, TaskItemStatus::Paused);
    let ws_after_pause = repo.get_workspace(&ws_active.workspace_id).await.unwrap();
    assert_eq!(ws_after_pause.status, WorkspaceStatus::Idle);
    assert_eq!(ws_after_pause.active_item_id, None);

    let dummy_proposal = ProposedTaskItem {
        proposal_key: "verify-step".into(),
        target_task_id: None,
        name: "Post Verify".into(),
        exec_command: "echo ok".into(),
        driver_mode: ExecutionDriverMode::PtyConsole,
        driver_config: None,
        depends_on: vec![],
        reason: "verify".into(),
        resumable: false,
        cross_platform: true,
    };
    let paused_interaction = PendingInteraction {
        interaction_id: "INT-STALE-PAUSE".into(),
        workspace_id: ws_active.workspace_id.clone(),
        task_id: t.task_id.clone(),
        item_id: item.item_id.clone(),
        prompt_message: "stale prompt".into(),
        prompt_kind: InteractionPromptKind::ApproveProposedItems {
            proposed_items: vec![dummy_proposal.clone()],
        },
        timeout_policy: InteractionTimeoutPolicy::KeepWaiting,
        requested_at: "2026-12-14T12:00:00Z".into(),
        deadline_at: None,
    };

    // 1. Delayed Running report
    let (ws_1, applied_1) = repo
        .report_workspace_status_checked(
            &ws_active.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_active.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Active),
                active_task_id: Some(t.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::Running),
                item_progress_pct: Some(15),
                pending_interaction: None,
                clear_pending_interaction: false,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 1,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert!(!applied_1);
    assert_eq!(ws_1.status, WorkspaceStatus::Idle);
    assert_eq!(ws_1.active_item_id, None);
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Paused
    );

    // 2. Delayed AwaitingInput report
    let (ws_2, applied_2) = repo
        .report_workspace_status_checked(
            &ws_active.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_active.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::AwaitingInput),
                active_task_id: Some(t.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: Some(TaskItemStatus::AwaitingInput),
                item_progress_pct: Some(20),
                pending_interaction: Some(paused_interaction.clone()),
                clear_pending_interaction: false,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 2,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert!(!applied_2);
    assert_eq!(ws_2.status, WorkspaceStatus::Idle);
    assert_eq!(ws_2.active_item_id, None);
    assert!(ws_2.pending_interaction.is_none());
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Paused
    );

    // 3. Delayed progress-only report (item_status: None, item_progress_pct: Some(50))
    let (ws_3, applied_3) = repo
        .report_workspace_status_checked(
            &ws_active.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_active.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Active),
                active_task_id: Some(t.task_id.clone()),
                active_item_id: Some(item.item_id.clone()),
                item_status: None,
                item_progress_pct: Some(50),
                pending_interaction: None,
                clear_pending_interaction: false,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 3,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert!(!applied_3);
    assert_eq!(ws_3.status, WorkspaceStatus::Idle);
    assert_eq!(ws_3.active_item_id, None);
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Paused
    );

    // Delayed submit_proposals against the paused item must return Conflict
    let paused_prop_err = repo
        .submit_proposals(
            &ws_active.workspace_id,
            ws_active.current_epoch,
            &tok,
            &paused_interaction,
        )
        .await
        .unwrap_err();
    assert!(matches!(paused_prop_err, TaskFlowError::Conflict(_)));

    // Verify accept_proposed_items_idempotent + lookup_proposed_items_idempotency
    let item2 = repo
        .create_task_item(
            &ws_active.workspace_id,
            &t.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-IPC-2".into()),
                step_index: Some(2),
                depends_on: vec![],
                name: "Active IPC".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::StructuredIpc,
                driver_config: None,
                exec_command: "python3 worker.py".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws_active.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_active.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(t.task_id.clone()),
            active_item_id: Some(item2.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(0),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 4,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let live_interaction = PendingInteraction {
        interaction_id: "INT-LIVE-PROP".into(),
        workspace_id: ws_active.workspace_id.clone(),
        task_id: t.task_id.clone(),
        item_id: item2.item_id.clone(),
        prompt_message: "Approve follow-up".into(),
        prompt_kind: InteractionPromptKind::ApproveProposedItems {
            proposed_items: vec![dummy_proposal.clone()],
        },
        timeout_policy: InteractionTimeoutPolicy::KeepWaiting,
        requested_at: "2026-12-14T12:00:05Z".into(),
        deadline_at: None,
    };
    let ws_await = repo
        .submit_proposals(
            &ws_active.workspace_id,
            ws_active.current_epoch,
            &tok,
            &live_interaction,
        )
        .await
        .unwrap();
    assert_eq!(ws_await.status, WorkspaceStatus::AwaitingInput);

    let (created, deduplicated) = repo
        .accept_proposed_items_idempotent(
            &ws_active.workspace_id,
            &t.task_id,
            Some("prop-key-1"),
            &[dummy_proposal],
            &["verify-step".to_string()],
        )
        .await
        .unwrap();
    assert!(!deduplicated);
    assert_eq!(created.len(), 1);
    let expected_ids: Vec<String> = created.into_iter().map(|i| i.item_id).collect();
    assert_eq!(
        repo.lookup_proposed_items_idempotency(&ws_active.workspace_id, "prop-key-1")
            .await
            .unwrap(),
        Some(expected_ids)
    );
    assert_eq!(
        repo.lookup_proposed_items_idempotency(&ws_active.workspace_id, "unknown-key")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn upsert_node_trims_node_id_name_and_endpoint() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let view = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("  sim-node-1  ".into()),
            name: "  Sim Node One  ".into(),
            endpoint: "  sim://sim-node-1  ".into(),
            zone: "AZ-Test".into(),
            capability_tags: vec!["Process".into()],
            max_slots: 2,
            disk_total_mb: 1000,
            disk_used_mb: 10,
            host_info: None,
        })
        .await
        .unwrap();
    assert_eq!(view.node.node_id, "sim-node-1");
    assert_eq!(view.node.name, "Sim Node One");
    assert_eq!(view.node.endpoint, "sim://sim-node-1");
    assert_eq!(
        view.connection_mode,
        taskflow_proto::NodeConnectionMode::Sim
    );
}

#[tokio::test]
async fn ensure_session_turn_item_with_context_persists_system_context_and_turn_id_atomically() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-ctx".into()),
        name: "NodeCtx".into(),
        endpoint: "tunnel://node-ctx".into(),
        zone: "default".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 2,
        disk_total_mb: 1000,
        disk_used_mb: 10,
        host_info: None,
    })
    .await
    .unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-CTX-ATOMIC".into()),
                name: "AtomicTurnCtx".into(),
                owner_group: "ops".into(),
                common_goal: "test atomic turn context".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-ctx".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-ctx"),
            WorkspaceStatus::Idle,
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

    let (_task1, item1, reused_idle1) = repo
        .ensure_session_turn_item_with_context(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "turn 1",
            None,
            None,
            &[],
            Some("ctx-1"),
            Some("trv_1"),
        )
        .await
        .unwrap();
    assert!(!reused_idle1);
    assert_eq!(item1.status, TaskItemStatus::Ready);
    let cfg1 = item1.acp_driver_config().unwrap();
    assert_eq!(cfg1.system_context.as_deref(), Some("ctx-1"));
    assert_eq!(cfg1.turn_id.as_deref(), Some("trv_1"));

    // Re-calling while still Ready updates the pending_ready_match item in-place atomically.
    let (_task2, item2, reused_idle2) = repo
        .ensure_session_turn_item_with_context(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "turn 2",
            None,
            None,
            &[],
            Some("ctx-2"),
            Some("trv_2"),
        )
        .await
        .unwrap();
    assert!(!reused_idle2);
    assert_eq!(item2.item_id, item1.item_id);
    assert_eq!(item2.status, TaskItemStatus::Ready);
    let cfg2 = item2.acp_driver_config().unwrap();
    assert_eq!(cfg2.system_context.as_deref(), Some("ctx-2"));
    assert_eq!(cfg2.turn_id.as_deref(), Some("trv_2"));

    // Simulate background AutoScheduler transitioning the Ready item to Running immediately.
    assert!(
        repo.mark_item_dispatched_running(&ws.workspace_id, &item2.item_id, ws.current_epoch)
            .await
            .unwrap()
    );
    let dispatched = repo.get_task_item(&item2.item_id).await.unwrap();
    assert_eq!(dispatched.status, TaskItemStatus::Running);
    let cfg_dispatched = dispatched.acp_driver_config().unwrap();
    assert_eq!(cfg_dispatched.system_context.as_deref(), Some("ctx-2"));
    assert_eq!(cfg_dispatched.turn_id.as_deref(), Some("trv_2"));
}

#[tokio::test]
async fn workspace_queued_turns_fifo_promote_idempotency_dispatching_guard_and_recovery() {
    use taskflow_proto::WorkspaceQueuedTurnStatus;
    use taskflow_storage::{EnqueueWorkspaceQueuedTurnInput, MAX_QUEUED_TURNS_PER_WORKSPACE};

    let tmp_dir = TempDirGuard::new("taskflow-queued-turns-unit");
    let db_path = tmp_dir.path().join("queued_turns.db");
    let db_url = format!(
        "sqlite://{}?mode=rwc",
        db_path.to_string_lossy().replace('\\', "/")
    );
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-QTURN-UNIT".into()),
                name: "Queued Turns Storage Test".into(),
                owner_group: "qa".into(),
                common_goal: "verify persisted queue".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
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
                governance_bindings: vec![],
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let make_input =
        |prompt: &str, idem: Option<&str>, urgent: bool| EnqueueWorkspaceQueuedTurnInput {
            session_key: "main".to_string(),
            agent_profile: "agy".to_string(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: prompt.to_string(),
            model: None,
            thought_level: None,
            target_node_id: None,
            attachments: Vec::new(),
            idempotency_key: idem.map(str::to_string),
            urgent,
        };

    let (q1, ins1) = repo
        .enqueue_workspace_queued_turn(&ws.workspace_id, make_input("first", Some("k1"), false))
        .await
        .unwrap();
    assert!(ins1);
    let (q1_dup, ins1_dup) = repo
        .enqueue_workspace_queued_turn(&ws.workspace_id, make_input("first-dup", Some("k1"), false))
        .await
        .unwrap();
    assert!(!ins1_dup);
    assert_eq!(q1_dup.queue_id, q1.queue_id);
    assert_eq!(q1_dup.prompt, "first");

    let (q2, _) = repo
        .enqueue_workspace_queued_turn(&ws.workspace_id, make_input("second", Some("k2"), false))
        .await
        .unwrap();
    let (q3, _) = repo
        .enqueue_workspace_queued_turn(
            &ws.workspace_id,
            make_input("third-urgent", Some("k3"), true),
        )
        .await
        .unwrap();

    // Order should be urgent first: [q3, q1, q2]
    let listed = repo
        .list_workspace_queued_turns(&ws.workspace_id)
        .await
        .unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|q| q.queue_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            q3.queue_id.as_str(),
            q1.queue_id.as_str(),
            q2.queue_id.as_str()
        ]
    );

    // Promote q2 -> moves ahead of q3: [q2, q3, q1]
    let q2_promoted = repo
        .promote_workspace_queued_turn(&ws.workspace_id, &q2.queue_id)
        .await
        .unwrap();
    assert!(q2_promoted.urgent);
    let listed = repo
        .list_workspace_queued_turns(&ws.workspace_id)
        .await
        .unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|q| q.queue_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            q2.queue_id.as_str(),
            q3.queue_id.as_str(),
            q1.queue_id.as_str()
        ]
    );

    // Claim q2 -> becomes DISPATCHING; delete and promote are rejected with 409 Conflict
    let claimed = repo
        .claim_next_workspace_queued_turn(&ws.workspace_id, true)
        .await
        .unwrap()
        .expect("q2 should be claimed as urgent");
    assert_eq!(claimed.queue_id, q2.queue_id);
    assert_eq!(claimed.status, WorkspaceQueuedTurnStatus::Dispatching);
    assert!(matches!(
        repo.delete_workspace_queued_turn(&ws.workspace_id, &q2.queue_id)
            .await,
        Err(TaskFlowError::Conflict(_))
    ));
    assert!(matches!(
        repo.promote_workspace_queued_turn(&ws.workspace_id, &q2.queue_id)
            .await,
        Err(TaskFlowError::Conflict(_))
    ));

    // Release q2 with last_error -> reverts to QUEUED
    assert!(
        repo.release_workspace_queued_turn(&q2.queue_id, Some("transient 409"))
            .await
            .unwrap()
    );
    assert!(
        !repo
            .release_workspace_queued_turn(&q2.queue_id, Some("duplicate release"))
            .await
            .unwrap()
    );
    let listed = repo
        .list_workspace_queued_turns(&ws.workspace_id)
        .await
        .unwrap();
    let q2_released = listed.iter().find(|q| q.queue_id == q2.queue_id).unwrap();
    assert_eq!(q2_released.status, WorkspaceQueuedTurnStatus::Queued);
    assert_eq!(q2_released.last_error.as_deref(), Some("transient 409"));
    // Releasing with last_error = None preserves existing last_error (COALESCE semantics)
    let claimed_preserve = repo
        .claim_next_workspace_queued_turn(&ws.workspace_id, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed_preserve.queue_id, q2.queue_id);
    assert!(
        repo.release_workspace_queued_turn(&q2.queue_id, None)
            .await
            .unwrap()
    );
    let listed_preserve = repo
        .list_workspace_queued_turns(&ws.workspace_id)
        .await
        .unwrap();
    assert_eq!(
        listed_preserve
            .iter()
            .find(|q| q.queue_id == q2.queue_id)
            .unwrap()
            .last_error
            .as_deref(),
        Some("transient 409")
    );

    // Claim q2 again, close repo and reopen via TaskFlowRepo::connect ->
    // connect() must NOT silently mutate DISPATCHING; explicit startup recovery recovers it.
    let claimed2 = repo
        .claim_next_workspace_queued_turn(&ws.workspace_id, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed2.queue_id, q2.queue_id);
    drop(repo);

    let repo_reopened = TaskFlowRepo::connect(&db_url).await.unwrap();
    let still_disp = repo_reopened
        .list_workspace_queued_turns(&ws.workspace_id)
        .await
        .unwrap();
    assert_eq!(
        still_disp
            .iter()
            .find(|q| q.queue_id == q2.queue_id)
            .unwrap()
            .status,
        WorkspaceQueuedTurnStatus::Dispatching
    );
    assert_eq!(
        repo_reopened
            .recover_dispatching_workspace_queued_turns()
            .await
            .unwrap(),
        1
    );
    let recovered = repo_reopened
        .list_workspace_queued_turns(&ws.workspace_id)
        .await
        .unwrap();
    assert_eq!(
        recovered
            .iter()
            .find(|q| q.queue_id == q2.queue_id)
            .unwrap()
            .status,
        WorkspaceQueuedTurnStatus::Queued
    );

    // Delete q1 explicitly; complete_workspace_queued_turn ignores QUEUED rows (false) and only deletes DISPATCHING (true)
    let deleted = repo_reopened
        .delete_workspace_queued_turn(&ws.workspace_id, &q1.queue_id)
        .await
        .unwrap();
    assert_eq!(deleted.queue_id, q1.queue_id);
    assert!(
        !repo_reopened
            .complete_workspace_queued_turn(&q2.queue_id)
            .await
            .unwrap()
    );
    let claimed_q2 = repo_reopened
        .claim_next_workspace_queued_turn(&ws.workspace_id, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed_q2.queue_id, q2.queue_id);
    assert!(
        repo_reopened
            .complete_workspace_queued_turn(&q2.queue_id)
            .await
            .unwrap()
    );

    // Fill up to MAX_QUEUED_TURNS_PER_WORKSPACE (q3 is already 1) and check cap error
    for i in 1..MAX_QUEUED_TURNS_PER_WORKSPACE {
        repo_reopened
            .enqueue_workspace_queued_turn(
                &ws.workspace_id,
                make_input(&format!("fill-{i}"), None, false),
            )
            .await
            .unwrap();
    }
    assert!(matches!(
        repo_reopened
            .enqueue_workspace_queued_turn(&ws.workspace_id, make_input("overflow", None, false))
            .await,
        Err(TaskFlowError::Conflict(_))
    ));

    // Delete workspace cascades queued turns cleanly
    repo_reopened
        .delete_workspace(&ws.workspace_id)
        .await
        .unwrap();
    assert!(
        repo_reopened
            .list_workspace_queued_turns(&ws.workspace_id)
            .await
            .unwrap()
            .is_empty()
    );
    drop(repo_reopened);
}

#[tokio::test]
async fn queued_turns_hardening_covers_p0_p1_p2_invariants() {
    let tmp_dir = TempDirGuard::new("taskflow_queued_turns_hardening");
    let db_path = tmp_dir.path().join("hardening.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));

    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-1".into()),
        name: "Node 1".into(),
        endpoint: "sim://node-1".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into(), "acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: None,
    })
    .await
    .unwrap();
    repo.record_heartbeat(
        "node-1",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: Vec::new(),
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    let ws = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "Queued Hardening".into(),
                owner_group: "qa".into(),
                common_goal: "verify queue invariants".into(),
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
                assigned_node_id: Some("node-1".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                governance_bindings: vec![],
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap()
        .0;
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();
    sqlx::query(
        "UPDATE workspaces SET current_epoch = 1, instance_token = 'tok-1', assigned_node_id = 'node-1', status = 'IDLE' WHERE workspace_id = ?",
    )
    .bind(&ws.workspace_id)
    .execute(&pool)
    .await
    .unwrap();

    let make_input =
        |prompt: &str, idem: Option<&str>, urgent: bool| EnqueueWorkspaceQueuedTurnInput {
            session_key: "main".to_string(),
            agent_profile: "agy".to_string(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: prompt.to_string(),
            model: None,
            thought_level: None,
            target_node_id: None,
            attachments: Vec::new(),
            idempotency_key: idem.map(str::to_string),
            urgent,
        };

    // P2-3 / P2-5: prompt, idempotency_key, and attachment bounds rejected
    let huge_prompt = "x".repeat(MAX_QUEUED_TURN_PROMPT_BYTES + 1);
    assert!(matches!(
        repo.enqueue_workspace_queued_turn(&ws.workspace_id, make_input(&huge_prompt, None, false))
            .await,
        Err(TaskFlowError::InvalidRequest(_))
    ));
    let long_idem = "k".repeat(MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES + 1);
    assert!(matches!(
        repo.enqueue_workspace_queued_turn(
            &ws.workspace_id,
            make_input("ok", Some(&long_idem), false),
        )
        .await,
        Err(TaskFlowError::InvalidRequest(_))
    ));
    assert!(matches!(
        repo.enqueue_workspace_queued_turn(
            &ws.workspace_id,
            EnqueueWorkspaceQueuedTurnInput {
                attachments: vec![TurnAttachmentRef {
                    attachment_id: "att-bad".into(),
                    rel_path: "chat-attachments/../escape.png".into(),
                    filename: "escape.png".into(),
                    mime_type: "image/png".into(),
                    size_bytes: 10,
                    sha256: sha256_hex('a'),
                }],
                ..make_input("bad att", None, false)
            },
        )
        .await,
        Err(TaskFlowError::InvalidRequest(_))
    ));

    // Enqueue q1 & q2
    let (q1, _) = repo
        .enqueue_workspace_queued_turn(&ws.workspace_id, make_input("turn-a", Some("k-a"), false))
        .await
        .unwrap();
    let (q2, _) = repo
        .enqueue_workspace_queued_turn(&ws.workspace_id, make_input("turn-b", Some("k-b"), false))
        .await
        .unwrap();

    // P1-1: Claiming q1 puts it in DISPATCHING; second claim returns Ok(None) while DISPATCHING exists
    let claimed1 = repo
        .claim_next_workspace_queued_turn(&ws.workspace_id, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed1.queue_id, q1.queue_id);
    assert!(
        repo.claim_next_workspace_queued_turn(&ws.workspace_id, false)
            .await
            .unwrap()
            .is_none()
    );

    // P1-1 partial unique index rejects manual second DISPATCHING row
    let dup_disp =
        sqlx::query("UPDATE workspace_queued_turns SET status = 'DISPATCHING' WHERE queue_id = ?")
            .bind(&q2.queue_id)
            .execute(&pool)
            .await;
    assert!(
        dup_disp.is_err(),
        "partial unique index must forbid 2 concurrent DISPATCHING rows"
    );

    // P1-4: recover_stale_dispatching_workspace_queued_turns respects cutoff
    assert_eq!(
        repo.recover_stale_dispatching_workspace_queued_turns(120)
            .await
            .unwrap(),
        0
    );
    sqlx::query(
        "UPDATE workspace_queued_turns SET updated_at = '2020-01-01T00:00:00Z' WHERE queue_id = ?",
    )
    .bind(&q1.queue_id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        repo.recover_stale_dispatching_workspace_queued_turns(120)
            .await
            .unwrap(),
        1
    );

    // P1-2: promote nonexistent queue_id returns NotFound; promoting DISPATCHING row returns Conflict
    assert!(matches!(
        repo.promote_workspace_queued_turn(&ws.workspace_id, "QTN-MISSING")
            .await,
        Err(TaskFlowError::NotFound(_))
    ));

    // P1-8: claim -> fail_workspace_queued_turn -> excluded from has_workspace_queued_turns -> promote/delete FAILED works
    repo.claim_next_workspace_queued_turn(&ws.workspace_id, false)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        repo.promote_workspace_queued_turn(&ws.workspace_id, &q1.queue_id)
            .await,
        Err(TaskFlowError::Conflict(_))
    ));
    assert!(
        repo.fail_workspace_queued_turn(&q1.queue_id, "400 invalid model")
            .await
            .unwrap()
    );
    repo.delete_workspace_queued_turn(&ws.workspace_id, &q2.queue_id)
        .await
        .unwrap();
    assert!(
        !repo
            .has_workspace_queued_turns(&ws.workspace_id, false, true)
            .await
            .unwrap(),
        "FAILED poison row must not block queue-empty checks"
    );
    let resurrected = repo
        .promote_workspace_queued_turn(&ws.workspace_id, &q1.queue_id)
        .await
        .unwrap();
    assert_eq!(resurrected.status, WorkspaceQueuedTurnStatus::Queued);
    assert!(resurrected.urgent);
    assert!(resurrected.last_error.is_none());

    // P0-4: Completing last TaskItem must keep workspace IDLE (not COMPLETED) when a QUEUED turn remains
    let pty_task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "SingleTurn Task".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let pty_item = repo
        .create_task_item(
            &ws.workspace_id,
            &pty_task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                depends_on: Vec::new(),
                name: "PTY".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({})),
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.mark_item_dispatched_running(&ws.workspace_id, &pty_item.item_id, 1)
        .await
        .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 2,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(pty_task.task_id.clone()),
            trigger_item_id: Some(pty_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let after_pty = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(
        after_pty.status,
        WorkspaceStatus::Idle,
        "workspace must stay IDLE (not COMPLETED) while queued turn exists"
    );
    repo.apply_workspace_action(&ws.workspace_id, WorkspaceAction::Pause, None, None)
        .await
        .unwrap();
    repo.apply_workspace_action(&ws.workspace_id, WorkspaceAction::Resume, None, None)
        .await
        .unwrap();
    let after_resume = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_ne!(after_resume.status, WorkspaceStatus::Completed);

    // P2-1 & P1-7: prepare ACP item -> rollback_queued_turn_item_prep cleans empty ACP task; restore_session_idle_item_after_failed_turn restores SESSION_IDLE
    let (acp_task, acp_item, reused1, created1, prev1) = repo
        .ensure_session_turn_item_for_queued_turn(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "first prompt",
            None,
            None,
            &[],
            None,
            None,
        )
        .await
        .unwrap();
    assert!(!reused1 && created1);
    repo.rollback_queued_turn_item_prep(&ws.workspace_id, &acp_item.item_id, true, prev1)
        .await
        .unwrap();
    let tasks_after_rb = repo.list_work_tasks(&ws.workspace_id).await.unwrap();
    assert!(
        !tasks_after_rb.iter().any(|t| t.task_id == acp_task.task_id),
        "empty 'ACP 常会话任务' must be deleted on rollback"
    );

    // Re-create & move item to SESSION_IDLE -> Pause -> Resume -> restore_session_idle_item_after_failed_turn
    let (_t2, it2, _, _, _) = repo
        .ensure_session_turn_item_for_queued_turn(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "orig prompt",
            None,
            None,
            &[],
            None,
            None,
        )
        .await
        .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 3,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(it2.task_id.clone()),
            trigger_item_id: Some(it2.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: Vec::new(),
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: Vec::new(),
            runtime_seq: 2,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let prev_cfg = it2.driver_config.clone();
    repo.apply_task_item_action(&it2.item_id, TaskItemAction::Pause, None)
        .await
        .unwrap();
    let resumed_it = repo
        .apply_task_item_action(&it2.item_id, TaskItemAction::Resume, None)
        .await
        .unwrap();
    assert_eq!(resumed_it.status, TaskItemStatus::Ready);
    repo.restore_session_idle_item_after_failed_turn(
        &ws.workspace_id,
        &it2.item_id,
        prev_cfg,
        "orig prompt".into(),
    )
    .await
    .unwrap();
    let restored_it = repo.get_task_item(&it2.item_id).await.unwrap();
    assert_eq!(restored_it.status, TaskItemStatus::SessionIdle);
    assert_eq!(restored_it.exec_command, "orig prompt");

    // P1-2: corrupt row status fails closed instead of silently defaulting
    sqlx::query("UPDATE workspace_queued_turns SET status = 'CORRUPT_STATUS' WHERE queue_id = ?")
        .bind(&q1.queue_id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        repo.list_workspace_queued_turns(&ws.workspace_id).await,
        Err(TaskFlowError::Internal(_))
    ));
    sqlx::query("UPDATE workspace_queued_turns SET status = 'FAILED' WHERE queue_id = ?")
        .bind(&q1.queue_id)
        .execute(&pool)
        .await
        .unwrap();
    let del_failed = repo
        .delete_workspace_queued_turn(&ws.workspace_id, &q1.queue_id)
        .await
        .unwrap();
    assert_eq!(del_failed.status, WorkspaceQueuedTurnStatus::Failed);

    // Mid-turn append exact claim by queue_id + single DISPATCHING guard + clean release
    let (ca, _) = repo
        .enqueue_workspace_queued_turn(
            &ws.workspace_id,
            make_input("claim-first", Some("k-claim-1"), false),
        )
        .await
        .unwrap();
    let (cb, _) = repo
        .enqueue_workspace_queued_turn(
            &ws.workspace_id,
            make_input("claim-second", Some("k-claim-2"), true),
        )
        .await
        .unwrap();
    assert!(
        !repo
            .has_dispatching_workspace_queued_turn(&ws.workspace_id)
            .await
            .unwrap()
    );
    assert!(
        repo.claim_workspace_queued_turn_by_id(&ws.workspace_id, "QTN-MISSING")
            .await
            .unwrap()
            .is_none(),
        "claim_workspace_queued_turn_by_id must return None for missing queue_id"
    );
    assert!(
        repo.claim_workspace_queued_turn_by_id(&ws.workspace_id, &q1.queue_id)
            .await
            .unwrap()
            .is_none(),
        "claim_workspace_queued_turn_by_id must return None for non-QUEUED row"
    );
    let claimed_exact = repo
        .claim_workspace_queued_turn_by_id(&ws.workspace_id, &ca.queue_id)
        .await
        .unwrap()
        .expect("should claim specific QUEUED row by queue_id");
    assert_eq!(claimed_exact.queue_id, ca.queue_id);
    assert_eq!(claimed_exact.status, WorkspaceQueuedTurnStatus::Dispatching);
    assert!(
        repo.has_dispatching_workspace_queued_turn(&ws.workspace_id)
            .await
            .unwrap()
    );
    assert!(
        repo.claim_workspace_queued_turn_by_id(&ws.workspace_id, &cb.queue_id)
            .await
            .unwrap()
            .is_none(),
        "must refuse claiming second row while DISPATCHING exists"
    );
    assert!(
        repo.release_workspace_queued_turn(&ca.queue_id, None)
            .await
            .unwrap()
    );
    assert!(
        !repo
            .has_dispatching_workspace_queued_turn(&ws.workspace_id)
            .await
            .unwrap()
    );
    let list_after_rel = repo
        .list_workspace_queued_turns(&ws.workspace_id)
        .await
        .unwrap();
    let ca_after = list_after_rel
        .iter()
        .find(|q| q.queue_id == ca.queue_id)
        .unwrap();
    assert_eq!(ca_after.status, WorkspaceQueuedTurnStatus::Queued);
    assert!(ca_after.last_error.is_none());

    // Promoting FAILED/QUEUED turn inside a COMPLETED workspace must return Conflict
    sqlx::query("UPDATE workspaces SET status = 'COMPLETED' WHERE workspace_id = ?")
        .bind(&ws.workspace_id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        repo.promote_workspace_queued_turn(&ws.workspace_id, &ca.queue_id)
            .await,
        Err(TaskFlowError::Conflict(_))
    ));

    drop(pool);
    drop(repo);
}

#[tokio::test]
async fn v210_storage_manifest_pending_proposals_and_turn_changed_files() {
    use taskflow_proto::{
        ContextAutoRefreshPolicy, FeatureContextEntry, PendingFeatureProposal,
        WorkspaceContextManifest,
    };

    let base_entry = FeatureContextEntry {
        feature_key: "existing-feat".into(),
        match_keywords: vec!["existing".into()],
        spec_files: vec!["docs/existing.md".into()],
        test_commands: vec![],
        weight: 85,
        locked: false,
        repo_ids: vec![],
        path_prefixes: vec!["src/existing/".into()],
    };
    let valid_prop = PendingFeatureProposal {
        entry: FeatureContextEntry {
            feature_key: "new-telemetry".into(),
            match_keywords: vec!["telemetry".into()],
            spec_files: vec!["artifacts/design_telemetry.md".into()],
            test_commands: vec!["cargo test telemetry".into()],
            weight: 78,
            locked: false,
            repo_ids: vec![],
            path_prefixes: vec!["crates/telemetry/".into()],
        },
        reason: "matched 0 existing features".into(),
        source_turn_id: Some("TRN-1".into()),
        evidence_paths: vec!["crates\\telemetry\\src\\lib.rs".into()],
        proposed_at: "2026-12-16T00:00:00Z".into(),
    };
    let ok_manifest = WorkspaceContextManifest {
        feature_context_map: vec![base_entry.clone()],
        auto_refresh_policy: ContextAutoRefreshPolicy::HybridLlm,
        pending_feature_proposals: vec![valid_prop.clone()],
        ..Default::default()
    };
    taskflow_storage::validate_context_manifest(&ok_manifest).unwrap();

    // >6 pending proposals rejected
    let too_many = WorkspaceContextManifest {
        pending_feature_proposals: (0..7)
            .map(|i| PendingFeatureProposal {
                entry: FeatureContextEntry {
                    feature_key: format!("prop-{i}"),
                    ..Default::default()
                },
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    assert!(matches!(
        taskflow_storage::validate_context_manifest(&too_many),
        Err(TaskFlowError::InvalidRequest(_))
    ));

    // Colliding feature_key between active and pending proposal rejected
    let colliding = WorkspaceContextManifest {
        feature_context_map: vec![base_entry],
        pending_feature_proposals: vec![PendingFeatureProposal {
            entry: FeatureContextEntry {
                feature_key: "Existing-Feat".into(),
                ..Default::default()
            },
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(matches!(
        taskflow_storage::validate_context_manifest(&colliding),
        Err(TaskFlowError::InvalidRequest(_))
    ));

    // Unsafe evidence_path rejected
    let bad_ev = WorkspaceContextManifest {
        pending_feature_proposals: vec![PendingFeatureProposal {
            evidence_paths: vec!["../secret.txt".into()],
            ..valid_prop.clone()
        }],
        ..Default::default()
    };
    assert!(matches!(
        taskflow_storage::validate_context_manifest(&bad_ev),
        Err(TaskFlowError::InvalidRequest(_))
    ));

    // Invalid proposed_at rejected (including whitespace/control-only strings)
    let bad_ts = WorkspaceContextManifest {
        pending_feature_proposals: vec![PendingFeatureProposal {
            proposed_at: "not-rfc3339".into(),
            ..valid_prop.clone()
        }],
        ..Default::default()
    };
    assert!(matches!(
        taskflow_storage::validate_context_manifest(&bad_ts),
        Err(TaskFlowError::InvalidRequest(_))
    ));
    let ctrl_only_ts = WorkspaceContextManifest {
        pending_feature_proposals: vec![PendingFeatureProposal {
            proposed_at: "\n\r\t ".into(),
            ..valid_prop.clone()
        }],
        ..Default::default()
    };
    assert!(matches!(
        taskflow_storage::validate_context_manifest(&ctrl_only_ts),
        Err(TaskFlowError::InvalidRequest(_))
    ));

    // Duplicate feature_key within pending_feature_proposals rejected
    let dup_pending = WorkspaceContextManifest {
        pending_feature_proposals: vec![valid_prop.clone(), valid_prop.clone()],
        ..Default::default()
    };
    assert!(matches!(
        taskflow_storage::validate_context_manifest(&dup_pending),
        Err(TaskFlowError::InvalidRequest(_))
    ));

    // Duplicate evidence_paths rejected
    let dup_ev = WorkspaceContextManifest {
        pending_feature_proposals: vec![PendingFeatureProposal {
            evidence_paths: vec!["crates/Foo/".into(), "crates/foo".into()],
            ..valid_prop
        }],
        ..Default::default()
    };
    assert!(matches!(
        taskflow_storage::validate_context_manifest(&dup_ev),
        Err(TaskFlowError::InvalidRequest(_))
    ));

    // commit_authoritative_state: NEVER fabricate structured_outcome when None, and sanitize merged turn_changed_files
    let tmp_dir = TempDirGuard::new("taskflow_v210_turn_changed_files");
    let db_path = tmp_dir.path().join("v210.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-1".into()),
        name: "Node 1".into(),
        endpoint: "tunnel://node-1".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into(), "acp:agy".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: None,
    })
    .await
    .unwrap();
    let ws = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "v210 TurnFiles".into(),
                owner_group: "qa".into(),
                common_goal: "test outcome turn_changed_files".into(),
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
                assigned_node_id: Some("node-1".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                governance_bindings: vec![],
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap()
        .0;
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();
    sqlx::query(
        "UPDATE workspaces SET current_epoch = 1, instance_token = 'tok-1', assigned_node_id = 'node-1', status = 'ACTIVE' WHERE workspace_id = ?",
    )
    .bind(&ws.workspace_id)
    .execute(&pool)
    .await
    .unwrap();
    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: None,
                name: "Outcome Test".into(),
                goal_description: "test".into(),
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
                step_index: None,
                depends_on: Vec::new(),
                name: "Item 1".into(),
                exec_type: "ACP_SESSION".into(),
                exec_command: "do work".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({})),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    // Case 1: structured_outcome is None -> must NOT fabricate Some even when turn_changed_files non-empty
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 1,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec!["src/lib.rs".into()],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let item_none = repo.get_task_item(&item.item_id).await.unwrap();
    assert!(item_none.structured_outcome.is_none());

    // Case 2: structured_outcome is Some(Object) -> merges & sanitizes turn_changed_files
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 2,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('d'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "turn_harvest": {
                    "summary": "done",
                    "goal_alignment": "PASS",
                    "change_kind": "FEATURE"
                }
            })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 2,
            item_status_already_reported: false,
            turn_changed_files: vec![
                "crates\\foo\\src\\lib.rs".into(),
                "../escape.rs".into(),
                ".git/config".into(),
                "src/a.rs".into(),
                "src/a.rs".into(),
            ],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let item_some = repo.get_task_item(&item.item_id).await.unwrap();
    let out_val = item_some.structured_outcome.unwrap();
    assert_eq!(
        out_val.get("turn_changed_files").unwrap(),
        &json!(["crates/foo/src/lib.rs", "src/a.rs"])
    );
    assert_eq!(
        item_some.turn_harvest.as_ref().and_then(|h| h.change_kind),
        Some(taskflow_proto::TurnChangeKind::Feature)
    );

    // Case 3: pre-existing malicious/invalid turn_changed_files scrubbed when req.turn_changed_files is empty,
    // and synthetic session closure preserves turn_harvest_json & carried turn_changed_files
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 3,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('e'),
            context_digest_sha256: sha256_hex('f'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "driver": "ACP_AGENT",
                "turn_harvest": {
                    "summary": "bugfix resolved",
                    "goal_alignment": "PASS",
                    "change_kind": "bug-fix"
                },
                "turn_changed_files": ["../evil.rs", ".taskflow/runtime/secret", "src/KeepMe.rs/", "src/keepme.rs"]
            })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 3,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let item_idle = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(
        item_idle
            .structured_outcome
            .as_ref()
            .and_then(|v| v.get("turn_changed_files")),
        Some(&json!(["src/KeepMe.rs"]))
    );
    assert_eq!(
        item_idle.turn_harvest.as_ref().and_then(|h| h.change_kind),
        Some(taskflow_proto::TurnChangeKind::Bugfix)
    );

    // Non-array/all-invalid existing turn_changed_files must be removed cleanly
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 4,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('1'),
            context_digest_sha256: sha256_hex('2'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "turn_harvest": {
                    "summary": "scrubbed outcome",
                    "goal_alignment": "PASS",
                    "change_kind": "FEATURE"
                },
                "turn_changed_files": ["../bad", ".taskflow/runtime/k"]
            })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 4,
            item_status_already_reported: false,
            turn_changed_files: vec!["/abs/bad".into()],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let item_scrubbed = repo.get_task_item(&item.item_id).await.unwrap();
    assert!(
        item_scrubbed
            .structured_outcome
            .as_ref()
            .and_then(|v| v.get("turn_changed_files"))
            .is_none()
    );

    // Authoritative req.turn_changed_files takes priority up to 128 and synthetic completed_session preserves prior harvest/files
    let mut bulk_req: Vec<String> = (0..130)
        .map(|i| format!("crates/mod_{i}/src/lib.rs"))
        .collect();
    bulk_req.push(".taskflow/runtime/secret".into());
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 5,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('3'),
            context_digest_sha256: sha256_hex('4'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "turn_harvest": {
                    "summary": "preserve me across close",
                    "goal_alignment": "PASS",
                    "change_kind": "FEATURE"
                },
                "turn_changed_files": ["untrusted/should_be_dropped_by_cap.rs"]
            })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 5,
            item_status_already_reported: false,
            turn_changed_files: bulk_req,
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 6,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('5'),
            context_digest_sha256: sha256_hex('6'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({
                "driver": "ACP_AGENT",
                "status": "completed_session",
                "item_id": item.item_id,
                "session_key": "main"
            })),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 6,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let item_closed = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(
        item_closed
            .turn_harvest
            .as_ref()
            .map(|h| h.summary.as_str()),
        Some("preserve me across close")
    );
    let closed_files = item_closed
        .structured_outcome
        .as_ref()
        .and_then(|v| v.get("turn_changed_files"))
        .and_then(|v| v.as_array())
        .unwrap();
    assert_eq!(closed_files.len(), 128);
    assert_eq!(closed_files[0], json!("crates/mod_0/src/lib.rs"));

    // Non-object structured_outcome safely skips merge without error
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 7,
            instance_token: "tok-1".into(),
            git_branch: "master".into(),
            git_commit_sha: sha1_hex('7'),
            context_digest_sha256: sha256_hex('8'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-1".into()),
            commit_reason: CommitReason::PeriodicSafepoint,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: Some(json!("raw-string")),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 7,
            item_status_already_reported: false,
            turn_changed_files: vec!["src/ignored.rs".into()],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    drop(pool);
    drop(repo);
}

#[tokio::test]
async fn v211_update_jobs_rollouts_and_reconcile() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // 1. idx_update_jobs_single_active enforces at most one active job per (role, target_id).
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-upd-1".into()),
        name: "Upd Node 1".into(),
        endpoint: "http://127.0.0.1:19201".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50_000,
        disk_used_mb: 1_000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let job1 = repo
        .create_update_job(&UpdateJob {
            job_id: "UPD-SINGLE-1".into(),
            role: UpdateRole::Agent,
            target_id: "node-upd-1".into(),
            from_version: "0.2.0-rc.70".into(),
            to_version: "0.2.0-rc.71".into(),
            platform: "linux-x86_64".into(),
            hosting_mode: HostingMode::Systemd,
            status: UpdateJobStatus::Downloading,
            package_sha256: sha256_hex('a'),
            restore_admin_status: Some("ONLINE".into()),
            started_at: "2026-12-16T00:00:00Z".into(),
            updated_at: Some("2026-12-16T00:00:00Z".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(job1.job_id, "UPD-SINGLE-1");

    let dup_err = repo
        .create_update_job(&UpdateJob {
            job_id: "UPD-SINGLE-2".into(),
            role: UpdateRole::Agent,
            target_id: "node-upd-1".into(),
            from_version: "0.2.0-rc.70".into(),
            to_version: "0.2.0-rc.71".into(),
            platform: "linux-x86_64".into(),
            hosting_mode: HostingMode::Systemd,
            status: UpdateJobStatus::Pending,
            package_sha256: sha256_hex('a'),
            started_at: "2026-12-16T00:00:05Z".into(),
            updated_at: Some("2026-12-16T00:00:05Z".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(dup_err, TaskFlowError::Conflict(_)));

    // 2. update_job_progress and update_job_status_checked non-resurrection.
    assert!(
        repo.update_job_progress(
            "UPD-SINGLE-1",
            Some(UpdateJobStatus::Staging),
            Some(55),
            Some(550),
            Some(1000),
            None,
        )
        .await
        .unwrap()
    );
    let progressed = repo.get_update_job("UPD-SINGLE-1").await.unwrap();
    assert_eq!(progressed.status, UpdateJobStatus::Staging);
    assert_eq!(progressed.progress_pct, Some(55));
    assert_eq!(progressed.downloaded_bytes, Some(550));
    assert_eq!(progressed.total_bytes, Some(1000));

    assert!(
        repo.update_job_status_checked(
            "UPD-SINGLE-1",
            UpdateJobStatus::Failed,
            None,
            Some("network timeout"),
            true,
        )
        .await
        .unwrap()
    );
    // Terminal job must never be resurrected by late writes or progress ticks.
    assert!(
        !repo
            .update_job_status_checked(
                "UPD-SINGLE-1",
                UpdateJobStatus::Succeeded,
                None,
                None,
                true,
            )
            .await
            .unwrap()
    );
    assert!(
        !repo
            .update_job_progress(
                "UPD-SINGLE-1",
                Some(UpdateJobStatus::Applying),
                Some(90),
                Some(900),
                Some(1000),
                None,
            )
            .await
            .unwrap()
    );

    // Once terminal, a new active job for the same target is allowed.
    let job_after = repo
        .create_update_job(&UpdateJob {
            job_id: "UPD-SINGLE-3".into(),
            role: UpdateRole::Agent,
            target_id: "node-upd-1".into(),
            from_version: "0.2.0-rc.70".into(),
            to_version: "0.2.0-rc.71".into(),
            platform: "linux-x86_64".into(),
            hosting_mode: HostingMode::Systemd,
            status: UpdateJobStatus::Succeeded,
            package_sha256: sha256_hex('a'),
            started_at: "2099-01-01T00:03:00Z".into(),
            updated_at: Some("2099-01-01T00:03:10Z".into()),
            finished_at: Some("2099-01-01T00:03:10Z".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(job_after.status, UpdateJobStatus::Succeeded);
    let latest_terminal = repo.list_latest_terminal_agent_jobs().await.unwrap();
    assert_eq!(
        latest_terminal.get("node-upd-1").map(|j| j.job_id.as_str()),
        Some("UPD-SINGLE-3")
    );

    // 3. get_latest_release_cache uses SemVer ordering (rc.71 > rc.10 > rc.9).
    for (tag, ver) in [
        ("v0.2.0-rc.71", "0.2.0-rc.71"),
        ("v0.2.0-rc.9", "0.2.0-rc.9"),
        ("v0.2.0-rc.10", "0.2.0-rc.10"),
    ] {
        repo.save_release_cache(&ReleaseManifest {
            schema_version: "1.0".into(),
            repo: "muidea/task-flow".into(),
            tag: tag.into(),
            version: ver.into(),
            prerelease: true,
            published_at: "2026-12-16T00:00:00Z".into(),
            notes_url: String::new(),
            notes_summary: String::new(),
            min_compatible_control_version: "0.2.0-rc.70".into(),
            artifacts: BTreeMap::new(),
        })
        .await
        .unwrap();
    }
    let (latest_manifest, _) = repo.get_latest_release_cache().await.unwrap().unwrap();
    assert_eq!(latest_manifest.version, "0.2.0-rc.71");

    // 4. cancel_update_job cancels active job and restores DRAINING -> ONLINE.
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-drain".into()),
        name: "Drain Node".into(),
        endpoint: "http://127.0.0.1:19202".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 50_000,
        disk_used_mb: 1_000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    repo.patch_node(
        "node-drain",
        PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Draining),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-CANCEL-1".into(),
        role: UpdateRole::Agent,
        target_id: "node-drain".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0-rc.71".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Draining,
        package_sha256: sha256_hex('b'),
        restore_admin_status: Some("ONLINE".into()),
        started_at: "2026-12-16T00:05:00Z".into(),
        updated_at: Some("2026-12-16T00:05:00Z".into()),
        ..Default::default()
    })
    .await
    .unwrap();

    let (cancelled_job, restored_to) = repo
        .cancel_update_job("UPD-CANCEL-1", "cancelled by operator")
        .await
        .unwrap();
    assert_eq!(cancelled_job.status, UpdateJobStatus::Cancelled);
    assert_eq!(restored_to.as_deref(), Some("ONLINE"));
    assert_eq!(
        repo.get_node("node-drain").await.unwrap().node.admin_status,
        NodeAdminStatus::Online
    );

    // 5. sweep_stale_update_jobs sweeps expired Restarting & Staging jobs, keeps fresh active job.
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-STALE-RESTART".into(),
        role: UpdateRole::Agent,
        target_id: "node-stale-r".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0-rc.71".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Restarting,
        package_sha256: sha256_hex('c'),
        started_at: "2020-01-01T00:00:00Z".into(),
        updated_at: Some("2020-01-01T00:00:00Z".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-STALE-STAGE".into(),
        role: UpdateRole::Agent,
        target_id: "node-stale-s".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0-rc.71".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Downloading,
        package_sha256: sha256_hex('c'),
        started_at: "2020-01-01T00:00:00Z".into(),
        updated_at: Some("2020-01-01T00:00:00Z".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-FRESH-ACTIVE".into(),
        role: UpdateRole::Agent,
        target_id: "node-fresh".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0-rc.71".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Staged,
        package_sha256: sha256_hex('d'),
        started_at: "2099-01-01T00:00:00Z".into(),
        updated_at: Some("2099-01-01T00:00:00Z".into()),
        ..Default::default()
    })
    .await
    .unwrap();

    let swept = repo
        .sweep_stale_update_jobs(300, 600, &HashSet::new())
        .await
        .unwrap();
    assert_eq!(swept, 2);
    assert_eq!(
        repo.get_update_job("UPD-STALE-RESTART")
            .await
            .unwrap()
            .status,
        UpdateJobStatus::Failed
    );
    assert_eq!(
        repo.get_update_job("UPD-STALE-STAGE").await.unwrap().status,
        UpdateJobStatus::Failed
    );
    assert_eq!(
        repo.get_update_job("UPD-FRESH-ACTIVE")
            .await
            .unwrap()
            .status,
        UpdateJobStatus::Staged
    );

    // Finish fresh job before checking rollout & reconcile.
    repo.update_job_status_checked(
        "UPD-FRESH-ACTIVE",
        UpdateJobStatus::Succeeded,
        None,
        None,
        true,
    )
    .await
    .unwrap();

    // 6. update_rollouts CRUD, list_jobs_by_rollout, refresh_rollout_counters.
    let rollout = UpdateRollout {
        rollout_id: "RLT-1".into(),
        target_version: "0.2.0-rc.71".into(),
        strategy: RolloutStrategy::CanaryThenParallel,
        max_concurrency: 3,
        status: UpdateRolloutStatus::Rolling,
        total_nodes: 2,
        succeeded_nodes: 0,
        failed_nodes: 0,
        skipped_nodes: 0,
        in_progress_nodes: 2,
        platform_summary: BTreeMap::new(),
        skipped: vec![],
        error_detail: None,
        created_at: "2026-12-16T00:10:00Z".into(),
        updated_at: "2026-12-16T00:10:00Z".into(),
        finished_at: None,
    };
    repo.create_update_rollout(&rollout).await.unwrap();
    assert_eq!(
        repo.get_active_update_rollout()
            .await
            .unwrap()
            .map(|r| r.rollout_id),
        Some("RLT-1".into())
    );
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-RLT-1".into(),
        role: UpdateRole::Agent,
        target_id: "node-r1".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0-rc.71".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Succeeded,
        package_sha256: sha256_hex('e'),
        started_at: "2026-12-16T00:10:01Z".into(),
        updated_at: Some("2026-12-16T00:10:10Z".into()),
        finished_at: Some("2026-12-16T00:10:10Z".into()),
        rollout_id: Some("RLT-1".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-RLT-2".into(),
        role: UpdateRole::Agent,
        target_id: "node-r2".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0-rc.71".into(),
        platform: "windows-x86_64".into(),
        hosting_mode: HostingMode::Manual,
        status: UpdateJobStatus::Failed,
        package_sha256: sha256_hex('f'),
        error_detail: Some("connect err".into()),
        started_at: "2026-12-16T00:10:01Z".into(),
        updated_at: Some("2026-12-16T00:10:10Z".into()),
        finished_at: Some("2026-12-16T00:10:10Z".into()),
        rollout_id: Some("RLT-1".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(repo.list_jobs_by_rollout("RLT-1").await.unwrap().len(), 2);
    repo.refresh_rollout_counters("RLT-1").await.unwrap();
    let refreshed = repo.get_update_rollout("RLT-1").await.unwrap();
    assert_eq!(refreshed.succeeded_nodes, 1);
    assert_eq!(refreshed.failed_nodes, 1);
    assert_eq!(refreshed.in_progress_nodes, 0);
    assert_eq!(repo.list_update_rollouts(10).await.unwrap().len(), 1);

    // 7a. reconcile_restarted_control_jobs settles Applying (lost pre-restart) job as FAILED
    // AND settles orphaned active rollout RLT-1 -> PARTIAL_FAILED.
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-CTRL-LOST".into(),
        role: UpdateRole::Control,
        target_id: "control".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0-rc.72".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Applying,
        package_sha256: sha256_hex('9'),
        started_at: "2026-12-16T00:15:00Z".into(),
        updated_at: Some("2026-12-16T00:15:00Z".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let cleaned = repo
        .reconcile_restarted_control_jobs("0.2.0-rc.70", None)
        .await
        .unwrap();
    assert!(cleaned >= 1);
    assert_eq!(
        repo.get_update_job("UPD-CTRL-LOST").await.unwrap().status,
        UpdateJobStatus::Failed
    );
    assert_eq!(
        repo.get_update_rollout("RLT-1").await.unwrap().status,
        UpdateRolloutStatus::PartialFailed
    );

    // 7b. Restarting job returning on from_version settles as ROLLED_BACK.
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-CTRL-RB".into(),
        role: UpdateRole::Control,
        target_id: "control".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0-rc.72".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Restarting,
        package_sha256: sha256_hex('9'),
        started_at: "2026-12-16T00:16:00Z".into(),
        updated_at: Some("2026-12-16T00:16:00Z".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let cleaned_rb = repo
        .reconcile_restarted_control_jobs("0.2.0-rc.70", Some("0.2.0-rc.72"))
        .await
        .unwrap();
    assert_eq!(cleaned_rb, 1);
    assert_eq!(
        repo.get_update_job("UPD-CTRL-RB").await.unwrap().status,
        UpdateJobStatus::RolledBack
    );

    // 8. Prerelease cache isolation, pre-drain DRAINING preservation, active_rollout_ids skip,
    // single-active rollout uniqueness, and non-resurrecting update_update_rollout_checked.
    repo.save_release_cache(&ReleaseManifest {
        schema_version: "1.0".into(),
        repo: "muidea/task-flow".into(),
        tag: "v0.2.0".into(),
        version: "0.2.0".into(),
        prerelease: false,
        published_at: "2026-12-16T00:00:00Z".into(),
        notes_url: String::new(),
        notes_summary: String::new(),
        min_compatible_control_version: "0.2.0-rc.70".into(),
        artifacts: BTreeMap::new(),
    })
    .await
    .unwrap();
    let (stable_only, _) = repo
        .get_latest_release_cache_filtered(false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stable_only.version, "0.2.0");
    let (with_pre, _) = repo
        .get_latest_release_cache_filtered(true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(with_pre.version, "0.2.0"); // 0.2.0 > 0.2.0-rc.71 in SemVer

    repo.save_release_cache(&ReleaseManifest {
        schema_version: "1.0".into(),
        repo: "muidea/task-flow".into(),
        tag: "v0.3.0-rc.1".into(),
        version: "0.3.0-rc.1".into(),
        prerelease: true,
        published_at: "2026-12-16T01:00:00Z".into(),
        notes_url: String::new(),
        notes_summary: String::new(),
        min_compatible_control_version: "0.2.0-rc.70".into(),
        artifacts: BTreeMap::new(),
    })
    .await
    .unwrap();
    assert_eq!(
        repo.get_latest_release_cache_filtered(false)
            .await
            .unwrap()
            .unwrap()
            .0
            .version,
        "0.2.0"
    );
    assert_eq!(
        repo.get_latest_release_cache_filtered(true)
            .await
            .unwrap()
            .unwrap()
            .0
            .version,
        "0.3.0-rc.1"
    );

    // Manually DRAINING node with STAGED pre-drain job or restore_admin_status=None must remain DRAINING on cancel.
    repo.patch_node(
        "node-drain",
        PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Draining),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-MANUAL-DRAIN".into(),
        role: UpdateRole::Agent,
        target_id: "node-drain".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Staged,
        package_sha256: sha256_hex('1'),
        restore_admin_status: None,
        started_at: "2026-12-16T00:20:00Z".into(),
        updated_at: Some("2026-12-16T00:20:00Z".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let (_, restored_manual) = repo
        .cancel_update_job("UPD-MANUAL-DRAIN", "cancelled")
        .await
        .unwrap();
    assert_eq!(restored_manual, None);
    assert_eq!(
        repo.get_node("node-drain").await.unwrap().node.admin_status,
        NodeAdminStatus::Draining
    );

    // Active rollout uniqueness + active_rollout_ids skip + orphaned rollout settlement.
    repo.create_update_rollout(&UpdateRollout {
        rollout_id: "RLT-ACT-1".into(),
        target_version: "0.2.0".into(),
        strategy: RolloutStrategy::CanaryThenParallel,
        max_concurrency: 2,
        status: UpdateRolloutStatus::Rolling,
        total_nodes: 1,
        in_progress_nodes: 1,
        created_at: "2026-12-16T00:30:00Z".into(),
        updated_at: "2026-12-16T00:30:00Z".into(),
        ..Default::default()
    })
    .await
    .unwrap();
    let dup_rollout_err = repo
        .create_update_rollout(&UpdateRollout {
            rollout_id: "RLT-ACT-2".into(),
            target_version: "0.2.0".into(),
            strategy: RolloutStrategy::Parallel,
            max_concurrency: 2,
            status: UpdateRolloutStatus::Pending,
            created_at: "2026-12-16T00:30:01Z".into(),
            updated_at: "2026-12-16T00:30:01Z".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(dup_rollout_err, TaskFlowError::Conflict(_)));

    repo.create_update_job(&UpdateJob {
        job_id: "UPD-QUEUED-OLD".into(),
        role: UpdateRole::Agent,
        target_id: "node-drain".into(),
        from_version: "0.2.0-rc.70".into(),
        to_version: "0.2.0".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Staged,
        package_sha256: sha256_hex('2'),
        rollout_id: Some("RLT-ACT-1".into()),
        started_at: "2020-01-01T00:00:00Z".into(),
        updated_at: Some("2020-01-01T00:00:00Z".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let mut active_set = HashSet::new();
    active_set.insert("RLT-ACT-1".to_string());
    assert_eq!(
        repo.sweep_stale_update_jobs(360, 600, &active_set)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        repo.get_update_job("UPD-QUEUED-OLD").await.unwrap().status,
        UpdateJobStatus::Staged
    );

    // Cancel rollout & verify update_update_rollout_checked refuses resurrection.
    repo.cancel_update_job("UPD-QUEUED-OLD", "rollout cancel")
        .await
        .unwrap();
    let cancelled_rlt = repo
        .update_update_rollout_checked("RLT-ACT-1", UpdateRolloutStatus::Cancelled, Some("op"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled_rlt.status, UpdateRolloutStatus::Cancelled);
    assert!(
        repo.update_update_rollout_checked("RLT-ACT-1", UpdateRolloutStatus::Staging, None)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        repo.get_update_rollout("RLT-ACT-1").await.unwrap().status,
        UpdateRolloutStatus::Cancelled
    );
}

#[tokio::test]
async fn migration_0025_deduplicates_preexisting_active_update_jobs() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::str::FromStr;

    let dir = std::env::temp_dir().join(format!("tf-mig0025-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("pre0025.db");
    let db_url = format!("sqlite://{}", db_path.display());

    // Apply only 0001..0024 manually, insert duplicate active update_jobs, then connect TaskFlowRepo (runs 0025).
    let opts = SqliteConnectOptions::from_str(&db_url)
        .unwrap()
        .create_if_missing(true);
    let raw_pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();
    // Apply only 0001..0024 statements manually, then run 0025 against dirty active data.
    let mut entries: Vec<_> = std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/migrations"))
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.ends_with(".sql") && !n.starts_with("0025_")
        })
        .collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let sql = std::fs::read_to_string(entry.path()).unwrap();
        sqlx::raw_sql(&sql).execute(&raw_pool).await.unwrap();
    }
    sqlx::query(
        "INSERT INTO update_jobs (job_id, role, target_id, from_version, to_version, platform, hosting_mode, status, package_sha256, started_at) VALUES \
         ('UPD-DUP-1', 'AGENT', 'n1', '0.1', '0.2', 'linux-x86_64', 'systemd', 'DOWNLOADING', 'aa', '2026-01-01T00:00:00Z'), \
         ('UPD-DUP-2', 'AGENT', 'n1', '0.1', '0.2', 'linux-x86_64', 'systemd', 'APPLYING', 'bb', '2026-01-01T00:01:00Z')",
    )
    .execute(&raw_pool)
    .await
    .unwrap();
    raw_pool.close().await;

    // Apply 0025 directly against raw DB to verify the 0025 SQL deduplication + index creation succeeds cleanly on dirty legacy data!
    let pool2 = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::from_str(&db_url).unwrap())
        .await
        .unwrap();
    let sql_0025 = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/migrations/0025_update_jobs_and_rollouts.sql"
    ))
    .unwrap();
    sqlx::raw_sql(&sql_0025).execute(&pool2).await.unwrap();
    let statuses: Vec<(String, String)> =
        sqlx::query_as("SELECT job_id, status FROM update_jobs ORDER BY job_id ASC")
            .fetch_all(&pool2)
            .await
            .unwrap();
    assert_eq!(
        statuses,
        vec![
            ("UPD-DUP-1".to_string(), "FAILED".to_string()),
            ("UPD-DUP-2".to_string(), "APPLYING".to_string()),
        ]
    );
    pool2.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn skipping_or_completing_sole_on_demand_pty_keeps_hosted_workspace_idle() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-pty-idle".into()),
        name: "n-pty-idle".into(),
        endpoint: "tunnel://n-pty-idle".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 4,
        disk_total_mb: 10000,
        disk_used_mb: 500,
        host_info: None,
    })
    .await
    .unwrap();

    // Workspace A: hosted workspace with an on-demand PTY item skipped, then another on-demand PTY completed.
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PTY-IDLE".into()),
                name: "PTY Idle Guard".into(),
                owner_group: "qa".into(),
                common_goal: "Keep hosted workspace idle when on-demand PTY ends".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-pty-idle".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("n-pty-idle"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();

    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Interactive Terminal".into(),
                goal_description: "On-demand shell".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();

    let pty1 = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-OD-SKIP".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "按需终端: bash -l".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({ "on_demand_pty": true })),
                exec_command: "bash -l".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    assert!(pty1.is_on_demand_pty());

    let skipped = repo
        .apply_task_item_action(&pty1.item_id, TaskItemAction::Skip, Some("close pty"))
        .await
        .unwrap();
    assert_eq!(skipped.status, TaskItemStatus::Skipped);
    let ws_after_skip = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_after_skip.status, WorkspaceStatus::Idle);

    // Add a completed planned item first, then complete an on-demand PTY via report + commit_authoritative_state:
    // workspace must STILL stay IDLE (never auto-COMPLETED by exiting on-demand PTY).
    let planned_done = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-PRE-DONE".into()),
                step_index: Some(2),
                depends_on: vec![],
                name: "Pre step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    repo.apply_task_item_action(&planned_done.item_id, TaskItemAction::Skip, None)
        .await
        .unwrap();

    let pty2 = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-OD-EXIT".into()),
                step_index: Some(3),
                depends_on: vec![],
                name: "按需终端: bash -l".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({ "on_demand_pty": true })),
                exec_command: "bash -l".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    assert!(
        repo.mark_item_dispatched_running(&ws.workspace_id, &pty2.item_id, ws_bound.current_epoch,)
            .await
            .unwrap()
    );
    let ws_after_rep = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: ws_bound.current_epoch,
                instance_token: tok.clone(),
                status: Some(WorkspaceStatus::Idle),
                active_task_id: Some(task.task_id.clone()),
                active_item_id: Some(pty2.item_id.clone()),
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                pending_interaction: None,
                clear_pending_interaction: true,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 1,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_after_rep.status, WorkspaceStatus::Idle);

    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: 1,
            instance_token: tok,
            git_branch: "ws/pty-idle/ep1".into(),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(pty2.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-pty-idle".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 2,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ws_after_commit = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_after_commit.status, WorkspaceStatus::Idle);

    // Workspace B: planned DAG PtyConsole completion still transitions workspace to Completed.
    let (ws_dag, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-DAG-DONE".into()),
                name: "DAG PTY Complete".into(),
                owner_group: "qa".into(),
                common_goal: "Planned DAG step completes workspace".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord_dag = repo
        .create_migration_order(
            &ws_dag.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-pty-idle".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_dag_bound, _) = repo
        .atomic_handover_epoch(
            &ws_dag.workspace_id,
            &ord_dag.order_id,
            Some("n-pty-idle"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let dag_tok = ws_dag_bound.instance_token.clone().unwrap();
    let dag_task = repo
        .create_work_task(
            &ws_dag.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Build & Test".into(),
                goal_description: "DAG step".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let dag_item = repo
        .create_task_item(
            &ws_dag.workspace_id,
            &dag_task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-DAG-1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "build-release".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "cargo test".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    assert!(!dag_item.is_on_demand_pty());
    repo.commit_authoritative_state(
        &ws_dag.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_dag_bound.current_epoch,
            context_revision: 1,
            instance_token: dag_tok,
            git_branch: "ws/dag/ep1".into(),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('d'),
            trigger_task_id: Some(dag_task.task_id.clone()),
            trigger_item_id: Some(dag_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-pty-idle".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ws_dag_after = repo.get_workspace(&ws_dag.workspace_id).await.unwrap();
    assert_eq!(ws_dag_after.status, WorkspaceStatus::Completed);

    // P1-2 continuation on completed planned DAG workspace: itemless maintenance commit preserves Completed!
    repo.commit_authoritative_state(
        &ws_dag.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_dag_bound.current_epoch,
            context_revision: 2,
            instance_token: ws_dag_bound.instance_token.clone().unwrap(),
            git_branch: "ws/dag/ep1".into(),
            git_commit_sha: sha1_hex('e'),
            context_digest_sha256: sha256_hex('f'),
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-pty-idle".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 2,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws_dag.workspace_id)
            .await
            .unwrap()
            .status,
        WorkspaceStatus::Completed
    );

    // P1-2 on mixed-item hosted workspace (`ws` kept Idle above): itemless commits/reports/delete/patch must keep Idle.
    let ws_tok = repo
        .get_workspace(&ws.workspace_id)
        .await
        .unwrap()
        .instance_token
        .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 3,
            instance_token: ws_tok.clone(),
            git_branch: "ws/pty/ep1".into(),
            git_commit_sha: sha1_hex('1'),
            context_digest_sha256: sha256_hex('2'),
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-pty-idle".into()),
            commit_reason: CommitReason::PeriodicSafepoint,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 3,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle,
        "itemless maintenance commit must keep mixed Idle workspace Idle"
    );

    let ws_after_rep = repo
        .report_workspace_status(
            &ws.workspace_id,
            ReportWorkspaceStatusRequest {
                epoch: 1,
                instance_token: ws_tok.clone(),
                status: Some(WorkspaceStatus::Idle),
                active_task_id: None,
                active_item_id: None,
                item_status: None,
                item_progress_pct: None,
                pending_interaction: None,
                clear_pending_interaction: false,
                last_error: None,
                disk_quota_exceeded: false,
                runtime_seq: 4,
                pre_checkpoint: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_after_rep.status, WorkspaceStatus::Idle);

    // P1-1: START and PAUSED -> RESUME on hosted workspace with on-demand PTY must keep Idle and NOT auto-complete DISPATCHED drafts!
    use taskflow_proto::DraftStatus;
    let d_keep = repo
        .create_draft(CreateDraftRecord {
            raw_content: "inspect pty".into(),
            source: DraftSource::WebQuick,
            title: Some("Linked draft must stay awaiting review".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    let t_linked = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(9),
                name: "Linked OnDemand Task".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let d_disp = repo
        .dispatch_draft_work_task_atomic(taskflow_storage::AtomicWorkTaskDraftDispatch {
            draft_id: d_keep.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            existing_task_id: Some(t_linked.task_id.clone()),
            create_task_req: None,
            create_item_req: CreateTaskItemRequest {
                item_id: Some("ITM-LINKED-OD".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "按需终端: bash -l".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({ "on_demand_pty": true })),
                exec_command: "bash -l".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
            },
            session_key: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    repo.mark_item_dispatched_running(&ws.workspace_id, &d_disp.item.item_id, 1)
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: 1,
            instance_token: ws_tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(t_linked.task_id.clone()),
            active_item_id: Some(d_disp.item.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 5,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_draft(&d_keep.draft_id).await.unwrap().status,
        DraftStatus::Dispatched,
        "completing on-demand PTY leaves linked draft Dispatched awaiting manual review"
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle
    );

    let ws_after_start = repo
        .apply_workspace_action(&ws.workspace_id, WorkspaceAction::Start, None, None)
        .await
        .unwrap();
    assert_eq!(ws_after_start.status, WorkspaceStatus::Idle);
    assert_eq!(
        repo.get_draft(&d_keep.draft_id).await.unwrap().status,
        DraftStatus::Dispatched
    );

    let ws_paused = repo
        .apply_workspace_action(&ws.workspace_id, WorkspaceAction::Pause, None, None)
        .await
        .unwrap();
    assert_eq!(ws_paused.status, WorkspaceStatus::Paused);
    let ws_resumed = repo
        .apply_workspace_action(&ws.workspace_id, WorkspaceAction::Resume, None, None)
        .await
        .unwrap();
    assert_eq!(ws_resumed.status, WorkspaceStatus::Idle);
    assert_eq!(
        repo.get_draft(&d_keep.draft_id).await.unwrap().status,
        DraftStatus::Dispatched,
        "RESUME must NOT auto-complete dispatched draft on on-demand PTY workspace"
    );

    repo.delete_task_item(&d_disp.item.item_id).await.unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle,
        "delete_task_item of on-demand PTY must keep mixed workspace Idle"
    );

    // P1-10: apply_task_item_action_tx rejects MIGRATING workspaces with Conflict.
    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Migrating, None)
        .await
        .unwrap();
    let new_item = repo
        .create_task_item(
            &ws.workspace_id,
            &t_linked.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-MIG-GUARD".into()),
                step_index: Some(2),
                depends_on: vec![],
                name: "ordinary step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    let mig_err = repo
        .apply_task_item_action(&new_item.item_id, TaskItemAction::Pause, None)
        .await
        .unwrap_err();
    assert!(matches!(mig_err, TaskFlowError::Conflict(_)));
}

#[tokio::test]
async fn mark_session_idle_item_running_seq_updates_workspace_active_item_id() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-acp-seq".into()),
        name: "ACP Node".into(),
        endpoint: "tunnel://n-acp-seq".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-ACP-ACT-ID".into()),
                name: "ACP Active Item".into(),
                owner_group: "qa".into(),
                common_goal: "sync active_item_id on idle reuse".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-acp-seq".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-acp-seq"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.unwrap();
    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "ACP Chat".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let i1 = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-ACP-1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "session main".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "session_key": "main", "session_mode": "MULTI_TURN", "prompt": "p1", "agent_profile": "agy" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let i2 = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-ACP-2".into()),
                step_index: Some(2),
                depends_on: vec![],
                name: "session side".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "session_key": "side", "session_mode": "MULTI_TURN", "prompt": "p2", "agent_profile": "agy" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    // Put both items into SESSION_IDLE with stale active_item_id = ITM-ACP-1.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: 1,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(i2.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: 1,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(i1.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let seq = repo
        .mark_session_idle_item_running_seq(&ws.workspace_id, &i2.item_id)
        .await
        .unwrap();
    assert!(seq.is_some());
    let ws_now = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_now.status, WorkspaceStatus::Active);
    assert_eq!(ws_now.active_item_id.as_deref(), Some(i2.item_id.as_str()));
    assert_eq!(
        ws_now.active_task_id.as_deref(),
        Some(task.task_id.as_str())
    );
}

#[tokio::test]
async fn record_drafts_delivery_state_with_cas_enforces_unbound_and_item_guards() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: None,
                name: "CAS Delivery Test".into(),
                owner_group: "dev".into(),
                common_goal: "test cas".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 500,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let wt = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: Some("TSK-CAS-1".into()),
                seq_order: None,
                name: "CAS Task".into(),
                goal_description: "test cas".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let it1 = repo
        .create_task_item(
            &ws.workspace_id,
            &wt.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-CAS-1".into()),
                step_index: Some(1),
                depends_on: vec![],
                name: "step 1".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({ "prompt": "cas step 1" })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let d1 = repo
        .create_draft(CreateDraftRecord {
            raw_content: "cas draft 1".into(),
            source: DraftSource::WebQuick,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d1.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: ws.workspace_id.clone(),
        task_id: Some(wt.task_id.clone()),
        item_id: Some(it1.item_id.clone()),
        session_key: None,
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();

    // 1. Wrong expected_item_id / followup_count / reopen_count must update 0 rows.
    for bad_guard in [
        taskflow_storage::DeliveryStateCasGuard {
            only_if_unbound: true,
            expected_item_id: Some("ITM-OTHER".into()),
            expected_followup_count: Some(0),
            expected_reopen_count: Some(0),
        },
        taskflow_storage::DeliveryStateCasGuard {
            only_if_unbound: true,
            expected_item_id: Some(it1.item_id.clone()),
            expected_followup_count: Some(1),
            expected_reopen_count: Some(0),
        },
        taskflow_storage::DeliveryStateCasGuard {
            only_if_unbound: true,
            expected_item_id: Some(it1.item_id.clone()),
            expected_followup_count: Some(0),
            expected_reopen_count: Some(1),
        },
    ] {
        let updated = repo
            .record_drafts_delivery_state_with_cas(
                &ws.workspace_id,
                std::slice::from_ref(&d1.draft_id),
                Some("aaaa1111"),
                None,
                None,
                Some("should fail"),
                Some(&bad_guard),
            )
            .await
            .unwrap();
        assert!(updated.is_empty(), "stale CAS guard must reject update");
    }

    // 2. Matching CAS binds atomically; second only_if_unbound write must reject overwrite.
    let valid_guard = taskflow_storage::DeliveryStateCasGuard {
        only_if_unbound: true,
        expected_item_id: Some(it1.item_id.clone()),
        expected_followup_count: Some(0),
        expected_reopen_count: Some(0),
    };
    let bound = repo
        .record_drafts_delivery_state_with_cas(
            &ws.workspace_id,
            std::slice::from_ref(&d1.draft_id),
            Some("aaaa1111"),
            None,
            None,
            Some("auto bind"),
            Some(&valid_guard),
        )
        .await
        .unwrap();
    assert_eq!(bound.len(), 1);
    assert_eq!(bound[0].delivered_commit_sha.as_deref(), Some("aaaa1111"));
    assert!(bound[0].delivery_md_pending);

    let second = repo
        .record_drafts_delivery_state_with_cas(
            &ws.workspace_id,
            std::slice::from_ref(&d1.draft_id),
            Some("bbbb2222"),
            None,
            None,
            Some("must not overwrite"),
            Some(&valid_guard),
        )
        .await
        .unwrap();
    assert!(
        second.is_empty(),
        "only_if_unbound must reject overwriting already-bound commit"
    );

    // 3. only_if_unbound must also reject drafts with release_tag-only, commits_json-only, or COMPLETED status.
    let d2 = repo
        .create_draft(CreateDraftRecord {
            raw_content: "tag-only draft".into(),
            source: DraftSource::WebQuick,
            ..Default::default()
        })
        .await
        .unwrap();
    repo.mark_draft_dispatched(DraftDispatchRecord {
        draft_id: d2.draft_id.clone(),
        dispatched_mode: DraftDispatchMode::WorkTask,
        workspace_id: ws.workspace_id.clone(),
        task_id: Some(wt.task_id.clone()),
        item_id: Some(it1.item_id.clone()),
        session_key: None,
        commit_sha: None,
        attachment_updates: vec![],
    })
    .await
    .unwrap();
    repo.record_drafts_delivery_state_ex(
        &ws.workspace_id,
        std::slice::from_ref(&d2.draft_id),
        None,
        None,
        Some("v0.2.0-rc.1"),
        None,
    )
    .await
    .unwrap();
    let tag_blocked = repo
        .record_drafts_delivery_state_with_cas(
            &ws.workspace_id,
            std::slice::from_ref(&d2.draft_id),
            Some("cccc3333"),
            None,
            None,
            None,
            Some(&valid_guard),
        )
        .await
        .unwrap();
    assert!(
        tag_blocked.is_empty(),
        "only_if_unbound must reject drafts with bound release_tag"
    );

    // Manual override (None guard) succeeds on COMPLETED draft too.
    repo.complete_draft(&d2.draft_id, Some("done".into()), "admin")
        .await
        .unwrap();
    let blocked_completed = repo
        .record_drafts_delivery_state_with_cas(
            &ws.workspace_id,
            std::slice::from_ref(&d2.draft_id),
            Some("dddd4444"),
            None,
            None,
            None,
            Some(&valid_guard),
        )
        .await
        .unwrap();
    assert!(
        blocked_completed.is_empty(),
        "only_if_unbound must never touch COMPLETED draft"
    );
    let manual_override = repo
        .record_drafts_delivery_state_ex(
            &ws.workspace_id,
            std::slice::from_ref(&d2.draft_id),
            Some("dddd4444"),
            None,
            None,
            Some("manual sync"),
        )
        .await
        .unwrap();
    assert_eq!(manual_override.len(), 1);
    assert_eq!(
        manual_override[0].delivered_commit_sha.as_deref(),
        Some("dddd4444")
    );
}

#[tokio::test]
async fn prepare_and_revert_guard_autofix_restores_all_evidence_and_enforces_status_epoch_rev_guards()
 {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-af-prep".into()),
        name: "Autofix Prep Node".into(),
        endpoint: "tunnel://n-af-prep".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-AF-PREP".into()),
                name: "AF Prep".into(),
                owner_group: "qa".into(),
                common_goal: "test atomic prepare and revert".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-af-prep".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-af-prep"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();
    let (task, item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "user turn 1",
        )
        .await
        .unwrap();

    let harvest = TurnHarvestRecord {
        scope: Some(task.task_id.clone()),
        goal_alignment: Some("PARTIAL".into()),
        change_kind: Some(taskflow_proto::TurnChangeKind::Bugfix),
        review_verdict: Some("NEEDS_FIX".into()),
        severity_counts: Some(taskflow_proto::ReviewSeverityCounts {
            p0: 1,
            p1: 0,
            p2: 0,
        }),
        summary: "required clippy failed".into(),
        deliverables: TurnHarvestDeliverables::default(),
        verification: vec![],
        open_items: vec!["fix clippy".into()],
        source_kind: "STRUCTURED_BLOCK".into(),
        needs_human_action: None,
    };
    let guard_ev = GuardRunEvidence {
        rule_id: "rust-clippy".into(),
        rule_name: "Clippy".into(),
        source_profile_slug: "gov-rust".into(),
        enforcement: GuardEnforcementMode::Required,
        status: GuardRunStatus::Failed,
        exit_code: Some(101),
        duration_ms: 42,
        matched_files: vec!["src/lib.rs".into()],
        repo_id: None,
        output_tail_redacted: "clippy failed".into(),
        executed_at: "2026-12-17T00:00:00Z".into(),
    };

    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 4,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 1,
            instance_token: tok,
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('e'),
            context_digest_sha256: sha256_hex('f'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-af-prep".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            structured_outcome: Some(json!({
                "driver": "ACP_AGENT",
                "stop_reason": "end_turn",
                "turn_count": 1,
                "turn_harvest": harvest,
            })),
            guard_runs: vec![guard_ev.clone()],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 4,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let next_cfg = AcpDriverConfig {
        agent_profile: "agy".into(),
        session_key: Some("main".into()),
        session_mode: SessionMode::MultiTurn,
        prompt: "[TaskFlow 门禁自动修复 1/1]".into(),
        guard_auto_fix: Some(GuardAutoFixMeta {
            round: 1,
            max_rounds: 1,
            failed_rule_ids: vec!["rust-clippy".into()],
            source_turn_count: Some(1),
        }),
        ..Default::default()
    };
    let next_cfg_json = serde_json::to_string(&next_cfg).unwrap();

    // Wrong epoch / rev / runtime_seq must refuse atomically without modifying DB.
    assert!(
        repo.prepare_session_idle_item_for_guard_autofix(
            &ws.workspace_id,
            &item.item_id,
            ws_bound.current_epoch + 1,
            ws_bound.context_revision + 1,
            4,
            &next_cfg_json,
            "[TaskFlow 门禁自动修复 1/1]",
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        repo.prepare_session_idle_item_for_guard_autofix(
            &ws.workspace_id,
            &item.item_id,
            ws_bound.current_epoch,
            ws_bound.context_revision,
            4,
            &next_cfg_json,
            "[TaskFlow 门禁自动修复 1/1]",
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        repo.prepare_session_idle_item_for_guard_autofix(
            &ws.workspace_id,
            &item.item_id,
            ws_bound.current_epoch,
            ws_bound.context_revision + 1,
            3,
            &next_cfg_json,
            "[TaskFlow 门禁自动修复 1/1]",
        )
        .await
        .unwrap()
        .is_none()
    );

    let snap = repo
        .prepare_session_idle_item_for_guard_autofix(
            &ws.workspace_id,
            &item.item_id,
            ws_bound.current_epoch,
            ws_bound.context_revision + 1,
            4,
            &next_cfg_json,
            "[TaskFlow 门禁自动修复 1/1]",
        )
        .await
        .unwrap()
        .expect("matching commit causality must succeed");
    assert_eq!(snap.marked_runtime_seq, 5);
    let during = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(during.status, TaskItemStatus::Running);
    assert!(during.structured_outcome.is_none());
    assert!(during.turn_harvest.is_none());
    assert!(during.guard_runs.is_empty());

    assert!(
        repo.revert_guard_autofix_item_to_session_idle(&ws.workspace_id, &item.item_id, &snap)
            .await
            .unwrap()
    );
    let restored = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(restored.status, TaskItemStatus::SessionIdle);
    assert_eq!(restored.exec_command, "user turn 1");
    assert_eq!(restored.guard_runs.len(), 1);
    assert_eq!(restored.guard_runs[0].rule_id, "rust-clippy");
    assert_eq!(
        restored
            .turn_harvest
            .as_ref()
            .and_then(|h| h.review_verdict.as_deref()),
        Some("NEEDS_FIX")
    );
    assert_eq!(
        restored
            .structured_outcome
            .as_ref()
            .and_then(|o| o.get("turn_count"))
            .and_then(|v| v.as_u64()),
        Some(1)
    );
    assert_eq!(
        restored.acp_driver_config().unwrap().guard_auto_fix,
        None,
        "driver_config guard_auto_fix must be restored to prior state"
    );
    let ws_after = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_after.runtime_seq, 4);
    assert_eq!(ws_after.status, WorkspaceStatus::Idle);
}

#[tokio::test]
async fn mark_session_idle_item_running_seq_rejects_paused_and_migrating_workspace() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-gate".into()),
        name: "Gate Node".into(),
        endpoint: "tunnel://n-gate".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-GATE-PAUSE".into()),
                name: "Gate Pause".into(),
                owner_group: "qa".into(),
                common_goal: "gate paused/migrating".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-gate".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-gate"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();
    let (task, item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "p1",
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Paused, None)
        .await
        .unwrap();
    assert!(
        repo.mark_session_idle_item_running_seq(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
            .is_none()
    );

    repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Migrating, None)
        .await
        .unwrap();
    assert!(
        repo.mark_session_idle_item_running_seq(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );
}

#[tokio::test]
async fn dispatch_draft_acp_turn_atomic_clears_stale_guard_auto_fix_on_reused_idle_item() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-drf-af".into()),
        name: "Draft AF Node".into(),
        endpoint: "tunnel://n-drf-af".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-DRF-AF".into()),
                name: "Draft AF".into(),
                owner_group: "qa".into(),
                common_goal: "clear guard_auto_fix on draft reuse".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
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
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-drf-af".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-drf-af"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.unwrap();
    let (task, mut item, _) = repo
        .ensure_session_turn_item(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "turn 1",
        )
        .await
        .unwrap();
    let mut cfg = item.acp_driver_config().unwrap();
    cfg.guard_auto_fix = Some(GuardAutoFixMeta {
        round: 1,
        max_rounds: 1,
        failed_rule_ids: vec!["rust-fmt".into()],
        source_turn_count: Some(1),
    });
    item = repo
        .patch_task_item(
            &item.item_id,
            taskflow_proto::PatchTaskItemRequest {
                driver_config: Some(serde_json::to_value(&cfg).unwrap()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();

    let draft = repo
        .create_draft(CreateDraftRecord {
            raw_content: "dispatch onto main idle item".into(),
            source: DraftSource::WebQuick,
            ..Default::default()
        })
        .await
        .unwrap();
    let res = repo
        .dispatch_draft_acp_turn_atomic(AtomicAcpTurnDraftDispatch {
            draft_id: draft.draft_id,
            workspace_id: ws.workspace_id,
            session_key: "main".into(),
            agent_profile: "agy".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "fresh draft prompt".into(),
            model: None,
            thought_level: None,
            attachments: vec![],
            main_system_context: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
    assert!(res.reused_idle);
    assert_eq!(
        res.item.acp_driver_config().unwrap().guard_auto_fix,
        None,
        "reused SESSION_IDLE item must clear stale guard_auto_fix before draft execution"
    );
}

#[tokio::test]
async fn v212_review_cycle_barrier_unique_index_transitions_commits_and_override() {
    use std::collections::BTreeMap;
    use taskflow_proto::{
        AutoRemediateMode, AutoReviewMode, ReviewFinding, ReviewFindingSeverity, ReviewTriggerTier,
        ReviewVerdict, WorkspaceAutoReviewOverride, WorkspaceReviewCycle,
        WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind,
    };
    use taskflow_storage::ReviewCycleTransitionPatch;

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-REV-BARRIER".into()),
                name: "Review Barrier WS".into(),
                owner_group: "default".into(),
                common_goal: "test review barrier".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: Some(WorkspaceAutoReviewOverride {
                    auto_review_mode: Some(AutoReviewMode::OnRisky),
                    auto_remediate_mode: Some(AutoRemediateMode::BlockingOnly),
                    review_model: Some("sonnet".into()),
                    ..Default::default()
                }),
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        ws.auto_review_override
            .as_ref()
            .and_then(|o| o.auto_review_mode),
        Some(AutoReviewMode::OnRisky)
    );
    assert!(ws.last_reviewed_commits.is_empty());

    // Partial patch leaves auto_review_override untouched.
    let ws_p1 = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                name: Some("Renamed".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        ws_p1
            .auto_review_override
            .as_ref()
            .and_then(|o| o.review_model.as_deref()),
        Some("sonnet")
    );

    // Explicit empty override clears auto_review_override cleanly.
    let ws_p2 = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                auto_review_override: Some(WorkspaceAutoReviewOverride::default()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_p2.auto_review_override, None);

    let now = "2026-12-17T00:00:00Z".to_string();
    let mk_cycle = |cid: &str| WorkspaceReviewCycle {
        cycle_id: cid.to_string(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: "TSK-1".into(),
        source_item_id: "ITM-1".into(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::PendingReview,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["lines>=120".into()],
        review_base_commits: BTreeMap::from([("default".into(), "aaa111".into())]),
        review_target_commits: BTreeMap::from([("default".into(), "bbb222".into())]),
        dirty_fingerprint_before: Some("sha256:fp1".into()),
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 0,
        created_at: now.clone(),
        updated_at: now.clone(),
        finished_at: None,
    };

    let c1 = repo
        .create_review_cycle_if_clear(&mk_cycle("CYC-1"))
        .await
        .unwrap();
    assert_eq!(c1.status, WorkspaceReviewCycleStatus::PendingReview);
    assert_eq!(
        repo.get_blocking_review_cycle(&ws.workspace_id)
            .await
            .unwrap()
            .map(|c| c.cycle_id),
        Some("CYC-1".to_string())
    );

    // Second active cycle must be rejected by single-active barrier.
    let err2 = repo.create_review_cycle_if_clear(&mk_cycle("CYC-2")).await;
    assert!(matches!(err2, Err(TaskFlowError::Conflict(_))));

    // Advance CYC-1 -> Reviewing -> AwaitingHuman(barrier_released=0) still blocks.
    let c1 = repo
        .transition_review_cycle_status_checked(
            &ws.workspace_id,
            "CYC-1",
            &[WorkspaceReviewCycleStatus::PendingReview],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
                current_review_item_id: Some(Some("ITM-REV-1".into())),
                current_review_session_key: Some(Some("review-cyc1-r0".into())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        repo.find_active_review_cycle_by_item(&ws.workspace_id, "ITM-REV-1")
            .await
            .unwrap()
            .map(|c| c.cycle_id),
        Some("CYC-1".to_string())
    );
    let finding = ReviewFinding {
        id: "F-01".into(),
        severity: ReviewFindingSeverity::P1,
        category: "CORRECTNESS".into(),
        file: "src/lib.rs".into(),
        line_start: Some(10),
        line_end: Some(20),
        title: "Missing guard".into(),
        evidence: "fn x()".into(),
        fix_hint: "Add guard".into(),
        needs_human_decision: true,
        blocks_auto_remediate_reason: Some("product choice".into()),
    };
    let c1 = repo
        .mark_review_cycle_awaiting_human(
            &ws.workspace_id,
            &c1.cycle_id,
            "needs human decision",
            Some(ReviewVerdict::Blocked),
            0,
            1,
            0,
            vec![finding.clone()],
        )
        .await
        .unwrap();
    assert_eq!(c1.status, WorkspaceReviewCycleStatus::AwaitingHuman);
    assert!(!c1.barrier_released);
    assert!(
        repo.get_blocking_review_cycle(&ws.workspace_id)
            .await
            .unwrap()
            .is_some()
    );

    // Releasing barrier unblocks queue without advancing last_reviewed_commits.
    let c1_rel = repo
        .release_review_cycle_barrier(&ws.workspace_id, "CYC-1")
        .await
        .unwrap();
    assert!(c1_rel.barrier_released);
    assert!(
        repo.get_blocking_review_cycle(&ws.workspace_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .last_reviewed_commits
            .is_empty()
    );

    // Now CYC-2 can be created, pass, and atomically advance last_reviewed_commits!
    repo.create_review_cycle_if_clear(&mk_cycle("CYC-2"))
        .await
        .unwrap();
    repo.transition_review_cycle_status_checked(
        &ws.workspace_id,
        "CYC-2",
        &[WorkspaceReviewCycleStatus::PendingReview],
        ReviewCycleTransitionPatch {
            next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let passed = repo
        .complete_review_cycle_passed_and_advance_commits(
            &ws.workspace_id,
            "CYC-2",
            ReviewVerdict::Lgtm,
            0,
            0,
            1,
            vec![],
            &BTreeMap::from([("default".into(), "ccc333".into())]),
        )
        .await
        .unwrap();
    assert_eq!(passed.status, WorkspaceReviewCycleStatus::Passed);
    assert!(passed.barrier_released);
    assert!(passed.finished_at.is_some());
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .last_reviewed_commits
            .get("default")
            .map(String::as_str),
        Some("ccc333")
    );

    // Terminal state PASSED cannot be resurrected.
    let revive_err = repo
        .transition_review_cycle_status_checked(
            &ws.workspace_id,
            "CYC-2",
            &[],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(revive_err, Err(TaskFlowError::Conflict(_))));
}

#[tokio::test]
async fn v212_review_cycle_retry_from_awaiting_human_resets_barrier_and_guards_concurrent() {
    use std::collections::BTreeMap;
    use taskflow_proto::{
        ReviewTriggerTier, ReviewVerdict, WorkspaceReviewCycle, WorkspaceReviewCycleStatus,
        WorkspaceReviewSourceKind,
    };
    use taskflow_storage::ReviewCycleTransitionPatch;

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-REV-RETRY".into()),
                name: "Review Retry WS".into(),
                owner_group: "default".into(),
                common_goal: "test review retry transitions".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let now = "2026-12-23T00:00:00Z".to_string();
    let mk_cycle = |cid: &str| WorkspaceReviewCycle {
        cycle_id: cid.to_string(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: "TSK-RETRY".into(),
        source_item_id: "ITM-SRC".into(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::PendingReview,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["changed_lines>=120".into()],
        review_base_commits: BTreeMap::from([("workspace".into(), "aaa111".into())]),
        review_target_commits: BTreeMap::from([("workspace".into(), "bbb222".into())]),
        dirty_fingerprint_before: Some("sha256:fp-retry".into()),
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 0,
        created_at: now.clone(),
        updated_at: now.clone(),
        finished_at: None,
    };

    repo.create_review_cycle_if_clear(&mk_cycle("CYC-RETRY-1"))
        .await
        .unwrap();
    repo.transition_review_cycle_status_checked(
        &ws.workspace_id,
        "CYC-RETRY-1",
        &[WorkspaceReviewCycleStatus::PendingReview],
        ReviewCycleTransitionPatch {
            next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
            current_review_item_id: Some(Some("ITM-REV-1".into())),
            current_review_session_key: Some(Some("review-retry-1".into())),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ah = repo
        .transition_review_cycle_status_checked(
            &ws.workspace_id,
            "CYC-RETRY-1",
            &[WorkspaceReviewCycleStatus::Reviewing],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::AwaitingHuman),
                escalation_reason: Some(Some("transient network abort".into())),
                barrier_released: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ah.status, WorkspaceReviewCycleStatus::AwaitingHuman);
    assert!(ah.barrier_released);

    // Retry from released AwaitingHuman -> Reviewing resets barrier and clears escalation_reason.
    let retried = repo
        .transition_review_cycle_status_checked(
            &ws.workspace_id,
            "CYC-RETRY-1",
            &[WorkspaceReviewCycleStatus::AwaitingHuman],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
                current_review_item_id: Some(Some("ITM-REV-2".into())),
                current_review_session_key: Some(Some("review-retry-2".into())),
                escalation_reason: Some(None),
                barrier_released: Some(false),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(retried.status, WorkspaceReviewCycleStatus::Reviewing);
    assert!(!retried.barrier_released);
    assert_eq!(retried.escalation_reason, None);
    assert_eq!(retried.current_review_item_id.as_deref(), Some("ITM-REV-2"));

    // Concurrent second blocking cycle is rejected while retried cycle is active.
    let dup = repo
        .create_review_cycle_if_clear(&mk_cycle("CYC-RETRY-2"))
        .await;
    assert!(matches!(dup, Err(TaskFlowError::Conflict(_))));

    // AwaitingHuman -> Reverifying also re-engages barrier.
    repo.transition_review_cycle_status_checked(
        &ws.workspace_id,
        "CYC-RETRY-1",
        &[WorkspaceReviewCycleStatus::Reviewing],
        ReviewCycleTransitionPatch {
            next_status: Some(WorkspaceReviewCycleStatus::AwaitingHuman),
            last_verdict: Some(Some(ReviewVerdict::NeedsFix)),
            escalation_reason: Some(Some("reverify stream lost".into())),
            barrier_released: Some(true),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let reverified = repo
        .transition_review_cycle_status_checked(
            &ws.workspace_id,
            "CYC-RETRY-1",
            &[WorkspaceReviewCycleStatus::AwaitingHuman],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Reverifying),
                current_review_item_id: Some(Some("ITM-REV-3".into())),
                escalation_reason: Some(None),
                barrier_released: Some(false),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(reverified.status, WorkspaceReviewCycleStatus::Reverifying);
    assert!(!reverified.barrier_released);
    assert_eq!(reverified.escalation_reason, None);

    // Terminal PASSED and CANCELLED_BY_USER cannot transition back to Reviewing.
    let _ = repo
        .complete_review_cycle_passed_and_advance_commits(
            &ws.workspace_id,
            "CYC-RETRY-1",
            ReviewVerdict::Lgtm,
            0,
            0,
            0,
            vec![],
            &BTreeMap::from([("workspace".into(), "bbb222".into())]),
        )
        .await
        .unwrap();
    let revive_passed = repo
        .transition_review_cycle_status_checked(
            &ws.workspace_id,
            "CYC-RETRY-1",
            &[WorkspaceReviewCycleStatus::AwaitingHuman],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(revive_passed, Err(TaskFlowError::Conflict(_))));

    repo.create_review_cycle_if_clear(&mk_cycle("CYC-RETRY-2"))
        .await
        .unwrap();
    repo.transition_review_cycle_status_checked(
        &ws.workspace_id,
        "CYC-RETRY-2",
        &[WorkspaceReviewCycleStatus::PendingReview],
        ReviewCycleTransitionPatch {
            next_status: Some(WorkspaceReviewCycleStatus::CancelledByUser),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let revive_cancelled = repo
        .transition_review_cycle_status_checked(
            &ws.workspace_id,
            "CYC-RETRY-2",
            &[],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(revive_cancelled, Err(TaskFlowError::Conflict(_))));
}

#[tokio::test]
async fn v212_remediation_invariants_cascade_eval_gate_and_events() {
    use std::collections::BTreeMap;
    use taskflow_proto::{
        AcpPermissionMode, CommitReason, ExecutionDriverMode, GuardAutoFixMeta, HostInfo,
        MigrateWorkspaceRequest, MigrationMode, PatchTaskItemRequest, ReportWorkspaceStatusRequest,
        ReviewAutoFixMeta, ReviewFinding, ReviewFindingSeverity, ReviewTriggerTier, ReviewVerdict,
        SessionMode, TaskItemStatus, TaskPriority, TurnAttachmentRef, WorkspaceReviewCycle,
        WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind, WorkspaceStatus,
    };
    use taskflow_storage::ReviewCycleTransitionPatch;

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-rev-rem".into()),
        name: "Rev Rem Node".into(),
        endpoint: "tunnel://n-rev-rem".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-REV-REM".into()),
                name: "Review Rem Test".into(),
                owner_group: "default".into(),
                common_goal: "test review remediation & cascade".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-rev-rem".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-rev-rem"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &ord.order_id,
        taskflow_proto::MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();

    let (task, item, _) = repo
        .ensure_session_turn_item_with_context(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "initial user turn",
            None,
            None,
            &[TurnAttachmentRef {
                attachment_id: "ATT-1".into(),
                filename: "screenshot.png".into(),
                mime_type: "image/png".into(),
                size_bytes: 128,
                rel_path: "chat-attachments/u1/screenshot.png".into(),
                sha256: sha256_hex('a'),
            }],
            Some("stale injected context"),
            Some("TRN-OLD-1"),
        )
        .await
        .unwrap();
    // Drive item to SESSION_IDLE via legitimate report_workspace_status + commit_authoritative_state,
    // plus seed a leftover guard_auto_fix via guard_autofix -> SessionIdle commit.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 4,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let _st = repo
        .commit_authoritative_state(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws_bound.current_epoch,
                context_revision: ws_bound.context_revision + 1,
                instance_token: tok,
                git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
                git_commit_sha: sha1_hex('e'),
                context_digest_sha256: sha256_hex('f'),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("n-rev-rem".into()),
                commit_reason: CommitReason::IdleSuspend,
                item_status: Some(TaskItemStatus::SessionIdle),
                item_progress_pct: Some(50),
                structured_outcome: None,
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 4,
                item_status_already_reported: true,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    let ws_cur = repo.get_workspace(&ws.workspace_id).await.unwrap();

    // Ensure guard_auto_fix metadata exists on driver_config to verify review_remediation clears it
    // along with attachments, system_context, and turn_id, and restore works on revert.
    let mut seeded_cfg = repo
        .get_task_item(&item.item_id)
        .await
        .unwrap()
        .acp_driver_config()
        .unwrap();
    seeded_cfg.session_mode = SessionMode::MultiTurn;
    seeded_cfg.guard_auto_fix = Some(GuardAutoFixMeta {
        round: 1,
        max_rounds: 2,
        failed_rule_ids: vec!["rust-clippy".into()],
        source_turn_count: Some(2),
    });
    assert!(seeded_cfg.attachments.len() == 1);
    assert_eq!(seeded_cfg.turn_id.as_deref(), Some("TRN-OLD-1"));
    repo.patch_task_item(
        &item.item_id,
        PatchTaskItemRequest {
            driver_config: Some(serde_json::to_value(&seeded_cfg).unwrap()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let snap = {
        let mut guard_ev = repo.subscribe_review_cycle_changes();

        // Check ReviewEvalGateGuard refcounting + wake on Drop.
        assert!(!repo.is_review_eval_in_flight(&ws.workspace_id));
        let g1 = repo.acquire_review_eval_gate(&ws.workspace_id);
        let g2 = repo.acquire_review_eval_gate(&ws.workspace_id);
        assert!(repo.is_review_eval_in_flight(&ws.workspace_id));
        assert!(
            !repo
                .wait_review_eval_clear(&ws.workspace_id, std::time::Duration::from_millis(20))
                .await
        );
        drop(g1);
        assert!(repo.is_review_eval_in_flight(&ws.workspace_id));
        drop(g2);
        assert!(!repo.is_review_eval_in_flight(&ws.workspace_id));
        assert!(
            repo.wait_review_eval_clear(&ws.workspace_id, std::time::Duration::from_millis(50))
                .await
        );

        // Reject invalid initial barrier_released = true on active cycle.
        let now = "2026-12-17T01:00:00Z".to_string();
        let bad_cycle = WorkspaceReviewCycle {
            cycle_id: "CYC-BAD".into(),
            workspace_id: ws.workspace_id.clone(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: task.task_id.clone(),
            source_item_id: item.item_id.clone(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::PendingReview,
            trigger_tier: ReviewTriggerTier::Tier1,
            trigger_reasons: vec!["dirty_or_diff".into()],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: None,
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 1,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 3,
            last_verdict: None,
            last_p0_count: 0,
            last_p1_count: 0,
            last_p2_count: 0,
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            barrier_released: true,
            expected_epoch: ws_cur.current_epoch,
            context_revision: ws_cur.context_revision,
            created_at: now.clone(),
            updated_at: now.clone(),
            finished_at: None,
        };
        assert!(matches!(
            repo.create_review_cycle_if_clear(&bad_cycle).await,
            Err(TaskFlowError::InvalidRequest(_))
        ));

        let mut ok_cycle = bad_cycle.clone();
        ok_cycle.cycle_id = "CYC-REM-1".into();
        ok_cycle.barrier_released = false;
        let _c = repo.create_review_cycle_if_clear(&ok_cycle).await.unwrap();
        let ev1 = guard_ev.recv().await.unwrap();
        assert_eq!(ev1.cycle.cycle_id, "CYC-REM-1");

        // Assert invariants on barrier_released & direct PASSED transition.
        assert!(matches!(
            repo.transition_review_cycle_status_checked(
                &ws.workspace_id,
                "CYC-REM-1",
                &[WorkspaceReviewCycleStatus::PendingReview],
                ReviewCycleTransitionPatch {
                    next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
                    barrier_released: Some(true),
                    ..Default::default()
                },
            )
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));

        repo.transition_review_cycle_status_checked(
            &ws.workspace_id,
            "CYC-REM-1",
            &[WorkspaceReviewCycleStatus::PendingReview],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Reviewing),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let _ = guard_ev.recv().await.unwrap();

        assert!(matches!(
            repo.transition_review_cycle_status_checked(
                &ws.workspace_id,
                "CYC-REM-1",
                &[WorkspaceReviewCycleStatus::Reviewing],
                ReviewCycleTransitionPatch {
                    next_status: Some(WorkspaceReviewCycleStatus::Passed),
                    ..Default::default()
                },
            )
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        assert!(matches!(
            repo.complete_review_cycle_passed_and_advance_commits(
                &ws.workspace_id,
                "CYC-REM-1",
                ReviewVerdict::NeedsFix,
                0,
                0,
                0,
                vec![],
                &BTreeMap::new(),
            )
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        let p1_finding = ReviewFinding {
            id: "F-1".into(),
            severity: ReviewFindingSeverity::P1,
            category: "BUG".into(),
            file: "src/main.rs".into(),
            line_start: Some(1),
            line_end: Some(2),
            title: "bug".into(),
            evidence: "bad".into(),
            fix_hint: "fix".into(),
            needs_human_decision: false,
            blocks_auto_remediate_reason: None,
        };
        assert!(matches!(
            repo.complete_review_cycle_passed_and_advance_commits(
                &ws.workspace_id,
                "CYC-REM-1",
                ReviewVerdict::Lgtm,
                0,
                0,
                0,
                vec![p1_finding],
                &BTreeMap::new(),
            )
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));

        // Transition to REMEDIATING & test atomic record_guard_autofix_round_on_active_review_cycle.
        let c_rem = repo
            .transition_review_cycle_status_checked(
                &ws.workspace_id,
                "CYC-REM-1",
                &[WorkspaceReviewCycleStatus::Reviewing],
                ReviewCycleTransitionPatch {
                    next_status: Some(WorkspaceReviewCycleStatus::Remediating),
                    remediate_round: Some(1),
                    total_auto_rounds_used: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(c_rem.total_auto_rounds_used, 1);
        let _ = guard_ev.recv().await.unwrap();

        let inc = repo
            .record_guard_autofix_round_on_active_review_cycle(&ws.workspace_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(inc.total_auto_rounds_used, 2);
        let ev_inc = guard_ev.recv().await.unwrap();
        assert_eq!(ev_inc.cycle.total_auto_rounds_used, 2);

        let _ = ExecutionDriverMode::AcpAgent;
        repo.prepare_session_idle_item_for_review_remediation(
            &ws.workspace_id,
            &item.item_id,
            ws_cur.current_epoch,
            ws_cur.context_revision,
            ws_cur.runtime_seq,
            ReviewAutoFixMeta {
                cycle_id: "CYC-REM-1".into(),
                round: 1,
                max_rounds: 2,
                blocking_finding_ids: vec!["F-1".into()],
                p0_count: 0,
                p1_count: 1,
                p2_count: 0,
                source_turn_count: Some(3),
            },
            "Fix F-1",
        )
        .await
        .unwrap()
    };
    let snap = snap.expect("SessionIdle item should prepare for review remediation");
    let updated_item = repo.get_task_item(&item.item_id).await.unwrap();
    let updated_cfg = updated_item.acp_driver_config().unwrap();
    assert_eq!(updated_item.status, TaskItemStatus::Running);
    assert!(updated_cfg.guard_auto_fix.is_none());
    assert!(updated_cfg.review_auto_fix.is_some());
    assert!(updated_cfg.attachments.is_empty());
    assert!(updated_cfg.system_context.is_none());
    assert!(updated_cfg.turn_id.is_none());
    assert_eq!(updated_cfg.prompt, "Fix F-1");

    // Revert restores guard_auto_fix, attachments, system_context, turn_id, and SESSION_IDLE status.
    assert!(
        repo.revert_review_remediation_item_to_session_idle(&ws.workspace_id, &item.item_id, &snap)
            .await
            .unwrap()
    );
    let reverted_item = repo.get_task_item(&item.item_id).await.unwrap();
    let reverted_cfg = reverted_item.acp_driver_config().unwrap();
    assert_eq!(reverted_item.status, TaskItemStatus::SessionIdle);
    assert!(reverted_cfg.review_auto_fix.is_none());
    assert!(reverted_cfg.guard_auto_fix.is_some());
    assert_eq!(reverted_cfg.attachments.len(), 1);
    assert_eq!(
        reverted_cfg.system_context.as_deref(),
        Some("stale injected context")
    );
    assert_eq!(reverted_cfg.turn_id.as_deref(), Some("TRN-OLD-1"));

    // delete_workspace cleanly removes workspace_review_cycles too (both explicit DELETE & CASCADE).
    repo.delete_workspace(&ws.workspace_id).await.unwrap();
    assert!(
        repo.list_workspace_review_cycles(&ws.workspace_id, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn acquire_workspace_dispatch_lock_after_review_eval_breaks_abba_and_waits_for_gate() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // 1. No eval gate active -> acquires immediately with still_in_flight = false.
    let (guard_idle, timed_out_idle) = repo
        .acquire_workspace_dispatch_lock_after_review_eval(
            "WS-ABBA-1",
            std::time::Duration::from_millis(500),
        )
        .await;
    assert!(!timed_out_idle);
    drop(guard_idle);

    // 2. Eval gate holder needs workspace_dispatch_lock before dropping eval_gate_guard.
    // Even if dispatch_lock was contended briefly or re-entered during unlock/relock,
    // caller releases dispatch_lock cleanly so holder completes with zero AB-BA deadlock.
    let gate = repo.acquire_review_eval_gate("WS-ABBA-1");
    let repo_bg = repo.clone();
    let started = std::time::Instant::now();
    let holder = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let _dg = repo_bg.acquire_workspace_dispatch_lock("WS-ABBA-1").await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        drop(_dg);
        drop(gate);
    });
    let (guard_waited, timed_out_waited) = repo
        .acquire_workspace_dispatch_lock_after_review_eval(
            "WS-ABBA-1",
            std::time::Duration::from_millis(1500),
        )
        .await;
    let elapsed = started.elapsed();
    assert!(!timed_out_waited);
    assert!(
        elapsed < std::time::Duration::from_millis(1000),
        "AB-BA waiter took too long: {elapsed:?}"
    );
    drop(guard_waited);
    holder.await.unwrap();

    // 3. Interleaved gate raise after first wait_review_eval_clear passes (exercises drop(guard) retry loop).
    let pre_dg = repo.acquire_workspace_dispatch_lock("WS-ABBA-2").await;
    let repo_bg2 = repo.clone();
    let flip_started = std::time::Instant::now();
    let flip_task = tokio::spawn(async move {
        // Give caller time to pass initial wait_review_eval_clear (count == 0) and block on dispatch_lock.
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        let gate2 = repo_bg2.acquire_review_eval_gate("WS-ABBA-2");
        drop(pre_dg);
        // Caller now acquires dispatch_lock, detects is_review_eval_in_flight == true, and drops dispatch_lock.
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        let dg2 = repo_bg2.acquire_workspace_dispatch_lock("WS-ABBA-2").await;
        drop(dg2);
        drop(gate2);
    });
    let (guard_flip, timed_out_flip) = repo
        .acquire_workspace_dispatch_lock_after_review_eval(
            "WS-ABBA-2",
            std::time::Duration::from_millis(1500),
        )
        .await;
    assert!(!timed_out_flip);
    assert!(flip_started.elapsed() < std::time::Duration::from_millis(1000));
    drop(guard_flip);
    flip_task.await.unwrap();

    // 4. Held beyond timeout -> returns (guard, true) bounded by timeout without deadlocking.
    let held_forever = repo.acquire_review_eval_gate("WS-ABBA-3");
    let to_start = std::time::Instant::now();
    let (guard_to, timed_out) = repo
        .acquire_workspace_dispatch_lock_after_review_eval(
            "WS-ABBA-3",
            std::time::Duration::from_millis(80),
        )
        .await;
    assert!(timed_out);
    assert!(to_start.elapsed() < std::time::Duration::from_millis(500));
    drop(guard_to);
    drop(held_forever);
}

#[tokio::test]
async fn v212_atomic_eval_gate_fail_from_and_reactivate_revert_preserve_invariants() {
    use std::collections::BTreeMap;
    use taskflow_proto::{
        AcpPermissionMode, CommitReason, HostInfo, MigrateWorkspaceRequest, MigrationMode,
        ReportWorkspaceStatusRequest, ReviewAutoFixMeta, ReviewTriggerTier, ReviewVerdict,
        SessionMode, TaskItemAction, TaskItemStatus, TaskPriority, WorkspaceReviewCycle,
        WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind, WorkspaceStatus,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // 1. try_acquire_review_eval_gate_if_idle is atomic with acquire_review_eval_gate.
    assert!(!repo.is_review_eval_in_flight("WS-GATE-ATOMIC"));
    let g1 = repo
        .try_acquire_review_eval_gate_if_idle("WS-GATE-ATOMIC")
        .expect("idle gate should acquire");
    assert!(repo.is_review_eval_in_flight("WS-GATE-ATOMIC"));
    assert!(
        repo.try_acquire_review_eval_gate_if_idle("WS-GATE-ATOMIC")
            .is_none(),
        "concurrent try_acquire must return None while gate is held"
    );
    drop(g1);
    assert!(!repo.is_review_eval_in_flight("WS-GATE-ATOMIC"));
    let g2 = repo.acquire_review_eval_gate("WS-GATE-ATOMIC");
    assert!(
        repo.try_acquire_review_eval_gate_if_idle("WS-GATE-ATOMIC")
            .is_none()
    );
    drop(g2);
    let g3 = repo
        .try_acquire_review_eval_gate_if_idle("WS-GATE-ATOMIC")
        .expect("gate should reacquire after release");
    drop(g3);

    // 2. fail_review_cycle_from rejects mismatched states & revert_autofix_item_after_reactivate_failure restores READY -> SESSION_IDLE.
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-gate-rev".into()),
        name: "Gate Rev Node".into(),
        endpoint: "tunnel://n-gate-rev".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-GATE-REVERT".into()),
                name: "ws-gate-revert".into(),
                owner_group: "default".into(),
                common_goal: "test gate & reactivate revert".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-gate-rev".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-gate-rev"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();

    let (task, item, _) = repo
        .ensure_session_turn_item_with_context(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "initial user turn",
            None,
            None,
            &[],
            None,
            None,
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 4,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 1,
            instance_token: tok,
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-gate-rev".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            structured_outcome: Some(json!({"turn_count": 2, "stop_reason": "end_turn"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 4,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();

    let cyc = WorkspaceReviewCycle {
        cycle_id: "CYC-GR-1".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: task.task_id.clone(),
        source_item_id: item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Remediating,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec![],
        review_base_commits: BTreeMap::new(),
        review_target_commits: BTreeMap::new(),
        dirty_fingerprint_before: Some("fp-gr-1".into()),
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: Some(item.item_id.clone()),
        remediate_round: 1,
        max_remediate_rounds: 2,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 0,
        last_p1_count: 1,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 2,
        created_at: "2026-12-18T00:00:00Z".into(),
        updated_at: "2026-12-18T00:00:00Z".into(),
        finished_at: None,
    };
    repo.create_review_cycle_if_clear(&cyc).await.unwrap();

    let conflict = repo
        .fail_review_cycle_from(
            &ws.workspace_id,
            &cyc.cycle_id,
            &[WorkspaceReviewCycleStatus::Reviewing],
            "stale branch must not overwrite Remediating",
        )
        .await
        .unwrap_err();
    assert!(matches!(conflict, TaskFlowError::Conflict(_)));
    assert_eq!(
        repo.get_review_cycle(&ws.workspace_id, &cyc.cycle_id)
            .await
            .unwrap()
            .status,
        WorkspaceReviewCycleStatus::Remediating
    );

    let ws_cur = repo.get_workspace(&ws.workspace_id).await.unwrap();
    let snap = repo
        .prepare_session_idle_item_for_review_remediation(
            &ws.workspace_id,
            &item.item_id,
            ws_cur.current_epoch,
            ws_cur.context_revision,
            ws_cur.runtime_seq,
            ReviewAutoFixMeta {
                cycle_id: cyc.cycle_id.clone(),
                round: 1,
                max_rounds: 2,
                blocking_finding_ids: vec!["F-1".into()],
                p0_count: 0,
                p1_count: 1,
                p2_count: 0,
                source_turn_count: Some(2),
            },
            "Fix F-1",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        repo.get_task_item(&item.item_id)
            .await
            .unwrap()
            .acp_driver_config()
            .unwrap()
            .session_mode,
        SessionMode::MultiTurn
    );

    // Simulate Pause + Resume leaving item in READY, then rollback_workspace_start_action setting Blocked + last_error.
    repo.apply_task_item_action(&item.item_id, TaskItemAction::Pause, None)
        .await
        .unwrap();
    repo.apply_task_item_action(&item.item_id, TaskItemAction::Resume, None)
        .await
        .unwrap();
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Ready
    );
    repo.rollback_workspace_start_action(
        &ws.workspace_id,
        WorkspaceStatus::Blocked,
        Some("n-gate-rev"),
        Some(ws_cur.current_epoch),
        ws_cur.instance_token.as_deref(),
        "injected reactivate error",
        &[],
    )
    .await
    .unwrap();
    let blocked_ws = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(blocked_ws.status, WorkspaceStatus::Blocked);
    assert!(blocked_ws.last_error.is_some());

    // Normal revert refuses READY; revert_autofix_item_after_reactivate_failure restores SESSION_IDLE + outcome + clears last_error.
    assert!(
        !repo
            .revert_review_remediation_item_to_session_idle(&ws.workspace_id, &item.item_id, &snap)
            .await
            .unwrap()
    );
    assert!(
        repo.revert_autofix_item_after_reactivate_failure(&ws.workspace_id, &item.item_id, &snap)
            .await
            .unwrap()
    );
    let restored = repo.get_task_item(&item.item_id).await.unwrap();
    assert_eq!(restored.status, TaskItemStatus::SessionIdle);
    assert!(restored.structured_outcome.is_some());
    assert!(
        restored
            .acp_driver_config()
            .unwrap()
            .review_auto_fix
            .is_none()
    );
    let healed_ws = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(healed_ws.status, WorkspaceStatus::Idle);
    assert!(healed_ws.last_error.is_none());
}

#[tokio::test]
async fn heal_blocked_workspace_after_live_reactivate_restores_idle_or_awaiting_unless_failed_exists()
 {
    use taskflow_proto::{
        AcpPermissionMode, CommitReason, HostInfo, MigrateWorkspaceRequest, MigrationMode,
        ReportWorkspaceStatusRequest, TaskItemAction, TaskItemStatus, TaskPriority,
        WorkspaceStatus,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-heal-live".into()),
        name: "Heal Live Node".into(),
        endpoint: "tunnel://n-heal-live".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-HEAL-LIVE".into()),
                name: "ws-heal-live".into(),
                owner_group: "default".into(),
                common_goal: "test P1-2 workspace heal".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-heal-live".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-heal-live"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();

    let (task, item, _) = repo
        .ensure_session_turn_item_with_context(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "turn 1",
            None,
            None,
            &[],
            None,
            None,
        )
        .await
        .unwrap();

    // 1) Item in SESSION_IDLE + workspace wrongly rolled back to BLOCKED -> heals to IDLE & clears last_error.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 1,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-heal-live".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(50),
            structured_outcome: Some(json!({"turn_count": 1, "stop_reason": "end_turn"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 4,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    repo.rollback_workspace_start_action(
        &ws.workspace_id,
        WorkspaceStatus::Blocked,
        Some("n-heal-live"),
        Some(ws_bound.current_epoch),
        Some(&tok),
        "reactivate timeout after SessionIdle",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Blocked
    );
    assert!(
        repo.heal_blocked_workspace_after_live_reactivate(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
    );
    let healed_idle = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(healed_idle.status, WorkspaceStatus::Idle);
    assert!(healed_idle.last_error.is_none());

    // 2) Item in AWAITING_INPUT + workspace wrongly set to BLOCKED -> heals to AWAITING_INPUT & clears last_error.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::AwaitingInput),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::AwaitingInput),
            item_progress_pct: Some(60),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 5,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.set_workspace_status(
        &ws.workspace_id,
        WorkspaceStatus::Blocked,
        Some("reactivate timeout after AwaitingInput"),
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Blocked
    );
    assert!(
        repo.heal_blocked_workspace_after_live_reactivate(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
    );
    let healed_awaiting = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(healed_awaiting.status, WorkspaceStatus::AwaitingInput);
    assert!(healed_awaiting.last_error.is_none());

    // 3) F-01: Item in READY after Pause+Resume, Agent concurrently activates RUNNING/Active,
    // then /activate returns 500 -> rollback writes BLOCKED. revert_autofix_item_after_reactivate_failure
    // MUST refuse to revert RUNNING (returns Ok(false)), and heal MUST restore Active & clear last_error.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 2,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('d'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-heal-live".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(60),
            structured_outcome: Some(json!({"turn_count": 2, "stop_reason": "end_turn"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 6,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let cfg_json = serde_json::to_string(&AcpDriverConfig {
        session_mode: SessionMode::MultiTurn,
        ..Default::default()
    })
    .unwrap();
    let snap_run = repo
        .prepare_session_idle_item_for_guard_autofix(
            &ws.workspace_id,
            &item.item_id,
            ws_bound.current_epoch,
            ws_bound.context_revision + 2,
            6,
            &cfg_json,
            "acp",
        )
        .await
        .unwrap()
        .expect("prepare guard autofix before Pause+Resume");
    repo.apply_task_item_action(&item.item_id, TaskItemAction::Pause, None)
        .await
        .unwrap();
    repo.apply_task_item_action(&item.item_id, TaskItemAction::Resume, None)
        .await
        .unwrap();
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Ready
    );
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(65),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 7,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.rollback_workspace_start_action(
        &ws.workspace_id,
        WorkspaceStatus::Blocked,
        Some("n-heal-live"),
        Some(ws_bound.current_epoch),
        Some(&tok),
        "reactivate 500 after Running",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Blocked
    );
    assert!(
        !repo
            .revert_autofix_item_after_reactivate_failure(
                &ws.workspace_id,
                &item.item_id,
                &snap_run
            )
            .await
            .unwrap(),
        "F-01: reactivate failure revert must NOT clobber newly live RUNNING item"
    );
    assert_eq!(
        repo.get_task_item(&item.item_id).await.unwrap().status,
        TaskItemStatus::Running
    );
    assert!(
        repo.heal_blocked_workspace_after_live_reactivate(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
    );
    let healed_active = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(healed_active.status, WorkspaceStatus::Active);
    assert!(healed_active.last_error.is_none());

    // 4) Return `item` to SESSION_IDLE; another FAILED item exists -> refuses to mask BLOCKED.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 3,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('e'),
            context_digest_sha256: sha256_hex('f'),
            trigger_task_id: Some(task.task_id.clone()),
            trigger_item_id: Some(item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-heal-live".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(70),
            structured_outcome: Some(json!({"turn_count": 3, "stop_reason": "end_turn"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 8,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let fail_task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(99),
                name: "Failed sibling".into(),
                goal_description: "fail".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let fail_item = repo
        .create_task_item(
            &ws.workspace_id,
            &fail_task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Fail step".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "false".into(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: false,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Blocked),
            active_task_id: Some(fail_task.task_id.clone()),
            active_item_id: Some(fail_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Failed),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: Some("real sibling failure".into()),
            disk_quota_exceeded: false,
            runtime_seq: 9,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert!(
        !repo
            .heal_blocked_workspace_after_live_reactivate(&ws.workspace_id, &item.item_id)
            .await
            .unwrap()
    );
    let still_blocked = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(still_blocked.status, WorkspaceStatus::Blocked);
    assert_eq!(
        still_blocked.last_error.as_deref(),
        Some("real sibling failure")
    );
}

#[tokio::test]
async fn late_idle_suspend_state_commit_preserves_outcome_without_clobbering_or_resurrecting_active_item_id()
 {
    use taskflow_proto::{
        AcpPermissionMode, CommitReason, HostInfo, MigrateWorkspaceRequest, MigrationMode,
        ReportWorkspaceStatusRequest, TaskItemAction, TaskItemStatus, TaskPriority,
        WorkspaceStatus,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-causal-pty".into()),
        name: "Causal Node".into(),
        endpoint: "tunnel://n-causal-pty".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-CAUSAL-PTY".into()),
                name: "ws-causal-pty".into(),
                owner_group: "default".into(),
                common_goal: "test late IdleSuspend vs PTY active_item_id".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-causal-pty".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_bound, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-causal-pty"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_bound.instance_token.clone().unwrap();

    let (acp_task, acp_item, _) = repo
        .ensure_session_turn_item_with_context(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "turn 1",
            None,
            None,
            &[],
            None,
            None,
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(acp_task.task_id.clone()),
            active_item_id: Some(acp_item.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 4,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    // Fast pre_checkpoint report moves acp_item to SESSION_IDLE at seq = 5.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(acp_task.task_id.clone()),
            active_item_id: Some(acp_item.item_id.clone()),
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(99),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 5,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();

    let pty_task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(2),
                name: "PTY Task".into(),
                goal_description: "pty".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let pty2 = repo
        .create_task_item(
            &ws.workspace_id,
            &pty_task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "按需终端: bash -l".into(),
                exec_type: "PROCESS".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({ "on_demand_pty": true })),
                exec_command: "sleep 30".into(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();

    // (a.1) PTY2 dispatched synchronously via Control -> active_item_id = pty2 while DB runtime_seq still 5.
    assert!(
        repo.mark_item_dispatched_running(&ws.workspace_id, &pty2.item_id, ws_bound.current_epoch)
            .await
            .unwrap()
    );
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 1,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('1'),
            context_digest_sha256: sha256_hex('1'),
            trigger_task_id: Some(acp_task.task_id.clone()),
            trigger_item_id: Some(acp_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-causal-pty".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"turn_count": 1, "phase": "equal_seq"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 5,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ws_a1 = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_a1.status, WorkspaceStatus::Active);
    assert_eq!(
        ws_a1.active_item_id.as_deref(),
        Some(pty2.item_id.as_str()),
        "equal-seq late IdleSuspend must NOT clobber active PTY2 pointer"
    );
    assert_eq!(
        repo.get_task_item(&acp_item.item_id)
            .await
            .unwrap()
            .structured_outcome,
        Some(json!({"turn_count": 1, "phase": "equal_seq"}))
    );

    // (a.2) PTY2 also reports Running at runtime_seq = 6, then delayed ACP IdleSuspend (seq = 5 < 6)
    // still persists updated outcome without touching active PTY2 or DB runtime_seq.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws_bound.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(pty_task.task_id.clone()),
            active_item_id: Some(pty2.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(0),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 6,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 2,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('2'),
            context_digest_sha256: sha256_hex('2'),
            trigger_task_id: Some(acp_task.task_id.clone()),
            trigger_item_id: Some(acp_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-causal-pty".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"turn_count": 1, "phase": "stale_seq"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 5,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ws_a2 = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_a2.status, WorkspaceStatus::Active);
    assert_eq!(ws_a2.runtime_seq, 6);
    assert_eq!(ws_a2.active_item_id.as_deref(), Some(pty2.item_id.as_str()));
    assert_eq!(
        repo.get_task_item(&acp_item.item_id)
            .await
            .unwrap()
            .structured_outcome,
        Some(json!({"turn_count": 1, "phase": "stale_seq"}))
    );

    // (b) Pause PTY2 clears active_item_id = None, Idle; late IdleSuspend must NOT resurrect active_item_id.
    repo.apply_task_item_action(&pty2.item_id, TaskItemAction::Pause, Some("pause"))
        .await
        .unwrap();
    let ws_paused_pty = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_paused_pty.status, WorkspaceStatus::Idle);
    assert_eq!(ws_paused_pty.active_item_id, None);

    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 3,
            instance_token: tok.clone(),
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('3'),
            context_digest_sha256: sha256_hex('3'),
            trigger_task_id: Some(acp_task.task_id.clone()),
            trigger_item_id: Some(acp_item.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-causal-pty".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: Some(TaskItemStatus::SessionIdle),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"turn_count": 1, "phase": "post_pause"})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 6,
            item_status_already_reported: true,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ws_b = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_b.status, WorkspaceStatus::Idle);
    assert_eq!(
        ws_b.active_item_id, None,
        "late IdleSuspend must NOT resurrect acp_item as active_item_id when workspace is IDLE"
    );
    assert_eq!(
        repo.get_task_item(&acp_item.item_id)
            .await
            .unwrap()
            .structured_outcome,
        Some(json!({"turn_count": 1, "phase": "post_pause"}))
    );

    // (c) Skip PTY2 clears workspace; late TaskOutcome for skipped PTY2 even with higher runtime_seq
    // must keep pty2 Skipped and active_item_id == None.
    repo.apply_task_item_action(&pty2.item_id, TaskItemAction::Skip, Some("skip"))
        .await
        .unwrap();
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision + 4,
            instance_token: tok,
            git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_bound.current_epoch),
            git_commit_sha: sha1_hex('4'),
            context_digest_sha256: sha256_hex('4'),
            trigger_task_id: Some(pty_task.task_id.clone()),
            trigger_item_id: Some(pty2.item_id.clone()),
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("n-causal-pty".into()),
            commit_reason: CommitReason::TaskOutcome,
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            structured_outcome: Some(json!({"late_pty": true})),
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: None,
            data_repo_commit_sha: None,
            data_repos_snapshot: vec![],
            runtime_seq: 7,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ws_c = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_c.status, WorkspaceStatus::Idle);
    assert_eq!(ws_c.active_item_id, None);
    assert_eq!(
        repo.get_task_item(&pty2.item_id).await.unwrap().status,
        TaskItemStatus::Skipped
    );
}

#[tokio::test]
async fn v212_summary_skip_baseline_advance_and_stale_item_applied_flag() {
    use taskflow_proto::{
        ReviewTriggerTier, ReviewVerdict, WorkspaceReviewCycle, WorkspaceReviewCycleStatus,
        WorkspaceReviewSourceKind,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-v212-summary".into()),
                name: "Summary WS".into(),
                owner_group: "default".into(),
                common_goal: "Verify 0027 last_summary & skip baseline advance".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                name: "Summary & Skip Baseline".into(),
                goal_description: "Verify 0027 last_summary & skip baseline advance".into(),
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
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Main ACP".into(),
                exec_type: "ACP_AGENT".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "prompt": "run main",
                    "session_key": "main",
                    "session_mode": "MULTI_TURN"
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    // 1. AWAITING_HUMAN preserves last_summary and skip(advance_baseline=true) updates last_reviewed_commits atomically.
    let now = "2026-12-18T12:00:00Z".to_string();
    let mut base_map = BTreeMap::new();
    base_map.insert("default".to_string(), sha1_hex('a'));
    let mut tgt_map = BTreeMap::new();
    tgt_map.insert("default".to_string(), sha1_hex('b'));

    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-SUM-1".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: task.task_id.clone(),
        source_item_id: item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Reviewing,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["changed_lines=200 >= 120".into()],
        review_base_commits: base_map,
        review_target_commits: tgt_map.clone(),
        dirty_fingerprint_before: Some("fp-sum-1".into()),
        current_review_item_id: Some(item.item_id.clone()),
        current_review_session_key: Some("review-rcysum1".into()),
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 0,
        created_at: now.clone(),
        updated_at: now,
        finished_at: None,
    })
    .await
    .unwrap();

    let awaiting = repo
        .mark_review_cycle_awaiting_human_with_summary_from(
            &ws.workspace_id,
            "RCY-SUM-1",
            &[WorkspaceReviewCycleStatus::Reviewing],
            "needs schema confirmation",
            Some(ReviewVerdict::NeedsFix),
            1,
            0,
            0,
            vec![],
            Some("初评发现 1 项 P0 迁移约束问题"),
        )
        .await
        .unwrap();
    assert_eq!(
        awaiting.last_summary.as_deref(),
        Some("初评发现 1 项 P0 迁移约束问题")
    );

    let (skipped, advanced) = repo
        .cancel_review_cycle_by_user_with_baseline_commits(
            &ws.workspace_id,
            "RCY-SUM-1",
            Some("user confirmed baseline"),
            Some(&tgt_map),
        )
        .await
        .unwrap();
    assert!(advanced);
    assert_eq!(skipped.status, WorkspaceReviewCycleStatus::CancelledByUser);
    assert_eq!(
        skipped.last_summary.as_deref(),
        Some("初评发现 1 项 P0 迁移约束问题")
    );
    let ws_after_skip = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_after_skip.last_reviewed_commits, tgt_map);

    // 2. PASSED with summary & advance_workspace_reviewed_commits for pure release bump.
    let mut tgt2 = BTreeMap::new();
    tgt2.insert("default".to_string(), sha1_hex('c'));
    let now2 = "2026-12-18T12:05:00Z".to_string();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-SUM-2".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: task.task_id.clone(),
        source_item_id: item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Reverifying,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec![],
        review_base_commits: tgt_map,
        review_target_commits: tgt2.clone(),
        dirty_fingerprint_before: Some("fp-sum-2".into()),
        current_review_item_id: Some(item.item_id.clone()),
        current_review_session_key: Some("review-rcysum2".into()),
        current_remediate_item_id: None,
        remediate_round: 1,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 0,
        created_at: now2.clone(),
        updated_at: now2,
        finished_at: None,
    })
    .await
    .unwrap();
    let passed = repo
        .complete_review_cycle_passed_and_advance_commits_with_summary(
            &ws.workspace_id,
            "RCY-SUM-2",
            ReviewVerdict::Lgtm,
            0,
            0,
            1,
            vec![],
            Some("增量复核确认全部阻断项闭合"),
            &tgt2,
        )
        .await
        .unwrap();
    assert_eq!(passed.status, WorkspaceReviewCycleStatus::Passed);
    assert_eq!(
        passed.last_summary.as_deref(),
        Some("增量复核确认全部阻断项闭合")
    );
    let mut tgt3 = BTreeMap::new();
    tgt3.insert("default".to_string(), sha1_hex('d'));
    assert!(
        repo.advance_workspace_reviewed_commits(&ws.workspace_id, &tgt3)
            .await
            .unwrap()
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .last_reviewed_commits,
        tgt3
    );

    // 2b. P2-09: Some("") clears prior NEEDS_FIX last_summary on PASSED, while None preserves it.
    let now3 = "2026-12-18T12:06:00Z".to_string();
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-SUM-3".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: task.task_id.clone(),
        source_item_id: item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Reverifying,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec![],
        review_base_commits: tgt3.clone(),
        review_target_commits: tgt3.clone(),
        dirty_fingerprint_before: Some("fp-sum-3".into()),
        current_review_item_id: Some(item.item_id.clone()),
        current_review_session_key: Some("review-rcysum3".into()),
        current_remediate_item_id: None,
        remediate_round: 1,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 1,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: Some("初评发现 P0 并发问题".into()),
        supplemental_notes: vec![],
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 0,
        created_at: now3.clone(),
        updated_at: now3.clone(),
        finished_at: None,
    })
    .await
    .unwrap();
    let cleared = repo
        .complete_review_cycle_passed_and_advance_commits_with_summary(
            &ws.workspace_id,
            "RCY-SUM-3",
            ReviewVerdict::Lgtm,
            0,
            0,
            0,
            vec![],
            Some(""),
            &tgt3,
        )
        .await
        .unwrap();
    assert_eq!(cleared.last_summary, None);

    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-SUM-4".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: task.task_id.clone(),
        source_item_id: item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Reverifying,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec![],
        review_base_commits: tgt3.clone(),
        review_target_commits: tgt3.clone(),
        dirty_fingerprint_before: Some("fp-sum-4".into()),
        current_review_item_id: Some(item.item_id.clone()),
        current_review_session_key: Some("review-rcysum4".into()),
        current_remediate_item_id: None,
        remediate_round: 1,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: Some(ReviewVerdict::NeedsFix),
        last_p0_count: 1,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: Some("保留旧摘要供兼容包装使用".into()),
        supplemental_notes: vec![],
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 0,
        created_at: now3.clone(),
        updated_at: now3.clone(),
        finished_at: None,
    })
    .await
    .unwrap();
    let preserved = repo
        .complete_review_cycle_passed_and_advance_commits(
            &ws.workspace_id,
            "RCY-SUM-4",
            ReviewVerdict::Lgtm,
            0,
            0,
            0,
            vec![],
            &tgt3,
        )
        .await
        .unwrap();
    assert_eq!(
        preserved.last_summary.as_deref(),
        Some("保留旧摘要供兼容包装使用")
    );

    // 2c. P2-10: cancel_review_cycle_by_user_with_baseline_commits populates empty target_commits and reports real baseline_advanced.
    repo.create_review_cycle_if_clear(&WorkspaceReviewCycle {
        cycle_id: "RCY-SUM-5".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: task.task_id.clone(),
        source_item_id: item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::AwaitingHuman,
        trigger_tier: ReviewTriggerTier::Tier1,
        trigger_reasons: vec![],
        review_base_commits: tgt3.clone(),
        review_target_commits: BTreeMap::new(),
        dirty_fingerprint_before: Some("fp-sum-5".into()),
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: Some("escalation".into()),
        last_summary: None,
        supplemental_notes: vec![],
        barrier_released: false,
        expected_epoch: 1,
        context_revision: 0,
        created_at: now3.clone(),
        updated_at: now3,
        finished_at: None,
    })
    .await
    .unwrap();
    let (skip_noop, adv_noop) = repo
        .cancel_review_cycle_by_user_with_baseline_commits(
            &ws.workspace_id,
            "RCY-SUM-5",
            Some("skipped by user (baseline advanced)"),
            Some(&tgt3),
        )
        .await
        .unwrap();
    assert!(
        !adv_noop,
        "already at tgt3 must report baseline_advanced=false"
    );
    assert_eq!(skip_noop.review_target_commits, tgt3);

    // 3. commit_authoritative_state_with_item_applied returns false on stale runtime_seq or Skipped -> Completed.
    let node_id = "node-item-applied".to_string();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some(node_id.clone()),
        name: "Item Applied Node".into(),
        endpoint: "tunnel://node-item-applied".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some(node_id.clone()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws_act, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some(&node_id),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws_act.instance_token.unwrap();
    repo.mark_item_dispatched_running(&ws.workspace_id, &item.item_id, ws_act.current_epoch)
        .await
        .unwrap();
    // Push DB runtime_seq to 5
    let (_, applied_ok) = repo
        .commit_authoritative_state_with_item_applied(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws_act.current_epoch,
                context_revision: ws_act.context_revision + 1,
                instance_token: tok.clone(),
                git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_act.current_epoch),
                git_commit_sha: sha1_hex('1'),
                context_digest_sha256: sha256_hex('1'),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some(node_id.clone()),
                commit_reason: CommitReason::IdleSuspend,
                item_status: Some(TaskItemStatus::SessionIdle),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({"turn_count": 1})),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 5,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert!(
        applied_ok,
        "non-stale commit must report item_update_applied=true"
    );

    // Stale runtime_seq = 3 on the same item must report item_update_applied=false
    let (_, applied_stale) = repo
        .commit_authoritative_state_with_item_applied(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws_act.current_epoch,
                context_revision: ws_act.context_revision + 2,
                instance_token: tok.clone(),
                git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_act.current_epoch),
                git_commit_sha: sha1_hex('2'),
                context_digest_sha256: sha256_hex('2'),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some(node_id.clone()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({"turn_count": 2})),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 3,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert!(
        !applied_stale,
        "stale runtime_seq rejected item update must return item_update_applied=false"
    );

    // Skip item, then commit Completed -> FSM rejects -> item_update_applied=false
    repo.apply_task_item_action(&item.item_id, TaskItemAction::Skip, Some("skip"))
        .await
        .unwrap();
    let (_, applied_skipped) = repo
        .commit_authoritative_state_with_item_applied(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws_act.current_epoch,
                context_revision: ws_act.context_revision + 3,
                instance_token: tok,
                git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws_act.current_epoch),
                git_commit_sha: sha1_hex('3'),
                context_digest_sha256: sha256_hex('3'),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some(node_id),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({"late": true})),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 6,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert!(
        !applied_skipped,
        "FSM-rejected Skipped -> Completed must return item_update_applied=false"
    );
}

#[tokio::test]
async fn v212_skip_stale_released_cycle_never_regresses_baseline() {
    use taskflow_proto::{
        ReviewTriggerTier, ReviewVerdict, WorkspaceReviewCycle, WorkspaceReviewCycleStatus,
        WorkspaceReviewSourceKind,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let create_ws_with_items = |id: &str| CreateWorkspaceRequest {
        workspace_id: Some(id.into()),
        name: format!("WS {id}"),
        owner_group: "default".into(),
        common_goal: "Verify monotonic baseline skip guard".into(),
        retention_policy: WorkspaceRetentionPolicy::default(),
        git_source: GitRepoSource::default(),
        default_input_timeout: InteractionTimeoutPolicy::default(),
        allow_auto_plan_mutation: false,
        priority: TaskPriority::P2,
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
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        auto_review_override: None,
    };

    let make_cycle = |cycle_id: &str,
                      ws_id: &str,
                      task_id: &str,
                      item_id: &str,
                      status: WorkspaceReviewCycleStatus,
                      barrier_released: bool,
                      base: BTreeMap<String, String>,
                      target: BTreeMap<String, String>,
                      created_at: &str| WorkspaceReviewCycle {
        cycle_id: cycle_id.into(),
        workspace_id: ws_id.into(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: task_id.into(),
        source_item_id: item_id.into(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["changed_lines=150".into()],
        review_base_commits: base,
        review_target_commits: target,
        dirty_fingerprint_before: Some(format!("fp-{cycle_id}")),
        current_review_item_id: Some(item_id.into()),
        current_review_session_key: Some(format!("review-{cycle_id}")),
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        barrier_released,
        expected_epoch: 1,
        context_revision: 0,
        created_at: created_at.into(),
        updated_at: created_at.into(),
        finished_at: None,
    };

    // Case 1: Stale released RCY-1 skipped after later RCY-2 PASSED must NOT regress sha2 -> sha1.
    let (ws1, _) = repo
        .create_workspace(create_ws_with_items("ws-skip-mono-1"), None)
        .await
        .unwrap();
    let t1 = repo
        .create_work_task(
            &ws1.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Task 1".into(),
                goal_description: "Goal".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let it1 = repo
        .create_task_item(
            &ws1.workspace_id,
            &t1.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "Main ACP".into(),
                exec_type: "ACP_AGENT".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "prompt": "run",
                    "session_key": "main",
                    "session_mode": "MULTI_TURN"
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let sha0 = sha1_hex('0');
    let sha1 = sha1_hex('1');
    let sha2 = sha1_hex('2');
    let sha3 = sha1_hex('3');
    let map_default = |s: &str| BTreeMap::from([("default".to_string(), s.to_string())]);
    repo.advance_workspace_reviewed_commits(&ws1.workspace_id, &map_default(&sha0))
        .await
        .unwrap();

    repo.create_review_cycle_if_clear(&make_cycle(
        "RCY-MONO-1",
        &ws1.workspace_id,
        &t1.task_id,
        &it1.item_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
        false,
        map_default(&sha0),
        map_default(&sha1),
        "2026-12-18T10:00:00Z",
    ))
    .await
    .unwrap();
    repo.release_review_cycle_barrier(&ws1.workspace_id, "RCY-MONO-1")
        .await
        .unwrap();

    repo.create_review_cycle_if_clear(&make_cycle(
        "RCY-MONO-2",
        &ws1.workspace_id,
        &t1.task_id,
        &it1.item_id,
        WorkspaceReviewCycleStatus::Reviewing,
        false,
        map_default(&sha0),
        map_default(&sha2),
        "2026-12-18T10:01:00Z",
    ))
    .await
    .unwrap();
    repo.complete_review_cycle_passed_and_advance_commits_with_summary(
        &ws1.workspace_id,
        "RCY-MONO-2",
        ReviewVerdict::Lgtm,
        0,
        0,
        0,
        vec![],
        Some("newer cycle passed"),
        &map_default(&sha2),
    )
    .await
    .unwrap();

    let (cancelled1, advanced1) = repo
        .cancel_review_cycle_by_user_with_baseline_commits(
            &ws1.workspace_id,
            "RCY-MONO-1",
            Some("skip stale cycle"),
            Some(&map_default(&sha1)),
        )
        .await
        .unwrap();
    assert!(
        !advanced1,
        "stale RCY-1 must not advance/regress over PASSED RCY-2"
    );
    assert_eq!(
        cancelled1.status,
        WorkspaceReviewCycleStatus::CancelledByUser
    );
    assert_eq!(
        repo.get_workspace(&ws1.workspace_id)
            .await
            .unwrap()
            .last_reviewed_commits,
        map_default(&sha2)
    );

    // Case 2: Stale released cycle skipped after later CANCELLED_BY_USER that advanced baseline -> stays sha3.
    let (ws2, _) = repo
        .create_workspace(create_ws_with_items("ws-skip-mono-2"), None)
        .await
        .unwrap();
    repo.advance_workspace_reviewed_commits(&ws2.workspace_id, &map_default(&sha0))
        .await
        .unwrap();
    repo.create_review_cycle_if_clear(&make_cycle(
        "RCY-MONO-2A",
        &ws2.workspace_id,
        &t1.task_id,
        &it1.item_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
        false,
        map_default(&sha0),
        map_default(&sha1),
        "2026-12-18T10:00:00Z",
    ))
    .await
    .unwrap();
    repo.release_review_cycle_barrier(&ws2.workspace_id, "RCY-MONO-2A")
        .await
        .unwrap();
    repo.create_review_cycle_if_clear(&make_cycle(
        "RCY-MONO-2B",
        &ws2.workspace_id,
        &t1.task_id,
        &it1.item_id,
        WorkspaceReviewCycleStatus::Reviewing,
        false,
        map_default(&sha0),
        map_default(&sha3),
        "2026-12-18T10:01:00Z",
    ))
    .await
    .unwrap();
    let (_, adv_2b) = repo
        .cancel_review_cycle_by_user_with_baseline_commits(
            &ws2.workspace_id,
            "RCY-MONO-2B",
            Some("skip newer and advance"),
            Some(&map_default(&sha3)),
        )
        .await
        .unwrap();
    assert!(adv_2b);
    let (_, adv_2a) = repo
        .cancel_review_cycle_by_user_with_baseline_commits(
            &ws2.workspace_id,
            "RCY-MONO-2A",
            Some("skip older stale"),
            Some(&map_default(&sha1)),
        )
        .await
        .unwrap();
    assert!(
        !adv_2a,
        "must not regress over later CANCELLED_BY_USER baseline advance"
    );
    assert_eq!(
        repo.get_workspace(&ws2.workspace_id)
            .await
            .unwrap()
            .last_reviewed_commits,
        map_default(&sha3)
    );

    // Case 3: Released cycle skipped after later CANCELLED_BY_USER that did NOT advance baseline -> advances!
    let (ws3, _) = repo
        .create_workspace(create_ws_with_items("ws-skip-mono-3"), None)
        .await
        .unwrap();
    repo.advance_workspace_reviewed_commits(&ws3.workspace_id, &map_default(&sha0))
        .await
        .unwrap();
    repo.create_review_cycle_if_clear(&make_cycle(
        "RCY-MONO-3A",
        &ws3.workspace_id,
        &t1.task_id,
        &it1.item_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
        false,
        map_default(&sha0),
        map_default(&sha1),
        "2026-12-18T10:00:00Z",
    ))
    .await
    .unwrap();
    repo.release_review_cycle_barrier(&ws3.workspace_id, "RCY-MONO-3A")
        .await
        .unwrap();
    repo.create_review_cycle_if_clear(&make_cycle(
        "RCY-MONO-3B",
        &ws3.workspace_id,
        &t1.task_id,
        &it1.item_id,
        WorkspaceReviewCycleStatus::Reviewing,
        false,
        map_default(&sha0),
        map_default(&sha2),
        "2026-12-18T10:01:00Z",
    ))
    .await
    .unwrap();
    let (_, adv_3b) = repo
        .cancel_review_cycle_by_user_with_baseline_commits(
            &ws3.workspace_id,
            "RCY-MONO-3B",
            Some("skip without baseline advance"),
            None,
        )
        .await
        .unwrap();
    assert!(!adv_3b);
    let (_, adv_3a) = repo
        .cancel_review_cycle_by_user_with_baseline_commits(
            &ws3.workspace_id,
            "RCY-MONO-3A",
            Some("now confirm older baseline"),
            Some(&map_default(&sha1)),
        )
        .await
        .unwrap();
    assert!(
        adv_3a,
        "baseline still equals cycle base, so older released cycle can advance"
    );
    assert_eq!(
        repo.get_workspace(&ws3.workspace_id)
            .await
            .unwrap()
            .last_reviewed_commits,
        map_default(&sha1)
    );

    // Case 4: Multi-repo monotonicity — repo_a already moved past base is preserved while repo_b advances.
    let (ws4, _) = repo
        .create_workspace(create_ws_with_items("ws-skip-mono-4"), None)
        .await
        .unwrap();
    let a0 = sha1_hex('a');
    let a1 = sha1_hex('b');
    let a_stale_target = sha1_hex('c');
    let b0 = sha1_hex('d');
    let b1 = sha1_hex('e');
    repo.advance_workspace_reviewed_commits(
        &ws4.workspace_id,
        &BTreeMap::from([("repo_a".into(), a1.clone()), ("repo_b".into(), b0.clone())]),
    )
    .await
    .unwrap();
    repo.create_review_cycle_if_clear(&make_cycle(
        "RCY-MONO-4",
        &ws4.workspace_id,
        &t1.task_id,
        &it1.item_id,
        WorkspaceReviewCycleStatus::AwaitingHuman,
        false,
        BTreeMap::from([("repo_a".into(), a0), ("repo_b".into(), b0)]),
        BTreeMap::new(),
        "2026-12-18T10:00:00Z",
    ))
    .await
    .unwrap();
    repo.release_review_cycle_barrier(&ws4.workspace_id, "RCY-MONO-4")
        .await
        .unwrap();
    let (c4, adv_4) = repo
        .cancel_review_cycle_by_user_with_baseline_commits(
            &ws4.workspace_id,
            "RCY-MONO-4",
            Some("partial multi-repo skip"),
            Some(&BTreeMap::from([
                ("repo_a".into(), a_stale_target),
                ("repo_b".into(), b1.clone()),
            ])),
        )
        .await
        .unwrap();
    assert!(adv_4);
    assert_eq!(
        c4.review_target_commits,
        BTreeMap::from([("repo_b".into(), b1.clone())])
    );
    assert_eq!(
        repo.get_workspace(&ws4.workspace_id)
            .await
            .unwrap()
            .last_reviewed_commits,
        BTreeMap::from([("repo_a".into(), a1), ("repo_b".into(), b1)])
    );
}

#[tokio::test]
async fn governance_layer3_override_and_non_pds_parity_and_awaiting_human_clear_summary() {
    use taskflow_proto::{
        AutoRemediateMode, AutoReviewMode, CreateGovernanceProfileRequest, GovernanceGuardRule,
        GovernanceProfileCategory, GovernanceProfileSpec, GovernanceReviewPolicy,
        GovernanceVersionMode, GuardCwdScope, PreviewEffectiveGovernanceRequest, ReviewTriggerTier,
        ReviewVerdict, WorkspaceAutoReviewOverride, WorkspaceGovernanceBindingInput,
        WorkspaceReviewCycle, WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let create_ws_with_items = |id: &str| CreateWorkspaceRequest {
        workspace_id: Some(id.into()),
        name: format!("WS {id}"),
        owner_group: "default".into(),
        common_goal: "Verify layer 3 governance parity".into(),
        retention_policy: WorkspaceRetentionPolicy::default(),
        git_source: GitRepoSource::default(),
        default_input_timeout: InteractionTimeoutPolicy::default(),
        allow_auto_plan_mutation: false,
        priority: TaskPriority::P2,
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
        default_acp_model: None,
        default_acp_thought_level: None,
        context_manifest: None,
        auto_review_override: None,
    };
    let make_cycle = |cycle_id: &str,
                      ws_id: &str,
                      task_id: &str,
                      item_id: &str,
                      status: WorkspaceReviewCycleStatus,
                      barrier_released: bool,
                      base: BTreeMap<String, String>,
                      target: BTreeMap<String, String>,
                      created_at: &str| WorkspaceReviewCycle {
        cycle_id: cycle_id.into(),
        workspace_id: ws_id.into(),
        source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
        source_task_id: task_id.into(),
        source_item_id: item_id.into(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status,
        trigger_tier: ReviewTriggerTier::Tier2,
        trigger_reasons: vec!["changed_lines=150".into()],
        review_base_commits: base,
        review_target_commits: target,
        dirty_fingerprint_before: Some(format!("fp-{cycle_id}")),
        current_review_item_id: Some(item_id.into()),
        current_review_session_key: Some(format!("review-{cycle_id}")),
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 1,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        barrier_released,
        expected_epoch: 1,
        context_revision: 0,
        created_at: created_at.into(),
        updated_at: created_at.into(),
        finished_at: None,
    };

    let profile = repo
        .create_governance_profile(CreateGovernanceProfileRequest {
            slug: "l3-parity-prof".into(),
            name: "L3 Parity".into(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "default".into(),
            tags: vec![],
            description: "layer 3 parity test".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Check invariants".into()],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    auto_review_mode: AutoReviewMode::Off,
                    auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "rs-fmt".into(),
                    name: "Fmt".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "cargo fmt --all -- --check".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 120,
                    platforms: vec![],
                    required_tools: vec![],
                }],
                playbook_markdown: String::new(),
            },
        })
        .await
        .unwrap();

    // Ungoverned workspace: patching auto_review_override must NOT bump governance_policy_revision.
    let (ws_ungov, _) = repo
        .create_workspace(create_ws_with_items("ws-l3-ungov"), None)
        .await
        .unwrap();
    assert_eq!(ws_ungov.governance_policy_revision, 0);
    let ws_ungov_patched = repo
        .patch_workspace(
            &ws_ungov.workspace_id,
            PatchWorkspaceRequest {
                auto_review_override: Some(WorkspaceAutoReviewOverride {
                    auto_review_mode: Some(AutoReviewMode::OnRisky),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_ungov_patched.governance_policy_revision, 0);

    // Governed non-PDS workspace: override & !pds_enabled apply consistently across compile, get, preview, and playbook.
    let (ws_gov, _) = repo
        .create_workspace(create_ws_with_items("ws-l3-gov"), None)
        .await
        .unwrap();
    let gov_init = repo
        .put_workspace_governance_bindings(
            &ws_gov.workspace_id,
            &[WorkspaceGovernanceBindingInput {
                profile_id: profile.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 1,
            }],
        )
        .await
        .unwrap();
    let rev_before = gov_init.governance_policy_revision;
    assert_eq!(
        gov_init
            .effective_policy
            .as_ref()
            .unwrap()
            .review_policy
            .auto_review_mode,
        AutoReviewMode::Off
    );
    assert_eq!(
        gov_init.effective_policy.as_ref().unwrap().guard_rules[0].cwd_scope,
        GuardCwdScope::DataRoot
    );

    let ws_gov_patched = repo
        .patch_workspace(
            &ws_gov.workspace_id,
            PatchWorkspaceRequest {
                auto_review_override: Some(WorkspaceAutoReviewOverride {
                    auto_review_mode: Some(AutoReviewMode::OnRisky),
                    auto_remediate_mode: Some(AutoRemediateMode::BlockingOnly),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ws_gov_patched.governance_policy_revision, rev_before + 1);

    let compiled = repo
        .compile_effective_governance_policy(&ws_gov.workspace_id)
        .await
        .unwrap()
        .unwrap();
    let fetched = repo
        .get_workspace_governance(&ws_gov.workspace_id)
        .await
        .unwrap()
        .effective_policy
        .unwrap();
    let previewed = repo
        .preview_effective_governance_policy(PreviewEffectiveGovernanceRequest {
            workspace_id: Some(ws_gov.workspace_id.clone()),
            bindings: vec![WorkspaceGovernanceBindingInput {
                profile_id: profile.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 1,
            }],
        })
        .await
        .unwrap()
        .effective_policy
        .unwrap();

    assert_eq!(compiled.compiled_hash, fetched.compiled_hash);
    assert_eq!(compiled.compiled_hash, previewed.compiled_hash);
    assert_eq!(
        compiled.review_policy.auto_review_mode,
        AutoReviewMode::OnRisky
    );
    assert_eq!(compiled.guard_rules[0].cwd_scope, GuardCwdScope::DataRoot);
    let md = compiled
        .materializations
        .iter()
        .find(|m| m.rel_path == "_effective_playbook.md")
        .unwrap();
    assert!(
        md.content_markdown
            .contains("- Auto independent review mode: ON_RISKY")
    );
    assert!(md.content_markdown.contains("scope: DATA_ROOT"));

    // No-op patch with identical normalized override must not bump revision again.
    let ws_gov_noop = repo
        .patch_workspace(
            &ws_gov.workspace_id,
            PatchWorkspaceRequest {
                auto_review_override: Some(WorkspaceAutoReviewOverride {
                    auto_review_mode: Some(AutoReviewMode::OnRisky),
                    auto_remediate_mode: Some(AutoRemediateMode::BlockingOnly),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        ws_gov_noop.governance_policy_revision,
        ws_gov_patched.governance_policy_revision
    );

    // P2-1a: mark_review_cycle_awaiting_human_with_summary_from preserves on None and clears on Some("").
    let t1 = repo
        .create_work_task(
            &ws_gov.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "T-SUM-CLEAR".into(),
                goal_description: "Goal".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let it1 = repo
        .create_task_item(
            &ws_gov.workspace_id,
            &t1.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: Some(1),
                depends_on: vec![],
                name: "I-SUM-CLEAR".into(),
                exec_type: "ACP_AGENT".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({
                    "agent_profile": "agy",
                    "prompt": "run",
                    "session_key": "main",
                    "session_mode": "MULTI_TURN"
                })),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    repo.create_review_cycle_if_clear(&make_cycle(
        "RCY-AH-CLR",
        &ws_gov.workspace_id,
        &t1.task_id,
        &it1.item_id,
        WorkspaceReviewCycleStatus::Reviewing,
        false,
        BTreeMap::new(),
        BTreeMap::new(),
        "2026-12-19T00:00:00Z",
    ))
    .await
    .unwrap();
    let c_set = repo
        .mark_review_cycle_awaiting_human_with_summary_from(
            &ws_gov.workspace_id,
            "RCY-AH-CLR",
            &[WorkspaceReviewCycleStatus::Reviewing],
            "needs human",
            Some(ReviewVerdict::NeedsFix),
            0,
            1,
            0,
            vec![],
            Some("initial summary"),
        )
        .await
        .unwrap();
    assert_eq!(c_set.last_summary.as_deref(), Some("initial summary"));
    let c_keep = repo
        .mark_review_cycle_awaiting_human_with_summary_from(
            &ws_gov.workspace_id,
            "RCY-AH-CLR",
            &[WorkspaceReviewCycleStatus::AwaitingHuman],
            "still needs human",
            Some(ReviewVerdict::NeedsFix),
            0,
            1,
            0,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(c_keep.last_summary.as_deref(), Some("initial summary"));
    let c_cleared = repo
        .mark_review_cycle_awaiting_human_with_summary_from(
            &ws_gov.workspace_id,
            "RCY-AH-CLR",
            &[WorkspaceReviewCycleStatus::AwaitingHuman],
            "cleared summary",
            Some(ReviewVerdict::NeedsFix),
            0,
            1,
            0,
            vec![],
            Some(""),
        )
        .await
        .unwrap();
    assert_eq!(c_cleared.last_summary, None);
}

#[tokio::test]
async fn restore_workspace_process_data_store_rolls_back_governance_policy_revision_when_provided()
{
    use taskflow_proto::{
        CreateGovernanceProfileRequest, GovernanceGuardRule, GovernanceProfileCategory,
        GovernanceProfileSpec, GovernanceVersionMode, GuardCwdScope,
        WorkspaceGovernanceBindingInput,
    };
    use taskflow_storage::GovernanceRevRollbackGuard;

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-pds-rb".into()),
                name: "PDS Rollback Test".into(),
                owner_group: "default".into(),
                common_goal: "Verify PDS rollback restores governance_policy_revision".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let profile = repo
        .create_governance_profile(CreateGovernanceProfileRequest {
            slug: "rb-guard".into(),
            name: "RB Guard".into(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "default".into(),
            tags: vec![],
            description: "desc".into(),
            enabled: true,
            spec: GovernanceProfileSpec {
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "rb-check".into(),
                    name: "RB Check".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "cargo check".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: vec![],
                    required_tools: vec![],
                }],
                ..Default::default()
            },
        })
        .await
        .unwrap();
    let gov_init = repo
        .put_workspace_governance_bindings(
            &ws.workspace_id,
            &[WorkspaceGovernanceBindingInput {
                profile_id: profile.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 1,
            }],
        )
        .await
        .unwrap();
    let prev_rev = gov_init.governance_policy_revision;
    repo.mark_workspace_governance_synced(&ws.workspace_id, prev_rev)
        .await
        .unwrap();

    let pds_on = ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: "https://example.com/repo.git".into(),
        base_ref: "master".into(),
        ..Default::default()
    };

    // Enabling PDS bumps governance_policy_revision by 1.
    let patched = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(pds_on.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let bumped_rev = prev_rev + 1;
    assert_eq!(patched.governance_policy_revision, bumped_rev);

    // 1. Passing None or pds_enabled_changed=false leaves governance_policy_revision untouched.
    repo.restore_workspace_process_data_store(&ws.workspace_id, None, None)
        .await
        .unwrap();
    let after_none = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert!(after_none.process_data_store.is_none());
    assert_eq!(after_none.governance_policy_revision, bumped_rev);

    repo.restore_workspace_process_data_store(
        &ws.workspace_id,
        None,
        Some(GovernanceRevRollbackGuard {
            pds_enabled_changed: false,
            expected_bumped_rev: bumped_rev,
            prev_rev,
            allow_revert_to_prev: true,
        }),
    )
    .await
    .unwrap();
    let after_unchanged_flag = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(after_unchanged_flag.governance_policy_revision, bumped_rev);

    // 2. Normal non-raced CAS revert (cur == bumped_rev, synced == prev_rev) reverts and clears pending_sync.
    repo.restore_workspace_process_data_store(
        &ws.workspace_id,
        None,
        Some(GovernanceRevRollbackGuard {
            pds_enabled_changed: true,
            expected_bumped_rev: bumped_rev,
            prev_rev,
            allow_revert_to_prev: true,
        }),
    )
    .await
    .unwrap();
    let after_revert = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert!(after_revert.process_data_store.is_none());
    assert_eq!(after_revert.governance_policy_revision, prev_rev);
    let gov_after = repo
        .get_workspace_governance(&ws.workspace_id)
        .await
        .unwrap();
    assert!(!gov_after.pending_sync);

    // 3. Heartbeat already synced transient PDS (synced == bumped_rev): must NOT regress;
    //    monotonically advances to bumped_rev + 1 with pending_sync == true.
    let patched_hb = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(pds_on.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched_hb.governance_policy_revision, bumped_rev);
    repo.mark_workspace_governance_synced(&ws.workspace_id, bumped_rev)
        .await
        .unwrap();
    repo.restore_workspace_process_data_store(
        &ws.workspace_id,
        None,
        Some(GovernanceRevRollbackGuard {
            pds_enabled_changed: true,
            expected_bumped_rev: bumped_rev,
            prev_rev,
            allow_revert_to_prev: true,
        }),
    )
    .await
    .unwrap();
    let after_hb = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert!(after_hb.process_data_store.is_none());
    assert_eq!(after_hb.governance_policy_revision, bumped_rev + 1);
    let gov_hb = repo
        .get_workspace_governance(&ws.workspace_id)
        .await
        .unwrap();
    assert!(gov_hb.pending_sync);

    // 4a. Concurrent governance update bumped DB during RPC window (cur == expected + 1, synced < cur):
    //     must NOT regress; preserves cur with pending_sync == true.
    let cur_4a = bumped_rev + 2;
    let patched_4a = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(pds_on.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched_4a.governance_policy_revision, cur_4a);
    let concurrent_rev_4a = cur_4a + 1;
    repo.put_workspace_governance_bindings(
        &ws.workspace_id,
        &[WorkspaceGovernanceBindingInput {
            profile_id: profile.profile_id.clone(),
            version_mode: GovernanceVersionMode::FollowLatest,
            pinned_revision: None,
            enabled: true,
            disabled_guard_rule_ids: vec![],
            extra_charter_rules: vec!["concurrent-rule-4a".into()],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
            sort_order: 1,
        }],
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .governance_policy_revision,
        concurrent_rev_4a
    );
    repo.restore_workspace_process_data_store(
        &ws.workspace_id,
        None,
        Some(GovernanceRevRollbackGuard {
            pds_enabled_changed: true,
            expected_bumped_rev: cur_4a,
            prev_rev: bumped_rev + 1,
            allow_revert_to_prev: true,
        }),
    )
    .await
    .unwrap();
    let after_4a = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert!(after_4a.process_data_store.is_none());
    assert_eq!(after_4a.governance_policy_revision, concurrent_rev_4a);
    assert!(
        repo.get_workspace_governance(&ws.workspace_id)
            .await
            .unwrap()
            .pending_sync
    );

    // 4b. Heartbeat synced concurrent_rev_4a (with transient PDS): must advance to concurrent_rev_4a + 1.
    repo.mark_workspace_governance_synced(&ws.workspace_id, concurrent_rev_4a)
        .await
        .unwrap();
    repo.restore_workspace_process_data_store(
        &ws.workspace_id,
        None,
        Some(GovernanceRevRollbackGuard {
            pds_enabled_changed: true,
            expected_bumped_rev: cur_4a,
            prev_rev: bumped_rev + 1,
            allow_revert_to_prev: true,
        }),
    )
    .await
    .unwrap();
    let after_4b = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(after_4b.governance_policy_revision, concurrent_rev_4a + 1);
    assert!(
        repo.get_workspace_governance(&ws.workspace_id)
            .await
            .unwrap()
            .pending_sync
    );

    // 5a. Combined PDS + auto_review_override change (allow_revert_to_prev=false, synced < cur):
    //     preserves cur with pending_sync == true.
    let base_5 = after_4b.governance_policy_revision;
    let bumped_5 = base_5 + 1;
    let patched_5 = repo
        .patch_workspace(
            &ws.workspace_id,
            PatchWorkspaceRequest {
                process_data_store: Some(pds_on.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched_5.governance_policy_revision, bumped_5);
    repo.restore_workspace_process_data_store(
        &ws.workspace_id,
        None,
        Some(GovernanceRevRollbackGuard {
            pds_enabled_changed: true,
            expected_bumped_rev: bumped_5,
            prev_rev: base_5,
            allow_revert_to_prev: false,
        }),
    )
    .await
    .unwrap();
    let after_5a = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert!(after_5a.process_data_store.is_none());
    assert_eq!(after_5a.governance_policy_revision, bumped_5);
    assert!(
        repo.get_workspace_governance(&ws.workspace_id)
            .await
            .unwrap()
            .pending_sync
    );

    // 5b. Combined change where heartbeat already synced transient PDS (synced == bumped_5):
    //     monotonically advances to bumped_5 + 1 with pending_sync == true.
    repo.mark_workspace_governance_synced(&ws.workspace_id, bumped_5)
        .await
        .unwrap();
    repo.restore_workspace_process_data_store(
        &ws.workspace_id,
        None,
        Some(GovernanceRevRollbackGuard {
            pds_enabled_changed: true,
            expected_bumped_rev: bumped_5,
            prev_rev: base_5,
            allow_revert_to_prev: false,
        }),
    )
    .await
    .unwrap();
    let after_5b = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(after_5b.governance_policy_revision, bumped_5 + 1);
    assert!(
        repo.get_workspace_governance(&ws.workspace_id)
            .await
            .unwrap()
            .pending_sync
    );

    // 6. Zero active governance bindings (cur == synced > 0, pds_enabled_changed=true,
    //    allow_revert_to_prev=false): leaves governance_policy_revision untouched without spurious pending_sync.
    let cleared_gov = repo
        .put_workspace_governance_bindings(&ws.workspace_id, &[])
        .await
        .unwrap();
    let cleared_rev = cleared_gov.governance_policy_revision;
    assert!(cleared_rev > 0);
    repo.mark_workspace_governance_synced(&ws.workspace_id, cleared_rev)
        .await
        .unwrap();
    repo.restore_workspace_process_data_store(
        &ws.workspace_id,
        None,
        Some(GovernanceRevRollbackGuard {
            pds_enabled_changed: true,
            expected_bumped_rev: cleared_rev,
            prev_rev: cleared_rev,
            allow_revert_to_prev: false,
        }),
    )
    .await
    .unwrap();
    let after_6 = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(after_6.governance_policy_revision, cleared_rev);
    assert!(
        !repo
            .get_workspace_governance(&ws.workspace_id)
            .await
            .unwrap()
            .pending_sync
    );
}

#[tokio::test]
async fn review_cycle_supplemental_notes_persist_mark_delivered_cap_and_reject_terminal() {
    use taskflow_proto::{
        MAX_REVIEW_SUPPLEMENTAL_NOTES_PER_CYCLE, ReviewSupplementalNote, ReviewTriggerTier,
        ReviewVerdict, WorkspaceReviewCycle, WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-rev-notes".into()),
                name: "Review Notes Test".into(),
                owner_group: "default".into(),
                common_goal: "Verify supplemental review notes storage".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                name: "Review Notes Task".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: serde_json::json!({}),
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
                depends_on: vec![],
                name: "Main Turn".into(),
                exec_type: "ACP_TURN".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: None,
                exec_command: "run".into(),
                quiesce_hook_cmd: None,
                env_overrides: std::collections::BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let created = repo
        .create_review_cycle_if_clear(&WorkspaceReviewCycle {
            cycle_id: "RCY-NOTES-1".into(),
            workspace_id: ws.workspace_id.clone(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: task.task_id.clone(),
            source_item_id: item.item_id.clone(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Reviewing,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec!["sensitive".into()],
            review_base_commits: std::collections::BTreeMap::new(),
            review_target_commits: std::collections::BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: Some("review-notes-1".into()),
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 1,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 3,
            last_verdict: None,
            last_p0_count: 0,
            last_p1_count: 0,
            last_p2_count: 0,
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-19T05:00:00Z".into(),
            updated_at: "2026-12-19T05:00:00Z".into(),
            finished_at: None,
        })
        .await
        .unwrap();
    assert!(created.supplemental_notes.is_empty());

    let mk_note = |id: &str, text: &str| ReviewSupplementalNote {
        note_id: id.into(),
        content: text.into(),
        attachments: vec![],
        created_at: "2026-12-19T05:00:01Z".into(),
        stage: "REVIEWING".into(),
        delivered_live: false,
        delivered_session_key: None,
    };

    let after_add = repo
        .append_review_cycle_supplemental_note(
            &ws.workspace_id,
            "RCY-NOTES-1",
            mk_note("RVN-1", "Please check lock order"),
        )
        .await
        .unwrap();
    assert_eq!(after_add.supplemental_notes.len(), 1);
    assert!(!after_add.supplemental_notes[0].delivered_live);

    let after_del = repo
        .mark_review_cycle_supplemental_note_delivered(
            &ws.workspace_id,
            "RCY-NOTES-1",
            "RVN-1",
            "review-notes-1",
        )
        .await
        .unwrap();
    assert!(after_del.supplemental_notes[0].delivered_live);
    assert_eq!(
        after_del.supplemental_notes[0]
            .delivered_session_key
            .as_deref(),
        Some("review-notes-1")
    );

    // Reload from DB confirms persistence across reads.
    let reloaded = repo
        .get_review_cycle(&ws.workspace_id, "RCY-NOTES-1")
        .await
        .unwrap();
    assert_eq!(reloaded.supplemental_notes.len(), 1);
    assert_eq!(
        reloaded.supplemental_notes[0].content,
        "Please check lock order"
    );
    assert!(reloaded.supplemental_notes[0].delivered_live);

    // Enforce MAX_REVIEW_SUPPLEMENTAL_NOTES_PER_CYCLE cap.
    for i in 2..=MAX_REVIEW_SUPPLEMENTAL_NOTES_PER_CYCLE {
        repo.append_review_cycle_supplemental_note(
            &ws.workspace_id,
            "RCY-NOTES-1",
            mk_note(&format!("RVN-{i}"), "extra"),
        )
        .await
        .unwrap();
    }
    let cap_err = repo
        .append_review_cycle_supplemental_note(
            &ws.workspace_id,
            "RCY-NOTES-1",
            mk_note("RVN-OVER", "overflow"),
        )
        .await
        .unwrap_err();
    assert!(matches!(cap_err, TaskFlowError::Conflict(_)));

    // Terminal cycle rejects new notes with Conflict.
    repo.complete_review_cycle_passed_and_advance_commits_with_summary(
        &ws.workspace_id,
        "RCY-NOTES-1",
        ReviewVerdict::Lgtm,
        0,
        0,
        0,
        vec![],
        Some("clean"),
        &std::collections::BTreeMap::new(),
    )
    .await
    .unwrap();
    let term_err = repo
        .append_review_cycle_supplemental_note(
            &ws.workspace_id,
            "RCY-NOTES-1",
            mk_note("RVN-TERM", "after pass"),
        )
        .await
        .unwrap_err();
    assert!(matches!(term_err, TaskFlowError::Conflict(_)));
}

#[tokio::test]
async fn review_cycle_non_blocking_note_notice_does_not_shadow_active_blocking_cycle() {
    use taskflow_proto::{
        ReviewSupplementalNote, ReviewTriggerTier, ReviewVerdict, WorkspaceReviewCycle,
        WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind,
    };
    use tokio::sync::broadcast::error::TryRecvError;

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("ws-rev-shadow".into()),
                name: "Review Notice Shadow Test".into(),
                owner_group: "default".into(),
                common_goal:
                    "Ensure stale non-blocking cycles do not emit notices over active cycle".into(),
                retention_policy: WorkspaceRetentionPolicy::default(),
                git_source: GitRepoSource::default(),
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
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
                name: "T".into(),
                goal_description: "g".into(),
                priority: TaskPriority::P2,
                task_params: serde_json::json!({}),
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
                depends_on: vec![],
                name: "Main".into(),
                exec_type: "ACP_TURN".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: None,
                exec_command: "run".into(),
                quiesce_hook_cmd: None,
                env_overrides: std::collections::BTreeMap::new(),
                resumable: true,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let mk_cycle =
        |cid: &str, status: WorkspaceReviewCycleStatus, released: bool| WorkspaceReviewCycle {
            cycle_id: cid.into(),
            workspace_id: ws.workspace_id.clone(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: task.task_id.clone(),
            source_item_id: item.item_id.clone(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec!["sensitive".into()],
            review_base_commits: std::collections::BTreeMap::new(),
            review_target_commits: std::collections::BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: Some(format!("review-{cid}")),
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 1,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 3,
            last_verdict: None,
            last_p0_count: 0,
            last_p1_count: 0,
            last_p2_count: 0,
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            barrier_released: released,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-19T05:00:00Z".into(),
            updated_at: "2026-12-19T05:00:00Z".into(),
            finished_at: None,
        };
    let mk_note = |id: &str, stage: &str| ReviewSupplementalNote {
        note_id: id.into(),
        content: format!("note-{id}"),
        attachments: vec![],
        created_at: "2026-12-19T05:00:01Z".into(),
        stage: stage.into(),
        delivered_live: false,
        delivered_session_key: None,
    };

    // C1: barrier-released AWAITING_HUMAN cycle (non-blocking) with one note.
    repo.create_review_cycle_if_clear(&mk_cycle(
        "RCY-C1",
        WorkspaceReviewCycleStatus::AwaitingHuman,
        false,
    ))
    .await
    .unwrap();
    repo.release_review_cycle_barrier(&ws.workspace_id, "RCY-C1")
        .await
        .unwrap();
    repo.append_review_cycle_supplemental_note(
        &ws.workspace_id,
        "RCY-C1",
        mk_note("RVN-C1-1", "AWAITING_HUMAN"),
    )
    .await
    .unwrap();

    // C1_TERM: terminal PASSED cycle with one undelivered note.
    repo.create_review_cycle_if_clear(&mk_cycle(
        "RCY-C1-TERM",
        WorkspaceReviewCycleStatus::Reviewing,
        false,
    ))
    .await
    .unwrap();
    repo.append_review_cycle_supplemental_note(
        &ws.workspace_id,
        "RCY-C1-TERM",
        mk_note("RVN-TERM-1", "REVIEWING"),
    )
    .await
    .unwrap();
    repo.complete_review_cycle_passed_and_advance_commits_with_summary(
        &ws.workspace_id,
        "RCY-C1-TERM",
        ReviewVerdict::Lgtm,
        0,
        0,
        0,
        vec![],
        Some("passed"),
        &std::collections::BTreeMap::new(),
    )
    .await
    .unwrap();

    // C2: active blocking REVIEWING cycle.
    repo.create_review_cycle_if_clear(&mk_cycle(
        "RCY-C2",
        WorkspaceReviewCycleStatus::Reviewing,
        false,
    ))
    .await
    .unwrap();

    let mut rx = repo.subscribe_review_cycle_changes();
    // Appending note to barrier-released C1 while C2 is blocking must persist but NOT emit notice.
    let updated_c1 = repo
        .append_review_cycle_supplemental_note(
            &ws.workspace_id,
            "RCY-C1",
            mk_note("RVN-C1-2", "AWAITING_HUMAN"),
        )
        .await
        .unwrap();
    assert_eq!(updated_c1.supplemental_notes.len(), 2);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

    // Marking delivered on terminal C1_TERM while C2 is blocking must persist but NOT emit notice.
    let updated_term = repo
        .mark_review_cycle_supplemental_note_delivered(
            &ws.workspace_id,
            "RCY-C1-TERM",
            "RVN-TERM-1",
            "review-RCY-C1-TERM",
        )
        .await
        .unwrap();
    assert!(updated_term.supplemental_notes[0].delivered_live);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

    // Once C2 becomes terminal, appending a note on barrier-released C1 emits its notice normally.
    repo.complete_review_cycle_passed_and_advance_commits_with_summary(
        &ws.workspace_id,
        "RCY-C2",
        ReviewVerdict::Lgtm,
        0,
        0,
        0,
        vec![],
        Some("c2 passed"),
        &std::collections::BTreeMap::new(),
    )
    .await
    .unwrap();
    let _c2_notice = rx.try_recv().expect("C2 terminal notice expected");

    repo.append_review_cycle_supplemental_note(
        &ws.workspace_id,
        "RCY-C1",
        mk_note("RVN-C1-3", "AWAITING_HUMAN"),
    )
    .await
    .unwrap();
    let c1_notice = rx
        .try_recv()
        .expect("C1 notice must emit when no other blocking cycle exists");
    assert_eq!(c1_notice.cycle.cycle_id, "RCY-C1");
    assert_eq!(c1_notice.cycle.supplemental_notes.len(), 3);
}

#[tokio::test]
async fn heartbeat_heals_missing_phantom_active_workspace_but_spares_activating_and_control_guarded()
 {
    let tmp = TempDirGuard::new("taskflow_hb_orphan_heal");
    let db_path = tmp.path().join("hb_orphan_heal.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();

    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-hb-heal".into()),
        name: "HB Heal Node".into(),
        endpoint: "http://127.0.0.1:9210".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 8,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();

    let make_bound_active = |ws_id: &str| {
        let repo = repo.clone();
        let pool = pool.clone();
        let ws_id = ws_id.to_string();
        async move {
            let (ws_created, _) = repo
                .create_workspace(
                    CreateWorkspaceRequest {
                        workspace_id: Some(ws_id.clone()),
                        name: ws_id.clone(),
                        owner_group: "core".into(),
                        common_goal: "test".into(),
                        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                        git_source: GitRepoSource::BuiltinManaged {
                            base_ref: "main".into(),
                        },
                        default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                        allow_auto_plan_mutation: false,
                        priority: TaskPriority::P2,
                        required_slots: 1,
                        disk_quota_mb: 512,
                        affinity_tags: vec![],
                        routing_keywords: vec![],
                        assigned_node_id: None,
                        work_dir: None,
                        seed_files: vec![],
                        process_data_store: None,
                        resource_bindings: vec![],
                        governance_bindings: vec![],
                        default_acp_model: None,
                        default_acp_thought_level: None,
                        context_manifest: None,
                        auto_review_override: None,
                    },
                    None,
                )
                .await
                .unwrap();
            let order = repo
                .create_migration_order(
                    &ws_created.workspace_id,
                    &MigrateWorkspaceRequest {
                        target_node_id: Some("n-hb-heal".into()),
                        mode: MigrationMode::LiveCheckpoint,
                        operator: "qa".into(),
                        reason: "bind".into(),
                        force_takeover: false,
                    },
                )
                .await
                .unwrap();
            repo.atomic_handover_epoch(
                &ws_created.workspace_id,
                &order.order_id,
                Some("n-hb-heal"),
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
            // Backdate updated_at past the 15s grace window.
            let old_ts = (chrono::Utc::now() - chrono::Duration::seconds(30))
                .format("%Y-%m-%dT%H:%M:%SZ")
                .to_string();
            sqlx::query("UPDATE workspaces SET updated_at = ? WHERE workspace_id = ?")
                .bind(&old_ts)
                .bind(&ws_id)
                .execute(&pool)
                .await
                .unwrap();
        }
    };

    make_bound_active("WS-HB-ORPHAN").await;
    make_bound_active("WS-HB-AGENT-ACT").await;
    make_bound_active("WS-HB-CTRL-ACT").await;

    let ctrl_guard = repo.enter_workspace_activating("WS-HB-CTRL-ACT");
    assert!(
        repo.get_workspace("WS-HB-CTRL-ACT")
            .await
            .unwrap()
            .activating
    );
    assert!(!repo.get_workspace("WS-HB-ORPHAN").await.unwrap().activating);

    // Heartbeat reports empty hosted_workspaces, activating_workspace_ids = ["WS-HB-AGENT-ACT"].
    repo.record_heartbeat(
        "n-hb-heal",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: None,
            activating_workspace_ids: Some(vec!["WS-HB-AGENT-ACT".into()]),
        },
    )
    .await
    .unwrap();

    // WS-HB-ORPHAN heals to IDLE; both activating workspaces stay ACTIVE and hydrate activating=true.
    let orphan = repo.get_workspace("WS-HB-ORPHAN").await.unwrap();
    assert_eq!(orphan.status, WorkspaceStatus::Idle);
    assert!(!orphan.activating);

    let agent_act = repo.get_workspace("WS-HB-AGENT-ACT").await.unwrap();
    assert_eq!(agent_act.status, WorkspaceStatus::Active);
    assert!(agent_act.activating);

    let ctrl_act = repo.get_workspace("WS-HB-CTRL-ACT").await.unwrap();
    assert_eq!(ctrl_act.status, WorkspaceStatus::Active);
    assert!(ctrl_act.activating);

    // Dropping Control guard clears activating hydration on WS-HB-CTRL-ACT.
    drop(ctrl_guard);
    assert!(
        !repo
            .get_workspace("WS-HB-CTRL-ACT")
            .await
            .unwrap()
            .activating
    );

    // Sweeping node Unreachable clears heartbeat_activating_by_node entries cleanly.
    let old_hb = (chrono::Utc::now() - chrono::Duration::seconds(120))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    sqlx::query("UPDATE worker_nodes SET last_heartbeat_at = ? WHERE node_id = 'n-hb-heal'")
        .bind(&old_hb)
        .execute(&pool)
        .await
        .unwrap();
    let transitions = repo.sweep_node_health(15, 45).await.unwrap();
    assert!(
        transitions
            .iter()
            .any(|t| t.node_id == "n-hb-heal" && t.new_health == NodeHealthStatus::Unreachable)
    );
    assert!(
        !repo
            .get_workspace("WS-HB-AGENT-ACT")
            .await
            .unwrap()
            .activating
    );
}

#[tokio::test]
async fn hydrate_workspace_activating_is_node_scoped_and_delete_node_clears_cache() {
    let tmp = TempDirGuard::new("taskflow_hb_node_scope");
    let db_path = tmp.path().join("hb_node_scope.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    for (id, port) in [("node-a", 9221), ("node-b", 9222)] {
        repo.upsert_node(CreateNodeRequest {
            node_id: Some(id.into()),
            name: id.into(),
            endpoint: format!("http://127.0.0.1:{port}"),
            zone: "AZ-1".into(),
            capability_tags: vec!["Process".into()],
            max_slots: 8,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo::default()),
        })
        .await
        .unwrap();
    }

    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-MIG-ACT".into()),
                name: "WS-MIG-ACT".into(),
                owner_group: "core".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

    let order_a = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-a".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind node-a".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &ws.workspace_id,
        &order_a.order_id,
        Some("node-a"),
        WorkspaceStatus::Active,
    )
    .await
    .unwrap();
    repo.update_migration_phase(
        &order_a.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();

    repo.record_heartbeat(
        "node-a",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: None,
            activating_workspace_ids: Some(vec!["WS-MIG-ACT".into()]),
        },
    )
    .await
    .unwrap();
    assert!(repo.get_workspace("WS-MIG-ACT").await.unwrap().activating);
    assert!(repo.is_workspace_activating_on_node("WS-MIG-ACT", Some("node-a")));

    // Hand over to node-b while node-a still holds stale activating_workspace_ids.
    let order_b = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-b".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "move to node-b".into(),
                force_takeover: true,
            },
        )
        .await
        .unwrap();
    repo.atomic_handover_epoch(
        &ws.workspace_id,
        &order_b.order_id,
        Some("node-b"),
        WorkspaceStatus::Idle,
    )
    .await
    .unwrap();
    repo.update_migration_phase(
        &order_b.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();

    let ws_on_b = repo.get_workspace("WS-MIG-ACT").await.unwrap();
    assert_eq!(ws_on_b.assigned_node_id.as_deref(), Some("node-b"));
    assert!(
        !ws_on_b.activating,
        "stale node-a heartbeat must not hydrate activating on node-b"
    );

    // ControlActivatingGuard still hydrates activating=true on node-b.
    let ctrl_guard = repo.enter_workspace_activating("WS-MIG-ACT");
    assert!(repo.get_workspace("WS-MIG-ACT").await.unwrap().activating);
    drop(ctrl_guard);
    assert!(!repo.get_workspace("WS-MIG-ACT").await.unwrap().activating);

    // Deleting node-a clears its heartbeat_activating_by_node entry.
    repo.delete_node("node-a").await.unwrap();
    assert!(!repo.is_workspace_activating_on_node("WS-MIG-ACT", Some("node-a")));
}

#[tokio::test]
async fn commit_authoritative_state_persists_normalized_purged_ephemeral_paths_and_legacy_null() {
    let tmp = TempDirGuard::new("taskflow_purged_paths");
    let db_path = tmp.path().join("purged_paths.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-p".into()),
        name: "node-p".into(),
        endpoint: "http://127.0.0.1:9231".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-PURGE-ST".into()),
                name: "purge paths storage test".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "test purged paths".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 128,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-p".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind node-p".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (handed_ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-p"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = handed_ws.instance_token.expect("instance_token");

    // Build >50 entries plus whitespace, empty, backslash, leading slash, duplicate, and >512-char path.
    let mut raw_paths = vec![
        "   ".to_string(),
        "".to_string(),
        "\\scripts\\sync-data-vendors.sh".to_string(),
        "scripts/sync-data-vendors.sh".to_string(),
        "a".repeat(600),
    ];
    for i in 0..60 {
        raw_paths.push(format!("tmp_extra/file_{i:02}.sh"));
    }

    let st1 = repo
        .commit_authoritative_state(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: 1,
                context_revision: 1,
                instance_token: tok.clone(),
                git_branch: "ws/WS-PURGE-ST/epoch-1".into(),
                git_commit_sha: sha1_hex('a'),
                context_digest_sha256: sha256_hex('a'),
                trigger_task_id: None,
                trigger_item_id: None,
                active_item_cursor: json!({}),
                purged_ephemeral_count: 62,
                purged_ephemeral_paths: raw_paths,
                committed_by_node: Some("node-p".into()),
                commit_reason: CommitReason::IdleSuspend,
                item_status: None,
                item_progress_pct: None,
                structured_outcome: None,
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 1,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(st1.purged_ephemeral_paths.len(), 50);
    assert_eq!(
        st1.purged_ephemeral_paths[0],
        "scripts/sync-data-vendors.sh"
    );
    assert_eq!(st1.purged_ephemeral_paths[1].chars().count(), 512);
    assert_eq!(st1.purged_ephemeral_paths[2], "tmp_extra/file_00.sh");

    let fetched = repo.get_state(&st1.state_id).await.unwrap();
    assert_eq!(fetched.purged_ephemeral_paths, st1.purged_ephemeral_paths);

    // Control-side / legacy NULL row decodes cleanly to empty Vec.
    let st2 = repo
        .commit_authoritative_state(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: 1,
                context_revision: 2,
                instance_token: tok,
                git_branch: "ws/WS-PURGE-ST/epoch-1".into(),
                git_commit_sha: sha1_hex('b'),
                context_digest_sha256: sha256_hex('b'),
                trigger_task_id: None,
                trigger_item_id: None,
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-p".into()),
                commit_reason: CommitReason::PeriodicSafepoint,
                item_status: None,
                item_progress_pct: None,
                structured_outcome: None,
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 2,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert!(st2.purged_ephemeral_paths.is_empty());

    let listed = repo.list_workspace_states(&ws.workspace_id).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert!(listed[0].purged_ephemeral_paths.is_empty());
    assert_eq!(listed[1].purged_ephemeral_paths.len(), 50);
}

#[tokio::test]
async fn commit_authoritative_state_clears_single_repo_dirty_count_and_preserves_on_none() {
    let tmp = TempDirGuard::new("taskflow_commit_dirty_single");
    let db_path = tmp.path().join("commit_dirty_single.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-d1".into()),
        name: "node-d1".into(),
        endpoint: "http://127.0.0.1:9232".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-DIRTY-S1".into()),
                name: "single dirty clear".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "test single repo dirty clear".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 128,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-d1".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (handed_ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-d1"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = handed_ws.instance_token.expect("instance_token");

    repo.update_workspace_data_repos_state(
        &ws.workspace_id,
        None,
        Some("master"),
        Some(&sha1_hex('1')),
        3,
        42,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .data_repo_dirty_count,
        3
    );

    // Legacy commit with `data_repo_dirty_count: None` preserves existing value.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 1,
            instance_token: tok.clone(),
            git_branch: "ws/WS-DIRTY-S1/epoch-1".into(),
            git_commit_sha: sha1_hex('a'),
            context_digest_sha256: sha256_hex('a'),
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-d1".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: Some("master".into()),
            data_repo_commit_sha: Some(sha1_hex('1')),
            data_repos_snapshot: vec![],
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .data_repo_dirty_count,
        3
    );

    // Authoritative commit with `Some(0)` clears dirty count atomically.
    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 2,
            instance_token: tok,
            git_branch: "ws/WS-DIRTY-S1/epoch-1".into(),
            git_commit_sha: sha1_hex('b'),
            context_digest_sha256: sha256_hex('b'),
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-d1".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: Some("master".into()),
            data_repo_commit_sha: Some(sha1_hex('2')),
            data_repos_snapshot: vec![],
            runtime_seq: 2,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: Some(0),
            data_repos_state: Vec::new(),
        },
    )
    .await
    .unwrap();
    let fresh = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(fresh.data_repo_dirty_count, 0);
    assert_eq!(
        fresh.data_repo_head_sha.as_deref(),
        Some(sha1_hex('2').as_str())
    );
}

#[tokio::test]
async fn commit_authoritative_state_updates_multi_repo_dirty_warning_and_preserves_disk() {
    let tmp = TempDirGuard::new("taskflow_commit_dirty_multi");
    let db_path = tmp.path().join("commit_dirty_multi.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-d2".into()),
        name: "node-d2".into(),
        endpoint: "http://127.0.0.1:9233".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-DIRTY-M1".into()),
                name: "multi dirty clear".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "test multi repo dirty clear".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 128,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let order = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("node-d2".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "qa".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (handed_ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &order.order_id,
            Some("node-d2"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = handed_ws.instance_token.expect("instance_token");

    repo.update_workspace_data_repos_state(
        &ws.workspace_id,
        None,
        Some("master"),
        Some(&sha1_hex('1')),
        2,
        42,
        Some(&[DataRepoRuntimeState {
            repo_id: "core".into(),
            mount_path: "core".into(),
            branch: Some("master".into()),
            head_sha: Some(sha1_hex('1')),
            dirty_count: 2,
            disk_used_mb: 42,
            archive_warning: Some("old warn".into()),
        }]),
    )
    .await
    .unwrap();

    repo.commit_authoritative_state(
        &ws.workspace_id,
        CommitWorkspaceStateRequest {
            epoch: 1,
            context_revision: 1,
            instance_token: tok,
            git_branch: "ws/WS-DIRTY-M1/epoch-1".into(),
            git_commit_sha: sha1_hex('c'),
            context_digest_sha256: sha256_hex('c'),
            trigger_task_id: None,
            trigger_item_id: None,
            active_item_cursor: json!({}),
            purged_ephemeral_count: 0,
            purged_ephemeral_paths: vec![],
            committed_by_node: Some("node-d2".into()),
            commit_reason: CommitReason::IdleSuspend,
            item_status: None,
            item_progress_pct: None,
            structured_outcome: None,
            guard_runs: vec![],
            item_error: None,
            data_repo_branch: Some("master".into()),
            data_repo_commit_sha: Some(sha1_hex('9')),
            data_repos_snapshot: vec![],
            runtime_seq: 1,
            item_status_already_reported: false,
            turn_changed_files: vec![],
            data_repo_dirty_count: None,
            data_repos_state: vec![DataRepoRuntimeState {
                repo_id: "CORE".into(),
                mount_path: "core".into(),
                branch: Some("master".into()),
                head_sha: Some(sha1_hex('9')),
                dirty_count: 0,
                disk_used_mb: 0,
                archive_warning: None,
            }],
        },
    )
    .await
    .unwrap();

    let fresh = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(fresh.data_repo_dirty_count, 0);
    assert_eq!(fresh.data_repos_state.len(), 1);
    let st = &fresh.data_repos_state[0];
    assert_eq!(st.dirty_count, 0);
    assert_eq!(st.archive_warning, None);
    assert_eq!(st.disk_used_mb, 42);
    assert_eq!(st.head_sha.as_deref(), Some(sha1_hex('9').as_str()));
}

#[tokio::test]
async fn paused_workspace_clears_busy_count_and_tracks_quiesce_activating_and_grace() {
    let tmp = TempDirGuard::new("taskflow_pause_busy");
    let db_path = tmp.path().join("pause_busy.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();

    let mk_node = |id: &str| CreateNodeRequest {
        node_id: Some(id.into()),
        name: id.into(),
        endpoint: format!("tunnel://{id}"),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 8,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            arch: "x86_64".into(),
            agent_version: "0.2.0-rc.96".into(),
            supports_idle_inplace_upgrade: true,
            ..Default::default()
        }),
    };
    repo.upsert_node(mk_node("n-pb-1")).await.unwrap();
    repo.upsert_node(mk_node("n-pb-2")).await.unwrap();
    repo.upsert_node(mk_node("n-pb-3")).await.unwrap();

    let mk_bound_ws = |ws_id: String, name: String, nid: String, init_status: WorkspaceStatus| {
        let repo = repo.clone();
        async move {
            let (ws, _) = repo
                .create_workspace(
                    CreateWorkspaceRequest {
                        workspace_id: Some(ws_id),
                        name,
                        owner_group: "dev".into(),
                        common_goal: "test".into(),
                        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                        git_source: GitRepoSource::BuiltinManaged {
                            base_ref: "main".into(),
                        },
                        default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                        allow_auto_plan_mutation: false,
                        priority: TaskPriority::P2,
                        required_slots: 1,
                        disk_quota_mb: 256,
                        affinity_tags: vec![],
                        routing_keywords: vec![],
                        assigned_node_id: Some(nid.clone()),
                        work_dir: None,
                        seed_files: vec![],
                        process_data_store: None,
                        resource_bindings: vec![],
                        governance_bindings: vec![],
                        default_acp_model: None,
                        default_acp_thought_level: None,
                        context_manifest: None,
                        auto_review_override: None,
                    },
                    None,
                )
                .await
                .unwrap();
            let ord = repo
                .create_migration_order(
                    &ws.workspace_id,
                    &MigrateWorkspaceRequest {
                        target_node_id: Some(nid.clone()),
                        mode: MigrationMode::ColdTakeover,
                        operator: "test".into(),
                        reason: "bind".into(),
                        force_takeover: false,
                    },
                )
                .await
                .unwrap();
            let (bound, _) = repo
                .atomic_handover_epoch(&ws.workspace_id, &ord.order_id, Some(&nid), init_status)
                .await
                .unwrap();
            bound
        }
    };

    // 1. Active workspace with RUNNING item -> busy_workspace_count == 1 (Active).
    let ws1 = mk_bound_ws(
        "WS-PB-1".into(),
        "Alpha WS".into(),
        "n-pb-1".into(),
        WorkspaceStatus::Active,
    )
    .await;
    let tok1 = ws1.instance_token.clone().unwrap();
    let (task1, item1, _) = repo
        .ensure_session_turn_item(
            &ws1.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "work",
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws1.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws1.current_epoch,
            instance_token: tok1.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task1.task_id.clone()),
            active_item_id: Some(item1.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE workspaces SET pending_interaction_json = ? WHERE workspace_id = ?")
        .bind(r#"{"interaction_id":"INT-1"}"#)
        .bind(&ws1.workspace_id)
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        1
    );
    let busy1 = repo.list_busy_workspaces_for_node("n-pb-1").await.unwrap();
    assert_eq!(busy1.len(), 1);
    assert_eq!(busy1[0].workspace_id, "WS-PB-1");
    assert_eq!(busy1[0].status, WorkspaceStatus::Active);
    assert!(!busy1[0].activating && !busy1[0].pause_quiescing);

    // 2. apply_workspace_action(Pause) -> WS PAUSED, item PAUSED, pending_interaction cleared, busy == 0.
    let ws1_paused = repo
        .apply_workspace_action(&ws1.workspace_id, WorkspaceAction::Pause, None, None)
        .await
        .unwrap();
    assert_eq!(ws1_paused.status, WorkspaceStatus::Paused);
    assert_eq!(
        repo.get_task_item(&item1.item_id).await.unwrap().status,
        TaskItemStatus::Paused
    );
    let pi_after: Option<Option<String>> = sqlx::query_scalar(
        "SELECT pending_interaction_json FROM workspaces WHERE workspace_id = ?",
    )
    .bind(&ws1.workspace_id)
    .fetch_optional(&pool)
    .await
    .unwrap();
    assert_eq!(pi_after, Some(None));
    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        0
    );

    // 3. Inject legacy RUNNING item under PAUSED workspace -> busy_workspace_count MUST stay 0.
    sqlx::query("UPDATE task_items SET status = 'RUNNING' WHERE item_id = ?")
        .bind(&item1.item_id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        0
    );
    assert!(
        repo.list_busy_workspaces_for_node("n-pb-1")
            .await
            .unwrap()
            .is_empty()
    );

    // 4. ControlPauseQuiescingGuard marks pause_quiescing=true until dropped.
    let pq_guard = repo.enter_workspace_pause_quiescing("n-pb-1", &ws1.workspace_id);
    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        1
    );
    let busy_pq = repo.list_busy_workspaces_for_node("n-pb-1").await.unwrap();
    assert_eq!(busy_pq.len(), 1);
    assert!(busy_pq[0].pause_quiescing);
    drop(pq_guard);
    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        0
    );

    // 5. ControlActivatingGuard on IDLE workspace -> busy == 1 (activating=true); drop -> 0.
    let ws_idle = mk_bound_ws(
        "WS-PB-IDLE".into(),
        "Idle WS".into(),
        "n-pb-1".into(),
        WorkspaceStatus::Idle,
    )
    .await;
    let act_guard = repo.enter_workspace_activating(&ws_idle.workspace_id);
    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        1
    );
    let busy_act = repo.list_busy_workspaces_for_node("n-pb-1").await.unwrap();
    assert_eq!(busy_act.len(), 1);
    assert_eq!(busy_act[0].workspace_id, "WS-PB-IDLE");
    assert!(busy_act[0].activating);
    drop(act_guard);
    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        0
    );

    // 6. Heartbeat activating_workspace_ids -> busy == 1 (activating=true); empty vec -> 0.
    repo.record_heartbeat(
        "n-pb-1",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: None,
            activating_workspace_ids: Some(vec!["WS-PB-IDLE".into()]),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        1
    );
    assert!(repo.list_busy_workspaces_for_node("n-pb-1").await.unwrap()[0].activating);
    repo.record_heartbeat(
        "n-pb-1",
        NodeHeartbeatRequest {
            report_seq: 2,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![],
            host_info: None,
            activating_workspace_ids: Some(vec![]),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_node("n-pb-1").await.unwrap().busy_workspace_count,
        0
    );

    // 7. Heartbeat recent_pause_quiesce_grace: 60s Active -> not fenced; 100s Active -> fenced; 10s Paused -> fenced immediately.
    let ts_60s = (chrono::Utc::now() - chrono::Duration::seconds(60)).to_rfc3339();
    sqlx::query("UPDATE workspaces SET updated_at = ? WHERE workspace_id = ?")
        .bind(&ts_60s)
        .bind(&ws1.workspace_id)
        .execute(&pool)
        .await
        .unwrap();
    let hb_60 = repo
        .record_heartbeat(
            "n-pb-1",
            NodeHeartbeatRequest {
                report_seq: 3,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 10.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws1.workspace_id.clone(),
                    epoch: ws1.current_epoch,
                    instance_token: tok1.clone(),
                    status: WorkspaceStatus::Active,
                    has_active_execution: true,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert!(
        hb_60.response.fenced_workspace_ids.is_empty(),
        "60s pause grace must NOT fence Active owner: {:?}",
        hb_60.response.fenced_workspace_ids
    );

    let ts_100s = (chrono::Utc::now() - chrono::Duration::seconds(100)).to_rfc3339();
    sqlx::query("UPDATE workspaces SET updated_at = ? WHERE workspace_id = ?")
        .bind(&ts_100s)
        .bind(&ws1.workspace_id)
        .execute(&pool)
        .await
        .unwrap();
    let hb_100 = repo
        .record_heartbeat(
            "n-pb-1",
            NodeHeartbeatRequest {
                report_seq: 4,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 10.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws1.workspace_id.clone(),
                    epoch: ws1.current_epoch,
                    instance_token: tok1.clone(),
                    status: WorkspaceStatus::Active,
                    has_active_execution: true,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hb_100.response.fenced_workspace_ids,
        vec![ws1.workspace_id.clone()]
    );

    let ts_10s = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
    sqlx::query("UPDATE workspaces SET updated_at = ? WHERE workspace_id = ?")
        .bind(&ts_10s)
        .bind(&ws1.workspace_id)
        .execute(&pool)
        .await
        .unwrap();
    let hb_paused_10 = repo
        .record_heartbeat(
            "n-pb-1",
            NodeHeartbeatRequest {
                report_seq: 5,
                cpu_usage_pct: 5.0,
                mem_usage_pct: 10.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                hosted_workspaces: vec![HostedWorkspaceReport {
                    workspace_id: ws1.workspace_id.clone(),
                    epoch: ws1.current_epoch,
                    instance_token: tok1,
                    status: WorkspaceStatus::Paused,
                    has_active_execution: false,
                    ..Default::default()
                }],
                host_info: None,
                activating_workspace_ids: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hb_paused_10.response.fenced_workspace_ids,
        vec![ws1.workspace_id.clone()]
    );

    // 8. patch_node(Offline) converges RUNNING item to PAUSED and returns refreshed view with busy == 0.
    let ws2 = mk_bound_ws(
        "WS-PB-OFF".into(),
        "Offline WS".into(),
        "n-pb-2".into(),
        WorkspaceStatus::Active,
    )
    .await;
    let tok2 = ws2.instance_token.clone().unwrap();
    let (task2, item2, _) = repo
        .ensure_session_turn_item(
            &ws2.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "work2",
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws2.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws2.current_epoch,
            instance_token: tok2,
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task2.task_id),
            active_item_id: Some(item2.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(20),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_node("n-pb-2").await.unwrap().busy_workspace_count,
        1
    );
    let off_view = repo
        .patch_node(
            "n-pb-2",
            PatchNodeRequest {
                admin_status: Some(NodeAdminStatus::Offline),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(off_view.busy_workspace_count, 0);
    assert_eq!(
        repo.get_task_item(&item2.item_id).await.unwrap().status,
        TaskItemStatus::Paused
    );

    // 9. set_workspace_status(Paused) converges RUNNING/AWAITING_INPUT items to PAUSED.
    let ws3 = mk_bound_ws(
        "WS-PB-SET".into(),
        "SetStatus WS".into(),
        "n-pb-3".into(),
        WorkspaceStatus::Active,
    )
    .await;
    let tok3 = ws3.instance_token.clone().unwrap();
    let (task3, item3, _) = repo
        .ensure_session_turn_item(
            &ws3.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "work3",
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws3.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws3.current_epoch,
            instance_token: tok3,
            status: Some(WorkspaceStatus::AwaitingInput),
            active_task_id: Some(task3.task_id),
            active_item_id: Some(item3.item_id.clone()),
            item_status: Some(TaskItemStatus::AwaitingInput),
            item_progress_pct: Some(50),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_node("n-pb-3").await.unwrap().busy_workspace_count,
        1
    );
    repo.set_workspace_status(&ws3.workspace_id, WorkspaceStatus::Paused, None)
        .await
        .unwrap();
    assert_eq!(
        repo.get_task_item(&item3.item_id).await.unwrap().status,
        TaskItemStatus::Paused
    );
    assert_eq!(
        repo.get_node("n-pb-3").await.unwrap().busy_workspace_count,
        0
    );

    pool.close().await;
}

#[tokio::test]
async fn heartbeat_pause_quiescing_and_deleted_or_terminal_guards_stay_busy() {
    let tmp = TempDirGuard::new("taskflow_hb_pq_guards");
    let db_path = tmp.path().join("hb_pq_guards.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();

    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-hb-pq".into()),
        name: "n-hb-pq".into(),
        endpoint: "tunnel://n-hb-pq".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 8,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo {
            os_family: "linux".into(),
            arch: "x86_64".into(),
            agent_version: "0.2.0-rc.96".into(),
            supports_idle_inplace_upgrade: true,
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    let mk_bound_ws = |ws_id: &str, name: &str, init_status: WorkspaceStatus| {
        let repo = repo.clone();
        let ws_id = ws_id.to_string();
        let name = name.to_string();
        async move {
            let (ws, _) = repo
                .create_workspace(
                    CreateWorkspaceRequest {
                        workspace_id: Some(ws_id),
                        name,
                        owner_group: "dev".into(),
                        common_goal: "test".into(),
                        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                        git_source: GitRepoSource::BuiltinManaged {
                            base_ref: "main".into(),
                        },
                        default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                        allow_auto_plan_mutation: false,
                        priority: TaskPriority::P2,
                        required_slots: 1,
                        disk_quota_mb: 256,
                        affinity_tags: vec![],
                        routing_keywords: vec![],
                        assigned_node_id: Some("n-hb-pq".into()),
                        work_dir: None,
                        seed_files: vec![],
                        process_data_store: None,
                        resource_bindings: vec![],
                        governance_bindings: vec![],
                        default_acp_model: None,
                        default_acp_thought_level: None,
                        context_manifest: None,
                        auto_review_override: None,
                    },
                    None,
                )
                .await
                .unwrap();
            let ord = repo
                .create_migration_order(
                    &ws.workspace_id,
                    &MigrateWorkspaceRequest {
                        target_node_id: Some("n-hb-pq".into()),
                        mode: MigrationMode::ColdTakeover,
                        operator: "test".into(),
                        reason: "bind".into(),
                        force_takeover: false,
                    },
                )
                .await
                .unwrap();
            let (bound, _) = repo
                .atomic_handover_epoch(
                    &ws.workspace_id,
                    &ord.order_id,
                    Some("n-hb-pq"),
                    init_status,
                )
                .await
                .unwrap();
            repo.update_migration_phase(
                &ord.order_id,
                MigrationPhase::Succeeded,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            bound
        }
    };

    let send_hb =
        |seq: i64, hosted: Vec<HostedWorkspaceReport>, activating_ids: Option<Vec<String>>| {
            let repo = repo.clone();
            async move {
                repo.record_heartbeat(
                    "n-hb-pq",
                    NodeHeartbeatRequest {
                        report_seq: seq,
                        cpu_usage_pct: 5.0,
                        mem_usage_pct: 10.0,
                        disk_total_mb: 50000,
                        disk_used_mb: 1000,
                        hosted_workspaces: hosted,
                        host_info: None,
                        activating_workspace_ids: activating_ids,
                    },
                )
                .await
                .unwrap()
            }
        };

    // F-02: PAUSED workspace within 95s grace with NO ControlPauseQuiescingGuard held.
    let ws1 = mk_bound_ws("WS-HBPQ-1", "HB Pause WS", WorkspaceStatus::Paused).await;
    let tok1 = ws1.instance_token.clone().unwrap();
    let hb1 = send_hb(
        1,
        vec![HostedWorkspaceReport {
            workspace_id: ws1.workspace_id.clone(),
            epoch: ws1.current_epoch,
            instance_token: tok1.clone(),
            status: WorkspaceStatus::Active,
            has_active_execution: true,
            ..Default::default()
        }],
        None,
    )
    .await;
    assert!(hb1.response.fenced_workspace_ids.is_empty());
    // Must NOT feed back into is_workspace_pause_quiescing_on_node (would prevent >95s fencing).
    assert!(!repo.is_workspace_pause_quiescing_on_node("n-hb-pq", &ws1.workspace_id));
    let busy1 = repo.list_busy_workspaces_for_node("n-hb-pq").await.unwrap();
    assert_eq!(busy1.len(), 1);
    assert_eq!(busy1[0].workspace_id, ws1.workspace_id);
    assert!(busy1[0].pause_quiescing);
    assert!(!busy1[0].activating);
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        1
    );

    // Heartbeat with Idle & has_active_execution=false clears heartbeat_pause_quiescing_by_node.
    let hb2 = send_hb(
        2,
        vec![HostedWorkspaceReport {
            workspace_id: ws1.workspace_id.clone(),
            epoch: ws1.current_epoch,
            instance_token: tok1.clone(),
            status: WorkspaceStatus::Idle,
            has_active_execution: false,
            ..Default::default()
        }],
        None,
    )
    .await;
    assert!(hb2.response.fenced_workspace_ids.is_empty());
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        0
    );

    // Re-enter heartbeat pause_quiescing within 60s grace, then expire past 95s -> fenced & cleared.
    let ts_60s = (chrono::Utc::now() - chrono::Duration::seconds(60)).to_rfc3339();
    sqlx::query("UPDATE workspaces SET updated_at = ? WHERE workspace_id = ?")
        .bind(&ts_60s)
        .bind(&ws1.workspace_id)
        .execute(&pool)
        .await
        .unwrap();
    let _ = send_hb(
        3,
        vec![HostedWorkspaceReport {
            workspace_id: ws1.workspace_id.clone(),
            epoch: ws1.current_epoch,
            instance_token: tok1.clone(),
            status: WorkspaceStatus::Active,
            has_active_execution: true,
            ..Default::default()
        }],
        None,
    )
    .await;
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        1
    );

    let ts_100s = (chrono::Utc::now() - chrono::Duration::seconds(100)).to_rfc3339();
    sqlx::query("UPDATE workspaces SET updated_at = ? WHERE workspace_id = ?")
        .bind(&ts_100s)
        .bind(&ws1.workspace_id)
        .execute(&pool)
        .await
        .unwrap();
    let hb4 = send_hb(
        4,
        vec![HostedWorkspaceReport {
            workspace_id: ws1.workspace_id.clone(),
            epoch: ws1.current_epoch,
            instance_token: tok1.clone(),
            status: WorkspaceStatus::Active,
            has_active_execution: true,
            ..Default::default()
        }],
        None,
    )
    .await;
    assert_eq!(
        hb4.response.fenced_workspace_ids,
        vec![ws1.workspace_id.clone()]
    );
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        0
    );

    // Re-enter heartbeat pause_quiescing, then sweep_node_health(Unreachable) clears it.
    let ts_10s = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
    sqlx::query("UPDATE workspaces SET updated_at = ? WHERE workspace_id = ?")
        .bind(&ts_10s)
        .bind(&ws1.workspace_id)
        .execute(&pool)
        .await
        .unwrap();
    let _ = send_hb(
        5,
        vec![HostedWorkspaceReport {
            workspace_id: ws1.workspace_id.clone(),
            epoch: ws1.current_epoch,
            instance_token: tok1.clone(),
            status: WorkspaceStatus::Active,
            has_active_execution: true,
            ..Default::default()
        }],
        None,
    )
    .await;
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        1
    );
    let ts_stale_hb = (chrono::Utc::now() - chrono::Duration::seconds(120)).to_rfc3339();
    sqlx::query("UPDATE worker_nodes SET last_heartbeat_at = ? WHERE node_id = ?")
        .bind(&ts_stale_hb)
        .bind("n-hb-pq")
        .execute(&pool)
        .await
        .unwrap();
    let transitions = repo.sweep_node_health(30, 60).await.unwrap();
    assert!(
        transitions
            .iter()
            .any(|t| t.node_id == "n-hb-pq" && t.new_health == NodeHealthStatus::Unreachable)
    );
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        0
    );

    // Recover node health before binding additional workspaces in F-03 assertions.
    let _ = send_hb(6, vec![], None).await;

    // F-03 (node_rows branch): COMPLETED workspace assigned to node stays busy while pq or act guard is active.
    let ws_done = mk_bound_ws("WS-HBPQ-DONE", "Done WS", WorkspaceStatus::Completed).await;
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        0
    );
    {
        let _pq = repo.enter_workspace_pause_quiescing("n-hb-pq", &ws_done.workspace_id);
        let b = repo.list_busy_workspaces_for_node("n-hb-pq").await.unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].workspace_id, ws_done.workspace_id);
        assert_eq!(b[0].status, WorkspaceStatus::Completed);
        assert!(b[0].pause_quiescing);
        assert!(!b[0].activating);
    }
    {
        let _act = repo.enter_workspace_activating(&ws_done.workspace_id);
        let b = repo.list_busy_workspaces_for_node("n-hb-pq").await.unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].workspace_id, ws_done.workspace_id);
        assert!(b[0].activating);
        assert!(!b[0].pause_quiescing);
    }
    let _ = send_hb(7, vec![], Some(vec![ws_done.workspace_id.clone()])).await;
    {
        let b = repo.list_busy_workspaces_for_node("n-hb-pq").await.unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].workspace_id, ws_done.workspace_id);
        assert!(b[0].activating);
    }
    let _ = send_hb(8, vec![], Some(vec![])).await;
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        0
    );

    // F-03 (extra_ids existing-row branch): UNBOUND workspace (assigned_node_id=NULL) stays busy while pq or hb_act active.
    sqlx::query(
        "UPDATE workspaces SET status = 'UNBOUND', assigned_node_id = NULL WHERE workspace_id = ?",
    )
    .bind(&ws_done.workspace_id)
    .execute(&pool)
    .await
    .unwrap();
    {
        let _pq = repo.enter_workspace_pause_quiescing("n-hb-pq", &ws_done.workspace_id);
        let b = repo.list_busy_workspaces_for_node("n-hb-pq").await.unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].workspace_id, ws_done.workspace_id);
        assert_eq!(b[0].status, WorkspaceStatus::Unbound);
        assert!(b[0].pause_quiescing);
        assert!(!b[0].activating);
    }
    let _ = send_hb(9, vec![], Some(vec![ws_done.workspace_id.clone()])).await;
    {
        let b = repo.list_busy_workspaces_for_node("n-hb-pq").await.unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].workspace_id, ws_done.workspace_id);
        assert_eq!(b[0].status, WorkspaceStatus::Unbound);
        assert!(b[0].activating);
    }
    let _ = send_hb(10, vec![], Some(vec![])).await;
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        0
    );

    // F-03 (extra_ids deleted-row branch): deleted workspace stays busy while pq (and/or hb_act) active.
    let ws_del = mk_bound_ws("WS-HBPQ-DEL", "Del WS", WorkspaceStatus::Paused).await;
    let pq_del = repo.enter_workspace_pause_quiescing("n-hb-pq", &ws_del.workspace_id);
    repo.delete_workspace(&ws_del.workspace_id).await.unwrap();
    {
        let b = repo.list_busy_workspaces_for_node("n-hb-pq").await.unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].workspace_id, ws_del.workspace_id);
        assert_eq!(b[0].name, ws_del.workspace_id);
        assert_eq!(b[0].status, WorkspaceStatus::Paused);
        assert!(b[0].pause_quiescing);
        assert!(!b[0].activating);
    }
    let _ = send_hb(11, vec![], Some(vec![ws_del.workspace_id.clone()])).await;
    {
        let b = repo.list_busy_workspaces_for_node("n-hb-pq").await.unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].workspace_id, ws_del.workspace_id);
        assert_eq!(b[0].name, ws_del.workspace_id);
        assert!(b[0].pause_quiescing);
        assert!(b[0].activating);
    }
    drop(pq_del);
    let _ = send_hb(12, vec![], Some(vec![])).await;
    assert_eq!(
        repo.get_node("n-hb-pq").await.unwrap().busy_workspace_count,
        0
    );

    pool.close().await;
}

#[tokio::test]
async fn late_task_outcome_finalizes_same_active_session_idle_item_and_heals_orphaned_single_turn()
{
    let tmp = TempDirGuard::new("taskflow_late_single_turn");
    let db_path = tmp.path().join("late_st.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();

    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-lst".into()),
        name: "n-lst".into(),
        endpoint: "tunnel://n-lst".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 8,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-LST".into()),
                name: "Late ST".into(),
                owner_group: "dev".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-lst".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-lst".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-lst"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Draft Tasks".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let mk_st = |id: &str, step: u32| CreateTaskItemRequest {
        item_id: Some(id.into()),
        step_index: Some(step),
        depends_on: vec![],
        name: id.into(),
        exec_type: "PROCESS".into(),
        driver_mode: ExecutionDriverMode::AcpAgent,
        driver_config: Some(json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": "SINGLE_TURN",
            "prompt": "work",
        })),
        exec_command: String::new(),
        quiesce_hook_cmd: None,
        env_overrides: BTreeMap::new(),
        resumable: true,
        cross_platform: true,
    };

    // (a) SingleTurn item enters pre_checkpoint SESSION_IDLE (99%) at runtime_seq=5 with ws.active_item_id=Some(item1).
    let item1 = repo
        .create_task_item(&ws.workspace_id, &task.task_id, mk_st("ITM-LST-1", 1))
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item1.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(10),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 4,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item1.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 5,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();

    // (b) Heartbeat bumps ws.runtime_seq to 6 while ws.active_item_id remains Some(item1).
    repo.record_heartbeat(
        "n-lst",
        NodeHeartbeatRequest {
            report_seq: 2,
            cpu_usage_pct: 1.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            hosted_workspaces: vec![HostedWorkspaceReport {
                workspace_id: ws.workspace_id.clone(),
                epoch: ws.current_epoch,
                instance_token: tok.clone(),
                status: WorkspaceStatus::Idle,
                runtime_seq: 6,
                ..Default::default()
            }],
            host_info: None,
            activating_workspace_ids: None,
        },
    )
    .await
    .unwrap();
    let ws_bumped = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_bumped.runtime_seq, 6);
    assert_eq!(
        ws_bumped.active_item_id.as_deref(),
        Some(item1.item_id.as_str())
    );

    // (c) Late TASK_OUTCOME (runtime_seq=5 < 6) MUST still finalize the same active SESSION_IDLE item!
    let (_st, applied) = repo
        .commit_authoritative_state_with_item_applied(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: 1,
                instance_token: tok.clone(),
                git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
                git_commit_sha: sha1_hex('a'),
                context_digest_sha256: sha256_hex('a'),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item1.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("n-lst".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({ "response_preview": "finalized late" })),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 5,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert!(applied, "late TASK_OUTCOME must finalize SESSION_IDLE item");
    let item1_done = repo.get_task_item(&item1.item_id).await.unwrap();
    assert_eq!(item1_done.status, TaskItemStatus::Completed);
    assert_eq!(item1_done.progress_pct, 100);
    assert!(!item1_done.is_blocking_serial_dispatch());
    assert_eq!(
        item1_done
            .structured_outcome
            .as_ref()
            .and_then(|v| v.get("response_preview"))
            .and_then(|v| v.as_str()),
        Some("finalized late")
    );

    // (d) Safety: a RUNNING item matching ws.active_item_id still rejects stale runtime_seq TASK_OUTCOME.
    let item_run = repo
        .create_task_item(&ws.workspace_id, &task.task_id, mk_st("ITM-LST-RUN", 2))
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Active),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_run.item_id.clone()),
            item_status: Some(TaskItemStatus::Running),
            item_progress_pct: Some(20),
            pending_interaction: None,
            clear_pending_interaction: false,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 8,
            pre_checkpoint: false,
        },
    )
    .await
    .unwrap();
    let (_st_run, run_applied) = repo
        .commit_authoritative_state_with_item_applied(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: 2,
                instance_token: tok.clone(),
                git_branch: format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch),
                git_commit_sha: sha1_hex('b'),
                context_digest_sha256: sha256_hex('b'),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item_run.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("n-lst".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({ "response_preview": "stale" })),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                runtime_seq: 7,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                data_repo_dirty_count: None,
                data_repos_state: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert!(
        !run_applied,
        "stale TASK_OUTCOME must not complete active RUNNING item"
    );
    assert_eq!(
        repo.get_task_item(&item_run.item_id).await.unwrap().status,
        TaskItemStatus::Running
    );

    // (e) Self-heal: in-flight SingleTurn SESSION_IDLE without TASK_OUTCOME state row is NOT healed;
    //     once a matching TASK_OUTCOME state row exists with committed_at >= updated_at, it IS healed.
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_run.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 9,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    // Backdate item_run.updated_at slightly earlier than the rev=2 state row to simulate a pre-fix orphan,
    // first testing while no matching rev>=update row exists (rev=2 committed_at is older? force older timestamp first).
    sqlx::query(
        "DELETE FROM authoritative_workspace_states WHERE workspace_id = ? AND trigger_item_id = ?",
    )
    .bind(&ws.workspace_id)
    .bind(&item_run.item_id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        repo.heal_orphaned_single_turn_session_idle_items(&ws.workspace_id)
            .await
            .unwrap(),
        0
    );
    let committed_ts = (chrono::Utc::now() + chrono::Duration::seconds(2)).to_rfc3339();
    sqlx::query(
        r#"
        INSERT INTO authoritative_workspace_states (
            state_id, workspace_id, parent_state_id, epoch, context_revision,
            git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
            trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
            purged_ephemeral_paths_json, committed_by_node, commit_reason,
            data_repo_branch, data_repo_commit_sha, data_repos_snapshot_json, committed_at
        ) VALUES ('ST-ORPHAN-1', ?, NULL, ?, 3, 'main', ?, ?, ?, ?, '{}', 0, NULL, 'n-lst', 'TASK_OUTCOME', NULL, NULL, NULL, ?)
        "#,
    )
    .bind(&ws.workspace_id)
    .bind(ws.current_epoch)
    .bind(sha1_hex('c'))
    .bind(sha256_hex('c'))
    .bind(&task.task_id)
    .bind(&item_run.item_id)
    .bind(&committed_ts)
    .execute(&pool)
    .await
    .unwrap();

    // Calling ensure_session_turn_item triggers the built-in self-heal seamlessly.
    let (_t, _it, _, _, _) = repo
        .ensure_session_turn_item_for_queued_turn(
            &ws.workspace_id,
            "main",
            "agy",
            AcpPermissionMode::AutoInWorkspace,
            "继续处理",
            None,
            None,
            &[],
            None,
            None,
        )
        .await
        .unwrap();
    let item_healed = repo.get_task_item(&item_run.item_id).await.unwrap();
    assert_eq!(item_healed.status, TaskItemStatus::Completed);
    assert_eq!(item_healed.progress_pct, 100);
    assert!(!item_healed.is_blocking_serial_dispatch());

    pool.close().await;
}

#[tokio::test]
async fn heal_orphaned_single_turn_handles_cross_epoch_model_patch_and_fractional_timestamps() {
    let tmp = TempDirGuard::new("taskflow_heal_f02");
    let db_path = tmp.path().join("heal_f02.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();

    for nid in ["n-hf2-a", "n-hf2-b"] {
        repo.upsert_node(CreateNodeRequest {
            node_id: Some(nid.into()),
            name: nid.into(),
            endpoint: format!("tunnel://{nid}"),
            zone: "AZ-1".into(),
            capability_tags: vec!["acp:agy".into()],
            max_slots: 8,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo::default()),
        })
        .await
        .unwrap();
    }
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-HF2".into()),
                name: "Heal F02".into(),
                owner_group: "dev".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-hf2-a".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord1 = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-hf2-a".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord1.order_id,
            Some("n-hf2-a"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &ord1.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(ws.current_epoch, 1);
    let tok1 = ws.instance_token.clone().unwrap();

    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Draft Tasks".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let mk_acp = |id: &str, step: u32, mode: &str| CreateTaskItemRequest {
        item_id: Some(id.into()),
        step_index: Some(step),
        depends_on: vec![],
        name: id.into(),
        exec_type: "PROCESS".into(),
        driver_mode: ExecutionDriverMode::AcpAgent,
        driver_config: Some(json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": mode,
            "prompt": "work",
        })),
        exec_command: String::new(),
        quiesce_hook_cmd: None,
        env_overrides: Default::default(),
        resumable: true,
        cross_platform: true,
    };

    // (1) Cross-epoch migration (epoch 1 -> 2) still heals orphaned SingleTurn SESSION_IDLE.
    let item_cross = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp("ITM-HF2-CROSS", 1, "SINGLE_TURN"),
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: 1,
            instance_token: tok1.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_cross.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_task_item(&item_cross.item_id)
            .await
            .unwrap()
            .status,
        TaskItemStatus::SessionIdle
    );
    let ts_future = (chrono::Utc::now() + chrono::Duration::seconds(2)).to_rfc3339();
    sqlx::query(
        r#"
        INSERT INTO authoritative_workspace_states (
            state_id, workspace_id, parent_state_id, epoch, context_revision,
            git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
            trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
            purged_ephemeral_paths_json, committed_by_node, commit_reason,
            data_repo_branch, data_repo_commit_sha, data_repos_snapshot_json, committed_at
        ) VALUES ('ST-HF2-CROSS', ?, NULL, 1, 1, 'main', ?, ?, ?, ?, '{}', 0, NULL, 'n-hf2-a', 'TASK_OUTCOME', NULL, NULL, NULL, ?)
        "#,
    )
    .bind(&ws.workspace_id)
    .bind(sha1_hex('a'))
    .bind(sha256_hex('a'))
    .bind(&task.task_id)
    .bind(&item_cross.item_id)
    .bind(&ts_future)
    .execute(&pool)
    .await
    .unwrap();

    let ord2 = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-hf2-b".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "cross-epoch".into(),
                force_takeover: true,
            },
        )
        .await
        .unwrap();
    let (ws2, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord2.order_id,
            Some("n-hf2-b"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &ord2.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(ws2.current_epoch, 2);
    let tok2 = ws2.instance_token.clone().unwrap();
    assert_eq!(
        repo.get_task_item(&item_cross.item_id)
            .await
            .unwrap()
            .status,
        TaskItemStatus::SessionIdle
    );
    assert_eq!(
        repo.heal_orphaned_single_turn_session_idle_items(&ws.workspace_id)
            .await
            .unwrap(),
        1
    );
    let cross_healed = repo.get_task_item(&item_cross.item_id).await.unwrap();
    assert_eq!(cross_healed.status, TaskItemStatus::Completed);
    assert_eq!(cross_healed.progress_pct, 100);

    // (2) Fractional-second timestamps compare chronologically rather than lexicographically.
    let item_frac = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp("ITM-HF2-FRAC", 2, "SINGLE_TURN"),
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: 2,
            instance_token: tok2.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_frac.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 2,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE task_items SET updated_at = '2026-12-22T07:01:20Z' WHERE item_id = ?")
        .bind(&item_frac.item_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        r#"
        INSERT INTO authoritative_workspace_states (
            state_id, workspace_id, parent_state_id, epoch, context_revision,
            git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
            trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
            purged_ephemeral_paths_json, committed_by_node, commit_reason,
            data_repo_branch, data_repo_commit_sha, data_repos_snapshot_json, committed_at
        ) VALUES ('ST-HF2-FRAC', ?, NULL, 2, 2, 'main', ?, ?, ?, ?, '{}', 0, NULL, 'n-hf2-b', 'TASK_OUTCOME', NULL, NULL, NULL, '2026-12-22T07:01:19.900Z')
        "#,
    )
    .bind(&ws.workspace_id)
    .bind(sha1_hex('b'))
    .bind(sha256_hex('b'))
    .bind(&task.task_id)
    .bind(&item_frac.item_id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        repo.heal_orphaned_single_turn_session_idle_items(&ws.workspace_id)
            .await
            .unwrap(),
        0,
        "older fractional committed_at must not heal"
    );
    sqlx::query(
        "UPDATE authoritative_workspace_states SET committed_at = '2026-12-22T07:01:20.500Z' WHERE state_id = 'ST-HF2-FRAC'",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        repo.heal_orphaned_single_turn_session_idle_items(&ws.workspace_id)
            .await
            .unwrap(),
        1,
        "newer fractional committed_at must heal even though '.' < 'Z'"
    );
    assert_eq!(
        repo.get_task_item(&item_frac.item_id).await.unwrap().status,
        TaskItemStatus::Completed
    );

    // (3) patch_workspace skips SingleTurn SESSION_IDLE while still updating MultiTurn SESSION_IDLE.
    let item_st = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp("ITM-HF2-ST", 3, "SINGLE_TURN"),
        )
        .await
        .unwrap();
    let item_mt = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp("ITM-HF2-MT", 4, "MULTI_TURN"),
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: 2,
            instance_token: tok2,
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(item_st.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 3,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE task_items SET updated_at = '2026-12-22T07:01:20Z' WHERE item_id = ?")
        .bind(&item_st.item_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE task_items SET status = 'SESSION_IDLE', updated_at = '2026-12-22T07:01:20Z' WHERE item_id = ?",
    )
    .bind(&item_mt.item_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"
        INSERT INTO authoritative_workspace_states (
            state_id, workspace_id, parent_state_id, epoch, context_revision,
            git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
            trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
            purged_ephemeral_paths_json, committed_by_node, commit_reason,
            data_repo_branch, data_repo_commit_sha, data_repos_snapshot_json, committed_at
        ) VALUES ('ST-HF2-ST', ?, NULL, 2, 3, 'main', ?, ?, ?, ?, '{}', 0, NULL, 'n-hf2-b', 'TASK_OUTCOME', NULL, NULL, NULL, '2026-12-22T07:01:21Z')
        "#,
    )
    .bind(&ws.workspace_id)
    .bind(sha1_hex('c'))
    .bind(sha256_hex('c'))
    .bind(&task.task_id)
    .bind(&item_st.item_id)
    .execute(&pool)
    .await
    .unwrap();
    let st_before = repo.get_task_item(&item_st.item_id).await.unwrap();
    repo.patch_workspace(
        &ws.workspace_id,
        PatchWorkspaceRequest {
            default_acp_model: Some("gemini-test-model".into()),
            default_acp_thought_level: Some("HIGH".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let st_after = repo.get_task_item(&item_st.item_id).await.unwrap();
    let mt_after = repo.get_task_item(&item_mt.item_id).await.unwrap();
    assert_eq!(st_after.updated_at, st_before.updated_at);
    assert_eq!(st_after.driver_config, st_before.driver_config);
    assert_eq!(
        mt_after.acp_driver_config().unwrap().model.as_deref(),
        Some("gemini-test-model")
    );
    assert_eq!(
        mt_after
            .acp_driver_config()
            .unwrap()
            .thought_level
            .as_deref(),
        Some("HIGH")
    );
    assert_eq!(
        repo.heal_orphaned_single_turn_session_idle_items(&ws.workspace_id)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        repo.get_task_item(&item_st.item_id).await.unwrap().status,
        TaskItemStatus::Completed
    );
    assert_eq!(
        repo.get_task_item(&item_mt.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );

    pool.close().await;
}

#[tokio::test]
async fn session_idle_config_option_and_autofix_clear_skip_single_turn_and_heartbeat_heals_drifted_or_missing_outcome()
 {
    let tmp = TempDirGuard::new("taskflow_heal_f01_f02");
    let db_path = tmp.path().join("heal_f01_f02.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();

    repo.upsert_node(CreateNodeRequest {
        node_id: Some("n-hf12".into()),
        name: "n-hf12".into(),
        endpoint: "tunnel://n-hf12".into(),
        zone: "AZ-1".into(),
        capability_tags: vec!["acp:agy".into()],
        max_slots: 8,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
        host_info: Some(HostInfo::default()),
    })
    .await
    .unwrap();
    let (ws, _) = repo
        .create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some("WS-HF12".into()),
                name: "Heal F01 F02".into(),
                owner_group: "dev".into(),
                common_goal: "test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: Some("n-hf12".into()),
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    let ord = repo
        .create_migration_order(
            &ws.workspace_id,
            &MigrateWorkspaceRequest {
                target_node_id: Some("n-hf12".into()),
                mode: MigrationMode::ColdTakeover,
                operator: "test".into(),
                reason: "bind".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (ws, _) = repo
        .atomic_handover_epoch(
            &ws.workspace_id,
            &ord.order_id,
            Some("n-hf12"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
    repo.update_migration_phase(
        &ord.order_id,
        MigrationPhase::Succeeded,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let tok = ws.instance_token.clone().unwrap();

    let task = repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: None,
                seq_order: Some(1),
                name: "Draft Tasks".into(),
                goal_description: "test".into(),
                priority: TaskPriority::P2,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let mk_acp_autofix = |id: &str, step: u32, mode: &str| CreateTaskItemRequest {
        item_id: Some(id.into()),
        step_index: Some(step),
        depends_on: vec![],
        name: id.into(),
        exec_type: "PROCESS".into(),
        driver_mode: ExecutionDriverMode::AcpAgent,
        driver_config: Some(json!({
            "agent_profile": "agy",
            "session_key": "main",
            "session_mode": mode,
            "prompt": "work",
            "guard_auto_fix": {
                "round": 1,
                "max_rounds": 2,
                "failed_rule_ids": ["r1"],
                "source_turn_count": 1,
            },
            "review_auto_fix": {
                "cycle_id": "RCY-1",
                "round": 1,
                "max_rounds": 2,
                "blocking_finding_ids": ["F-01"],
                "p0_count": 0,
                "p1_count": 1,
                "p2_count": 0,
                "source_turn_count": 1,
            },
        })),
        exec_command: String::new(),
        quiesce_hook_cmd: None,
        env_overrides: Default::default(),
        resumable: true,
        cross_platform: true,
    };

    // (1) [F-01]: update_session_idle_item_config_option & clear_session_item_*_auto_fix skip SingleTurn SESSION_IDLE.
    let st_cfg = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_autofix("ITM-HF12-ST-CFG", 1, "SINGLE_TURN"),
        )
        .await
        .unwrap();
    let mt_cfg = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_autofix("ITM-HF12-MT-CFG", 2, "MULTI_TURN"),
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(st_cfg.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 1,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE task_items SET updated_at = '2026-12-22T07:01:20Z' WHERE item_id = ?")
        .bind(&st_cfg.item_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE task_items SET status = 'SESSION_IDLE', updated_at = '2026-12-22T07:01:20Z' WHERE item_id = ?",
    )
    .bind(&mt_cfg.item_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"
        INSERT INTO authoritative_workspace_states (
            state_id, workspace_id, parent_state_id, epoch, context_revision,
            git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
            trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
            purged_ephemeral_paths_json, committed_by_node, commit_reason,
            data_repo_branch, data_repo_commit_sha, data_repos_snapshot_json, committed_at
        ) VALUES ('ST-HF12-CFG', ?, NULL, ?, 1, 'main', ?, ?, ?, ?, '{}', 0, NULL, 'n-hf12', 'TASK_OUTCOME', NULL, NULL, NULL, '2026-12-22T07:01:21Z')
        "#,
    )
    .bind(&ws.workspace_id)
    .bind(ws.current_epoch)
    .bind(sha1_hex('a'))
    .bind(sha256_hex('a'))
    .bind(&task.task_id)
    .bind(&st_cfg.item_id)
    .execute(&pool)
    .await
    .unwrap();
    let st_before = repo.get_task_item(&st_cfg.item_id).await.unwrap();
    assert_eq!(
        repo.update_session_idle_item_config_option(
            &ws.workspace_id,
            "main",
            "model",
            "gemini-pro-x"
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        repo.update_session_idle_item_config_option(
            &ws.workspace_id,
            "main",
            "thought_level",
            "HIGH"
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        repo.clear_session_item_guard_auto_fix(&ws.workspace_id, None, "main")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        repo.clear_session_item_review_auto_fix(&ws.workspace_id, None, "main")
            .await
            .unwrap(),
        1
    );
    let st_after = repo.get_task_item(&st_cfg.item_id).await.unwrap();
    let mt_after = repo.get_task_item(&mt_cfg.item_id).await.unwrap();
    assert_eq!(st_after.updated_at, st_before.updated_at);
    assert_eq!(st_after.driver_config, st_before.driver_config);
    let mt_cfg_parsed = mt_after.acp_driver_config().unwrap();
    assert_eq!(mt_cfg_parsed.model.as_deref(), Some("gemini-pro-x"));
    assert_eq!(mt_cfg_parsed.thought_level.as_deref(), Some("HIGH"));
    assert!(mt_cfg_parsed.guard_auto_fix.is_none());
    assert!(mt_cfg_parsed.review_auto_fix.is_none());
    assert_eq!(
        repo.heal_orphaned_single_turn_session_idle_items(&ws.workspace_id)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        repo.get_task_item(&st_cfg.item_id).await.unwrap().status,
        TaskItemStatus::Completed
    );
    assert_eq!(
        repo.get_task_item(&st_cfg.item_id)
            .await
            .unwrap()
            .progress_pct,
        100
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .active_item_id,
        None
    );
    assert_eq!(
        repo.get_task_item(&mt_cfg.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );

    // (2a) [F-02]: Idle heartbeat heals drifted updated_at SingleTurn SESSION_IDLE with TASK_OUTCOME,
    //      while busy or stale heartbeats leave it untouched.
    let st_drift = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_autofix("ITM-HF12-DRIFT", 3, "SINGLE_TURN"),
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(st_drift.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 5,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE task_items SET updated_at = '2026-12-22T08:00:00Z' WHERE item_id = ?")
        .bind(&st_drift.item_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        r#"
        INSERT INTO authoritative_workspace_states (
            state_id, workspace_id, parent_state_id, epoch, context_revision,
            git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
            trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
            purged_ephemeral_paths_json, committed_by_node, commit_reason,
            data_repo_branch, data_repo_commit_sha, data_repos_snapshot_json, committed_at
        ) VALUES ('ST-HF12-DRIFT', ?, NULL, ?, 2, 'main', ?, ?, ?, ?, '{}', 0, NULL, 'n-hf12', 'TASK_OUTCOME', NULL, NULL, NULL, '2026-12-22T07:59:00Z')
        "#,
    )
    .bind(&ws.workspace_id)
    .bind(ws.current_epoch)
    .bind(sha1_hex('b'))
    .bind(sha256_hex('b'))
    .bind(&task.task_id)
    .bind(&st_drift.item_id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        repo.heal_orphaned_single_turn_session_idle_items(&ws.workspace_id)
            .await
            .unwrap(),
        0,
        "conservative heal skips drifted updated_at > committed_at"
    );
    let send_hb = |seq: i64, runtime_seq: u64, has_active_execution: bool| {
        let ws_id = ws.workspace_id.clone();
        let tok = tok.clone();
        let epoch = ws.current_epoch;
        let repo = repo.clone();
        async move {
            repo.record_heartbeat(
                "n-hf12",
                NodeHeartbeatRequest {
                    report_seq: seq,
                    cpu_usage_pct: 2.0,
                    mem_usage_pct: 8.0,
                    disk_total_mb: 50000,
                    disk_used_mb: 1000,
                    hosted_workspaces: vec![HostedWorkspaceReport {
                        workspace_id: ws_id,
                        epoch,
                        instance_token: tok,
                        status: WorkspaceStatus::Idle,
                        active_item_id: None,
                        local_context_revision: 2,
                        local_head_sha: None,
                        has_active_execution,
                        runtime_seq,
                        ..Default::default()
                    }],
                    host_info: None,
                    activating_workspace_ids: None,
                },
            )
            .await
            .unwrap();
        }
    };
    send_hb(1, 5, true).await;
    assert_eq!(
        repo.get_task_item(&st_drift.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle,
        "busy heartbeat must not heal"
    );
    send_hb(2, 4, false).await;
    assert_eq!(
        repo.get_task_item(&st_drift.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle,
        "stale runtime_seq heartbeat must not heal"
    );
    send_hb(3, 5, false).await;
    let drift_healed = repo.get_task_item(&st_drift.item_id).await.unwrap();
    assert_eq!(drift_healed.status, TaskItemStatus::Completed);
    assert_eq!(drift_healed.progress_pct, 100);
    assert_eq!(
        repo.get_workspace(&ws.workspace_id)
            .await
            .unwrap()
            .active_item_id,
        None
    );
    assert_eq!(
        repo.get_workspace(&ws.workspace_id).await.unwrap().status,
        WorkspaceStatus::Idle
    );
    assert_eq!(
        repo.get_task_item(&mt_cfg.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );

    // (2b) [F-02]: Idle heartbeat marks SingleTurn SESSION_IDLE with missing TASK_OUTCOME as FAILED -> BLOCKED.
    let st_miss = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_autofix("ITM-HF12-MISS", 4, "SINGLE_TURN"),
        )
        .await
        .unwrap();
    repo.report_workspace_status(
        &ws.workspace_id,
        ReportWorkspaceStatusRequest {
            epoch: ws.current_epoch,
            instance_token: tok.clone(),
            status: Some(WorkspaceStatus::Idle),
            active_task_id: Some(task.task_id.clone()),
            active_item_id: Some(st_miss.item_id.clone()),
            item_status: Some(TaskItemStatus::Completed),
            item_progress_pct: Some(100),
            pending_interaction: None,
            clear_pending_interaction: true,
            last_error: None,
            disk_quota_exceeded: false,
            runtime_seq: 6,
            pre_checkpoint: true,
        },
    )
    .await
    .unwrap();
    send_hb(4, 6, false).await;
    assert_eq!(
        repo.get_task_item(&st_miss.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle,
        "fresh missing-outcome SESSION_IDLE within 30s grace must not be failed immediately"
    );
    let past_grace = (chrono::Utc::now() - chrono::Duration::seconds(60))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    sqlx::query("UPDATE task_items SET updated_at = ? WHERE item_id = ?")
        .bind(&past_grace)
        .bind(&st_miss.item_id)
        .execute(&pool)
        .await
        .unwrap();
    send_hb(5, 6, true).await;
    assert_eq!(
        repo.get_task_item(&st_miss.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle,
        "busy heartbeat must not fail even past 30s grace"
    );
    send_hb(6, 6, false).await;
    let miss_healed = repo.get_task_item(&st_miss.item_id).await.unwrap();
    assert_eq!(miss_healed.status, TaskItemStatus::Failed);
    assert!(!miss_healed.is_blocking_serial_dispatch());
    assert!(
        miss_healed
            .last_error
            .as_deref()
            .is_some_and(|e| !e.trim().is_empty())
    );
    let ws_blocked = repo.get_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(ws_blocked.status, WorkspaceStatus::Blocked);
    assert!(
        ws_blocked
            .last_error
            .as_deref()
            .is_some_and(|e| !e.trim().is_empty())
    );

    // (3) [F-02]: Paused -> Resume settles SingleTurn SESSION_IDLE (drifted outcome -> Completed, missing -> Ready),
    //     preserving MultiTurn SESSION_IDLE.
    sqlx::query("UPDATE task_items SET status = 'COMPLETED', last_error = NULL WHERE item_id = ?")
        .bind(&st_miss.item_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE workspaces SET status = 'IDLE', last_error = NULL WHERE workspace_id = ?")
        .bind(&ws.workspace_id)
        .execute(&pool)
        .await
        .unwrap();
    let st_res_ok = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_autofix("ITM-HF12-RES-OK", 5, "SINGLE_TURN"),
        )
        .await
        .unwrap();
    let st_res_miss = repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            mk_acp_autofix("ITM-HF12-RES-MISS", 6, "SINGLE_TURN"),
        )
        .await
        .unwrap();
    repo.apply_workspace_action(&ws.workspace_id, WorkspaceAction::Pause, None, None)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE task_items SET status = 'SESSION_IDLE', progress_pct = 99, updated_at = '2026-12-22T09:00:00Z' WHERE item_id IN (?, ?)",
    )
    .bind(&st_res_ok.item_id)
    .bind(&st_res_miss.item_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"
        INSERT INTO authoritative_workspace_states (
            state_id, workspace_id, parent_state_id, epoch, context_revision,
            git_branch, git_commit_sha, context_digest_sha256, trigger_task_id,
            trigger_item_id, active_item_cursor_json, purged_ephemeral_count,
            purged_ephemeral_paths_json, committed_by_node, commit_reason,
            data_repo_branch, data_repo_commit_sha, data_repos_snapshot_json, committed_at
        ) VALUES ('ST-HF12-RES-OK', ?, NULL, ?, 3, 'main', ?, ?, ?, ?, '{}', 0, NULL, 'n-hf12', 'TASK_OUTCOME', NULL, NULL, NULL, '2026-12-22T08:59:00Z')
        "#,
    )
    .bind(&ws.workspace_id)
    .bind(ws.current_epoch)
    .bind(sha1_hex('c'))
    .bind(sha256_hex('c'))
    .bind(&task.task_id)
    .bind(&st_res_ok.item_id)
    .execute(&pool)
    .await
    .unwrap();
    repo.apply_workspace_action(&ws.workspace_id, WorkspaceAction::Resume, None, None)
        .await
        .unwrap();
    let res_ok_after = repo.get_task_item(&st_res_ok.item_id).await.unwrap();
    assert_eq!(res_ok_after.status, TaskItemStatus::Completed);
    assert_eq!(res_ok_after.progress_pct, 100);
    assert_eq!(
        repo.get_task_item(&st_res_miss.item_id)
            .await
            .unwrap()
            .status,
        TaskItemStatus::Ready
    );
    assert_eq!(
        repo.get_task_item(&mt_cfg.item_id).await.unwrap().status,
        TaskItemStatus::SessionIdle
    );

    pool.close().await;
}

#[tokio::test]
async fn try_acquire_workspace_turn_submit_and_dispatch_locks_respect_active_holders() {
    let tmp = TempDirGuard::new("taskflow_try_locks");
    let db_path = tmp.path().join("try_locks.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // turn_submit_lock
    let submit_g1 = repo.acquire_workspace_turn_submit_lock("WS-L1").await;
    assert!(
        repo.try_acquire_workspace_turn_submit_lock("WS-L1")
            .await
            .is_none(),
        "try_acquire must fail while WS-L1 turn_submit_lock is held"
    );
    let submit_g2 = repo.try_acquire_workspace_turn_submit_lock("WS-L2").await;
    assert!(
        submit_g2.is_some(),
        "unrelated workspace lock must remain acquirable"
    );
    drop(submit_g2);
    drop(submit_g1);
    assert!(
        repo.try_acquire_workspace_turn_submit_lock("WS-L1")
            .await
            .is_some(),
        "try_acquire must succeed after WS-L1 turn_submit_lock is released"
    );

    // dispatch_lock
    let disp_g1 = repo.acquire_workspace_dispatch_lock("WS-L1").await;
    assert!(
        repo.try_acquire_workspace_dispatch_lock("WS-L1")
            .await
            .is_none(),
        "try_acquire must fail while WS-L1 dispatch_lock is held"
    );
    let disp_g2 = repo.try_acquire_workspace_dispatch_lock("WS-L2").await;
    assert!(
        disp_g2.is_some(),
        "unrelated workspace dispatch lock must remain acquirable"
    );
    drop(disp_g2);
    drop(disp_g1);
    assert!(
        repo.try_acquire_workspace_dispatch_lock("WS-L1")
            .await
            .is_some(),
        "try_acquire must succeed after WS-L1 dispatch_lock is released"
    );
}

#[tokio::test]
async fn draft_triage_llm_endpoint_reference_blocks_shared_resource_deletion() {
    use taskflow_proto::{
        CreateSharedResourceRequest, DraftTriageMode, SharedResourceSpec,
        UpdateDraftTriageSettingsRequest,
    };

    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    let (ep, _) = repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: None,
            name: "Triage LLM".into(),
            default_alias: "triage_llm".into(),
            owner_group: "default".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://api.example.com/v1".into(),
                environment: None,
                credential_slots: vec![],
                extra_meta: Default::default(),
            },
        })
        .await
        .unwrap();

    repo.update_draft_triage_settings(UpdateDraftTriageSettingsRequest {
        mode: DraftTriageMode::LlmApi,
        llm_endpoint_resource_id: Some(ep.resource_id.clone()),
        llm_model_override: None,
        llm_timeout_secs: None,
        enable_vision_for_images: None,
        acp_agent_profile: None,
        acp_preferred_node_id: None,
        auto_review_enabled: None,
        auto_review_max_followups: None,
    })
    .await
    .unwrap();

    let listed = repo
        .list_shared_resources(&Default::default())
        .await
        .unwrap();
    let found = listed
        .iter()
        .find(|r| r.resource_id == ep.resource_id)
        .expect("created endpoint must be listed");
    assert_eq!(found.bound_workspace_count, 0);
    assert_eq!(found.system_reference_count, 1);

    let refs = repo
        .get_shared_resource_references(&ep.resource_id)
        .await
        .unwrap();
    assert_eq!(refs.direct_reference_count, 1);
    assert!(
        refs.references
            .iter()
            .any(|r| r.target_kind == "DRAFT_TRIAGE_LLM")
    );

    let del_err = repo
        .delete_shared_resource(&ep.resource_id)
        .await
        .expect_err("endpoint referenced by draft_triage_settings must not be deleted");
    assert!(
        matches!(del_err, TaskFlowError::Conflict(_)),
        "expected Conflict, got {del_err:?}"
    );

    // Clearing reference allows deletion.
    repo.update_draft_triage_settings(UpdateDraftTriageSettingsRequest {
        mode: DraftTriageMode::RulesOnly,
        llm_endpoint_resource_id: Some(String::new()),
        llm_model_override: None,
        llm_timeout_secs: None,
        enable_vision_for_images: None,
        acp_agent_profile: None,
        acp_preferred_node_id: None,
        auto_review_enabled: None,
        auto_review_max_followups: None,
    })
    .await
    .unwrap();
    repo.delete_shared_resource(&ep.resource_id).await.unwrap();
}
