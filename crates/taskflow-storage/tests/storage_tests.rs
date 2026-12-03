use serde_json::json;
use taskflow_proto::{
    CommitReason, CommitTaskStateRequest, CreateNodeRequest, CreateTaskRequest, MigrateTaskRequest,
    MigrationMode, MigrationPhase, NodeAdminStatus, NodeHealthStatus, NodeHeartbeatRequest,
    PatchNodeRequest, RunningTaskReport, TaskAction, TaskFlowError, TaskLifecycleStatus,
    TaskPriority,
};
use taskflow_storage::TaskFlowRepo;

fn sha1_hex(ch: char) -> String {
    std::iter::repeat_n(ch, 40).collect()
}

#[tokio::test]
async fn storage_crud_fencing_and_migrations() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    // Register two healthy nodes.
    let node_a = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-a".into()),
            name: "Node A".into(),
            endpoint: "http://127.0.0.1:9001".into(),
            zone: "AZ-1".into(),
            capability_tags: vec!["GPU".into()],
            max_slots: 4,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
        })
        .await
        .unwrap();
    assert_eq!(node_a.available_slots, 4);

    let node_b = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-b".into()),
            name: "Node B".into(),
            endpoint: "http://127.0.0.1:9002".into(),
            zone: "AZ-2".into(),
            capability_tags: vec!["GPU".into(), "NVMe".into()],
            max_slots: 2,
            disk_total_mb: 20000,
            disk_used_mb: 1000,
        })
        .await
        .unwrap();
    assert_eq!(node_b.available_slots, 2);

    // Create task with idempotency key.
    let task_req = CreateTaskRequest {
        task_id: Some("TSK-TEST-001".into()),
        name: "Test Session".into(),
        owner_group: "ml".into(),
        session_mode: Default::default(),
        priority: TaskPriority::P1,
        exec_type: Default::default(),
        exec_command: "echo hi".into(),
        env_config: json!({}),
        git_repo_url: "file:///tmp/repo.git".into(),
        git_base_ref: "main".into(),
        required_slots: 2,
        disk_quota_mb: 2048,
        affinity_tags: vec!["GPU".into()],
        assigned_node_id: None,
    };
    let (t1, created1) = repo
        .create_task(task_req.clone(), Some("req-1"))
        .await
        .unwrap();
    assert!(created1);
    let (t1_dup, created2) = repo.create_task(task_req, Some("req-1")).await.unwrap();
    assert!(!created2);
    assert_eq!(t1.task_id, t1_dup.task_id);
    assert_eq!(t1.status, TaskLifecycleStatus::Pending);

    // Dispatch to node-a -> epoch 1.
    let order1 = repo
        .create_migration_order(
            &t1.task_id,
            &MigrateTaskRequest {
                target_node_id: Some("node-a".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "initial dispatch".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let (t1, _) = repo
        .atomic_handover_epoch(
            &t1.task_id,
            &order1.order_id,
            Some("node-a"),
            TaskLifecycleStatus::Running,
            false,
        )
        .await
        .unwrap();
    repo.update_migration_phase(&order1.order_id, MigrationPhase::Succeeded, None, None)
        .await
        .unwrap();
    assert_eq!(t1.current_epoch, 1);
    let tok1 = t1.instance_token.clone().unwrap();

    // Commit authoritative state on epoch 1.
    let s1 = repo
        .commit_authoritative_state(
            &t1.task_id,
            CommitTaskStateRequest {
                epoch: 1,
                state_seq: 1,
                instance_token: tok1.clone(),
                git_branch: "task/TSK-TEST-001/epoch-1".into(),
                git_commit_sha: sha1_hex('a'),
                stage_name: "stage_1".into(),
                progress_pct: 40,
                session_cursor: json!({"turn": 3}),
                workspace_stats: json!({"files": 5}),
                committed_by_node: Some("node-a".into()),
                commit_reason: CommitReason::PeriodicSafepoint,
            },
        )
        .await
        .unwrap();
    assert_eq!(s1.progress_pct, 40);

    // Wrong epoch or token -> ERR_EPOCH_FENCED.
    let fenced = repo
        .commit_authoritative_state(
            &t1.task_id,
            CommitTaskStateRequest {
                epoch: 0,
                state_seq: 2,
                instance_token: tok1.clone(),
                git_branch: "task/TSK-TEST-001/epoch-0".into(),
                git_commit_sha: sha1_hex('b'),
                stage_name: "stage_1".into(),
                progress_pct: 50,
                session_cursor: json!({}),
                workspace_stats: json!({}),
                committed_by_node: Some("node-a".into()),
                commit_reason: CommitReason::PeriodicSafepoint,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(fenced, TaskFlowError::EpochFenced(_)));

    // Lowering node-a max_slots below used_slots (2) fails.
    let shrink_err = repo
        .patch_node(
            "node-a",
            PatchNodeRequest {
                max_slots: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(shrink_err, TaskFlowError::InsufficientSlots(_)));

    // Migrate to node-b. Active order prevents concurrent second order.
    let mig = repo
        .create_migration_order(
            &t1.task_id,
            &MigrateTaskRequest {
                target_node_id: Some("node-b".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "ops".into(),
                reason: "move to node-b".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap();
    let dup_mig = repo
        .create_migration_order(
            &t1.task_id,
            &MigrateTaskRequest {
                target_node_id: Some("node-b".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "ops".into(),
                reason: "dup".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(dup_mig, TaskFlowError::MigrationInProgress(_)));

    let (t1_e2, _) = repo
        .atomic_handover_epoch(
            &t1.task_id,
            &mig.order_id,
            Some("node-b"),
            TaskLifecycleStatus::Running,
            false,
        )
        .await
        .unwrap();
    assert_eq!(t1_e2.current_epoch, 2);
    let tok2 = t1_e2.instance_token.clone().unwrap();

    // Old node-a heartbeat reporting epoch 1 gets fenced!
    let hb_a = repo
        .record_heartbeat(
            "node-a",
            NodeHeartbeatRequest {
                report_seq: 10,
                cpu_usage_pct: 12.0,
                mem_usage_pct: 30.0,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                running_tasks: vec![RunningTaskReport {
                    task_id: t1.task_id.clone(),
                    epoch: 1,
                    instance_token: tok1,
                    process_state: TaskLifecycleStatus::Running,
                    local_head_sha: None,
                }],
            },
        )
        .await
        .unwrap();
    assert_eq!(hb_a.response.fencing_kill_list, vec![t1.task_id.clone()]);

    // New node-b heartbeat closes Phase 4 migration to SUCCEEDED!
    let hb_b = repo
        .record_heartbeat(
            "node-b",
            NodeHeartbeatRequest {
                report_seq: 1,
                cpu_usage_pct: 25.0,
                mem_usage_pct: 40.0,
                disk_total_mb: 20000,
                disk_used_mb: 1500,
                running_tasks: vec![RunningTaskReport {
                    task_id: t1.task_id.clone(),
                    epoch: 2,
                    instance_token: tok2,
                    process_state: TaskLifecycleStatus::Running,
                    local_head_sha: Some(sha1_hex('a')),
                }],
            },
        )
        .await
        .unwrap();
    assert!(hb_b.response.fencing_kill_list.is_empty());
    assert_eq!(
        hb_b.response.completed_migrations,
        vec![mig.order_id.clone()]
    );
    assert_eq!(hb_b.gc_targets.len(), 1);
    assert_eq!(hb_b.gc_targets[0].from_epoch, 1);

    // Pause and resume via action API.
    let paused = repo
        .apply_task_action(&t1.task_id, TaskAction::Pause, Some(t1_e2.version), None)
        .await
        .unwrap();
    assert_eq!(paused.status, TaskLifecycleStatus::Paused);

    // Draining node rejects new dispatch.
    repo.patch_node(
        "node-a",
        PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Draining),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (t2, _) = repo
        .create_task(
            CreateTaskRequest {
                task_id: Some("TSK-TEST-002".into()),
                name: "Blocked Task".into(),
                owner_group: "ml".into(),
                session_mode: Default::default(),
                priority: TaskPriority::P2,
                exec_type: Default::default(),
                exec_command: "echo".into(),
                env_config: json!({}),
                git_repo_url: "file:///tmp/repo.git".into(),
                git_base_ref: "main".into(),
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                assigned_node_id: None,
            },
            None,
        )
        .await
        .unwrap();
    let draining_err = repo
        .create_migration_order(
            &t2.task_id,
            &MigrateTaskRequest {
                target_node_id: Some("node-a".into()),
                mode: MigrationMode::LiveCheckpoint,
                operator: "admin".into(),
                reason: "should fail".into(),
                force_takeover: false,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(draining_err, TaskFlowError::NodeNotSchedulable(_)));

    // Health sweep sanity check (recent heartbeats stay healthy).
    let transitions = repo.sweep_node_health(15, 45).await.unwrap();
    assert!(transitions.is_empty());
    assert_eq!(
        repo.get_node("node-b").await.unwrap().node.health_status,
        NodeHealthStatus::Healthy
    );
}

#[tokio::test]
async fn concurrent_migration_orders_cannot_oversubscribe_slots() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-cap".into()),
        name: "Cap Node".into(),
        endpoint: "http://127.0.0.1:9901".into(),
        zone: "AZ-1".into(),
        capability_tags: vec![],
        max_slots: 2,
        disk_total_mb: 50000,
        disk_used_mb: 1000,
    })
    .await
    .unwrap();

    for id in ["TSK-CONC-1", "TSK-CONC-2"] {
        repo.create_task(
            CreateTaskRequest {
                task_id: Some(id.into()),
                name: id.into(),
                owner_group: "default".into(),
                session_mode: Default::default(),
                priority: TaskPriority::P1,
                exec_type: Default::default(),
                exec_command: "sleep 1".into(),
                env_config: json!({}),
                git_repo_url: "file:///tmp/repo.git".into(),
                git_base_ref: "main".into(),
                required_slots: 2,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                assigned_node_id: None,
            },
            None,
        )
        .await
        .unwrap();
    }

    let req = MigrateTaskRequest {
        target_node_id: Some("node-cap".into()),
        mode: MigrationMode::LiveCheckpoint,
        operator: "ops".into(),
        reason: "concurrent race".into(),
        force_takeover: false,
    };
    let (r1, r2) = tokio::join!(
        repo.create_migration_order("TSK-CONC-1", &req),
        repo.create_migration_order("TSK-CONC-2", &req)
    );
    let results = [r1, r2];
    let ok_count = results.iter().filter(|r| r.is_ok()).count();
    let slot_err_count = results
        .iter()
        .filter(|r| matches!(r, Err(TaskFlowError::InsufficientSlots(_))))
        .count();
    assert_eq!(ok_count, 1);
    assert_eq!(slot_err_count, 1);
}
