use serde_json::json;
use std::collections::BTreeMap;
use taskflow_proto::{
    ArtifactEntry, CommitReason, CommitTaskStateRequest, CreateNodeRequest, CreateTaskRequest,
    DiskPartitionInfo, HostInfo, HostingMode, MigrateTaskRequest, MigrationMode, MigrationPhase,
    NodeAdminStatus, NodeHealthStatus, NodeHeartbeatRequest, PatchNodeRequest, PlatformArtifacts,
    ReleaseManifest, RunningTaskReport, TaskAction, TaskFlowError, TaskLifecycleStatus,
    TaskPriority, UpdateJob, UpdateJobStatus, UpdateRole,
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
            host_info: None,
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
            host_info: None,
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
                host_info: None,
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
                host_info: None,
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
        host_info: None,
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

#[tokio::test]
async fn host_info_persistence_and_idempotent_reregister() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    let initial_info = HostInfo {
        hostname: "dev-win-01".into(),
        os_name: "Windows 11 Pro".into(),
        os_family: "windows".into(),
        os_version: "23H2".into(),
        arch: "x86_64".into(),
        cpu_model: "AMD Ryzen 9 7950X".into(),
        cpu_cores: 32,
        mem_total_mb: 65536,
        ip_addresses: vec!["192.168.10.21".into()],
        git_version: "2.46.0".into(),
        agent_version: "0.1.0".into(),
        boot_uptime_secs: 1200,
        hosting_mode: "win-service".into(),
        disks: vec![
            DiskPartitionInfo {
                name: "C:".into(),
                mount_point: "C:\\".into(),
                fs_type: "NTFS".into(),
                total_mb: 256_000,
                used_mb: 120_000,
                is_workspace: false,
            },
            DiskPartitionInfo {
                name: "D:".into(),
                mount_point: "D:\\".into(),
                fs_type: "NTFS".into(),
                total_mb: 1_024_000,
                used_mb: 310_000,
                is_workspace: true,
            },
        ],
    };

    let created = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-host-1".into()),
            name: "Host One".into(),
            endpoint: "http://192.168.10.21:8081".into(),
            zone: "office-a".into(),
            capability_tags: vec!["Process".into(), "windows".into()],
            max_slots: 8,
            disk_total_mb: 100_000,
            disk_used_mb: 10_000,
            host_info: Some(initial_info.clone()),
        })
        .await
        .unwrap();
    assert_eq!(created.node.host_info, initial_info);
    assert_eq!(
        repo.list_nodes().await.unwrap()[0].node.host_info,
        initial_info
    );

    // Offline node re-registers -> restored to ONLINE/HEALTHY and host_info updated.
    repo.patch_node(
        "node-host-1",
        PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Offline),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let mut updated_info = initial_info.clone();
    updated_info.boot_uptime_secs = 2400;
    updated_info.ip_addresses.push("172.24.0.1".into());

    let reregistered = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-host-1".into()),
            name: "Host One Updated".into(),
            endpoint: "http://192.168.10.21:8081".into(),
            zone: "office-b".into(),
            capability_tags: vec!["Process".into()],
            max_slots: 12,
            disk_total_mb: 120_000,
            disk_used_mb: 12_000,
            host_info: Some(updated_info.clone()),
        })
        .await
        .unwrap();
    assert_eq!(reregistered.node.admin_status, NodeAdminStatus::Online);
    assert_eq!(reregistered.node.health_status, NodeHealthStatus::Healthy);
    assert_eq!(reregistered.node.host_info, updated_info);

    // DRAINING status is preserved across idempotent re-registration.
    repo.patch_node(
        "node-host-1",
        PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Draining),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let still_draining = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("node-host-1".into()),
            name: "Host One Updated".into(),
            endpoint: "http://192.168.10.21:8081".into(),
            zone: "office-b".into(),
            capability_tags: vec!["Process".into()],
            max_slots: 12,
            disk_total_mb: 120_000,
            disk_used_mb: 12_000,
            host_info: None,
        })
        .await
        .unwrap();
    assert_eq!(still_draining.node.admin_status, NodeAdminStatus::Draining);
    assert_eq!(still_draining.node.host_info, updated_info);

    // Heartbeat without host_info keeps existing host_info; heartbeat with host_info updates it.
    repo.record_heartbeat(
        "node-host-1",
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 18.5,
            mem_usage_pct: 42.0,
            disk_total_mb: 120_000,
            disk_used_mb: 15_000,
            running_tasks: vec![],
            host_info: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_node("node-host-1").await.unwrap().node.host_info,
        updated_info
    );

    let mut hb_info = updated_info.clone();
    hb_info.boot_uptime_secs = 3600;
    hb_info.git_version = "2.47.1".into();
    repo.record_heartbeat(
        "node-host-1",
        NodeHeartbeatRequest {
            report_seq: 2,
            cpu_usage_pct: 22.0,
            mem_usage_pct: 44.0,
            disk_total_mb: 120_000,
            disk_used_mb: 16_000,
            running_tasks: vec![],
            host_info: Some(hb_info.clone()),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        repo.get_node("node-host-1").await.unwrap().node.host_info,
        hb_info
    );

    // Advance report_seq to 50, then simulate agent restart via upsert_node -> seq=1 must be accepted.
    repo.record_heartbeat(
        "node-host-1",
        NodeHeartbeatRequest {
            report_seq: 50,
            cpu_usage_pct: 25.0,
            mem_usage_pct: 45.0,
            disk_total_mb: 120_000,
            disk_used_mb: 16_000,
            running_tasks: vec![],
            host_info: None,
        },
    )
    .await
    .unwrap();
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-host-1".into()),
        name: "Host One Restarted".into(),
        endpoint: "http://192.168.10.21:8081".into(),
        zone: "office-b".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 12,
        disk_total_mb: 120_000,
        disk_used_mb: 16_000,
        host_info: Some(hb_info.clone()),
    })
    .await
    .unwrap();
    let after_restart = repo
        .record_heartbeat(
            "node-host-1",
            NodeHeartbeatRequest {
                report_seq: 1,
                cpu_usage_pct: 12.0,
                mem_usage_pct: 35.0,
                disk_total_mb: 120_000,
                disk_used_mb: 16_000,
                running_tasks: vec![],
                host_info: None,
            },
        )
        .await
        .unwrap();
    assert!(after_restart.response.accepted);
    assert!(!after_restart.response.ignored_stale);
}

#[tokio::test]
async fn update_jobs_release_cache_vacuum_backup_and_reconcile() {
    let dir = std::env::temp_dir().join(format!("tf-storage-upd-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("control.db");
    let db_url = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let repo = TaskFlowRepo::connect(&db_url).await.unwrap();

    // 1. Release manifest cache round-trip.
    let mut artifacts = BTreeMap::new();
    artifacts.insert(
        "linux-x86_64".into(),
        PlatformArtifacts {
            control: Some(ArtifactEntry {
                filename: "taskflow-control-linux-x86_64".into(),
                url: "https://example.com/control".into(),
                sha256: "aaaa".into(),
                size_bytes: 100,
            }),
            agent: Some(ArtifactEntry {
                filename: "taskflow-agent-linux-x86_64".into(),
                url: "https://example.com/agent".into(),
                sha256: "bbbb".into(),
                size_bytes: 200,
            }),
        },
    );
    let manifest = ReleaseManifest {
        schema_version: "1.0".into(),
        repo: "muidea/task-flow".into(),
        tag: "v0.2.0".into(),
        version: "0.2.0".into(),
        prerelease: false,
        published_at: "2026-12-04T12:00:00Z".into(),
        notes_url: "https://example.com/notes".into(),
        notes_summary: "v0.2.0 release".into(),
        min_compatible_control_version: "0.2.0".into(),
        artifacts,
    };
    repo.save_release_cache(&manifest).await.unwrap();
    let (loaded, _) = repo.get_latest_release_cache().await.unwrap().unwrap();
    assert_eq!(loaded, manifest);

    // 2. VACUUM INTO backup produces valid non-empty SQLite file.
    let backup_path = dir.join("backups/pre-v0.2.0.db");
    let saved_path = repo
        .backup_database_vacuum_into(&backup_path)
        .await
        .unwrap();
    assert!(std::path::Path::new(&saved_path).is_file());
    assert!(std::fs::metadata(&saved_path).unwrap().len() > 0);

    // 3. Agent update job reconciliation restores DRAINING -> ONLINE.
    repo.upsert_node(CreateNodeRequest {
        node_id: Some("node-upd-1".into()),
        name: "Upd Node".into(),
        endpoint: "http://127.0.0.1:9911".into(),
        zone: "default".into(),
        capability_tags: vec!["Process".into()],
        max_slots: 4,
        disk_total_mb: 10000,
        disk_used_mb: 100,
        host_info: Some(HostInfo {
            agent_version: "0.1.0".into(),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    repo.patch_node(
        "node-upd-1",
        PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Draining),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let job = UpdateJob {
        job_id: "UPD-TEST-1".into(),
        role: UpdateRole::Agent,
        target_id: "node-upd-1".into(),
        from_version: "0.1.0".into(),
        to_version: "0.2.0".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Systemd,
        status: UpdateJobStatus::Restarting,
        package_sha256: "bbbb".into(),
        backup_path: None,
        restore_admin_status: Some("ONLINE".into()),
        error_detail: None,
        started_at: chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        finished_at: None,
    };
    repo.create_update_job(&job).await.unwrap();
    assert!(
        repo.get_active_update_job(UpdateRole::Agent, "node-upd-1")
            .await
            .unwrap()
            .is_some()
    );

    // Old version heartbeat within grace window does NOT reconcile yet.
    assert!(
        !repo
            .reconcile_restarted_agent_job("node-upd-1", "0.1.0")
            .await
            .unwrap()
    );
    // New version heartbeat reconciles -> SUCCEEDED + ONLINE.
    assert!(
        repo.reconcile_restarted_agent_job("node-upd-1", "0.2.0")
            .await
            .unwrap()
    );
    let done_job = repo.get_update_job("UPD-TEST-1").await.unwrap();
    assert_eq!(done_job.status, UpdateJobStatus::Succeeded);
    assert!(done_job.finished_at.is_some());
    assert_eq!(
        repo.get_node("node-upd-1").await.unwrap().node.admin_status,
        NodeAdminStatus::Online
    );

    // Rollback after grace window: RESTARTING job still reporting from_version -> ROLLED_BACK + ONLINE.
    repo.patch_node(
        "node-upd-1",
        PatchNodeRequest {
            admin_status: Some(NodeAdminStatus::Draining),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let aged_ts = (chrono::Utc::now() - chrono::Duration::seconds(300))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    repo.create_update_job(&UpdateJob {
        job_id: "UPD-TEST-RB".into(),
        role: UpdateRole::Agent,
        target_id: "node-upd-1".into(),
        from_version: "0.1.0".into(),
        to_version: "0.2.0".into(),
        platform: "linux-x86_64".into(),
        hosting_mode: HostingMode::Manual,
        status: UpdateJobStatus::Restarting,
        package_sha256: "cccc".into(),
        backup_path: None,
        restore_admin_status: Some("ONLINE".into()),
        error_detail: None,
        started_at: aged_ts,
        finished_at: None,
    })
    .await
    .unwrap();
    assert!(
        repo.reconcile_restarted_agent_job("node-upd-1", "0.1.0")
            .await
            .unwrap()
    );
    let rb_job = repo.get_update_job("UPD-TEST-RB").await.unwrap();
    assert_eq!(rb_job.status, UpdateJobStatus::RolledBack);
    assert!(rb_job.finished_at.is_some());
    assert_eq!(
        repo.get_node("node-upd-1").await.unwrap().node.admin_status,
        NodeAdminStatus::Online
    );
    repo.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn duplicate_hostnames_coexist_with_distinct_node_ids() {
    let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

    let win_node = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("workstation-01-a1b2c3".into()),
            name: "WORKSTATION-01".into(),
            endpoint: "http://192.168.10.50:8081".into(),
            zone: "office".into(),
            capability_tags: vec!["Process".into(), "windows".into()],
            max_slots: 8,
            disk_total_mb: 500_000,
            disk_used_mb: 100_000,
            host_info: Some(HostInfo {
                hostname: "WORKSTATION-01".into(),
                os_family: "windows".into(),
                agent_version: "0.2.0-rc.4".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();

    let wsl_node = repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("workstation-01-wsl-d4e5f6".into()),
            name: "WORKSTATION-01".into(),
            endpoint: "http://192.168.10.50:8082".into(),
            zone: "office".into(),
            capability_tags: vec!["Process".into(), "linux".into(), "wsl".into()],
            max_slots: 8,
            disk_total_mb: 250_000,
            disk_used_mb: 40_000,
            host_info: Some(HostInfo {
                hostname: "WORKSTATION-01".into(),
                os_family: "linux".into(),
                os_name: "Ubuntu 24.04 (WSL Ubuntu-24.04)".into(),
                agent_version: "0.2.0-rc.4".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();

    assert_ne!(win_node.node.node_id, wsl_node.node.node_id);

    let nodes = repo.list_nodes().await.unwrap();
    assert_eq!(nodes.len(), 2);
    assert_eq!(
        nodes
            .iter()
            .filter(|n| n.node.name == "WORKSTATION-01")
            .count(),
        2
    );

    repo.record_heartbeat(
        &win_node.node.node_id,
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 12.0,
            mem_usage_pct: 30.0,
            disk_total_mb: 500_000,
            disk_used_mb: 101_000,
            running_tasks: vec![],
            host_info: None,
        },
    )
    .await
    .unwrap();

    repo.record_heartbeat(
        &wsl_node.node.node_id,
        NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 8.0,
            mem_usage_pct: 20.0,
            disk_total_mb: 250_000,
            disk_used_mb: 41_000,
            running_tasks: vec![],
            host_info: None,
        },
    )
    .await
    .unwrap();

    let fetched_win = repo.get_node(&win_node.node.node_id).await.unwrap();
    let fetched_wsl = repo.get_node(&wsl_node.node.node_id).await.unwrap();
    assert_eq!(fetched_win.node.host_info.os_family, "windows");
    assert_eq!(fetched_wsl.node.host_info.os_family, "linux");
}
