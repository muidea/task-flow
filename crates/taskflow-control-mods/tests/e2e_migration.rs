#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions, ShutdownReceipt,
    config::CompositionConfig,
};
use serde_json::json;
use std::{path::Path, process::Command, time::Duration};
use taskflow_agent_mods::{
    AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory, SessionSupervisorFactory,
};
use taskflow_control_mods::{
    AutoSchedulerFactory, ControlHttpFactory, MigrationOrchestratorFactory, NodeRegistryFactory,
    RuntimeHealthSlot, StateLedgerFactory,
};
use taskflow_proto::{
    ApiErrorBody, AuthoritativeTaskState, CommitReason, CommitTaskStateRequest, CreateTaskRequest,
    MigrateTaskRequest, MigrationMode, MigrationOrder, MigrationPhase, NodeHeartbeatRequest,
    NodeHeartbeatResponse, OverviewResponse, RunningTaskReport, TaskLifecycleStatus, TaskPriority,
    WorkTask, WorkerNodeView,
};
use taskflow_storage::StorageFactory;
use tempfile::TempDir;

fn init_bare_git_repo(root: &Path) -> String {
    let bare_dir = root.join("remote.git");
    let seed_dir = root.join("seed");
    std::fs::create_dir_all(&bare_dir).unwrap();
    std::fs::create_dir_all(&seed_dir).unwrap();

    run_git(&bare_dir, &["init", "--bare", "-b", "main"]);
    run_git(&seed_dir, &["init", "-b", "main"]);
    run_git(&seed_dir, &["config", "user.name", "Seed"]);
    run_git(&seed_dir, &["config", "user.email", "seed@localhost"]);
    std::fs::write(seed_dir.join("README.md"), "# TaskFlow Seed Repo\n").unwrap();
    run_git(&seed_dir, &["add", "."]);
    run_git(&seed_dir, &["commit", "-m", "initial commit"]);
    run_git(
        &seed_dir,
        &["remote", "add", "origin", bare_dir.to_str().unwrap()],
    );
    run_git(&seed_dir, &["push", "-u", "origin", "main"]);

    bare_dir.to_string_lossy().to_string()
}

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .expect("git command failed to spawn");
    assert!(
        out.status.success(),
        "git {:?} failed: {} {}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn toml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

async fn start_control(db_path: &Path) -> (ApplicationHandle, String) {
    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-e2e"

[initiators.storage]
enabled = true
[initiators.storage.config]
database_url = "sqlite://{}"

[modules.node-registry]
enabled = true
[modules.node-registry.config]
health_sweep_interval_secs = 2
suspect_after_secs = 15
unreachable_after_secs = 45

[modules.state-ledger]
enabled = true

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = true

[modules.auto-scheduler]
enabled = false

[modules.control-http]
enabled = true
[modules.control-http.config]
listen_addr = "127.0.0.1:0"

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 15
"#,
        toml_path(db_path)
    );
    let comp = CompositionConfig::parse(&toml_text).unwrap();
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-e2e");
    builder
        .register_initiator(StorageFactory)
        .unwrap()
        .register_module(NodeRegistryFactory)
        .unwrap()
        .register_module(StateLedgerFactory)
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
    control_url: &str,
) -> (ApplicationHandle, String) {
    // Allocate a free ephemeral port first so advertise_endpoint matches bound listen_addr.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let endpoint = format!("http://127.0.0.1:{port}");

    let toml_text = format!(
        r#"
[application]
name = "taskflow-agent-{node_id}"

[initiators.git-workspace]
enabled = true
[initiators.git-workspace.config]
workspace_root = "{}"

[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "{node_id}"
control_url = "{control_url}"
safepoint_interval_secs = 2

[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "{node_id}"
node_name = "Worker {node_id}"
advertise_endpoint = "{endpoint}"
zone = "AZ-Test"
capability_tags = ["Process", "Git-Sync"]
max_slots = 4
control_url = "{control_url}"
interval_secs = 1
auto_register = true
workspace_root = "{}"

[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "127.0.0.1:{port}"

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 15
"#,
        toml_path(workspace_root),
        toml_path(workspace_root)
    );

    let comp = CompositionConfig::parse(&toml_text).unwrap();
    let rpc_factory = AgentRpcFactory::default();
    let bound = rpc_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new(format!("taskflow-agent-{node_id}"));
    builder
        .register_initiator(GitWorkspaceFactory)
        .unwrap()
        .register_module(SessionSupervisorFactory)
        .unwrap()
        .register_module(HeartbeatReporterFactory)
        .unwrap()
        .register_module(rpc_factory)
        .unwrap();

    let handle = builder
        .selection(comp.selection().unwrap())
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(256, 64)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    let addr = bound.lock().unwrap().unwrap();
    (handle, format!("http://{addr}"))
}

#[test]
fn config_files_parse_cleanly() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    let ctrl_toml = std::fs::read_to_string(repo_root.join("config/control.toml")).unwrap();
    let agent_toml = std::fs::read_to_string(repo_root.join("config/agent.toml")).unwrap();
    let ctrl_comp = CompositionConfig::parse(&ctrl_toml).unwrap();
    let agent_comp = CompositionConfig::parse(&agent_toml).unwrap();
    let ctrl_sel = ctrl_comp.selection().unwrap();
    assert!(
        !ctrl_sel
            .components()
            .any(|c| c == &modorch::ComponentRef::module("auto-scheduler"))
    );
    assert_eq!(agent_comp.selection().unwrap().components().count(), 4);
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_dispatch_live_migration_fencing_and_inspected_shutdown() {
    let tmp = TempDir::new().unwrap();
    let bare_repo = init_bare_git_repo(tmp.path());
    let db_path = tmp.path().join("control.db");
    let ws_a = tmp.path().join("ws-node-a");
    let ws_b = tmp.path().join("ws-node-b");

    let (ctrl_handle, ctrl_url) = start_control(&db_path).await;
    let (agent_a, _ep_a) = start_agent("node-a", &ws_a, &ctrl_url).await;
    let (agent_b, _ep_b) = start_agent("node-b", &ws_b, &ctrl_url).await;

    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    // Wait for both agents to register.
    for _ in 0..30 {
        let nodes: Vec<WorkerNodeView> = http
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if nodes.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let nodes: Vec<WorkerNodeView> = http
        .get(format!("{ctrl_url}/api/v1/nodes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(nodes.len(), 2);

    // Worker script: preserves existing artifacts/marker.txt if present, appends current epoch,
    // writes .taskflow/state.json with session_cursor, and sleeps until SIGTERM/SIGUSR1.
    let worker_cmd = r#"
mkdir -p artifacts .taskflow
echo "ran_on_epoch=${TASKFLOW_EPOCH}" >> artifacts/lineage.txt
cat <<EOF > .taskflow/state.json.tmp
{
  "schema_version": "1.0",
  "task_id": "${TASKFLOW_TASK_ID}",
  "epoch": ${TASKFLOW_EPOCH},
  "state_seq": 1,
  "stage_name": "stage_epoch_${TASKFLOW_EPOCH}",
  "progress_pct": 55,
  "session_cursor": {"turn": 7, "epoch_seen": ${TASKFLOW_EPOCH}},
  "context_variables": {"mode": "test"},
  "saved_at": "2026-12-03T12:00:00Z"
}
EOF
mv .taskflow/state.json.tmp .taskflow/state.json
trap ':' USR1
trap 'exit 0' TERM
while true; do sleep 1; done
"#;

    // Create task and dispatch to node-a.
    let created: WorkTask = http
        .post(format!("{ctrl_url}/api/v1/tasks"))
        .header("X-Request-Id", "e2e-req-1")
        .json(&CreateTaskRequest {
            task_id: Some("TSK-E2E-001".into()),
            name: "E2E Long Session".into(),
            owner_group: "e2e".into(),
            session_mode: Default::default(),
            priority: TaskPriority::P0,
            exec_type: Default::default(),
            exec_command: worker_cmd.into(),
            env_config: json!({}),
            git_repo_url: bare_repo.clone(),
            git_base_ref: "main".into(),
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec!["Process".into()],
            assigned_node_id: Some("node-a".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created.task_id, "TSK-E2E-001");

    // Wait until task reaches RUNNING on node-a at epoch 1 and commits at least 1 state.
    let mut running_e1: Option<WorkTask> = None;
    for _ in 0..50 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-001"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let states: Vec<AuthoritativeTaskState> = http
            .get(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-001/states"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if t.status == TaskLifecycleStatus::Running
            && t.current_epoch == 1
            && t.assigned_node_id.as_deref() == Some("node-a")
            && states.iter().any(|s| s.progress_pct == 55)
        {
            running_e1 = Some(t);
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let t_e1 = running_e1.expect("task should become RUNNING at epoch 1 with safepoint");
    let token_e1 = t_e1.instance_token.clone().unwrap();

    // Verify epoch-1 branch exists in bare Git repo.
    let refs_e1 = run_git(Path::new(&bare_repo), &["show-ref"]);
    assert!(refs_e1.contains("refs/heads/task/TSK-E2E-001/epoch-1"));

    // Execute LIVE_CHECKPOINT migration from node-a -> node-b!
    let mig_resp = http
        .post(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-001/migrate"))
        .json(&MigrateTaskRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e-tester".into(),
            reason: "live migration to node-b".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(mig_resp.status().as_u16(), 202);
    let mig_order: MigrationOrder = mig_resp.json().await.unwrap();

    // Wait for migration order to reach SUCCEEDED (Phase 4 heartbeat closure).
    let mut final_order: Option<MigrationOrder> = None;
    for _ in 0..60 {
        let ord: MigrationOrder = http
            .get(format!(
                "{ctrl_url}/api/v1/migrations/{}",
                mig_order.order_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            final_order = Some(ord);
            break;
        }
        assert_ne!(
            ord.phase,
            MigrationPhase::Failed,
            "migration failed unexpectedly: {:?}",
            ord.error_detail
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let ord = final_order.expect("migration order should reach SUCCEEDED");
    assert_eq!(ord.from_epoch, 1);
    assert_eq!(ord.to_epoch, 2);

    // Wait for epoch-2 worker on node-b to run and write lineage.txt.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let lineage = std::fs::read_to_string(ws_b.join("TSK-E2E-001/epoch-2/artifacts/lineage.txt"))
        .expect("epoch-2 artifacts/lineage.txt should exist on node-b");
    assert!(
        lineage.contains("ran_on_epoch=1"),
        "missing epoch 1 history: {lineage}"
    );
    assert!(
        lineage.contains("ran_on_epoch=2"),
        "missing epoch 2 run: {lineage}"
    );

    // Verify epoch-2 branch exists in bare Git repo.
    let refs_e2 = run_git(Path::new(&bare_repo), &["show-ref"]);
    assert!(refs_e2.contains("refs/heads/task/TSK-E2E-001/epoch-2"));

    // Verify Epoch Fencing: stale epoch=1 commit is rejected with 409 ERR_EPOCH_FENCED.
    let fenced_resp = http
        .post(format!("{ctrl_url}/internal/v1/tasks/TSK-E2E-001/states"))
        .json(&CommitTaskStateRequest {
            epoch: 1,
            state_seq: 99,
            instance_token: token_e1.clone(),
            git_branch: "task/TSK-E2E-001/epoch-1".into(),
            git_commit_sha: "a".repeat(40),
            stage_name: "zombie".into(),
            progress_pct: 99,
            session_cursor: json!({}),
            workspace_stats: json!({}),
            committed_by_node: Some("node-a".into()),
            commit_reason: CommitReason::PeriodicSafepoint,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(fenced_resp.status().as_u16(), 409);
    let err_body: ApiErrorBody = fenced_resp.json().await.unwrap();
    assert_eq!(err_body.code, "ERR_EPOCH_FENCED");

    // Verify heartbeat fencing_kill_list for stale epoch=1 task report.
    let hb_fenced: NodeHeartbeatResponse = http
        .post(format!("{ctrl_url}/internal/v1/nodes/node-a/heartbeat"))
        .json(&NodeHeartbeatRequest {
            report_seq: 9999,
            cpu_usage_pct: 10.0,
            mem_usage_pct: 20.0,
            disk_total_mb: 10000,
            disk_used_mb: 100,
            running_tasks: vec![RunningTaskReport {
                task_id: "TSK-E2E-001".into(),
                epoch: 1,
                instance_token: token_e1,
                process_state: TaskLifecycleStatus::Running,
                local_head_sha: None,
            }],
            host_info: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hb_fenced.fencing_kill_list, vec!["TSK-E2E-001".to_string()]);

    // Verify Overview endpoint reports modorch runtime health & task/node counts.
    let ov: OverviewResponse = http
        .get(format!("{ctrl_url}/api/v1/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ov.runtime.ready);
    assert_eq!(ov.total_nodes, 2);
    assert_eq!(ov.total_tasks, 1);

    // Verify Inspected Shutdown on node-b pushes NODE_QUIESCE authoritative state!
    let receipt_b = agent_b
        .shutdown_checked(ShutdownOptions::graceful())
        .await
        .unwrap();
    assert_eq!(receipt_b, ShutdownReceipt::GracefullyStopped);

    let states_after_quiesce: Vec<AuthoritativeTaskState> = http
        .get(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-001/states"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        states_after_quiesce
            .iter()
            .any(|s| s.commit_reason == "NODE_QUIESCE" && s.epoch == 2),
        "expected NODE_QUIESCE state at epoch 2, got: {:?}",
        states_after_quiesce
    );

    let receipt_a = agent_a
        .shutdown_checked(ShutdownOptions::graceful())
        .await
        .unwrap();
    assert_eq!(receipt_a, ShutdownReceipt::GracefullyStopped);

    let receipt_ctrl = ctrl_handle
        .shutdown_checked(ShutdownOptions::graceful())
        .await
        .unwrap();
    assert_eq!(receipt_ctrl, ShutdownReceipt::GracefullyStopped);
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_warm_pause_cold_restart_unbind_and_config_parse() {
    // 1. Verify production TOML configs parse cleanly and auto-scheduler is disabled by default.
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    let ctrl_toml = std::fs::read_to_string(repo_root.join("config/control.toml")).unwrap();
    let agent_toml = std::fs::read_to_string(repo_root.join("config/agent.toml")).unwrap();
    let ctrl_comp = CompositionConfig::parse(&ctrl_toml).unwrap();
    let agent_comp = CompositionConfig::parse(&agent_toml).unwrap();
    let ctrl_sel = ctrl_comp.selection().unwrap();
    assert!(
        !ctrl_sel
            .components()
            .any(|c| c == &modorch::ComponentRef::module("auto-scheduler"))
    );
    assert_eq!(agent_comp.selection().unwrap().components().count(), 4);

    // 2. Spin up control + node-a + node-b.
    let tmp = TempDir::new().unwrap();
    let bare_repo = init_bare_git_repo(tmp.path());
    let db_path = tmp.path().join("control.db");
    let ws_a = tmp.path().join("ws-node-a");
    let ws_b = tmp.path().join("ws-node-b");

    let (ctrl_handle, ctrl_url) = start_control(&db_path).await;
    let (agent_a, _) = start_agent("node-a", &ws_a, &ctrl_url).await;
    let (agent_b, _) = start_agent("node-b", &ws_b, &ctrl_url).await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    for _ in 0..30 {
        let nodes: Vec<WorkerNodeView> = http
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if nodes.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    let worker_cmd = r#"
mkdir -p artifacts .taskflow
cat <<EOF > .taskflow/state.json.tmp
{
  "schema_version": "1.0",
  "task_id": "${TASKFLOW_TASK_ID}",
  "epoch": ${TASKFLOW_EPOCH},
  "state_seq": 1,
  "stage_name": "working",
  "progress_pct": 42,
  "session_cursor": {"turn": 3},
  "context_variables": {},
  "saved_at": "2026-12-03T12:00:00Z"
}
EOF
mv .taskflow/state.json.tmp .taskflow/state.json
trap ':' USR1
trap 'exit 0' TERM
while true; do sleep 1; done
"#;

    let _: WorkTask = http
        .post(format!("{ctrl_url}/api/v1/tasks"))
        .json(&CreateTaskRequest {
            task_id: Some("TSK-E2E-002".into()),
            name: "Mode Matrix Session".into(),
            owner_group: "e2e".into(),
            session_mode: Default::default(),
            priority: TaskPriority::P1,
            exec_type: Default::default(),
            exec_command: worker_cmd.into(),
            env_config: json!({}),
            git_repo_url: bare_repo,
            git_base_ref: "main".into(),
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            assigned_node_id: Some("node-a".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Wait for initial dispatch to run and commit progress=42.
    for _ in 0..50 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-002"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if t.status == TaskLifecycleStatus::Running && t.progress_pct == 42 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // 3. WARM_PAUSE migration to node-b -> order SUCCEEDED, task PAUSED at epoch 2.
    let warm_order: MigrationOrder = http
        .post(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-002/migrate"))
        .json(&MigrateTaskRequest {
            target_node_id: Some("node-b".into()),
            mode: MigrationMode::WarmPause,
            operator: "e2e".into(),
            reason: "warm pause test".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    for _ in 0..50 {
        let ord: MigrationOrder = http
            .get(format!(
                "{ctrl_url}/api/v1/migrations/{}",
                warm_order.order_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            break;
        }
        assert!(
            ord.phase.is_active(),
            "warm_pause order did not succeed: {:?} ({:?})",
            ord.phase,
            ord.error_detail
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let t_warm: WorkTask = http
        .get(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-002"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(t_warm.status, TaskLifecycleStatus::Paused);
    assert_eq!(t_warm.current_epoch, 2);
    assert_eq!(t_warm.assigned_node_id.as_deref(), Some("node-b"));

    // 4. COLD_RESTART migration back to node-a -> order SUCCEEDED, task RUNNING, epoch 3, progress reset to 0.
    let cold_order: MigrationOrder = http
        .post(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-002/migrate"))
        .json(&MigrateTaskRequest {
            target_node_id: Some("node-a".into()),
            mode: MigrationMode::ColdRestart,
            operator: "e2e".into(),
            reason: "cold restart test".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    for _ in 0..50 {
        let ord: MigrationOrder = http
            .get(format!(
                "{ctrl_url}/api/v1/migrations/{}",
                cold_order.order_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            break;
        }
        assert!(
            ord.phase.is_active(),
            "cold_restart order did not succeed: {:?} ({:?})",
            ord.phase,
            ord.error_detail
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let t_cold: WorkTask = http
        .get(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-002"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(t_cold.status, TaskLifecycleStatus::Running);
    assert_eq!(t_cold.current_epoch, 3);
    assert_eq!(t_cold.assigned_node_id.as_deref(), Some("node-a"));

    // 5. UNBIND back to pending pool -> order SUCCEEDED, task PENDING, assigned_node_id == None.
    let unbind_order: MigrationOrder = http
        .post(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-002/migrate"))
        .json(&MigrateTaskRequest {
            target_node_id: None,
            mode: MigrationMode::LiveCheckpoint,
            operator: "e2e".into(),
            reason: "unbind to pool".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    for _ in 0..50 {
        let ord: MigrationOrder = http
            .get(format!(
                "{ctrl_url}/api/v1/migrations/{}",
                unbind_order.order_id
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if ord.phase == MigrationPhase::Succeeded {
            break;
        }
        assert!(
            ord.phase.is_active(),
            "unbind order did not succeed: {:?} ({:?})",
            ord.phase,
            ord.error_detail
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let t_unbound: WorkTask = http
        .get(format!("{ctrl_url}/api/v1/tasks/TSK-E2E-002"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(t_unbound.status, TaskLifecycleStatus::Pending);
    assert!(t_unbound.assigned_node_id.is_none());

    assert_eq!(
        agent_a
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
    assert_eq!(
        agent_b
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
    assert_eq!(
        ctrl_handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_pause_resume_offline_failure_and_large_stdout() {
    let tmp = TempDir::new().unwrap();
    let bare_repo = init_bare_git_repo(tmp.path());
    let db_path = tmp.path().join("control.db");
    let ws_a = tmp.path().join("ws-node-a");

    let (ctrl_handle, ctrl_url) = start_control(&db_path).await;
    let (agent_a, _ep_a) = start_agent("node-a", &ws_a, &ctrl_url).await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    for _ in 0..30 {
        let nodes: Vec<WorkerNodeView> = http
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if nodes.len() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // 1. Verify PAUSE and RESUME actions complete without self-deadlock, and OFFLINE gracefully quiesces.
    let long_cmd = r#"
mkdir -p artifacts .taskflow
cat <<EOF > .taskflow/state.json.tmp
{
  "schema_version": "1.0",
  "task_id": "${TASKFLOW_TASK_ID}",
  "epoch": ${TASKFLOW_EPOCH},
  "state_seq": 1,
  "stage_name": "pause_test",
  "progress_pct": 33,
  "session_cursor": {"turn": 2},
  "context_variables": {},
  "saved_at": "2026-12-03T12:00:00Z"
}
EOF
mv .taskflow/state.json.tmp .taskflow/state.json
trap ':' USR1
trap 'exit 0' TERM
while true; do sleep 1; done
"#;

    let t_pr: WorkTask = http
        .post(format!("{ctrl_url}/api/v1/tasks"))
        .json(&CreateTaskRequest {
            task_id: Some("TSK-ACT-001".into()),
            name: "Pause Resume Session".into(),
            owner_group: "e2e".into(),
            session_mode: Default::default(),
            priority: TaskPriority::P1,
            exec_type: Default::default(),
            exec_command: long_cmd.into(),
            env_config: json!({}),
            git_repo_url: bare_repo.clone(),
            git_base_ref: "main".into(),
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            assigned_node_id: Some("node-a".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut running_ver = 0;
    for _ in 0..50 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/{}", t_pr.task_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if t.status == TaskLifecycleStatus::Running && t.progress_pct == 33 {
            running_ver = t.version;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(running_ver > 0, "task should be running with progress 33");

    // PAUSE action must return quickly (no LaneKey self-deadlock).
    let paused_res = http
        .post(format!("{ctrl_url}/api/v1/tasks/{}/actions", t_pr.task_id))
        .json(&taskflow_proto::TaskActionRequest {
            action: taskflow_proto::TaskAction::Pause,
            expected_version: Some(running_ver),
            reason: Some("e2e pause".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(paused_res.status().as_u16(), 200);
    let paused_task: WorkTask = paused_res.json().await.unwrap();
    assert_eq!(paused_task.status, TaskLifecycleStatus::Paused);

    // Wait until async agent quiesce safepoint lands before sending RESUME with latest version.
    let mut latest_paused = paused_task.clone();
    for _ in 0..30 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/{}", t_pr.task_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        latest_paused = t.clone();
        if t.version > paused_task.version {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(latest_paused.status, TaskLifecycleStatus::Paused);

    // RESUME action must restart the process cleanly.
    let resume_res = http
        .post(format!("{ctrl_url}/api/v1/tasks/{}/actions", t_pr.task_id))
        .json(&taskflow_proto::TaskActionRequest {
            action: taskflow_proto::TaskAction::Resume,
            expected_version: Some(latest_paused.version),
            reason: Some("e2e resume".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resume_res.status().as_u16(), 200);
    let resumed_task: WorkTask = resume_res.json().await.unwrap();
    assert_eq!(resumed_task.status, TaskLifecycleStatus::Running);

    // 2. Large stdout (>128KB) + clean exit 0 -> must not pipe-deadlock, reaches COMPLETED 100%.
    let big_stdout_cmd = r#"
i=0
while [ $i -lt 2500 ]; do
  echo "taskflow-stdout-line-padding-0123456789abcdef0123456789abcdef-$i"
  i=$((i + 1))
done
exit 0
"#;
    let _: WorkTask = http
        .post(format!("{ctrl_url}/api/v1/tasks"))
        .json(&CreateTaskRequest {
            task_id: Some("TSK-STDOUT-001".into()),
            name: "Large Stdout Task".into(),
            owner_group: "e2e".into(),
            session_mode: Default::default(),
            priority: TaskPriority::P1,
            exec_type: Default::default(),
            exec_command: big_stdout_cmd.into(),
            env_config: json!({}),
            git_repo_url: bare_repo.clone(),
            git_base_ref: "main".into(),
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            assigned_node_id: Some("node-a".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut completed_ok = false;
    for _ in 0..60 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/TSK-STDOUT-001"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if t.status == TaskLifecycleStatus::Completed && t.progress_pct == 100 {
            completed_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(completed_ok, "large stdout task should complete at 100%");

    // 3. Failing command (exit 2) -> exhausts local retries and reports FAILED + last_error.
    let _: WorkTask = http
        .post(format!("{ctrl_url}/api/v1/tasks"))
        .json(&CreateTaskRequest {
            task_id: Some("TSK-FAIL-001".into()),
            name: "Failing Task".into(),
            owner_group: "e2e".into(),
            session_mode: Default::default(),
            priority: TaskPriority::P2,
            exec_type: Default::default(),
            exec_command: "echo failing >&2; exit 2".into(),
            env_config: json!({}),
            git_repo_url: bare_repo.clone(),
            git_base_ref: "main".into(),
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            assigned_node_id: Some("node-a".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut failed_ok = false;
    for _ in 0..60 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/TSK-FAIL-001"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if t.status == TaskLifecycleStatus::Failed && t.last_error.is_some() {
            failed_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(failed_ok, "failing task should transition to FAILED");

    // 4. CONTAINER exec_type is explicitly rejected (order FAILED, task PAUSED).
    let _: WorkTask = http
        .post(format!("{ctrl_url}/api/v1/tasks"))
        .json(&CreateTaskRequest {
            task_id: Some("TSK-CONT-001".into()),
            name: "Container Unsupported".into(),
            owner_group: "e2e".into(),
            session_mode: Default::default(),
            priority: TaskPriority::P2,
            exec_type: taskflow_proto::ExecType::Container,
            exec_command: "alpine:latest".into(),
            env_config: json!({}),
            git_repo_url: bare_repo,
            git_base_ref: "main".into(),
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            assigned_node_id: Some("node-a".into()),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut container_rejected = false;
    for _ in 0..50 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/TSK-CONT-001"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if t.status == TaskLifecycleStatus::Paused
            && t.last_error
                .as_deref()
                .is_some_and(|e| e.contains("CONTAINER"))
        {
            container_rejected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(container_rejected, "CONTAINER exec_type should be rejected");

    // 5. Setting node-a OFFLINE gracefully quiesces TSK-ACT-001 before marking PAUSED.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let offline_res = http
        .patch(format!("{ctrl_url}/api/v1/nodes/node-a"))
        .json(&taskflow_proto::PatchNodeRequest {
            admin_status: Some(taskflow_proto::NodeAdminStatus::Offline),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(offline_res.status().as_u16(), 200);

    let mut paused_by_offline = false;
    for _ in 0..80 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/TSK-ACT-001"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if t.status == TaskLifecycleStatus::Paused {
            paused_by_offline = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(paused_by_offline, "TSK-ACT-001 should be PAUSED on OFFLINE");

    assert_eq!(
        agent_a
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
    assert_eq!(
        ctrl_handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
}

#[tokio::test]
async fn e2e_zero_config_auto_register_self_heal_and_host_info() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("control-zc.db");
    let (ctrl_handle, ctrl_url) = start_control(&db_path).await;

    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let agent_port = probe.local_addr().unwrap().port();
    drop(probe);

    let ws_root = dir.path().join("ws-zero");
    let spec =
        taskflow_agent_mods::build_agent_runtime_spec(taskflow_agent_mods::AgentBootstrapOptions {
            config_path: None,
            control_url: Some(ctrl_url.clone()),
            node_id: Some("node-zc-01".into()),
            node_name: Some("Zero Config Host".into()),
            listen_addr: Some(format!("127.0.0.1:{agent_port}")),
            advertise_endpoint: Some(format!("http://127.0.0.1:{agent_port}")),
            zone: Some("zone-zc".into()),
            max_slots: Some(4),
            workspace_root: Some(ws_root.to_string_lossy().to_string()),
            capability_tags: Some(vec!["Process".into(), "Git-Sync".into()]),
            interval_secs: Some(1),
            auto_register: Some(true),
            hosting_mode: None,
        })
        .unwrap();

    let mut builder = ApplicationBuilder::new(&spec.app_name);
    builder
        .register_initiator(GitWorkspaceFactory)
        .unwrap()
        .register_module(SessionSupervisorFactory)
        .unwrap()
        .register_module(HeartbeatReporterFactory)
        .unwrap()
        .register_module(AgentRpcFactory::default())
        .unwrap();

    let agent_handle = builder
        .selection(spec.selection)
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(512, 128)
        .queue_capacities(spec.default_queue_capacity, spec.per_shard_capacity)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();

    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Wait for automatic registration and HostInfo population.
    let mut registered_node: Option<WorkerNodeView> = None;
    for _ in 0..40 {
        let nodes: Vec<WorkerNodeView> = http
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(found) = nodes.into_iter().find(|n| n.node.node_id == "node-zc-01") {
            if found.node.health_status == taskflow_proto::NodeHealthStatus::Healthy
                && !found.node.host_info.hostname.is_empty()
                && found.node.host_info.cpu_cores >= 1
            {
                registered_node = Some(found);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let node_view = registered_node.expect("zero-config agent did not auto-register with HostInfo");
    assert_eq!(
        node_view.node.admin_status,
        taskflow_proto::NodeAdminStatus::Online
    );
    assert!(!node_view.node.host_info.os_family.is_empty());
    assert!(!node_view.node.host_info.agent_version.is_empty());

    // 2. Delete the node on Control and verify heartbeat 404 self-healing re-registration.
    let del_resp = http
        .delete(format!("{ctrl_url}/api/v1/nodes/node-zc-01"))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status().as_u16(), 204);

    let mut healed = false;
    for _ in 0..40 {
        let nodes: Vec<WorkerNodeView> = http
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(found) = nodes.into_iter().find(|n| n.node.node_id == "node-zc-01") {
            if found.node.health_status == taskflow_proto::NodeHealthStatus::Healthy
                && found.node.host_info.cpu_cores >= 1
            {
                healed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(
        healed,
        "agent did not self-heal re-register after control node deletion"
    );

    assert_eq!(
        agent_handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
    assert_eq!(
        ctrl_handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_online_update_manifest_cache_busy_gate_and_package_serve() {
    use axum::{Json, Router, body::Bytes, http::StatusCode, routing::get};
    use taskflow_proto::{ArtifactEntry, PlatformArtifacts, ReleaseManifest, UpdateStatusResponse};

    let tmp = TempDir::new().unwrap();
    let bare_repo = init_bare_git_repo(tmp.path());
    let db_path = tmp.path().join("control.db");
    let ws_a = tmp.path().join("ws-upd-a");
    let upd_cache = tmp.path().join("upd-cache");
    let upd_backup = tmp.path().join("upd-backup");
    let upd_state = tmp.path().join("upd-state");

    let mock_agent_bytes: Vec<u8> = b"MOCK_TASKFLOW_AGENT_BINARY_V9_9_9".to_vec();
    let mock_control_bytes: Vec<u8> = b"MOCK_TASKFLOW_CONTROL_BINARY_V9_9_9".to_vec();
    let mock_agent_sha = taskflow_updater::sha256_bytes(&mock_agent_bytes);
    let mock_control_sha = taskflow_updater::sha256_bytes(&mock_control_bytes);
    let platform = taskflow_updater::current_platform();

    let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    let mock_base = format!("http://{mock_addr}");

    let manifest = ReleaseManifest {
        schema_version: "1".into(),
        repo: "muidea/task-flow".into(),
        tag: "v9.9.9".into(),
        version: "9.9.9".into(),
        prerelease: false,
        published_at: "2026-12-04T00:00:00Z".into(),
        notes_url: format!("{mock_base}/releases/v9.9.9"),
        notes_summary: "Mock online update release v9.9.9".into(),
        min_compatible_control_version: "0.1.0".into(),
        artifacts: std::collections::BTreeMap::from([(
            platform.clone(),
            PlatformArtifacts {
                control: Some(ArtifactEntry {
                    filename: format!("taskflow-control-{platform}"),
                    url: format!("{mock_base}/assets/mock-control.bin"),
                    sha256: mock_control_sha,
                    size_bytes: mock_control_bytes.len() as u64,
                }),
                agent: Some(ArtifactEntry {
                    filename: format!("taskflow-agent-{platform}"),
                    url: format!("{mock_base}/assets/mock-agent.bin"),
                    sha256: mock_agent_sha,
                    size_bytes: mock_agent_bytes.len() as u64,
                }),
            },
        )]),
    };

    let manifest_clone = manifest.clone();
    let mock_base_latest = mock_base.clone();
    let mock_base_list = mock_base.clone();
    let mock_agent_clone = mock_agent_bytes.clone();
    let mock_control_clone = mock_control_bytes.clone();

    let mock_router = Router::new()
        .route(
            "/repos/muidea/task-flow/releases/latest",
            get(move || {
                let base = mock_base_latest.clone();
                async move {
                    Json(json!({
                        "tag_name": "v9.9.9",
                        "name": "TaskFlow v9.9.9",
                        "prerelease": false,
                        "published_at": "2026-12-04T00:00:00Z",
                        "html_url": format!("{base}/releases/v9.9.9"),
                        "body": "Mock online update release v9.9.9",
                        "assets": [
                            {
                                "name": "release-manifest.json",
                                "browser_download_url": format!("{base}/assets/release-manifest.json"),
                            }
                        ]
                    }))
                }
            }),
        )
        .route(
            "/repos/muidea/task-flow/releases",
            get(move || {
                let base = mock_base_list.clone();
                async move {
                    Json(json!([{
                        "tag_name": "v9.9.9",
                        "name": "TaskFlow v9.9.9",
                        "prerelease": false,
                        "draft": false,
                        "published_at": "2026-12-04T00:00:00Z",
                        "html_url": format!("{base}/releases/v9.9.9"),
                        "body": "Mock online update release v9.9.9",
                        "assets": [
                            {
                                "name": "release-manifest.json",
                                "browser_download_url": format!("{base}/assets/release-manifest.json"),
                            }
                        ]
                    }]))
                }
            }),
        )
        .route(
            "/assets/release-manifest.json",
            get(move || {
                let m = manifest_clone.clone();
                async move { Json(m) }
            }),
        )
        .route(
            "/assets/mock-control.bin",
            get(move || {
                let b = mock_control_clone.clone();
                async move { (StatusCode::OK, Bytes::from(b)) }
            }),
        )
        .route(
            "/assets/mock-agent.bin",
            get(move || {
                let b = mock_agent_clone.clone();
                async move { (StatusCode::OK, Bytes::from(b)) }
            }),
        );

    let (mock_stop_tx, mock_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let mock_task = tokio::spawn(async move {
        axum::serve(mock_listener, mock_router)
            .with_graceful_shutdown(async move {
                let _ = mock_stop_rx.await;
            })
            .await
            .unwrap();
    });

    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-update-e2e"

[initiators.storage]
enabled = true
[initiators.storage.config]
database_url = "sqlite://{}"

[modules.node-registry]
enabled = true
[modules.node-registry.config]
health_sweep_interval_secs = 2
suspect_after_secs = 15
unreachable_after_secs = 45

[modules.state-ledger]
enabled = true

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = true

[modules.auto-scheduler]
enabled = false

[modules.control-http]
enabled = true
[modules.control-http.config]
listen_addr = "127.0.0.1:0"
enable_ui = false

[modules.control-http.config.update]
enabled = true
github_repo = "muidea/task-flow"
github_api_base = "{}"
cache_dir = "{}"
backup_dir = "{}"
state_dir = "{}"

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 15
"#,
        toml_path(&db_path),
        mock_base,
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state)
    );
    let comp = CompositionConfig::parse(&toml_text).unwrap();
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-update-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();

    let mut builder = ApplicationBuilder::new("taskflow-control-update-e2e");
    builder
        .register_initiator(StorageFactory)
        .unwrap()
        .register_module(NodeRegistryFactory)
        .unwrap()
        .register_module(StateLedgerFactory)
        .unwrap()
        .register_module(MigrationOrchestratorFactory)
        .unwrap()
        .register_module(AutoSchedulerFactory)
        .unwrap()
        .register_module(http_factory)
        .unwrap();

    let ctrl_handle = builder
        .selection(comp.selection().unwrap())
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(512, 128)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    runtime_health.attach(ctrl_handle.clone());
    let ctrl_addr = bound.lock().unwrap().unwrap();
    let ctrl_url = format!("http://{ctrl_addr}");

    let (agent_a, _ep_a) = start_agent("node-upd-01", &ws_a, &ctrl_url).await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    for _ in 0..30 {
        let nodes: Vec<WorkerNodeView> = http
            .get(format!("{ctrl_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if nodes.iter().any(|n| n.node.node_id == "node-upd-01") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // 1. Check release via mock GitHub Releases endpoint.
    let check_resp = http
        .post(format!("{ctrl_url}/api/v1/updates/check"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(check_resp.status().as_u16(), 200);
    let rel: ReleaseManifest = check_resp.json().await.unwrap();
    assert_eq!(rel.version, "9.9.9");

    // 2. Idle node must be reported as upgradeable in /api/v1/updates/status.
    let status_idle: UpdateStatusResponse = http
        .get(format!("{ctrl_url}/api/v1/updates/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(status_idle.control_update_available);
    assert_eq!(
        status_idle
            .latest_release
            .as_ref()
            .map(|r| r.version.as_str()),
        Some("9.9.9")
    );
    let node_ov = status_idle
        .nodes
        .iter()
        .find(|n| n.node_id == "node-upd-01")
        .expect("node overview missing");
    assert!(node_ov.update_available);
    assert!(node_ov.can_upgrade);
    assert_eq!(node_ov.hosted_task_count, 0);

    // 3. Dispatch a live task onto the node and verify upgrade busy gate returns 409 ERR_NODE_BUSY.
    let create_req = CreateTaskRequest {
        task_id: Some("TSK-UPD-BUSY".into()),
        name: "Update Busy Gate Task".into(),
        owner_group: "ops".into(),
        session_mode: taskflow_proto::SessionMode::LongSession,
        priority: TaskPriority::P1,
        exec_type: taskflow_proto::ExecType::Process,
        exec_command: "trap 'exit 0' TERM; while true; do sleep 1; done".into(),
        git_repo_url: bare_repo,
        git_base_ref: "main".into(),
        required_slots: 1,
        disk_quota_mb: 128,
        affinity_tags: vec!["Process".into()],
        assigned_node_id: Some("node-upd-01".into()),
        env_config: json!({}),
    };
    let created = http
        .post(format!("{ctrl_url}/api/v1/tasks"))
        .json(&create_req)
        .send()
        .await
        .unwrap();
    assert_eq!(created.status().as_u16(), 201);

    let mut task_running = false;
    for _ in 0..40 {
        let t: WorkTask = http
            .get(format!("{ctrl_url}/api/v1/tasks/TSK-UPD-BUSY"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if t.status == TaskLifecycleStatus::Running {
            task_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(task_running, "task did not enter RUNNING before busy check");

    let status_busy: UpdateStatusResponse = http
        .get(format!("{ctrl_url}/api/v1/updates/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let busy_node_ov = status_busy
        .nodes
        .iter()
        .find(|n| n.node_id == "node-upd-01")
        .unwrap();
    assert!(!busy_node_ov.can_upgrade);
    assert_eq!(busy_node_ov.hosted_task_count, 1);

    let busy_resp = http
        .post(format!("{ctrl_url}/api/v1/updates/nodes/node-upd-01/apply"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(busy_resp.status().as_u16(), 409);
    let err_body: ApiErrorBody = busy_resp.json().await.unwrap();
    assert_eq!(err_body.code, "ERR_NODE_BUSY");

    // 4. Verify batch-apply skips busy node with clear reason, and /api/v1/updates/jobs?limit=5 responds OK.
    let batch_resp: taskflow_proto::BatchNodeUpdateResponse = http
        .post(format!("{ctrl_url}/api/v1/updates/nodes/batch-apply"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(batch_resp.triggered.is_empty());
    assert_eq!(batch_resp.skipped.len(), 1);
    assert_eq!(batch_resp.skipped[0].node_id, "node-upd-01");
    assert!(batch_resp.skipped[0].reason.contains("active tasks"));

    let jobs_resp = http
        .get(format!("{ctrl_url}/api/v1/updates/jobs?limit=5"))
        .send()
        .await
        .unwrap();
    assert_eq!(jobs_resp.status().as_u16(), 200);

    // 5. Verify internal package download endpoint caches from mock GitHub and serves exact bytes.
    let pkg_resp = http
        .get(format!(
            "{ctrl_url}/internal/v1/updates/packages/9.9.9/{platform}/agent"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(pkg_resp.status().as_u16(), 200);
    let pkg_bytes = pkg_resp.bytes().await.unwrap();
    assert_eq!(pkg_bytes.as_ref(), mock_agent_bytes.as_slice());

    let _ = mock_stop_tx.send(());
    let _ = mock_task.await;
    assert_eq!(
        agent_a
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
    assert_eq!(
        ctrl_handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap(),
        ShutdownReceipt::GracefullyStopped
    );
}
