use axum::{Json, Router, routing::post};
use chrono::Utc;
use flate2::{Compression, write::GzEncoder};
use modorch::{
    ApplicationBuilder, ApplicationHandle, DependencyResolution, ShutdownOptions,
    config::CompositionConfig,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use taskflow_agent_mods::agent_tunnel_client::{AgentTunnelClientConfig, run_tunnel_client_loop};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitConfig, BuiltinGitFactory,
    BuiltinGitService, ControlHttpFactory, HostingProxyFactory, MigrationOrchestratorFactory,
    NodeRegistryFactory, RuntimeHealthSlot, StateLedgerFactory,
    portability::sweep_expired_import_stagings_at_root,
    portability_archive::{PortabilityBundleWriter, extract_portability_bundle_safely, hex_lower},
};
use taskflow_proto::{
    AcpPermissionMode, CommitReason, CommitWorkspaceStateRequest, ContextRefreshAuditJob,
    ContextRefreshAuditStatus, CreateCredentialRequest, CreateNodeRequest,
    CreateSharedKnowledgePackRequest, CreateSharedResourceRequest, CreateTaskItemRequest,
    CreateWorkTaskRequest, CreateWorkspaceRequest, CredentialSecretPayload, DataRepoSyncPolicy,
    DraftDispatchMode, DraftDomain, DraftKind, DraftSource, DraftStatus, ExecutionDriverMode,
    ExportBundleManifest, ExportGitRefs, GitRepoSource, InteractionTimeoutPolicy,
    KnowledgeVisibility, MigrateWorkspaceRequest, MigrationMode, MigrationPhase,
    PatchWorkspaceRequest, PortabilityDepAction, PortabilityDependencyKind, ProcessDataStoreConfig,
    QuiesceWorkspaceResponse, ResourceBindingTarget, ReviewRoundMetric, ReviewTriggerTier,
    SessionMode, SharedContextBindingSource, SharedKnowledgeEntryInput, SharedResourceSpec,
    SharedVersionMode, TaskItemStatus, TaskPriority, TodoCreatedBy, TodoKind, TodoResolutionKind,
    TodoStatus, TurnTelemetry, UpdateWorkspaceContextExportRequest, Workspace,
    WorkspaceAutoReviewOverride, WorkspaceExportMode, WorkspaceExportPreflightRequest,
    WorkspaceExportPreflightResponse, WorkspaceExportRequest, WorkspaceExportVisibility,
    WorkspaceGitHistoryMode, WorkspaceGovernanceBindingInput, WorkspaceImportApplyRequest,
    WorkspaceImportApplyResponse, WorkspaceImportDependencyMapping, WorkspaceImportIdStrategy,
    WorkspaceImportInspectResponse, WorkspaceManagedSubsession, WorkspacePortabilityAudit,
    WorkspaceResourceBindingInput, WorkspaceRetentionPolicy, WorkspaceReviewCycle,
    WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind, WorkspaceSeedFile,
    WorkspaceSharedContextBindingInput, WorkspaceStatus,
};
use taskflow_storage::{
    AtomicAcpTurnDraftDispatch, CreateDraftRecord, CreateManagedSubsessionRecord,
    CreateWorkspaceTodoInput, EnqueueWorkspaceQueuedTurnInput, NewDraftAttachmentRecord,
    StorageFactory, TaskFlowRepo,
};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

const ADMIN_TOKEN: &str = "adm-v214-secret-token-9988";
const CLUSTER_TOKEN: &str = "cls-v214-secret-token-7766";

fn toml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex_lower(&Sha256::digest(bytes))
}

fn no_proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

struct TestCluster {
    _tmp: TempDir,
    handle: ApplicationHandle,
    base_url: String,
    repos_dir: PathBuf,
    att_dir: PathBuf,
    staging_root: PathBuf,
    repo: TaskFlowRepo,
    git: BuiltinGitService,
    client: reqwest::Client,
}

impl TestCluster {
    async fn start(name: &str) -> Self {
        Self::start_inner(name, false).await
    }

    async fn start_with_auto_scheduler(name: &str) -> Self {
        Self::start_inner(name, true).await
    }

    async fn start_inner(name: &str, auto_scheduler_enabled: bool) -> Self {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let db_path = root.join("control.db");
        let repos_dir = root.join("git-repos");
        let att_dir = root.join("draft-attachments");
        let staging_root = root.join("portability-staging");
        let upd_cache = root.join("updates/cache");
        let upd_backup = root.join("updates/backup");
        let upd_state = root.join("updates/state");
        for d in [&repos_dir, &att_dir, &upd_cache, &upd_backup, &upd_state] {
            fs::create_dir_all(d).unwrap();
        }
        let db_url = format!("sqlite://{}", toml_path(&db_path));
        let auto_sched_section = if auto_scheduler_enabled {
            "[modules.auto-scheduler]\nenabled = true\n[modules.auto-scheduler.config]\nscan_interval_secs = 1\n"
        } else {
            "[modules.auto-scheduler]\nenabled = false\n"
        };
        let toml_text = format!(
            r#"
[application]
name = "{name}"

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
cluster_token = "{CLUSTER_TOKEN}"

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 10
gc_retain_secs = 0
wait_for_heartbeat = false
cluster_token = "{CLUSTER_TOKEN}"

{auto_sched_section}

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
admin_api_token = "{ADMIN_TOKEN}"
cluster_token = "{CLUSTER_TOKEN}"

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 10
"#,
            toml_path(&repos_dir),
            toml_path(&att_dir),
            toml_path(&upd_cache),
            toml_path(&upd_backup),
            toml_path(&upd_state),
        );

        let mut comp = CompositionConfig::parse(&toml_text).unwrap();
        taskflow_control_mods::propagate_shared_control_config(&mut comp);
        let runtime_health = RuntimeHealthSlot::new(name);
        let http_factory = ControlHttpFactory::new(runtime_health.clone());
        let bound = http_factory.bound_addr.clone();

        let mut builder = ApplicationBuilder::new(name);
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
        let base_url = format!("http://{addr}");
        let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
        let git = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: repos_dir.to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        Self {
            _tmp: tmp,
            handle,
            base_url,
            repos_dir,
            att_dir,
            staging_root,
            repo,
            git,
            client: no_proxy_client(),
        }
    }

    fn auth(&self) -> String {
        format!("Bearer {ADMIN_TOKEN}")
    }

    async fn export_bundle(
        &self,
        ws_id: &str,
        req: &WorkspaceExportRequest,
    ) -> (Vec<u8>, String, u64) {
        let resp = self
            .client
            .post(format!(
                "{}/api/v1/workspaces/{ws_id}/export",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .json(req)
            .send()
            .await
            .unwrap();
        let status = resp.status();
        let sha = resp
            .headers()
            .get("x-taskflow-bundle-sha256")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let redaction_hits: u64 = resp
            .headers()
            .get("x-taskflow-redaction-hits")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let bytes = resp.bytes().await.unwrap().to_vec();
        assert!(
            status.is_success(),
            "export failed ({status}): {}",
            String::from_utf8_lossy(&bytes)
        );
        (bytes, sha, redaction_hits)
    }

    async fn inspect_raw(&self, bundle_bytes: Vec<u8>) -> reqwest::Response {
        self.client
            .post(format!(
                "{}/api/v1/workspaces/import/inspect",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .header("Content-Type", "application/gzip")
            .body(bundle_bytes)
            .send()
            .await
            .unwrap()
    }

    async fn inspect_ok(&self, bundle_bytes: Vec<u8>) -> WorkspaceImportInspectResponse {
        let resp = self.inspect_raw(bundle_bytes).await;
        let status = resp.status();
        let body = resp.text().await.unwrap();
        assert!(status.is_success(), "inspect failed ({status}): {body}");
        serde_json::from_str(&body).unwrap()
    }

    async fn apply_raw(
        &self,
        staging_id: &str,
        req: &WorkspaceImportApplyRequest,
    ) -> reqwest::Response {
        self.client
            .post(format!(
                "{}/api/v1/workspaces/import/{staging_id}/apply",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .json(req)
            .send()
            .await
            .unwrap()
    }

    async fn audits(&self, ws_id: &str) -> Vec<WorkspacePortabilityAudit> {
        let v: Value = self
            .client
            .get(format!(
                "{}/api/v1/workspaces/{ws_id}/portability/audits",
                self.base_url
            ))
            .header("Authorization", self.auth())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        serde_json::from_value(v["audits"].clone()).unwrap()
    }

    async fn bind_ws_to_node(
        &self,
        ws_id: &str,
        node_id: &str,
        status: WorkspaceStatus,
    ) -> Workspace {
        static PORT_SEQ: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(20100);
        let port = PORT_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _ = self
            .repo
            .upsert_node(CreateNodeRequest {
                node_id: Some(node_id.into()),
                name: format!("Node {node_id}"),
                endpoint: format!("http://127.0.0.1:{port}"),
                zone: "AZ-1".into(),
                capability_tags: vec![],
                max_slots: 16,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                host_info: None,
            })
            .await
            .unwrap();
        let order = self
            .repo
            .create_migration_order(
                ws_id,
                &MigrateWorkspaceRequest {
                    target_node_id: Some(node_id.into()),
                    mode: MigrationMode::LiveCheckpoint,
                    operator: "admin".into(),
                    reason: "v214 e2e bind".into(),
                    force_takeover: false,
                },
            )
            .await
            .unwrap();
        let (ws, _) = self
            .repo
            .atomic_handover_epoch(ws_id, &order.order_id, Some(node_id), status)
            .await
            .unwrap();
        self.repo
            .update_migration_phase(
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

    async fn shutdown(self) {
        let _ = self
            .handle
            .shutdown_checked(ShutdownOptions::default())
            .await;
    }
}

fn base_create_ws_req(id: &str, name: &str) -> CreateWorkspaceRequest {
    CreateWorkspaceRequest {
        workspace_id: Some(id.into()),
        name: name.into(),
        owner_group: "eng".into(),
        common_goal: format!("goal for {name}"),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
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

fn extract_bundle_to_temp(bundle_bytes: &[u8]) -> (TempDir, BTreeMap<String, Vec<u8>>) {
    let dir = TempDir::new().unwrap();
    let bpath = dir.path().join("in.tfws.tar.gz");
    let out = dir.path().join("out");
    fs::write(&bpath, bundle_bytes).unwrap();
    let ext = extract_portability_bundle_safely(&bpath, &out, 64 * 1024 * 1024, 512).unwrap();
    let mut map = BTreeMap::new();
    for rel in ext.files.keys() {
        map.insert(rel.clone(), fs::read(out.join(rel)).unwrap());
    }
    (dir, map)
}

fn write_raw_tar_gz(entries: &[(&str, u8, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    {
        let mut enc = GzEncoder::new(&mut out, Compression::default());
        for &(name, typeflag, data) in entries {
            let mut hdr = [0u8; 512];
            hdr[..name.len()].copy_from_slice(name.as_bytes());
            hdr[100..108].copy_from_slice(b"0000644\0");
            let sz_s = format!("{:011o}\0", data.len());
            hdr[124..136].copy_from_slice(sz_s.as_bytes());
            hdr[148..156].fill(b' ');
            hdr[156] = typeflag;
            hdr[257..263].copy_from_slice(b"ustar\0");
            hdr[263..265].copy_from_slice(b"00");
            let chk: u32 = hdr.iter().map(|&b| b as u32).sum();
            let s = format!("{chk:06o}\0 ");
            hdr[148..156].copy_from_slice(s.as_bytes());
            enc.write_all(&hdr).unwrap();
            enc.write_all(data).unwrap();
            let rem = data.len() % 512;
            if rem != 0 {
                enc.write_all(&vec![0u8; 512 - rem]).unwrap();
            }
        }
        enc.write_all(&[0u8; 1024]).unwrap();
        enc.finish().unwrap();
    }
    out
}

fn list_stg_dirs(staging_root: &Path) -> Vec<String> {
    let Ok(rd) = fs::read_dir(staging_root) else {
        return vec![];
    };
    rd.flatten()
        .filter_map(|e| {
            let s = e.file_name().to_string_lossy().to_string();
            s.starts_with("STG-").then_some(s)
        })
        .collect()
}

async fn seed_two_commit_git(git: &BuiltinGitService, ws_id: &str) -> (String, String) {
    git.ensure_repo_with_branch(ws_id, "main").await.unwrap();
    let c1 = git
        .commit_workspace_files(
            ws_id,
            "main",
            None,
            0,
            1,
            "goal",
            &WorkspaceRetentionPolicy::ContextOnly,
            &[WorkspaceSeedFile {
                path: "README.md".into(),
                content: "rev1".into(),
            }],
            &[],
            "commit 1",
        )
        .await
        .unwrap()
        .commit_sha;
    let c2 = git
        .commit_workspace_files(
            ws_id,
            "main",
            Some(&c1),
            1,
            2,
            "goal",
            &WorkspaceRetentionPolicy::ContextOnly,
            &[
                WorkspaceSeedFile {
                    path: "README.md".into(),
                    content: "rev2".into(),
                },
                WorkspaceSeedFile {
                    path: "docs/spec.md".into(),
                    content: "spec-v2".into(),
                },
            ],
            &[],
            "commit 2",
        )
        .await
        .unwrap()
        .commit_sha;
    (c1, c2)
}

#[tokio::test]
async fn t1_head_snapshot_export_and_keep_ids_import_roundtrip() {
    let a = TestCluster::start("v214-t1-a").await;
    let b = TestCluster::start("v214-t1-b").await;

    let (ws, _) = a
        .repo
        .create_workspace(base_create_ws_req("WS-T1", "T1 Workspace"), None)
        .await
        .unwrap();
    let (_c1, c2) = seed_two_commit_git(&a.git, &ws.workspace_id).await;
    let ws = a
        .bind_ws_to_node(&ws.workspace_id, "node-t1", WorkspaceStatus::Idle)
        .await;

    let task = a
        .repo
        .create_work_task(
            &ws.workspace_id,
            CreateWorkTaskRequest {
                task_id: Some("TSK-T1".into()),
                seq_order: Some(1),
                name: "stage-1".into(),
                goal_description: "desc".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item = a
        .repo
        .create_task_item(
            &ws.workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-T1".into()),
                step_index: Some(1),
                name: "item-1".into(),
                exec_type: "ACP_TURN".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(
                    json!({ "session_mode": SessionMode::MultiTurn, "session_key": "main" }),
                ),
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                depends_on: vec![],
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();

    // Authoritative state
    a.repo
        .commit_authoritative_state(
            &ws.workspace_id,
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: 1,
                instance_token: ws.instance_token.clone().unwrap(),
                git_branch: "main".into(),
                git_commit_sha: c2.clone(),
                context_digest_sha256: sha256_hex(b"ctx"),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item.item_id.clone()),
                active_item_cursor: json!({ "item_id": item.item_id }),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-t1".into()),
                commit_reason: CommitReason::PeriodicSafepoint,
                item_status: Some(TaskItemStatus::SessionIdle),
                item_progress_pct: Some(50),
                structured_outcome: None,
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
            },
        )
        .await
        .unwrap();

    // Queued turn
    a.repo
        .enqueue_workspace_queued_turn(
            &ws.workspace_id,
            EnqueueWorkspaceQueuedTurnInput {
                session_key: "main".into(),
                prompt: "queued prompt".into(),
                agent_profile: "default".into(),
                permission_mode: AcpPermissionMode::AutoInWorkspace,
                model: None,
                thought_level: None,
                attachments: vec![],
                idempotency_key: Some("idem-t1".into()),
                target_node_id: None,
                urgent: false,
            },
        )
        .await
        .unwrap();

    // 0033 review cycle metrics
    let now = Utc::now().to_rfc3339();
    let cycle = WorkspaceReviewCycle {
        cycle_id: "RCY-T1".into(),
        workspace_id: ws.workspace_id.clone(),
        source_kind: WorkspaceReviewSourceKind::WorkTask,
        source_task_id: task.task_id.clone(),
        source_item_id: item.item_id.clone(),
        source_session_key: "main".into(),
        source_draft_id: None,
        status: WorkspaceReviewCycleStatus::Reviewing,
        trigger_tier: ReviewTriggerTier::Tier1,
        trigger_reasons: vec!["manual".into()],
        review_base_commits: BTreeMap::new(),
        review_target_commits: BTreeMap::new(),
        dirty_fingerprint_before: None,
        current_review_item_id: None,
        current_review_session_key: None,
        current_remediate_item_id: None,
        remediate_round: 0,
        max_remediate_rounds: 2,
        total_auto_rounds_used: 1,
        max_total_auto_rounds: 3,
        last_verdict: None,
        last_p0_count: 1,
        last_p1_count: 2,
        last_p2_count: 3,
        initial_p0_count: 1,
        initial_p1_count: 2,
        initial_p2_count: 3,
        round_metrics: vec![ReviewRoundMetric {
            round: 0,
            verdict: None,
            p0: 1,
            p1: 2,
            p2: 3,
            duration_ms: Some(120),
            finding_ids: vec!["F-01".into()],
        }],
        findings: vec![],
        escalation_reason: None,
        last_summary: None,
        supplemental_notes: vec![],
        finding_decisions: vec![],
        barrier_released: false,
        expected_epoch: ws.current_epoch,
        context_revision: 1,
        created_at: now.clone(),
        updated_at: now,
        finished_at: None,
    };
    a.repo.create_review_cycle_if_clear(&cycle).await.unwrap();

    // Managed subsession
    a.repo
        .create_managed_subsession(CreateManagedSubsessionRecord {
            subsession_id: "SUB-T1".into(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "sub-t1".into(),
            parent_session_key: "main".into(),
            title: "sub".into(),
            goal: "sub goal".into(),
            context_brief: "brief".into(),
            context_files: vec!["README.md".into()],
            focus_repos: vec![],
            task_id: task.task_id.clone(),
            item_id: item.item_id.clone(),
        })
        .await
        .unwrap();

    // Auth check: unauthenticated & orchestrator token must be rejected with 401
    let unauth = a
        .client
        .post(format!(
            "{}/api/v1/workspaces/WS-T1/export/preflight",
            a.base_url
        ))
        .json(&WorkspaceExportPreflightRequest::default())
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let orch = a.repo.derive_orchestrator_token("WS-T1");
    let orch_resp = a
        .client
        .post(format!(
            "{}/api/v1/workspaces/WS-T1/export/preflight",
            a.base_url
        ))
        .header("Authorization", format!("Bearer {orch}"))
        .json(&WorkspaceExportPreflightRequest::default())
        .send()
        .await
        .unwrap();
    assert_eq!(orch_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Preflight
    let pf: WorkspaceExportPreflightResponse = a
        .client
        .post(format!(
            "{}/api/v1/workspaces/WS-T1/export/preflight",
            a.base_url
        ))
        .header("Authorization", a.auth())
        .json(&WorkspaceExportPreflightRequest {
            export_mode: WorkspaceExportMode::Clone,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(pf.blockers.is_empty());

    // Export HEAD_SNAPSHOT
    let (bundle, sha, _) = a
        .export_bundle(
            "WS-T1",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                auto_pause: false,
                target_cluster_label: None,
            },
        )
        .await;
    assert_eq!(sha.len(), 64);
    let (_d, files) = extract_bundle_to_temp(&bundle);
    let refs: ExportGitRefs = serde_json::from_slice(&files["git/refs.json"]).unwrap();
    let pkg_head = refs.packaged_head_commit_sha.clone().unwrap();
    assert_eq!(refs.original_head_commit_sha.as_deref(), Some(c2.as_str()));
    assert_ne!(pkg_head, c2);

    // Import into cluster B with KEEP_IDS
    let insp = b.inspect_ok(bundle).await;
    assert!(!insp.workspace_id_conflict);
    assert_eq!(insp.manifest.counts.tasks, 1);
    assert_eq!(insp.manifest.counts.items, 1);
    assert_eq!(insp.manifest.counts.queued_turns, 1);
    assert_eq!(insp.manifest.counts.review_cycles, 1);
    assert_eq!(insp.manifest.counts.subsessions, 1);

    let applied_resp = b
        .apply_raw(
            &insp.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::KeepIds,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(applied_resp.status(), reqwest::StatusCode::OK);
    let applied: WorkspaceImportApplyResponse = applied_resp.json().await.unwrap();
    assert_eq!(applied.workspace.workspace_id, "WS-T1");
    assert_eq!(applied.workspace.status, WorkspaceStatus::Unbound);
    assert_eq!(applied.workspace.current_epoch, 0);
    assert_eq!(
        applied.workspace.head_commit_sha.as_deref(),
        Some(pkg_head.as_str())
    );

    let readme = b
        .git
        .read_file_at_commit("WS-T1", &pkg_head, "README.md")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(String::from_utf8(readme).unwrap(), "rev2");

    let cycles = b
        .repo
        .list_workspace_review_cycles("WS-T1", 10)
        .await
        .unwrap();
    assert_eq!(cycles.len(), 1);
    assert_eq!(cycles[0].initial_p0_count, 1);
    assert_eq!(cycles[0].initial_p1_count, 2);
    assert_eq!(cycles[0].initial_p2_count, 3);
    assert_eq!(cycles[0].round_metrics.len(), 1);
    assert_eq!(cycles[0].round_metrics[0].p2, 3);

    let subs: Vec<WorkspaceManagedSubsession> = b
        .repo
        .list_workspace_managed_subsessions("WS-T1")
        .await
        .unwrap();
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0].subsession_id, "SUB-T1");

    let turns = b.repo.list_workspace_queued_turns("WS-T1").await.unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].prompt, "queued prompt");

    assert!(
        a.audits("WS-T1")
            .await
            .iter()
            .any(|x| x.direction == "EXPORT")
    );
    assert!(
        b.audits("WS-T1")
            .await
            .iter()
            .any(|x| x.direction == "IMPORT")
    );

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn t2_full_history_preserves_commits_and_tags_sha_parity() {
    let a = TestCluster::start("v214-t2-a").await;
    let b = TestCluster::start("v214-t2-b").await;
    let (ws, _) = a
        .repo
        .create_workspace(base_create_ws_req("WS-T2", "T2 History"), None)
        .await
        .unwrap();
    let (c1, c2) = seed_two_commit_git(&a.git, &ws.workspace_id).await;
    let tag_path = a.repos_dir.join("WS-T2.git").join("refs/tags/v1.0.0");
    fs::write(&tag_path, format!("{c1}\n")).unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-T2",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                git_history_mode: WorkspaceGitHistoryMode::FullHistory,
                ..Default::default()
            },
        )
        .await;
    let insp = b.inspect_ok(bundle).await;
    let resp = b
        .apply_raw(&insp.staging_id, &WorkspaceImportApplyRequest::default())
        .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert!(b.git.commit_exists("WS-T2", &c1).await.unwrap());
    assert!(b.git.commit_exists("WS-T2", &c2).await.unwrap());
    let imported_tag = fs::read_to_string(b.repos_dir.join("WS-T2.git/refs/tags/v1.0.0")).unwrap();
    assert_eq!(imported_tag.trim(), c1);

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn t3_migrate_enforces_active_and_pds_push_gates_and_pauses_source_without_deleting() {
    let a = TestCluster::start("v214-t3-a").await;

    // 1. ACTIVE workspace without auto_pause -> 409
    let (ws_act, _) = a
        .repo
        .create_workspace(base_create_ws_req("WS-T3-ACT", "Active"), None)
        .await
        .unwrap();
    let _ = a
        .bind_ws_to_node(&ws_act.workspace_id, "node-t3", WorkspaceStatus::Active)
        .await;
    let resp_act = a
        .client
        .post(format!("{}/api/v1/workspaces/WS-T3-ACT/export", a.base_url))
        .header("Authorization", a.auth())
        .json(&WorkspaceExportRequest {
            export_mode: WorkspaceExportMode::Migrate,
            git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
            auto_pause: false,
            target_cluster_label: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resp_act.status(), reqwest::StatusCode::CONFLICT);

    // 2. Dirty writable PDS -> 409
    let mut dirty_req = base_create_ws_req("WS-T3-PDS", "Dirty PDS");
    dirty_req.process_data_store = Some(ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: "https://example.com/data.git".into(),
        sync_policy: DataRepoSyncPolicy::RequireCleanAndPush,
        ..Default::default()
    });
    a.repo.create_workspace(dirty_req, None).await.unwrap();
    let ws_pds = a
        .bind_ws_to_node("WS-T3-PDS", "node-t3-pds", WorkspaceStatus::Paused)
        .await;
    a.repo
        .commit_authoritative_state(
            "WS-T3-PDS",
            CommitWorkspaceStateRequest {
                epoch: ws_pds.current_epoch,
                context_revision: 1,
                instance_token: ws_pds.instance_token.unwrap(),
                git_branch: "main".into(),
                git_commit_sha: "0000000000000000000000000000000000000001".into(),
                context_digest_sha256: sha256_hex(b"pds"),
                trigger_task_id: None,
                trigger_item_id: None,
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-t3-pds".into()),
                commit_reason: CommitReason::PeriodicSafepoint,
                item_status: None,
                item_progress_pct: None,
                structured_outcome: None,
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: Some("main".into()),
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                data_repo_dirty_count: Some(3),
                data_repos_state: vec![],
                runtime_seq: 1,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                turn_telemetry: None,
                diagnostic_snapshot: None,
                data_repo_export_snapshots: vec![],
            },
        )
        .await
        .unwrap();
    let resp_dirty = a
        .client
        .post(format!("{}/api/v1/workspaces/WS-T3-PDS/export", a.base_url))
        .header("Authorization", a.auth())
        .json(&WorkspaceExportRequest {
            export_mode: WorkspaceExportMode::Migrate,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resp_dirty.status(), reqwest::StatusCode::CONFLICT);

    // 3. READ_ONLY_PULL PDS is exempt, source becomes PAUSED with migrated_out_meta (NOT deleted)
    let mut ro_req = base_create_ws_req("WS-T3-RO", "RO PDS");
    ro_req.process_data_store = Some(ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: "https://example.com/ro-data.git".into(),
        sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
        ..Default::default()
    });
    a.repo.create_workspace(ro_req, None).await.unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-T3-RO").await;
    let _ = a
        .export_bundle(
            "WS-T3-RO",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Migrate,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                auto_pause: false,
                target_cluster_label: Some("cluster-b".into()),
            },
        )
        .await;
    let after = a.repo.get_workspace("WS-T3-RO").await.unwrap();
    assert_eq!(after.status, WorkspaceStatus::Paused);
    let meta = after.migrated_out_meta.expect("migrated_out_meta set");
    assert_eq!(meta.mode, WorkspaceExportMode::Migrate);
    assert_eq!(meta.target_cluster_label.as_deref(), Some("cluster-b"));

    a.shutdown().await;
}

#[tokio::test]
async fn t4_id_conflict_409_and_remap_ids_cascades_foreign_keys_and_superseded_by_item_id() {
    let a = TestCluster::start("v214-t4-a").await;
    let (ws, _) = a
        .repo
        .create_workspace(base_create_ws_req("WS-T4", "T4 Remap"), None)
        .await
        .unwrap();
    let (_c1, c2) = seed_two_commit_git(&a.git, "WS-T4").await;
    let ws = a
        .bind_ws_to_node(&ws.workspace_id, "node-t4", WorkspaceStatus::Idle)
        .await;
    let task = a
        .repo
        .create_work_task(
            "WS-T4",
            CreateWorkTaskRequest {
                task_id: Some("TSK-T4".into()),
                seq_order: Some(1),
                name: "s1".into(),
                goal_description: "g".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item1 = a
        .repo
        .create_task_item(
            "WS-T4",
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-T4-1".into()),
                step_index: Some(1),
                name: "i1".into(),
                exec_type: "ACP_TURN".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({})),
                exec_command: "one".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                depends_on: vec![],
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    let item2 = a
        .repo
        .create_task_item(
            "WS-T4",
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-T4-2".into()),
                step_index: Some(2),
                name: "i2".into(),
                exec_type: "ACP_TURN".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({})),
                exec_command: "two".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                depends_on: vec![item1.item_id.clone()],
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    a.repo
        .commit_authoritative_state(
            "WS-T4",
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: 1,
                instance_token: ws.instance_token.clone().unwrap(),
                git_branch: "main".into(),
                git_commit_sha: c2.clone(),
                context_digest_sha256: sha256_hex(b"t4"),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item1.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-t4".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: None,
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
            },
        )
        .await
        .unwrap();
    a.repo
        .commit_authoritative_state(
            "WS-T4",
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: 2,
                instance_token: ws.instance_token.unwrap(),
                git_branch: "main".into(),
                git_commit_sha: c2,
                context_digest_sha256: sha256_hex(b"t4-2"),
                trigger_task_id: Some(task.task_id.clone()),
                trigger_item_id: Some(item2.item_id.clone()),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-t4".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: Some(json!({
                    "turn_harvest": {
                        "goal_alignment": "PASS",
                        "summary": "superseded item completed cleanly",
                        "review_verdict": "LGTM",
                        "severity_counts": { "p0": 0, "p1": 0, "p2": 0 }
                    }
                })),
                guard_runs: vec![],
                item_error: None,
                data_repo_branch: None,
                data_repo_commit_sha: None,
                data_repos_snapshot: vec![],
                data_repo_dirty_count: None,
                data_repos_state: vec![],
                runtime_seq: 2,
                item_status_already_reported: false,
                turn_changed_files: vec![],
                turn_telemetry: None,
                diagnostic_snapshot: None,
                data_repo_export_snapshots: vec![],
            },
        )
        .await
        .unwrap();
    a.repo
        .acknowledge_task_item_outcome(
            "WS-T4",
            &item1.item_id,
            Some(&item2.item_id),
            Some("superseded"),
        )
        .await
        .unwrap();
    let _todo = a
        .repo
        .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
            workspace_id: "WS-T4".into(),
            kind: TodoKind::ManualFollowup,
            priority: TaskPriority::P1,
            title: "t4 todo".into(),
            summary: "sum".into(),
            options: vec![],
            session_key: "main".into(),
            task_id: Some(task.task_id.clone()),
            item_id: Some(item2.item_id.clone()),
            turn_index: None,
            draft_id: None,
            dedup_key: "dedup-t4".into(),
            created_by: TodoCreatedBy::AdminUi,
        })
        .await
        .unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-T4",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    let insp = a.inspect_ok(bundle).await;
    assert!(insp.workspace_id_conflict);

    // KEEP_IDS must 409 AND keep staging INSPECTED for retry
    let conflict_resp = a
        .apply_raw(
            &insp.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::KeepIds,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(conflict_resp.status(), reqwest::StatusCode::CONFLICT);
    let stg = a
        .repo
        .get_import_staging(&insp.staging_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stg.status, "INSPECTED");

    // Retry SAME staging_id with REMAP_IDS
    let ok_resp = a
        .apply_raw(
            &insp.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-T4-COPY".into()),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(ok_resp.status(), reqwest::StatusCode::OK);
    let applied: WorkspaceImportApplyResponse = ok_resp.json().await.unwrap();
    let new_i1 = applied.id_remap.get("ITM-T4-1").unwrap();
    let new_i2 = applied.id_remap.get("ITM-T4-2").unwrap();
    assert_ne!(new_i1, "ITM-T4-1");
    assert_ne!(new_i2, "ITM-T4-2");

    let got_i1 = a.repo.get_task_item(new_i1).await.unwrap();
    let got_i2 = a.repo.get_task_item(new_i2).await.unwrap();
    assert_eq!(
        got_i1.superseded_by_item_id.as_deref(),
        Some(new_i2.as_str())
    );
    assert_eq!(got_i2.depends_on, vec![new_i1.clone()]);

    let todos = a
        .repo
        .list_control_todos(Some("WS-T4-COPY"), Some(TodoStatus::Open), None, false, 20)
        .await
        .unwrap();
    assert_eq!(todos.items.len(), 1);
    assert_eq!(todos.items[0].item_id.as_deref(), Some(new_i2.as_str()));

    a.shutdown().await;
}

#[tokio::test]
async fn t5_bundle_zero_credential_plaintext_and_deep_redaction() {
    let a = TestCluster::start("v214-t5-a").await;
    let pw_secret = "SuperSecretPwd#2026_XYZZY";
    let tok_secret = "sk-live-very-secret-token-987654321";
    let _ = a
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRD-T5-PW".into()),
            name: "pw".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::Password {
                username: "u".into(),
                password: pw_secret.into(),
            },
        })
        .await
        .unwrap();
    let _ = a
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRD-T5-TK".into()),
            name: "tk".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: tok_secret.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();

    let orch_tok = a.repo.derive_orchestrator_token("WS-T5");
    let mut req = base_create_ws_req("WS-T5", "T5 Redact");
    req.common_goal = format!("leak {pw_secret} and {tok_secret} and {orch_tok} and {ADMIN_TOKEN}");
    a.repo.create_workspace(req, None).await.unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-T5").await;
    a.repo
        .create_work_task(
            "WS-T5",
            CreateWorkTaskRequest {
                task_id: Some("TSK-T5".into()),
                seq_order: Some(1),
                name: format!("task-{pw_secret}"),
                goal_description: format!("cls={CLUSTER_TOKEN}"),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();

    let (bundle, _, redaction_hits) = a
        .export_bundle(
            "WS-T5",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    assert!(
        redaction_hits >= 4,
        "expected deep redaction hits, got {redaction_hits}"
    );

    let (_d, files) = extract_bundle_to_temp(&bundle);
    for (rel, bytes) in files {
        let text = String::from_utf8_lossy(&bytes);
        for forbidden in [
            pw_secret,
            tok_secret,
            orch_tok.as_str(),
            ADMIN_TOKEN,
            CLUSTER_TOKEN,
        ] {
            assert!(
                !text.contains(forbidden),
                "leaked secret inside bundle entry '{rel}'"
            );
        }
    }

    a.shutdown().await;
}

#[tokio::test]
async fn t6_external_dependencies_including_workorch_llm_endpoints_and_missing_cred_409_guard() {
    let a = TestCluster::start("v214-t6-a").await;
    let b = TestCluster::start("v214-t6-b").await;

    let _ = a
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRD-GIT-A".into()),
            name: "Git A".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "git-tok-a".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let _ = a
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRD-PDS-A".into()),
            name: "PDS A".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "pds-tok-a".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();

    let (ep_primary, _) = a
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: Some("RES-EP-1".into()),
            name: "LLM Primary".into(),
            default_alias: "llm_primary".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://llm1.local/v1".into(),
                environment: None,
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    let (ep_extra, _) = a
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: Some("RES-EP-2".into()),
            name: "LLM Extra".into(),
            default_alias: "llm_extra".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://llm2.local/v1".into(),
                environment: None,
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    let (ep_rev, _) = a
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: Some("RES-EP-REV".into()),
            name: "LLM Review".into(),
            default_alias: "llm_rev".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://llm-rev.local/v1".into(),
                environment: None,
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();

    // Upstream workspace export
    let (up_ws, _) = a
        .repo
        .create_workspace(base_create_ws_req("WS-T6-UP", "Upstream"), None)
        .await
        .unwrap();
    a.repo
        .upsert_workspace_context_export(
            &up_ws.workspace_id,
            UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::OwnerGroup,
                allowed_consumer_workspace_ids: vec![],
                export_globs: vec!["docs/*.md".into()],
                exclude_globs: vec![],
                include_delivery_summary: true,
                summary_max_entries: 5,
                data_repo_exports: vec![],
            },
        )
        .await
        .unwrap();

    // Shared knowledge pack
    let pack = a
        .repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "pack-t6".into(),
            name: "Pack T6".into(),
            owner_group: Some("eng".into()),
            tags: vec![],
            description: "".into(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "guide.md".into(),
                title: "Guide".into(),
                content_markdown: "hi".into(),
            }],
            origin_metadata: None,
            auto_attach_rules: None,
        })
        .await
        .unwrap();

    let mut req = base_create_ws_req("WS-T6", "T6 Deps");
    req.git_source = GitRepoSource::External {
        repo_url: "https://example.com/app.git".into(),
        base_ref: "main".into(),
        credential_ref: Some("cred:CRD-GIT-A".into()),
    };
    req.process_data_store = Some(ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: "https://example.com/pds.git".into(),
        credential_ref: Some("cred:CRD-PDS-A".into()),
        sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
        ..Default::default()
    });
    req.acp_llm_endpoint_resource_id = Some(ep_primary.resource_id.clone());
    req.acp_llm_extra_endpoint_resource_ids = vec![ep_extra.resource_id.clone()];
    req.auto_review_override = Some(WorkspaceAutoReviewOverride {
        review_llm_endpoint_resource_id: Some(ep_rev.resource_id.clone()),
        ..Default::default()
    });
    req.resource_bindings = vec![WorkspaceResourceBindingInput {
        binding_id: None,
        target: ResourceBindingTarget::DirectResource {
            resource_id: ep_primary.resource_id.clone(),
            alias_override: Some("primary_ep".into()),
            env_aliases: BTreeMap::new(),
        },
        read_only_notice: None,
    }];
    req.governance_bindings = vec![WorkspaceGovernanceBindingInput {
        profile_id: "gov-core-engineering".into(),
        version_mode: Default::default(),
        pinned_revision: None,
        enabled: true,
        disabled_guard_rule_ids: vec![],
        extra_charter_rules: vec![],
        guard_overrides: vec![],
        extra_guard_rules: vec![],
        sort_order: 0,
    }];
    a.repo.create_workspace(req, None).await.unwrap();
    a.repo
        .replace_workspace_shared_context_bindings(
            "WS-T6",
            &[
                WorkspaceSharedContextBindingInput {
                    alias: "pack_a".into(),
                    source: SharedContextBindingSource::KnowledgePack {
                        pack_id: pack.pack_id.clone(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_revision: None,
                    },
                    match_keywords: vec![],
                    sort_order: 1,
                    read_only_notice: None,
                },
                WorkspaceSharedContextBindingInput {
                    alias: "up_a".into(),
                    source: SharedContextBindingSource::WorkspaceExport {
                        source_workspace_id: up_ws.workspace_id.clone(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_commit_sha: None,
                        selected_paths: vec![],
                        include_delivery_summary: true,
                    },
                    match_keywords: vec![],
                    sort_order: 2,
                    read_only_notice: None,
                },
            ],
        )
        .await
        .unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-T6",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    let insp = b.inspect_ok(bundle.clone()).await;

    let kinds: Vec<_> = insp.dependencies.iter().filter_map(|d| d.kind).collect();
    assert!(kinds.contains(&PortabilityDependencyKind::Credential));
    assert!(kinds.contains(&PortabilityDependencyKind::SharedResource));
    assert!(kinds.contains(&PortabilityDependencyKind::GovernanceProfile));
    assert!(kinds.contains(&PortabilityDependencyKind::SharedKnowledgePack));
    assert!(kinds.contains(&PortabilityDependencyKind::UpstreamWorkspaceExport));
    assert!(
        insp.dependencies
            .iter()
            .any(|d| d.source_ref_id == ep_primary.resource_id)
    );
    assert!(
        insp.dependencies
            .iter()
            .any(|d| d.source_ref_id == ep_extra.resource_id)
    );
    assert!(
        insp.dependencies
            .iter()
            .any(|d| d.source_ref_id == ep_rev.resource_id)
    );

    // Unbound required creds without opt-in -> 409
    let blocked = b
        .apply_raw(
            &insp.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::KeepIds,
                allow_missing_required_creds_unbound: false,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(blocked.status(), reqwest::StatusCode::CONFLICT);

    // Allow unbound -> imports with portability_pending_creds populated & START blocked with 409
    let ok_unbound = b
        .apply_raw(
            &insp.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::KeepIds,
                allow_missing_required_creds_unbound: true,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(ok_unbound.status(), reqwest::StatusCode::OK);
    let applied: WorkspaceImportApplyResponse = ok_unbound.json().await.unwrap();
    assert!(!applied.pending_required_credentials.is_empty());

    let start_blocked = b
        .client
        .post(format!("{}/api/v1/workspaces/WS-T6/actions", b.base_url))
        .header("Authorization", b.auth())
        .json(&json!({ "action": "START" }))
        .send()
        .await
        .unwrap();
    assert_eq!(start_blocked.status(), reqwest::StatusCode::CONFLICT);
    let start_msg = start_blocked.text().await.unwrap();
    assert!(start_msg.contains("unresolved portability credentials"));

    // Create target cred on B, PATCH workspace to rebind both Git and PDS creds -> clears pending
    let _ = b
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRD-B".into()),
            name: "Cred B".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-b".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let patched = b
        .repo
        .patch_workspace(
            "WS-T6",
            PatchWorkspaceRequest {
                git_source_credential_ref: Some("cred:CRD-B".into()),
                process_data_store: Some(ProcessDataStoreConfig {
                    enabled: true,
                    git_repo_url: "https://example.com/pds.git".into(),
                    credential_ref: Some("cred:CRD-B".into()),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(patched.portability_pending_creds.is_empty());
    let start_after = b
        .client
        .post(format!("{}/api/v1/workspaces/WS-T6/actions", b.base_url))
        .header("Authorization", b.auth())
        .json(&json!({ "action": "START" }))
        .send()
        .await
        .unwrap();
    assert!(
        !start_after
            .text()
            .await
            .unwrap()
            .contains("unresolved portability credentials")
    );

    // Second import with REMAP_IDS + REBIND rewrites WorkOrch endpoint & creds cleanly
    let (ep_b, _) = b
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: Some("RES-EP-B".into()),
            name: "LLM B".into(),
            default_alias: "llm_b".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://llm-b.local/v1".into(),
                environment: None,
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    let insp2 = b.inspect_ok(bundle).await;
    let rebind_resp = b
        .apply_raw(
            &insp2.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-T6-REBIND".into()),
                dependency_mappings: vec![
                    WorkspaceImportDependencyMapping {
                        dep_key: "cred:CRD-GIT-A".into(),
                        action: PortabilityDepAction::Rebind,
                        target_ref_id: Some("cred:CRD-B".into()),
                    },
                    WorkspaceImportDependencyMapping {
                        dep_key: "cred:CRD-PDS-A".into(),
                        action: PortabilityDepAction::Rebind,
                        target_ref_id: Some("cred:CRD-B".into()),
                    },
                    WorkspaceImportDependencyMapping {
                        dep_key: "res:RES-EP-1".into(),
                        action: PortabilityDepAction::Rebind,
                        target_ref_id: Some(ep_b.resource_id.clone()),
                    },
                    WorkspaceImportDependencyMapping {
                        dep_key: "res:RES-EP-REV".into(),
                        action: PortabilityDepAction::Rebind,
                        target_ref_id: Some(ep_b.resource_id.clone()),
                    },
                ],
                ..Default::default()
            },
        )
        .await;
    let rb_status = rebind_resp.status();
    let rb_body = rebind_resp.text().await.unwrap();
    assert_eq!(
        rb_status,
        reqwest::StatusCode::OK,
        "t6 REBIND failed: {rb_body}"
    );
    let rb_ws = b.repo.get_workspace("WS-T6-REBIND").await.unwrap();
    assert!(rb_ws.portability_pending_creds.is_empty());
    assert_eq!(
        rb_ws.acp_llm_endpoint_resource_id.as_deref(),
        Some("RES-EP-B")
    );
    assert_eq!(
        rb_ws
            .auto_review_override
            .as_ref()
            .and_then(|o| o.review_llm_endpoint_resource_id.as_deref()),
        Some("RES-EP-B")
    );

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn t7_dispatched_draft_never_auto_completed_and_attachment_sha256_roundtrip() {
    let a = TestCluster::start("v214-t7-a").await;
    let b = TestCluster::start("v214-t7-b").await;
    a.repo
        .create_workspace(base_create_ws_req("WS-T7", "T7 Drafts"), None)
        .await
        .unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-T7").await;

    let d1 = a
        .repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-T7-1".into()),
            raw_content: "keep dispatched".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("D1".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Todo),
            tags: vec![],
            priority: Some(TaskPriority::P1),
            matched_workspace_id: Some("WS-T7".into()),
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            matched_catalog_rev: None,
            initial_locked_fields: None,
            origin: None,
        })
        .await
        .unwrap();
    let payload = b"\x89PNG\r\n\x1a\nfake-attachment-binary-bytes-v214";
    let sha = sha256_hex(payload);
    let rel = format!("{}/ATT-T7_bin.png", d1.draft_id);
    let full = a.att_dir.join(&rel);
    fs::create_dir_all(full.parent().unwrap()).unwrap();
    fs::write(&full, payload).unwrap();
    a.repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: Some("ATT-T7-1".into()),
            draft_id: d1.draft_id.clone(),
            original_filename: "bin.png".into(),
            mime_type: "image/png".into(),
            size_bytes: payload.len() as u64,
            sha256: sha.clone(),
            storage_rel_path: rel,
        })
        .await
        .unwrap();
    a.repo
        .dispatch_draft_acp_turn_atomic(AtomicAcpTurnDraftDispatch {
            draft_id: d1.draft_id.clone(),
            workspace_id: "WS-T7".into(),
            session_key: "main".into(),
            agent_profile: "default".into(),
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            prompt: "execute".into(),
            model: None,
            thought_level: None,
            attachments: vec![],
            main_system_context: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-T7",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;

    // KEEP_IDS on B
    let insp_b = b.inspect_ok(bundle.clone()).await;
    let res_b = b
        .apply_raw(&insp_b.staging_id, &WorkspaceImportApplyRequest::default())
        .await;
    assert_eq!(res_b.status(), reqwest::StatusCode::OK);
    let d1_b = b.repo.get_draft("DRF-T7-1").await.unwrap();
    assert_eq!(d1_b.status, DraftStatus::Dispatched);
    assert_eq!(d1_b.dispatched_mode, Some(DraftDispatchMode::AcpTurn));
    assert_eq!(d1_b.attachments.len(), 1);
    let (_, rel_b) = b
        .repo
        .get_draft_attachment_with_path("DRF-T7-1", &d1_b.attachments[0].attachment_id)
        .await
        .unwrap();
    let bytes_b = fs::read(b.att_dir.join(rel_b.unwrap())).unwrap();
    assert_eq!(sha256_hex(&bytes_b), sha);

    // REMAP_IDS on A
    let insp_a = a.inspect_ok(bundle).await;
    let res_a = a
        .apply_raw(
            &insp_a.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-T7-R".into()),
                ..Default::default()
            },
        )
        .await;
    let status_a = res_a.status();
    let body_a = res_a.text().await.unwrap();
    assert_eq!(
        status_a,
        reqwest::StatusCode::OK,
        "t7 REMAP_IDS failed: {body_a}"
    );
    let applied_a: WorkspaceImportApplyResponse = serde_json::from_str(&body_a).unwrap();
    let new_d = applied_a.id_remap.get("DRF-T7-1").unwrap();
    let d_r = a.repo.get_draft(new_d).await.unwrap();
    assert_eq!(d_r.status, DraftStatus::Dispatched);
    assert_eq!(d_r.attachments.len(), 1);
    let (_, rel_r) = a
        .repo
        .get_draft_attachment_with_path(new_d, &d_r.attachments[0].attachment_id)
        .await
        .unwrap();
    let bytes_r = fs::read(a.att_dir.join(rel_r.unwrap())).unwrap();
    assert_eq!(sha256_hex(&bytes_r), sha);

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn t8_rejects_path_traversal_symlink_tampered_checksum_and_future_schema_version() {
    let b = TestCluster::start("v214-t8-b").await;

    let traversal = write_raw_tar_gz(&[("../evil", b'0', b"x")]);
    assert!(b.inspect_raw(traversal).await.status().is_client_error());

    let symlink = write_raw_tar_gz(&[("link", b'2', b"")]);
    assert!(b.inspect_raw(symlink).await.status().is_client_error());

    let fake_chk = format!("{}  manifest.json\n", "0".repeat(64));
    let tampered = write_raw_tar_gz(&[
        ("manifest.json", b'0', b"{}"),
        ("checksums.sha256", b'0', fake_chk.as_bytes()),
    ]);
    assert!(b.inspect_raw(tampered).await.status().is_client_error());

    // Future schema version 99 -> 409 Conflict + staging cleaned
    let fut_path = b._tmp.path().join("future.tfws.tar.gz");
    let mut w = PortabilityBundleWriter::create(&fut_path).unwrap();
    let fut_manifest = ExportBundleManifest {
        bundle_schema_version: 99,
        origin_workspace_id: "WS-FUT".into(),
        ..Default::default()
    };
    w.add_bytes("manifest.json", &serde_json::to_vec(&fut_manifest).unwrap())
        .unwrap();
    w.add_bytes("dependency_manifest.json", b"{}").unwrap();
    w.add_bytes("workspace_snapshot.json", b"{}").unwrap();
    w.add_bytes(
        "git/refs.json",
        &serde_json::to_vec(&ExportGitRefs::default()).unwrap(),
    )
    .unwrap();
    w.add_bytes("git/repo.pack", b"").unwrap();
    w.finish().unwrap();
    let fut_bytes = fs::read(&fut_path).unwrap();
    let fut_resp = b.inspect_raw(fut_bytes).await;
    assert_eq!(fut_resp.status(), reqwest::StatusCode::CONFLICT);
    assert!(list_stg_dirs(&b.staging_root).is_empty());

    b.shutdown().await;
}

#[tokio::test]
async fn t9_three_storage_atomic_rollback_and_expired_staging_sweeper() {
    let a = TestCluster::start("v214-t9-a").await;
    let b = TestCluster::start("v214-t9-b").await;
    a.repo
        .create_workspace(base_create_ws_req("WS-T9", "T9 Rollback"), None)
        .await
        .unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-T9").await;

    let (bundle, sha, _) = a
        .export_bundle(
            "WS-T9",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;

    // (a) Colliding BuiltinGit dir causes rollback of SQLite workspace + FAILED_ROLLED_BACK audit
    fs::create_dir_all(b.repos_dir.join("WS-T9.git")).unwrap();
    let insp = b.inspect_ok(bundle.clone()).await;
    let fail_resp = b
        .apply_raw(&insp.staging_id, &WorkspaceImportApplyRequest::default())
        .await;
    assert_eq!(fail_resp.status(), reqwest::StatusCode::CONFLICT);
    assert!(b.repo.get_workspace("WS-T9").await.is_err());
    assert!(
        b.audits("WS-T9")
            .await
            .iter()
            .any(|au| au.result_status == "FAILED_ROLLED_BACK")
    );

    // (b) Direct DB fault injection rolls back single write tx
    let (snap, dep, _, _) = a
        .repo
        .export_workspace_portability_data("WS-T9")
        .await
        .unwrap();
    let tx_err = b
        .repo
        .apply_workspace_portability_import_atomic(
            &snap,
            &dep,
            &ExportGitRefs::default(),
            &WorkspaceImportApplyRequest::default(),
            None,
            true,
        )
        .await;
    assert!(tx_err.is_err());
    assert!(b.repo.get_workspace("WS-T9").await.is_err());

    // (c) Expired staging sweeper removes dir and marks EXPIRED
    let exp_dir = b.staging_root.join("STG-EXPIRED");
    fs::create_dir_all(&exp_dir).unwrap();
    b.repo
        .create_import_staging(
            "STG-EXPIRED",
            "STG-EXPIRED",
            &sha,
            "WS-T9",
            "CLONE",
            "{}",
            "{}",
            "2000-01-01T00:00:00Z",
        )
        .await
        .unwrap();
    sweep_expired_import_stagings_at_root(&b.repo, &b.staging_root, &b.att_dir).await;
    assert!(!exp_dir.exists());
    assert_eq!(
        b.repo
            .get_import_staging("STG-EXPIRED")
            .await
            .unwrap()
            .unwrap()
            .status,
        "EXPIRED"
    );

    // (d) DELETE /import/{staging_id} removes dir and DB row
    let insp_del = b.inspect_ok(bundle).await;
    let del_dir = b.staging_root.join(&insp_del.staging_id);
    assert!(del_dir.exists());
    let del_resp = b
        .client
        .delete(format!(
            "{}/api/v1/workspaces/import/{}",
            b.base_url, insp_del.staging_id
        ))
        .header("Authorization", b.auth())
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), reqwest::StatusCode::OK);
    assert!(!del_dir.exists());
    assert!(
        b.repo
            .get_import_staging(&insp_del.staging_id)
            .await
            .unwrap()
            .is_none()
    );

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn t10_migrates_only_open_non_self_inspection_todos() {
    let a = TestCluster::start("v214-t10-a").await;
    let b = TestCluster::start("v214-t10-b").await;
    a.repo
        .create_workspace(base_create_ws_req("WS-T10", "T10 Todos"), None)
        .await
        .unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-T10").await;

    let open_manual = a
        .repo
        .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
            workspace_id: "WS-T10".into(),
            kind: TodoKind::ManualFollowup,
            priority: TaskPriority::P1,
            title: "keep me".into(),
            summary: "s".into(),
            options: vec![],
            session_key: "main".into(),
            task_id: None,
            item_id: None,
            turn_index: None,
            draft_id: None,
            dedup_key: "t10-open".into(),
            created_by: TodoCreatedBy::AdminUi,
        })
        .await
        .unwrap()
        .record;
    let resolved_manual = a
        .repo
        .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
            workspace_id: "WS-T10".into(),
            kind: TodoKind::ManualFollowup,
            priority: TaskPriority::P2,
            title: "drop resolved".into(),
            summary: "s".into(),
            options: vec![],
            session_key: "main".into(),
            task_id: None,
            item_id: None,
            turn_index: None,
            draft_id: None,
            dedup_key: "t10-resolved".into(),
            created_by: TodoCreatedBy::AdminUi,
        })
        .await
        .unwrap()
        .record;
    a.repo
        .transition_workspace_todo_status(
            "WS-T10",
            &resolved_manual.todo_id,
            TodoStatus::Resolved,
            TodoResolutionKind::ManualResolve,
            None,
        )
        .await
        .unwrap();
    let _si_todo = a
        .repo
        .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
            workspace_id: "WS-T10".into(),
            kind: TodoKind::ManualFollowup,
            priority: TaskPriority::P1,
            title: "drop self inspection".into(),
            summary: "s".into(),
            options: vec![],
            session_key: "main".into(),
            task_id: None,
            item_id: None,
            turn_index: None,
            draft_id: None,
            dedup_key: "t10-si".into(),
            created_by: TodoCreatedBy::SelfInspection,
        })
        .await
        .unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-T10",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    let insp = b.inspect_ok(bundle).await;
    assert_eq!(insp.manifest.counts.open_todos, 1);
    let ok = b
        .apply_raw(&insp.staging_id, &WorkspaceImportApplyRequest::default())
        .await;
    assert_eq!(ok.status(), reqwest::StatusCode::OK);
    let got = b
        .repo
        .list_control_todos(Some("WS-T10"), None, None, false, 20)
        .await
        .unwrap();
    assert_eq!(got.items.len(), 1);
    assert_eq!(got.items[0].todo_id, open_manual.todo_id);

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn t11_excludes_0036_0039_diagnostics_telemetry_and_resets_v213_context_exports() {
    let a = TestCluster::start("v214-t11-a").await;
    let b = TestCluster::start("v214-t11-b").await;
    a.repo
        .create_workspace(base_create_ws_req("WS-T11", "T11 Exclusions"), None)
        .await
        .unwrap();
    let (_c1, c2) = seed_two_commit_git(&a.git, "WS-T11").await;
    let ws = a
        .bind_ws_to_node("WS-T11", "node-t11", WorkspaceStatus::Idle)
        .await;

    // 0036 refresh job
    let job = ContextRefreshAuditJob {
        job_id: "CRJ-T11".into(),
        workspace_id: "WS-T11".into(),
        status: ContextRefreshAuditStatus::Completed,
        agent_profile: None,
        model_id: None,
        focus_hint: None,
        base_metadata_version: 0,
        workspace_was_active: false,
        phase: "DONE".into(),
        tool_calls_count: 1,
        recent_steps: vec![],
        proposal: None,
        governance_suggestions: vec![],
        warnings: vec![],
        error_message: None,
        created_at: Utc::now().to_rfc3339(),
        updated_at: Utc::now().to_rfc3339(),
        finished_at: Some(Utc::now().to_rfc3339()),
    };
    a.repo.create_context_refresh_audit_job(&job).await.unwrap();

    // 0039 turn telemetry event
    let task = a
        .repo
        .create_work_task(
            "WS-T11",
            CreateWorkTaskRequest {
                task_id: Some("TSK-T11".into()),
                seq_order: Some(1),
                name: "s".into(),
                goal_description: "g".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    let item = a
        .repo
        .create_task_item(
            "WS-T11",
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-T11".into()),
                step_index: Some(1),
                name: "i".into(),
                exec_type: "ACP_TURN".into(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(json!({})),
                exec_command: "ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                depends_on: vec![],
                resumable: true,
                cross_platform: false,
            },
        )
        .await
        .unwrap();
    a.repo
        .commit_authoritative_state(
            "WS-T11",
            CommitWorkspaceStateRequest {
                epoch: ws.current_epoch,
                context_revision: 1,
                instance_token: ws.instance_token.unwrap(),
                git_branch: "main".into(),
                git_commit_sha: c2,
                context_digest_sha256: sha256_hex(b"t11"),
                trigger_task_id: Some(task.task_id),
                trigger_item_id: Some(item.item_id),
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-t11".into()),
                commit_reason: CommitReason::TaskOutcome,
                item_status: Some(TaskItemStatus::Completed),
                item_progress_pct: Some(100),
                structured_outcome: None,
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
                turn_telemetry: Some(TurnTelemetry {
                    reanchor_triggered: true,
                    reanchor_reasons: vec!["t11_marker_9911".into()],
                    ..Default::default()
                }),
                diagnostic_snapshot: None,
                data_repo_export_snapshots: vec![],
            },
        )
        .await
        .unwrap();

    // 0039 diagnostic snapshot cache
    a.repo
        .merge_workspace_diagnostic_snapshot("WS-T11", Some(12345), Some(67890), Some(2))
        .await
        .unwrap();

    // 0031/0037/0038 enabled context export
    a.repo
        .upsert_workspace_context_export(
            "WS-T11",
            UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::OwnerGroup,
                allowed_consumer_workspace_ids: vec![],
                export_globs: vec!["docs/*.md".into()],
                exclude_globs: vec!["docs/private/*.md".into()],
                include_delivery_summary: true,
                summary_max_entries: 7,
                data_repo_exports: vec![],
            },
        )
        .await
        .unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-T11",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    let (_d, files) = extract_bundle_to_temp(&bundle);
    let snap_text = String::from_utf8(files["workspace_snapshot.json"].clone()).unwrap();
    assert!(!snap_text.contains("CRJ-T11"));
    assert!(!snap_text.contains("t11_marker_9911"));
    assert!(!snap_text.contains("12345"));
    assert!(!snap_text.contains("last_diagnostic_snapshot_json"));

    let insp = b.inspect_ok(bundle).await;
    let ok = b
        .apply_raw(&insp.staging_id, &WorkspaceImportApplyRequest::default())
        .await;
    assert_eq!(ok.status(), reqwest::StatusCode::OK);

    let exp = b.repo.get_workspace_context_export("WS-T11").await.unwrap();
    assert!(!exp.enabled);
    assert_eq!(exp.visibility, WorkspaceExportVisibility::Disabled);
    assert_eq!(exp.export_revision, 0);
    assert_eq!(exp.files_export_revision, 0);
    assert_eq!(exp.export_globs, vec!["docs/*.md"]);
    assert_eq!(exp.exclude_globs, vec!["docs/private/*.md"]);

    a.shutdown().await;
    b.shutdown().await;
}

fn repack_bundle_with_overrides(
    src_bundle: &[u8],
    overrides: BTreeMap<String, Vec<u8>>,
) -> Vec<u8> {
    let (_d, mut files) = extract_bundle_to_temp(src_bundle);
    for (k, v) in overrides {
        files.insert(k, v);
    }
    let out_dir = TempDir::new().unwrap();
    let out_path = out_dir.path().join("mod.tfws.tar.gz");
    let mut writer = PortabilityBundleWriter::create(&out_path).unwrap();
    for (k, v) in files {
        writer.add_bytes(&k, &v).unwrap();
    }
    let _ = writer.finish().unwrap();
    fs::read(&out_path).unwrap()
}

#[tokio::test]
async fn f01_migrate_export_sync_quiesce_and_cas_guard() {
    let a = TestCluster::start("v214-f01-a").await;
    a.repo
        .create_workspace(base_create_ws_req("WS-F01-CAS", "F01 CAS"), None)
        .await
        .unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-F01-CAS").await;
    let bound = a
        .bind_ws_to_node("WS-F01-CAS", "node-f01-off", WorkspaceStatus::Active)
        .await;

    // (a) CAS mismatch on mark_workspace_migrated_out returns Conflict (409)
    let meta = taskflow_proto::MigratedOutMeta {
        mode: WorkspaceExportMode::Migrate,
        migrated_at: Utc::now().to_rfc3339(),
        target_cluster_label: Some("cluster-z".into()),
        target_workspace_id: None,
        bundle_digest_sha256: None,
        transfer_channel: "OFFLINE_BUNDLE".into(),
    };
    let cas_err = a
        .repo
        .mark_workspace_migrated_out("WS-F01-CAS", bound.version + 99, bound.status, false, &meta)
        .await
        .unwrap_err();
    assert!(
        matches!(cas_err, taskflow_proto::TaskFlowError::Conflict(_)),
        "expected Conflict on CAS mismatch, got {cas_err:?}"
    );

    // (b) clear_node_binding = false preserves assigned_node_id & instance_token
    let kept = a
        .repo
        .mark_workspace_migrated_out("WS-F01-CAS", bound.version, bound.status, false, &meta)
        .await
        .unwrap();
    assert_eq!(kept.status, WorkspaceStatus::Paused);
    assert_eq!(kept.assigned_node_id.as_deref(), Some("node-f01-off"));
    assert_eq!(kept.instance_token, bound.instance_token);

    // (c) MIGRATE with auto_pause=true on bound offline real node fails 409
    a.repo
        .create_workspace(base_create_ws_req("WS-F01-OFF", "F01 Offline"), None)
        .await
        .unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-F01-OFF").await;
    let _ = a
        .bind_ws_to_node("WS-F01-OFF", "node-f01-unreach", WorkspaceStatus::Active)
        .await;
    let off_resp = a
        .client
        .post(format!(
            "{}/api/v1/workspaces/WS-F01-OFF/export",
            a.base_url
        ))
        .header("Authorization", a.auth())
        .json(&WorkspaceExportRequest {
            export_mode: WorkspaceExportMode::Migrate,
            auto_pause: true,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(off_resp.status(), reqwest::StatusCode::CONFLICT);

    // (d) Live tunnel-connected mock Agent synchronously receives /quiesce before snapshot & clears binding
    a.repo
        .create_workspace(base_create_ws_req("WS-F01-LIVE", "F01 Live"), None)
        .await
        .unwrap();
    let (_, c2) = seed_two_commit_git(&a.git, "WS-F01-LIVE").await;
    let _ = a
        .bind_ws_to_node("WS-F01-LIVE", "node-f01-live", WorkspaceStatus::Active)
        .await;

    let quiesce_called = Arc::new(AtomicBool::new(false));
    let qc_clone = quiesce_called.clone();
    let c2_clone = c2.clone();
    let mock_router = Router::new().route(
        "/agent/v1/workspaces/{ws_id}/quiesce",
        post(move || {
            let qc = qc_clone.clone();
            let sha = c2_clone.clone();
            async move {
                qc.store(true, Ordering::SeqCst);
                Json(QuiesceWorkspaceResponse {
                    workspace_id: "WS-F01-LIVE".into(),
                    epoch: 1,
                    git_branch: "main".into(),
                    final_commit_sha: sha,
                    context_digest_sha256: sha256_hex(b"f01-live"),
                    final_context_revision: 1,
                    final_state_id: None,
                    purged_ephemeral_count: 0,
                    data_repo_branch: None,
                    final_data_commit_sha: None,
                    data_repo_auto_committed: false,
                    sealed_data_repos: vec![],
                })
            }
        }),
    );
    let cancel = CancellationToken::new();
    let cfg = AgentTunnelClientConfig {
        control_url: a.base_url.clone(),
        node_id: "node-f01-live".into(),
        cluster_token: CLUSTER_TOKEN.into(),
        agent_version: "0.2.0-test".into(),
    };
    let cancel_child = cancel.clone();
    let tunnel_task = tokio::spawn(async move {
        run_tunnel_client_loop(cfg, mock_router, cancel_child).await;
    });
    for _ in 0..100 {
        if let Ok(resp) = a
            .client
            .get(format!("{}/api/v1/nodes", a.base_url))
            .header("Authorization", a.auth())
            .send()
            .await
            && let Ok(nodes) = resp.json::<Vec<taskflow_proto::WorkerNodeView>>().await
            && nodes
                .iter()
                .any(|n| n.node.node_id == "node-f01-live" && n.tunnel_connected)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = a
        .export_bundle(
            "WS-F01-LIVE",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Migrate,
                auto_pause: true,
                target_cluster_label: Some("cluster-live".into()),
                ..Default::default()
            },
        )
        .await;
    assert!(
        quiesce_called.load(Ordering::SeqCst),
        "MIGRATE export must synchronously call Agent /quiesce before finalizing"
    );
    let after_live = a.repo.get_workspace("WS-F01-LIVE").await.unwrap();
    assert_eq!(after_live.status, WorkspaceStatus::Paused);
    assert!(after_live.assigned_node_id.is_none());
    assert!(after_live.instance_token.is_none());

    cancel.cancel();
    let _ = tunnel_task.await;
    a.shutdown().await;
}

#[tokio::test]
async fn f02_authoritative_snapshot_extraction_defeats_empty_dependency_manifest() {
    let a = TestCluster::start("v214-f02-a").await;
    let b = TestCluster::start("v214-f02-b").await;

    let c_git = a
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-F02-GIT".into()),
            name: "f02-git".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f02-git-secret".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let c_pds = a
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-F02-PDS".into()),
            name: "f02-pds".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f02-pds-secret".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let (res_ep, _) = a
        .repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: Some("RES-F02-LLM".into()),
            name: "f02-llm".into(),
            default_alias: "f02-llm".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://llm.example.com/v1".into(),
                environment: None,
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    // Mirror IDs on cluster B to prove crafted manifest cannot silently bind existing B creds/resources!
    b.repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-F02-GIT".into()),
            name: "b-secret-git".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "cluster-b-private-git".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    b.repo
        .create_shared_resource(CreateSharedResourceRequest {
            resource_id: Some("RES-F02-LLM".into()),
            name: "b-secret-llm".into(),
            default_alias: "b-llm".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            spec: SharedResourceSpec::Endpoint {
                protocol: "https".into(),
                endpoint_url: "https://b-llm.internal/v1".into(),
                environment: None,
                credential_slots: vec![],
                extra_meta: BTreeMap::new(),
            },
        })
        .await
        .unwrap();

    let mut req = base_create_ws_req("WS-F02", "F02 Security");
    req.git_source = GitRepoSource::External {
        repo_url: "https://example.com/org/f02.git".into(),
        base_ref: "main".into(),
        credential_ref: Some(format!("cred:{}", c_git.credential_id)),
    };
    req.process_data_store = Some(ProcessDataStoreConfig {
        enabled: false,
        git_repo_url: "https://example.com/org/f02-pds.git".into(),
        credential_ref: Some(format!("cred:{}", c_pds.credential_id)),
        ..Default::default()
    });
    req.acp_llm_endpoint_resource_id = Some(res_ep.resource_id.clone());
    req.acp_llm_extra_endpoint_resource_ids = vec![res_ep.resource_id.clone()];
    req.auto_review_override = Some(WorkspaceAutoReviewOverride {
        review_llm_endpoint_resource_id: Some(res_ep.resource_id.clone()),
        ..Default::default()
    });
    a.repo.create_workspace(req, None).await.unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-F02",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    // Strip dependency_manifest.json completely to simulate crafted/truncated bundle
    let tampered = repack_bundle_with_overrides(
        &bundle,
        BTreeMap::from([(
            "dependency_manifest.json".to_string(),
            br#"{"items":[]}"#.to_vec(),
        )]),
    );

    // inspect must expose authoritative refs even with empty dependency_manifest.json
    let insp = b.inspect_ok(tampered).await;
    assert!(
        insp.dependencies
            .iter()
            .any(|d| d.dep_key == "cred:CRED-F02-GIT" && d.required_for_activation)
    );
    assert!(
        insp.dependencies
            .iter()
            .any(|d| d.dep_key == "cred:CRED-F02-PDS")
    );
    assert!(
        insp.dependencies
            .iter()
            .any(|d| d.dep_key == "res:RES-F02-LLM")
    );

    // apply without allow_missing_required_creds_unbound -> 409 Conflict
    let blocked = b
        .apply_raw(&insp.staging_id, &WorkspaceImportApplyRequest::default())
        .await;
    assert_eq!(blocked.status(), reqwest::StatusCode::CONFLICT);

    // apply with allow_missing_required_creds_unbound=true clears EVERY unmapped ref including disabled PDS residual cred & LLM endpoints
    let ok = b
        .apply_raw(
            &insp.staging_id,
            &WorkspaceImportApplyRequest {
                allow_missing_required_creds_unbound: true,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(ok.status(), reqwest::StatusCode::OK);
    let applied: WorkspaceImportApplyResponse = ok.json().await.unwrap();
    match applied.workspace.git_source {
        GitRepoSource::External { credential_ref, .. } => assert!(credential_ref.is_none()),
        _ => panic!("expected External git_source"),
    }
    assert!(
        applied
            .workspace
            .process_data_store
            .as_ref()
            .and_then(|p| p.credential_ref.as_ref())
            .is_none(),
        "residual credential_ref on disabled PDS must be cleared"
    );
    assert!(applied.workspace.acp_llm_endpoint_resource_id.is_none());
    assert!(
        applied
            .workspace
            .acp_llm_extra_endpoint_resource_ids
            .is_empty()
    );
    assert!(
        applied
            .workspace
            .auto_review_override
            .as_ref()
            .and_then(|o| o.review_llm_endpoint_resource_id.as_ref())
            .is_none()
    );
    assert!(
        applied
            .workspace
            .portability_pending_creds
            .iter()
            .any(|c| c.usage_site == "git_source.credential_ref")
    );

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn f03_migrate_endpoint_and_auto_scheduler_block_pending_creds() {
    let a = TestCluster::start("v214-f03-a").await;
    let b = TestCluster::start_with_auto_scheduler("v214-f03-b").await;

    let cred = a
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-F03".into()),
            name: "f03-git-cred".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f03-9999".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let mut ws_req = base_create_ws_req("WS-F03", "F03 PendingCreds");
    ws_req.git_source = GitRepoSource::External {
        repo_url: "https://example.com/org/f03.git".into(),
        base_ref: "main".into(),
        credential_ref: Some(format!("cred:{}", cred.credential_id)),
    };
    a.repo.create_workspace(ws_req, None).await.unwrap();
    let t = a
        .repo
        .create_work_task(
            "WS-F03",
            CreateWorkTaskRequest {
                task_id: Some("TSK-F03".into()),
                seq_order: Some(1),
                name: "Runnable".into(),
                goal_description: "desc".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    a.repo
        .create_task_item(
            "WS-F03",
            &t.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-F03".into()),
                step_index: Some(1),
                name: "step".into(),
                exec_type: "SHELL".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: None,
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                depends_on: vec![],
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-F03",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    let insp = b.inspect_ok(bundle).await;
    let ok = b
        .apply_raw(
            &insp.staging_id,
            &WorkspaceImportApplyRequest {
                allow_missing_required_creds_unbound: true,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(ok.status(), reqwest::StatusCode::OK);

    // Register a healthy sim node on B; AutoScheduler must NOT bind WS-F03
    b.repo
        .upsert_node(CreateNodeRequest {
            node_id: Some("sim-f03".into()),
            name: "Sim Node".into(),
            endpoint: "sim://local-f03".into(),
            zone: "AZ-1".into(),
            capability_tags: vec![],
            max_slots: 8,
            disk_total_mb: 50000,
            disk_used_mb: 100,
            host_info: None,
        })
        .await
        .unwrap();

    let mig_resp = b
        .client
        .post(format!("{}/api/v1/workspaces/WS-F03/migrate", b.base_url))
        .header("Authorization", b.auth())
        .json(&MigrateWorkspaceRequest {
            target_node_id: Some("sim-f03".into()),
            mode: MigrationMode::LiveCheckpoint,
            operator: "admin".into(),
            reason: "should be blocked".into(),
            force_takeover: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(mig_resp.status(), reqwest::StatusCode::CONFLICT);

    tokio::time::sleep(Duration::from_millis(2300)).await;
    let after = b.repo.get_workspace("WS-F03").await.unwrap();
    assert_eq!(after.status, WorkspaceStatus::Unbound);
    assert!(after.assigned_node_id.is_none());

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn f04_external_git_skips_bare_repo_disk_rolls_back_and_recovers_stale_applying() {
    let a = TestCluster::start("v214-f04-a").await;
    let b = TestCluster::start("v214-f04-b").await;

    // (a) External git import creates NO BuiltinGit .git directory
    let mut ext_req = base_create_ws_req("WS-F04-EXT", "F04 External");
    ext_req.git_source = GitRepoSource::External {
        repo_url: "https://example.com/org/f04-ext.git".into(),
        base_ref: "main".into(),
        credential_ref: None,
    };
    a.repo.create_workspace(ext_req, None).await.unwrap();
    let (ext_bundle, _, _) = a
        .export_bundle(
            "WS-F04-EXT",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    let insp_ext = b.inspect_ok(ext_bundle).await;
    let ok_ext = b
        .apply_raw(
            &insp_ext.staging_id,
            &WorkspaceImportApplyRequest::default(),
        )
        .await;
    assert_eq!(ok_ext.status(), reqwest::StatusCode::OK);
    assert!(!b.repos_dir.join("WS-F04-EXT.git").exists());

    // (b) Stale APPLYING staging row is swept by sweep_expired_import_stagings_at_root & startup recovery
    let stale_dir = b.staging_root.join("STG-APPLY-OLD");
    fs::create_dir_all(&stale_dir).unwrap();
    b.repo
        .create_import_staging(
            "STG-APPLY-OLD",
            "STG-APPLY-OLD",
            &sha256_hex(b"old"),
            "WS-F04-EXT",
            "CLONE",
            "{}",
            "{}",
            "2000-01-01T00:00:00Z",
        )
        .await
        .unwrap();
    assert!(
        b.repo
            .try_claim_import_staging_applying("STG-APPLY-OLD")
            .await
            .unwrap()
    );
    sweep_expired_import_stagings_at_root(&b.repo, &b.staging_root, &b.att_dir).await;
    assert!(!stale_dir.exists());
    assert_eq!(
        b.repo
            .get_import_staging("STG-APPLY-OLD")
            .await
            .unwrap()
            .unwrap()
            .status,
        "EXPIRED"
    );

    let orphan_dir = b.staging_root.join("STG-APPLY-ORPHAN");
    fs::create_dir_all(&orphan_dir).unwrap();
    b.repo
        .create_import_staging(
            "STG-APPLY-ORPHAN",
            "STG-APPLY-ORPHAN",
            &sha256_hex(b"orphan"),
            "WS-F04-EXT",
            "CLONE",
            "{}",
            "{}",
            "2099-01-01T00:00:00Z",
        )
        .await
        .unwrap();
    assert!(
        b.repo
            .try_claim_import_staging_applying("STG-APPLY-ORPHAN")
            .await
            .unwrap()
    );
    let recovered = b
        .repo
        .recover_orphaned_applying_import_stagings()
        .await
        .unwrap();
    assert!(recovered.contains(&"STG-APPLY-ORPHAN".to_string()));
    assert_eq!(
        b.repo
            .get_import_staging("STG-APPLY-ORPHAN")
            .await
            .unwrap()
            .unwrap()
            .status,
        "FAILED"
    );

    // (c) Concurrent SQLite conflict after disk commit rolls back BuiltinGit repo & attachment files
    a.repo
        .create_workspace(base_create_ws_req("WS-F04-RB", "F04 Rollback"), None)
        .await
        .unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-F04-RB").await;
    let draft = a
        .repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-F04-RB".into()),
            raw_content: "hello".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("att draft".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Idea),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            matched_workspace_id: Some("WS-F04-RB".into()),
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            matched_catalog_rev: None,
            initial_locked_fields: None,
            origin: None,
        })
        .await
        .unwrap();
    let att_bytes = b"f04 attachment bytes";
    let att_rel = "DRF-F04-RB/f04.txt";
    fs::create_dir_all(a.att_dir.join("DRF-F04-RB")).unwrap();
    fs::write(a.att_dir.join(att_rel), att_bytes).unwrap();
    a.repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: Some("ATT-F04-RB".into()),
            draft_id: draft.draft_id.clone(),
            original_filename: "f04.txt".into(),
            mime_type: "text/plain".into(),
            size_bytes: att_bytes.len() as u64,
            sha256: sha256_hex(att_bytes),
            storage_rel_path: att_rel.into(),
        })
        .await
        .unwrap();
    let (rb_bundle, _, _) = a
        .export_bundle(
            "WS-F04-RB",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    let (snap, dep, _, _) = a
        .repo
        .export_workspace_portability_data("WS-F04-RB")
        .await
        .unwrap();
    let insp_rb = b.inspect_ok(rb_bundle).await;
    // Direct test of preflight + disk commit + SQLite failure rollback via apply_workspace_portability_import_atomic
    let plan = b
        .repo
        .preflight_import_apply_plan(&snap, &dep, &WorkspaceImportApplyRequest::default())
        .await
        .unwrap();
    assert!(plan.is_builtin_git);
    assert_eq!(plan.att_plans.len(), 1);
    let _ = insp_rb;
    assert!(
        b.repo
            .apply_workspace_portability_import_atomic(
                &snap,
                &dep,
                &ExportGitRefs::default(),
                &WorkspaceImportApplyRequest::default(),
                Some(&plan),
                true,
            )
            .await
            .is_err()
    );
    assert!(b.repo.get_workspace("WS-F04-RB").await.is_err());

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn f05_structure_aware_scrubbing_preserves_json_and_strips_url_passwords() {
    let a = TestCluster::start("v214-f05-a").await;
    let b = TestCluster::start("v214-f05-b").await;

    // 4-char credential matching branch name "main" + multiline/quoted secret
    a.repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-F05-MAIN".into()),
            name: "main-word".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([("k1".into(), "main".into())]),
            },
        })
        .await
        .unwrap();
    let multiline_secret = "line1\n\"quoted\"-secret-99";
    a.repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-F05-MULTI".into()),
            name: "multi-secret".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([("PEM".into(), multiline_secret.into())]),
            },
        })
        .await
        .unwrap();

    let mut req = base_create_ws_req("WS-F05", "F05 Scrubbing");
    req.git_source = GitRepoSource::External {
        repo_url: "https://alice:urlsecret99@example.com/org/repo.git".into(),
        base_ref: "main".into(),
        credential_ref: None,
    };
    req.process_data_store = Some(ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: "https://example.com/org/data.git".into(),
        ..Default::default()
    });
    a.repo.create_workspace(req, None).await.unwrap();
    let task = a
        .repo
        .create_work_task(
            "WS-F05",
            CreateWorkTaskRequest {
                task_id: Some("TSK-F05".into()),
                seq_order: Some(1),
                name: "t".into(),
                goal_description: "d".into(),
                priority: TaskPriority::P1,
                task_params: json!({}),
            },
        )
        .await
        .unwrap();
    a.repo
        .create_task_item(
            "WS-F05",
            &task.task_id,
            CreateTaskItemRequest {
                item_id: Some("ITM-F05".into()),
                step_index: Some(1),
                name: "step".into(),
                exec_type: "SHELL".into(),
                driver_mode: ExecutionDriverMode::PtyConsole,
                driver_config: Some(json!({ "command": "echo ok", "note": multiline_secret })),
                exec_command: "echo ok".into(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                depends_on: vec![],
                resumable: false,
                cross_platform: true,
            },
        )
        .await
        .unwrap();
    let draft = a
        .repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-F05".into()),
            raw_content: "body".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("draft".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Idea),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            matched_workspace_id: Some("WS-F05".into()),
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            matched_catalog_rev: None,
            initial_locked_fields: None,
            origin: None,
        })
        .await
        .unwrap();
    let rel = "DRF-F05/main-notes.txt";
    fs::create_dir_all(a.att_dir.join("DRF-F05")).unwrap();
    fs::write(a.att_dir.join(rel), b"ok").unwrap();
    a.repo
        .add_draft_attachment(NewDraftAttachmentRecord {
            attachment_id: Some("ATT-F05".into()),
            draft_id: draft.draft_id.clone(),
            original_filename: "main-notes.txt".into(),
            mime_type: "text/plain".into(),
            size_bytes: 2,
            sha256: sha256_hex(b"ok"),
            storage_rel_path: rel.into(),
        })
        .await
        .unwrap();

    let (bundle, _, hits) = a
        .export_bundle(
            "WS-F05",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    assert!(hits >= 2);
    let (_d, files) = extract_bundle_to_temp(&bundle);
    let snap_text = String::from_utf8(files["workspace_snapshot.json"].clone()).unwrap();
    assert!(!snap_text.contains("urlsecret99"));
    assert!(!snap_text.contains("quoted\\\"-secret-99"));
    // Verify scrub_snapshot_secrets also strips legacy embedded userinfo in process_data_store_json even with empty secrets list
    let (mut legacy_snap, mut legacy_dep, _, _) = a
        .repo
        .export_workspace_portability_data("WS-F05")
        .await
        .unwrap();
    let legacy_pds = serde_json::to_string(&ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: "https://bob:pdsurlpass88@example.com/org/data.git".into(),
        ..Default::default()
    })
    .unwrap();
    legacy_snap
        .workspace
        .insert("process_data_store_json".into(), Value::String(legacy_pds));
    let pds_hits = taskflow_storage::portability_repo::scrub_snapshot_secrets(
        &mut legacy_snap,
        &mut legacy_dep,
        &[],
    );
    assert!(pds_hits >= 1);
    let scrubbed_pds = legacy_snap.workspace["process_data_store_json"]
        .as_str()
        .unwrap();
    assert!(!scrubbed_pds.contains("pdsurlpass88"));
    assert!(scrubbed_pds.contains("https://example.com/org/data.git"));
    let snap: Value = serde_json::from_str(&snap_text).unwrap();
    let gs: GitRepoSource =
        serde_json::from_str(snap["workspace"]["git_source_json"].as_str().unwrap()).unwrap();
    match gs {
        GitRepoSource::External {
            repo_url, base_ref, ..
        } => {
            assert_eq!(base_ref, "main");
            assert_eq!(repo_url, "https://example.com/org/repo.git");
        }
        _ => panic!("expected External"),
    }
    assert_eq!(
        snap["draft_attachments"][0]["storage_rel_path"].as_str(),
        Some(rel)
    );
    // driver_config_json must remain valid JSON with multiline secret redacted
    let cfg_str = snap["task_items"][0]["driver_config_json"]
        .as_str()
        .unwrap();
    let cfg_val: Value = serde_json::from_str(cfg_str).unwrap();
    assert_eq!(cfg_val["note"].as_str(), Some("[REDACTED]"));

    let insp = b.inspect_ok(bundle).await;
    assert_eq!(
        b.apply_raw(&insp.staging_id, &WorkspaceImportApplyRequest::default())
            .await
            .status(),
        reqwest::StatusCode::OK
    );

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn f07_direct_credential_rebind_draft_fk_nullify_and_digest_recompute() {
    let a = TestCluster::start("v214-f07-a").await;
    let b = TestCluster::start("v214-f07-b").await;

    let cred_a = a
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-F07-A".into()),
            name: "f07-direct".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f07-direct".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let cred_b = b
        .repo
        .create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-F07-B".into()),
            name: "f07-direct-b".into(),
            owner_group: "eng".into(),
            tags: vec![],
            description: "".into(),
            payload: CredentialSecretPayload::ApiToken {
                token: "tok-f07-direct-b".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
    let pack_a = a
        .repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "skp-f07".into(),
            name: "Pack F07".into(),
            owner_group: Some("eng".into()),
            tags: vec![],
            description: "".into(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "guide.md".into(),
                title: "Guide".into(),
                content_markdown: "hello shared pack".into(),
            }],
            origin_metadata: None,
            auto_attach_rules: None,
        })
        .await
        .unwrap();
    let pack_b = b
        .repo
        .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
            slug: "skp-f07-b".into(),
            name: "Pack F07 B".into(),
            owner_group: Some("eng".into()),
            tags: vec![],
            description: "".into(),
            visibility: KnowledgeVisibility::AllWorkspaces,
            allowed_workspace_ids: vec![],
            entries: vec![SharedKnowledgeEntryInput {
                path: "guide.md".into(),
                title: "Guide B".into(),
                content_markdown: "hello cluster b".into(),
            }],
            origin_metadata: None,
            auto_attach_rules: None,
        })
        .await
        .unwrap();

    let mut req = base_create_ws_req("WS-F07", "F07 Persistence");
    req.resource_bindings = vec![WorkspaceResourceBindingInput {
        binding_id: None,
        target: ResourceBindingTarget::DirectCredential {
            credential_id: cred_a.credential_id.clone(),
            alias: "f07_direct_cred".into(),
            env_aliases: BTreeMap::new(),
        },
        read_only_notice: Some("direct-note".into()),
    }];
    req.governance_bindings = vec![WorkspaceGovernanceBindingInput {
        profile_id: "gov-core-engineering".into(),
        version_mode: Default::default(),
        pinned_revision: None,
        enabled: true,
        disabled_guard_rule_ids: vec![],
        extra_charter_rules: vec![],
        guard_overrides: vec![],
        extra_guard_rules: vec![],
        sort_order: 0,
    }];
    a.repo.create_workspace(req, None).await.unwrap();
    let _ = seed_two_commit_git(&a.git, "WS-F07").await;
    a.repo
        .replace_workspace_shared_context_bindings(
            "WS-F07",
            &[WorkspaceSharedContextBindingInput {
                alias: "f07pack".into(),
                source: SharedContextBindingSource::KnowledgePack {
                    pack_id: pack_a.pack_id.clone(),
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
    // Create a foreign workspace draft reference + unexported merged_into_draft_id
    a.repo
        .create_workspace(base_create_ws_req("WS-F07-OTHER", "Other"), None)
        .await
        .unwrap();
    a.repo
        .create_draft(CreateDraftRecord {
            draft_id: Some("DRF-F07-FOREIGN".into()),
            raw_content: "hello".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            title: Some("foreign".into()),
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Idea),
            tags: vec![],
            priority: Some(TaskPriority::P2),
            matched_workspace_id: Some("WS-F07".into()),
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            matched_catalog_rev: None,
            initial_locked_fields: None,
            origin: None,
        })
        .await
        .unwrap();

    let (bundle, _, _) = a
        .export_bundle(
            "WS-F07",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                ..Default::default()
            },
        )
        .await;
    // Inject foreign dispatched_workspace_id, dangling merged_into_draft_id, and stale sync fields into snapshot
    let (_d, files) = extract_bundle_to_temp(&bundle);
    let mut snap: Value = serde_json::from_slice(&files["workspace_snapshot.json"]).unwrap();
    snap["workspace"]["node_synced_governance_revision"] = json!(9);
    snap["workspace"]["latest_manual_guard_runs_json"] = json!("[{\"rule\":\"old\"}]");
    snap["workspace"]["latest_manual_guard_runs_at"] = json!("2026-01-01T00:00:00Z");
    snap["draft_entries"][0]["dispatched_workspace_id"] = json!("WS-F07-OTHER");
    snap["draft_entries"][0]["merged_into_draft_id"] = json!("DRF-UNEXPORTED-99");
    let patched = repack_bundle_with_overrides(
        &bundle,
        BTreeMap::from([(
            "workspace_snapshot.json".to_string(),
            serde_json::to_vec(&snap).unwrap(),
        )]),
    );

    let insp = b.inspect_ok(patched).await;
    let dep_cred_key = format!("cred:{}", cred_a.credential_id);
    let dep_skp_key = format!("skp:{}:f07pack", pack_a.pack_id);
    let ok = b
        .apply_raw(
            &insp.staging_id,
            &WorkspaceImportApplyRequest {
                dependency_mappings: vec![
                    WorkspaceImportDependencyMapping {
                        dep_key: dep_cred_key,
                        action: PortabilityDepAction::Rebind,
                        target_ref_id: Some(cred_b.credential_id.clone()),
                    },
                    WorkspaceImportDependencyMapping {
                        dep_key: "gov:gov-core-engineering".into(),
                        action: PortabilityDepAction::Rebind,
                        target_ref_id: Some("gov-core-engineering".into()),
                    },
                    WorkspaceImportDependencyMapping {
                        dep_key: dep_skp_key,
                        action: PortabilityDepAction::Rebind,
                        target_ref_id: Some(pack_b.pack_id.clone()),
                    },
                ],
                ..Default::default()
            },
        )
        .await;
    let status = ok.status();
    let body = ok.text().await.unwrap();
    assert_eq!(status, reqwest::StatusCode::OK, "import failed: {body}");
    let applied: WorkspaceImportApplyResponse = serde_json::from_str(&body).unwrap();

    // Sync revision & manual guard snapshot reset; governance_policy_revision & digests recomputed
    let gov = b.repo.get_workspace_governance("WS-F07").await.unwrap();
    assert_eq!(gov.node_synced_governance_revision, 0);
    assert_eq!(gov.governance_policy_revision, 1);
    assert_eq!(applied.workspace.governance_policy_revision, 1);
    assert!(applied.workspace.resource_bundle_digest.is_some());
    assert!(applied.workspace.shared_context_digest.is_some());

    // DIRECT_CREDENTIAL binding recreated with target credential_id, preserved alias, and read_only_note
    let res_view = b.repo.get_workspace_resources_view("WS-F07").await.unwrap();
    assert!(res_view.bindings.iter().any(|rb| {
        matches!(
            &rb.target,
            ResourceBindingTarget::DirectCredential { credential_id, alias, .. }
            if credential_id == &cred_b.credential_id && alias == "f07_direct_cred"
        ) && rb.read_only_notice.as_deref() == Some("direct-note")
    }));

    // Foreign draft workspace ID & unexported merged_into_draft_id nullified
    let (imp_snap, _, _, _) = b
        .repo
        .export_workspace_portability_data("WS-F07")
        .await
        .unwrap();
    assert_eq!(
        imp_snap.draft_entries[0]["matched_workspace_id"].as_str(),
        Some("WS-F07")
    );
    assert!(imp_snap.draft_entries[0]["dispatched_workspace_id"].is_null());
    assert!(imp_snap.draft_entries[0]["merged_into_draft_id"].is_null());

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn f01_rcy_f417_migrate_quiesce_without_state_commit_and_clone_orphan_reconcile_roundtrip() {
    fn run_git_env(dir: &Path, args: &[&str], envs: &[(&str, &str)]) -> String {
        let mut cmd = std::process::Command::new("git");
        cmd.current_dir(dir).args(args);
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let out = cmd.output().expect("spawn git");
        assert!(
            out.status.success(),
            "git {:?} failed in {}: {}\n{}",
            args,
            dir.display(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    let a = TestCluster::start("v214-f417-a").await;
    let b = TestCluster::start("v214-f417-b").await;
    let work_tmp = TempDir::new().unwrap();

    async fn seed_epoch1_rev1(
        cluster_repo: &TaskFlowRepo,
        cluster_git: &BuiltinGitService,
        ws_id: &str,
        branch: &str,
        epoch: i64,
    ) -> taskflow_control_mods::builtin_git::ControlContextCommitOutput {
        cluster_git
            .ensure_repo_with_branch(ws_id, branch)
            .await
            .unwrap();
        let c1 = cluster_git
            .commit_workspace_files(
                ws_id,
                branch,
                None,
                epoch,
                1,
                "goal for f417",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceSeedFile {
                    path: "docs/state.md".into(),
                    content: "rev1\n".into(),
                }],
                &[],
                "seed rev1",
            )
            .await
            .unwrap();
        cluster_repo
            .record_workspace_file_commit(
                ws_id,
                epoch,
                None,
                c1.context_revision,
                &c1.git_branch,
                &c1.commit_sha,
                &c1.context_digest_sha256,
                CommitReason::ManualEdit,
            )
            .await
            .unwrap();
        c1
    }

    // Case 1: MIGRATE export where Agent /quiesce pushes rev 2 to BuiltinGit,
    // fails POST /states, and still returns 200 with final_state_id = None.
    let ws_mig_id = "WS-F417-MIG";
    let mig_branch = format!("ws/{ws_mig_id}/epoch-1");
    a.repo
        .create_workspace(base_create_ws_req(ws_mig_id, "F417 Migrate"), None)
        .await
        .unwrap();
    let ws_mig_bound = a
        .bind_ws_to_node(ws_mig_id, "node-f417-live", WorkspaceStatus::Active)
        .await;
    let c1_mig = seed_epoch1_rev1(
        &a.repo,
        &a.git,
        ws_mig_id,
        &mig_branch,
        ws_mig_bound.current_epoch,
    )
    .await;

    let pushed_mig: Arc<tokio::sync::Mutex<Option<(String, String)>>> =
        Arc::new(tokio::sync::Mutex::new(None));
    let pushed_mig_cb = pushed_mig.clone();
    let git_cb = Arc::new(
        BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: a.repos_dir.to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap(),
    );
    let mig_branch_cb = mig_branch.clone();
    let c1_mig_sha = c1_mig.commit_sha.clone();
    let mock_router = Router::new().route(
        "/agent/v1/workspaces/{ws_id}/quiesce",
        post(move || {
            let git = git_cb.clone();
            let br = mig_branch_cb.clone();
            let parent = c1_mig_sha.clone();
            let slot = pushed_mig_cb.clone();
            async move {
                let c2 = git
                    .commit_workspace_files(
                        ws_mig_id,
                        &br,
                        Some(&parent),
                        1,
                        2,
                        "goal for f417",
                        &WorkspaceRetentionPolicy::ContextOnly,
                        &[WorkspaceSeedFile {
                            path: "docs/state.md".into(),
                            content: "rev2-quiesce-orphan\n".into(),
                        }],
                        &[],
                        &format!("checkpoint(PRE_MIGRATE_FINAL): ws={ws_mig_id} epoch=1 rev=2"),
                    )
                    .await
                    .unwrap();
                *slot.lock().await =
                    Some((c2.commit_sha.clone(), c2.context_digest_sha256.clone()));
                Json(QuiesceWorkspaceResponse {
                    workspace_id: ws_mig_id.into(),
                    epoch: 1,
                    git_branch: br,
                    final_commit_sha: c2.commit_sha,
                    context_digest_sha256: c2.context_digest_sha256,
                    final_context_revision: 2,
                    final_state_id: None,
                    purged_ephemeral_count: 0,
                    data_repo_branch: None,
                    final_data_commit_sha: None,
                    data_repo_auto_committed: false,
                    sealed_data_repos: vec![],
                })
            }
        }),
    );
    let cancel = CancellationToken::new();
    let cfg = AgentTunnelClientConfig {
        control_url: a.base_url.clone(),
        node_id: "node-f417-live".into(),
        cluster_token: CLUSTER_TOKEN.into(),
        agent_version: "0.2.0-test".into(),
    };
    let cancel_child = cancel.clone();
    let tunnel_task = tokio::spawn(async move {
        run_tunnel_client_loop(cfg, mock_router, cancel_child).await;
    });
    for _ in 0..100 {
        if let Ok(resp) = a
            .client
            .get(format!("{}/api/v1/nodes", a.base_url))
            .header("Authorization", a.auth())
            .send()
            .await
            && let Ok(nodes) = resp.json::<Vec<taskflow_proto::WorkerNodeView>>().await
            && nodes
                .iter()
                .any(|n| n.node.node_id == "node-f417-live" && n.tunnel_connected)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (mig_bundle, _, _) = a
        .export_bundle(
            ws_mig_id,
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Migrate,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                auto_pause: true,
                target_cluster_label: Some("cluster-b".into()),
            },
        )
        .await;
    let (c2_mig_sha, c2_mig_dig) = pushed_mig
        .lock()
        .await
        .clone()
        .expect("quiesce mock must run");
    let mig_after = a.repo.get_workspace(ws_mig_id).await.unwrap();
    assert_eq!(mig_after.status, WorkspaceStatus::Paused);
    assert!(mig_after.assigned_node_id.is_none());
    assert_eq!(mig_after.context_revision, 2);
    assert_eq!(
        mig_after.head_commit_sha.as_deref(),
        Some(c2_mig_sha.as_str())
    );
    assert_eq!(
        mig_after.context_digest_sha256.as_deref(),
        Some(c2_mig_dig.as_str())
    );

    let mig_ins = b.inspect_ok(mig_bundle).await;
    let mig_imp_resp = b
        .apply_raw(
            &mig_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::KeepIds,
                ..Default::default()
            },
        )
        .await;
    let mig_imp_status = mig_imp_resp.status();
    let mig_imp_body = mig_imp_resp.text().await.unwrap();
    assert_eq!(
        mig_imp_status,
        reqwest::StatusCode::OK,
        "migrate import failed: {mig_imp_body}"
    );
    let mig_imp: WorkspaceImportApplyResponse = serde_json::from_str(&mig_imp_body).unwrap();
    assert_eq!(mig_imp.workspace.context_revision, 2);
    assert_eq!(
        mig_imp.workspace.context_digest_sha256.as_deref(),
        Some(c2_mig_dig.as_str())
    );
    let mig_imp_head = mig_imp.workspace.head_commit_sha.as_deref().unwrap();
    let mig_imp_file = b
        .git
        .read_file_at_commit(ws_mig_id, mig_imp_head, "docs/state.md")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mig_imp_file, b"rev2-quiesce-orphan\n");
    let mig_clone = work_tmp.path().join("mig-b-clone");
    run_git_env(
        work_tmp.path(),
        &[
            "clone",
            "-c",
            "core.autocrlf=false",
            b.repos_dir
                .join(format!("{ws_mig_id}.git"))
                .to_str()
                .unwrap(),
            mig_clone.to_str().unwrap(),
        ],
        &[],
    );
    assert_eq!(
        taskflow_agent_mods::git_workspace::compute_context_digest(&mig_clone).unwrap(),
        c2_mig_dig
    );

    // Case 2: CLONE export on PAUSED workspace with fresh (0s) orphan TASK_OUTCOME reconciles immediately.
    let ws_cp_id = "WS-F417-CLONE-PAUSED";
    let cp_branch = format!("ws/{ws_cp_id}/epoch-1");
    a.repo
        .create_workspace(base_create_ws_req(ws_cp_id, "F417 Clone Paused"), None)
        .await
        .unwrap();
    let ws_cp_bound = a
        .bind_ws_to_node(ws_cp_id, "node-f417-off", WorkspaceStatus::Paused)
        .await;
    let c1_cp = seed_epoch1_rev1(
        &a.repo,
        &a.git,
        ws_cp_id,
        &cp_branch,
        ws_cp_bound.current_epoch,
    )
    .await;
    let c2_cp = a
        .git
        .commit_workspace_files(
            ws_cp_id,
            &cp_branch,
            Some(&c1_cp.commit_sha),
            1,
            2,
            "goal for f417",
            &WorkspaceRetentionPolicy::ContextOnly,
            &[WorkspaceSeedFile {
                path: "docs/state.md".into(),
                content: "rev2-clone-paused\n".into(),
            }],
            &[],
            &format!("checkpoint(TASK_OUTCOME): ws={ws_cp_id} epoch=1 rev=2"),
        )
        .await
        .unwrap();

    let (cp_bundle, _, _) = a
        .export_bundle(
            ws_cp_id,
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                ..Default::default()
            },
        )
        .await;
    let cp_after = a.repo.get_workspace(ws_cp_id).await.unwrap();
    assert_eq!(cp_after.context_revision, 2);
    assert_eq!(
        cp_after.head_commit_sha.as_deref(),
        Some(c2_cp.commit_sha.as_str())
    );
    assert_eq!(
        cp_after.context_digest_sha256.as_deref(),
        Some(c2_cp.context_digest_sha256.as_str())
    );
    let cp_ins = b.inspect_ok(cp_bundle).await;
    let cp_imp_resp = b
        .apply_raw(
            &cp_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::KeepIds,
                ..Default::default()
            },
        )
        .await;
    let cp_imp_status = cp_imp_resp.status();
    let cp_imp_body = cp_imp_resp.text().await.unwrap();
    assert_eq!(
        cp_imp_status,
        reqwest::StatusCode::OK,
        "clone paused import failed: {cp_imp_body}"
    );
    let cp_imp: WorkspaceImportApplyResponse = serde_json::from_str(&cp_imp_body).unwrap();
    assert_eq!(cp_imp.workspace.context_revision, 2);
    assert_eq!(
        cp_imp.workspace.context_digest_sha256.as_deref(),
        Some(c2_cp.context_digest_sha256.as_str())
    );
    let cp_imp_file = b
        .git
        .read_file_at_commit(
            ws_cp_id,
            cp_imp.workspace.head_commit_sha.as_deref().unwrap(),
            "docs/state.md",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cp_imp_file, b"rev2-clone-paused\n");

    // Case 3a: CLONE export on ACTIVE workspace defers fresh (<10s) orphan TASK_OUTCOME.
    let ws_ca_id = "WS-F417-CLONE-ACTIVE";
    let ca_branch = format!("ws/{ws_ca_id}/epoch-1");
    a.repo
        .create_workspace(base_create_ws_req(ws_ca_id, "F417 Clone Active"), None)
        .await
        .unwrap();
    let ws_ca_bound = a
        .bind_ws_to_node(ws_ca_id, "node-f417-live", WorkspaceStatus::Active)
        .await;
    let c1_ca = seed_epoch1_rev1(
        &a.repo,
        &a.git,
        ws_ca_id,
        &ca_branch,
        ws_ca_bound.current_epoch,
    )
    .await;
    let _c2_ca = a
        .git
        .commit_workspace_files(
            ws_ca_id,
            &ca_branch,
            Some(&c1_ca.commit_sha),
            1,
            2,
            "goal for f417",
            &WorkspaceRetentionPolicy::ContextOnly,
            &[WorkspaceSeedFile {
                path: "docs/state.md".into(),
                content: "rev2-clone-active-fresh\n".into(),
            }],
            &[],
            &format!("checkpoint(TASK_OUTCOME): ws={ws_ca_id} epoch=1 rev=2"),
        )
        .await
        .unwrap();
    let _ = a
        .export_bundle(
            ws_ca_id,
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                ..Default::default()
            },
        )
        .await;
    let ca_after = a.repo.get_workspace(ws_ca_id).await.unwrap();
    assert_eq!(
        ca_after.context_revision, 1,
        "fresh TASK_OUTCOME on ACTIVE workspace must stay deferred during CLONE export"
    );
    assert_eq!(
        ca_after.head_commit_sha.as_deref(),
        Some(c1_ca.commit_sha.as_str())
    );

    // Case 3b: CLONE export on ACTIVE workspace reconciles aged (>10s) orphan TASK_OUTCOME.
    let ws_cag_id = "WS-F417-CLONE-AGED";
    let cag_branch = format!("ws/{ws_cag_id}/epoch-1");
    a.repo
        .create_workspace(base_create_ws_req(ws_cag_id, "F417 Clone Aged"), None)
        .await
        .unwrap();
    let ws_cag_bound = a
        .bind_ws_to_node(ws_cag_id, "node-f417-live", WorkspaceStatus::Active)
        .await;
    let _c1_cag = seed_epoch1_rev1(
        &a.repo,
        &a.git,
        ws_cag_id,
        &cag_branch,
        ws_cag_bound.current_epoch,
    )
    .await;
    let cag_bare = a.repos_dir.join(format!("{ws_cag_id}.git"));
    let cag_clone = work_tmp.path().join("cag-orphan");
    run_git_env(
        work_tmp.path(),
        &[
            "clone",
            "-c",
            "core.autocrlf=false",
            "-b",
            &cag_branch,
            cag_bare.to_str().unwrap(),
            cag_clone.to_str().unwrap(),
        ],
        &[],
    );
    run_git_env(&cag_clone, &["config", "user.name", "TaskFlow Agent"], &[]);
    run_git_env(
        &cag_clone,
        &["config", "user.email", "agent@localhost"],
        &[],
    );
    let ctx_path = cag_clone.join(".taskflow/context.json");
    let mut ctx_val: Value = serde_json::from_slice(&fs::read(&ctx_path).unwrap()).unwrap();
    ctx_val["epoch"] = json!(1);
    ctx_val["context_revision"] = json!(2);
    ctx_val["updated_at"] = json!("2026-12-29T14:00:00Z");
    fs::write(&ctx_path, serde_json::to_vec_pretty(&ctx_val).unwrap()).unwrap();
    fs::write(cag_clone.join("docs/state.md"), "rev2-clone-aged\n").unwrap();
    run_git_env(&cag_clone, &["add", "-A"], &[]);
    let aged_ts = Utc::now().timestamp() - 30;
    let aged_date = format!("{aged_ts} +0000");
    run_git_env(
        &cag_clone,
        &[
            "commit",
            "-m",
            &format!("checkpoint(TASK_OUTCOME): ws={ws_cag_id} epoch=1 rev=2"),
        ],
        &[
            ("GIT_AUTHOR_DATE", aged_date.as_str()),
            ("GIT_COMMITTER_DATE", aged_date.as_str()),
        ],
    );
    let cag_orphan_sha = run_git_env(&cag_clone, &["rev-parse", "HEAD"], &[]);
    let cag_orphan_dig =
        taskflow_agent_mods::git_workspace::compute_context_digest(&cag_clone).unwrap();
    run_git_env(
        &cag_clone,
        &["push", "origin", &format!("HEAD:refs/heads/{cag_branch}")],
        &[],
    );
    let _ = a
        .export_bundle(
            ws_cag_id,
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                ..Default::default()
            },
        )
        .await;
    let cag_after = a.repo.get_workspace(ws_cag_id).await.unwrap();
    assert_eq!(cag_after.context_revision, 2);
    assert_eq!(
        cag_after.head_commit_sha.as_deref(),
        Some(cag_orphan_sha.as_str())
    );
    assert_eq!(
        cag_after.context_digest_sha256.as_deref(),
        Some(cag_orphan_dig.as_str())
    );

    cancel.cancel();
    let _ = tunnel_task.await;
    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn v214_epoch_branch_ahead_of_master_roundtrip_full_history_head_snapshot_and_legacy_bundle_compat()
 {
    fn run_git(dir: &Path, args: &[&str]) {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {:?} failed in {}: {}\n{}",
            args,
            dir.display(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let a = TestCluster::start("v214-epoch-a").await;
    let b = TestCluster::start("v214-epoch-b").await;
    let work_tmp = TempDir::new().unwrap();

    let ws_id = "WS-EPOCH-AHEAD";
    let epoch_branch = format!("ws/{ws_id}/epoch-1");
    let mut create_req = base_create_ws_req(ws_id, "Epoch Ahead WS");
    create_req.git_source = GitRepoSource::BuiltinManaged {
        base_ref: "master".into(),
    };
    a.repo.create_workspace(create_req, None).await.unwrap();
    // Seed master at rev=1 (bare HEAD stays pointed at refs/heads/master, mirroring production).
    a.git
        .ensure_repo_with_branch(ws_id, "master")
        .await
        .unwrap();
    let c1 = a
        .git
        .commit_workspace_files(
            ws_id,
            "master",
            None,
            0,
            1,
            "epoch ahead goal",
            &WorkspaceRetentionPolicy::ContextOnly,
            &[WorkspaceSeedFile {
                path: "docs/state.md".into(),
                content: "rev1-master\n".into(),
            }],
            &[],
            "init workspace rev1",
        )
        .await
        .unwrap();
    a.repo
        .record_workspace_file_commit(
            ws_id,
            0,
            None,
            c1.context_revision,
            &c1.git_branch,
            &c1.commit_sha,
            &c1.context_digest_sha256,
            CommitReason::ManualEdit,
        )
        .await
        .unwrap();

    // Advance on ws/<id>/epoch-1 to rev=2 and rev=3 while master remains at rev=1.
    let ws_bound = a
        .bind_ws_to_node(ws_id, "node-epoch-src", WorkspaceStatus::Paused)
        .await;
    let c2 = a
        .git
        .commit_workspace_files(
            ws_id,
            &epoch_branch,
            Some(&c1.commit_sha),
            ws_bound.current_epoch,
            2,
            "epoch ahead goal",
            &WorkspaceRetentionPolicy::ContextOnly,
            &[WorkspaceSeedFile {
                path: "docs/state.md".into(),
                content: "rev2-epoch\n".into(),
            }],
            &[],
            "checkpoint rev2",
        )
        .await
        .unwrap();
    a.repo
        .record_workspace_file_commit(
            ws_id,
            ws_bound.current_epoch,
            None,
            c2.context_revision,
            &c2.git_branch,
            &c2.commit_sha,
            &c2.context_digest_sha256,
            CommitReason::ManualEdit,
        )
        .await
        .unwrap();
    let c3 = a
        .git
        .commit_workspace_files(
            ws_id,
            &epoch_branch,
            Some(&c2.commit_sha),
            ws_bound.current_epoch,
            3,
            "epoch ahead goal",
            &WorkspaceRetentionPolicy::ContextOnly,
            &[WorkspaceSeedFile {
                path: "docs/state.md".into(),
                content: "rev3-epoch\n".into(),
            }],
            &[],
            "checkpoint rev3",
        )
        .await
        .unwrap();
    a.repo
        .record_workspace_file_commit(
            ws_id,
            ws_bound.current_epoch,
            None,
            c3.context_revision,
            &c3.git_branch,
            &c3.commit_sha,
            &c3.context_digest_sha256,
            CommitReason::ManualEdit,
        )
        .await
        .unwrap();

    // Subcase A: FullHistory preserves c3 & epoch branch.
    let (full_bundle, _, _) = a
        .export_bundle(
            ws_id,
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                git_history_mode: WorkspaceGitHistoryMode::FullHistory,
                ..Default::default()
            },
        )
        .await;
    let full_ins = b.inspect_ok(full_bundle.clone()).await;
    let full_imp_resp = b
        .apply_raw(
            &full_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::KeepIds,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(full_imp_resp.status(), reqwest::StatusCode::OK);
    let full_imp: WorkspaceImportApplyResponse = full_imp_resp.json().await.unwrap();
    assert_eq!(
        full_imp.workspace.head_commit_sha.as_deref(),
        Some(c3.commit_sha.as_str())
    );
    let full_states = b.repo.list_workspace_states(ws_id).await.unwrap();
    assert_eq!(full_states[0].git_commit_sha, c3.commit_sha);
    assert_eq!(full_states[0].git_branch, epoch_branch);

    let full_clone = work_tmp.path().join("full-clone");
    run_git(
        work_tmp.path(),
        &[
            "clone",
            "-c",
            "core.autocrlf=false",
            b.repos_dir.join(format!("{ws_id}.git")).to_str().unwrap(),
            full_clone.to_str().unwrap(),
        ],
    );
    run_git(&full_clone, &["checkout", "-f", &c3.commit_sha]);
    let full_ctx: Value = serde_json::from_str(
        &fs::read_to_string(full_clone.join(".taskflow/context.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(full_ctx["context_revision"].as_i64(), Some(3));
    assert_eq!(
        taskflow_agent_mods::git_workspace::compute_context_digest(&full_clone).unwrap(),
        c3.context_digest_sha256
    );

    // Subcase B: HeadSnapshot snapshots c3 (not stale master c1) onto master.
    let (snap_bundle, _, _) = a
        .export_bundle(
            ws_id,
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                ..Default::default()
            },
        )
        .await;
    let snap_ins = b.inspect_ok(snap_bundle.clone()).await;
    let snap_imp_resp = b
        .apply_raw(
            &snap_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-EPOCH-SNAP".into()),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(snap_imp_resp.status(), reqwest::StatusCode::OK);
    let snap_imp: WorkspaceImportApplyResponse = snap_imp_resp.json().await.unwrap();
    let pkg_sha = snap_imp.workspace.head_commit_sha.clone().unwrap();
    assert_ne!(pkg_sha, c1.commit_sha);
    assert_ne!(pkg_sha, c3.commit_sha);
    let snap_states = b.repo.list_workspace_states("WS-EPOCH-SNAP").await.unwrap();
    assert_eq!(snap_states[0].git_commit_sha, pkg_sha);
    assert_eq!(snap_states[0].git_branch, "master");

    let snap_clone = work_tmp.path().join("snap-clone");
    run_git(
        work_tmp.path(),
        &[
            "clone",
            "-c",
            "core.autocrlf=false",
            b.repos_dir.join("WS-EPOCH-SNAP.git").to_str().unwrap(),
            snap_clone.to_str().unwrap(),
        ],
    );
    let snap_ctx: Value = serde_json::from_str(
        &fs::read_to_string(snap_clone.join(".taskflow/context.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(snap_ctx["context_revision"].as_i64(), Some(3));
    assert_eq!(
        taskflow_agent_mods::git_workspace::compute_context_digest(&snap_clone).unwrap(),
        c3.context_digest_sha256
    );

    // Subcase C: Legacy unpatched source FullHistory bundle (refs.json points at stale master c1)
    // still recovers authoritative c3 from git/repo.pack on import.
    let (_d_leg_full, leg_full_files) = extract_bundle_to_temp(&full_bundle);
    let mut leg_full_refs: ExportGitRefs =
        serde_json::from_slice(&leg_full_files["git/refs.json"]).unwrap();
    leg_full_refs.default_branch = "master".into();
    leg_full_refs.original_head_commit_sha = Some(c1.commit_sha.clone());
    leg_full_refs.packaged_head_commit_sha = Some(c1.commit_sha.clone());
    let mut leg_full_ov = BTreeMap::new();
    leg_full_ov.insert(
        "git/refs.json".into(),
        serde_json::to_vec_pretty(&leg_full_refs).unwrap(),
    );
    let leg_full_bundle = repack_bundle_with_overrides(&full_bundle, leg_full_ov);
    let leg_full_ins = b.inspect_ok(leg_full_bundle).await;
    let leg_full_resp = b
        .apply_raw(
            &leg_full_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-EPOCH-LEG-FULL".into()),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(leg_full_resp.status(), reqwest::StatusCode::OK);
    let leg_full_imp: WorkspaceImportApplyResponse = leg_full_resp.json().await.unwrap();
    assert_eq!(
        leg_full_imp.workspace.head_commit_sha.as_deref(),
        Some(c3.commit_sha.as_str())
    );
    let leg_full_states = b
        .repo
        .list_workspace_states("WS-EPOCH-LEG-FULL")
        .await
        .unwrap();
    assert_eq!(leg_full_states[0].git_commit_sha, c3.commit_sha);
    assert_eq!(leg_full_states[0].git_branch, epoch_branch);

    // Subcase D: Legacy unpatched source HeadSnapshot bundle (original_head == c1 != c3)
    // fails closed with 400 and leaves neither SQLite row nor BuiltinGit repo behind.
    let (_d_leg_snap, leg_snap_files) = extract_bundle_to_temp(&snap_bundle);
    let mut leg_snap_refs: ExportGitRefs =
        serde_json::from_slice(&leg_snap_files["git/refs.json"]).unwrap();
    leg_snap_refs.original_head_commit_sha = Some(c1.commit_sha.clone());
    let mut leg_snap_ov = BTreeMap::new();
    leg_snap_ov.insert(
        "git/refs.json".into(),
        serde_json::to_vec_pretty(&leg_snap_refs).unwrap(),
    );
    let leg_snap_bundle = repack_bundle_with_overrides(&snap_bundle, leg_snap_ov);
    let leg_snap_ins = b.inspect_ok(leg_snap_bundle).await;
    let leg_snap_resp = b
        .apply_raw(
            &leg_snap_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-EPOCH-LEG-SNAP".into()),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(leg_snap_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let leg_snap_body = leg_snap_resp.text().await.unwrap();
    assert!(
        leg_snap_body.contains("HEAD_SNAPSHOT"),
        "expected HEAD_SNAPSHOT mismatch error, got: {leg_snap_body}"
    );
    assert!(b.repo.get_workspace("WS-EPOCH-LEG-SNAP").await.is_err());
    assert!(!b.repos_dir.join("WS-EPOCH-LEG-SNAP.git").exists());

    // Subcase E ([F-02]): Fail-closed when Git payload is empty or HeadSnapshot lacks
    // original_head_commit_sha / packaged_head_commit_sha while snapshot has head_commit_sha = c3.
    let empty_refs_bytes = serde_json::to_vec_pretty(&ExportGitRefs {
        default_branch: "master".into(),
        ..Default::default()
    })
    .unwrap();
    let e1_bundle = repack_bundle_with_overrides(
        &full_bundle,
        BTreeMap::from([
            ("git/repo.pack".to_string(), Vec::new()),
            ("git/refs.json".to_string(), empty_refs_bytes.clone()),
        ]),
    );
    let e1_ins = b.inspect_ok(e1_bundle).await;
    let e1_resp = b
        .apply_raw(
            &e1_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-EPOCH-E1-EMPTY-FULL".into()),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(e1_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(
        b.repo
            .get_workspace("WS-EPOCH-E1-EMPTY-FULL")
            .await
            .is_err()
    );
    assert!(!b.repos_dir.join("WS-EPOCH-E1-EMPTY-FULL.git").exists());

    let e2_bundle = repack_bundle_with_overrides(
        &snap_bundle,
        BTreeMap::from([
            ("git/repo.pack".to_string(), Vec::new()),
            ("git/refs.json".to_string(), empty_refs_bytes),
        ]),
    );
    let e2_ins = b.inspect_ok(e2_bundle).await;
    let e2_resp = b
        .apply_raw(
            &e2_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-EPOCH-E2-EMPTY-SNAP".into()),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(e2_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(
        b.repo
            .get_workspace("WS-EPOCH-E2-EMPTY-SNAP")
            .await
            .is_err()
    );
    assert!(!b.repos_dir.join("WS-EPOCH-E2-EMPTY-SNAP.git").exists());

    let mut e3_refs: ExportGitRefs =
        serde_json::from_slice(&leg_snap_files["git/refs.json"]).unwrap();
    e3_refs.original_head_commit_sha = Some(c3.commit_sha.clone());
    e3_refs.packaged_head_commit_sha = None;
    let e3_bundle = repack_bundle_with_overrides(
        &snap_bundle,
        BTreeMap::from([(
            "git/refs.json".to_string(),
            serde_json::to_vec_pretty(&e3_refs).unwrap(),
        )]),
    );
    let e3_ins = b.inspect_ok(e3_bundle).await;
    let e3_resp = b
        .apply_raw(
            &e3_ins.staging_id,
            &WorkspaceImportApplyRequest {
                id_strategy: WorkspaceImportIdStrategy::RemapIds,
                target_workspace_id: Some("WS-EPOCH-E3-NO-PKG".into()),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(e3_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(b.repo.get_workspace("WS-EPOCH-E3-NO-PKG").await.is_err());
    assert!(!b.repos_dir.join("WS-EPOCH-E3-NO-PKG.git").exists());

    // Subcase F ([F-03]): External workspace exports cleanly with no local bare repo,
    // whereas BuiltinManaged workspace with deleted bare repo fails export explicitly.
    let mut ext_ws_req = base_create_ws_req("WS-EPOCH-EXT", "External Export WS");
    ext_ws_req.git_source = GitRepoSource::External {
        repo_url: "https://example.com/team/ext.git".into(),
        base_ref: "main".into(),
        credential_ref: None,
    };
    a.repo.create_workspace(ext_ws_req, None).await.unwrap();
    let ext_bound = a
        .bind_ws_to_node("WS-EPOCH-EXT", "node-epoch-ext", WorkspaceStatus::Paused)
        .await;
    a.repo
        .commit_authoritative_state(
            "WS-EPOCH-EXT",
            CommitWorkspaceStateRequest {
                epoch: ext_bound.current_epoch,
                context_revision: 1,
                instance_token: ext_bound.instance_token.unwrap(),
                git_branch: "main".into(),
                git_commit_sha: "a".repeat(40),
                context_digest_sha256: sha256_hex(b"ext-head"),
                trigger_task_id: None,
                trigger_item_id: None,
                active_item_cursor: json!({}),
                purged_ephemeral_count: 0,
                purged_ephemeral_paths: vec![],
                committed_by_node: Some("node-epoch-ext".into()),
                commit_reason: CommitReason::PeriodicSafepoint,
                item_status: None,
                item_progress_pct: None,
                structured_outcome: None,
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
            },
        )
        .await
        .unwrap();
    let (ext_bundle, _, _) = a
        .export_bundle(
            "WS-EPOCH-EXT",
            &WorkspaceExportRequest {
                export_mode: WorkspaceExportMode::Clone,
                git_history_mode: WorkspaceGitHistoryMode::HeadSnapshot,
                ..Default::default()
            },
        )
        .await;
    let (_d_ext, ext_files) = extract_bundle_to_temp(&ext_bundle);
    assert!(ext_files["git/repo.pack"].is_empty());

    fs::remove_dir_all(a.repos_dir.join(format!("{ws_id}.git"))).unwrap();
    let missing_repo_resp = a
        .client
        .post(format!("{}/api/v1/workspaces/{ws_id}/export", a.base_url))
        .header("Authorization", a.auth())
        .json(&WorkspaceExportRequest {
            export_mode: WorkspaceExportMode::Clone,
            git_history_mode: WorkspaceGitHistoryMode::FullHistory,
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert!(
        !missing_repo_resp.status().is_success(),
        "expected non-2xx when BuiltinManaged bare repo is missing, got {}",
        missing_repo_resp.status()
    );

    a.shutdown().await;
    b.shutdown().await;
}
