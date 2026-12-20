use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path as AxumPath, State},
    http::StatusCode,
    routing::{get, post},
};
use futures_util::future::join_all;
use modorch::{
    ApplicationBuilder, ApplicationHandle, ComponentConfig, ComponentDescriptor, ComponentRef,
    DependencyResolution, ExecutionPolicy, FailurePolicy, FrameworkResult, HandlerRegistration,
    Lifecycle, Module, ModuleFactory, ServiceHandle, SetupContext, ShutdownContext,
    ShutdownOptions, config::CompositionConfig, prelude::async_trait,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use taskflow_agent_mods::agent_tunnel_client::{AgentTunnelClientConfig, run_tunnel_client_loop};
use taskflow_control_mods::{
    AgentTunnelFactory, AgentTunnelHub, AutoSchedulerFactory, BuiltinGitFactory,
    ControlHttpFactory, HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory,
    RuntimeHealthSlot, StateLedgerFactory,
};
use taskflow_proto::{
    AgentUpgradeRequest, AgentUpgradeResponse, AgentUpgradeStageRequest, AgentUpgradeStageResponse,
    AgentUpgradeStageStatus, ArtifactEntry, BatchNodeUpdateResponse, CancelUpdateJobResponse,
    HostInfo, HostingMode, NodeAdminStatus, NodeConnectionMode, NodeHealthStatus,
    NodeHeartbeatRequest, PlatformArtifacts, ReleaseManifest, UpdateJob, UpdateJobStatus,
    UpdateRollout, UpdateRolloutStatus, WorkerNodeView,
};
use taskflow_storage::StorageFactory;
use tempfile::TempDir;
use tokio::sync::Mutex as AsyncMutex;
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

fn sha256_hex(data: &[u8]) -> String {
    hex_lower(&Sha256::digest(data))
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

struct TunnelSpyFactory(Arc<OnceLock<ServiceHandle<AgentTunnelHub>>>);

impl ModuleFactory for TunnelSpyFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        let mut desc = ComponentDescriptor::new(ComponentRef::module("tunnel-spy"));
        desc.requires = vec![ComponentRef::initiator("agent-tunnel")];
        desc.execution = ExecutionPolicy::Concurrent {
            max_in_flight: std::num::NonZeroUsize::new(1).expect("non-zero"),
        };
        desc.failure = FailurePolicy::FailFast;
        desc
    }

    fn validate_config(&self, _config: &ComponentConfig) -> FrameworkResult<()> {
        Ok(())
    }

    fn create(&self, _config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(TunnelSpyModule(self.0.clone())))
    }
}

struct TunnelSpyModule(Arc<OnceLock<ServiceHandle<AgentTunnelHub>>>);

#[async_trait]
impl Lifecycle for TunnelSpyModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let hub = ctx
            .services
            .get::<AgentTunnelHub>(&ComponentRef::initiator("agent-tunnel"), "agent-tunnel")?;
        let _ = self.0.set(hub);
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        Ok(())
    }
}

impl Module for TunnelSpyModule {
    fn descriptor(&self) -> ComponentDescriptor {
        TunnelSpyFactory(self.0.clone()).descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        Ok(None)
    }
}

#[derive(Clone)]
struct MockGithubState {
    base_url: String,
    linux_agent_bytes: Bytes,
    linux_agent_sha: String,
    win_agent_bytes: Bytes,
    win_agent_sha: String,
    linux_hits: Arc<AtomicUsize>,
    win_hits: Arc<AtomicUsize>,
    min_compat_control: Arc<AsyncMutex<String>>,
}

async fn spawn_mock_github() -> (MockGithubState, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let linux_agent_bytes = Bytes::from(b"TASKFLOW-LINUX-AGENT-v99-PAYLOAD-".repeat(8192));
    let win_agent_bytes = Bytes::from(b"MZTASKFLOW-WIN-AGENT-v99-PAYLOAD".repeat(4096));
    let linux_agent_sha = sha256_hex(&linux_agent_bytes);
    let win_agent_sha = sha256_hex(&win_agent_bytes);

    let state = MockGithubState {
        base_url: base_url.clone(),
        linux_agent_bytes,
        linux_agent_sha,
        win_agent_bytes,
        win_agent_sha,
        linux_hits: Arc::new(AtomicUsize::new(0)),
        win_hits: Arc::new(AtomicUsize::new(0)),
        min_compat_control: Arc::new(AsyncMutex::new("0.1.0".to_string())),
    };

    async fn releases_handler(State(s): State<MockGithubState>) -> Json<serde_json::Value> {
        Json(json!([{
            "tag_name": "v99.0.0",
            "draft": false,
            "prerelease": false,
            "published_at": "2026-12-16T00:00:00Z",
            "assets": [{
                "name": "release-manifest.json",
                "browser_download_url": format!("{}/release-manifest.json", s.base_url)
            }]
        }]))
    }

    async fn manifest_handler(State(s): State<MockGithubState>) -> Json<ReleaseManifest> {
        let min_ctrl = s.min_compat_control.lock().await.clone();
        Json(ReleaseManifest {
            schema_version: "1.0".into(),
            repo: "muidea/task-flow".into(),
            tag: "v99.0.0".into(),
            version: "99.0.0".into(),
            prerelease: false,
            published_at: "2026-12-16T00:00:00Z".into(),
            notes_url: "https://example.invalid/v99".into(),
            notes_summary: "v99 notes".into(),
            min_compatible_control_version: min_ctrl,
            artifacts: BTreeMap::from([
                (
                    "linux-x86_64".to_string(),
                    PlatformArtifacts {
                        control: Some(ArtifactEntry {
                            filename: "taskflow-control-linux-x86_64".into(),
                            url: format!("{}/dl/agent-linux", s.base_url),
                            sha256: s.linux_agent_sha.clone(),
                            size_bytes: s.linux_agent_bytes.len() as u64,
                        }),
                        agent: Some(ArtifactEntry {
                            filename: "taskflow-agent-linux-x86_64".into(),
                            url: format!("{}/dl/agent-linux", s.base_url),
                            sha256: s.linux_agent_sha.clone(),
                            size_bytes: s.linux_agent_bytes.len() as u64,
                        }),
                    },
                ),
                (
                    "windows-x86_64".to_string(),
                    PlatformArtifacts {
                        control: None,
                        agent: Some(ArtifactEntry {
                            filename: "taskflow-agent-windows-x86_64.exe".into(),
                            url: format!("{}/dl/agent-win", s.base_url),
                            sha256: s.win_agent_sha.clone(),
                            size_bytes: s.win_agent_bytes.len() as u64,
                        }),
                    },
                ),
            ]),
        })
    }

    async fn dl_linux(State(s): State<MockGithubState>) -> (StatusCode, Bytes) {
        s.linux_hits.fetch_add(1, Ordering::SeqCst);
        (StatusCode::OK, s.linux_agent_bytes.clone())
    }

    async fn dl_win(State(s): State<MockGithubState>) -> (StatusCode, Bytes) {
        s.win_hits.fetch_add(1, Ordering::SeqCst);
        (StatusCode::OK, s.win_agent_bytes.clone())
    }

    let app = Router::new()
        .route("/repos/muidea/task-flow/releases", get(releases_handler))
        .route("/release-manifest.json", get(manifest_handler))
        .route("/dl/agent-linux", get(dl_linux))
        .route("/dl/agent-win", get(dl_win))
        .with_state(state.clone());

    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (state, task)
}

async fn start_v211_control(root: &Path, github_api_base: &str) -> (ApplicationHandle, String) {
    let db_path = root.join("control.db");
    let git_dir = root.join("git-repos");
    let upd_cache = root.join("updates/cache");
    let upd_backup = root.join("updates/backup");
    let upd_state = root.join("updates/state");
    std::fs::create_dir_all(&git_dir).unwrap();
    std::fs::create_dir_all(&upd_cache).unwrap();
    std::fs::create_dir_all(&upd_backup).unwrap();
    std::fs::create_dir_all(&upd_state).unwrap();

    let toml_text = format!(
        r#"
[application]
name = "taskflow-control-v211-e2e"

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

[modules.tunnel-spy]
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
github_api_base = "{github_api_base}"
cache_dir = "{}"
backup_dir = "{}"
state_dir = "{}"
check_interval_secs = 0
include_prereleases = true

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 10
"#,
        toml_path(&db_path),
        toml_path(&git_dir),
        toml_path(&upd_cache),
        toml_path(&upd_backup),
        toml_path(&upd_state),
    );

    let mut comp = CompositionConfig::parse(&toml_text).unwrap();
    taskflow_control_mods::propagate_shared_control_config(&mut comp);
    let runtime_health = RuntimeHealthSlot::new("taskflow-control-v211-e2e");
    let http_factory = ControlHttpFactory::new(runtime_health.clone());
    let bound = http_factory.bound_addr.clone();
    let tunnel_slot = Arc::new(OnceLock::new());

    let mut builder = ApplicationBuilder::new("taskflow-control-v211-e2e");
    builder
        .register_initiator(StorageFactory)
        .unwrap()
        .register_initiator(BuiltinGitFactory)
        .unwrap()
        .register_initiator(AgentTunnelFactory)
        .unwrap()
        .register_module(TunnelSpyFactory(tunnel_slot))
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum MockUpgradeBehavior {
    DelayedSucceed,
    FailUpgradeRpc,
    HoldRestarting,
}

#[derive(Clone)]
struct MockAgentState {
    control_url: String,
    node_id: String,
    os_family: String,
    arch: String,
    supports_prestage: bool,
    behavior: Arc<AsyncMutex<MockUpgradeBehavior>>,
    stage_called: Arc<AtomicUsize>,
    upgrade_called: Arc<AtomicUsize>,
    staged_jobs: Arc<AsyncMutex<HashMap<String, AgentUpgradeStageResponse>>>,
    prestage_fail: Arc<AtomicBool>,
}

async fn spawn_mock_tunnel_agent(
    control_url: &str,
    node_id: &str,
    os_family: &str,
    arch: &str,
    agent_version: &str,
    supports_prestage: bool,
    initial_behavior: MockUpgradeBehavior,
) -> (
    MockAgentState,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let client = no_proxy_client();
    let host_info = HostInfo {
        hostname: format!("host-{node_id}"),
        os_name: os_family.to_string(),
        os_family: os_family.to_string(),
        arch: arch.to_string(),
        agent_version: agent_version.to_string(),
        hosting_mode: "systemd".to_string(),
        supports_idle_inplace_upgrade: true,
        supports_upgrade_prestage: supports_prestage,
        ..Default::default()
    };

    let reg_resp = client
        .post(format!("{control_url}/internal/v1/nodes"))
        .json(&taskflow_proto::CreateNodeRequest {
            node_id: Some(node_id.to_string()),
            name: format!("Mock {node_id}"),
            endpoint: format!("tunnel://{node_id}"),
            zone: "AZ-Mock".to_string(),
            capability_tags: vec![],
            max_slots: 4,
            disk_total_mb: 50_000,
            disk_used_mb: 1_000,
            host_info: Some(host_info.clone()),
        })
        .send()
        .await
        .unwrap();
    assert!(
        reg_resp.status().is_success(),
        "register failed: {:?}",
        reg_resp.status()
    );

    let hb_resp = client
        .post(format!(
            "{control_url}/internal/v1/nodes/{node_id}/heartbeat"
        ))
        .json(&NodeHeartbeatRequest {
            report_seq: 1,
            cpu_usage_pct: 5.0,
            mem_usage_pct: 10.0,
            disk_total_mb: 50_000,
            disk_used_mb: 1_000,
            hosted_workspaces: vec![],
            host_info: Some(host_info),
            activating_workspace_ids: None,
        })
        .send()
        .await
        .unwrap();
    assert!(hb_resp.status().is_success());

    let mstate = MockAgentState {
        control_url: control_url.to_string(),
        node_id: node_id.to_string(),
        os_family: os_family.to_string(),
        arch: arch.to_string(),
        supports_prestage,
        behavior: Arc::new(AsyncMutex::new(initial_behavior)),
        stage_called: Arc::new(AtomicUsize::new(0)),
        upgrade_called: Arc::new(AtomicUsize::new(0)),
        staged_jobs: Arc::new(AsyncMutex::new(HashMap::new())),
        prestage_fail: Arc::new(AtomicBool::new(false)),
    };

    async fn handle_stage(
        State(s): State<MockAgentState>,
        Json(req): Json<AgentUpgradeStageRequest>,
    ) -> (StatusCode, Json<AgentUpgradeStageResponse>) {
        if !s.supports_prestage {
            return (
                StatusCode::NOT_FOUND,
                Json(AgentUpgradeStageResponse {
                    accepted: false,
                    job_id: req.job_id,
                    status: AgentUpgradeStageStatus::Failed,
                    downloaded_bytes: 0,
                    total_bytes: 0,
                    already_staged: false,
                    already_running_target: false,
                    message: "not supported on legacy agent".into(),
                }),
            );
        }
        s.stage_called.fetch_add(1, Ordering::SeqCst);
        let status = if s.prestage_fail.load(Ordering::Acquire) {
            AgentUpgradeStageStatus::Failed
        } else {
            AgentUpgradeStageStatus::Downloading
        };
        let mut guard = s.staged_jobs.lock().await;
        let done_resp = AgentUpgradeStageResponse {
            accepted: true,
            job_id: req.job_id.clone(),
            status: AgentUpgradeStageStatus::Staged,
            downloaded_bytes: req.expected_size_bytes,
            total_bytes: req.expected_size_bytes,
            already_staged: false,
            already_running_target: false,
            message: "mock pre-staged".into(),
        };
        guard.insert(req.job_id.clone(), done_resp);
        (
            StatusCode::ACCEPTED,
            Json(AgentUpgradeStageResponse {
                accepted: true,
                job_id: req.job_id,
                status,
                downloaded_bytes: 0,
                total_bytes: req.expected_size_bytes,
                already_staged: false,
                already_running_target: false,
                message: "mock pre-staging".into(),
            }),
        )
    }

    async fn handle_get_stage(
        State(s): State<MockAgentState>,
        AxumPath(job_id): AxumPath<String>,
    ) -> (StatusCode, Json<AgentUpgradeStageResponse>) {
        if !s.supports_prestage {
            return (
                StatusCode::NOT_FOUND,
                Json(AgentUpgradeStageResponse {
                    accepted: false,
                    job_id,
                    status: AgentUpgradeStageStatus::Failed,
                    downloaded_bytes: 0,
                    total_bytes: 0,
                    already_staged: false,
                    already_running_target: false,
                    message: "not found".into(),
                }),
            );
        }
        let guard = s.staged_jobs.lock().await;
        if let Some(resp) = guard.get(&job_id) {
            (StatusCode::OK, Json(resp.clone()))
        } else {
            (
                StatusCode::NOT_FOUND,
                Json(AgentUpgradeStageResponse {
                    accepted: false,
                    job_id,
                    status: AgentUpgradeStageStatus::Failed,
                    downloaded_bytes: 0,
                    total_bytes: 0,
                    already_staged: false,
                    already_running_target: false,
                    message: "not found".into(),
                }),
            )
        }
    }

    async fn handle_upgrade(
        State(s): State<MockAgentState>,
        Json(req): Json<AgentUpgradeRequest>,
    ) -> (StatusCode, Json<serde_json::Value>) {
        s.upgrade_called.fetch_add(1, Ordering::SeqCst);
        let behavior = *s.behavior.lock().await;
        match behavior {
            MockUpgradeBehavior::FailUpgradeRpc => (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "code": "ERR_UPDATE_FAILED",
                    "message": "simulated canary failure during switchover"
                })),
            ),
            MockUpgradeBehavior::HoldRestarting => (
                StatusCode::ACCEPTED,
                Json(
                    serde_json::to_value(AgentUpgradeResponse {
                        accepted: true,
                        job_id: req.job_id,
                        hosting_mode: HostingMode::Systemd,
                        message: "holding restarting for test".into(),
                        already_at_target: false,
                    })
                    .unwrap(),
                ),
            ),
            MockUpgradeBehavior::DelayedSucceed => {
                let s_bg = s.clone();
                let target_ver = req.target_version.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    let c = no_proxy_client();
                    let _ = c
                        .post(format!(
                            "{}/internal/v1/nodes/{}/heartbeat",
                            s_bg.control_url, s_bg.node_id
                        ))
                        .json(&NodeHeartbeatRequest {
                            report_seq: 99,
                            cpu_usage_pct: 4.0,
                            mem_usage_pct: 9.0,
                            disk_total_mb: 50_000,
                            disk_used_mb: 1_000,
                            hosted_workspaces: vec![],
                            host_info: Some(HostInfo {
                                hostname: format!("host-{}", s_bg.node_id),
                                os_name: s_bg.os_family.clone(),
                                os_family: s_bg.os_family.clone(),
                                arch: s_bg.arch.clone(),
                                agent_version: target_ver,
                                hosting_mode: "systemd".to_string(),
                                supports_idle_inplace_upgrade: true,
                                supports_upgrade_prestage: s_bg.supports_prestage,
                                ..Default::default()
                            }),
                            activating_workspace_ids: None,
                        })
                        .send()
                        .await;
                });
                (
                    StatusCode::ACCEPTED,
                    Json(
                        serde_json::to_value(AgentUpgradeResponse {
                            accepted: true,
                            job_id: req.job_id,
                            hosting_mode: HostingMode::Systemd,
                            message: "restarting into new version".into(),
                            already_at_target: false,
                        })
                        .unwrap(),
                    ),
                )
            }
        }
    }

    let router = Router::new()
        .route(
            "/healthz",
            get(|| async { (StatusCode::OK, Json(json!({"status": "ok"}))) }),
        )
        .route("/agent/v1/upgrade/stage", post(handle_stage))
        .route("/agent/v1/upgrade/stage/{job_id}", get(handle_get_stage))
        .route("/agent/v1/upgrade", post(handle_upgrade))
        .with_state(mstate.clone());

    let cancel = CancellationToken::new();
    let cancel_bg = cancel.clone();
    let cfg = AgentTunnelClientConfig {
        control_url: control_url.to_string(),
        node_id: node_id.to_string(),
        cluster_token: String::new(),
        agent_version: agent_version.to_string(),
    };
    let task = tokio::spawn(async move {
        run_tunnel_client_loop(cfg, router, cancel_bg).await;
    });

    for _ in 0..60 {
        if let Ok(resp) = client
            .get(format!("{control_url}/api/v1/nodes"))
            .send()
            .await
            && resp.status().is_success()
            && let Ok(views) = resp.json::<Vec<WorkerNodeView>>().await
            && views.iter().any(|v| {
                v.node.node_id == node_id
                    && v.connection_mode == NodeConnectionMode::Tunnel
                    && v.tunnel_connected
                    && v.node.health_status == NodeHealthStatus::Healthy
            })
        {
            return (mstate, cancel, task);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("mock tunnel agent {node_id} did not become connected in time");
}

#[tokio::test]
async fn internal_package_endpoint_supports_head_range_if_range_and_416() {
    let tmp = TempDir::new().unwrap();
    let (gh, gh_task) = spawn_mock_github().await;
    let (ctrl, ctrl_url) = start_v211_control(tmp.path(), &gh.base_url).await;
    let client = no_proxy_client();

    let chk = client
        .post(format!("{ctrl_url}/api/v1/updates/check"))
        .json(&json!({"prerelease": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(chk.status(), StatusCode::OK);

    let pkg_url = format!("{ctrl_url}/internal/v1/updates/packages/99.0.0/linux-x86_64/agent");
    let head = client.head(&pkg_url).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        head.headers()
            .get("accept-ranges")
            .and_then(|v| v.to_str().ok()),
        Some("bytes")
    );
    let expected_len = gh.linux_agent_bytes.len();
    assert_eq!(
        head.headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok()),
        Some(expected_len.to_string().as_str())
    );
    let etag = head
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .unwrap()
        .to_string();
    assert_eq!(
        head.headers()
            .get("x-taskflow-sha256")
            .and_then(|v| v.to_str().ok()),
        Some(gh.linux_agent_sha.as_str())
    );
    assert!(head.bytes().await.unwrap().is_empty());
    assert_eq!(
        gh.linux_hits.load(Ordering::SeqCst),
        0,
        "HEAD must serve metadata without downloading binary"
    );

    // Invalid version segment rejected with 400 Bad Request
    let bad_ver = client
        .get(format!(
            "{ctrl_url}/internal/v1/updates/packages/bad+ver../linux-x86_64/agent"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_ver.status(), StatusCode::BAD_REQUEST);

    // Uncached remote version without GitHub auth lookup must return 404 without remote fetch
    let uncached_remote = client
        .get(format!(
            "{ctrl_url}/internal/v1/updates/packages/98.0.0/linux-x86_64/agent"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(uncached_remote.status(), StatusCode::NOT_FOUND);

    // Range first 100 bytes -> 206 Partial Content
    let r1 = client
        .get(&pkg_url)
        .header("Range", "bytes=0-99")
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        r1.headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok()),
        Some(format!("bytes 0-99/{expected_len}").as_str())
    );
    let p1 = r1.bytes().await.unwrap();
    assert_eq!(p1.len(), 100);

    // Matching If-Range + suffix range -> 206 Partial Content, combined matches full payload
    let r2 = client
        .get(&pkg_url)
        .header("Range", "bytes=100-")
        .header("If-Range", &etag)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::PARTIAL_CONTENT);
    let p2 = r2.bytes().await.unwrap();
    let mut combined = p1.to_vec();
    combined.extend_from_slice(&p2);
    assert_eq!(combined, gh.linux_agent_bytes);

    // Mismatched If-Range falls back to 200 OK full body
    let r_stale = client
        .get(&pkg_url)
        .header("Range", "bytes=0-49")
        .header("If-Range", "\"deadbeef\"")
        .send()
        .await
        .unwrap();
    assert_eq!(r_stale.status(), StatusCode::OK);
    assert_eq!(r_stale.bytes().await.unwrap(), gh.linux_agent_bytes);

    // Weak ETag in If-Range must fail RFC 9110 strong comparison -> 200 OK full body
    let r_weak = client
        .get(&pkg_url)
        .header("Range", "bytes=0-49")
        .header("If-Range", format!("W/{etag}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r_weak.status(), StatusCode::OK);
    assert_eq!(r_weak.bytes().await.unwrap(), gh.linux_agent_bytes);

    // Out-of-bounds Range -> 416 Range Not Satisfiable
    let r_416 = client
        .get(&pkg_url)
        .header("Range", format!("bytes={expected_len}-"))
        .send()
        .await
        .unwrap();
    assert_eq!(r_416.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        r_416
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok()),
        Some(format!("bytes */{expected_len}").as_str())
    );

    assert_eq!(gh.linux_hits.load(Ordering::SeqCst), 1);
    gh_task.abort();
    ctrl.shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn pre_download_guards_conflict_protection_and_job_cancel_restores_draining() {
    let tmp = TempDir::new().unwrap();
    let (gh, gh_task) = spawn_mock_github().await;
    let (ctrl, ctrl_url) = start_v211_control(tmp.path(), &gh.base_url).await;
    let client = no_proxy_client();

    assert_eq!(
        client
            .post(format!("{ctrl_url}/api/v1/updates/check"))
            .json(&json!({"prerelease": true}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let (_n_same, c1, t1) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "node-same",
        "linux",
        "x86_64",
        "99.0.0",
        true,
        MockUpgradeBehavior::DelayedSucceed,
    )
    .await;
    let (_n_plat, c2, t2) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "node-miss",
        "darwin",
        "arm64",
        "0.1.0",
        true,
        MockUpgradeBehavior::DelayedSucceed,
    )
    .await;
    let (_n_hold, c3, t3) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "node-hold",
        "linux",
        "x86_64",
        "0.1.0",
        true,
        MockUpgradeBehavior::HoldRestarting,
    )
    .await;

    // 1. Already at target -> 409 Conflict BEFORE any download
    let r_same = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/node-same/apply"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_same.status(), StatusCode::CONFLICT);
    assert_eq!(gh.linux_hits.load(Ordering::SeqCst), 0);

    // 2. Missing platform artifact -> 404 Not Found BEFORE any download
    let r_miss = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/node-miss/apply"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_miss.status(), StatusCode::NOT_FOUND);

    // 3. Incompatible Control version -> 409 Conflict BEFORE any download
    *gh.min_compat_control.lock().await = "99.0.0".to_string();
    assert_eq!(
        client
            .post(format!("{ctrl_url}/api/v1/updates/check"))
            .json(&json!({"prerelease": true}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let r_compat = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/node-hold/apply"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_compat.status(), StatusCode::CONFLICT);
    assert_eq!(gh.linux_hits.load(Ordering::SeqCst), 0);

    // Restore min_compat_control and trigger node-hold -> Restarting
    *gh.min_compat_control.lock().await = "0.1.0".to_string();
    assert_eq!(
        client
            .post(format!("{ctrl_url}/api/v1/updates/check"))
            .json(&json!({"prerelease": true}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let r_hold = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/node-hold/apply"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_hold.status(), StatusCode::ACCEPTED);
    let hold_job: UpdateJob = r_hold.json().await.unwrap();
    assert_eq!(hold_job.status, UpdateJobStatus::Restarting);

    // 4. Duplicate trigger on node-hold must reject 409 Conflict
    let r_dup = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/node-hold/apply"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_dup.status(), StatusCode::CONFLICT);

    // 5. Cancel job must transition to CANCELLED and restore node DRAINING -> ONLINE
    let r_cancel = client
        .post(format!(
            "{ctrl_url}/api/v1/updates/jobs/{}/cancel",
            hold_job.job_id
        ))
        .json(&json!({"reason": "cancel stuck restarting job"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_cancel.status(), StatusCode::OK);
    let cancel_body: CancelUpdateJobResponse = r_cancel.json().await.unwrap();
    assert_eq!(cancel_body.job.status, UpdateJobStatus::Cancelled);
    assert_eq!(cancel_body.restored_admin_status.as_deref(), Some("ONLINE"));

    let nodes: Vec<WorkerNodeView> = client
        .get(format!("{ctrl_url}/api/v1/nodes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let n_hold_view = nodes
        .iter()
        .find(|n| n.node.node_id == "node-hold")
        .unwrap();
    assert_eq!(n_hold_view.node.admin_status, NodeAdminStatus::Online);

    for c in [c1, c2, c3] {
        c.cancel();
    }
    let _ = join_all([t1, t2, t3]).await;
    gh_task.abort();
    ctrl.shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn heterogeneous_batch_rollout_prestage_legacy_degrade_canary_isolation_and_retry_failed() {
    let tmp = TempDir::new().unwrap();
    let (gh, gh_task) = spawn_mock_github().await;
    let (ctrl, ctrl_url) = start_v211_control(tmp.path(), &gh.base_url).await;
    let client = no_proxy_client();

    assert_eq!(
        client
            .post(format!("{ctrl_url}/api/v1/updates/check"))
            .json(&json!({"prerelease": true}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let (m_lin_canary, c1, t1) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "lin-canary",
        "linux",
        "x86_64",
        "0.1.0",
        true,
        MockUpgradeBehavior::FailUpgradeRpc,
    )
    .await;
    let (m_lin_peer, c2, t2) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "lin-peer",
        "linux",
        "x86_64",
        "0.1.0",
        true,
        MockUpgradeBehavior::DelayedSucceed,
    )
    .await;
    let (m_win_mod, c3, t3) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "win-modern",
        "windows",
        "x86_64",
        "0.1.0",
        true,
        MockUpgradeBehavior::DelayedSucceed,
    )
    .await;
    let (m_win_leg, c4, t4) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "win-legacy",
        "windows",
        "x86_64",
        "0.1.0",
        false,
        MockUpgradeBehavior::DelayedSucceed,
    )
    .await;

    let batch_resp = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/batch-apply"))
        .json(&json!({
            "node_ids": ["lin-canary", "lin-peer", "win-modern", "win-legacy"],
            "strategy": "CANARY_THEN_PARALLEL",
            "max_concurrency": 2
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_resp.status(), StatusCode::OK);
    let batch: BatchNodeUpdateResponse = batch_resp.json().await.unwrap();
    let rollout = batch.rollout.expect("rollout must be created");
    assert_eq!(batch.triggered.len(), 4);
    assert!(batch.skipped.is_empty());

    // Poll rollout detail until terminal.
    let mut final_detail: Option<(UpdateRollout, Vec<UpdateJob>)> = None;
    for _ in 0..120 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/updates/rollouts/{}",
                rollout.rollout_id
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: serde_json::Value = resp.json().await.unwrap();
        let r: UpdateRollout = serde_json::from_value(v["rollout"].clone()).unwrap();
        let jobs: Vec<UpdateJob> = serde_json::from_value(v["jobs"].clone()).unwrap();
        if matches!(
            r.status,
            UpdateRolloutStatus::Succeeded
                | UpdateRolloutStatus::PartialFailed
                | UpdateRolloutStatus::Failed
                | UpdateRolloutStatus::Cancelled
        ) {
            final_detail = Some((r, jobs));
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let (r1, jobs1) = final_detail.expect("rollout did not finish in time");
    assert_eq!(r1.status, UpdateRolloutStatus::PartialFailed);
    assert_eq!(r1.succeeded_nodes, 2);
    assert_eq!(r1.failed_nodes, 1);
    assert_eq!(r1.in_progress_nodes, 0);

    // Per-platform singleflight download: each platform binary downloaded at most once.
    assert_eq!(gh.linux_hits.load(Ordering::SeqCst), 1);
    assert_eq!(gh.win_hits.load(Ordering::SeqCst), 1);

    let by_node: HashMap<&str, &UpdateJob> =
        jobs1.iter().map(|j| (j.target_id.as_str(), j)).collect();
    assert_eq!(by_node["win-modern"].status, UpdateJobStatus::Succeeded);
    assert_eq!(by_node["win-legacy"].status, UpdateJobStatus::Succeeded);
    assert_eq!(by_node["lin-canary"].status, UpdateJobStatus::Failed);
    assert_eq!(by_node["lin-peer"].status, UpdateJobStatus::Cancelled);

    // Pre-stage ran on prestage-capable nodes and skipped legacy windows node via 404 degrade.
    assert_eq!(m_lin_canary.stage_called.load(Ordering::SeqCst), 1);
    assert_eq!(m_lin_peer.stage_called.load(Ordering::SeqCst), 1);
    assert_eq!(m_win_mod.stage_called.load(Ordering::SeqCst), 1);
    assert_eq!(m_win_leg.stage_called.load(Ordering::SeqCst), 0);
    // Same-platform canary circuit breaker must NOT invoke /upgrade on lin-peer.
    assert_eq!(m_lin_peer.upgrade_called.load(Ordering::SeqCst), 0);

    // Flip canary behavior to DelayedSucceed and trigger retry-failed on the partial rollout.
    *m_lin_canary.behavior.lock().await = MockUpgradeBehavior::DelayedSucceed;
    let retry_resp = client
        .post(format!(
            "{ctrl_url}/api/v1/updates/rollouts/{}/retry-failed",
            r1.rollout_id
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(retry_resp.status(), StatusCode::OK);
    let retry_batch: BatchNodeUpdateResponse = retry_resp.json().await.unwrap();
    let rollout2 = retry_batch.rollout.expect("retry rollout must exist");
    assert_eq!(retry_batch.triggered.len(), 2);

    let mut final_retry: Option<(UpdateRollout, Vec<UpdateJob>)> = None;
    for _ in 0..120 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/updates/rollouts/{}",
                rollout2.rollout_id
            ))
            .send()
            .await
            .unwrap();
        let v: serde_json::Value = resp.json().await.unwrap();
        let r: UpdateRollout = serde_json::from_value(v["rollout"].clone()).unwrap();
        let jobs: Vec<UpdateJob> = serde_json::from_value(v["jobs"].clone()).unwrap();
        if matches!(
            r.status,
            UpdateRolloutStatus::Succeeded
                | UpdateRolloutStatus::PartialFailed
                | UpdateRolloutStatus::Failed
                | UpdateRolloutStatus::Cancelled
        ) {
            final_retry = Some((r, jobs));
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let (r2, jobs2) = final_retry.expect("retry rollout did not finish in time");
    assert_eq!(r2.status, UpdateRolloutStatus::Succeeded);
    assert_eq!(r2.succeeded_nodes, 2);
    assert_eq!(r2.failed_nodes, 0);
    assert!(jobs2.iter().all(|j| j.status == UpdateJobStatus::Succeeded));

    // Disk cache reused without re-fetching from GitHub!
    assert_eq!(gh.linux_hits.load(Ordering::SeqCst), 1);

    for c in [c1, c2, c3, c4] {
        c.cancel();
    }
    let _ = join_all([t1, t2, t3, t4]).await;
    gh_task.abort();
    ctrl.shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn canary_prestage_failure_circuit_breaks_peers_and_unified_failed_from_rollout_retries() {
    let tmp = TempDir::new().unwrap();
    let (gh, gh_task) = spawn_mock_github().await;
    let (ctrl, ctrl_url) = start_v211_control(tmp.path(), &gh.base_url).await;
    let client = no_proxy_client();

    let (m_lin_canary, c1, t1) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "lin-canary",
        "linux",
        "x86_64",
        "0.2.0-rc.20",
        true,
        MockUpgradeBehavior::DelayedSucceed,
    )
    .await;
    let (m_lin_peer, c2, t2) = spawn_mock_tunnel_agent(
        &ctrl_url,
        "lin-peer",
        "linux",
        "x86_64",
        "0.2.0-rc.20",
        true,
        MockUpgradeBehavior::DelayedSucceed,
    )
    .await;
    m_lin_canary.prestage_fail.store(true, Ordering::Release);

    let batch_resp = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/batch-apply"))
        .json(&json!({
            "node_ids": ["lin-canary", "lin-peer"],
            "strategy": "CANARY_THEN_PARALLEL",
            "max_concurrency": 2,
            "allow_prerelease": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_resp.status(), StatusCode::OK);
    let batch: BatchNodeUpdateResponse = batch_resp.json().await.unwrap();
    let rollout1 = batch.rollout.expect("rollout1 must exist");

    let mut settled1: Option<(UpdateRollout, Vec<UpdateJob>)> = None;
    for _ in 0..120 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/updates/rollouts/{}",
                rollout1.rollout_id
            ))
            .send()
            .await
            .unwrap();
        let v: serde_json::Value = resp.json().await.unwrap();
        let r: UpdateRollout = serde_json::from_value(v["rollout"].clone()).unwrap();
        let jobs: Vec<UpdateJob> = serde_json::from_value(v["jobs"].clone()).unwrap();
        if r.status.is_terminal() {
            settled1 = Some((r, jobs));
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    let (r1, jobs1) = settled1.expect("rollout1 did not finish in time");
    assert_eq!(r1.status, UpdateRolloutStatus::Failed);
    let by_node: HashMap<&str, &UpdateJob> =
        jobs1.iter().map(|j| (j.target_id.as_str(), j)).collect();
    assert_eq!(by_node["lin-canary"].status, UpdateJobStatus::Failed);
    assert_eq!(by_node["lin-peer"].status, UpdateJobStatus::Cancelled);
    assert_eq!(
        m_lin_peer.upgrade_called.load(Ordering::SeqCst),
        0,
        "peer must be circuit-broken without entering switchover when canary fails pre-stage"
    );

    // Clear pre-stage failure and retry via unified batch-apply failed_from_rollout_id.
    m_lin_canary.prestage_fail.store(false, Ordering::Release);
    let retry_resp = client
        .post(format!("{ctrl_url}/api/v1/updates/nodes/batch-apply"))
        .json(&json!({
            "node_ids": [],
            "failed_from_rollout_id": rollout1.rollout_id,
            "allow_prerelease": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(retry_resp.status(), StatusCode::OK);
    let retry_batch: BatchNodeUpdateResponse = retry_resp.json().await.unwrap();
    let rollout2 = retry_batch.rollout.expect("rollout2 must exist");
    assert_eq!(retry_batch.triggered.len(), 2);

    let mut settled2: Option<(UpdateRollout, Vec<UpdateJob>)> = None;
    for _ in 0..120 {
        let resp = client
            .get(format!(
                "{ctrl_url}/api/v1/updates/rollouts/{}",
                rollout2.rollout_id
            ))
            .send()
            .await
            .unwrap();
        let v: serde_json::Value = resp.json().await.unwrap();
        let r: UpdateRollout = serde_json::from_value(v["rollout"].clone()).unwrap();
        let jobs: Vec<UpdateJob> = serde_json::from_value(v["jobs"].clone()).unwrap();
        if r.status.is_terminal() {
            settled2 = Some((r, jobs));
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    let (r2, jobs2) = settled2.expect("rollout2 did not finish in time");
    assert_eq!(r2.status, UpdateRolloutStatus::Succeeded);
    assert!(jobs2.iter().all(|j| j.status == UpdateJobStatus::Succeeded));

    for c in [c1, c2] {
        c.cancel();
    }
    let _ = join_all([t1, t2]).await;
    gh_task.abort();
    ctrl.shutdown_checked(ShutdownOptions::default())
        .await
        .unwrap();
}
