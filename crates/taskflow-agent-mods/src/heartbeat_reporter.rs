use crate::{
    git_workspace::GitWorkspaceService,
    messages::{AGENT_PROFILES_SNAPSHOT_LANE, HeartbeatTriggerMsg, WorkspaceFencedEvent},
    metrics::{CpuSample, HostInfoCollector, collect_host_metrics},
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};
use taskflow_proto::{
    AgentProfileInfo, CreateNodeRequest, HostedWorkspaceReport, NodeHeartbeatRequest,
    NodeHeartbeatResponse,
    topics::{
        AGENT_HEARTBEAT_TRIGGER, AGENT_PROFILES_SNAPSHOT, AGENT_WORKSPACE_FENCED,
        AGENT_WORKSPACES_SNAPSHOT,
    },
};
use tokio::sync::Mutex;

#[derive(Debug, Clone, Deserialize)]
pub struct HeartbeatReporterConfig {
    #[serde(default = "default_node_id")]
    pub node_id: String,
    #[serde(default = "default_node_name")]
    pub node_name: String,
    #[serde(default = "default_advertise_endpoint")]
    pub advertise_endpoint: String,
    #[serde(default = "default_zone")]
    pub zone: String,
    #[serde(default)]
    pub capability_tags: Vec<String>,
    #[serde(default = "default_max_slots")]
    pub max_slots: i32,
    #[serde(default = "default_control_url")]
    pub control_url: String,
    #[serde(default = "default_interval_secs")]
    pub interval_secs: u64,
    #[serde(default = "default_auto_register")]
    pub auto_register: bool,
    #[serde(default = "default_workspace_root")]
    pub workspace_root: String,
    #[serde(default)]
    pub hosting_mode: Option<String>,
    #[serde(default)]
    pub cluster_token: String,
    #[serde(default = "default_update_state_dir")]
    pub update_state_dir: String,
}

fn default_update_state_dir() -> String {
    "./data/update-state".to_string()
}

fn default_node_id() -> String {
    "node-01".to_string()
}
fn default_node_name() -> String {
    "Compute Node 01".to_string()
}
fn default_advertise_endpoint() -> String {
    String::new()
}
fn default_zone() -> String {
    "AZ-Compute-A".to_string()
}
fn default_max_slots() -> i32 {
    8
}
fn default_control_url() -> String {
    "http://127.0.0.1:8080".to_string()
}
fn default_interval_secs() -> u64 {
    5
}
fn default_auto_register() -> bool {
    true
}
fn default_workspace_root() -> String {
    "/var/lib/taskflow/workspaces".to_string()
}

impl Default for HeartbeatReporterConfig {
    fn default() -> Self {
        Self {
            node_id: default_node_id(),
            node_name: default_node_name(),
            advertise_endpoint: default_advertise_endpoint(),
            zone: default_zone(),
            capability_tags: vec!["Process".into()],
            max_slots: default_max_slots(),
            control_url: default_control_url(),
            interval_secs: default_interval_secs(),
            auto_register: default_auto_register(),
            workspace_root: default_workspace_root(),
            hosting_mode: None,
            cluster_token: String::new(),
            update_state_dir: default_update_state_dir(),
        }
    }
}

pub fn heartbeat_reporter_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("heartbeat-reporter"));
    desc.requires = vec![
        ComponentRef::initiator("git-workspace"),
        ComponentRef::module("session-supervisor"),
    ];
    desc.execution = ExecutionPolicy::Serial;
    desc.failure = FailurePolicy::Restart {
        max_attempts: 5,
        backoff: Duration::from_secs(2),
    };
    desc
}

pub struct HeartbeatReporterFactory;

impl ModuleFactory for HeartbeatReporterFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        heartbeat_reporter_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let cfg: HeartbeatReporterConfig = serde_json::from_value(config.clone()).map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid heartbeat-reporter config: {e}"))
        })?;
        if cfg.interval_secs == 0 || cfg.max_slots < 1 {
            return Err(FrameworkError::InvalidConfig(
                "invalid heartbeat interval or max_slots".into(),
            ));
        }
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        let cfg = if config.is_null() {
            HeartbeatReporterConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid heartbeat-reporter config: {e}"))
            })?
        };
        Ok(Box::new(HeartbeatReporterModule {
            config: cfg,
            git_handle: None,
            timer: None,
            http: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(10))
                .build()
                .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))?,
            seq: Arc::new(AtomicI64::new(0)),
            prev_cpu: Arc::new(Mutex::new(None)),
            registered: Arc::new(AtomicBool::new(false)),
            host_info_collector: Arc::new(Mutex::new(HostInfoCollector::new())),
        }))
    }
}

pub struct HeartbeatReporterModule {
    config: HeartbeatReporterConfig,
    git_handle: Option<ServiceHandle<GitWorkspaceService>>,
    timer: Option<TimerHandle>,
    http: reqwest::Client,
    seq: Arc<AtomicI64>,
    prev_cpu: Arc<Mutex<Option<CpuSample>>>,
    registered: Arc<AtomicBool>,
    host_info_collector: Arc<Mutex<HostInfoCollector>>,
}

#[async_trait]
impl Lifecycle for HeartbeatReporterModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let git = ctx.services.get::<GitWorkspaceService>(
            &ComponentRef::initiator("git-workspace"),
            "git-workspace",
        )?;
        let clean_node_id = self.config.node_id.trim().to_string();
        if clean_node_id.is_empty() {
            return Err(FrameworkError::InvalidConfig(
                "heartbeat-reporter requires non-empty node_id".into(),
            ));
        }
        self.config.node_id = clean_node_id.clone();
        let expected_ep = taskflow_proto::tunnel_endpoint_for(&clean_node_id);
        let raw_ep = self.config.advertise_endpoint.trim();
        if !raw_ep.is_empty() && raw_ep != expected_ep {
            tracing::warn!(
                old_advertise_endpoint = %raw_ep,
                coerced_advertise_endpoint = %expected_ep,
                "non-tunnel [modules.heartbeat-reporter].advertise_endpoint ignored in tunnel-only mode; coercing to tunnel://<node_id>"
            );
        }
        self.config.advertise_endpoint = expected_ep;
        self.git_handle = Some(git);
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(timer) = self.timer.take() {
            timer.cancel();
            timer.wait().await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.git_handle.take();
        Ok(())
    }
}

#[async_trait]
impl Module for HeartbeatReporterModule {
    fn descriptor(&self) -> ComponentDescriptor {
        heartbeat_reporter_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let cfg = self.config.clone();
        let http = self.http.clone();
        let seq = self.seq.clone();
        let prev_cpu = self.prev_cpu.clone();
        let registered = self.registered.clone();
        let host_info_collector = self.host_info_collector.clone();
        let git_handle = self.git_handle.clone();
        let target = ComponentRef::module("heartbeat-reporter");
        Ok(Some(HandlerRegistration::Serial {
            handler: Box::new(HeartbeatTriggerHandler {
                cfg,
                http,
                seq,
                prev_cpu,
                registered,
                host_info_collector,
                git_handle,
            }),
            subscriptions: vec![SubscriptionSpec::new(1300, target, AGENT_HEARTBEAT_TRIGGER)],
        }))
    }

    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let cfg = self.config.clone();
        let http = self.http.clone();
        let seq = self.seq.clone();
        let prev_cpu = self.prev_cpu.clone();
        let registered = self.registered.clone();
        let host_info_collector = self.host_info_collector.clone();
        let git_handle = self.git_handle.clone();
        let hub = ctx.event_hub.clone();

        if cfg.auto_register {
            if let Err(err) = register_self(
                &http,
                &hub,
                &cfg,
                &prev_cpu,
                &registered,
                &host_info_collector,
                git_handle.as_ref(),
            )
            .await
            {
                tracing::warn!(
                    node_id = %cfg.node_id,
                    control_url = %cfg.control_url,
                    error = %err,
                    "initial auto_register failed; heartbeat loop will retry automatically"
                );
            }
        } else {
            registered.store(true, Ordering::SeqCst);
        }

        let _ = send_heartbeat_once(
            &http,
            &hub,
            &cfg,
            &seq,
            &prev_cpu,
            &registered,
            &host_info_collector,
            git_handle.as_ref(),
        )
        .await;

        let period = Duration::from_secs(cfg.interval_secs);
        self.timer = Some(ctx.tasks.interval(
            IntervalSpec {
                period,
                policy: TickPolicy::SkipIfRunning,
            },
            Arc::new(move |_| {
                let cfg = cfg.clone();
                let http = http.clone();
                let seq = seq.clone();
                let prev_cpu = prev_cpu.clone();
                let registered = registered.clone();
                let host_info_collector = host_info_collector.clone();
                let git_handle = git_handle.clone();
                let hub = hub.clone();
                Box::pin(async move {
                    let _ = send_heartbeat_once(
                        &http,
                        &hub,
                        &cfg,
                        &seq,
                        &prev_cpu,
                        &registered,
                        &host_info_collector,
                        git_handle.as_ref(),
                    )
                    .await;
                    Ok(())
                })
            }),
        )?);
        Ok(())
    }
}

struct HeartbeatTriggerHandler {
    cfg: HeartbeatReporterConfig,
    http: reqwest::Client,
    seq: Arc<AtomicI64>,
    prev_cpu: Arc<Mutex<Option<CpuSample>>>,
    registered: Arc<AtomicBool>,
    host_info_collector: Arc<Mutex<HostInfoCollector>>,
    git_handle: Option<ServiceHandle<GitWorkspaceService>>,
}

#[async_trait]
impl SerialHandler for HeartbeatTriggerHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let _ = message.payload::<HeartbeatTriggerMsg>()?;
        let _ = send_heartbeat_once(
            &self.http,
            &ctx.event_hub,
            &self.cfg,
            &self.seq,
            &self.prev_cpu,
            &self.registered,
            &self.host_info_collector,
            self.git_handle.as_ref(),
        )
        .await;
        Ok(Arc::new(()))
    }
}

async fn query_agent_profiles(hub: &EventHub) -> Option<(Vec<AgentProfileInfo>, Option<String>)> {
    let mut handle = None;
    for attempt in 0..10 {
        match hub.request::<_, crate::messages::AgentProfilesSnapshotReply>(
            AGENT_PROFILES_SNAPSHOT,
            Destination::Component(ComponentRef::module("session-supervisor")),
            crate::messages::AgentProfilesSnapshotMsg,
            MessageOptions {
                lane_key: Some(AGENT_PROFILES_SNAPSHOT_LANE.into()),
                ..Default::default()
            },
        ) {
            Ok(h) => {
                handle = Some(h);
                break;
            }
            Err(FrameworkError::Backpressure(_)) if attempt + 1 < 10 => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(_) => return None,
        }
    }
    match handle {
        Some(h) => h
            .wait(Duration::from_secs(2))
            .await
            .ok()
            .map(|r| (r.profiles.clone(), r.updated_at.clone())),
        None => None,
    }
}

fn apply_agent_profiles_snapshot(
    host_info: &mut taskflow_proto::HostInfo,
    snapshot: Option<(Vec<AgentProfileInfo>, Option<String>)>,
) {
    match snapshot {
        Some((profiles, updated_at)) => {
            host_info.agent_profiles = profiles;
            host_info.agent_profiles_authoritative = true;
            host_info.agent_profiles_updated_at = updated_at;
        }
        None => {
            host_info.agent_profiles.clear();
            host_info.agent_profiles_authoritative = false;
            host_info.agent_profiles_updated_at = None;
        }
    }
}

async fn collect_staged_artifacts_for_host_info(
    update_state_dir: &str,
) -> Vec<taskflow_proto::StagedArtifactSummary> {
    let dir = PathBuf::from(update_state_dir);
    tokio::task::spawn_blocking(move || {
        taskflow_updater::scan_verified_staged_binaries(&dir, "taskflow-agent")
            .into_iter()
            .filter(|item| {
                taskflow_updater::is_newer_version(env!("CARGO_PKG_VERSION"), &item.version)
            })
            .map(|item| taskflow_proto::StagedArtifactSummary {
                version: item.version,
                sha256: item.sha256,
                size_bytes: item.size_bytes,
            })
            .collect()
    })
    .await
    .unwrap_or_default()
}

#[allow(clippy::too_many_arguments)]
async fn register_self(
    http: &reqwest::Client,
    hub: &EventHub,
    cfg: &HeartbeatReporterConfig,
    prev_cpu: &Arc<Mutex<Option<CpuSample>>>,
    registered: &Arc<AtomicBool>,
    host_info_collector: &Arc<Mutex<HostInfoCollector>>,
    git_handle: Option<&ServiceHandle<GitWorkspaceService>>,
) -> Result<(), String> {
    let root = git_handle
        .and_then(|h| h.acquire().ok())
        .map(|l| l.workspace_root().to_path_buf())
        .unwrap_or_else(|| PathBuf::from(&cfg.workspace_root));
    let metrics = {
        let mut guard = prev_cpu.lock().await;
        collect_host_metrics(&root, &mut guard).await
    };
    let mut host_info = {
        let mut guard = host_info_collector.lock().await;
        guard.collect().await
    };
    host_info.disks = metrics.disks.clone();
    if let Some(git_lease) = git_handle.and_then(|h| h.acquire().ok()) {
        host_info.data_roots = git_lease.collect_data_roots_info(&[]).await;
    }
    if let Some(ref mode) = cfg.hosting_mode {
        if !mode.trim().is_empty() {
            host_info.hosting_mode = mode.trim().to_string();
        }
    }
    let snapshot = query_agent_profiles(hub).await;
    let mut tags = cfg.capability_tags.clone();
    if let Some((ref profiles, _)) = snapshot {
        for p in profiles {
            if p.available {
                let tag = format!("acp:{}", p.id);
                if !tags.contains(&tag) {
                    tags.push(tag);
                }
            }
        }
    } else {
        tracing::warn!(
            node_id = %cfg.node_id,
            "agent profiles snapshot unavailable during register_self; marking non-authoritative"
        );
    }
    apply_agent_profiles_snapshot(&mut host_info, snapshot);
    host_info.staged_artifacts =
        collect_staged_artifacts_for_host_info(&cfg.update_state_dir).await;

    let url = format!(
        "{}/internal/v1/nodes",
        cfg.control_url.trim_end_matches('/')
    );
    let req = CreateNodeRequest {
        node_id: Some(cfg.node_id.clone()),
        name: cfg.node_name.clone(),
        endpoint: cfg.advertise_endpoint.clone(),
        zone: cfg.zone.clone(),
        capability_tags: tags,
        max_slots: cfg.max_slots,
        disk_total_mb: metrics.disk_total_mb,
        disk_used_mb: metrics.disk_used_mb,
        host_info: Some(host_info),
    };
    let mut builder = http.post(&url).json(&req);
    if !cfg.cluster_token.is_empty() {
        builder = builder.header("X-TaskFlow-Cluster-Token", &cfg.cluster_token);
    }
    let resp = builder.send().await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        let detail = body.trim();
        if detail.is_empty() {
            return Err(format!("register HTTP {status}"));
        }
        return Err(format!("register HTTP {status}: {detail}"));
    }
    registered.store(true, Ordering::SeqCst);
    tracing::info!(
        node_id = %cfg.node_id,
        control_url = %cfg.control_url,
        endpoint = %cfg.advertise_endpoint,
        "registered node on control plane"
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn send_heartbeat_once(
    http: &reqwest::Client,
    hub: &EventHub,
    cfg: &HeartbeatReporterConfig,
    seq: &Arc<AtomicI64>,
    prev_cpu: &Arc<Mutex<Option<CpuSample>>>,
    registered: &Arc<AtomicBool>,
    host_info_collector: &Arc<Mutex<HostInfoCollector>>,
    git_handle: Option<&ServiceHandle<GitWorkspaceService>>,
) -> Result<(), String> {
    if cfg.auto_register && !registered.load(Ordering::SeqCst) {
        if let Err(err) = register_self(
            http,
            hub,
            cfg,
            prev_cpu,
            registered,
            host_info_collector,
            git_handle,
        )
        .await
        {
            tracing::warn!(node_id = %cfg.node_id, error = %err, "auto_register before heartbeat failed");
            return Err(err);
        }
    }

    let root = git_handle
        .and_then(|h| h.acquire().ok())
        .map(|l| l.workspace_root().to_path_buf())
        .unwrap_or_else(|| PathBuf::from(&cfg.workspace_root));

    let metrics = {
        let mut guard = prev_cpu.lock().await;
        collect_host_metrics(&root, &mut guard).await
    };
    let mut host_info = {
        let mut guard = host_info_collector.lock().await;
        guard.collect().await
    };
    let mut snapshot_handle = None;
    for attempt in 0..10 {
        match hub.request::<_, Vec<HostedWorkspaceReport>>(
            AGENT_WORKSPACES_SNAPSHOT,
            Destination::Component(ComponentRef::module("session-supervisor")),
            crate::messages::WorkspacesSnapshotMsg,
            MessageOptions {
                lane_key: Some("__snapshot__".into()),
                ..Default::default()
            },
        ) {
            Ok(h) => {
                snapshot_handle = Some(h);
                break;
            }
            Err(FrameworkError::Backpressure(_)) if attempt + 1 < 10 => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(_) => break,
        }
    }
    let hosted_workspaces: Vec<HostedWorkspaceReport> = match snapshot_handle {
        Some(h) => h
            .wait(Duration::from_secs(3))
            .await
            .map(|r| (*r).clone())
            .unwrap_or_default(),
        None => Vec::new(),
    };

    host_info.disks = metrics.disks.clone();
    let activating_workspace_ids = git_handle
        .and_then(|h| h.acquire().ok())
        .map(|gl| gl.list_activating_workspace_ids())
        .unwrap_or_default();
    if let Some(git_lease) = git_handle.and_then(|h| h.acquire().ok()) {
        let active_data_dirs: Vec<String> = hosted_workspaces
            .iter()
            .filter_map(|w| w.active_data_dir.clone())
            .collect();
        host_info.data_roots = git_lease.collect_data_roots_info(&active_data_dirs).await;
    }
    if let Some(ref mode) = cfg.hosting_mode {
        if !mode.trim().is_empty() {
            host_info.hosting_mode = mode.trim().to_string();
        }
    }
    let snapshot = query_agent_profiles(hub).await;
    if snapshot.is_none() {
        tracing::warn!(
            node_id = %cfg.node_id,
            "agent profiles snapshot unavailable during heartbeat; marking non-authoritative"
        );
    }
    apply_agent_profiles_snapshot(&mut host_info, snapshot);
    host_info.staged_artifacts =
        collect_staged_artifacts_for_host_info(&cfg.update_state_dir).await;

    let report_seq = seq.fetch_add(1, Ordering::SeqCst) + 1;
    let payload = NodeHeartbeatRequest {
        report_seq,
        cpu_usage_pct: metrics.cpu_usage_pct,
        mem_usage_pct: metrics.mem_usage_pct,
        disk_total_mb: metrics.disk_total_mb,
        disk_used_mb: metrics.disk_used_mb,
        hosted_workspaces,
        host_info: Some(host_info),
        activating_workspace_ids: Some(activating_workspace_ids),
    };

    let url = format!(
        "{}/internal/v1/nodes/{}/heartbeat",
        cfg.control_url.trim_end_matches('/'),
        cfg.node_id
    );
    let mut builder = http.post(&url).json(&payload);
    if !cfg.cluster_token.is_empty() {
        builder = builder.header("X-TaskFlow-Cluster-Token", &cfg.cluster_token);
    }
    let mut resp = builder.send().await.map_err(|e| e.to_string())?;

    if resp.status().as_u16() == 404 && cfg.auto_register {
        registered.store(false, Ordering::SeqCst);
        tracing::warn!(node_id = %cfg.node_id, "heartbeat returned 404; attempting self-healing re-registration");
        register_self(
            http,
            hub,
            cfg,
            prev_cpu,
            registered,
            host_info_collector,
            git_handle,
        )
        .await?;
        let mut retry_builder = http.post(&url).json(&payload);
        if !cfg.cluster_token.is_empty() {
            retry_builder = retry_builder.header("X-TaskFlow-Cluster-Token", &cfg.cluster_token);
        }
        resp = retry_builder.send().await.map_err(|e| e.to_string())?;
    }
    if !resp.status().is_success() {
        return Err(format!("heartbeat HTTP {}", resp.status()));
    }
    if let Ok(body) = resp.json::<NodeHeartbeatResponse>().await {
        for fenced_ws_id in body.fenced_workspace_ids {
            tracing::warn!(workspace_id = %fenced_ws_id, "received fenced_workspace_ids entry; terminating stale local workspace");
            let _ = hub.publish(
                AGENT_WORKSPACE_FENCED,
                Destination::Component(ComponentRef::module("session-supervisor")),
                WorkspaceFencedEvent {
                    workspace_id: fenced_ws_id.clone(),
                    expected_epoch: None,
                },
                MessageOptions {
                    lane_key: Some(fenced_ws_id),
                    ..Default::default()
                },
                PublishPolicy::DropNewest,
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::{
        AGENT_PROFILES_REFRESH_LANE, AgentProfilesRefreshMsg, AgentProfilesSnapshotReply,
    };
    use std::sync::atomic::AtomicBool;
    use std::time::Instant;
    use taskflow_proto::topics::AGENT_PROFILES_REFRESH;

    #[test]
    fn apply_agent_profiles_snapshot_marks_none_non_authoritative() {
        let mut info = taskflow_proto::HostInfo {
            agent_profiles: vec![AgentProfileInfo {
                id: "workorch".into(),
                available: true,
                ..Default::default()
            }],
            agent_profiles_authoritative: true,
            agent_profiles_updated_at: Some("2026-12-24T12:00:00Z".into()),
            ..Default::default()
        };

        apply_agent_profiles_snapshot(&mut info, None);
        assert!(info.agent_profiles.is_empty());
        assert!(!info.agent_profiles_authoritative);
        assert!(info.agent_profiles_updated_at.is_none());

        apply_agent_profiles_snapshot(
            &mut info,
            Some((
                vec![AgentProfileInfo {
                    id: "workorch".into(),
                    available: true,
                    ..Default::default()
                }],
                Some("2026-12-24T12:05:00Z".into()),
            )),
        );
        assert_eq!(info.agent_profiles.len(), 1);
        assert_eq!(info.agent_profiles[0].id, "workorch");
        assert!(info.agent_profiles_authoritative);
        assert_eq!(
            info.agent_profiles_updated_at.as_deref(),
            Some("2026-12-24T12:05:00Z")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn profile_refresh_lane_does_not_block_heartbeat_snapshot_and_timeout_returns_none() {
        let stall_snapshot = Arc::new(AtomicBool::new(false));

        struct ProfilesStubFactory(Arc<AtomicBool>);
        impl ModuleFactory for ProfilesStubFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                let mut d = ComponentDescriptor::new(ComponentRef::module("session-supervisor"));
                d.execution = ExecutionPolicy::Dynamic {
                    max_lanes: std::num::NonZeroUsize::new(4).expect("non-zero"),
                    idle_timeout: Duration::from_secs(60),
                };
                d.failure = FailurePolicy::FailFast;
                d
            }
            fn create(&self, _config: &serde_json::Value) -> FrameworkResult<Box<dyn Module>> {
                Ok(Box::new(ProfilesStubModule(self.0.clone())))
            }
        }
        struct ProfilesStubModule(Arc<AtomicBool>);
        struct ProfilesStubHandler(Arc<AtomicBool>);

        #[async_trait]
        impl SerialHandler for ProfilesStubHandler {
            async fn handle(
                &mut self,
                _ctx: &HandlerContext,
                message: MessageEnvelope,
            ) -> FrameworkResult<HandlerReply> {
                match message.topic.as_str() {
                    AGENT_PROFILES_REFRESH => {
                        let _ = message.payload::<AgentProfilesRefreshMsg>()?;
                        tokio::time::sleep(Duration::from_millis(2500)).await;
                        Ok(Arc::new(serde_json::json!({ "ok": true })))
                    }
                    AGENT_PROFILES_SNAPSHOT => {
                        if self.0.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(2300)).await;
                        }
                        Ok(Arc::new(AgentProfilesSnapshotReply {
                            profiles: vec![AgentProfileInfo {
                                id: "workorch".into(),
                                available: true,
                                ..Default::default()
                            }],
                            updated_at: Some("2026-12-24T12:10:00Z".into()),
                        }))
                    }
                    _ => Err(FrameworkError::ServiceUnavailable(
                        "unexpected topic".into(),
                    )),
                }
            }
        }
        #[async_trait]
        impl Lifecycle for ProfilesStubModule {
            async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
                Ok(())
            }
            async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
                Ok(())
            }
        }
        #[async_trait]
        impl Module for ProfilesStubModule {
            fn descriptor(&self) -> ComponentDescriptor {
                ProfilesStubFactory(self.0.clone()).descriptor()
            }
            fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
                let target = ComponentRef::module("session-supervisor");
                let stall = self.0.clone();
                Ok(Some(HandlerRegistration::Dynamic {
                    max_lanes: std::num::NonZeroUsize::new(4).expect("non-zero"),
                    idle_timeout: Duration::from_secs(60),
                    factory: Box::new(move |_lane| {
                        Ok(Box::new(ProfilesStubHandler(stall.clone())) as Box<dyn SerialHandler>)
                    }),
                    subscriptions: vec![
                        SubscriptionSpec::new(1209, target.clone(), AGENT_PROFILES_SNAPSHOT),
                        SubscriptionSpec::new(1221, target, AGENT_PROFILES_REFRESH),
                    ],
                }))
            }
        }

        let mut b = ApplicationBuilder::new("heartbeat-profiles-lane-test");
        b.register_module(ProfilesStubFactory(stall_snapshot.clone()))
            .unwrap();
        let mut sel = ComponentSelection::new();
        sel.configure(
            ComponentRef::module("session-supervisor"),
            serde_json::json!({}),
        );
        let handle = b
            .selection(sel)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        let hub = handle.event_hub().clone();

        // Case 1: Slow refresh on AGENT_PROFILES_REFRESH_LANE must NOT block snapshot on AGENT_PROFILES_SNAPSHOT_LANE.
        let refresh_handle = hub
            .request::<_, serde_json::Value>(
                AGENT_PROFILES_REFRESH,
                Destination::Component(ComponentRef::module("session-supervisor")),
                AgentProfilesRefreshMsg {
                    req: taskflow_proto::RefreshNodeProfilesRequest::default(),
                },
                MessageOptions {
                    lane_key: Some(AGENT_PROFILES_REFRESH_LANE.into()),
                    ..Default::default()
                },
            )
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let t0 = Instant::now();
        let snap = query_agent_profiles(&hub).await;
        assert!(
            t0.elapsed() < Duration::from_millis(1000),
            "snapshot must not wait on refresh lane; elapsed={:?}",
            t0.elapsed()
        );
        let (profiles, updated_at) = snap.expect("snapshot must succeed while refresh runs");
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].id, "workorch");
        assert_eq!(updated_at.as_deref(), Some("2026-12-24T12:10:00Z"));
        let _ = refresh_handle.wait(Duration::from_secs(5)).await.unwrap();

        // Case 2: If snapshot itself stalls past 2s timeout, query_agent_profiles returns None.
        stall_snapshot.store(true, Ordering::SeqCst);
        let stalled = query_agent_profiles(&hub).await;
        assert!(stalled.is_none(), "timed-out snapshot must return None");

        let _ = handle.shutdown_checked(ShutdownOptions::default()).await;
    }

    #[tokio::test]
    async fn collect_staged_artifacts_reports_only_verified_newer_versions() {
        let dir = std::env::temp_dir().join(format!("tf-hb-staged-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let payload = b"agent-binary-payload";
        let sha = taskflow_updater::sha256_bytes(payload);
        let p_old = taskflow_updater::staged_binary_path(&dir, "taskflow-agent", "0.0.1").unwrap();
        let p_cur =
            taskflow_updater::staged_binary_path(&dir, "taskflow-agent", env!("CARGO_PKG_VERSION"))
                .unwrap();
        let p_new = taskflow_updater::staged_binary_path(&dir, "taskflow-agent", "99.0.0").unwrap();
        let p_bad = taskflow_updater::staged_binary_path(&dir, "taskflow-agent", "99.1.0").unwrap();
        std::fs::create_dir_all(p_new.parent().unwrap()).unwrap();
        for p in [&p_old, &p_cur, &p_new] {
            std::fs::write(p, payload).unwrap();
            taskflow_updater::write_sha256_sidecar(p, payload.len() as u64, &sha);
        }
        std::fs::write(&p_bad, b"unverified-no-sidecar").unwrap();

        let reported = collect_staged_artifacts_for_host_info(dir.to_str().unwrap()).await;
        assert_eq!(reported.len(), 1);
        assert_eq!(reported[0].version, "99.0.0");
        assert_eq!(reported[0].sha256, sha);
        assert_eq!(reported[0].size_bytes, payload.len() as u64);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
