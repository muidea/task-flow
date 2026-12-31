use crate::{agent_transport::AgentTransport, agent_tunnel::AgentTunnelHub};
use axum::http::StatusCode;
use chrono::Utc;
use futures_util::future::join_all;
use modorch::{ServiceHandle, ServiceLease};
use serde::Deserialize;
use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap, HashSet},
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering},
    },
    time::Duration,
};
use taskflow_proto::{
    AgentUpgradeRequest, AgentUpgradeResponse, AgentUpgradeStageRequest, AgentUpgradeStageResponse,
    AgentUpgradeStageStatus, ApiErrorBody, ArtifactCacheStats, ArtifactDownloadSource,
    ArtifactEntry, BatchNodeUpdateRequest, BatchNodeUpdateResponse, BatchPrestageNodesRequest,
    BatchPrestageNodesResponse, CancelUpdateJobResponse, HostingMode, NodeAdminStatus,
    NodeHealthStatus, NodeUpdateOverview, PatchNodeRequest, PlatformArtifacts,
    PrestageNodeUpdateRequest, ReleaseManifest, RolloutStrategy, SkippedNodeUpdate, TaskFlowError,
    TaskFlowResult, TriggerControlUpdateRequest, TriggerNodeUpdateRequest, UpdateJob,
    UpdateJobMode, UpdateJobStatus, UpdateRole, UpdateRollout, UpdateRolloutStatus,
    UpdateStatusResponse, WorkerNodeView, WorkspaceStatus, compare_semver_str,
    normalize_version_str,
};
use taskflow_storage::{BusyWorkspaceSummary, TaskFlowRepo};
use taskflow_updater::{
    ArtifactCacheKey, DownloadOptions, MAX_UPDATE_BINARY_BYTES, RestartTrigger,
    SingleflightArtifactCache, build_external_http_client_async, build_streaming_http_client_async,
    compare_semver, current_platform, is_newer_version, is_valid_sha256_hex,
    proxy::{is_local_or_private_host, normalize_http_proxy_url},
    prune_old_entries_keep_latest_protected, sha256_file, stage_and_swap_binary,
    verify_cached_file_fast,
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[cfg(test)]
use taskflow_updater::sha256_bytes;

const MAX_GITHUB_METADATA_BYTES: usize = 4 * 1024 * 1024;
const MAX_LOCK_MAP_ENTRIES: usize = 32;

fn truncate_workspace_name(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        let mut s: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
        s.push('…');
        s
    }
}

fn format_busy_workspaces_detail(busy: &[BusyWorkspaceSummary]) -> String {
    const MAX_SHOWN: usize = 3;
    let shown: Vec<String> = busy
        .iter()
        .take(MAX_SHOWN)
        .map(|b| {
            let label = if b.activating {
                "初始化中"
            } else if b.pause_quiescing {
                "暂停收尾中"
            } else {
                match b.status {
                    WorkspaceStatus::Active => "执行中",
                    WorkspaceStatus::AwaitingInput => "等待输入",
                    WorkspaceStatus::Migrating => "迁移中",
                    _ => "存在运行中任务项",
                }
            };
            let name = truncate_workspace_name(&b.name, 32);
            if name.is_empty() {
                format!("{}: {label}", b.workspace_id)
            } else {
                format!("{name}({}: {label})", b.workspace_id)
            }
        })
        .collect();
    let mut joined = shown.join("、");
    if busy.len() > MAX_SHOWN {
        joined.push_str(&format!(" 等 {} 个", busy.len()));
    }
    joined
}

fn format_busy_workspaces_block_reason(
    busy: &[BusyWorkspaceSummary],
    fallback_count: i64,
) -> String {
    let count = if busy.is_empty() {
        fallback_count
    } else {
        busy.len() as i64
    };
    if busy.is_empty() {
        return format!("节点尚有 {count} 个执行中工作区，需等待空闲、暂停完成或迁移后升级");
    }
    let detail = format_busy_workspaces_detail(busy);
    if busy.iter().all(|b| b.pause_quiescing) {
        format!("节点尚有 {count} 个工作区正在暂停收尾（{detail}），请稍候完成后升级")
    } else if busy.iter().all(|b| b.activating) {
        format!("节点尚有 {count} 个工作区正在初始化（{detail}），请等待初始化完成后升级")
    } else {
        format!("节点尚有 {count} 个执行中工作区（{detail}），需等待空闲、暂停完成或迁移后升级")
    }
}

fn is_stale_manifest_download_error(err: &str) -> bool {
    err.contains("size mismatch")
        || err.contains("exceeded maximum allowed size")
        || err.contains("sha256 mismatch")
        || err.contains("returned HTTP 404")
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateCoordinatorConfig {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default = "default_github_repo")]
    pub github_repo: String,
    #[serde(default = "default_github_api_base")]
    pub github_api_base: String,
    #[serde(default = "default_check_interval_secs")]
    pub check_interval_secs: u64,
    #[serde(default)]
    pub include_prereleases: bool,
    #[serde(default = "default_cache_dir")]
    pub cache_dir: String,
    #[serde(default = "default_backup_dir")]
    pub backup_dir: String,
    #[serde(default = "default_state_dir")]
    pub state_dir: String,
    #[serde(default)]
    pub update_http_proxy: Option<String>,
    #[serde(default)]
    pub control_advertise_url: Option<String>,
    #[serde(default)]
    pub cluster_token: String,
}

fn default_enabled() -> bool {
    true
}
fn default_github_repo() -> String {
    "muidea/task-flow".to_string()
}
fn default_github_api_base() -> String {
    "https://api.github.com".to_string()
}
fn default_check_interval_secs() -> u64 {
    21600
}
fn default_cache_dir() -> String {
    "./data/updates/cache".to_string()
}
fn default_backup_dir() -> String {
    "./data/backups".to_string()
}
fn default_state_dir() -> String {
    "./data/updates".to_string()
}

impl Default for UpdateCoordinatorConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            github_repo: default_github_repo(),
            github_api_base: default_github_api_base(),
            check_interval_secs: default_check_interval_secs(),
            include_prereleases: false,
            cache_dir: default_cache_dir(),
            backup_dir: default_backup_dir(),
            state_dir: default_state_dir(),
            update_http_proxy: None,
            control_advertise_url: None,
            cluster_token: String::new(),
        }
    }
}

#[derive(Clone, Copy)]
pub enum RepoRef<'a> {
    Direct(&'a TaskFlowRepo),
    Handle(&'a ServiceHandle<TaskFlowRepo>),
}

impl<'a> From<&'a TaskFlowRepo> for RepoRef<'a> {
    fn from(r: &'a TaskFlowRepo) -> Self {
        Self::Direct(r)
    }
}

impl<'a> From<&'a ServiceHandle<TaskFlowRepo>> for RepoRef<'a> {
    fn from(h: &'a ServiceHandle<TaskFlowRepo>) -> Self {
        Self::Handle(h)
    }
}

enum BorrowedRepo<'a> {
    Direct(&'a TaskFlowRepo),
    Lease(ServiceLease<TaskFlowRepo>),
}

impl Deref for BorrowedRepo<'_> {
    type Target = TaskFlowRepo;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Direct(r) => r,
            Self::Lease(l) => l,
        }
    }
}

impl<'a> RepoRef<'a> {
    fn borrow(self) -> TaskFlowResult<BorrowedRepo<'a>> {
        match self {
            Self::Direct(r) => Ok(BorrowedRepo::Direct(r)),
            Self::Handle(h) => h
                .acquire()
                .map(BorrowedRepo::Lease)
                .map_err(|e| TaskFlowError::Internal(e.to_string())),
        }
    }
}

pub(crate) fn validate_path_segment(label: &str, raw: &str) -> TaskFlowResult<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed != raw
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains("..")
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.len() > 128
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '+'))
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid {label} path segment: {raw}"
        )));
    }
    Ok(())
}

pub(crate) fn is_valid_semver_version(raw: &str) -> bool {
    let clean = normalize_version_str(raw.trim());
    if clean.is_empty() || clean.len() > 128 {
        return false;
    }
    let (without_build, build_opt) = match clean.split_once('+') {
        Some((a, b)) => (a, Some(b)),
        None => (clean, None),
    };
    if let Some(build) = build_opt {
        if build.is_empty() {
            return false;
        }
        for part in build.split('.') {
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                return false;
            }
        }
    }
    let (core, pre_opt) = match without_build.split_once('-') {
        Some((c, p)) => (c, Some(p)),
        None => (without_build, None),
    };
    let mut nums = core.split('.');
    let Some(maj) = nums.next() else {
        return false;
    };
    let Some(min) = nums.next() else {
        return false;
    };
    let Some(pat) = nums.next() else {
        return false;
    };
    if nums.next().is_some() {
        return false;
    }
    let valid_num = |s: &str| {
        !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) && (s == "0" || !s.starts_with('0'))
    };
    if !valid_num(maj) || !valid_num(min) || !valid_num(pat) {
        return false;
    }
    if let Some(pre) = pre_opt {
        if pre.is_empty() {
            return false;
        }
        for part in pre.split('.') {
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                return false;
            }
        }
    }
    true
}

pub(crate) fn validate_version_segment(raw: &str) -> TaskFlowResult<()> {
    validate_path_segment("version", raw)?;
    if raw.eq_ignore_ascii_case("current") || is_valid_semver_version(raw) {
        return Ok(());
    }
    Err(TaskFlowError::InvalidRequest(format!(
        "invalid version segment: {raw}"
    )))
}

fn host_is_trusted_release_host(host: &str) -> bool {
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    lower == "github.com"
        || lower == "api.github.com"
        || lower == "objects.githubusercontent.com"
        || lower == "github-releases.githubusercontent.com"
        || lower == "release-assets.githubusercontent.com"
        || lower.ends_with(".githubusercontent.com")
}

fn validate_release_url(raw: &str, label: &str, github_api_base: &str) -> TaskFlowResult<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(TaskFlowError::UpdateFailed(format!(
            "release {label} URL is empty"
        )));
    }
    let parsed = reqwest::Url::parse(trimmed).map_err(|e| {
        TaskFlowError::UpdateFailed(format!("invalid release {label} URL '{trimmed}': {e}"))
    })?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(TaskFlowError::UpdateFailed(format!(
            "release {label} URL must not contain embedded credentials"
        )));
    }
    let Some(host) = parsed.host_str() else {
        return Err(TaskFlowError::UpdateFailed(format!(
            "release {label} URL missing host"
        )));
    };
    let api_parsed = reqwest::Url::parse(github_api_base.trim()).ok();
    let api_is_http = api_parsed
        .as_ref()
        .is_some_and(|u| u.scheme().eq_ignore_ascii_case("http"));
    let matches_api_host = api_parsed
        .as_ref()
        .and_then(|u| u.host_str())
        .is_some_and(|ah| ah.eq_ignore_ascii_case(host));
    let same_api_origin = matches_api_host
        && (!is_local_or_private_host(host)
            || parsed.port_or_known_default()
                == api_parsed.as_ref().and_then(|u| u.port_or_known_default()));
    let is_unit_test_mock_host =
        cfg!(test) && host.eq_ignore_ascii_case("github-dl.invalid") && api_is_http;

    match parsed.scheme() {
        "https" => {}
        "http" if api_is_http && (same_api_origin || is_unit_test_mock_host) => {}
        other => {
            return Err(TaskFlowError::UpdateFailed(format!(
                "disallowed scheme '{other}' in release {label} URL"
            )));
        }
    }

    if !same_api_origin && !is_unit_test_mock_host {
        if is_local_or_private_host(host) {
            return Err(TaskFlowError::UpdateFailed(format!(
                "refusing local/private host '{host}' in release {label} URL"
            )));
        }
        if !host_is_trusted_release_host(host) {
            return Err(TaskFlowError::UpdateFailed(format!(
                "untrusted host '{host}' in release {label} URL"
            )));
        }
    }
    Ok(())
}

fn validate_release_manifest(
    manifest: &ReleaseManifest,
    expected_repo: &str,
    expected_tag: Option<&str>,
    github_api_base: &str,
    require_non_empty_artifacts: bool,
) -> TaskFlowResult<()> {
    if manifest.repo.trim().is_empty()
        || !manifest
            .repo
            .trim()
            .eq_ignore_ascii_case(expected_repo.trim())
    {
        return Err(TaskFlowError::UpdateFailed(format!(
            "manifest repo '{}' does not match configured github_repo '{}'",
            manifest.repo, expected_repo
        )));
    }
    validate_path_segment("version", &manifest.version)?;
    if !is_valid_semver_version(&manifest.version) {
        return Err(TaskFlowError::UpdateFailed(format!(
            "manifest version '{}' is not a valid SemVer",
            manifest.version
        )));
    }
    if let Some(tag) = expected_tag
        && !tag.trim().is_empty()
        && normalize_version_str(manifest.version.trim()) != normalize_version_str(tag.trim())
    {
        return Err(TaskFlowError::UpdateFailed(format!(
            "manifest version '{}' does not match release tag '{tag}'",
            manifest.version
        )));
    }
    if !manifest.min_compatible_control_version.trim().is_empty()
        && !is_valid_semver_version(&manifest.min_compatible_control_version)
    {
        return Err(TaskFlowError::UpdateFailed(format!(
            "manifest min_compatible_control_version '{}' is not a valid SemVer",
            manifest.min_compatible_control_version
        )));
    }
    if require_non_empty_artifacts && manifest.artifacts.is_empty() {
        return Err(TaskFlowError::UpdateFailed(format!(
            "release {} manifest contains no downloadable artifacts",
            manifest.version
        )));
    }
    for (platform, pa) in &manifest.artifacts {
        validate_path_segment("platform", platform)?;
        for (role_lbl, entry_opt) in [("control", &pa.control), ("agent", &pa.agent)] {
            let Some(entry) = entry_opt else {
                continue;
            };
            validate_path_segment("filename", &entry.filename)?;
            if !is_valid_sha256_hex(&entry.sha256) {
                return Err(TaskFlowError::UpdateFailed(format!(
                    "manifest artifact {platform}/{role_lbl} has invalid sha256"
                )));
            }
            if entry.size_bytes > MAX_UPDATE_BINARY_BYTES {
                return Err(TaskFlowError::UpdateFailed(format!(
                    "manifest artifact {platform}/{role_lbl} exceeds maximum allowed size"
                )));
            }
            validate_release_url(
                &entry.url,
                &format!("artifact {platform}/{role_lbl}"),
                github_api_base,
            )?;
        }
    }
    Ok(())
}

fn resolve_agent_package_base_url(configured: Option<&str>, req_base: &str) -> String {
    if let Some(url) = configured.map(str::trim).filter(|s| !s.is_empty()) {
        return url.trim_end_matches('/').to_string();
    }
    req_base.trim().trim_end_matches('/').to_string()
}

struct NodeUpgradeSwitchoverArgs<'a> {
    node_id: &'a str,
    job_id: &'a str,
    platform: &'a str,
    manifest: &'a ReleaseManifest,
    entry: &'a ArtifactEntry,
    control_base_url: &'a str,
}

#[derive(Clone)]
struct RolloutCancelState {
    flag: Arc<AtomicBool>,
    token: CancellationToken,
}

#[derive(Clone)]
pub struct UpdateCoordinator {
    pub config: UpdateCoordinatorConfig,
    pub hosting_mode: HostingMode,
    pub service_name: Option<String>,
    pub restart_trigger: Arc<RestartTrigger>,
    tunnel_hub: Arc<OnceLock<ServiceHandle<AgentTunnelHub>>>,
    target_locks: Arc<AsyncMutex<HashMap<String, Arc<AsyncMutex<()>>>>>,
    manifest_fetch_locks: Arc<AsyncMutex<HashMap<String, Arc<AsyncMutex<()>>>>>,
    artifact_cache: SingleflightArtifactCache,
    rollout_create_lock: Arc<AsyncMutex<()>>,
    rollout_cancels: Arc<std::sync::Mutex<HashMap<String, RolloutCancelState>>>,
    job_cancels: Arc<AsyncMutex<HashMap<String, CancellationToken>>>,
    shutdown_cancel: CancellationToken,
    bg_tasks: Arc<AsyncMutex<Vec<JoinHandle<()>>>>,
    #[cfg(test)]
    test_tunnel_hub: Arc<OnceLock<Arc<AgentTunnelHub>>>,
}

impl UpdateCoordinator {
    pub fn new(
        config: UpdateCoordinatorConfig,
        hosting_mode: HostingMode,
        service_name: Option<String>,
        restart_trigger: Arc<RestartTrigger>,
    ) -> Result<Self, String> {
        if let Some(proxy_raw) = config
            .update_http_proxy
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let proxy_url = normalize_http_proxy_url(proxy_raw)
                .ok_or_else(|| format!("invalid update_http_proxy {proxy_raw}"))?;
            reqwest::Proxy::all(&proxy_url)
                .map_err(|e| format!("invalid update_http_proxy {proxy_raw}: {e}"))?;
        }

        Ok(Self {
            config,
            hosting_mode,
            service_name,
            restart_trigger,
            tunnel_hub: Arc::new(OnceLock::new()),
            target_locks: Arc::new(AsyncMutex::new(HashMap::new())),
            manifest_fetch_locks: Arc::new(AsyncMutex::new(HashMap::new())),
            artifact_cache: SingleflightArtifactCache::new(),
            rollout_create_lock: Arc::new(AsyncMutex::new(())),
            rollout_cancels: Arc::new(std::sync::Mutex::new(HashMap::new())),
            job_cancels: Arc::new(AsyncMutex::new(HashMap::new())),
            shutdown_cancel: CancellationToken::new(),
            bg_tasks: Arc::new(AsyncMutex::new(Vec::new())),
            #[cfg(test)]
            test_tunnel_hub: Arc::new(OnceLock::new()),
        })
    }

    pub fn shutdown_cancelled(&self) -> tokio_util::sync::WaitForCancellationFuture<'_> {
        self.shutdown_cancel.cancelled()
    }

    pub async fn begin_shutdown(&self) {
        self.shutdown_cancel.cancel();
        self.artifact_cache.cancel_all();
        let rollouts: Vec<RolloutCancelState> = {
            let guard = self
                .rollout_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.values().cloned().collect()
        };
        for st in rollouts {
            st.flag.store(true, AtomicOrdering::Release);
            st.token.cancel();
        }
        let job_tokens: Vec<CancellationToken> = {
            let guard = self.job_cancels.lock().await;
            guard.values().cloned().collect()
        };
        for tok in job_tokens {
            tok.cancel();
        }
    }

    pub async fn quiesce(&self) {
        self.begin_shutdown().await;
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.bg_tasks.lock().await;
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.await;
        }
    }

    pub fn active_rollout_ids(&self) -> HashSet<String> {
        self.rollout_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    async fn register_job_cancel(&self, job_id: &str) -> CancellationToken {
        let tok = self.shutdown_cancel.child_token();
        let mut guard = self.job_cancels.lock().await;
        if guard.len() >= MAX_LOCK_MAP_ENTRIES {
            guard.retain(|_, v| !v.is_cancelled());
        }
        guard.insert(job_id.to_string(), tok.clone());
        tok
    }

    async fn unregister_job_cancel(&self, job_id: &str) {
        self.job_cancels.lock().await.remove(job_id);
    }

    pub fn attach_tunnel(&self, hub: ServiceHandle<AgentTunnelHub>) {
        let _ = self.tunnel_hub.set(hub);
    }

    #[cfg(test)]
    pub(crate) fn attach_test_hub(&self, hub: Arc<AgentTunnelHub>) {
        let _ = self.test_tunnel_hub.set(hub);
    }

    fn transport(&self) -> AgentTransport {
        #[cfg(test)]
        if let Some(hub) = self.test_tunnel_hub.get() {
            return AgentTransport::for_test_hub(hub.clone(), self.config.cluster_token.clone());
        }
        if let Some(hub) = self.tunnel_hub.get() {
            return AgentTransport::new(hub.clone(), self.config.cluster_token.clone());
        }
        AgentTransport::disconnected(self.config.cluster_token.clone())
    }

    async fn acquire_lock_in_map(
        map: &AsyncMutex<HashMap<String, Arc<AsyncMutex<()>>>>,
        key: &str,
    ) -> OwnedMutexGuard<()> {
        let lock = {
            let mut guard = map.lock().await;
            if guard.len() >= MAX_LOCK_MAP_ENTRIES {
                guard.retain(|k, v| k == key || Arc::strong_count(v) > 1);
            }
            guard
                .entry(key.to_string())
                .or_insert_with(|| Arc::new(AsyncMutex::new(())))
                .clone()
        };
        lock.lock_owned().await
    }

    async fn acquire_target_lock(&self, role: UpdateRole, target_id: &str) -> OwnedMutexGuard<()> {
        let key = format!("{}:{}", role.as_str(), target_id);
        Self::acquire_lock_in_map(&self.target_locks, &key).await
    }

    async fn acquire_manifest_lock(
        &self,
        target_version: Option<&str>,
        allow_prerelease: bool,
    ) -> OwnedMutexGuard<()> {
        let key = format!(
            "{}:{}",
            target_version
                .map(normalize_version_str)
                .unwrap_or("__latest__"),
            allow_prerelease
        );
        Self::acquire_lock_in_map(&self.manifest_fetch_locks, &key).await
    }

    async fn ext_http_for(&self, target_url: &str) -> TaskFlowResult<reqwest::Client> {
        build_external_http_client_async(
            self.config.update_http_proxy.clone(),
            target_url.to_string(),
            concat!("TaskFlow-Control/", env!("CARGO_PKG_VERSION")),
            Duration::from_secs(30),
        )
        .await
        .map_err(TaskFlowError::UpdateFailed)
    }

    async fn read_bounded_response_bytes(
        mut resp: reqwest::Response,
        max_bytes: usize,
        context: &str,
    ) -> TaskFlowResult<Vec<u8>> {
        if let Some(len) = resp.content_length()
            && len > max_bytes as u64
        {
            return Err(TaskFlowError::UpdateFailed(format!(
                "{context} response size {len} exceeds limit {max_bytes} bytes"
            )));
        }
        let mut buf = Vec::with_capacity(
            resp.content_length()
                .map(|n| (n as usize).min(max_bytes))
                .unwrap_or(0),
        );
        while let Some(chunk) = resp.chunk().await.map_err(|e| {
            TaskFlowError::UpdateFailed(format!("{context} stream read failed: {e}"))
        })? {
            if buf.len().saturating_add(chunk.len()) > max_bytes {
                return Err(TaskFlowError::UpdateFailed(format!(
                    "{context} response exceeded limit {max_bytes} bytes"
                )));
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(buf)
    }

    async fn fetch_github_with_retry(
        &self,
        url: &str,
        context: &str,
    ) -> TaskFlowResult<reqwest::Response> {
        let max_attempts = 3u32;
        for attempt in 1..=max_attempts {
            if self.shutdown_cancel.is_cancelled() {
                return Err(TaskFlowError::Conflict(format!(
                    "{context} aborted due to control shutdown"
                )));
            }
            let ext_http = self.ext_http_for(url).await?;
            let send_fut = self.apply_github_auth(ext_http.get(url), url).send();
            let send_res = tokio::select! {
                _ = self.shutdown_cancel.cancelled() => {
                    return Err(TaskFlowError::Conflict(format!(
                        "{context} aborted due to control shutdown"
                    )));
                }
                res = send_fut => res,
            };
            match send_res {
                Ok(resp) => {
                    let status = resp.status();
                    let retry_after = resp
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .map(|s| Duration::from_secs(s.clamp(1, 10)));
                    let should_retry = status == reqwest::StatusCode::TOO_MANY_REQUESTS
                        || status == reqwest::StatusCode::REQUEST_TIMEOUT
                        || status.is_server_error()
                        || (status == reqwest::StatusCode::FORBIDDEN && retry_after.is_some());
                    if should_retry && attempt < max_attempts {
                        let delay = retry_after.unwrap_or_else(|| {
                            Duration::from_millis(if attempt == 1 { 500 } else { 1500 })
                        });
                        tokio::select! {
                            _ = self.shutdown_cancel.cancelled() => {
                                return Err(TaskFlowError::Conflict(format!(
                                    "{context} aborted due to control shutdown"
                                )));
                            }
                            _ = tokio::time::sleep(delay) => {}
                        }
                        continue;
                    }
                    if status == reqwest::StatusCode::FORBIDDEN {
                        let remaining = resp
                            .headers()
                            .get("x-ratelimit-remaining")
                            .and_then(|v| v.to_str().ok())
                            .map(str::trim)
                            .unwrap_or("");
                        let reset = resp
                            .headers()
                            .get("x-ratelimit-reset")
                            .and_then(|v| v.to_str().ok())
                            .map(str::trim)
                            .unwrap_or("");
                        if remaining == "0" || !reset.is_empty() {
                            return Err(TaskFlowError::UpdateFailed(format!(
                                "{context} returned HTTP 403 (rate limit remaining={remaining}, reset={reset})"
                            )));
                        }
                    }
                    return Ok(resp);
                }
                Err(err) => {
                    if attempt < max_attempts && !err.is_builder() {
                        let delay = Duration::from_millis(if attempt == 1 { 500 } else { 1500 });
                        tokio::select! {
                            _ = self.shutdown_cancel.cancelled() => {
                                return Err(TaskFlowError::Conflict(format!(
                                    "{context} aborted due to control shutdown"
                                )));
                            }
                            _ = tokio::time::sleep(delay) => {}
                        }
                        continue;
                    }
                    return Err(TaskFlowError::UpdateFailed(format!(
                        "{context} failed: {err}"
                    )));
                }
            }
        }
        Err(TaskFlowError::UpdateFailed(format!(
            "{context} failed after {max_attempts} attempts"
        )))
    }

    fn effective_include_prereleases(&self, override_opt: Option<bool>) -> bool {
        override_opt
            .unwrap_or(self.config.include_prereleases || env!("CARGO_PKG_VERSION").contains('-'))
    }

    fn is_github_api_target(&self, url: &str) -> bool {
        let Ok(target) = reqwest::Url::parse(url.trim()) else {
            return false;
        };
        let Some(target_host) = target.host_str() else {
            return false;
        };
        if let Ok(api_base) = reqwest::Url::parse(self.config.github_api_base.trim())
            && let Some(api_host) = api_base.host_str()
            && target_host.eq_ignore_ascii_case(api_host)
        {
            return true;
        }
        target_host.eq_ignore_ascii_case("api.github.com")
    }

    fn apply_github_auth(
        &self,
        req: reqwest::RequestBuilder,
        target_url: &str,
    ) -> reqwest::RequestBuilder {
        if !self.is_github_api_target(target_url) {
            return req;
        }
        let req = req
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28");
        if let Ok(tok) = std::env::var("TASKFLOW_GITHUB_TOKEN") {
            let t = tok.trim();
            if !t.is_empty() {
                return req.bearer_auth(t);
            }
        }
        req
    }

    pub async fn check_latest_release_with_handle(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        include_prereleases: Option<bool>,
    ) -> TaskFlowResult<ReleaseManifest> {
        self.check_latest_release_ref(RepoRef::Handle(repo_handle), include_prereleases)
            .await
    }

    pub async fn check_latest_release(
        &self,
        repo: &TaskFlowRepo,
        include_prereleases: Option<bool>,
    ) -> TaskFlowResult<ReleaseManifest> {
        self.check_latest_release_ref(RepoRef::Direct(repo), include_prereleases)
            .await
    }

    async fn check_latest_release_ref(
        &self,
        repo: RepoRef<'_>,
        include_prereleases: Option<bool>,
    ) -> TaskFlowResult<ReleaseManifest> {
        let pre = self.effective_include_prereleases(include_prereleases);
        let api_base = self.config.github_api_base.trim_end_matches('/');
        let gh_url = if pre {
            format!(
                "{api_base}/repos/{}/releases?per_page=30",
                self.config.github_repo
            )
        } else {
            format!(
                "{api_base}/repos/{}/releases/latest",
                self.config.github_repo
            )
        };

        let resp = self
            .fetch_github_with_retry(&gh_url, "github releases query")
            .await?;
        if !resp.status().is_success() {
            return Err(TaskFlowError::UpdateFailed(format!(
                "github releases returned HTTP {}",
                resp.status()
            )));
        }

        let raw_bytes =
            Self::read_bounded_response_bytes(resp, MAX_GITHUB_METADATA_BYTES, "github releases")
                .await?;
        let body: serde_json::Value = serde_json::from_slice(&raw_bytes).map_err(|e| {
            TaskFlowError::UpdateFailed(format!("parse github release JSON failed: {e}"))
        })?;
        let release_obj = if pre {
            body.as_array()
                .and_then(|arr| select_latest_github_release(arr))
                .cloned()
                .ok_or_else(|| {
                    TaskFlowError::NotFound("no releases found on GitHub repository".into())
                })?
        } else {
            body
        };

        let manifest = self
            .parse_github_release_into_manifest(&release_obj)
            .await?;
        repo.borrow()?.save_release_cache(&manifest).await?;
        Ok(manifest)
    }

    async fn parse_github_release_into_manifest(
        &self,
        rel: &serde_json::Value,
    ) -> TaskFlowResult<ReleaseManifest> {
        let assets = rel
            .get("assets")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let expected_tag = rel.get("tag_name").and_then(|v| v.as_str());

        // 1. Prefer standardized `release-manifest.json` asset if published.
        if let Some(manifest_asset) = assets
            .iter()
            .find(|a| a.get("name").and_then(|n| n.as_str()) == Some("release-manifest.json"))
            && let Some(dl_url) = manifest_asset
                .get("browser_download_url")
                .and_then(|u| u.as_str())
        {
            validate_release_url(
                dl_url,
                "release-manifest.json",
                &self.config.github_api_base,
            )?;
            let resp = self
                .fetch_github_with_retry(dl_url, "download release-manifest.json")
                .await?;
            if resp.status().is_success() {
                let raw = Self::read_bounded_response_bytes(
                    resp,
                    MAX_GITHUB_METADATA_BYTES,
                    "release-manifest.json",
                )
                .await?;
                let mut parsed: ReleaseManifest = serde_json::from_slice(&raw).map_err(|e| {
                    TaskFlowError::UpdateFailed(format!("parse release-manifest.json failed: {e}"))
                })?;
                parsed.version = normalize_version_str(parsed.version.trim()).to_string();
                for pa in parsed.artifacts.values_mut() {
                    if let Some(c) = pa.control.as_mut() {
                        c.sha256 = c.sha256.trim().to_ascii_lowercase();
                    }
                    if let Some(a) = pa.agent.as_mut() {
                        a.sha256 = a.sha256.trim().to_ascii_lowercase();
                    }
                }
                validate_release_manifest(
                    &parsed,
                    &self.config.github_repo,
                    expected_tag,
                    &self.config.github_api_base,
                    true,
                )?;
                return Ok(parsed);
            }
            if resp.status() != reqwest::StatusCode::NOT_FOUND {
                return Err(TaskFlowError::UpdateFailed(format!(
                    "download release-manifest.json returned HTTP {}",
                    resp.status()
                )));
            }
        }

        // 2. Fallback: synthesize manifest from standalone binary assets + SHA256SUMS.
        let tag = rel
            .get("tag_name")
            .and_then(|v| v.as_str())
            .unwrap_or("v0.0.0")
            .to_string();
        let version = normalize_version_str(&tag).to_string();
        let prerelease = rel
            .get("prerelease")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let published_at = rel
            .get("published_at")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let notes_url = rel
            .get("html_url")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let notes_summary = rel
            .get("body")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let mut sha_map: BTreeMap<String, String> = BTreeMap::new();
        if let Some(sums_asset) = assets
            .iter()
            .find(|a| a.get("name").and_then(|n| n.as_str()) == Some("SHA256SUMS"))
            && let Some(sums_url) = sums_asset
                .get("browser_download_url")
                .and_then(|u| u.as_str())
        {
            validate_release_url(sums_url, "SHA256SUMS", &self.config.github_api_base)?;
            let resp = self
                .fetch_github_with_retry(sums_url, "download SHA256SUMS")
                .await?;
            if !resp.status().is_success() {
                return Err(TaskFlowError::UpdateFailed(format!(
                    "download SHA256SUMS returned HTTP {}",
                    resp.status()
                )));
            }
            let raw =
                Self::read_bounded_response_bytes(resp, MAX_GITHUB_METADATA_BYTES, "SHA256SUMS")
                    .await?;
            let txt = String::from_utf8(raw).map_err(|e| {
                TaskFlowError::UpdateFailed(format!("SHA256SUMS invalid UTF-8: {e}"))
            })?;
            for line in txt.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let mut parts = trimmed.split_whitespace();
                let (Some(hash), Some(name), None) = (parts.next(), parts.next(), parts.next())
                else {
                    return Err(TaskFlowError::UpdateFailed(format!(
                        "malformed line in SHA256SUMS: {trimmed}"
                    )));
                };
                if !is_valid_sha256_hex(hash) {
                    return Err(TaskFlowError::UpdateFailed(format!(
                        "invalid sha256 in SHA256SUMS for {name}"
                    )));
                }
                let clean_name = name.trim_start_matches('*');
                validate_path_segment("SHA256SUMS filename", clean_name)?;
                sha_map.insert(clean_name.to_string(), hash.to_ascii_lowercase());
            }
        }

        let mut artifacts: BTreeMap<String, PlatformArtifacts> = BTreeMap::new();
        let pairs = [
            (
                "linux-x86_64",
                "taskflow-control-linux-x86_64",
                "taskflow-agent-linux-x86_64",
            ),
            (
                "windows-x86_64",
                "taskflow-control-windows-x86_64.exe",
                "taskflow-agent-windows-x86_64.exe",
            ),
        ];
        for (platform, ctrl_name, agent_name) in pairs {
            let find_entry = |fname: &str| -> TaskFlowResult<Option<ArtifactEntry>> {
                let Some(asset) = assets
                    .iter()
                    .find(|a| a.get("name").and_then(|n| n.as_str()) == Some(fname))
                else {
                    return Ok(None);
                };
                let Some(url) = asset.get("browser_download_url").and_then(|u| u.as_str()) else {
                    return Ok(None);
                };
                validate_release_url(url, fname, &self.config.github_api_base)?;
                let size_bytes = asset.get("size").and_then(|s| s.as_u64()).unwrap_or(0);
                let sha256 = sha_map.get(fname).cloned().unwrap_or_default();
                if !is_valid_sha256_hex(&sha256) {
                    return Err(TaskFlowError::UpdateFailed(format!(
                        "release {version} asset {fname} missing required SHA256SUMS entry; refusing to cache incomplete manifest"
                    )));
                }
                Ok(Some(ArtifactEntry {
                    filename: fname.to_string(),
                    url: url.to_string(),
                    sha256,
                    size_bytes,
                }))
            };

            let control = find_entry(ctrl_name)?;
            let agent = find_entry(agent_name)?;
            if control.is_some() || agent.is_some() {
                artifacts.insert(platform.to_string(), PlatformArtifacts { control, agent });
            }
        }

        let manifest = ReleaseManifest {
            schema_version: "1.0".to_string(),
            repo: self.config.github_repo.clone(),
            tag,
            version: version.clone(),
            prerelease,
            published_at,
            notes_url,
            notes_summary,
            min_compatible_control_version: version,
            artifacts,
        };
        validate_release_manifest(
            &manifest,
            &self.config.github_repo,
            expected_tag,
            &self.config.github_api_base,
            true,
        )?;
        Ok(manifest)
    }

    pub async fn get_status_with_handle(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
    ) -> TaskFlowResult<UpdateStatusResponse> {
        self.get_status_ref(RepoRef::Handle(repo_handle)).await
    }

    pub async fn get_status(&self, repo: &TaskFlowRepo) -> TaskFlowResult<UpdateStatusResponse> {
        self.get_status_ref(RepoRef::Direct(repo)).await
    }

    async fn get_status_ref(&self, repo: RepoRef<'_>) -> TaskFlowResult<UpdateStatusResponse> {
        let control_version = normalize_version_str(env!("CARGO_PKG_VERSION")).to_string();
        let control_platform = current_platform();
        let include_prereleases = self.effective_include_prereleases(None);

        let (
            cached,
            control_active_migrations,
            active_jobs_all,
            terminal_jobs,
            active_rollout,
            recent_rollouts,
            node_views,
            recent_jobs,
        ) = {
            let r = repo.borrow()?;
            let cached = r
                .get_latest_release_cache_filtered(include_prereleases)
                .await?;
            let control_active_migrations = r.count_active_migrations().await?;
            let active_jobs_all = r.list_active_update_jobs().await?;
            let terminal_jobs = r.list_latest_terminal_agent_jobs().await?;
            let active_rollout = r.get_active_update_rollout().await?;
            let recent_rollouts = r.list_update_rollouts(10).await?;
            let node_views = r.list_nodes().await?;
            let recent_jobs = r.list_update_jobs(50).await?;
            (
                cached,
                control_active_migrations,
                active_jobs_all,
                terminal_jobs,
                active_rollout,
                recent_rollouts,
                node_views,
                recent_jobs,
            )
        };

        let (latest_release, last_checked_at) = match cached {
            Some((m, ts)) => (Some(m), Some(ts)),
            None => (None, None),
        };

        let is_valid_artifact_entry = |a: &ArtifactEntry| {
            is_valid_sha256_hex(&a.sha256)
                && !a.url.trim().is_empty()
                && validate_path_segment("filename", &a.filename).is_ok()
        };

        let control_update_available = latest_release
            .as_ref()
            .is_some_and(|m| is_newer_version(&control_version, &m.version));
        let control_artifact_available = latest_release.as_ref().is_some_and(|m| {
            m.artifacts
                .get(&control_platform)
                .and_then(|p| p.control.as_ref())
                .is_some_and(is_valid_artifact_entry)
        });
        let min_compatible_control_satisfied = latest_release.as_ref().is_none_or(|m| {
            m.min_compatible_control_version.trim().is_empty()
                || compare_semver_str(&control_version, &m.min_compatible_control_version)
                    != Ordering::Less
        });

        let mut active_job_map: HashMap<(&'static str, String), UpdateJob> =
            HashMap::with_capacity(active_jobs_all.len());
        for job in active_jobs_all {
            active_job_map.insert((job.role.as_str(), job.target_id.clone()), job);
        }
        let control_active_job = active_job_map
            .get(&(UpdateRole::Control.as_str(), "control".to_string()))
            .cloned();
        let control_block_reason = if control_active_job.is_some() {
            Some("控制面升级任务正在进行中".to_string())
        } else if control_active_migrations > 0 {
            Some(format!(
                "仍有 {control_active_migrations} 个进行中的迁移工单，请稍后升级"
            ))
        } else if control_update_available
            && latest_release
                .as_ref()
                .is_some_and(|m| !m.artifacts.is_empty())
            && !control_artifact_available
        {
            Some(format!(
                "发布清单缺少或损坏 {control_platform} 平台 Control 安装包"
            ))
        } else {
            None
        };

        let mut cached_platforms = Vec::new();
        let mut cached_platforms_set = HashSet::new();
        if let Some(ref rel) = latest_release {
            let mut candidates = Vec::new();
            for (plat, pa) in &rel.artifacts {
                if let Some(entry) = pa.agent.as_ref().filter(|a| is_valid_artifact_entry(a))
                    && let Ok((norm_entry, dest)) =
                        self.extract_artifact_dest(rel, plat, UpdateRole::Agent)
                {
                    candidates.push((plat.clone(), dest, norm_entry.sha256, entry.size_bytes));
                }
            }
            if !candidates.is_empty() {
                let found = tokio::task::spawn_blocking(move || {
                    let mut ok_plats = Vec::new();
                    for (plat, dest, sha, exp_sz) in candidates {
                        if !dest.is_file() {
                            continue;
                        }
                        if exp_sz > 0
                            && std::fs::metadata(&dest).map(|m| m.len()).unwrap_or(0) != exp_sz
                        {
                            continue;
                        }
                        if verify_cached_file_fast(&dest, &sha).unwrap_or(false) {
                            ok_plats.push(plat);
                        }
                    }
                    ok_plats.sort();
                    ok_plats
                })
                .await
                .unwrap_or_default();
                for p in &found {
                    cached_platforms_set.insert(p.clone());
                }
                cached_platforms = found;
            }
        }
        let cache_snap = self.artifact_cache.snapshot();
        let artifact_cache_stats = ArtifactCacheStats {
            external_downloads: cache_snap.external_downloads,
            cache_hits: cache_snap.cache_hits,
            coalesced_waits: cache_snap.coalesced_waits,
            cached_platforms,
        };

        let transport = self.transport();
        let mut nodes = Vec::with_capacity(node_views.len());
        for view in node_views {
            let n = &view.node;
            let hi = &n.host_info;
            let platform = if !hi.os_family.is_empty() && !hi.arch.is_empty() {
                format!("{}-{}", hi.os_family, hi.arch)
            } else {
                String::new()
            };
            let current_ver = normalize_version_str(hi.agent_version.trim()).to_string();
            let update_available = latest_release.as_ref().is_some_and(|m| {
                !current_ver.is_empty() && is_newer_version(&current_ver, &m.version)
            });
            let active_job = active_job_map
                .get(&(UpdateRole::Agent.as_str(), n.node_id.clone()))
                .cloned();
            let last_terminal_job = terminal_jobs.get(&n.node_id).cloned();

            let artifact_entry = latest_release
                .as_ref()
                .and_then(|m| m.artifacts.get(&platform))
                .and_then(|p| p.agent.as_ref())
                .filter(|a| is_valid_artifact_entry(a));
            let artifact_available = artifact_entry.is_some();
            let artifact_size_bytes = artifact_entry.map(|a| a.size_bytes).filter(|&s| s > 0);
            let manifest_has_artifacts = latest_release
                .as_ref()
                .is_some_and(|m| !m.artifacts.is_empty());
            let artifact_cached_on_control =
                artifact_entry.is_some() && cached_platforms_set.contains(&platform);
            let matched_staged =
                latest_release
                    .as_ref()
                    .zip(artifact_entry)
                    .and_then(|(rel, entry)| {
                        let target_norm = normalize_version_str(&rel.version);
                        let entry_sha = entry.sha256.trim().to_ascii_lowercase();
                        hi.staged_artifacts.iter().find(|s| {
                            normalize_version_str(&s.version) == target_norm
                                && s.sha256.trim().eq_ignore_ascii_case(&entry_sha)
                        })
                    });
            let prestaged_for_target = matched_staged.is_some();
            let (prestaged_version, prestaged_sha256) = match matched_staged {
                Some(s) => (
                    Some(normalize_version_str(&s.version).to_string()),
                    Some(s.sha256.trim().to_ascii_lowercase()),
                ),
                None => hi
                    .staged_artifacts
                    .first()
                    .map(|s| {
                        (
                            Some(normalize_version_str(&s.version).to_string()),
                            Some(s.sha256.trim().to_ascii_lowercase()),
                        )
                    })
                    .unwrap_or((None, None)),
            };
            let is_sim = taskflow_proto::is_sim_endpoint(&n.endpoint);
            let tunnel_connected = if is_sim {
                false
            } else {
                transport.is_tunnel_connected(&n.node_id).await
            };

            let mut can_upgrade = update_available && active_job.is_none();
            let mut block_reason = None;
            if active_job.is_some() {
                can_upgrade = false;
                block_reason = Some("升级正在执行中".to_string());
            } else if is_sim {
                can_upgrade = false;
                block_reason = Some("模拟节点不支持在线升级".to_string());
            } else if !tunnel_connected {
                can_upgrade = false;
                block_reason = Some("反向隧道未连接，暂无法下发升级指令".to_string());
            } else if view.busy_workspace_count > 0 {
                can_upgrade = false;
                let busy_ws = repo
                    .borrow()?
                    .list_busy_workspaces_for_node(&n.node_id)
                    .await
                    .unwrap_or_default();
                block_reason = Some(format_busy_workspaces_block_reason(
                    &busy_ws,
                    view.busy_workspace_count,
                ));
            } else if view.hosted_workspace_count > 0 && !hi.supports_idle_inplace_upgrade {
                can_upgrade = false;
                block_reason = Some(format!(
                    "旧版 Agent 尚托管 {} 个工作区，首次升级需先排空或迁移完成后升级",
                    view.hosted_workspace_count
                ));
            } else if view.reserved_slots > 0 {
                can_upgrade = false;
                block_reason = Some("节点正在接收迁移工作区，请稍后再试".to_string());
            } else if n.health_status != NodeHealthStatus::Healthy {
                can_upgrade = false;
                block_reason = Some(format!("节点健康状态为 {:?}", n.health_status));
            } else if platform.is_empty() || current_ver.is_empty() {
                can_upgrade = false;
                block_reason = Some("等待节点上报 HostInfo 平台与版本信息".to_string());
            } else if update_available && !min_compatible_control_satisfied {
                can_upgrade = false;
                let min_v = latest_release
                    .as_ref()
                    .map(|m| m.min_compatible_control_version.as_str())
                    .unwrap_or("0.0.0");
                block_reason = Some(format!("请先升级控制面至 v{min_v} 或以上版本"));
            } else if update_available && manifest_has_artifacts && !artifact_available {
                can_upgrade = false;
                block_reason = Some(format!("发布清单缺少或损坏 {platform} 平台 Agent 安装包"));
            }

            let mut can_prestage = false;
            let mut prestage_block_reason = None;
            if update_available && !prestaged_for_target && active_job.is_none() {
                if is_sim {
                    prestage_block_reason = Some("模拟节点不支持预下载安装包".to_string());
                } else if !tunnel_connected {
                    prestage_block_reason = Some("反向隧道未连接，暂无法预下载安装包".to_string());
                } else if n.health_status != NodeHealthStatus::Healthy {
                    prestage_block_reason = Some(format!("节点健康状态为 {:?}", n.health_status));
                } else if platform.is_empty() || current_ver.is_empty() {
                    prestage_block_reason =
                        Some("等待节点上报 HostInfo 平台与版本信息".to_string());
                } else if !hi.supports_upgrade_prestage {
                    prestage_block_reason =
                        Some("旧版 Agent 不支持后台预下载，请空闲后直接升级".to_string());
                } else if manifest_has_artifacts && !artifact_available {
                    prestage_block_reason =
                        Some(format!("发布清单缺少或损坏 {platform} 平台 Agent 安装包"));
                } else {
                    can_prestage = true;
                }
            }

            nodes.push(NodeUpdateOverview {
                node_id: n.node_id.clone(),
                name: n.name.clone(),
                platform,
                hosting_mode: if hi.hosting_mode.is_empty() {
                    "manual".to_string()
                } else {
                    hi.hosting_mode.clone()
                },
                current_version: current_ver,
                update_available,
                hosted_task_count: view.hosted_workspace_count,
                busy_task_count: view.busy_workspace_count,
                admin_status: n.admin_status.as_str().to_string(),
                health_status: n.health_status.as_str().to_string(),
                can_upgrade,
                block_reason,
                active_job,
                artifact_available,
                artifact_size_bytes,
                supports_upgrade_prestage: hi.supports_upgrade_prestage,
                last_terminal_job,
                can_prestage,
                prestage_block_reason,
                prestaged_version,
                prestaged_sha256,
                prestaged_for_target,
                artifact_cached_on_control,
            });
        }

        Ok(UpdateStatusResponse {
            control_version,
            control_platform,
            control_hosting_mode: self.hosting_mode,
            control_update_available,
            control_active_migrations,
            control_active_job,
            github_repo: self.config.github_repo.clone(),
            latest_release,
            last_checked_at,
            nodes,
            recent_jobs,
            control_artifact_available,
            control_block_reason,
            active_rollout,
            recent_rollouts,
            min_compatible_control_satisfied,
            artifact_cache_stats,
        })
    }

    async fn resolve_manifest_with_source_ref(
        &self,
        repo: RepoRef<'_>,
        target_version: Option<&str>,
        allow_prerelease: bool,
    ) -> TaskFlowResult<(ReleaseManifest, bool)> {
        if let Some(ver) = target_version {
            validate_version_segment(ver)?;
            let clean = normalize_version_str(ver);
            if let Some(cached) = repo.borrow()?.get_release_cache(clean).await? {
                validate_release_manifest(
                    &cached,
                    &self.config.github_repo,
                    Some(clean),
                    &self.config.github_api_base,
                    false,
                )?;
                return Ok((cached, true));
            }
            let _mf_guard = self
                .acquire_manifest_lock(Some(clean), allow_prerelease)
                .await;
            if let Some(cached) = repo.borrow()?.get_release_cache(clean).await? {
                validate_release_manifest(
                    &cached,
                    &self.config.github_repo,
                    Some(clean),
                    &self.config.github_api_base,
                    false,
                )?;
                return Ok((cached, true));
            }
            if let Ok(fetched) = self
                .check_latest_release_ref(repo, Some(allow_prerelease))
                .await
                && normalize_version_str(&fetched.version) == clean
            {
                return Ok((fetched, false));
            }
            let by_tag = self.fetch_release_by_tag_ref(repo, clean).await?;
            return Ok((by_tag, false));
        }
        if let Some((cached, _)) = repo
            .borrow()?
            .get_latest_release_cache_filtered(allow_prerelease)
            .await?
        {
            validate_release_manifest(
                &cached,
                &self.config.github_repo,
                None,
                &self.config.github_api_base,
                false,
            )?;
            return Ok((cached, true));
        }
        let _mf_guard = self.acquire_manifest_lock(None, allow_prerelease).await;
        if let Some((cached, _)) = repo
            .borrow()?
            .get_latest_release_cache_filtered(allow_prerelease)
            .await?
        {
            validate_release_manifest(
                &cached,
                &self.config.github_repo,
                None,
                &self.config.github_api_base,
                false,
            )?;
            return Ok((cached, true));
        }
        let fetched = self
            .check_latest_release_ref(repo, Some(allow_prerelease))
            .await?;
        Ok((fetched, false))
    }

    async fn fetch_release_by_tag_ref(
        &self,
        repo: RepoRef<'_>,
        clean_version: &str,
    ) -> TaskFlowResult<ReleaseManifest> {
        validate_version_segment(clean_version)?;
        let api_base = self.config.github_api_base.trim_end_matches('/');
        let tag_candidates = [format!("v{clean_version}"), clean_version.to_string()];
        let mut last_status = None;
        for tag in tag_candidates {
            let gh_url = format!(
                "{api_base}/repos/{}/releases/tags/{tag}",
                self.config.github_repo
            );
            let resp = self
                .fetch_github_with_retry(&gh_url, &format!("github release tag '{tag}' query"))
                .await?;
            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                last_status = Some(resp.status());
                continue;
            }
            if !resp.status().is_success() {
                return Err(TaskFlowError::UpdateFailed(format!(
                    "github release tag '{tag}' returned HTTP {}",
                    resp.status()
                )));
            }
            let raw_bytes = Self::read_bounded_response_bytes(
                resp,
                MAX_GITHUB_METADATA_BYTES,
                &format!("github release tag '{tag}'"),
            )
            .await?;
            let release_obj: serde_json::Value =
                serde_json::from_slice(&raw_bytes).map_err(|e| {
                    TaskFlowError::UpdateFailed(format!(
                        "parse github tag release JSON failed: {e}"
                    ))
                })?;
            let manifest = self
                .parse_github_release_into_manifest(&release_obj)
                .await?;
            repo.borrow()?.save_release_cache(&manifest).await?;
            return Ok(manifest);
        }
        if let Some(status) = last_status {
            return Err(TaskFlowError::NotFound(format!(
                "github release for version {clean_version} returned HTTP {status}"
            )));
        }
        Err(TaskFlowError::NotFound(format!(
            "release version {clean_version} not found"
        )))
    }

    async fn refresh_manifest_from_github_ref(
        &self,
        repo: RepoRef<'_>,
        target_version: Option<&str>,
        allow_prerelease: bool,
    ) -> TaskFlowResult<ReleaseManifest> {
        let latest_res = self
            .check_latest_release_ref(repo, Some(allow_prerelease))
            .await;
        let Some(ver) = target_version else {
            return latest_res;
        };
        let clean = normalize_version_str(ver);
        if let Ok(ref fetched) = latest_res
            && normalize_version_str(&fetched.version) == clean
        {
            return Ok(fetched.clone());
        }
        self.fetch_release_by_tag_ref(repo, clean).await
    }

    fn extract_artifact_dest(
        &self,
        manifest: &ReleaseManifest,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<(ArtifactEntry, PathBuf)> {
        let plat = manifest.artifacts.get(platform).ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "no artifacts for platform {platform} in release {}",
                manifest.version
            ))
        })?;
        let mut entry = match role {
            UpdateRole::Control => plat.control.as_ref(),
            UpdateRole::Agent => plat.agent.as_ref(),
        }
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "missing {:?} artifact for {platform} in release {}",
                role, manifest.version
            ))
        })?
        .clone();

        validate_version_segment(&manifest.version)?;
        validate_path_segment("platform", platform)?;
        validate_path_segment("filename", &entry.filename)?;
        if !is_valid_sha256_hex(&entry.sha256) {
            return Err(TaskFlowError::UpdateFailed(format!(
                "artifact {} has invalid sha256 checksum",
                entry.filename
            )));
        }
        entry.sha256 = entry.sha256.trim().to_ascii_lowercase();
        if entry.size_bytes > MAX_UPDATE_BINARY_BYTES {
            return Err(TaskFlowError::UpdateFailed(format!(
                "artifact {} size {} exceeds limit {}",
                entry.filename, entry.size_bytes, MAX_UPDATE_BINARY_BYTES
            )));
        }
        validate_release_url(&entry.url, &entry.filename, &self.config.github_api_base)?;

        let dest = PathBuf::from(&self.config.cache_dir)
            .join(normalize_version_str(&manifest.version))
            .join(platform)
            .join(&entry.filename);
        Ok((entry, dest))
    }

    async fn fast_check_cached_dest(
        dest: PathBuf,
        expected_sha256: String,
    ) -> TaskFlowResult<Option<u64>> {
        tokio::task::spawn_blocking(move || -> TaskFlowResult<Option<u64>> {
            let valid = verify_cached_file_fast(&dest, &expected_sha256)
                .map_err(TaskFlowError::UpdateFailed)?;
            if !valid {
                return Ok(None);
            }
            let size = std::fs::metadata(&dest).map(|m| m.len()).unwrap_or(0);
            Ok(Some(size))
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("verify cache task join error: {e}")))?
    }

    async fn download_entry_via_singleflight<F>(
        &self,
        version: &str,
        platform: &str,
        role: UpdateRole,
        entry: &ArtifactEntry,
        dest: &Path,
        mut on_progress: F,
    ) -> TaskFlowResult<(u64, ArtifactDownloadSource)>
    where
        F: FnMut(u64, u64) + Send,
    {
        let key = ArtifactCacheKey::new(version, platform, role);
        let url_for_client = entry.url.clone();
        let proxy_for_client = self.config.update_http_proxy.clone();
        let cache_root = PathBuf::from(&self.config.cache_dir);
        let outcome = self
            .artifact_cache
            .get_or_download_with_progress(
                &key,
                &entry.url,
                dest,
                &entry.sha256,
                (entry.size_bytes > 0).then_some(entry.size_bytes),
                Some(&cache_root),
                DownloadOptions::default(),
                move || async move {
                    build_streaming_http_client_async(
                        proxy_for_client,
                        url_for_client,
                        concat!("TaskFlow-Control/", env!("CARGO_PKG_VERSION")),
                        Duration::from_secs(15),
                        Duration::from_secs(45),
                    )
                    .await
                },
                &mut on_progress,
            )
            .await
            .map_err(TaskFlowError::UpdateFailed)?;
        Ok((outcome.size_bytes, outcome.source))
    }

    async fn ensure_cached_artifact_for_manifest_no_repo<F>(
        &self,
        manifest: &ReleaseManifest,
        platform: &str,
        role: UpdateRole,
        mut on_progress: F,
    ) -> TaskFlowResult<(PathBuf, ArtifactEntry, ArtifactDownloadSource)>
    where
        F: FnMut(u64, u64) + Send,
    {
        let (entry, dest) = self.extract_artifact_dest(manifest, platform, role)?;
        let (_sz, source) = self
            .download_entry_via_singleflight(
                &manifest.version,
                platform,
                role,
                &entry,
                &dest,
                &mut on_progress,
            )
            .await?;
        Ok((dest, entry, source))
    }

    pub async fn ensure_cached_artifact(
        &self,
        repo: &TaskFlowRepo,
        version: Option<&str>,
        allow_prerelease: bool,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<(ReleaseManifest, PathBuf, ArtifactEntry)> {
        let (m, p, e, _) = self
            .ensure_cached_artifact_with_source_ref(
                RepoRef::Direct(repo),
                version,
                allow_prerelease,
                platform,
                role,
                |_, _| {},
            )
            .await?;
        Ok((m, p, e))
    }

    pub async fn ensure_cached_artifact_with_progress<F>(
        &self,
        repo: &TaskFlowRepo,
        version: Option<&str>,
        allow_prerelease: bool,
        platform: &str,
        role: UpdateRole,
        on_progress: F,
    ) -> TaskFlowResult<(ReleaseManifest, PathBuf, ArtifactEntry)>
    where
        F: FnMut(u64, u64) + Send,
    {
        let (m, p, e, _) = self
            .ensure_cached_artifact_with_source_ref(
                RepoRef::Direct(repo),
                version,
                allow_prerelease,
                platform,
                role,
                on_progress,
            )
            .await?;
        Ok((m, p, e))
    }

    async fn ensure_cached_artifact_with_source_ref<F>(
        &self,
        repo: RepoRef<'_>,
        version: Option<&str>,
        allow_prerelease: bool,
        platform: &str,
        role: UpdateRole,
        mut on_progress: F,
    ) -> TaskFlowResult<(
        ReleaseManifest,
        PathBuf,
        ArtifactEntry,
        ArtifactDownloadSource,
    )>
    where
        F: FnMut(u64, u64) + Send,
    {
        let (manifest, from_cache) = self
            .resolve_manifest_with_source_ref(repo, version, allow_prerelease)
            .await?;
        let (entry, dest) = self.extract_artifact_dest(&manifest, platform, role)?;

        let download_res = self
            .download_entry_via_singleflight(
                &manifest.version,
                platform,
                role,
                &entry,
                &dest,
                &mut on_progress,
            )
            .await;

        let (_sz, source) = match download_res {
            Ok(v) => v,
            Err(first_err) => {
                let msg = first_err.to_string();
                if from_cache && is_stale_manifest_download_error(&msg) {
                    tracing::warn!(
                        version = %manifest.version,
                        platform = %platform,
                        role = ?role,
                        error = %msg,
                        "cached release artifact mismatch; refreshing manifest from GitHub once"
                    );
                    let _mf_guard = self.acquire_manifest_lock(version, allow_prerelease).await;
                    let fresh_manifest = match self
                        .refresh_manifest_from_github_ref(repo, version, allow_prerelease)
                        .await
                    {
                        Ok(m) => m,
                        Err(refresh_err) => {
                            tracing::warn!(
                                version = %manifest.version,
                                error = %refresh_err,
                                "failed refreshing release manifest after artifact mismatch"
                            );
                            return Err(TaskFlowError::UpdateFailed(format!(
                                "{msg} (manifest refresh failed: {refresh_err})"
                            )));
                        }
                    };
                    let (fresh_entry, fresh_dest) =
                        self.extract_artifact_dest(&fresh_manifest, platform, role)?;
                    if fresh_entry.url == entry.url
                        && fresh_entry.sha256.eq_ignore_ascii_case(&entry.sha256)
                        && fresh_entry.size_bytes == entry.size_bytes
                    {
                        return Err(first_err);
                    }
                    let (_fresh_sz, fresh_src) = self
                        .download_entry_via_singleflight(
                            &fresh_manifest.version,
                            platform,
                            role,
                            &fresh_entry,
                            &fresh_dest,
                            &mut on_progress,
                        )
                        .await?;
                    return Ok((fresh_manifest, fresh_dest, fresh_entry, fresh_src));
                }
                return Err(first_err);
            }
        };

        Ok((manifest, dest, entry, source))
    }

    async fn try_find_disk_cached_package_file_ref(
        &self,
        repo: RepoRef<'_>,
        version: &str,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<Option<CachedPackageFile>> {
        let clean = normalize_version_str(version);
        let Some(manifest) = repo.borrow()?.get_release_cache(clean).await? else {
            return Ok(None);
        };
        let (entry, dest) = match self.extract_artifact_dest(&manifest, platform, role) {
            Ok(pair) => pair,
            Err(_) => return Ok(None),
        };
        if !dest.is_file() {
            return Ok(None);
        }
        let Some(size_bytes) =
            Self::fast_check_cached_dest(dest.clone(), entry.sha256.clone()).await?
        else {
            return Ok(None);
        };
        Ok(Some(CachedPackageFile {
            path: dest,
            filename: entry.filename,
            sha256: entry.sha256.trim().to_ascii_lowercase(),
            version: manifest.version,
            size_bytes,
        }))
    }

    pub async fn open_cached_package_metadata_with_handle(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        version: &str,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<CachedPackageFile> {
        self.open_cached_package_metadata_ref(RepoRef::Handle(repo_handle), version, platform, role)
            .await
    }

    async fn open_cached_package_metadata_ref(
        &self,
        repo: RepoRef<'_>,
        version: &str,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<CachedPackageFile> {
        validate_version_segment(version)?;
        validate_path_segment("platform", platform)?;
        if version.eq_ignore_ascii_case("current") {
            let current_ver = normalize_version_str(env!("CARGO_PKG_VERSION"));
            if let Some(pkg) = self
                .try_find_disk_cached_package_file_ref(repo, current_ver, platform, role)
                .await?
            {
                return Ok(pkg);
            }
            if role == UpdateRole::Agent
                && platform == current_platform()
                && let Some(pkg) = try_find_adjacent_agent_file(current_ver).await?
            {
                return Ok(pkg);
            }
            if let Some(manifest) = repo.borrow()?.get_release_cache(current_ver).await? {
                let (entry, dest) = self.extract_artifact_dest(&manifest, platform, role)?;
                if entry.size_bytes > 0 {
                    return Ok(CachedPackageFile {
                        path: dest,
                        filename: entry.filename,
                        sha256: entry.sha256,
                        version: manifest.version,
                        size_bytes: entry.size_bytes,
                    });
                }
            }
            return Err(TaskFlowError::NotFound(format!(
                "metadata for current {platform} {:?} package not cached locally",
                role
            )));
        }

        let clean = normalize_version_str(version);
        if let Some(pkg) = self
            .try_find_disk_cached_package_file_ref(repo, clean, platform, role)
            .await?
        {
            return Ok(pkg);
        }
        let manifest = repo
            .borrow()?
            .get_release_cache(clean)
            .await?
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!("release {clean} metadata not cached locally"))
            })?;
        let (entry, dest) = self.extract_artifact_dest(&manifest, platform, role)?;
        if entry.size_bytes == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "package {clean}/{platform}/{:?} not downloaded locally and size unknown",
                role
            )));
        }
        Ok(CachedPackageFile {
            path: dest,
            filename: entry.filename,
            sha256: entry.sha256,
            version: manifest.version,
            size_bytes: entry.size_bytes,
        })
    }

    pub async fn open_cached_package_file_with_handle_opts(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        version: &str,
        platform: &str,
        role: UpdateRole,
        allow_cached_manifest_download: bool,
        allow_github_api_lookup: bool,
    ) -> TaskFlowResult<CachedPackageFile> {
        self.open_cached_package_file_ref_opts(
            RepoRef::Handle(repo_handle),
            version,
            platform,
            role,
            allow_cached_manifest_download,
            allow_github_api_lookup,
        )
        .await
    }

    pub async fn open_cached_package_file(
        &self,
        repo: &TaskFlowRepo,
        version: &str,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<CachedPackageFile> {
        self.open_cached_package_file_ref_opts(
            RepoRef::Direct(repo),
            version,
            platform,
            role,
            true,
            true,
        )
        .await
    }

    async fn open_cached_package_file_ref_opts(
        &self,
        repo: RepoRef<'_>,
        version: &str,
        platform: &str,
        role: UpdateRole,
        allow_cached_manifest_download: bool,
        allow_github_api_lookup: bool,
    ) -> TaskFlowResult<CachedPackageFile> {
        validate_version_segment(version)?;
        validate_path_segment("platform", platform)?;

        if version.eq_ignore_ascii_case("current") {
            let current_ver = normalize_version_str(env!("CARGO_PKG_VERSION"));
            if let Some(manifest) = repo.borrow()?.get_release_cache(current_ver).await?
                && let Ok((entry, _dest)) = self.extract_artifact_dest(&manifest, platform, role)
            {
                let key = ArtifactCacheKey::new(&manifest.version, platform, role);
                if let Some(res) = self
                    .artifact_cache
                    .wait_if_in_flight_matching(&key, &entry.sha256)
                    .await
                {
                    let out = res.map_err(TaskFlowError::UpdateFailed)?;
                    return Ok(CachedPackageFile {
                        path: out.path,
                        filename: entry.filename,
                        sha256: out.sha256,
                        version: manifest.version,
                        size_bytes: out.size_bytes,
                    });
                }
            }
            if let Some(pkg) = self
                .try_find_disk_cached_package_file_ref(repo, current_ver, platform, role)
                .await?
            {
                self.artifact_cache.record_direct_cache_hit();
                return Ok(pkg);
            }

            if role == UpdateRole::Agent
                && platform == current_platform()
                && let Some(pkg) = try_find_adjacent_agent_file(current_ver).await?
            {
                return Ok(pkg);
            }

            if allow_github_api_lookup {
                let (m, path, entry, _src) = self
                    .ensure_cached_artifact_with_source_ref(
                        repo,
                        Some(current_ver),
                        true,
                        platform,
                        role,
                        |_, _| {},
                    )
                    .await?;
                let size_bytes = tokio::fs::metadata(&path)
                    .await
                    .map(|md| md.len())
                    .unwrap_or(entry.size_bytes);
                return Ok(CachedPackageFile {
                    path,
                    filename: entry.filename,
                    sha256: entry.sha256.trim().to_ascii_lowercase(),
                    version: m.version,
                    size_bytes,
                });
            }

            if allow_cached_manifest_download
                && let Some(manifest) = repo.borrow()?.get_release_cache(current_ver).await?
            {
                let (path, entry, _src) = self
                    .ensure_cached_artifact_for_manifest_no_repo(
                        &manifest,
                        platform,
                        role,
                        |_, _| {},
                    )
                    .await?;
                let size_bytes = tokio::fs::metadata(&path)
                    .await
                    .map(|md| md.len())
                    .unwrap_or(entry.size_bytes);
                return Ok(CachedPackageFile {
                    path,
                    filename: entry.filename,
                    sha256: entry.sha256.trim().to_ascii_lowercase(),
                    version: manifest.version,
                    size_bytes,
                });
            }

            return Err(TaskFlowError::NotFound(format!(
                "current {platform} {:?} package is not cached locally",
                role
            )));
        }

        let clean = normalize_version_str(version);
        if let Some(manifest) = repo.borrow()?.get_release_cache(clean).await?
            && let Ok((entry, _dest)) = self.extract_artifact_dest(&manifest, platform, role)
        {
            let key = ArtifactCacheKey::new(&manifest.version, platform, role);
            if let Some(res) = self
                .artifact_cache
                .wait_if_in_flight_matching(&key, &entry.sha256)
                .await
            {
                let out = res.map_err(TaskFlowError::UpdateFailed)?;
                return Ok(CachedPackageFile {
                    path: out.path,
                    filename: entry.filename,
                    sha256: out.sha256,
                    version: manifest.version,
                    size_bytes: out.size_bytes,
                });
            }
        }
        if let Some(pkg) = self
            .try_find_disk_cached_package_file_ref(repo, clean, platform, role)
            .await?
        {
            self.artifact_cache.record_direct_cache_hit();
            return Ok(pkg);
        }

        if allow_github_api_lookup {
            let (m, path, entry, _src) = self
                .ensure_cached_artifact_with_source_ref(
                    repo,
                    Some(clean),
                    true,
                    platform,
                    role,
                    |_, _| {},
                )
                .await?;
            let size_bytes = tokio::fs::metadata(&path)
                .await
                .map(|md| md.len())
                .unwrap_or(entry.size_bytes);
            return Ok(CachedPackageFile {
                path,
                filename: entry.filename,
                sha256: entry.sha256.trim().to_ascii_lowercase(),
                version: m.version,
                size_bytes,
            });
        }

        if allow_cached_manifest_download
            && let Some(manifest) = repo.borrow()?.get_release_cache(clean).await?
        {
            let (path, entry, _src) = self
                .ensure_cached_artifact_for_manifest_no_repo(&manifest, platform, role, |_, _| {})
                .await?;
            let size_bytes = tokio::fs::metadata(&path)
                .await
                .map(|md| md.len())
                .unwrap_or(entry.size_bytes);
            return Ok(CachedPackageFile {
                path,
                filename: entry.filename,
                sha256: entry.sha256.trim().to_ascii_lowercase(),
                version: manifest.version,
                size_bytes,
            });
        }

        Err(TaskFlowError::NotFound(format!(
            "package {clean}/{platform}/{:?} is not cached locally",
            role
        )))
    }

    pub async fn read_cached_package(
        &self,
        repo: &TaskFlowRepo,
        version: &str,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<CachedPackage> {
        let file = self
            .open_cached_package_file(repo, version, platform, role)
            .await?;
        let bytes = tokio::fs::read(&file.path)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("read cached package failed: {e}")))?;
        Ok(CachedPackage {
            bytes,
            filename: file.filename,
            sha256: file.sha256,
            version: file.version,
        })
    }

    pub async fn apply_control_update_with_handle(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        req: TriggerControlUpdateRequest,
        local_health_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        self.apply_control_update_ref(RepoRef::Handle(repo_handle), req, local_health_url)
            .await
    }

    pub async fn apply_control_update(
        &self,
        repo: &TaskFlowRepo,
        req: TriggerControlUpdateRequest,
        local_health_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        self.apply_control_update_ref(RepoRef::Direct(repo), req, local_health_url)
            .await
    }

    async fn apply_control_update_ref(
        &self,
        repo: RepoRef<'_>,
        req: TriggerControlUpdateRequest,
        local_health_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        let _guard = self
            .acquire_target_lock(UpdateRole::Control, "control")
            .await;
        if self.shutdown_cancel.is_cancelled() {
            return Err(TaskFlowError::Conflict(
                "control is shutting down; cannot start update".into(),
            ));
        }
        {
            let r = repo.borrow()?;
            let active_migrations = r.count_active_migrations().await?;
            if active_migrations > 0 {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot update control while {active_migrations} migrations are active"
                )));
            }
            if let Some(active) = r
                .get_active_update_job(UpdateRole::Control, "control")
                .await?
            {
                return Err(TaskFlowError::Conflict(format!(
                    "control update job {} already in progress ({:?})",
                    active.job_id, active.status
                )));
            }
        }

        let platform = current_platform();
        let allow_pre = self.effective_include_prereleases(req.allow_prerelease.then_some(true));
        let (manifest, _from_cache) = self
            .resolve_manifest_with_source_ref(repo, req.target_version.as_deref(), allow_pre)
            .await?;
        let from_version = env!("CARGO_PKG_VERSION").to_string();
        if !is_newer_version(&from_version, &manifest.version) {
            return Err(TaskFlowError::Conflict(format!(
                "control is already running version {from_version} (target {})",
                manifest.version
            )));
        }
        let (entry, _dest) =
            self.extract_artifact_dest(&manifest, &platform, UpdateRole::Control)?;

        let job_id = format!(
            "UPD-{}-{}",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4().simple().to_string()[..6].to_uppercase()
        );
        let now_str = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let job_cancel = self.register_job_cancel(&job_id).await;
        if let Err(err) = repo
            .borrow()?
            .create_update_job(&UpdateJob {
                job_id: job_id.clone(),
                role: UpdateRole::Control,
                target_id: "control".to_string(),
                from_version: from_version.clone(),
                to_version: manifest.version.clone(),
                platform: platform.clone(),
                hosting_mode: self.hosting_mode,
                status: UpdateJobStatus::Downloading,
                package_sha256: entry.sha256.clone(),
                backup_path: None,
                restore_admin_status: None,
                error_detail: None,
                started_at: now_str.clone(),
                finished_at: None,
                rollout_id: None,
                progress_pct: Some(0),
                downloaded_bytes: Some(0),
                total_bytes: (entry.size_bytes > 0).then_some(entry.size_bytes),
                updated_at: Some(now_str),
                job_mode: UpdateJobMode::Upgrade,
                artifact_source: None,
            })
            .await
        {
            self.unregister_job_cancel(&job_id).await;
            return Err(err);
        }
        let res = async {
            let prog_done = Arc::new(AtomicU64::new(0));
            let prog_total = Arc::new(AtomicU64::new(entry.size_bytes));
            let dl_done_cb = prog_done.clone();
            let dl_total_cb = prog_total.clone();
            let dl_fut = self.ensure_cached_artifact_with_source_ref(
                repo,
                Some(&manifest.version),
                allow_pre,
                &platform,
                UpdateRole::Control,
                move |done, total| {
                    dl_done_cb.store(done, AtomicOrdering::Relaxed);
                    if total > 0 {
                        dl_total_cb.store(total, AtomicOrdering::Relaxed);
                    }
                },
            );
            tokio::pin!(dl_fut);
            let mut ticker = tokio::time::interval(Duration::from_millis(500));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_reported = 0u64;
            let mut ticks_since_write = 0u32;
            let (cached_manifest, staged_path, fresh_entry, artifact_source) = loop {
                tokio::select! {
                    _ = job_cancel.cancelled() => {
                        let _ = repo.borrow()?.update_job_status_checked(
                            &job_id,
                            UpdateJobStatus::Cancelled,
                            None,
                            Some("control update cancelled"),
                            true,
                        ).await;
                        return Err(TaskFlowError::Conflict(format!(
                            "control update job {job_id} cancelled"
                        )));
                    }
                    res = &mut dl_fut => break match res {
                        Ok(v) => v,
                        Err(err) => {
                            let msg = err.to_string();
                            let _ = repo.borrow()?.update_job_status_checked(
                                &job_id,
                                UpdateJobStatus::Failed,
                                None,
                                Some(&msg),
                                true,
                            ).await;
                            return Err(err);
                        }
                    },
                    _ = ticker.tick() => {
                        let done = prog_done.load(AtomicOrdering::Relaxed);
                        let total = prog_total.load(AtomicOrdering::Relaxed);
                        ticks_since_write += 1;
                        if done > last_reported || ticks_since_write >= 6 {
                            last_reported = done;
                            ticks_since_write = 0;
                            let pct = compute_progress_pct(done, total);
                            let still_active = repo
                                .borrow()?
                                .update_job_progress(
                                    &job_id,
                                    Some(UpdateJobStatus::Downloading),
                                    pct,
                                    Some(done),
                                    (total > 0).then_some(total),
                                    None,
                                )
                                .await?;
                            if !still_active {
                                return Err(TaskFlowError::Conflict(format!(
                                    "control update job {job_id} was cancelled or settled"
                                )));
                            }
                        }
                    }
                }
            };

            if !fresh_entry.sha256.eq_ignore_ascii_case(&entry.sha256) {
                repo.borrow()?
                    .update_job_package_sha256(&job_id, &fresh_entry.sha256)
                    .await?;
            }
            let _ = repo
                .borrow()?
                .update_job_artifact_source(&job_id, artifact_source)
                .await;

            let entered_applying = repo
                .borrow()?
                .update_job_status_checked(&job_id, UpdateJobStatus::Applying, None, None, false)
                .await?;
            if !entered_applying {
                return Err(TaskFlowError::Conflict(format!(
                    "control update job {job_id} was cancelled or settled before apply"
                )));
            }
            let _ = repo
                .borrow()?
                .update_job_progress(
                    &job_id,
                    Some(UpdateJobStatus::Applying),
                    Some(100),
                    Some(fresh_entry.size_bytes),
                    (fresh_entry.size_bytes > 0).then_some(fresh_entry.size_bytes),
                    None,
                )
                .await;

            let db_backup_path = PathBuf::from(&self.config.backup_dir)
                .join(format!("taskflow-pre-v{}.db", cached_manifest.version));
            let db_backup_str = match repo
                .borrow()?
                .backup_database_vacuum_into(&db_backup_path)
                .await
            {
                Ok(p) => p,
                Err(err) => {
                    let msg = err.to_string();
                    let _ = repo
                        .borrow()?
                        .update_job_status_checked(
                            &job_id,
                            UpdateJobStatus::Failed,
                            None,
                            Some(&msg),
                            true,
                        )
                        .await;
                    return Err(err);
                }
            };

            let staged_bg = staged_path.clone();
            let backup_dir_bg = PathBuf::from(&self.config.backup_dir);
            let state_dir_bg = PathBuf::from(&self.config.state_dir);
            let job_id_bg = job_id.clone();
            let from_ver_bg = from_version.clone();
            let target_ver_bg = cached_manifest.version.clone();
            let hosting_mode = self.hosting_mode;
            let health_bg = local_health_url.to_string();
            let svc_bg = self.service_name.clone();
            let swap_res = tokio::task::spawn_blocking(move || {
                stage_and_swap_binary(
                    &staged_bg,
                    &backup_dir_bg,
                    &state_dir_bg,
                    &job_id_bg,
                    UpdateRole::Control,
                    &from_ver_bg,
                    &target_ver_bg,
                    hosting_mode,
                    &health_bg,
                    svc_bg.as_deref(),
                )
            })
            .await
            .map_err(|e| TaskFlowError::Internal(format!("control swap join error: {e}")))?;

            let (bin_backup, plan) = match swap_res {
                Ok(v) => v,
                Err(err) => {
                    let _ = repo
                        .borrow()?
                        .update_job_status_checked(
                            &job_id,
                            UpdateJobStatus::Failed,
                            Some(&db_backup_str),
                            Some(&err),
                            true,
                        )
                        .await;
                    return Err(TaskFlowError::UpdateFailed(err));
                }
            };

            let backup_root = PathBuf::from(&self.config.backup_dir);
            let db_backup_prot = db_backup_path.clone();
            let bin_backup_prot = bin_backup;
            let _ = tokio::task::spawn_blocking(move || {
                prune_old_entries_keep_latest_protected(
                    &backup_root,
                    3,
                    None,
                    &[db_backup_prot.as_path(), bin_backup_prot.as_path()],
                );
            })
            .await;

            let _ = repo
                .borrow()?
                .update_job_status_checked(
                    &job_id,
                    UpdateJobStatus::Restarting,
                    Some(&db_backup_str),
                    None,
                    false,
                )
                .await?;

            let trigger = self.restart_trigger.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(250)).await;
                trigger.trigger(plan);
            });

            repo.borrow()?.get_update_job(&job_id).await
        }
        .await;
        self.unregister_job_cancel(&job_id).await;
        res
    }

    fn validate_node_upgrade_eligible(
        &self,
        view: &WorkerNodeView,
        tunnel_connected: bool,
        busy_ws: &[BusyWorkspaceSummary],
    ) -> TaskFlowResult<(String, HostingMode)> {
        let node_id = &view.node.node_id;
        let legacy_blocked =
            view.hosted_workspace_count > 0 && !view.node.host_info.supports_idle_inplace_upgrade;
        if view.busy_workspace_count > 0 || view.reserved_slots > 0 || legacy_blocked {
            let detail_suffix = if busy_ws.is_empty() {
                String::new()
            } else {
                format!(" [{}]", format_busy_workspaces_detail(busy_ws))
            };
            return Err(TaskFlowError::NodeBusy(format!(
                "node {node_id} still has {} actively executing workspaces{detail_suffix} (hosted={}, reserved_slots={}, supports_idle_inplace_upgrade={}); wait for idle, pause completion, or migrate them before upgrading",
                view.busy_workspace_count,
                view.hosted_workspace_count,
                view.reserved_slots,
                view.node.host_info.supports_idle_inplace_upgrade
            )));
        }
        if view.node.health_status != NodeHealthStatus::Healthy {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {node_id} health is {:?}, expected HEALTHY",
                view.node.health_status
            )));
        }
        if taskflow_proto::is_sim_endpoint(&view.node.endpoint) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "node {node_id} uses simulated endpoint and cannot be online-updated"
            )));
        }
        if !tunnel_connected {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {node_id} reverse tunnel is offline"
            )));
        }
        let hi = &view.node.host_info;
        if hi.os_family.is_empty() || hi.arch.is_empty() || hi.agent_version.trim().is_empty() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "node {node_id} has not reported complete HostInfo (os_family/arch/agent_version) yet"
            )));
        }
        let platform = format!("{}-{}", hi.os_family, hi.arch);
        let hosting_mode = HostingMode::parse(&hi.hosting_mode).unwrap_or(HostingMode::Manual);
        Ok((platform, hosting_mode))
    }

    fn check_node_manifest_eligibility(
        &self,
        view: &WorkerNodeView,
        platform: &str,
        manifest: &ReleaseManifest,
    ) -> TaskFlowResult<(ArtifactEntry, NodeAdminStatus)> {
        let hi = &view.node.host_info;
        let agent_ver = normalize_version_str(hi.agent_version.trim());
        if !agent_ver.is_empty() && !is_newer_version(agent_ver, &manifest.version) {
            return Err(TaskFlowError::Conflict(format!(
                "node {} is already at version {} (target {})",
                view.node.node_id, hi.agent_version, manifest.version
            )));
        }
        if !manifest.min_compatible_control_version.trim().is_empty()
            && compare_semver_str(
                env!("CARGO_PKG_VERSION"),
                &manifest.min_compatible_control_version,
            ) == Ordering::Less
        {
            return Err(TaskFlowError::Conflict(format!(
                "control version {} is below min_compatible_control_version {}",
                env!("CARGO_PKG_VERSION"),
                manifest.min_compatible_control_version
            )));
        }
        let (entry, _dest) = self.extract_artifact_dest(manifest, platform, UpdateRole::Agent)?;
        let restore_after_success = if view.node.admin_status == NodeAdminStatus::Offline {
            NodeAdminStatus::Offline
        } else {
            NodeAdminStatus::Online
        };
        Ok((entry, restore_after_success))
    }

    async fn restore_node_admin_if_needed(
        repo: &TaskFlowRepo,
        node_id: &str,
        prev_admin: NodeAdminStatus,
    ) {
        if prev_admin != NodeAdminStatus::Draining {
            let _ = repo
                .restore_node_admin_from_draining(node_id, prev_admin)
                .await;
        }
    }

    async fn dispatch_node_upgrade_switchover(
        &self,
        repo: RepoRef<'_>,
        args: NodeUpgradeSwitchoverArgs<'_>,
    ) -> TaskFlowResult<UpdateJob> {
        let NodeUpgradeSwitchoverArgs {
            node_id,
            job_id,
            platform,
            manifest,
            entry,
            control_base_url,
        } = args;

        let current_job = repo.borrow()?.get_update_job(job_id).await?;
        if current_job.status.is_terminal() {
            return Ok(current_job);
        }

        let transport = self.transport();
        let view = repo.borrow()?.get_node(node_id).await?;
        let tunnel_ok = transport.is_tunnel_connected(node_id).await;
        let current_agent_ver = normalize_version_str(view.node.host_info.agent_version.trim());
        if !current_agent_ver.is_empty() && !is_newer_version(current_agent_ver, &manifest.version)
        {
            let _ = repo
                .borrow()?
                .update_job_progress(
                    job_id,
                    Some(UpdateJobStatus::Succeeded),
                    Some(100),
                    None,
                    None,
                    Some("agent already at target version"),
                )
                .await;
            return repo.borrow()?.get_update_job(job_id).await;
        }

        let busy_ws = if view.busy_workspace_count > 0 {
            repo.borrow()?
                .list_busy_workspaces_for_node(node_id)
                .await
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        if let Err(err) = self
            .validate_node_upgrade_eligible(&view, tunnel_ok, &busy_ws)
            .and_then(|_| self.check_node_manifest_eligibility(&view, platform, manifest))
        {
            let msg = err.to_string();
            let _ = repo
                .borrow()?
                .update_job_status_checked(job_id, UpdateJobStatus::Failed, None, Some(&msg), true)
                .await;
            return Err(err);
        }

        let effective_prev_admin = view.node.admin_status;
        let cas_entered = repo
            .borrow()?
            .update_job_status_checked(job_id, UpdateJobStatus::Applying, None, None, false)
            .await?;
        if !cas_entered {
            return repo.borrow()?.get_update_job(job_id).await;
        }

        if effective_prev_admin != NodeAdminStatus::Draining {
            repo.borrow()?
                .patch_node(
                    node_id,
                    PatchNodeRequest {
                        admin_status: Some(NodeAdminStatus::Draining),
                        ..Default::default()
                    },
                )
                .await?;
        }
        let locked_view = repo.borrow()?.get_node(node_id).await?;
        let locked_legacy_blocked = locked_view.hosted_workspace_count > 0
            && !locked_view.node.host_info.supports_idle_inplace_upgrade;
        if locked_view.busy_workspace_count > 0
            || locked_view.reserved_slots > 0
            || locked_legacy_blocked
        {
            let locked_busy_ws = if locked_view.busy_workspace_count > 0 {
                repo.borrow()?
                    .list_busy_workspaces_for_node(node_id)
                    .await
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let detail_suffix = if locked_busy_ws.is_empty() {
                String::new()
            } else {
                format!(" [{}]", format_busy_workspaces_detail(&locked_busy_ws))
            };
            let busy_msg = format!(
                "node {node_id} received {} active workspaces{detail_suffix} (hosted={}, reserved_slots={}, supports_idle_inplace_upgrade={}) while locking for upgrade",
                locked_view.busy_workspace_count,
                locked_view.hosted_workspace_count,
                locked_view.reserved_slots,
                locked_view.node.host_info.supports_idle_inplace_upgrade
            );
            let marked_failed = repo
                .borrow()?
                .update_job_status_checked(
                    job_id,
                    UpdateJobStatus::Failed,
                    None,
                    Some(&busy_msg),
                    true,
                )
                .await
                .unwrap_or(false);
            if marked_failed {
                let r = repo.borrow()?;
                Self::restore_node_admin_if_needed(&r, node_id, effective_prev_admin).await;
            }
            return Err(TaskFlowError::NodeBusy(busy_msg));
        }

        let pkg_url = self
            .build_agent_pkg_url(node_id, &manifest.version, platform, control_base_url)
            .await;
        let upgrade_req = AgentUpgradeRequest {
            job_id: job_id.to_string(),
            target_version: manifest.version.clone(),
            package_url: pkg_url,
            sha256: entry.sha256.clone(),
            expected_size_bytes: entry.size_bytes,
        };
        let rpc_res = transport
            .post_json(
                node_id,
                "/agent/v1/upgrade",
                &upgrade_req,
                Some(Duration::from_secs(300)),
            )
            .await;

        match rpc_res {
            Ok(resp) if resp.status().is_success() => {
                let parsed: Option<AgentUpgradeResponse> = resp.json().await.ok();
                if parsed.as_ref().is_some_and(|r| r.reused_prestaged) {
                    let _ = repo
                        .borrow()?
                        .update_job_artifact_source(job_id, ArtifactDownloadSource::AgentPrestaged)
                        .await;
                }
                if parsed.as_ref().is_some_and(|r| r.already_at_target) {
                    let marked_done = repo
                        .borrow()?
                        .update_job_progress(
                            job_id,
                            Some(UpdateJobStatus::Succeeded),
                            Some(100),
                            None,
                            None,
                            Some("agent reported already running target version"),
                        )
                        .await
                        .unwrap_or(false);
                    if marked_done {
                        let r = repo.borrow()?;
                        Self::restore_node_admin_if_needed(&r, node_id, effective_prev_admin).await;
                    }
                } else {
                    // Use checked transition so a fast heartbeat settlement cannot be resurrected or error.
                    let _ = repo
                        .borrow()?
                        .update_job_status_checked(
                            job_id,
                            UpdateJobStatus::Restarting,
                            None,
                            None,
                            false,
                        )
                        .await?;
                }
                repo.borrow()?.get_update_job(job_id).await
            }
            Ok(resp) => {
                let status = resp.status();
                let err_txt = resp.text().await.unwrap_or_default();
                let msg = serde_json::from_str::<ApiErrorBody>(&err_txt)
                    .map(|b| format!("[{}] {}", b.code, b.message))
                    .unwrap_or_else(|_| format!("agent upgrade returned HTTP {status}: {err_txt}"));
                let marked_failed = repo
                    .borrow()?
                    .update_job_status_checked(
                        job_id,
                        UpdateJobStatus::Failed,
                        None,
                        Some(&msg),
                        true,
                    )
                    .await
                    .unwrap_or(false);
                if marked_failed {
                    let r = repo.borrow()?;
                    Self::restore_node_admin_if_needed(&r, node_id, effective_prev_admin).await;
                }
                if status.as_u16() == 409 {
                    Err(TaskFlowError::NodeBusy(msg))
                } else {
                    Err(TaskFlowError::UpdateFailed(msg))
                }
            }
            Err(err) => {
                let msg = format!("failed calling agent upgrade endpoint: {err}");
                let marked_failed = repo
                    .borrow()?
                    .update_job_status_checked(
                        job_id,
                        UpdateJobStatus::Failed,
                        None,
                        Some(&msg),
                        true,
                    )
                    .await
                    .unwrap_or(false);
                if marked_failed {
                    let r = repo.borrow()?;
                    Self::restore_node_admin_if_needed(&r, node_id, effective_prev_admin).await;
                }
                Err(TaskFlowError::UpdateFailed(msg))
            }
        }
    }

    async fn build_agent_pkg_url(
        &self,
        node_id: &str,
        version: &str,
        platform: &str,
        control_base_url: &str,
    ) -> String {
        let transport = self.transport();
        let effective_adv = transport
            .resolve_control_base_for_node(self.config.control_advertise_url.as_deref(), node_id)
            .await;
        let base = resolve_agent_package_base_url(effective_adv.as_deref(), control_base_url);
        format!("{base}/internal/v1/updates/packages/{version}/{platform}/agent")
    }

    pub async fn apply_node_update_with_handle(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        node_id: &str,
        req: TriggerNodeUpdateRequest,
        control_base_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        self.apply_node_update_ref(RepoRef::Handle(repo_handle), node_id, req, control_base_url)
            .await
    }

    pub async fn apply_node_update(
        &self,
        repo: &TaskFlowRepo,
        node_id: &str,
        req: TriggerNodeUpdateRequest,
        control_base_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        self.apply_node_update_ref(RepoRef::Direct(repo), node_id, req, control_base_url)
            .await
    }

    async fn apply_node_update_ref(
        &self,
        repo: RepoRef<'_>,
        node_id: &str,
        req: TriggerNodeUpdateRequest,
        control_base_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        let _guard = self.acquire_target_lock(UpdateRole::Agent, node_id).await;
        if self.shutdown_cancel.is_cancelled() {
            return Err(TaskFlowError::Conflict(
                "control is shutting down; cannot start node update".into(),
            ));
        }
        let view = repo.borrow()?.get_node(node_id).await?;
        let tunnel_ok = self.transport().is_tunnel_connected(node_id).await;
        let busy_ws = if view.busy_workspace_count > 0 {
            repo.borrow()?
                .list_busy_workspaces_for_node(node_id)
                .await
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let (platform, hosting_mode) =
            self.validate_node_upgrade_eligible(&view, tunnel_ok, &busy_ws)?;
        if let Some(active) = repo
            .borrow()?
            .get_active_update_job(UpdateRole::Agent, node_id)
            .await?
        {
            return Err(TaskFlowError::Conflict(format!(
                "node {node_id} already has active update job {} ({:?})",
                active.job_id, active.status
            )));
        }

        let allow_pre = self.effective_include_prereleases(req.allow_prerelease);
        let (manifest, _from_cache) = self
            .resolve_manifest_with_source_ref(repo, req.target_version.as_deref(), allow_pre)
            .await?;
        let (entry, restore_after_success) =
            self.check_node_manifest_eligibility(&view, &platform, &manifest)?;

        let job_id = format!(
            "UPD-{}-{}",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4().simple().to_string()[..6].to_uppercase()
        );
        let hi = &view.node.host_info;
        let from_version = normalize_version_str(hi.agent_version.trim()).to_string();
        let now_str = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let job_cancel = self.register_job_cancel(&job_id).await;
        if let Err(err) = repo
            .borrow()?
            .create_update_job(&UpdateJob {
                job_id: job_id.clone(),
                role: UpdateRole::Agent,
                target_id: node_id.to_string(),
                from_version,
                to_version: manifest.version.clone(),
                platform: platform.clone(),
                hosting_mode,
                status: UpdateJobStatus::Downloading,
                package_sha256: entry.sha256.clone(),
                backup_path: None,
                restore_admin_status: Some(restore_after_success.as_str().to_string()),
                error_detail: None,
                started_at: now_str.clone(),
                finished_at: None,
                rollout_id: None,
                progress_pct: Some(0),
                downloaded_bytes: Some(0),
                total_bytes: (entry.size_bytes > 0).then_some(entry.size_bytes),
                updated_at: Some(now_str),
                job_mode: UpdateJobMode::Upgrade,
                artifact_source: None,
            })
            .await
        {
            self.unregister_job_cancel(&job_id).await;
            return Err(err);
        }
        let res = async {
            let prog_done = Arc::new(AtomicU64::new(0));
            let prog_total = Arc::new(AtomicU64::new(entry.size_bytes));
            let dl_done_cb = prog_done.clone();
            let dl_total_cb = prog_total.clone();
            let cache_fut = self.ensure_cached_artifact_with_source_ref(
                repo,
                Some(&manifest.version),
                allow_pre,
                &platform,
                UpdateRole::Agent,
                move |done, total| {
                    dl_done_cb.store(done, AtomicOrdering::Relaxed);
                    if total > 0 {
                        dl_total_cb.store(total, AtomicOrdering::Relaxed);
                    }
                },
            );
            tokio::pin!(cache_fut);
            let mut ticker = tokio::time::interval(Duration::from_millis(500));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_reported = 0u64;
            let mut ticks_since_write = 0u32;
            let (cached_manifest, _cached_path, fresh_entry, artifact_source) = loop {
                tokio::select! {
                    _ = job_cancel.cancelled() => {
                        let _ = repo.borrow()?.update_job_status_checked(
                            &job_id,
                            UpdateJobStatus::Cancelled,
                            None,
                            Some("node update cancelled"),
                            true,
                        ).await;
                        return Err(TaskFlowError::Conflict(format!(
                            "node update job {job_id} cancelled"
                        )));
                    }
                    res = &mut cache_fut => break match res {
                        Ok(v) => v,
                        Err(err) => {
                            let msg = err.to_string();
                            let _ = repo.borrow()?.update_job_status_checked(
                                &job_id,
                                UpdateJobStatus::Failed,
                                None,
                                Some(&msg),
                                true,
                            ).await;
                            return Err(err);
                        }
                    },
                    _ = ticker.tick() => {
                        let done = prog_done.load(AtomicOrdering::Relaxed);
                        let total = prog_total.load(AtomicOrdering::Relaxed);
                        ticks_since_write += 1;
                        if done > last_reported || ticks_since_write >= 6 {
                            last_reported = done;
                            ticks_since_write = 0;
                            let pct = compute_progress_pct(done, total);
                            let still_active = repo
                                .borrow()?
                                .update_job_progress(
                                    &job_id,
                                    Some(UpdateJobStatus::Downloading),
                                    pct,
                                    Some(done),
                                    (total > 0).then_some(total),
                                    None,
                                )
                                .await?;
                            if !still_active {
                                return Err(TaskFlowError::Conflict(format!(
                                    "node update job {job_id} was cancelled or settled"
                                )));
                            }
                        }
                    }
                }
            };

            if !fresh_entry.sha256.eq_ignore_ascii_case(&entry.sha256) {
                repo.borrow()?
                    .update_job_package_sha256(&job_id, &fresh_entry.sha256)
                    .await?;
            }
            if job_cancel.is_cancelled() {
                let _ = repo
                    .borrow()?
                    .update_job_status_checked(
                        &job_id,
                        UpdateJobStatus::Cancelled,
                        None,
                        Some("node update cancelled"),
                        true,
                    )
                    .await;
                return Err(TaskFlowError::Conflict(format!(
                    "node update job {job_id} cancelled"
                )));
            }
            let _ = repo
                .borrow()?
                .update_job_artifact_source(&job_id, artifact_source)
                .await;
            let still_active = repo
                .borrow()?
                .update_job_progress(
                    &job_id,
                    Some(UpdateJobStatus::Downloading),
                    Some(100),
                    Some(fresh_entry.size_bytes),
                    (fresh_entry.size_bytes > 0).then_some(fresh_entry.size_bytes),
                    None,
                )
                .await?;
            if !still_active || job_cancel.is_cancelled() {
                return Err(TaskFlowError::Conflict(format!(
                    "node update job {job_id} was cancelled or settled before switchover"
                )));
            }

            self.dispatch_node_upgrade_switchover(
                repo,
                NodeUpgradeSwitchoverArgs {
                    node_id,
                    job_id: &job_id,
                    platform: &platform,
                    manifest: &cached_manifest,
                    entry: &fresh_entry,
                    control_base_url,
                },
            )
            .await
        }
        .await;
        self.unregister_job_cancel(&job_id).await;
        res
    }

    async fn validate_node_prestage_eligible(
        &self,
        view: &WorkerNodeView,
        tunnel_connected: bool,
    ) -> TaskFlowResult<(String, HostingMode)> {
        let node_id = &view.node.node_id;
        if view.node.health_status != NodeHealthStatus::Healthy {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {node_id} health is {:?}, expected HEALTHY",
                view.node.health_status
            )));
        }
        if taskflow_proto::is_sim_endpoint(&view.node.endpoint) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "node {node_id} uses simulated endpoint and cannot pre-download updates"
            )));
        }
        if !tunnel_connected {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {node_id} reverse tunnel is offline"
            )));
        }
        let hi = &view.node.host_info;
        if hi.os_family.is_empty() || hi.arch.is_empty() || hi.agent_version.trim().is_empty() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "node {node_id} has not reported complete HostInfo (os_family/arch/agent_version) yet"
            )));
        }
        if !hi.supports_upgrade_prestage {
            return Err(TaskFlowError::Conflict(format!(
                "node {node_id} does not support background upgrade pre-download"
            )));
        }
        let platform = format!("{}-{}", hi.os_family, hi.arch);
        let hosting_mode = HostingMode::parse(&hi.hosting_mode).unwrap_or(HostingMode::Manual);
        Ok((platform, hosting_mode))
    }

    fn check_node_prestage_manifest_eligibility(
        &self,
        view: &WorkerNodeView,
        platform: &str,
        manifest: &ReleaseManifest,
    ) -> TaskFlowResult<ArtifactEntry> {
        let hi = &view.node.host_info;
        let agent_ver = normalize_version_str(hi.agent_version.trim());
        if !agent_ver.is_empty() && !is_newer_version(agent_ver, &manifest.version) {
            return Err(TaskFlowError::Conflict(format!(
                "node {} is already at version {} (target {})",
                view.node.node_id, hi.agent_version, manifest.version
            )));
        }
        let (entry, _dest) = self.extract_artifact_dest(manifest, platform, UpdateRole::Agent)?;
        Ok(entry)
    }

    pub async fn prestage_node_update_with_handle(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        node_id: &str,
        req: PrestageNodeUpdateRequest,
        control_base_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        if self.shutdown_cancel.is_cancelled() {
            return Err(TaskFlowError::Conflict(
                "control is shutting down; cannot start node pre-download".into(),
            ));
        }
        let _guard = self.acquire_target_lock(UpdateRole::Agent, node_id).await;
        let view = {
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            lease.get_node(node_id).await?
        };
        let tunnel_ok = self.transport().is_tunnel_connected(node_id).await;
        let (platform, hosting_mode) = self
            .validate_node_prestage_eligible(&view, tunnel_ok)
            .await?;
        {
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            if let Some(active) = lease
                .get_active_update_job(UpdateRole::Agent, node_id)
                .await?
            {
                return Err(TaskFlowError::Conflict(format!(
                    "node {node_id} already has active update job {} ({:?})",
                    active.job_id, active.status
                )));
            }
        }

        let allow_pre = self.effective_include_prereleases(req.allow_prerelease);
        let (manifest, _from_cache) = self
            .resolve_manifest_with_source_ref(
                RepoRef::Handle(repo_handle),
                req.target_version.as_deref(),
                allow_pre,
            )
            .await?;
        let entry = self.check_node_prestage_manifest_eligibility(&view, &platform, &manifest)?;

        let job_id = format!(
            "UPD-{}-{}",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4().simple().to_string()[..6].to_uppercase()
        );
        let from_version =
            normalize_version_str(view.node.host_info.agent_version.trim()).to_string();
        let now_str = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let job_cancel = self.register_job_cancel(&job_id).await;
        let create_res = {
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            lease
                .create_update_job(&UpdateJob {
                    job_id: job_id.clone(),
                    role: UpdateRole::Agent,
                    target_id: node_id.to_string(),
                    from_version,
                    to_version: manifest.version.clone(),
                    platform: platform.clone(),
                    hosting_mode,
                    status: UpdateJobStatus::Downloading,
                    package_sha256: entry.sha256.clone(),
                    backup_path: None,
                    restore_admin_status: None,
                    error_detail: None,
                    started_at: now_str.clone(),
                    finished_at: None,
                    rollout_id: None,
                    progress_pct: Some(0),
                    downloaded_bytes: Some(0),
                    total_bytes: (entry.size_bytes > 0).then_some(entry.size_bytes),
                    updated_at: Some(now_str),
                    job_mode: UpdateJobMode::Prestage,
                    artifact_source: None,
                })
                .await
        };
        let created_job = match create_res {
            Ok(j) => j,
            Err(err) => {
                self.unregister_job_cancel(&job_id).await;
                return Err(err);
            }
        };

        let coord = self.clone();
        let rh = repo_handle.clone();
        let nid = node_id.to_string();
        let jid = job_id.clone();
        let base_url = control_base_url.to_string();
        let join = tokio::spawn(async move {
            coord
                .run_standalone_prestage_job(
                    rh, nid, jid, platform, manifest, entry, allow_pre, base_url, job_cancel,
                )
                .await;
        });
        {
            let mut guard = self.bg_tasks.lock().await;
            guard.retain(|h| !h.is_finished());
            guard.push(join);
        }
        Ok(created_job)
    }

    pub async fn batch_prestage_nodes(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        req: BatchPrestageNodesRequest,
        control_base_url: &str,
    ) -> TaskFlowResult<BatchPrestageNodesResponse> {
        if self.shutdown_cancel.is_cancelled() {
            return Err(TaskFlowError::Conflict(
                "control is shutting down; cannot start batch pre-download".into(),
            ));
        }
        let allow_pre = self.effective_include_prereleases(req.allow_prerelease);
        let (manifest, _from_cache) = self
            .resolve_manifest_with_source_ref(
                RepoRef::Handle(repo_handle),
                req.target_version.as_deref(),
                allow_pre,
            )
            .await?;

        let (all_nodes, active_jobs) = {
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            (
                lease.list_nodes().await?,
                lease.list_active_update_jobs().await?,
            )
        };
        let node_map: HashMap<String, WorkerNodeView> = all_nodes
            .into_iter()
            .map(|v| (v.node.node_id.clone(), v))
            .collect();
        let active_agent_targets: HashSet<String> = active_jobs
            .into_iter()
            .filter(|j| j.role == UpdateRole::Agent)
            .map(|j| j.target_id)
            .collect();

        let requested_ids: Vec<String> = if req.node_ids.is_empty() {
            let mut keys: Vec<String> = node_map.keys().cloned().collect();
            keys.sort();
            keys
        } else {
            let mut seen = HashSet::new();
            req.node_ids
                .into_iter()
                .filter(|id| seen.insert(id.clone()))
                .collect()
        };

        let target_norm = normalize_version_str(&manifest.version);
        let transport = self.transport();
        let mut triggered = Vec::new();
        let mut already_staged = Vec::new();
        let mut skipped = Vec::new();
        let mut plans = Vec::new();

        for node_id in requested_ids {
            let Some(view) = node_map.get(&node_id) else {
                skipped.push(SkippedNodeUpdate {
                    node_id,
                    reason: "node not found".to_string(),
                });
                continue;
            };
            if active_agent_targets.contains(&node_id) {
                skipped.push(SkippedNodeUpdate {
                    node_id,
                    reason: "node already has an active update job".to_string(),
                });
                continue;
            }
            let tunnel_ok = transport.is_tunnel_connected(&node_id).await;
            let (platform, hosting_mode) =
                match self.validate_node_prestage_eligible(view, tunnel_ok).await {
                    Ok(v) => v,
                    Err(err) => {
                        skipped.push(SkippedNodeUpdate {
                            node_id,
                            reason: err.to_string(),
                        });
                        continue;
                    }
                };
            let entry =
                match self.check_node_prestage_manifest_eligibility(view, &platform, &manifest) {
                    Ok(e) => e,
                    Err(err) => {
                        skipped.push(SkippedNodeUpdate {
                            node_id,
                            reason: err.to_string(),
                        });
                        continue;
                    }
                };
            let already_has_target = view.node.host_info.staged_artifacts.iter().any(|s| {
                normalize_version_str(&s.version) == target_norm
                    && s.sha256.trim().eq_ignore_ascii_case(&entry.sha256)
            });
            if already_has_target {
                already_staged.push(node_id);
                continue;
            }

            let job_id = format!(
                "UPD-{}-{}",
                Utc::now().format("%Y%m%d"),
                Uuid::new_v4().simple().to_string()[..6].to_uppercase()
            );
            let from_version =
                normalize_version_str(view.node.host_info.agent_version.trim()).to_string();
            let now_str = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
            let job = UpdateJob {
                job_id: job_id.clone(),
                role: UpdateRole::Agent,
                target_id: node_id.clone(),
                from_version,
                to_version: manifest.version.clone(),
                platform: platform.clone(),
                hosting_mode,
                status: UpdateJobStatus::Pending,
                package_sha256: entry.sha256.clone(),
                backup_path: None,
                restore_admin_status: None,
                error_detail: None,
                started_at: now_str.clone(),
                finished_at: None,
                rollout_id: None,
                progress_pct: Some(0),
                downloaded_bytes: Some(0),
                total_bytes: (entry.size_bytes > 0).then_some(entry.size_bytes),
                updated_at: Some(now_str),
                job_mode: UpdateJobMode::Prestage,
                artifact_source: None,
            };
            let cancel = self.register_job_cancel(&job_id).await;
            let create_res = {
                let lease = repo_handle
                    .acquire()
                    .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                lease.create_update_job(&job).await
            };
            match create_res {
                Ok(saved) => {
                    triggered.push(saved);
                    plans.push((node_id, job_id, platform, entry, cancel));
                }
                Err(err) => {
                    self.unregister_job_cancel(&job_id).await;
                    skipped.push(SkippedNodeUpdate {
                        node_id,
                        reason: err.to_string(),
                    });
                }
            }
        }

        if !plans.is_empty() {
            let sem = Arc::new(Semaphore::new(
                req.max_concurrency.unwrap_or(4).clamp(1, 8) as usize
            ));
            let coord = self.clone();
            let rh = repo_handle.clone();
            let mf = manifest;
            let base_url = control_base_url.to_string();
            let join = tokio::spawn(async move {
                join_all(plans.into_iter().map(
                    |(node_id, job_id, platform, entry, job_cancel)| {
                        let coord = coord.clone();
                        let rh = rh.clone();
                        let mf = mf.clone();
                        let base_url = base_url.clone();
                        let sem = sem.clone();
                        async move {
                            let permit = tokio::select! {
                                _ = job_cancel.cancelled() => None,
                                p = sem.acquire_owned() => p.ok(),
                            };
                            let Some(_permit) = permit else {
                                let _ =
                                    repo_cancel_job(&rh, &job_id, "node pre-download cancelled")
                                        .await;
                                coord.unregister_job_cancel(&job_id).await;
                                return;
                            };
                            coord
                                .run_standalone_prestage_job(
                                    rh, node_id, job_id, platform, mf, entry, allow_pre, base_url,
                                    job_cancel,
                                )
                                .await;
                        }
                    },
                ))
                .await;
            });
            let mut guard = self.bg_tasks.lock().await;
            guard.retain(|h| !h.is_finished());
            guard.push(join);
        }

        Ok(BatchPrestageNodesResponse {
            triggered,
            already_staged,
            skipped,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_standalone_prestage_job(
        &self,
        repo_handle: ServiceHandle<TaskFlowRepo>,
        node_id: String,
        job_id: String,
        platform: String,
        manifest: ReleaseManifest,
        entry: ArtifactEntry,
        allow_pre: bool,
        control_base_url: String,
        job_cancel: CancellationToken,
    ) {
        let _finish = async {
            if job_cancel.is_cancelled() {
                let _ = repo_cancel_job(&repo_handle, &job_id, "node pre-download cancelled").await;
                return;
            }
            let entered_downloading = repo_update_progress(
                &repo_handle,
                &job_id,
                Some(UpdateJobStatus::Downloading),
                Some(0),
                Some(0),
                (entry.size_bytes > 0).then_some(entry.size_bytes),
                None,
            )
            .await
            .unwrap_or(false);
            if !entered_downloading || job_cancel.is_cancelled() {
                return;
            }

            let prog_done = Arc::new(AtomicU64::new(0));
            let prog_total = Arc::new(AtomicU64::new(entry.size_bytes));
            let done_cb = prog_done.clone();
            let total_cb = prog_total.clone();
            let dl_fut = self.ensure_cached_artifact_with_source_ref(
                RepoRef::Handle(&repo_handle),
                Some(&manifest.version),
                allow_pre,
                &platform,
                UpdateRole::Agent,
                move |done, total| {
                    done_cb.store(done, AtomicOrdering::Relaxed);
                    if total > 0 {
                        total_cb.store(total, AtomicOrdering::Relaxed);
                    }
                },
            );
            tokio::pin!(dl_fut);
            let mut ticker = tokio::time::interval(Duration::from_millis(500));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_done = 0u64;
            let mut ticks = 0u32;
            let (cached_manifest, _cached_path, fresh_entry, artifact_source) = loop {
                tokio::select! {
                    _ = job_cancel.cancelled() => {
                        let _ = repo_cancel_job(&repo_handle, &job_id, "node pre-download cancelled").await;
                        return;
                    }
                    r = &mut dl_fut => match r {
                        Ok(v) => break v,
                        Err(err) => {
                            let msg = err.to_string();
                            let _ = repo_finish_job(&repo_handle, &job_id, UpdateJobStatus::Failed, Some(&msg)).await;
                            return;
                        }
                    },
                    _ = ticker.tick() => {
                        ticks += 1;
                        let done = prog_done.load(AtomicOrdering::Relaxed);
                        let total = prog_total.load(AtomicOrdering::Relaxed);
                        if done > last_done || ticks >= 6 {
                            last_done = done;
                            ticks = 0;
                            let pct = compute_progress_pct(done, total);
                            if !repo_update_progress(
                                &repo_handle,
                                &job_id,
                                Some(UpdateJobStatus::Downloading),
                                pct,
                                Some(done),
                                (total > 0).then_some(total),
                                None,
                            )
                            .await
                            .unwrap_or(false)
                            {
                                return;
                            }
                        }
                    }
                }
            };

            if !fresh_entry.sha256.eq_ignore_ascii_case(&entry.sha256) {
                let _ = repo_update_job_sha256(&repo_handle, &job_id, &fresh_entry.sha256).await;
            }
            if job_cancel.is_cancelled() {
                let _ = repo_cancel_job(&repo_handle, &job_id, "node pre-download cancelled").await;
                return;
            }
            let _ = repo_update_job_source(&repo_handle, &job_id, artifact_source).await;
            let entered_staging = repo_update_progress(
                &repo_handle,
                &job_id,
                Some(UpdateJobStatus::Staging),
                Some(0),
                Some(0),
                (fresh_entry.size_bytes > 0).then_some(fresh_entry.size_bytes),
                None,
            )
            .await
            .unwrap_or(false);
            if !entered_staging || job_cancel.is_cancelled() {
                return;
            }

            match self
                .execute_agent_prestage_strict(
                    &repo_handle,
                    &node_id,
                    &job_id,
                    &platform,
                    &cached_manifest,
                    &fresh_entry,
                    &control_base_url,
                    &job_cancel,
                )
                .await
            {
                Ok(PrestageStrictOutcome::Staged {
                    downloaded_bytes,
                    total_bytes,
                    already_staged,
                }) => {
                    if already_staged && artifact_source != ArtifactDownloadSource::ExternalDownload
                    {
                        let _ = repo_update_job_source(
                            &repo_handle,
                            &job_id,
                            ArtifactDownloadSource::AgentPrestaged,
                        )
                        .await;
                    }
                    let final_total = if total_bytes > 0 {
                        total_bytes
                    } else {
                        fresh_entry.size_bytes
                    };
                    let _ = repo_update_progress(
                        &repo_handle,
                        &job_id,
                        Some(UpdateJobStatus::Succeeded),
                        Some(100),
                        Some(downloaded_bytes),
                        (final_total > 0).then_some(final_total),
                        None,
                    )
                    .await;
                }
                Ok(PrestageStrictOutcome::AlreadyRunningTarget) => {
                    let _ = repo_update_progress(
                        &repo_handle,
                        &job_id,
                        Some(UpdateJobStatus::Succeeded),
                        Some(100),
                        None,
                        None,
                        Some("agent already running target version"),
                    )
                    .await;
                }
                Ok(PrestageStrictOutcome::Cancelled) => {
                    self.send_best_effort_stage_cancel(&node_id, &job_id).await;
                    let _ = repo_cancel_job(&repo_handle, &job_id, "node pre-download cancelled")
                        .await;
                }
                Err(msg) => {
                    let _ = repo_finish_job(
                        &repo_handle,
                        &job_id,
                        UpdateJobStatus::Failed,
                        Some(&msg),
                    )
                    .await;
                }
            }
        }
        .await;
        self.unregister_job_cancel(&job_id).await;
    }

    async fn send_best_effort_stage_cancel(&self, node_id: &str, job_id: &str) {
        let transport = self.transport();
        let _ = transport
            .delete(
                node_id,
                &format!("/agent/v1/upgrade/stage/{job_id}"),
                Some(Duration::from_secs(5)),
            )
            .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_agent_prestage_strict(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        node_id: &str,
        job_id: &str,
        platform: &str,
        manifest: &ReleaseManifest,
        entry: &ArtifactEntry,
        control_base_url: &str,
        cancel_token: &CancellationToken,
    ) -> Result<PrestageStrictOutcome, String> {
        if cancel_token.is_cancelled() {
            return Ok(PrestageStrictOutcome::Cancelled);
        }
        let transport = self.transport();
        if !transport.is_tunnel_connected(node_id).await {
            return Err(format!("node {node_id} reverse tunnel is offline"));
        }
        let pkg_url = self
            .build_agent_pkg_url(node_id, &manifest.version, platform, control_base_url)
            .await;
        if cancel_token.is_cancelled() {
            return Ok(PrestageStrictOutcome::Cancelled);
        }
        let stage_req = AgentUpgradeStageRequest {
            job_id: job_id.to_string(),
            target_version: manifest.version.clone(),
            package_url: pkg_url,
            sha256: entry.sha256.clone(),
            expected_size_bytes: entry.size_bytes,
        };
        let resp = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => return Ok(PrestageStrictOutcome::Cancelled),
            r = transport.post_json(
                node_id,
                "/agent/v1/upgrade/stage",
                &stage_req,
                Some(Duration::from_secs(30)),
            ) => r.map_err(|e| format!("failed calling agent pre-stage endpoint: {e}"))?,
        };

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(format!(
                "agent pre-stage rejected with HTTP {status}: {body}"
            ));
        }
        let parsed: AgentUpgradeStageResponse = resp
            .json()
            .await
            .map_err(|e| format!("decode pre-stage response: {e}"))?;
        if parsed.already_running_target {
            return Ok(PrestageStrictOutcome::AlreadyRunningTarget);
        }
        if parsed.status == AgentUpgradeStageStatus::Staged {
            return Ok(PrestageStrictOutcome::Staged {
                downloaded_bytes: parsed.downloaded_bytes,
                total_bytes: parsed.total_bytes,
                already_staged: parsed.already_staged,
            });
        }
        if parsed.status == AgentUpgradeStageStatus::Failed {
            return Err(parsed.message);
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
        let mut last_pct: Option<u8> = None;
        let mut last_bytes: u64 = 0;
        let mut last_db_write = tokio::time::Instant::now();
        loop {
            if cancel_token.is_cancelled() {
                return Ok(PrestageStrictOutcome::Cancelled);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err("agent pre-stage timed out after 300s".into());
            }
            tokio::select! {
                _ = cancel_token.cancelled() => return Ok(PrestageStrictOutcome::Cancelled),
                _ = tokio::time::sleep(Duration::from_millis(400)) => {}
            }
            let Ok(poll_resp) = transport
                .get(
                    node_id,
                    &format!("/agent/v1/upgrade/stage/{job_id}"),
                    &[],
                    Some(Duration::from_secs(15)),
                )
                .await
            else {
                continue;
            };
            if poll_resp.status().is_client_error() {
                let status = poll_resp.status();
                let body = poll_resp.text().await.unwrap_or_default();
                return Err(format!(
                    "agent pre-stage status check returned HTTP {status}: {body}"
                ));
            }
            if !poll_resp.status().is_success() {
                continue;
            }
            let Ok(st) = poll_resp.json::<AgentUpgradeStageResponse>().await else {
                continue;
            };
            if st.already_running_target {
                return Ok(PrestageStrictOutcome::AlreadyRunningTarget);
            }
            match st.status {
                AgentUpgradeStageStatus::Staged => {
                    return Ok(PrestageStrictOutcome::Staged {
                        downloaded_bytes: st.downloaded_bytes,
                        total_bytes: st.total_bytes,
                        already_staged: st.already_staged,
                    });
                }
                AgentUpgradeStageStatus::Failed => return Err(st.message),
                AgentUpgradeStageStatus::Downloading | AgentUpgradeStageStatus::Idle => {
                    let pct = compute_progress_pct(st.downloaded_bytes, st.total_bytes);
                    let changed_pct = pct != last_pct;
                    let delta_bytes = st.downloaded_bytes.saturating_sub(last_bytes) >= 128 * 1024;
                    let elapsed_heartbeat = last_db_write.elapsed() >= Duration::from_secs(2);
                    if changed_pct || delta_bytes || elapsed_heartbeat {
                        last_pct = pct;
                        last_bytes = st.downloaded_bytes;
                        last_db_write = tokio::time::Instant::now();
                        let still_active = repo_update_progress(
                            repo_handle,
                            job_id,
                            Some(UpdateJobStatus::Staging),
                            pct,
                            Some(st.downloaded_bytes),
                            (st.total_bytes > 0).then_some(st.total_bytes),
                            None,
                        )
                        .await
                        .unwrap_or(true);
                        if !still_active {
                            return Ok(PrestageStrictOutcome::Cancelled);
                        }
                    }
                }
            }
        }
    }

    pub async fn cancel_job_with_handle(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        job_id: &str,
        reason: &str,
    ) -> TaskFlowResult<CancelUpdateJobResponse> {
        self.cancel_job_ref(RepoRef::Handle(repo_handle), job_id, reason)
            .await
    }

    pub async fn cancel_job(
        &self,
        repo: &TaskFlowRepo,
        job_id: &str,
        reason: &str,
    ) -> TaskFlowResult<CancelUpdateJobResponse> {
        self.cancel_job_ref(RepoRef::Direct(repo), job_id, reason)
            .await
    }

    async fn cancel_job_ref(
        &self,
        repo: RepoRef<'_>,
        job_id: &str,
        reason: &str,
    ) -> TaskFlowResult<CancelUpdateJobResponse> {
        let (job, restored_admin_status) = repo.borrow()?.cancel_update_job(job_id, reason).await?;
        if let Some(tok) = self.job_cancels.lock().await.get(job_id).cloned() {
            tok.cancel();
        }
        if job.role == UpdateRole::Agent {
            let coord = self.clone();
            let nid = job.target_id.clone();
            let jid = job.job_id.clone();
            tokio::spawn(async move {
                coord.send_best_effort_stage_cancel(&nid, &jid).await;
            });
        }
        Ok(CancelUpdateJobResponse {
            job,
            restored_admin_status,
        })
    }

    pub async fn cancel_rollout_with_handle(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        rollout_id: &str,
    ) -> TaskFlowResult<UpdateRollout> {
        self.cancel_rollout_ref(RepoRef::Handle(repo_handle), rollout_id)
            .await
    }

    pub async fn cancel_rollout(
        &self,
        repo: &TaskFlowRepo,
        rollout_id: &str,
    ) -> TaskFlowResult<UpdateRollout> {
        self.cancel_rollout_ref(RepoRef::Direct(repo), rollout_id)
            .await
    }

    async fn cancel_rollout_ref(
        &self,
        repo: RepoRef<'_>,
        rollout_id: &str,
    ) -> TaskFlowResult<UpdateRollout> {
        let existing = repo.borrow()?.get_update_rollout(rollout_id).await?;
        let cancel_state = self
            .rollout_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(rollout_id)
            .cloned();
        if let Some(st) = cancel_state {
            st.flag.store(true, AtomicOrdering::Release);
            st.token.cancel();
        }
        if !existing.status.is_terminal() {
            let jobs = repo.borrow()?.list_jobs_by_rollout(rollout_id).await?;
            for job in jobs {
                if matches!(
                    job.status,
                    UpdateJobStatus::Pending
                        | UpdateJobStatus::Downloading
                        | UpdateJobStatus::Staging
                        | UpdateJobStatus::Staged
                ) {
                    let _ = repo
                        .borrow()?
                        .cancel_update_job(&job.job_id, "rollout cancelled by operator")
                        .await;
                    if let Some(tok) = self.job_cancels.lock().await.get(&job.job_id).cloned() {
                        tok.cancel();
                    }
                }
            }
            let _ = repo
                .borrow()?
                .update_update_rollout_checked(
                    rollout_id,
                    UpdateRolloutStatus::Cancelled,
                    Some("rollout cancelled by operator"),
                )
                .await?;
        }
        repo.borrow()?.refresh_rollout_counters(rollout_id).await
    }

    async fn collect_rollout_retry_node_ids(
        repo: &TaskFlowRepo,
        rollout_id: &str,
    ) -> TaskFlowResult<(UpdateRollout, Vec<String>)> {
        let orig = repo.get_update_rollout(rollout_id).await?;
        let jobs = repo.list_jobs_by_rollout(rollout_id).await?;
        let mut seen = HashSet::new();
        let mut retry_ids = Vec::new();
        for job in jobs {
            if job.status != UpdateJobStatus::Succeeded && seen.insert(job.target_id.clone()) {
                retry_ids.push(job.target_id);
            }
        }
        for sk in &orig.skipped {
            if seen.insert(sk.node_id.clone()) {
                retry_ids.push(sk.node_id.clone());
            }
        }
        Ok((orig, retry_ids))
    }

    pub async fn retry_failed_rollout(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        rollout_id: &str,
        control_base_url: &str,
    ) -> TaskFlowResult<BatchNodeUpdateResponse> {
        self.batch_apply_node_updates(
            repo_handle,
            BatchNodeUpdateRequest {
                node_ids: vec![],
                target_version: None,
                allow_prerelease: None,
                strategy: None,
                max_concurrency: None,
                failed_from_rollout_id: Some(rollout_id.to_string()),
                retry_failed_only: true,
            },
            control_base_url,
        )
        .await
    }

    pub async fn batch_apply_node_updates(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        req: BatchNodeUpdateRequest,
        control_base_url: &str,
    ) -> TaskFlowResult<BatchNodeUpdateResponse> {
        if self.shutdown_cancel.is_cancelled() {
            return Err(TaskFlowError::Conflict(
                "control is shutting down; cannot start batch update rollout".into(),
            ));
        }

        let _create_guard = self.rollout_create_lock.lock().await;
        let (active_rollout, retry_source) = {
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let active_rollout = lease.get_active_update_rollout().await?;
            if let Some(ref rlt) = active_rollout {
                return Err(TaskFlowError::Conflict(format!(
                    "another rollout {} is already active ({:?})",
                    rlt.rollout_id, rlt.status
                )));
            }
            let retry_source = if let Some(ref src_rid) = req.failed_from_rollout_id {
                let (orig, failed_ids) =
                    Self::collect_rollout_retry_node_ids(&lease, src_rid).await?;
                if failed_ids.is_empty() {
                    return Err(TaskFlowError::Conflict(format!(
                        "rollout {src_rid} has no failed or skipped nodes to retry"
                    )));
                }
                Some((orig, failed_ids))
            } else {
                None
            };
            (active_rollout, retry_source)
        };
        let _ = active_rollout;

        let effective_target_version = req
            .target_version
            .clone()
            .or_else(|| retry_source.as_ref().map(|(o, _)| o.target_version.clone()));
        let effective_strategy = req
            .strategy
            .or_else(|| retry_source.as_ref().map(|(o, _)| o.strategy))
            .unwrap_or(RolloutStrategy::CanaryThenParallel);
        let effective_max_concurrency = req
            .max_concurrency
            .or_else(|| retry_source.as_ref().map(|(o, _)| o.max_concurrency))
            .unwrap_or(3)
            .clamp(1, 8);
        let allow_pre = self.effective_include_prereleases(req.allow_prerelease);

        let (manifest, _from_cache) = self
            .resolve_manifest_with_source_ref(
                RepoRef::Handle(repo_handle),
                effective_target_version.as_deref(),
                allow_pre,
            )
            .await?;

        if !manifest.min_compatible_control_version.trim().is_empty()
            && compare_semver_str(
                env!("CARGO_PKG_VERSION"),
                &manifest.min_compatible_control_version,
            ) == Ordering::Less
        {
            return Err(TaskFlowError::Conflict(format!(
                "请先升级控制面至 v{} 或以上版本，再批量升级计算节点",
                manifest.min_compatible_control_version
            )));
        }

        let (all_nodes, active_jobs) = {
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let all_nodes = lease.list_nodes().await?;
            let active_jobs = lease.list_active_update_jobs().await?;
            (all_nodes, active_jobs)
        };

        let node_map: HashMap<String, WorkerNodeView> = all_nodes
            .into_iter()
            .map(|v| (v.node.node_id.clone(), v))
            .collect();
        let active_agent_targets: HashSet<String> = active_jobs
            .into_iter()
            .filter(|j| j.role == UpdateRole::Agent)
            .map(|j| j.target_id)
            .collect();

        let requested_ids: Vec<String> = if let Some((_, failed_ids)) = retry_source {
            failed_ids
        } else if req.node_ids.is_empty() {
            let mut keys: Vec<String> = node_map.keys().cloned().collect();
            keys.sort();
            keys
        } else {
            let mut seen = HashSet::new();
            req.node_ids
                .into_iter()
                .filter(|id| seen.insert(id.clone()))
                .collect()
        };

        let transport = self.transport();
        let mut eligible: Vec<RolloutNodePlan> = Vec::new();
        let mut skipped: Vec<SkippedNodeUpdate> = Vec::new();
        let mut platform_summary: BTreeMap<String, u32> = BTreeMap::new();

        for node_id in requested_ids {
            let Some(view) = node_map.get(&node_id) else {
                skipped.push(SkippedNodeUpdate {
                    node_id,
                    reason: "node not found".to_string(),
                });
                continue;
            };
            if active_agent_targets.contains(&node_id) {
                skipped.push(SkippedNodeUpdate {
                    node_id,
                    reason: "node already has an active update job".to_string(),
                });
                continue;
            }
            let tunnel_ok = transport.is_tunnel_connected(&node_id).await;
            let busy_ws = if view.busy_workspace_count > 0 {
                let lease = repo_handle
                    .acquire()
                    .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                lease
                    .list_busy_workspaces_for_node(&node_id)
                    .await
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let (platform, hosting_mode) =
                match self.validate_node_upgrade_eligible(view, tunnel_ok, &busy_ws) {
                    Ok(v) => v,
                    Err(err) => {
                        skipped.push(SkippedNodeUpdate {
                            node_id,
                            reason: err.to_string(),
                        });
                        continue;
                    }
                };
            let (entry, restore_admin) =
                match self.check_node_manifest_eligibility(view, &platform, &manifest) {
                    Ok(v) => v,
                    Err(err) => {
                        skipped.push(SkippedNodeUpdate {
                            node_id,
                            reason: err.to_string(),
                        });
                        continue;
                    }
                };
            let hi = &view.node.host_info;
            let from_version = normalize_version_str(hi.agent_version.trim()).to_string();
            let job_id = format!(
                "UPD-{}-{}",
                Utc::now().format("%Y%m%d"),
                Uuid::new_v4().simple().to_string()[..6].to_uppercase()
            );
            *platform_summary.entry(platform.clone()).or_insert(0) += 1;
            eligible.push(RolloutNodePlan {
                node_id,
                job_id,
                platform,
                hosting_mode,
                from_version,
                prev_admin: view.node.admin_status,
                restore_admin,
                supports_prestage: hi.supports_upgrade_prestage,
                entry,
            });
        }

        if eligible.is_empty() {
            return Ok(BatchNodeUpdateResponse {
                triggered: vec![],
                skipped,
                rollout: None,
            });
        }

        let rollout_id = format!(
            "RLT-{}-{}",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4().simple().to_string()[..6].to_uppercase()
        );
        let now_str = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();

        let (created_rollout, triggered, final_eligible, final_skipped) = {
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            if let Some(ref rlt) = lease.get_active_update_rollout().await? {
                return Err(TaskFlowError::Conflict(format!(
                    "another rollout {} is already active ({:?})",
                    rlt.rollout_id, rlt.status
                )));
            }
            let rollout_record = UpdateRollout {
                rollout_id: rollout_id.clone(),
                target_version: manifest.version.clone(),
                strategy: effective_strategy,
                max_concurrency: effective_max_concurrency,
                status: UpdateRolloutStatus::Prefetching,
                total_nodes: eligible.len() as u32,
                succeeded_nodes: 0,
                failed_nodes: 0,
                skipped_nodes: skipped.len() as u32,
                in_progress_nodes: eligible.len() as u32,
                platform_summary: platform_summary.clone(),
                skipped: skipped.clone(),
                error_detail: None,
                created_at: now_str.clone(),
                updated_at: now_str.clone(),
                finished_at: None,
            };
            lease.create_update_rollout(&rollout_record).await?;

            let mut triggered = Vec::with_capacity(eligible.len());
            let mut active_plans = Vec::with_capacity(eligible.len());
            for plan in eligible {
                let job = UpdateJob {
                    job_id: plan.job_id.clone(),
                    role: UpdateRole::Agent,
                    target_id: plan.node_id.clone(),
                    from_version: plan.from_version.clone(),
                    to_version: manifest.version.clone(),
                    platform: plan.platform.clone(),
                    hosting_mode: plan.hosting_mode,
                    status: UpdateJobStatus::Pending,
                    package_sha256: plan.entry.sha256.clone(),
                    backup_path: None,
                    restore_admin_status: Some(plan.restore_admin.as_str().to_string()),
                    error_detail: None,
                    started_at: now_str.clone(),
                    finished_at: None,
                    rollout_id: Some(rollout_id.clone()),
                    progress_pct: Some(0),
                    downloaded_bytes: Some(0),
                    total_bytes: (plan.entry.size_bytes > 0).then_some(plan.entry.size_bytes),
                    updated_at: Some(now_str.clone()),
                    job_mode: UpdateJobMode::Upgrade,
                    artifact_source: None,
                };
                match lease.create_update_job(&job).await {
                    Ok(saved) => {
                        triggered.push(saved);
                        active_plans.push(plan);
                    }
                    Err(err) => {
                        skipped.push(SkippedNodeUpdate {
                            node_id: plan.node_id,
                            reason: err.to_string(),
                        });
                    }
                }
            }
            if active_plans.is_empty() {
                let _ = lease
                    .sync_rollout_plan_after_creation(&rollout_id, 0, &skipped, &BTreeMap::new())
                    .await;
                let settled = lease
                    .update_update_rollout_checked(
                        &rollout_id,
                        UpdateRolloutStatus::Failed,
                        Some("all target nodes failed rollout job creation"),
                    )
                    .await?
                    .unwrap_or(rollout_record);
                return Ok(BatchNodeUpdateResponse {
                    triggered: vec![],
                    skipped,
                    rollout: Some(settled),
                });
            }
            let mut final_platform_summary: BTreeMap<String, u32> = BTreeMap::new();
            for p in &active_plans {
                *final_platform_summary
                    .entry(p.platform.clone())
                    .or_insert(0) += 1;
            }
            let _ = lease
                .sync_rollout_plan_after_creation(
                    &rollout_id,
                    active_plans.len() as u32,
                    &skipped,
                    &final_platform_summary,
                )
                .await?;
            let refreshed = lease.refresh_rollout_counters(&rollout_id).await?;
            (refreshed, triggered, active_plans, skipped)
        };

        let cancel_state = RolloutCancelState {
            flag: Arc::new(AtomicBool::new(false)),
            token: self.shutdown_cancel.child_token(),
        };
        self.rollout_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(rollout_id.clone(), cancel_state.clone());

        let coord = self.clone();
        let handle_bg = repo_handle.clone();
        let control_base_bg = control_base_url.to_string();
        let rollout_id_bg = rollout_id.clone();
        let join = tokio::spawn(async move {
            coord
                .run_rollout_pipeline(
                    handle_bg,
                    rollout_id_bg,
                    manifest,
                    allow_pre,
                    effective_strategy,
                    effective_max_concurrency,
                    final_eligible,
                    control_base_bg,
                    cancel_state,
                )
                .await;
        });
        {
            let mut guard = self.bg_tasks.lock().await;
            guard.retain(|h| !h.is_finished());
            guard.push(join);
        }

        Ok(BatchNodeUpdateResponse {
            triggered,
            skipped: final_skipped,
            rollout: Some(created_rollout),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_rollout_pipeline(
        &self,
        repo_handle: ServiceHandle<TaskFlowRepo>,
        rollout_id: String,
        mut manifest: ReleaseManifest,
        allow_prerelease: bool,
        strategy: RolloutStrategy,
        max_concurrency: u32,
        plans: Vec<RolloutNodePlan>,
        control_base_url: String,
        cancel_state: RolloutCancelState,
    ) {
        let _cancel_guard = RolloutCancelDropGuard {
            cancels: self.rollout_cancels.clone(),
            rollout_id: rollout_id.clone(),
        };
        let cancel_flag = cancel_state.flag.clone();
        let cancel_token = cancel_state.token.clone();
        let mut runnable: Vec<RolloutNodePlan> = plans;

        // Phase 0: Parallel per-platform Control artifact prefetch with stale-manifest refresh & keepalive.
        let mut by_platform_jobs: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for p in &runnable {
            by_platform_jobs
                .entry(p.platform.clone())
                .or_default()
                .push(p.job_id.clone());
        }
        let platforms: Vec<(String, Vec<String>)> = by_platform_jobs.into_iter().collect();

        for p in &runnable {
            let _ = repo_update_progress(
                &repo_handle,
                &p.job_id,
                Some(UpdateJobStatus::Downloading),
                Some(0),
                Some(0),
                (p.entry.size_bytes > 0).then_some(p.entry.size_bytes),
                None,
            )
            .await;
        }

        let prefetch_results = join_all(platforms.into_iter().map(|(platform, job_ids)| {
            let coord = self.clone();
            let rh = repo_handle.clone();
            let mf_ver = manifest.version.clone();
            let tok = cancel_token.clone();
            async move {
                let prog_done = Arc::new(AtomicU64::new(0));
                let prog_total = Arc::new(AtomicU64::new(0));
                let done_cb = prog_done.clone();
                let total_cb = prog_total.clone();
                let dl_res = {
                    let dl_fut = coord.ensure_cached_artifact_with_source_ref(
                        RepoRef::Handle(&rh),
                        Some(&mf_ver),
                        allow_prerelease,
                        &platform,
                        UpdateRole::Agent,
                        move |done, total| {
                            done_cb.store(done, AtomicOrdering::Relaxed);
                            if total > 0 {
                                total_cb.store(total, AtomicOrdering::Relaxed);
                            }
                        },
                    );
                    tokio::pin!(dl_fut);
                    let mut ticker = tokio::time::interval(Duration::from_secs(1));
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    let mut last_done = 0u64;
                    let mut ticks = 0u32;
                    loop {
                        tokio::select! {
                            _ = tok.cancelled() => {
                                break Err(TaskFlowError::Conflict("rollout cancelled during prefetch".into()));
                            }
                            r = &mut dl_fut => {
                                break r.map(|(fresh_mf, _p, entry, src)| (fresh_mf, entry, src));
                            }
                            _ = ticker.tick() => {
                                ticks += 1;
                                let done = prog_done.load(AtomicOrdering::Relaxed);
                                let total = prog_total.load(AtomicOrdering::Relaxed);
                                if done > last_done || ticks >= 5 {
                                    last_done = done;
                                    ticks = 0;
                                    let pct = compute_progress_pct(done, total);
                                    for jid in &job_ids {
                                        let _ = repo_update_progress(
                                            &rh,
                                            jid,
                                            Some(UpdateJobStatus::Downloading),
                                            pct,
                                            Some(done),
                                            (total > 0).then_some(total),
                                            None,
                                        ).await;
                                    }
                                }
                            }
                        }
                    }
                };
                (platform, dl_res)
            }
        }))
        .await;

        let mut failed_platforms: HashMap<String, String> = HashMap::new();
        let mut fresh_entries: HashMap<String, (ArtifactEntry, ArtifactDownloadSource)> =
            HashMap::new();
        for (platform, res) in prefetch_results {
            match res {
                Ok((fresh_mf, entry, src)) => {
                    if fresh_mf.published_at != manifest.published_at {
                        manifest = fresh_mf;
                    }
                    fresh_entries.insert(platform, (entry, src));
                }
                Err(err) => {
                    failed_platforms.insert(platform, err.to_string());
                }
            }
        }

        if cancel_flag.load(AtomicOrdering::Acquire) || cancel_token.is_cancelled() {
            self.finish_cancelled_rollout(&repo_handle, &rollout_id, &runnable)
                .await;
            return;
        }

        let mut next_runnable = Vec::with_capacity(runnable.len());
        for mut plan in runnable {
            if let Some(err_msg) = failed_platforms.get(&plan.platform) {
                let _ = repo_finish_job(
                    &repo_handle,
                    &plan.job_id,
                    UpdateJobStatus::Failed,
                    Some(err_msg),
                )
                .await;
            } else {
                if let Some((e, src)) = fresh_entries.get(&plan.platform) {
                    if !e.sha256.eq_ignore_ascii_case(&plan.entry.sha256) {
                        let _ = repo_update_job_sha256(&repo_handle, &plan.job_id, &e.sha256).await;
                    }
                    let _ = repo_update_job_source(&repo_handle, &plan.job_id, *src).await;
                    plan.entry = e.clone();
                }
                let _ = repo_update_progress(
                    &repo_handle,
                    &plan.job_id,
                    Some(UpdateJobStatus::Pending),
                    Some(100),
                    Some(plan.entry.size_bytes),
                    (plan.entry.size_bytes > 0).then_some(plan.entry.size_bytes),
                    None,
                )
                .await;
                next_runnable.push(plan);
            }
        }
        runnable = next_runnable;
        let _ = repo_refresh_rollout(&repo_handle, &rollout_id).await;

        if cancel_flag.load(AtomicOrdering::Acquire) || cancel_token.is_cancelled() {
            self.finish_cancelled_rollout(&repo_handle, &rollout_id, &runnable)
                .await;
            return;
        }

        // Phase 1: Concurrent Agent pre-staging while nodes stay ONLINE.
        let mut prestage_failed_platforms: HashSet<String> = HashSet::new();
        if !runnable.is_empty() {
            let Ok(Some(_)) = repo_set_rollout_status_checked(
                &repo_handle,
                &rollout_id,
                UpdateRolloutStatus::Staging,
                None,
            )
            .await
            else {
                self.finish_cancelled_rollout(&repo_handle, &rollout_id, &runnable)
                    .await;
                return;
            };

            let stage_sem = Arc::new(Semaphore::new((max_concurrency as usize * 2).clamp(2, 6)));
            let stage_results = join_all(runnable.into_iter().map(|plan| {
                let coord = self.clone();
                let rh = repo_handle.clone();
                let mf = manifest.clone();
                let base_url = control_base_url.clone();
                let sem = stage_sem.clone();
                let cf = cancel_flag.clone();
                let ct = cancel_token.clone();
                async move {
                    if let Ok(job) = repo_get_job(&rh, &plan.job_id).await
                        && job.status.is_terminal()
                    {
                        return (plan, StagePhaseOutcome::AlreadyTerminal);
                    }
                    if !plan.supports_prestage
                        || cf.load(AtomicOrdering::Acquire)
                        || ct.is_cancelled()
                    {
                        return (plan, StagePhaseOutcome::Continue);
                    }
                    let permit_res = tokio::select! {
                        _ = ct.cancelled() => None,
                        p = sem.clone().acquire_owned() => p.ok(),
                    };
                    let Some(_permit) = permit_res else {
                        return (plan, StagePhaseOutcome::Continue);
                    };
                    if cf.load(AtomicOrdering::Acquire) || ct.is_cancelled() {
                        return (plan, StagePhaseOutcome::Continue);
                    }
                    let outcome = coord
                        .run_node_prestage_phase(&rh, &plan, &mf, &base_url, &cf, &ct)
                        .await;
                    (plan, outcome)
                }
            }))
            .await;

            let mut phase2_runnable = Vec::new();
            for (plan, outcome) in stage_results {
                match outcome {
                    StagePhaseOutcome::Continue => phase2_runnable.push(plan),
                    StagePhaseOutcome::AlreadyTerminal => {}
                    StagePhaseOutcome::AlreadyAtTarget => {
                        let _ = repo_update_progress(
                            &repo_handle,
                            &plan.job_id,
                            Some(UpdateJobStatus::Succeeded),
                            Some(100),
                            None,
                            None,
                            Some("agent already running target version during pre-stage"),
                        )
                        .await;
                    }
                    StagePhaseOutcome::Failed(err_msg) => {
                        prestage_failed_platforms.insert(plan.platform.clone());
                        let _ = repo_finish_job(
                            &repo_handle,
                            &plan.job_id,
                            UpdateJobStatus::Failed,
                            Some(&err_msg),
                        )
                        .await;
                    }
                }
            }
            if strategy == RolloutStrategy::CanaryThenParallel
                && !prestage_failed_platforms.is_empty()
            {
                let mut filtered = Vec::with_capacity(phase2_runnable.len());
                for plan in phase2_runnable {
                    if prestage_failed_platforms.contains(&plan.platform) {
                        let _ = repo_cancel_job(
                            &repo_handle,
                            &plan.job_id,
                            "同平台预缓存阶段存在失败节点，已自动熔断剩余节点",
                        )
                        .await;
                    } else {
                        filtered.push(plan);
                    }
                }
                phase2_runnable = filtered;
            }
            runnable = phase2_runnable;
            let _ = repo_refresh_rollout(&repo_handle, &rollout_id).await;
        }

        if cancel_flag.load(AtomicOrdering::Acquire) || cancel_token.is_cancelled() {
            self.finish_cancelled_rollout(&repo_handle, &rollout_id, &runnable)
                .await;
            return;
        }

        // Phase 2: Platform-grouped Canary-then-Parallel / Parallel switchover.
        if !runnable.is_empty() {
            let Ok(Some(_)) = repo_set_rollout_status_checked(
                &repo_handle,
                &rollout_id,
                UpdateRolloutStatus::Rolling,
                None,
            )
            .await
            else {
                self.finish_cancelled_rollout(&repo_handle, &rollout_id, &runnable)
                    .await;
                return;
            };

            let mut by_platform: BTreeMap<String, Vec<RolloutNodePlan>> = BTreeMap::new();
            for plan in runnable {
                by_platform
                    .entry(plan.platform.clone())
                    .or_default()
                    .push(plan);
            }

            let global_sem = Arc::new(Semaphore::new(max_concurrency.max(1) as usize));
            join_all(by_platform.into_values().map(|mut group| {
                let coord = self.clone();
                let rh = repo_handle.clone();
                let mf = manifest.clone();
                let base_url = control_base_url.clone();
                let sem = global_sem.clone();
                let cf = cancel_flag.clone();
                let ct = cancel_token.clone();
                async move {
                    if strategy == RolloutStrategy::CanaryThenParallel && group.len() > 1 {
                        let canary = group.remove(0);
                        let canary_status = coord
                            .run_node_switchover_phase(&rh, &canary, &mf, &base_url, &sem, &cf, &ct)
                            .await;
                        if canary_status != UpdateJobStatus::Succeeded {
                            for rem in group {
                                let _ = repo_cancel_job(
                                    &rh,
                                    &rem.job_id,
                                    "同平台金丝雀节点升级失败，已自动熔断剩余节点",
                                )
                                .await;
                            }
                            return;
                        }
                    }

                    join_all(group.into_iter().map(|plan| {
                        let coord = coord.clone();
                        let rh = rh.clone();
                        let mf = mf.clone();
                        let base_url = base_url.clone();
                        let sem = sem.clone();
                        let cf = cf.clone();
                        let ct = ct.clone();
                        async move {
                            let _ = coord
                                .run_node_switchover_phase(
                                    &rh, &plan, &mf, &base_url, &sem, &cf, &ct,
                                )
                                .await;
                        }
                    }))
                    .await;
                }
            }))
            .await;
        }

        if let Ok(counters) = repo_refresh_rollout(&repo_handle, &rollout_id).await
            && !counters.status.is_terminal()
        {
            let cancelled =
                cancel_flag.load(AtomicOrdering::Acquire) || cancel_token.is_cancelled();
            let (final_status, detail) = if cancelled {
                (UpdateRolloutStatus::Cancelled, Some("rollout cancelled"))
            } else if counters.failed_nodes == 0 && counters.succeeded_nodes > 0 {
                (UpdateRolloutStatus::Succeeded, None)
            } else if counters.succeeded_nodes > 0 && counters.failed_nodes > 0 {
                (
                    UpdateRolloutStatus::PartialFailed,
                    Some("partial rollout failure"),
                )
            } else if counters.failed_nodes > 0 {
                (
                    UpdateRolloutStatus::Failed,
                    Some("one or more rollout nodes failed"),
                )
            } else {
                (
                    UpdateRolloutStatus::Cancelled,
                    Some("all rollout jobs cancelled"),
                )
            };
            let _ =
                repo_set_rollout_status_checked(&repo_handle, &rollout_id, final_status, detail)
                    .await;
        }
    }

    async fn finish_cancelled_rollout(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        rollout_id: &str,
        remaining: &[RolloutNodePlan],
    ) {
        for plan in remaining {
            if let Ok(job) = repo_get_job(repo_handle, &plan.job_id).await
                && (job.status.is_terminal() || job.status == UpdateJobStatus::Restarting)
            {
                continue;
            }
            let _ = repo_cancel_job(repo_handle, &plan.job_id, "rollout cancelled").await;
        }
        let _ = repo_set_rollout_status_checked(
            repo_handle,
            rollout_id,
            UpdateRolloutStatus::Cancelled,
            Some("rollout cancelled"),
        )
        .await;
        let _ = repo_refresh_rollout(repo_handle, rollout_id).await;
    }

    async fn run_node_prestage_phase(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        plan: &RolloutNodePlan,
        manifest: &ReleaseManifest,
        control_base_url: &str,
        cancel_flag: &AtomicBool,
        cancel_token: &CancellationToken,
    ) -> StagePhaseOutcome {
        let transport = self.transport();
        if !transport.is_tunnel_connected(&plan.node_id).await {
            return StagePhaseOutcome::Continue;
        }

        let _ = repo_update_progress(
            repo_handle,
            &plan.job_id,
            Some(UpdateJobStatus::Staging),
            Some(0),
            Some(0),
            (plan.entry.size_bytes > 0).then_some(plan.entry.size_bytes),
            None,
        )
        .await;

        let pkg_url = self
            .build_agent_pkg_url(
                &plan.node_id,
                &manifest.version,
                &plan.platform,
                control_base_url,
            )
            .await;
        let stage_req = AgentUpgradeStageRequest {
            job_id: plan.job_id.clone(),
            target_version: manifest.version.clone(),
            package_url: pkg_url,
            sha256: plan.entry.sha256.clone(),
            expected_size_bytes: plan.entry.size_bytes,
        };
        let resp = match transport
            .post_json(
                &plan.node_id,
                "/agent/v1/upgrade/stage",
                &stage_req,
                Some(Duration::from_secs(30)),
            )
            .await
        {
            Ok(r) => r,
            Err(_) => {
                // Tunnel dropped or pre-stage unreachable -> degrade to Phase 2 check/switchover cleanly.
                let _ = repo_update_progress(
                    repo_handle,
                    &plan.job_id,
                    Some(UpdateJobStatus::Pending),
                    Some(0),
                    None,
                    None,
                    None,
                )
                .await;
                return StagePhaseOutcome::Continue;
            }
        };

        if resp.status() == StatusCode::NOT_FOUND {
            // Older Agent binary doesn't expose pre-stage routes yet; degrade to direct Phase 2 upgrade.
            let _ = repo_update_progress(
                repo_handle,
                &plan.job_id,
                Some(UpdateJobStatus::Pending),
                Some(0),
                None,
                None,
                None,
            )
            .await;
            return StagePhaseOutcome::Continue;
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return StagePhaseOutcome::Failed(format!(
                "agent pre-stage rejected with HTTP {status}: {body}"
            ));
        }

        let parsed: AgentUpgradeStageResponse = match resp.json().await {
            Ok(p) => p,
            Err(e) => return StagePhaseOutcome::Failed(format!("decode pre-stage response: {e}")),
        };
        if parsed.already_running_target {
            return StagePhaseOutcome::AlreadyAtTarget;
        }
        if parsed.status == AgentUpgradeStageStatus::Staged {
            let _ = repo_update_progress(
                repo_handle,
                &plan.job_id,
                Some(UpdateJobStatus::Staged),
                Some(100),
                Some(parsed.downloaded_bytes),
                (parsed.total_bytes > 0).then_some(parsed.total_bytes),
                None,
            )
            .await;
            return StagePhaseOutcome::Continue;
        }
        if parsed.status == AgentUpgradeStageStatus::Failed {
            return StagePhaseOutcome::Failed(parsed.message);
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
        let mut last_pct: Option<u8> = None;
        let mut last_bytes: u64 = 0;
        let mut last_db_write = tokio::time::Instant::now();
        loop {
            if cancel_flag.load(AtomicOrdering::Acquire) || cancel_token.is_cancelled() {
                return StagePhaseOutcome::Continue;
            }
            if tokio::time::Instant::now() >= deadline {
                return StagePhaseOutcome::Failed("agent pre-stage timed out after 300s".into());
            }
            tokio::select! {
                _ = cancel_token.cancelled() => return StagePhaseOutcome::Continue,
                _ = tokio::time::sleep(Duration::from_millis(400)) => {}
            }
            let Ok(poll_resp) = transport
                .get(
                    &plan.node_id,
                    &format!("/agent/v1/upgrade/stage/{}", plan.job_id),
                    &[],
                    Some(Duration::from_secs(15)),
                )
                .await
            else {
                continue;
            };
            if poll_resp.status() == StatusCode::NOT_FOUND || poll_resp.status().is_client_error() {
                let status = poll_resp.status();
                let body = poll_resp.text().await.unwrap_or_default();
                return StagePhaseOutcome::Failed(format!(
                    "agent pre-stage status check returned HTTP {status}: {body}"
                ));
            }
            if !poll_resp.status().is_success() {
                continue;
            }
            let Ok(st) = poll_resp.json::<AgentUpgradeStageResponse>().await else {
                continue;
            };
            if st.already_running_target {
                return StagePhaseOutcome::AlreadyAtTarget;
            }
            match st.status {
                AgentUpgradeStageStatus::Staged => {
                    let total = if st.total_bytes > 0 {
                        st.total_bytes
                    } else {
                        plan.entry.size_bytes
                    };
                    let _ = repo_update_progress(
                        repo_handle,
                        &plan.job_id,
                        Some(UpdateJobStatus::Staged),
                        Some(100),
                        Some(st.downloaded_bytes),
                        (total > 0).then_some(total),
                        None,
                    )
                    .await;
                    return StagePhaseOutcome::Continue;
                }
                AgentUpgradeStageStatus::Failed => {
                    return StagePhaseOutcome::Failed(st.message);
                }
                AgentUpgradeStageStatus::Downloading | AgentUpgradeStageStatus::Idle => {
                    let pct = compute_progress_pct(st.downloaded_bytes, st.total_bytes);
                    let changed_pct = pct != last_pct;
                    let delta_bytes = st.downloaded_bytes.saturating_sub(last_bytes) >= 128 * 1024;
                    let elapsed_heartbeat = last_db_write.elapsed() >= Duration::from_secs(2);
                    if changed_pct || delta_bytes || elapsed_heartbeat {
                        last_pct = pct;
                        last_bytes = st.downloaded_bytes;
                        last_db_write = tokio::time::Instant::now();
                        let _ = repo_update_progress(
                            repo_handle,
                            &plan.job_id,
                            Some(UpdateJobStatus::Staging),
                            pct,
                            Some(st.downloaded_bytes),
                            (st.total_bytes > 0).then_some(st.total_bytes),
                            None,
                        )
                        .await;
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_node_switchover_phase(
        &self,
        repo_handle: &ServiceHandle<TaskFlowRepo>,
        plan: &RolloutNodePlan,
        manifest: &ReleaseManifest,
        control_base_url: &str,
        sem: &Semaphore,
        cancel_flag: &AtomicBool,
        cancel_token: &CancellationToken,
    ) -> UpdateJobStatus {
        let permit_res = tokio::select! {
            _ = cancel_token.cancelled() => None,
            p = sem.acquire() => p.ok(),
        };
        let Some(_permit) = permit_res else {
            let _ = repo_cancel_job(repo_handle, &plan.job_id, "rollout cancelled").await;
            return UpdateJobStatus::Cancelled;
        };
        if cancel_flag.load(AtomicOrdering::Acquire) || cancel_token.is_cancelled() {
            let _ = repo_cancel_job(repo_handle, &plan.job_id, "rollout cancelled").await;
            return UpdateJobStatus::Cancelled;
        }

        // Check whether job was already settled (e.g. cancelled externally or during pre-stage).
        match repo_get_job(repo_handle, &plan.job_id).await {
            Ok(existing) if existing.status.is_terminal() => return existing.status,
            Err(_) => return UpdateJobStatus::Failed,
            Ok(_) => {}
        }

        let _target_guard = self
            .acquire_target_lock(UpdateRole::Agent, &plan.node_id)
            .await;
        let dispatch_res = self
            .dispatch_node_upgrade_switchover(
                RepoRef::Handle(repo_handle),
                NodeUpgradeSwitchoverArgs {
                    node_id: &plan.node_id,
                    job_id: &plan.job_id,
                    platform: &plan.platform,
                    manifest,
                    entry: &plan.entry,
                    control_base_url,
                },
            )
            .await;

        let dispatched = match dispatch_res {
            Ok(j) => j,
            Err(_) => {
                return repo_get_job(repo_handle, &plan.job_id)
                    .await
                    .map(|j| j.status)
                    .unwrap_or(UpdateJobStatus::Failed);
            }
        };
        if dispatched.status.is_terminal() {
            return dispatched.status;
        }

        // Wait for Agent restart heartbeat to settle Succeeded / RolledBack / Failed (short lease per poll).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(240);
        loop {
            if tokio::time::Instant::now() >= deadline {
                let marked_failed = repo_finish_job(
                    repo_handle,
                    &plan.job_id,
                    UpdateJobStatus::Failed,
                    Some("agent restart settlement timed out after 240s"),
                )
                .await
                .unwrap_or(false);
                if marked_failed {
                    let _ = repo_restore_admin(repo_handle, &plan.node_id, plan.prev_admin).await;
                    return UpdateJobStatus::Failed;
                }
                return repo_get_job(repo_handle, &plan.job_id)
                    .await
                    .map(|j| j.status)
                    .unwrap_or(UpdateJobStatus::Failed);
            }
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    match repo_get_job(repo_handle, &plan.job_id).await {
                        Ok(job) if job.status.is_terminal() => return job.status,
                        Ok(job) if job.status == UpdateJobStatus::Restarting => {
                            // Preserve Restarting status so reboot heartbeat settles cleanly.
                            return UpdateJobStatus::Restarting;
                        }
                        Ok(_) => {
                            let _ = repo_cancel_job(
                                repo_handle,
                                &plan.job_id,
                                "rollout cancelled while awaiting switchover",
                            )
                            .await;
                            return UpdateJobStatus::Cancelled;
                        }
                        Err(_) => return UpdateJobStatus::Failed,
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
            match repo_get_job(repo_handle, &plan.job_id).await {
                Ok(job) if job.status.is_terminal() => return job.status,
                Ok(job) => {
                    if cancel_flag.load(AtomicOrdering::Acquire) || cancel_token.is_cancelled() {
                        if job.status == UpdateJobStatus::Restarting {
                            return UpdateJobStatus::Restarting;
                        }
                        let _ = repo_cancel_job(
                            repo_handle,
                            &plan.job_id,
                            "rollout cancelled while awaiting switchover",
                        )
                        .await;
                        return UpdateJobStatus::Cancelled;
                    }
                }
                Err(_) => return UpdateJobStatus::Failed,
            }
        }
    }
}

struct RolloutCancelDropGuard {
    cancels: Arc<std::sync::Mutex<HashMap<String, RolloutCancelState>>>,
    rollout_id: String,
}

impl Drop for RolloutCancelDropGuard {
    fn drop(&mut self) {
        let mut guard = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.rollout_id);
    }
}

#[derive(Clone)]
struct RolloutNodePlan {
    node_id: String,
    job_id: String,
    platform: String,
    hosting_mode: HostingMode,
    from_version: String,
    prev_admin: NodeAdminStatus,
    restore_admin: NodeAdminStatus,
    supports_prestage: bool,
    entry: ArtifactEntry,
}

enum StagePhaseOutcome {
    Continue,
    AlreadyAtTarget,
    AlreadyTerminal,
    Failed(String),
}

enum PrestageStrictOutcome {
    Staged {
        downloaded_bytes: u64,
        total_bytes: u64,
        already_staged: bool,
    },
    AlreadyRunningTarget,
    Cancelled,
}

async fn repo_update_job_source(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    job_id: &str,
    source: ArtifactDownloadSource,
) -> TaskFlowResult<bool> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.update_job_artifact_source(job_id, source).await
}

fn compute_progress_pct(done: u64, total: u64) -> Option<u8> {
    if total == 0 {
        return None;
    }
    let pct = ((done.saturating_mul(100)) / total).min(100) as u8;
    Some(pct)
}

async fn repo_get_job(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    job_id: &str,
) -> TaskFlowResult<UpdateJob> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.get_update_job(job_id).await
}

async fn repo_update_job_sha256(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    job_id: &str,
    package_sha256: &str,
) -> TaskFlowResult<()> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease
        .update_job_package_sha256(job_id, package_sha256)
        .await
}

async fn repo_update_progress(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    job_id: &str,
    status: Option<UpdateJobStatus>,
    progress_pct: Option<u8>,
    downloaded_bytes: Option<u64>,
    total_bytes: Option<u64>,
    error_detail: Option<&str>,
) -> TaskFlowResult<bool> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease
        .update_job_progress(
            job_id,
            status,
            progress_pct,
            downloaded_bytes,
            total_bytes,
            error_detail,
        )
        .await
}

async fn repo_finish_job(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    job_id: &str,
    status: UpdateJobStatus,
    error_detail: Option<&str>,
) -> TaskFlowResult<bool> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease
        .update_job_status_checked(job_id, status, None, error_detail, true)
        .await
}

async fn repo_cancel_job(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    job_id: &str,
    reason: &str,
) -> TaskFlowResult<CancelUpdateJobResponse> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (job, restored_admin_status) = lease.cancel_update_job(job_id, reason).await?;
    Ok(CancelUpdateJobResponse {
        job,
        restored_admin_status,
    })
}

async fn repo_restore_admin(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    node_id: &str,
    prev_admin: NodeAdminStatus,
) -> TaskFlowResult<()> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    UpdateCoordinator::restore_node_admin_if_needed(&lease, node_id, prev_admin).await;
    Ok(())
}

async fn repo_refresh_rollout(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    rollout_id: &str,
) -> TaskFlowResult<UpdateRollout> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.refresh_rollout_counters(rollout_id).await
}

async fn repo_set_rollout_status_checked(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    rollout_id: &str,
    status: UpdateRolloutStatus,
    error_detail: Option<&str>,
) -> TaskFlowResult<Option<UpdateRollout>> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease
        .update_update_rollout_checked(rollout_id, status, error_detail)
        .await
}

#[derive(Debug, Clone)]
pub struct CachedPackageFile {
    pub path: PathBuf,
    pub filename: String,
    pub sha256: String,
    pub version: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct CachedPackage {
    pub bytes: Vec<u8>,
    pub filename: String,
    pub sha256: String,
    pub version: String,
}

async fn try_find_adjacent_agent_file(
    current_ver: &str,
) -> TaskFlowResult<Option<CachedPackageFile>> {
    let Ok(exe) = std::env::current_exe() else {
        return Ok(None);
    };
    let Some(dir) = exe.parent() else {
        return Ok(None);
    };
    let filename = if cfg!(windows) {
        "taskflow-agent.exe"
    } else {
        "taskflow-agent"
    };
    let candidate = dir.join(filename);
    if !candidate.is_file() {
        return Ok(None);
    }
    let path_bg = candidate.clone();
    let (sha256, size_bytes) =
        tokio::task::spawn_blocking(move || -> TaskFlowResult<(String, u64)> {
            let sha = sha256_file(&path_bg).map_err(TaskFlowError::Internal)?;
            let len = std::fs::metadata(&path_bg).map(|m| m.len()).map_err(|e| {
                TaskFlowError::Internal(format!("stat adjacent binary failed: {e}"))
            })?;
            Ok((sha, len))
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("hash task join failed: {e}")))??;
    Ok(Some(CachedPackageFile {
        path: candidate,
        filename: filename.to_string(),
        sha256,
        version: current_ver.to_string(),
        size_bytes,
    }))
}

pub fn extract_update_state_dir(comp_cfg: &modorch::config::CompositionConfig) -> PathBuf {
    if let Some(http_settings) = comp_cfg.modules.get("control-http") {
        if let Ok(val) = serde_json::to_value(&http_settings.config) {
            if let Some(s) = val
                .get("update")
                .and_then(|u| u.get("state_dir"))
                .and_then(|v| v.as_str())
            {
                if !s.trim().is_empty() {
                    return PathBuf::from(s);
                }
            }
        }
    }
    PathBuf::from(UpdateCoordinatorConfig::default().state_dir)
}

pub fn extract_database_url(comp_cfg: &modorch::config::CompositionConfig) -> String {
    if let Some(st) = comp_cfg.initiators.get("storage") {
        if let Ok(val) = serde_json::to_value(&st.config) {
            if let Some(s) = val.get("database_url").and_then(|v| v.as_str()) {
                if !s.trim().is_empty() {
                    return s.to_string();
                }
            }
        }
    }
    "sqlite://./data/taskflow.db".to_string()
}

fn release_has_manifest_asset(rel: &serde_json::Value) -> bool {
    rel.get("assets")
        .and_then(|v| v.as_array())
        .map(|assets| {
            assets.iter().any(|a| {
                a.get("name").and_then(|n| n.as_str()) == Some("release-manifest.json")
                    && a.get("browser_download_url")
                        .and_then(|u| u.as_str())
                        .is_some_and(|u| !u.trim().is_empty())
            })
        })
        .unwrap_or(false)
}

fn select_latest_github_release(releases: &[serde_json::Value]) -> Option<&serde_json::Value> {
    let non_draft: Vec<&serde_json::Value> = releases
        .iter()
        .filter(|r| !r.get("draft").and_then(|d| d.as_bool()).unwrap_or(false))
        .collect();
    if non_draft.is_empty() {
        return None;
    }

    let with_manifest: Vec<&serde_json::Value> = non_draft
        .iter()
        .copied()
        .filter(|r| release_has_manifest_asset(r))
        .collect();
    let candidates = if with_manifest.is_empty() {
        non_draft
    } else {
        with_manifest
    };

    candidates.into_iter().max_by(|a, b| {
        let tag_a = a.get("tag_name").and_then(|v| v.as_str()).unwrap_or("");
        let tag_b = b.get("tag_name").and_then(|v| v.as_str()).unwrap_or("");
        compare_semver(tag_a, tag_b)
            .then_with(|| {
                let pub_a = a.get("published_at").and_then(|v| v.as_str()).unwrap_or("");
                let pub_b = b.get("published_at").and_then(|v| v.as_str()).unwrap_or("");
                pub_a.cmp(pub_b)
            })
            .then_with(|| {
                let cre_a = a.get("created_at").and_then(|v| v.as_str()).unwrap_or("");
                let cre_b = b.get("created_at").and_then(|v| v.as_str()).unwrap_or("");
                cre_a.cmp(cre_b)
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_path_segment_blocks_traversal_and_separators() {
        assert!(validate_path_segment("version", "0.2.0").is_ok());
        assert!(validate_path_segment("platform", "linux-x86_64").is_ok());
        assert!(validate_path_segment("filename", "taskflow-agent.exe").is_ok());
        assert!(validate_path_segment("version", "").is_err());
        assert!(validate_path_segment("version", "..").is_err());
        assert!(validate_path_segment("filename", "../evil").is_err());
        assert!(validate_path_segment("filename", r"dir\file").is_err());
        assert!(validate_version_segment("current").is_ok());
        assert!(validate_version_segment("0.2.0-rc.71").is_ok());
        assert!(validate_version_segment("1.0.0+").is_err());
        assert!(validate_version_segment("not-semver").is_err());
    }

    #[test]
    fn validate_release_url_and_manifest_block_ssrf_cross_port_and_mismatched_tags() {
        let gh_base = "https://api.github.com";
        assert!(
            validate_release_url(
                "https://github.com/muidea/task-flow/releases/download/v0.2.0/taskflow-agent-linux-x86_64",
                "asset",
                gh_base
            )
            .is_ok()
        );
        assert!(
            validate_release_url("https://evil.example.com/payload", "asset", gh_base).is_err()
        );
        assert!(
            validate_release_url(
                "http://127.0.0.1:19080/internal",
                "asset",
                "http://127.0.0.1:18080"
            )
            .is_err()
        );
        assert!(
            validate_release_url(
                "http://127.0.0.1:18080/dl/agent",
                "asset",
                "http://127.0.0.1:18080"
            )
            .is_ok()
        );
        assert!(
            validate_release_url(
                "https://user:pass@github.com/muidea/task-flow",
                "asset",
                gh_base
            )
            .is_err()
        );
    }

    #[test]
    fn resolve_agent_package_base_url_respects_override_and_loopback() {
        assert_eq!(
            resolve_agent_package_base_url(Some("http://10.20.0.5:8080/"), "http://127.0.0.1:8080",),
            "http://10.20.0.5:8080"
        );
        assert_eq!(
            resolve_agent_package_base_url(None, "http://192.168.1.10:8080/"),
            "http://192.168.1.10:8080"
        );
        assert_eq!(
            resolve_agent_package_base_url(None, "http://127.0.0.1:19080"),
            "http://127.0.0.1:19080"
        );
    }

    #[tokio::test]
    async fn read_cached_package_current_routes_github_fetch_through_proxy() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();

        let fake_agent_bytes: &'static [u8] = b"fake-cross-platform-agent-binary";
        let fake_sha = sha256_bytes(fake_agent_bytes);
        let target_platform = if current_platform() == "linux-x86_64" {
            "windows-x86_64"
        } else {
            "linux-x86_64"
        };
        let target_filename = if target_platform == "windows-x86_64" {
            "taskflow-agent-windows-x86_64.exe"
        } else {
            "taskflow-agent-linux-x86_64"
        };
        let current_ver = env!("CARGO_PKG_VERSION").to_string();

        let manifest = ReleaseManifest {
            schema_version: "1.0".into(),
            repo: "muidea/task-flow".into(),
            tag: format!("v{current_ver}"),
            version: current_ver.clone(),
            prerelease: current_ver.contains('-'),
            published_at: "2026-12-04T00:00:00Z".into(),
            notes_url: String::new(),
            notes_summary: String::new(),
            min_compatible_control_version: current_ver.clone(),
            artifacts: BTreeMap::from([(
                target_platform.to_string(),
                PlatformArtifacts {
                    control: None,
                    agent: Some(ArtifactEntry {
                        filename: target_filename.into(),
                        url: format!("http://github-dl.invalid/{target_filename}"),
                        sha256: fake_sha.clone(),
                        size_bytes: fake_agent_bytes.len() as u64,
                    }),
                },
            )]),
        };
        let manifest_json = serde_json::to_vec(&manifest).unwrap();
        let release_obj = serde_json::json!({
            "tag_name": format!("v{current_ver}"),
            "draft": false,
            "prerelease": current_ver.contains('-'),
            "assets": [{
                "name": "release-manifest.json",
                "browser_download_url": "http://github-dl.invalid/release-manifest.json"
            }]
        });
        let releases_arr_json = serde_json::to_vec(&serde_json::json!([release_obj])).unwrap();
        let release_obj_json = serde_json::to_vec(&release_obj).unwrap();

        let srv = tokio::spawn(async move {
            let mut seen_targets = Vec::new();
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
                let req_text = String::from_utf8_lossy(&buf);
                let first_line = req_text.lines().next().unwrap_or("");
                let target = first_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("")
                    .to_string();
                seen_targets.push(target.clone());

                let (ctype, body): (&str, Vec<u8>) = if target.contains("/releases/latest") {
                    ("application/json", release_obj_json.clone())
                } else if target.contains("/releases") {
                    ("application/json", releases_arr_json.clone())
                } else if target.ends_with("/release-manifest.json") {
                    ("application/json", manifest_json.clone())
                } else if target.ends_with(target_filename) {
                    ("application/octet-stream", fake_agent_bytes.to_vec())
                } else {
                    panic!("unexpected proxied target: {first_line}");
                };

                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                sock.write_all(hdr.as_bytes()).await.unwrap();
                sock.write_all(&body).await.unwrap();
            }
            seen_targets
        });

        let tmp = tempfile::tempdir().unwrap();
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let cfg = UpdateCoordinatorConfig {
            github_api_base: "http://github-api.invalid".into(),
            cache_dir: tmp.path().join("cache").to_string_lossy().to_string(),
            backup_dir: tmp.path().join("backup").to_string_lossy().to_string(),
            state_dir: tmp.path().join("state").to_string_lossy().to_string(),
            update_http_proxy: Some(format!("http://{proxy_addr}")),
            ..Default::default()
        };
        let coord = UpdateCoordinator::new(
            cfg,
            HostingMode::Manual,
            None,
            Arc::new(RestartTrigger::new()),
        )
        .unwrap();

        let pkg = coord
            .read_cached_package(&repo, "current", target_platform, UpdateRole::Agent)
            .await
            .unwrap();
        assert_eq!(pkg.bytes, fake_agent_bytes);
        assert_eq!(pkg.sha256, fake_sha);
        assert_eq!(pkg.version, current_ver);

        let seen = srv.await.unwrap();
        assert_eq!(seen.len(), 3);
        assert!(seen[0].starts_with("http://github-api.invalid/repos/muidea/task-flow/releases"));
        assert_eq!(seen[1], "http://github-dl.invalid/release-manifest.json");
        assert!(seen[2].ends_with(target_filename));
    }

    #[test]
    fn select_latest_github_release_picks_highest_semver_regardless_of_api_order() {
        let mk_rel = |tag: &str, draft: bool, has_manifest: bool, published: &str| {
            let assets = if has_manifest {
                serde_json::json!([{
                    "name": "release-manifest.json",
                    "browser_download_url": format!("https://example.invalid/{tag}/release-manifest.json")
                }])
            } else {
                serde_json::json!([{
                    "name": "taskflow-control-linux-x86_64",
                    "browser_download_url": format!("https://example.invalid/{tag}/taskflow-control-linux-x86_64")
                }])
            };
            serde_json::json!({
                "tag_name": tag,
                "draft": draft,
                "published_at": published,
                "created_at": published,
                "assets": assets
            })
        };

        let live_order = vec![
            mk_rel("v0.2.0-rc.9", false, true, "2026-12-05T08:12:07Z"),
            mk_rel("v0.2.0-rc.8", false, true, "2026-12-05T02:58:56Z"),
            mk_rel("v0.2.0-rc.11", false, true, "2026-12-05T11:00:54Z"),
            mk_rel("v0.2.0-rc.10", false, true, "2026-12-05T09:17:04Z"),
            mk_rel("v0.2.0-rc.7", false, true, "2026-12-04T16:09:42Z"),
        ];
        assert_eq!(
            select_latest_github_release(&live_order)
                .and_then(|r| r.get("tag_name"))
                .and_then(|v| v.as_str()),
            Some("v0.2.0-rc.11")
        );

        let mut with_draft_and_unmanifested = live_order.clone();
        with_draft_and_unmanifested.insert(
            0,
            mk_rel("v0.2.0-rc.12", true, true, "2026-12-05T12:00:00Z"),
        );
        with_draft_and_unmanifested.insert(
            1,
            mk_rel("v0.2.0-rc.12", false, false, "2026-12-05T12:01:00Z"),
        );
        assert_eq!(
            select_latest_github_release(&with_draft_and_unmanifested)
                .and_then(|r| r.get("tag_name"))
                .and_then(|v| v.as_str()),
            Some("v0.2.0-rc.11")
        );

        let fallback_only = vec![
            mk_rel("v0.2.0-rc.9", false, false, "2026-12-05T08:12:07Z"),
            mk_rel("v0.2.0-rc.12", false, false, "2026-12-05T12:01:00Z"),
            mk_rel("v0.2.0-rc.10", false, false, "2026-12-05T09:17:04Z"),
        ];
        assert_eq!(
            select_latest_github_release(&fallback_only)
                .and_then(|r| r.get("tag_name"))
                .and_then(|v| v.as_str()),
            Some("v0.2.0-rc.12")
        );

        let mut with_stable = live_order;
        with_stable.push(mk_rel("v0.2.0", false, true, "2026-12-05T13:00:00Z"));
        assert_eq!(
            select_latest_github_release(&with_stable)
                .and_then(|r| r.get("tag_name"))
                .and_then(|v| v.as_str()),
            Some("v0.2.0")
        );
    }

    #[tokio::test]
    async fn legacy_agent_without_capability_flag_requires_drain_even_when_idle() {
        use taskflow_proto::{
            CreateNodeRequest, CreateWorkspaceRequest, GitRepoSource, HostInfo,
            InteractionTimeoutPolicy, MigrateWorkspaceRequest, MigrationMode, TaskPriority,
            WorkspaceRetentionPolicy, WorkspaceStatus,
        };

        let tmp = tempfile::TempDir::new().unwrap();
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let cfg = UpdateCoordinatorConfig {
            cache_dir: tmp.path().join("cache").to_string_lossy().to_string(),
            backup_dir: tmp.path().join("backup").to_string_lossy().to_string(),
            state_dir: tmp.path().join("state").to_string_lossy().to_string(),
            ..Default::default()
        };
        let coord = UpdateCoordinator::new(
            cfg,
            HostingMode::Manual,
            None,
            Arc::new(RestartTrigger::new()),
        )
        .unwrap();
        let test_hub = Arc::new(AgentTunnelHub::new());
        test_hub.register_dummy_connected_for_test("n-legacy").await;
        test_hub.register_dummy_connected_for_test("n-modern").await;
        coord.attach_test_hub(test_hub);

        let mk_node = |id: &str, supports: bool| CreateNodeRequest {
            node_id: Some(id.to_string()),
            name: id.to_string(),
            endpoint: format!("tunnel://{id}"),
            zone: "AZ-1".into(),
            capability_tags: vec![],
            max_slots: 4,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo {
                os_family: "linux".into(),
                arch: "x86_64".into(),
                agent_version: "0.2.0-rc.21".into(),
                supports_idle_inplace_upgrade: supports,
                ..Default::default()
            }),
        };

        repo.upsert_node(mk_node("n-legacy", false)).await.unwrap();
        repo.upsert_node(mk_node("n-modern", true)).await.unwrap();

        for (ws_id, nid) in [("WS-LEG", "n-legacy"), ("WS-MOD", "n-modern")] {
            let (ws, _) = repo
                .create_workspace(
                    CreateWorkspaceRequest {
                        workspace_id: Some(ws_id.into()),
                        name: ws_id.into(),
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
                        assigned_node_id: Some(nid.into()),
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
            let ord = repo
                .create_migration_order(
                    &ws.workspace_id,
                    &MigrateWorkspaceRequest {
                        target_node_id: Some(nid.into()),
                        mode: MigrationMode::ColdTakeover,
                        operator: "test".into(),
                        reason: "bind".into(),
                        force_takeover: false,
                    },
                )
                .await
                .unwrap();
            repo.atomic_handover_epoch(
                &ws.workspace_id,
                &ord.order_id,
                Some(nid),
                WorkspaceStatus::Idle,
            )
            .await
            .unwrap();
        }

        // Seed a newer manifest so update_available=true.
        repo.save_release_cache(&ReleaseManifest {
            schema_version: "1.0".into(),
            repo: "muidea/task-flow".into(),
            tag: "v99.0.0".into(),
            version: "99.0.0".into(),
            prerelease: false,
            published_at: "2026-12-06T00:00:00Z".into(),
            notes_url: String::new(),
            notes_summary: String::new(),
            min_compatible_control_version: "0.2.0-rc.21".into(),
            artifacts: BTreeMap::new(),
        })
        .await
        .unwrap();

        let status = coord.get_status(&repo).await.unwrap();
        let leg = status
            .nodes
            .iter()
            .find(|n| n.node_id == "n-legacy")
            .unwrap();
        assert_eq!(leg.hosted_task_count, 1);
        assert_eq!(leg.busy_task_count, 0);
        assert!(!leg.can_upgrade);
        assert!(leg.block_reason.as_deref().unwrap_or("").contains("旧版"));

        let mod_node = status
            .nodes
            .iter()
            .find(|n| n.node_id == "n-modern")
            .unwrap();
        assert_eq!(mod_node.hosted_task_count, 1);
        assert_eq!(mod_node.busy_task_count, 0);
        assert!(mod_node.can_upgrade);
        assert_eq!(mod_node.block_reason, None);

        let err = coord
            .apply_node_update(
                &repo,
                "n-legacy",
                TriggerNodeUpdateRequest::default(),
                "http://127.0.0.1:8080",
            )
            .await
            .unwrap_err();
        assert!(matches!(err, TaskFlowError::NodeBusy(_)), "{err:?}");
    }

    #[tokio::test]
    async fn paused_legacy_running_allows_upgrade_and_busy_reasons_surface_workspace_details() {
        use taskflow_proto::{
            CreateNodeRequest, CreateWorkspaceRequest, GitRepoSource, HostInfo,
            InteractionTimeoutPolicy, MigrateWorkspaceRequest, MigrationMode, TaskPriority,
            WorkspaceAction, WorkspaceRetentionPolicy, WorkspaceStatus,
        };

        let tmp = tempfile::TempDir::new().unwrap();
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let cfg = UpdateCoordinatorConfig {
            github_api_base: "http://github-api.invalid".into(),
            cache_dir: tmp.path().join("cache").to_string_lossy().to_string(),
            backup_dir: tmp.path().join("backup").to_string_lossy().to_string(),
            state_dir: tmp.path().join("state").to_string_lossy().to_string(),
            ..Default::default()
        };
        let coord = UpdateCoordinator::new(
            cfg,
            HostingMode::Manual,
            None,
            Arc::new(RestartTrigger::new()),
        )
        .unwrap();
        let test_hub = Arc::new(AgentTunnelHub::new());
        test_hub.register_dummy_connected_for_test("n-detail").await;
        coord.attach_test_hub(test_hub);

        repo.upsert_node(CreateNodeRequest {
            node_id: Some("n-detail".into()),
            name: "Detail Node".into(),
            endpoint: "tunnel://n-detail".into(),
            zone: "AZ-1".into(),
            capability_tags: vec![],
            max_slots: 4,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(HostInfo {
                os_family: "linux".into(),
                arch: "x86_64".into(),
                agent_version: "0.2.0-rc.21".into(),
                supports_idle_inplace_upgrade: true,
                ..Default::default()
            }),
        })
        .await
        .unwrap();

        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("WS-DET-1".into()),
                    name: "magicPlatform".into(),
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
                    assigned_node_id: Some("n-detail".into()),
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
        let ord = repo
            .create_migration_order(
                &ws.workspace_id,
                &MigrateWorkspaceRequest {
                    target_node_id: Some("n-detail".into()),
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
                Some("n-detail"),
                WorkspaceStatus::Idle,
            )
            .await
            .unwrap();
        let (_, _item, _) = repo
            .ensure_session_turn_item(
                &ws.workspace_id,
                "main",
                "agy",
                taskflow_proto::AcpPermissionMode::AutoInWorkspace,
                "hello",
            )
            .await
            .unwrap();
        repo.save_release_cache(&ReleaseManifest {
            schema_version: "1.0".into(),
            repo: "muidea/task-flow".into(),
            tag: "v99.0.0".into(),
            version: "99.0.0".into(),
            prerelease: false,
            published_at: "2026-12-06T00:00:00Z".into(),
            notes_url: String::new(),
            notes_summary: String::new(),
            min_compatible_control_version: "0.2.0-rc.21".into(),
            artifacts: BTreeMap::new(),
        })
        .await
        .unwrap();

        // 1. Active workspace with RUNNING item paused via apply_workspace_action(Pause) -> allowed (can_upgrade=true, busy=0).
        repo.set_workspace_status(&ws.workspace_id, WorkspaceStatus::Active, None)
            .await
            .unwrap();
        repo.apply_workspace_action(&ws.workspace_id, WorkspaceAction::Pause, None, None)
            .await
            .unwrap();
        let st_paused = coord.get_status(&repo).await.unwrap();
        let nd_paused = st_paused
            .nodes
            .iter()
            .find(|n| n.node_id == "n-detail")
            .unwrap();
        assert_eq!(nd_paused.busy_task_count, 0);
        assert!(nd_paused.can_upgrade);
        assert_eq!(nd_paused.block_reason, None);

        // 2. pause_quiescing guard blocks with 暂停收尾中 + workspace name/ID.
        let pq_guard = repo.enter_workspace_pause_quiescing("n-detail", &ws.workspace_id);
        let st_pq = coord.get_status(&repo).await.unwrap();
        let nd_pq = st_pq
            .nodes
            .iter()
            .find(|n| n.node_id == "n-detail")
            .unwrap();
        assert_eq!(nd_pq.busy_task_count, 1);
        assert!(!nd_pq.can_upgrade);
        let pq_reason = nd_pq.block_reason.as_deref().unwrap_or("");
        assert!(pq_reason.contains("暂停收尾中"), "{pq_reason}");
        assert!(
            pq_reason.contains("magicPlatform") && pq_reason.contains("WS-DET-1"),
            "{pq_reason}"
        );
        let pq_err = coord
            .apply_node_update(
                &repo,
                "n-detail",
                TriggerNodeUpdateRequest::default(),
                "http://127.0.0.1:8080",
            )
            .await
            .unwrap_err();
        assert!(
            matches!(pq_err, TaskFlowError::NodeBusy(ref msg) if msg.contains("WS-DET-1") && msg.contains("暂停收尾中")),
            "{pq_err:?}"
        );
        drop(pq_guard);

        // 3. activating guard blocks with 初始化中 + workspace name/ID.
        repo.set_workspace_status(&ws_bound.workspace_id, WorkspaceStatus::Idle, None)
            .await
            .unwrap();
        let act_guard = repo.enter_workspace_activating(&ws_bound.workspace_id);
        let st_act = coord.get_status(&repo).await.unwrap();
        let nd_act = st_act
            .nodes
            .iter()
            .find(|n| n.node_id == "n-detail")
            .unwrap();
        assert_eq!(nd_act.busy_task_count, 1);
        assert!(!nd_act.can_upgrade);
        let act_reason = nd_act.block_reason.as_deref().unwrap_or("");
        assert!(act_reason.contains("初始化中"), "{act_reason}");
        assert!(
            act_reason.contains("magicPlatform") && act_reason.contains("WS-DET-1"),
            "{act_reason}"
        );
        drop(act_guard);

        // 4. ACTIVE workspace blocks with 执行中 + workspace name/ID.
        repo.set_workspace_status(&ws_bound.workspace_id, WorkspaceStatus::Active, None)
            .await
            .unwrap();
        let st_run = coord.get_status(&repo).await.unwrap();
        let nd_run = st_run
            .nodes
            .iter()
            .find(|n| n.node_id == "n-detail")
            .unwrap();
        assert_eq!(nd_run.busy_task_count, 1);
        assert!(!nd_run.can_upgrade);
        let run_reason = nd_run.block_reason.as_deref().unwrap_or("");
        assert!(run_reason.contains("执行中"), "{run_reason}");
        assert!(
            run_reason.contains("magicPlatform") && run_reason.contains("WS-DET-1"),
            "{run_reason}"
        );
        let run_err = coord
            .apply_node_update(
                &repo,
                "n-detail",
                TriggerNodeUpdateRequest::default(),
                "http://127.0.0.1:8080",
            )
            .await
            .unwrap_err();
        assert!(
            matches!(run_err, TaskFlowError::NodeBusy(ref msg) if msg.contains("WS-DET-1") && msg.contains("执行中")),
            "{run_err:?}"
        );
    }

    async fn spawn_update_proxy_mock(
        handler: impl Fn(&str) -> (&'static str, &'static str, Vec<u8>) + Send + Sync + 'static,
    ) -> (
        std::net::SocketAddr,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_srv = seen.clone();
        let handler = Arc::new(handler);

        let task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let seen_c = seen_srv.clone();
                let handler_c = handler.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    loop {
                        let Ok(n) = sock.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let req_text = String::from_utf8_lossy(&buf);
                    let first_line = req_text.lines().next().unwrap_or("");
                    let target = first_line
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or("")
                        .to_string();
                    seen_c.lock().unwrap().push(target.clone());
                    let (status_line, ctype, body) = handler_c(&target);
                    let hdr = format!(
                        "HTTP/1.1 {status_line}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                });
            }
        });
        (addr, seen, task)
    }

    #[tokio::test]
    async fn ensure_cached_artifact_refreshes_stale_manifest_once_on_size_or_sha_mismatch() {
        let new_bytes: &'static [u8] = b"republished-taskflow-control-windows-binary-v2";
        let new_sha = sha256_bytes(new_bytes);
        let stale_bytes: &'static [u8] = b"old-bytes";
        let stale_sha = sha256_bytes(stale_bytes);
        let target_ver = "0.2.0-rc.46";
        let filename = "taskflow-control-windows-x86_64.exe";
        let asset_url = format!("http://github-dl.invalid/{filename}");

        let stale_manifest = ReleaseManifest {
            schema_version: "1".into(),
            repo: "muidea/task-flow".into(),
            tag: format!("v{target_ver}"),
            version: target_ver.into(),
            prerelease: true,
            published_at: "2026-12-10T23:40:43Z".into(),
            notes_url: String::new(),
            notes_summary: String::new(),
            min_compatible_control_version: "0.1.0".into(),
            artifacts: BTreeMap::from([(
                "windows-x86_64".to_string(),
                PlatformArtifacts {
                    control: Some(ArtifactEntry {
                        filename: filename.into(),
                        url: asset_url.clone(),
                        sha256: stale_sha,
                        size_bytes: stale_bytes.len() as u64,
                    }),
                    agent: None,
                },
            )]),
        };
        let fresh_manifest = ReleaseManifest {
            published_at: "2026-12-11T03:28:41Z".into(),
            artifacts: BTreeMap::from([(
                "windows-x86_64".to_string(),
                PlatformArtifacts {
                    control: Some(ArtifactEntry {
                        filename: filename.into(),
                        url: asset_url.clone(),
                        sha256: new_sha.clone(),
                        size_bytes: new_bytes.len() as u64,
                    }),
                    agent: None,
                },
            )]),
            ..stale_manifest.clone()
        };
        let fresh_manifest_json = serde_json::to_vec(&fresh_manifest).unwrap();
        let release_obj = serde_json::json!({
            "tag_name": format!("v{target_ver}"),
            "draft": false,
            "prerelease": true,
            "assets": [{
                "name": "release-manifest.json",
                "browser_download_url": "http://github-dl.invalid/release-manifest.json"
            }]
        });
        let releases_arr_json = serde_json::to_vec(&serde_json::json!([release_obj])).unwrap();

        let (proxy_addr, seen, srv) = spawn_update_proxy_mock(move |target| {
            if target.contains("/releases") {
                ("200 OK", "application/json", releases_arr_json.clone())
            } else if target.ends_with("/release-manifest.json") {
                ("200 OK", "application/json", fresh_manifest_json.clone())
            } else if target.ends_with(filename) {
                ("200 OK", "application/octet-stream", new_bytes.to_vec())
            } else {
                panic!("unexpected target: {target}");
            }
        })
        .await;

        let tmp = tempfile::tempdir().unwrap();
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo.save_release_cache(&stale_manifest).await.unwrap();

        let cfg = UpdateCoordinatorConfig {
            github_api_base: "http://github-api.invalid".into(),
            cache_dir: tmp.path().join("cache").to_string_lossy().to_string(),
            backup_dir: tmp.path().join("backup").to_string_lossy().to_string(),
            state_dir: tmp.path().join("state").to_string_lossy().to_string(),
            update_http_proxy: Some(format!("http://{proxy_addr}")),
            ..Default::default()
        };
        let coord = UpdateCoordinator::new(
            cfg,
            HostingMode::Manual,
            None,
            Arc::new(RestartTrigger::new()),
        )
        .unwrap();

        let (manifest_out, dest, entry_out) = coord
            .ensure_cached_artifact(
                &repo,
                Some(target_ver),
                true,
                "windows-x86_64",
                UpdateRole::Control,
            )
            .await
            .expect("stale release_cache must auto-refresh once on size mismatch");

        assert_eq!(entry_out.sha256, new_sha);
        assert_eq!(entry_out.size_bytes, new_bytes.len() as u64);
        assert_eq!(manifest_out.published_at, "2026-12-11T03:28:41Z");
        assert_eq!(std::fs::read(&dest).unwrap(), new_bytes);

        let updated_cache = repo.get_release_cache(target_ver).await.unwrap().unwrap();
        assert_eq!(
            updated_cache
                .artifacts
                .get("windows-x86_64")
                .unwrap()
                .control
                .as_ref()
                .unwrap()
                .size_bytes,
            new_bytes.len() as u64
        );

        let seen_reqs = seen.lock().unwrap().clone();
        assert_eq!(
            seen_reqs.len(),
            4,
            "expected initial download + releases query + manifest + single retry download, got {seen_reqs:?}"
        );
        srv.abort();
    }

    #[tokio::test]
    async fn ensure_cached_artifact_does_not_retry_when_fresh_manifest_matches_stale_entry() {
        let expected_bytes: &'static [u8] = b"expected-authentic-binary-payload";
        let expected_sha = sha256_bytes(expected_bytes);
        let tampered_bytes: &'static [u8] = b"corrupted";
        let target_ver = "0.2.0-rc.46";
        let filename = "taskflow-control-windows-x86_64.exe";
        let asset_url = format!("http://github-dl.invalid/{filename}");

        let manifest = ReleaseManifest {
            schema_version: "1".into(),
            repo: "muidea/task-flow".into(),
            tag: format!("v{target_ver}"),
            version: target_ver.into(),
            prerelease: true,
            published_at: "2026-12-11T03:28:41Z".into(),
            notes_url: String::new(),
            notes_summary: String::new(),
            min_compatible_control_version: "0.1.0".into(),
            artifacts: BTreeMap::from([(
                "windows-x86_64".to_string(),
                PlatformArtifacts {
                    control: Some(ArtifactEntry {
                        filename: filename.into(),
                        url: asset_url,
                        sha256: expected_sha,
                        size_bytes: expected_bytes.len() as u64,
                    }),
                    agent: None,
                },
            )]),
        };
        let manifest_json = serde_json::to_vec(&manifest).unwrap();
        let release_obj = serde_json::json!({
            "tag_name": format!("v{target_ver}"),
            "draft": false,
            "prerelease": true,
            "assets": [{
                "name": "release-manifest.json",
                "browser_download_url": "http://github-dl.invalid/release-manifest.json"
            }]
        });
        let releases_arr_json = serde_json::to_vec(&serde_json::json!([release_obj])).unwrap();

        let (proxy_addr, seen, srv) = spawn_update_proxy_mock(move |target| {
            if target.contains("/releases") {
                ("200 OK", "application/json", releases_arr_json.clone())
            } else if target.ends_with("/release-manifest.json") {
                ("200 OK", "application/json", manifest_json.clone())
            } else if target.ends_with(filename) {
                (
                    "200 OK",
                    "application/octet-stream",
                    tampered_bytes.to_vec(),
                )
            } else {
                panic!("unexpected target: {target}");
            }
        })
        .await;

        let tmp = tempfile::tempdir().unwrap();
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo.save_release_cache(&manifest).await.unwrap();

        let cfg = UpdateCoordinatorConfig {
            github_api_base: "http://github-api.invalid".into(),
            cache_dir: tmp.path().join("cache").to_string_lossy().to_string(),
            backup_dir: tmp.path().join("backup").to_string_lossy().to_string(),
            state_dir: tmp.path().join("state").to_string_lossy().to_string(),
            update_http_proxy: Some(format!("http://{proxy_addr}")),
            ..Default::default()
        };
        let coord = UpdateCoordinator::new(
            cfg,
            HostingMode::Manual,
            None,
            Arc::new(RestartTrigger::new()),
        )
        .unwrap();

        let err = coord
            .ensure_cached_artifact(
                &repo,
                Some(target_ver),
                true,
                "windows-x86_64",
                UpdateRole::Control,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, TaskFlowError::UpdateFailed(ref msg) if msg.contains("size mismatch")),
            "expected size mismatch error without retry, got {err:?}"
        );

        let bin_hits = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.ends_with(filename))
            .count();
        assert_eq!(
            bin_hits, 1,
            "binary download must NOT retry when refreshed manifest matches stale entry"
        );
        srv.abort();
    }
}
