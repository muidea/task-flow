use crate::{agent_transport::AgentTransport, agent_tunnel::AgentTunnelHub};
use chrono::Utc;
use modorch::ServiceHandle;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::Duration,
};
use taskflow_proto::{
    AgentUpgradeRequest, AgentUpgradeResponse, ApiErrorBody, ArtifactEntry, BatchNodeUpdateRequest,
    BatchNodeUpdateResponse, HostingMode, NodeAdminStatus, NodeHealthStatus, NodeUpdateOverview,
    PatchNodeRequest, PlatformArtifacts, ReleaseManifest, SkippedNodeUpdate, TaskFlowError,
    TaskFlowResult, TriggerControlUpdateRequest, TriggerNodeUpdateRequest, UpdateJob,
    UpdateJobStatus, UpdateRole, UpdateStatusResponse, is_tunnel_endpoint,
};
use taskflow_storage::TaskFlowRepo;
use taskflow_updater::{
    RestartTrigger, build_external_http_client_async, compare_semver, current_platform,
    download_and_verify, is_newer_version, proxy::normalize_http_proxy_url, sha256_bytes,
    sha256_file, stage_and_swap_binary,
};
use uuid::Uuid;

fn is_stale_manifest_download_error(err: &str) -> bool {
    err.contains("size mismatch")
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

fn validate_path_segment(label: &str, raw: &str) -> TaskFlowResult<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.chars().any(char::is_control)
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid {label} path segment: {raw}"
        )));
    }
    Ok(())
}

fn is_loopback_or_unspecified(host: &str) -> bool {
    let h = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    matches!(
        h.as_str(),
        "127.0.0.1" | "localhost" | "::1" | "0.0.0.0" | "::"
    )
}

fn split_http_url(url: &str) -> (&str, String, Option<u16>) {
    let trimmed = url.trim().trim_end_matches('/');
    let (scheme, rest) = match trimmed.split_once("://") {
        Some((s, r)) => (s, r),
        None => ("http", trimmed),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let authority = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    if let Some(bracketed) = authority.strip_prefix('[') {
        if let Some((h, r)) = bracketed.split_once(']') {
            let port = r.strip_prefix(':').and_then(|p| p.parse::<u16>().ok());
            return (scheme, h.to_string(), port);
        }
    }
    if let Some((h, p_str)) = authority.rsplit_once(':') {
        if let Ok(port) = p_str.parse::<u16>() {
            return (scheme, h.to_string(), Some(port));
        }
    }
    (scheme, authority.to_string(), None)
}

fn resolve_agent_package_base_url(
    configured: Option<&str>,
    req_base: &str,
    agent_endpoint: &str,
) -> String {
    if let Some(url) = configured.map(str::trim).filter(|s| !s.is_empty()) {
        return url.trim_end_matches('/').to_string();
    }
    let clean_req = req_base.trim().trim_end_matches('/');
    if is_tunnel_endpoint(agent_endpoint) {
        return clean_req.to_string();
    }
    let (req_scheme, req_host, req_port) = split_http_url(clean_req);
    let (_ag_scheme, ag_host, ag_port) = split_http_url(agent_endpoint);

    if is_loopback_or_unspecified(&req_host)
        && !ag_host.is_empty()
        && !is_loopback_or_unspecified(&ag_host)
    {
        if let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0") {
            let target_port = ag_port.unwrap_or(8081);
            if sock.connect((ag_host.as_str(), target_port)).is_ok() {
                if let Ok(std::net::SocketAddr::V4(v4)) = sock.local_addr() {
                    let ip = v4.ip();
                    if !ip.is_loopback() && !ip.is_unspecified() {
                        return match req_port {
                            Some(p) => format!("{req_scheme}://{ip}:{p}"),
                            None => format!("{req_scheme}://{ip}"),
                        };
                    }
                }
            }
        }
    }
    clean_req.to_string()
}

#[derive(Clone)]
pub struct UpdateCoordinator {
    pub config: UpdateCoordinatorConfig,
    pub hosting_mode: HostingMode,
    pub service_name: Option<String>,
    pub restart_trigger: Arc<RestartTrigger>,
    int_http: reqwest::Client,
    tunnel_hub: Arc<OnceLock<ServiceHandle<AgentTunnelHub>>>,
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

        let int_http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| format!("build internal update HTTP client failed: {e}"))?;

        Ok(Self {
            config,
            hosting_mode,
            service_name,
            restart_trigger,
            int_http,
            tunnel_hub: Arc::new(OnceLock::new()),
        })
    }

    pub fn attach_tunnel(&self, hub: ServiceHandle<AgentTunnelHub>) {
        let _ = self.tunnel_hub.set(hub);
    }

    fn transport(&self) -> AgentTransport {
        AgentTransport::new(
            self.tunnel_hub.get().cloned(),
            self.int_http.clone(),
            self.int_http.clone(),
            self.config.cluster_token.clone(),
        )
    }

    async fn ext_http_for(&self, target_url: &str) -> TaskFlowResult<reqwest::Client> {
        build_external_http_client_async(
            self.config.update_http_proxy.clone(),
            target_url.to_string(),
            concat!("TaskFlow-Control/", env!("CARGO_PKG_VERSION")),
            Duration::from_secs(120),
        )
        .await
        .map_err(TaskFlowError::UpdateFailed)
    }

    fn effective_include_prereleases(&self, override_opt: Option<bool>) -> bool {
        override_opt
            .unwrap_or(self.config.include_prereleases || env!("CARGO_PKG_VERSION").contains('-'))
    }

    fn apply_github_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let req = req.header("Accept", "application/vnd.github+json");
        if let Ok(tok) = std::env::var("TASKFLOW_GITHUB_TOKEN") {
            let t = tok.trim();
            if !t.is_empty() {
                return req.bearer_auth(t);
            }
        }
        req
    }

    pub async fn check_latest_release(
        &self,
        repo: &TaskFlowRepo,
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

        let ext_http = self.ext_http_for(&gh_url).await?;
        let resp = self
            .apply_github_auth(ext_http.get(&gh_url))
            .send()
            .await
            .map_err(|e| {
                TaskFlowError::UpdateFailed(format!("github releases query failed: {e}"))
            })?;
        if !resp.status().is_success() {
            return Err(TaskFlowError::UpdateFailed(format!(
                "github releases returned HTTP {}",
                resp.status()
            )));
        }

        let body: serde_json::Value = resp.json().await.map_err(|e| {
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
        repo.save_release_cache(&manifest).await?;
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

        // 1. Prefer standardized `release-manifest.json` asset if published.
        if let Some(manifest_asset) = assets
            .iter()
            .find(|a| a.get("name").and_then(|n| n.as_str()) == Some("release-manifest.json"))
        {
            if let Some(dl_url) = manifest_asset
                .get("browser_download_url")
                .and_then(|u| u.as_str())
            {
                let ext_http = self.ext_http_for(dl_url).await?;
                let resp = self
                    .apply_github_auth(ext_http.get(dl_url))
                    .send()
                    .await
                    .map_err(|e| {
                        TaskFlowError::UpdateFailed(format!(
                            "download release-manifest.json failed: {e}"
                        ))
                    })?;
                if resp.status().is_success() {
                    let parsed: ReleaseManifest = resp.json().await.map_err(|e| {
                        TaskFlowError::UpdateFailed(format!(
                            "parse release-manifest.json failed: {e}"
                        ))
                    })?;
                    return Ok(parsed);
                }
            }
        }

        // 2. Fallback: synthesize manifest from standalone binary assets + SHA256SUMS.
        let tag = rel
            .get("tag_name")
            .and_then(|v| v.as_str())
            .unwrap_or("v0.0.0")
            .to_string();
        let version = tag
            .trim_start_matches('v')
            .trim_start_matches('V')
            .to_string();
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
        {
            if let Some(sums_url) = sums_asset
                .get("browser_download_url")
                .and_then(|u| u.as_str())
            {
                if let Ok(ext_http) = self.ext_http_for(sums_url).await {
                    if let Ok(resp) = self.apply_github_auth(ext_http.get(sums_url)).send().await {
                        if let Ok(txt) = resp.text().await {
                            for line in txt.lines() {
                                let mut parts = line.split_whitespace();
                                if let (Some(hash), Some(name)) = (parts.next(), parts.next()) {
                                    sha_map.insert(name.to_string(), hash.to_ascii_lowercase());
                                }
                            }
                        }
                    }
                }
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
            let find_entry = |fname: &str| -> Option<ArtifactEntry> {
                let asset = assets
                    .iter()
                    .find(|a| a.get("name").and_then(|n| n.as_str()) == Some(fname))?;
                let url = asset
                    .get("browser_download_url")
                    .and_then(|u| u.as_str())?
                    .to_string();
                let size_bytes = asset.get("size").and_then(|s| s.as_u64()).unwrap_or(0);
                let sha256 = sha_map.get(fname).cloned().unwrap_or_default();
                Some(ArtifactEntry {
                    filename: fname.to_string(),
                    url,
                    sha256,
                    size_bytes,
                })
            };

            let control = find_entry(ctrl_name);
            let agent = find_entry(agent_name);
            if control.is_some() || agent.is_some() {
                artifacts.insert(platform.to_string(), PlatformArtifacts { control, agent });
            }
        }

        Ok(ReleaseManifest {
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
        })
    }

    pub async fn get_status(&self, repo: &TaskFlowRepo) -> TaskFlowResult<UpdateStatusResponse> {
        let control_version = env!("CARGO_PKG_VERSION").to_string();
        let control_platform = current_platform();
        let cached = repo.get_latest_release_cache().await?;
        let (latest_release, last_checked_at) = match cached {
            Some((m, ts)) => (Some(m), Some(ts)),
            None => (None, None),
        };

        let control_update_available = latest_release
            .as_ref()
            .is_some_and(|m| is_newer_version(&control_version, &m.version));

        let control_active_migrations = repo.count_active_migrations().await?;
        let control_active_job = repo
            .get_active_update_job(UpdateRole::Control, "control")
            .await?;

        let transport = self.transport();
        let node_views = repo.list_nodes().await?;
        let mut nodes = Vec::with_capacity(node_views.len());
        for view in node_views {
            let n = &view.node;
            let hi = &n.host_info;
            let platform = if !hi.os_family.is_empty() && !hi.arch.is_empty() {
                format!("{}-{}", hi.os_family, hi.arch)
            } else {
                String::new()
            };
            let current_ver = hi.agent_version.clone();
            let update_available = latest_release.as_ref().is_some_and(|m| {
                !current_ver.is_empty() && is_newer_version(&current_ver, &m.version)
            });
            let active_job = repo
                .get_active_update_job(UpdateRole::Agent, &n.node_id)
                .await?;

            let mut can_upgrade = update_available && active_job.is_none();
            let mut block_reason = None;
            if active_job.is_some() {
                can_upgrade = false;
                block_reason = Some("升级正在执行中".to_string());
            } else if n.endpoint.starts_with("sim://") {
                can_upgrade = false;
                block_reason = Some("模拟节点不支持在线升级".to_string());
            } else if is_tunnel_endpoint(&n.endpoint)
                && !transport.is_tunnel_connected(&n.node_id).await
            {
                can_upgrade = false;
                block_reason = Some("反向隧道未连接，暂无法下发升级指令".to_string());
            } else if view.busy_workspace_count > 0 {
                can_upgrade = false;
                block_reason = Some(format!(
                    "节点尚有 {} 个执行中工作区，需等待空闲或迁移完成后升级",
                    view.busy_workspace_count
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
            });
        }

        let recent_jobs = repo.list_update_jobs(50).await?;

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
        })
    }

    async fn resolve_manifest_with_source(
        &self,
        repo: &TaskFlowRepo,
        target_version: Option<&str>,
        allow_prerelease: bool,
    ) -> TaskFlowResult<(ReleaseManifest, bool)> {
        if let Some(ver) = target_version {
            let clean = ver.trim().trim_start_matches(['v', 'V']);
            if let Some(cached) = repo.get_release_cache(clean).await? {
                return Ok((cached, true));
            }
        } else if let Some((cached, _)) = repo.get_latest_release_cache().await? {
            return Ok((cached, true));
        }
        let fetched = self
            .check_latest_release(repo, Some(allow_prerelease))
            .await?;
        if let Some(ver) = target_version {
            let clean = ver.trim().trim_start_matches(['v', 'V']);
            if fetched.version != clean {
                return Err(TaskFlowError::NotFound(format!(
                    "release version {clean} not found"
                )));
            }
        }
        Ok((fetched, false))
    }

    async fn fetch_release_by_tag(
        &self,
        repo: &TaskFlowRepo,
        clean_version: &str,
    ) -> TaskFlowResult<ReleaseManifest> {
        let api_base = self.config.github_api_base.trim_end_matches('/');
        let tag_candidates = [format!("v{clean_version}"), clean_version.to_string()];
        let mut last_status = None;
        for tag in tag_candidates {
            let gh_url = format!(
                "{api_base}/repos/{}/releases/tags/{tag}",
                self.config.github_repo
            );
            let ext_http = self.ext_http_for(&gh_url).await?;
            let resp = self
                .apply_github_auth(ext_http.get(&gh_url))
                .send()
                .await
                .map_err(|e| {
                    TaskFlowError::UpdateFailed(format!(
                        "github release tag '{tag}' query failed: {e}"
                    ))
                })?;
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
            let release_obj: serde_json::Value = resp.json().await.map_err(|e| {
                TaskFlowError::UpdateFailed(format!("parse github tag release JSON failed: {e}"))
            })?;
            let manifest = self
                .parse_github_release_into_manifest(&release_obj)
                .await?;
            repo.save_release_cache(&manifest).await?;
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

    async fn refresh_manifest_from_github(
        &self,
        repo: &TaskFlowRepo,
        target_version: Option<&str>,
        allow_prerelease: bool,
    ) -> TaskFlowResult<ReleaseManifest> {
        let latest_res = self
            .check_latest_release(repo, Some(allow_prerelease))
            .await;
        let Some(ver) = target_version else {
            return latest_res;
        };
        let clean = ver.trim().trim_start_matches(['v', 'V']);
        if let Ok(ref fetched) = latest_res
            && fetched.version == clean
        {
            return Ok(fetched.clone());
        }
        self.fetch_release_by_tag(repo, clean).await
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
        let entry = match role {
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

        validate_path_segment("version", &manifest.version)?;
        validate_path_segment("platform", platform)?;
        validate_path_segment("filename", &entry.filename)?;
        if entry.sha256.trim().is_empty() {
            return Err(TaskFlowError::UpdateFailed(format!(
                "artifact {} missing required sha256 checksum",
                entry.filename
            )));
        }

        let dest = PathBuf::from(&self.config.cache_dir)
            .join(&manifest.version)
            .join(platform)
            .join(&entry.filename);
        Ok((entry, dest))
    }

    pub async fn ensure_cached_artifact(
        &self,
        repo: &TaskFlowRepo,
        version: Option<&str>,
        allow_prerelease: bool,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<(ReleaseManifest, PathBuf, ArtifactEntry)> {
        let (manifest, from_cache) = self
            .resolve_manifest_with_source(repo, version, allow_prerelease)
            .await?;
        let (entry, dest) = self.extract_artifact_dest(&manifest, platform, role)?;

        let already_valid = if dest.is_file() && !entry.sha256.trim().is_empty() {
            sha256_file(&dest).is_ok_and(|s| s == entry.sha256.trim().to_ascii_lowercase())
        } else {
            false
        };

        if !already_valid {
            let ext_http = self.ext_http_for(&entry.url).await?;
            let download_res = download_and_verify(
                &ext_http,
                &entry.url,
                &dest,
                &entry.sha256,
                (entry.size_bytes > 0).then_some(entry.size_bytes),
            )
            .await;

            if let Err(first_err) = download_res {
                if from_cache && is_stale_manifest_download_error(&first_err) {
                    tracing::warn!(
                        version = %manifest.version,
                        platform = %platform,
                        role = ?role,
                        error = %first_err,
                        "cached release artifact mismatch; refreshing manifest from GitHub once"
                    );
                    let fresh_manifest = match self
                        .refresh_manifest_from_github(repo, version, allow_prerelease)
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
                                "{first_err} (manifest refresh failed: {refresh_err})"
                            )));
                        }
                    };
                    let (fresh_entry, fresh_dest) =
                        self.extract_artifact_dest(&fresh_manifest, platform, role)?;
                    if fresh_entry.url == entry.url
                        && fresh_entry.sha256.eq_ignore_ascii_case(&entry.sha256)
                        && fresh_entry.size_bytes == entry.size_bytes
                    {
                        return Err(TaskFlowError::UpdateFailed(first_err));
                    }
                    let fresh_valid = fresh_dest.is_file()
                        && !fresh_entry.sha256.trim().is_empty()
                        && sha256_file(&fresh_dest)
                            .is_ok_and(|s| s == fresh_entry.sha256.trim().to_ascii_lowercase());
                    if !fresh_valid {
                        let fresh_http = self.ext_http_for(&fresh_entry.url).await?;
                        download_and_verify(
                            &fresh_http,
                            &fresh_entry.url,
                            &fresh_dest,
                            &fresh_entry.sha256,
                            (fresh_entry.size_bytes > 0).then_some(fresh_entry.size_bytes),
                        )
                        .await
                        .map_err(TaskFlowError::UpdateFailed)?;
                    }
                    return Ok((fresh_manifest, fresh_dest, fresh_entry));
                }
                return Err(TaskFlowError::UpdateFailed(first_err));
            }
        }

        Ok((manifest, dest, entry))
    }

    async fn load_cached_package_from_artifact(
        &self,
        repo: &TaskFlowRepo,
        version: Option<&str>,
        allow_prerelease: bool,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<CachedPackage> {
        let (manifest, path, entry) = self
            .ensure_cached_artifact(repo, version, allow_prerelease, platform, role)
            .await?;
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("read cached package failed: {e}")))?;
        Ok(CachedPackage {
            bytes,
            filename: entry.filename,
            sha256: entry.sha256.trim().to_ascii_lowercase(),
            version: manifest.version,
        })
    }

    async fn try_read_disk_cached_package(
        &self,
        repo: &TaskFlowRepo,
        version: &str,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<Option<CachedPackage>> {
        let clean = version.trim().trim_start_matches(['v', 'V']);
        let Some(manifest) = repo.get_release_cache(clean).await? else {
            return Ok(None);
        };
        let (entry, dest) = match self.extract_artifact_dest(&manifest, platform, role) {
            Ok(pair) => pair,
            Err(_) => return Ok(None),
        };
        if !dest.is_file() {
            return Ok(None);
        }
        let (bytes, actual_sha) = read_and_hash_file(dest).await?;
        let expected_sha = entry.sha256.trim().to_ascii_lowercase();
        if actual_sha != expected_sha {
            return Ok(None);
        }
        Ok(Some(CachedPackage {
            bytes,
            filename: entry.filename,
            sha256: expected_sha,
            version: manifest.version,
        }))
    }

    pub async fn read_cached_package(
        &self,
        repo: &TaskFlowRepo,
        version: &str,
        platform: &str,
        role: UpdateRole,
    ) -> TaskFlowResult<CachedPackage> {
        if version.eq_ignore_ascii_case("current") {
            let current_ver = env!("CARGO_PKG_VERSION");
            if let Some(pkg) = self
                .try_read_disk_cached_package(repo, current_ver, platform, role)
                .await?
            {
                return Ok(pkg);
            }

            if role == UpdateRole::Agent
                && platform == current_platform()
                && let Some(pkg) = try_read_adjacent_agent_binary(current_ver).await?
            {
                return Ok(pkg);
            }

            match self
                .load_cached_package_from_artifact(repo, Some(current_ver), true, platform, role)
                .await
            {
                Ok(pkg) => return Ok(pkg),
                Err(TaskFlowError::NotFound(_)) => {}
                Err(err) => return Err(err),
            }

            return self
                .load_cached_package_from_artifact(
                    repo,
                    None,
                    self.effective_include_prereleases(None),
                    platform,
                    role,
                )
                .await;
        }

        self.load_cached_package_from_artifact(repo, Some(version), true, platform, role)
            .await
    }

    pub async fn apply_control_update(
        &self,
        repo: &TaskFlowRepo,
        req: TriggerControlUpdateRequest,
        local_health_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        let active_migrations = repo.count_active_migrations().await?;
        if active_migrations > 0 {
            return Err(TaskFlowError::Conflict(format!(
                "cannot update control while {active_migrations} migrations are active"
            )));
        }
        if let Some(active) = repo
            .get_active_update_job(UpdateRole::Control, "control")
            .await?
        {
            return Err(TaskFlowError::Conflict(format!(
                "control update job {} already in progress ({:?})",
                active.job_id, active.status
            )));
        }

        let platform = current_platform();
        let (manifest, staged_path, entry) = self
            .ensure_cached_artifact(
                repo,
                req.target_version.as_deref(),
                self.effective_include_prereleases(req.allow_prerelease.then_some(true)),
                &platform,
                UpdateRole::Control,
            )
            .await?;

        let from_version = env!("CARGO_PKG_VERSION").to_string();
        if !is_newer_version(&from_version, &manifest.version) {
            return Err(TaskFlowError::Conflict(format!(
                "control is already running version {from_version} (target {})",
                manifest.version
            )));
        }
        let job_id = format!(
            "UPD-{}-{}",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4().simple().to_string()[..6].to_uppercase()
        );

        let db_backup_path = PathBuf::from(&self.config.backup_dir)
            .join(format!("taskflow-pre-v{}.db", manifest.version));
        let db_backup_str = repo.backup_database_vacuum_into(&db_backup_path).await?;

        let _job = repo
            .create_update_job(&UpdateJob {
                job_id: job_id.clone(),
                role: UpdateRole::Control,
                target_id: "control".to_string(),
                from_version: from_version.clone(),
                to_version: manifest.version.clone(),
                platform: platform.clone(),
                hosting_mode: self.hosting_mode,
                status: UpdateJobStatus::Applying,
                package_sha256: entry.sha256.clone(),
                backup_path: Some(db_backup_str.clone()),
                restore_admin_status: None,
                error_detail: None,
                started_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                finished_at: None,
            })
            .await?;

        let swap_res = stage_and_swap_binary(
            &staged_path,
            Path::new(&self.config.backup_dir),
            Path::new(&self.config.state_dir),
            &job_id,
            UpdateRole::Control,
            &from_version,
            &manifest.version,
            self.hosting_mode,
            local_health_url,
            self.service_name.as_deref(),
        );

        let (_bin_backup, plan) = match swap_res {
            Ok(v) => v,
            Err(err) => {
                let _ = repo
                    .update_job_status(&job_id, UpdateJobStatus::Failed, None, Some(&err), true)
                    .await;
                return Err(TaskFlowError::UpdateFailed(err));
            }
        };

        repo.update_job_status(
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

        repo.get_update_job(&job_id).await
    }

    pub async fn apply_node_update(
        &self,
        repo: &TaskFlowRepo,
        node_id: &str,
        req: TriggerNodeUpdateRequest,
        control_base_url: &str,
    ) -> TaskFlowResult<UpdateJob> {
        let view = repo.get_node(node_id).await?;
        let legacy_blocked =
            view.hosted_workspace_count > 0 && !view.node.host_info.supports_idle_inplace_upgrade;
        if view.busy_workspace_count > 0 || view.reserved_slots > 0 || legacy_blocked {
            return Err(TaskFlowError::NodeBusy(format!(
                "node {node_id} still has {} actively executing workspaces (hosted={}, reserved_slots={}, supports_idle_inplace_upgrade={}); wait for idle or migrate them before upgrading",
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
        if view.node.endpoint.starts_with("sim://") {
            return Err(TaskFlowError::InvalidRequest(format!(
                "node {node_id} uses simulated endpoint and cannot be online-updated"
            )));
        }
        let transport = self.transport();
        if is_tunnel_endpoint(&view.node.endpoint) && !transport.is_tunnel_connected(node_id).await
        {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {node_id} reverse tunnel is offline"
            )));
        }
        if let Some(active) = repo
            .get_active_update_job(UpdateRole::Agent, node_id)
            .await?
        {
            return Err(TaskFlowError::Conflict(format!(
                "node {node_id} already has active update job {} ({:?})",
                active.job_id, active.status
            )));
        }

        let hi = &view.node.host_info;
        if hi.os_family.is_empty() || hi.arch.is_empty() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "node {node_id} has not reported os_family/arch in HostInfo yet"
            )));
        }
        let platform = format!("{}-{}", hi.os_family, hi.arch);
        let hosting_mode = HostingMode::parse(&hi.hosting_mode).unwrap_or(HostingMode::Manual);
        let (manifest, _cached_path, entry) = self
            .ensure_cached_artifact(
                repo,
                req.target_version.as_deref(),
                self.effective_include_prereleases(None),
                &platform,
                UpdateRole::Agent,
            )
            .await?;

        if !hi.agent_version.is_empty() && !is_newer_version(&hi.agent_version, &manifest.version) {
            return Err(TaskFlowError::Conflict(format!(
                "node {node_id} is already at version {} (target {})",
                hi.agent_version, manifest.version
            )));
        }

        let prev_admin = view.node.admin_status;
        if prev_admin != NodeAdminStatus::Draining {
            repo.patch_node(
                node_id,
                PatchNodeRequest {
                    admin_status: Some(NodeAdminStatus::Draining),
                    ..Default::default()
                },
            )
            .await?;
        }
        let locked_view = repo.get_node(node_id).await?;
        let locked_legacy_blocked = locked_view.hosted_workspace_count > 0
            && !locked_view.node.host_info.supports_idle_inplace_upgrade;
        if locked_view.busy_workspace_count > 0
            || locked_view.reserved_slots > 0
            || locked_legacy_blocked
        {
            if prev_admin != NodeAdminStatus::Draining {
                let _ = repo
                    .patch_node(
                        node_id,
                        PatchNodeRequest {
                            admin_status: Some(prev_admin),
                            ..Default::default()
                        },
                    )
                    .await;
            }
            return Err(TaskFlowError::NodeBusy(format!(
                "node {node_id} received {} active workspaces (hosted={}, reserved_slots={}, supports_idle_inplace_upgrade={}) while locking for upgrade",
                locked_view.busy_workspace_count,
                locked_view.hosted_workspace_count,
                locked_view.reserved_slots,
                locked_view.node.host_info.supports_idle_inplace_upgrade
            )));
        }
        let restore_after_success = if prev_admin == NodeAdminStatus::Offline {
            NodeAdminStatus::Offline
        } else {
            NodeAdminStatus::Online
        };

        let job_id = format!(
            "UPD-{}-{}",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4().simple().to_string()[..6].to_uppercase()
        );
        let from_version = if hi.agent_version.is_empty() {
            "unknown".to_string()
        } else {
            hi.agent_version.clone()
        };

        repo.create_update_job(&UpdateJob {
            job_id: job_id.clone(),
            role: UpdateRole::Agent,
            target_id: node_id.to_string(),
            from_version,
            to_version: manifest.version.clone(),
            platform: platform.clone(),
            hosting_mode,
            status: UpdateJobStatus::Draining,
            package_sha256: entry.sha256.clone(),
            backup_path: None,
            restore_admin_status: Some(restore_after_success.as_str().to_string()),
            error_detail: None,
            started_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            finished_at: None,
        })
        .await?;

        let effective_adv = transport
            .resolve_control_base_for_node(self.config.control_advertise_url.as_deref(), node_id)
            .await;
        let base = resolve_agent_package_base_url(
            effective_adv.as_deref(),
            control_base_url,
            &view.node.endpoint,
        );
        let pkg_url = format!(
            "{base}/internal/v1/updates/packages/{}/{}/agent",
            manifest.version, platform
        );
        let upgrade_req = AgentUpgradeRequest {
            job_id: job_id.clone(),
            target_version: manifest.version.clone(),
            package_url: pkg_url,
            sha256: entry.sha256.clone(),
            expected_size_bytes: entry.size_bytes,
        };
        let rpc_res = transport
            .post_json(
                node_id,
                &view.node.endpoint,
                "/agent/v1/upgrade",
                &upgrade_req,
                Some(Duration::from_secs(240)),
            )
            .await;

        let restore_prev_admin = || async {
            if prev_admin != NodeAdminStatus::Draining {
                let _ = repo
                    .patch_node(
                        node_id,
                        PatchNodeRequest {
                            admin_status: Some(prev_admin),
                            ..Default::default()
                        },
                    )
                    .await;
            }
        };

        match rpc_res {
            Ok(resp) if resp.status().is_success() => {
                let _parsed: Option<AgentUpgradeResponse> = resp.json().await.ok();
                repo.update_job_status(&job_id, UpdateJobStatus::Restarting, None, None, false)
                    .await?;
                repo.get_update_job(&job_id).await
            }
            Ok(resp) => {
                let status = resp.status();
                let err_txt = resp.text().await.unwrap_or_default();
                let msg = serde_json::from_str::<ApiErrorBody>(&err_txt)
                    .map(|b| format!("[{}] {}", b.code, b.message))
                    .unwrap_or_else(|_| format!("agent upgrade returned HTTP {status}: {err_txt}"));
                let _ = repo
                    .update_job_status(&job_id, UpdateJobStatus::Failed, None, Some(&msg), true)
                    .await;
                restore_prev_admin().await;
                if status.as_u16() == 409 {
                    Err(TaskFlowError::NodeBusy(msg))
                } else {
                    Err(TaskFlowError::UpdateFailed(msg))
                }
            }
            Err(err) => {
                let msg = format!("failed calling agent upgrade endpoint: {err}");
                let _ = repo
                    .update_job_status(&job_id, UpdateJobStatus::Failed, None, Some(&msg), true)
                    .await;
                restore_prev_admin().await;
                Err(TaskFlowError::UpdateFailed(msg))
            }
        }
    }

    pub async fn batch_apply_node_updates(
        &self,
        repo: &TaskFlowRepo,
        req: BatchNodeUpdateRequest,
        control_base_url: &str,
    ) -> TaskFlowResult<BatchNodeUpdateResponse> {
        let targets: Vec<String> = if req.node_ids.is_empty() {
            repo.list_nodes()
                .await?
                .into_iter()
                .map(|v| v.node.node_id)
                .collect()
        } else {
            req.node_ids
        };

        let mut triggered = Vec::new();
        let mut skipped = Vec::new();
        for node_id in targets {
            match self
                .apply_node_update(
                    repo,
                    &node_id,
                    TriggerNodeUpdateRequest {
                        target_version: req.target_version.clone(),
                    },
                    control_base_url,
                )
                .await
            {
                Ok(job) => triggered.push(job),
                Err(err) => skipped.push(SkippedNodeUpdate {
                    node_id,
                    reason: err.to_string(),
                }),
            }
        }
        Ok(BatchNodeUpdateResponse { triggered, skipped })
    }
}

#[derive(Debug, Clone)]
pub struct CachedPackage {
    pub bytes: Vec<u8>,
    pub filename: String,
    pub sha256: String,
    pub version: String,
}

async fn read_and_hash_file(path: PathBuf) -> TaskFlowResult<(Vec<u8>, String)> {
    tokio::task::spawn_blocking(move || -> TaskFlowResult<(Vec<u8>, String)> {
        let bytes = std::fs::read(&path)
            .map_err(|e| TaskFlowError::Internal(format!("read package file failed: {e}")))?;
        let sha = sha256_bytes(&bytes);
        Ok((bytes, sha))
    })
    .await
    .map_err(|e| TaskFlowError::Internal(format!("hash task join failed: {e}")))?
}

async fn try_read_adjacent_agent_binary(
    current_ver: &str,
) -> TaskFlowResult<Option<CachedPackage>> {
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
    let (bytes, sha256) = read_and_hash_file(candidate).await?;
    Ok(Some(CachedPackage {
        bytes,
        filename: filename.to_string(),
        sha256,
        version: current_ver.to_string(),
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
    }

    #[test]
    fn resolve_agent_package_base_url_respects_override_and_loopback() {
        assert_eq!(
            resolve_agent_package_base_url(
                Some("http://10.20.0.5:8080/"),
                "http://127.0.0.1:8080",
                "http://10.20.0.99:8081"
            ),
            "http://10.20.0.5:8080"
        );
        assert_eq!(
            resolve_agent_package_base_url(
                None,
                "http://192.168.1.10:8080",
                "http://192.168.1.11:8081"
            ),
            "http://192.168.1.10:8080"
        );
        assert_eq!(
            resolve_agent_package_base_url(
                None,
                "http://127.0.0.1:19080",
                "http://127.0.0.1:19081"
            ),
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

        let mk_node = |id: &str, port: u16, supports: bool| CreateNodeRequest {
            node_id: Some(id.to_string()),
            name: id.to_string(),
            endpoint: format!("http://127.0.0.1:{port}"),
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

        repo.upsert_node(mk_node("n-legacy", 9111, false))
            .await
            .unwrap();
        repo.upsert_node(mk_node("n-modern", 9112, true))
            .await
            .unwrap();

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
                        default_acp_model: None,
                        default_acp_thought_level: None,
                        context_manifest: None,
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
