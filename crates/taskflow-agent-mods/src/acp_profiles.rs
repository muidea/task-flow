use crate::acp_driver::probe_acp_server;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use taskflow_proto::{AcpPermissionMode, AgentProfileInfo};
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentProfileConfig {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub command: String,
    #[serde(default = "default_acp_args")]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub default_permission_mode: AcpPermissionMode,
    #[serde(default)]
    pub default_model: Option<String>,
    #[serde(default)]
    pub default_thought_level: Option<String>,
    #[serde(default)]
    pub max_loops: Option<u32>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_acp_args() -> Vec<String> {
    vec!["acp".to_string()]
}

pub(crate) fn is_workorch_profile(profile_id: &str, command: &str) -> bool {
    if profile_id.trim().eq_ignore_ascii_case("workorch") {
        return true;
    }
    Path::new(command.trim())
        .file_stem()
        .and_then(|s| s.to_str())
        .is_some_and(|stem| stem.eq_ignore_ascii_case("workorch"))
}

pub(crate) fn is_resolved_workorch_profile(profile: &ResolvedAgentProfile) -> bool {
    is_workorch_profile(&profile.config.id, &profile.config.command)
        || profile.info.is_workorch
        || profile.info.provider_injection_supported
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone)]
pub struct ResolvedAgentProfile {
    pub config: AgentProfileConfig,
    pub info: AgentProfileInfo,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BinaryFingerprint {
    pub resolved_path: PathBuf,
    pub file_size: u64,
    pub modified: Option<std::time::SystemTime>,
}

fn compute_binary_fingerprint(path: &Path) -> Option<BinaryFingerprint> {
    let meta = std::fs::metadata(path).ok()?;
    Some(BinaryFingerprint {
        resolved_path: path.to_path_buf(),
        file_size: meta.len(),
        modified: meta.modified().ok(),
    })
}

#[derive(Debug, Clone)]
struct ProfileProbeMeta {
    fingerprint: Option<BinaryFingerprint>,
    last_probe_at: Option<Instant>,
    args: Vec<String>,
    env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RediscoverOptions<'a> {
    pub force: bool,
    pub requested_id: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct ProfileRediscoverOutcome {
    pub executed: bool,
    pub changed: bool,
    pub profiles: Vec<AgentProfileInfo>,
    pub capability_tags: Vec<String>,
    pub env_source: String,
    pub effective_path_summary: String,
    pub refreshed_at: String,
}

#[derive(Debug, Clone)]
pub struct AgentProfileRegistry {
    profiles: BTreeMap<String, ResolvedAgentProfile>,
    probe_meta: BTreeMap<String, ProfileProbeMeta>,
    configured: Vec<AgentProfileConfig>,
    auto_detect: bool,
    probe_cwd: Option<PathBuf>,
    last_rediscover_at: Option<Instant>,
    rediscover_cooldown: Duration,
    last_env_refresh_at: Option<Instant>,
    env_refresh_interval: Duration,
    failed_probe_retry_interval: Duration,
    updated_at: Option<String>,
    rediscover_gate: Arc<tokio::sync::Mutex<()>>,
}

impl Default for AgentProfileRegistry {
    fn default() -> Self {
        Self {
            profiles: BTreeMap::new(),
            probe_meta: BTreeMap::new(),
            configured: Vec::new(),
            auto_detect: false,
            probe_cwd: None,
            last_rediscover_at: None,
            rediscover_cooldown: Duration::from_secs(5),
            last_env_refresh_at: None,
            env_refresh_interval: Duration::from_secs(60),
            failed_probe_retry_interval: Duration::from_secs(300),
            updated_at: None,
            rediscover_gate: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

/// Reads the `model` field from an Antigravity CLI (`agy`) `settings.json` file.
pub fn read_agy_settings_default_model_from_path(path: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(path).ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    val.get("model")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Detects the user's configured default model from `$HOME/.gemini/antigravity-cli/settings.json`.
pub fn detect_agy_settings_default_model() -> Option<String> {
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)?;
    let path = home
        .join(".gemini")
        .join("antigravity-cli")
        .join("settings.json");
    read_agy_settings_default_model_from_path(&path)
}

fn auto_detect_builtin_specs() -> [AgentProfileConfig; 2] {
    [
        AgentProfileConfig {
            id: "agy".to_string(),
            name: Some("Antigravity CLI (ACP)".to_string()),
            command: "agy".to_string(),
            args: vec!["acp".to_string()],
            env: BTreeMap::new(),
            default_permission_mode: AcpPermissionMode::AutoInWorkspace,
            default_model: None,
            default_thought_level: None,
            max_loops: None,
            enabled: true,
        },
        AgentProfileConfig {
            id: "workorch".to_string(),
            name: Some("WorkOrch (ACP)".to_string()),
            command: "workorch".to_string(),
            args: vec!["--acp".to_string()],
            env: BTreeMap::new(),
            default_permission_mode: AcpPermissionMode::AutoInWorkspace,
            default_model: None,
            default_thought_level: None,
            max_loops: None,
            enabled: true,
        },
    ]
}

fn build_candidate_configs(
    configured: &[AgentProfileConfig],
    auto_detect: bool,
) -> Vec<(AgentProfileConfig, &'static str)> {
    let mut ordered_configs: Vec<(AgentProfileConfig, &'static str)> = Vec::new();
    let mut seen = HashSet::new();

    for cfg in configured {
        let id = cfg.id.trim().to_string();
        if !cfg.enabled || id.is_empty() || cfg.command.trim().is_empty() || !seen.insert(id) {
            continue;
        }
        let mut normalized = cfg.clone();
        if normalized.id == "agy"
            && normalized
                .default_model
                .as_deref()
                .map(str::trim)
                .is_none_or(str::is_empty)
        {
            normalized.default_model = detect_agy_settings_default_model();
        }
        ordered_configs.push((normalized, "config"));
    }

    if auto_detect {
        for mut spec in auto_detect_builtin_specs() {
            if !seen.insert(spec.id.clone()) {
                continue;
            }
            if spec.id == "agy" {
                spec.default_model = detect_agy_settings_default_model();
            }
            ordered_configs.push((spec, "auto"));
        }
    }

    ordered_configs
}

fn normalize_acp_profile_version(raw: Option<String>) -> Option<String> {
    let trimmed = raw?.trim().to_string();
    if trimmed.is_empty() {
        return None;
    }
    let stripped = trimmed.trim_start_matches(['v', 'V']);
    if stripped.bytes().next().is_some_and(|b| b.is_ascii_digit()) {
        Some(stripped.to_string())
    } else {
        Some(trimmed)
    }
}

fn collect_capability_tags(profiles: &BTreeMap<String, ResolvedAgentProfile>) -> Vec<String> {
    profiles
        .values()
        .filter(|p| p.info.available)
        .map(|p| format!("acp:{}", p.info.id))
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn probe_candidate_profiles(
    candidates: Vec<(AgentProfileConfig, &'static str)>,
    probe_dir: &Path,
    snap: &crate::host_env::HostEnvSnapshot,
    did_env_refresh: bool,
    force_probe: bool,
    requested_id: Option<&str>,
    prev_profiles: &BTreeMap<String, ResolvedAgentProfile>,
    prev_probe_meta: &BTreeMap<String, ProfileProbeMeta>,
    failed_probe_retry_interval: Duration,
    emit_missing_logs: bool,
) -> (
    BTreeMap<String, ResolvedAgentProfile>,
    BTreeMap<String, ProfileProbeMeta>,
) {
    let mut profiles = BTreeMap::new();
    let mut probe_meta = BTreeMap::new();

    let futs = candidates.into_iter().map(|(mut cfg, source)| async move {
        let mut probe_env = cfg.env.clone();
        snap.inject_into_env(&mut probe_env);

        let resolved_bin = crate::host_env::resolve_executable_from_env_map(
            &cfg.command,
            &probe_env,
            Some(probe_dir),
        );

        let Some(bin_path) = resolved_bin else {
            if source == "auto" {
                if emit_missing_logs {
                    let path_summary = snap.effective_path_summary(240);
                    let guidance = crate::host_env::build_missing_dependency_guidance(
                        &cfg.command,
                        &snap.source,
                        &path_summary,
                    );
                    tracing::info!(
                        env_source = %snap.source,
                        effective_path = %path_summary,
                        guidance = %guidance,
                        "ACP agent '{}' not found in derived host environment",
                        cfg.id
                    );
                }
                return None;
            }
            if emit_missing_logs {
                let banner = crate::host_env::format_preflight_missing_banner(
                    &format!("ACP 智能体：{}", cfg.id),
                    std::slice::from_ref(&cfg.command),
                    snap,
                    did_env_refresh,
                );
                tracing::warn!(
                    profile_id = %cfg.id,
                    command = %cfg.command,
                    env_source = %snap.source,
                    banner = %banner,
                    "ACP agent command failed pre-use dependency preflight"
                );
            }
            let info = AgentProfileInfo {
                id: cfg.id.clone(),
                name: cfg.name.clone().unwrap_or_else(|| cfg.id.clone()),
                driver: "ACP_AGENT".to_string(),
                version: None,
                available: false,
                source: source.to_string(),
                default_permission_mode: cfg.default_permission_mode,
                load_session: false,
                resume_session: false,
                embedded_context: false,
                steering_supported: false,
                provider_injection_supported: false,
                is_workorch: is_workorch_profile(&cfg.id, &cfg.command),
            };
            let id = cfg.id.clone();
            return Some((id, ResolvedAgentProfile { config: cfg, info }, None));
        };

        let fp = compute_binary_fingerprint(&bin_path);
        let prev_prof = prev_profiles.get(&cfg.id);
        let prev_meta = prev_probe_meta.get(&cfg.id);

        let can_reuse = !force_probe
            && matches!(
                (prev_prof, prev_meta, fp.as_ref()),
                (Some(_), Some(pm), Some(cur_fp))
                    if pm.fingerprint.as_ref() == Some(cur_fp)
                        && pm.args == cfg.args
                        && pm.env == cfg.env
            );

        if can_reuse
            && let (Some(pp), Some(pm)) = (prev_prof, prev_meta)
            && (pp.info.available
                || (requested_id != Some(cfg.id.as_str())
                    && pm
                        .last_probe_at
                        .is_some_and(|ts| ts.elapsed() < failed_probe_retry_interval)))
        {
            if cfg.id == "agy"
                && cfg
                    .default_model
                    .as_deref()
                    .map(str::trim)
                    .is_none_or(str::is_empty)
            {
                cfg.default_model = detect_agy_settings_default_model();
            }
            let id = cfg.id.clone();
            return Some((
                id,
                ResolvedAgentProfile {
                    config: cfg,
                    info: pp.info.clone(),
                },
                Some(pm.clone()),
            ));
        }

        let mut info = AgentProfileInfo {
            id: cfg.id.clone(),
            name: cfg.name.clone().unwrap_or_else(|| cfg.id.clone()),
            driver: "ACP_AGENT".to_string(),
            version: None,
            available: false,
            source: source.to_string(),
            default_permission_mode: cfg.default_permission_mode,
            load_session: false,
            resume_session: false,
            embedded_context: false,
            steering_supported: false,
            provider_injection_supported: false,
            is_workorch: is_workorch_profile(&cfg.id, &cfg.command),
        };

        let bin_str = bin_path.to_string_lossy().to_string();
        match probe_acp_server(&bin_str, &cfg.args, probe_dir, &probe_env).await {
            Ok(init) => {
                info.available = true;
                info.version = normalize_acp_profile_version(init.server_version);
                if cfg.name.is_none()
                    && let Some(sname) = init.server_name.clone()
                {
                    info.name = sname;
                }
                info.load_session = init.load_session;
                info.resume_session = init.resume_session;
                info.embedded_context = init.embedded_context;
                info.steering_supported =
                    init.mid_turn_append != crate::acp_driver::AcpMidTurnAppendMode::Unsupported;
                info.provider_injection_supported = init.provider_injection_supported;
                info.is_workorch = info.is_workorch
                    || init.provider_injection_supported
                    || init
                        .server_name
                        .as_deref()
                        .is_some_and(|s| s.to_ascii_lowercase().contains("workorch"));
            }
            Err(err) => {
                tracing::warn!(
                    profile_id = %cfg.id,
                    command = %bin_str,
                    error = %err,
                    "ACP agent profile probe failed; marking unavailable"
                );
            }
        }

        let meta = ProfileProbeMeta {
            fingerprint: fp,
            last_probe_at: Some(Instant::now()),
            args: cfg.args.clone(),
            env: cfg.env.clone(),
        };
        let id = cfg.id.clone();
        Some((id, ResolvedAgentProfile { config: cfg, info }, Some(meta)))
    });

    for entry in futures_util::future::join_all(futs)
        .await
        .into_iter()
        .flatten()
    {
        let (id, profile, meta_opt) = entry;
        if let Some(meta) = meta_opt {
            probe_meta.insert(id.clone(), meta);
        }
        profiles.insert(id, profile);
    }

    (profiles, probe_meta)
}

fn any_candidate_missing_in_snapshot(
    candidates: &[(AgentProfileConfig, &'static str)],
    snap: &crate::host_env::HostEnvSnapshot,
    probe_dir: &Path,
) -> bool {
    candidates.iter().any(|(cfg, _)| {
        let caller_supplied_path = cfg.env.keys().any(|k| k.eq_ignore_ascii_case("PATH"));
        if caller_supplied_path {
            return false;
        }
        let mut probe_env = cfg.env.clone();
        snap.inject_into_env(&mut probe_env);
        crate::host_env::resolve_executable_from_env_map(&cfg.command, &probe_env, Some(probe_dir))
            .is_none()
    })
}

impl AgentProfileRegistry {
    /// Loads explicit `agent_profiles` from config, optionally auto-detecting local `agy`
    /// and `workorch`, and probes each command with a bounded ACP `initialize` handshake.
    pub async fn discover(
        configured: &[AgentProfileConfig],
        auto_detect: bool,
        probe_cwd: &Path,
        host_env: &crate::host_env::HostEnvCache,
    ) -> Self {
        let probe_dir = if probe_cwd.exists() {
            probe_cwd.to_path_buf()
        } else {
            std::env::temp_dir()
        };
        let candidates = build_candidate_configs(configured, auto_detect);
        let mut snap = host_env.snapshot().await;
        let mut did_env_refresh = false;
        let mut last_env_refresh_at = None;
        if any_candidate_missing_in_snapshot(&candidates, &snap, &probe_dir) {
            let (refreshed, updated) = host_env
                .refresh_if_allowed(false, Some(snap.captured_at))
                .await;
            last_env_refresh_at = Some(Instant::now());
            if updated {
                snap = refreshed;
                did_env_refresh = true;
            }
        }

        let empty_profiles = BTreeMap::new();
        let empty_meta = BTreeMap::new();
        let (profiles, probe_meta) = probe_candidate_profiles(
            candidates,
            &probe_dir,
            &snap,
            did_env_refresh,
            true,
            None,
            &empty_profiles,
            &empty_meta,
            Duration::from_secs(300),
            true,
        )
        .await;
        let now = Instant::now();
        Self {
            profiles,
            probe_meta,
            configured: configured.to_vec(),
            auto_detect,
            probe_cwd: Some(probe_cwd.to_path_buf()),
            last_rediscover_at: Some(now),
            rediscover_cooldown: Duration::from_secs(5),
            last_env_refresh_at,
            env_refresh_interval: Duration::from_secs(60),
            failed_probe_retry_interval: Duration::from_secs(300),
            updated_at: Some(chrono::Utc::now().to_rfc3339()),
            rediscover_gate: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_rediscover_cooldown_for_test(&mut self, cooldown: Duration) {
        self.rediscover_cooldown = cooldown;
    }

    #[cfg(test)]
    pub(crate) fn set_env_refresh_interval_for_test(&mut self, interval: Duration) {
        self.env_refresh_interval = interval;
    }

    #[cfg(test)]
    pub(crate) fn set_failed_probe_retry_interval_for_test(&mut self, interval: Duration) {
        self.failed_probe_retry_interval = interval;
    }

    #[cfg(test)]
    pub(crate) fn insert_for_test(&mut self, profile: ResolvedAgentProfile) {
        self.profiles.insert(profile.config.id.clone(), profile);
    }

    pub fn list_infos(&self) -> Vec<AgentProfileInfo> {
        self.profiles.values().map(|p| p.info.clone()).collect()
    }

    pub fn updated_at(&self) -> Option<&str> {
        self.updated_at.as_deref()
    }

    pub fn get(&self, id: &str) -> Option<&ResolvedAgentProfile> {
        self.profiles.get(id)
    }

    pub fn capability_tags(&self) -> Vec<String> {
        collect_capability_tags(&self.profiles)
    }

    pub fn set_provider_injection_supported(&mut self, id: &str, supported: bool) -> bool {
        if let Some(prof) = self.profiles.get_mut(id) {
            let mut changed = false;
            if prof.info.provider_injection_supported != supported {
                prof.info.provider_injection_supported = supported;
                changed = true;
            }
            if supported && !prof.info.is_workorch {
                prof.info.is_workorch = true;
                changed = true;
            }
            if changed {
                self.updated_at = Some(chrono::Utc::now().to_rfc3339());
                return true;
            }
        }
        false
    }
}

/// Single-flight incremental ACP profile reconciliation.
/// Reuses unchanged available binaries via `(resolved_path, file_size, modified)` fingerprint
/// without spawning subprocesses, refreshes host env periodically or when default ACP install
/// directories appear, drops uninstalled auto-detected entries, and backs off unchanged failures.
pub async fn reconcile_profile_registry(
    registry: &Arc<RwLock<AgentProfileRegistry>>,
    opts: RediscoverOptions<'_>,
    host_env: &crate::host_env::HostEnvCache,
) -> ProfileRediscoverOutcome {
    let gate = registry.read().await.rediscover_gate.clone();
    let _flight = gate.lock().await;

    let (
        configured,
        auto_detect,
        probe_cwd,
        prev_profiles,
        prev_probe_meta,
        last_rediscover_at,
        rediscover_cooldown,
        last_env_refresh_at,
        env_refresh_interval,
        failed_probe_retry_interval,
        prev_updated_at,
    ) = {
        let reg = registry.read().await;
        (
            reg.configured.clone(),
            reg.auto_detect,
            reg.probe_cwd.clone().unwrap_or_else(std::env::temp_dir),
            reg.profiles.clone(),
            reg.probe_meta.clone(),
            reg.last_rediscover_at,
            reg.rediscover_cooldown,
            reg.last_env_refresh_at,
            reg.env_refresh_interval,
            reg.failed_probe_retry_interval,
            reg.updated_at.clone(),
        )
    };

    let req_id_opt = opts.requested_id.map(str::trim).filter(|s| !s.is_empty());

    let snapshot_outcome = |env_snap: Option<&crate::host_env::HostEnvSnapshot>| {
        let profiles: Vec<AgentProfileInfo> =
            prev_profiles.values().map(|p| p.info.clone()).collect();
        let capability_tags = collect_capability_tags(&prev_profiles);
        let (env_source, effective_path_summary) = env_snap
            .map(|s| (s.source.clone(), s.effective_path_summary(240)))
            .unwrap_or_default();
        ProfileRediscoverOutcome {
            executed: false,
            changed: false,
            profiles,
            capability_tags,
            env_source,
            effective_path_summary,
            refreshed_at: prev_updated_at
                .clone()
                .unwrap_or_else(|| chrono::Utc::now().to_rfc3339()),
        }
    };

    if !opts.force {
        if configured.is_empty() && !auto_detect {
            let cached = host_env.cached_snapshot_sync();
            return snapshot_outcome(cached.as_ref());
        }
        if let Some(req_id) = req_id_opt
            && prev_profiles.get(req_id).is_some_and(|p| p.info.available)
        {
            let cached = host_env.cached_snapshot_sync();
            return snapshot_outcome(cached.as_ref());
        }
        if last_rediscover_at.is_some_and(|ts| ts.elapsed() < rediscover_cooldown) {
            let cached = host_env.cached_snapshot_sync();
            return snapshot_outcome(cached.as_ref());
        }
    }

    let probe_dir = if probe_cwd.exists() {
        probe_cwd
    } else {
        std::env::temp_dir()
    };
    let candidates = build_candidate_configs(&configured, auto_detect);
    let mut new_last_env_refresh_at = last_env_refresh_at;
    let mut did_env_refresh = false;
    let snap = if opts.force {
        let (fresh, updated) = host_env.refresh_if_allowed(true, None).await;
        new_last_env_refresh_at = Some(Instant::now());
        did_env_refresh = updated;
        fresh
    } else {
        let mut s = host_env.snapshot().await;
        let has_missing = any_candidate_missing_in_snapshot(&candidates, &s, &probe_dir);
        let env_refresh_due = has_missing
            && (req_id_opt.is_some()
                || last_env_refresh_at.is_none_or(|ts| ts.elapsed() >= env_refresh_interval)
                || crate::host_env::has_unindexed_default_acp_bin_dir(&s.path, None));
        if env_refresh_due {
            let (fresh, updated) = host_env
                .refresh_if_allowed(false, Some(s.captured_at))
                .await;
            new_last_env_refresh_at = Some(Instant::now());
            if updated {
                s = fresh;
                did_env_refresh = true;
            }
        }
        s
    };

    let (new_profiles, new_probe_meta) = probe_candidate_profiles(
        candidates,
        &probe_dir,
        &snap,
        did_env_refresh,
        opts.force,
        req_id_opt,
        &prev_profiles,
        &prev_probe_meta,
        failed_probe_retry_interval,
        opts.force || req_id_opt.is_some(),
    )
    .await;

    let old_infos: Vec<AgentProfileInfo> = prev_profiles.values().map(|p| p.info.clone()).collect();
    let new_infos: Vec<AgentProfileInfo> = new_profiles.values().map(|p| p.info.clone()).collect();
    let changed = old_infos != new_infos;
    let capability_tags = collect_capability_tags(&new_profiles);
    let now_ts = chrono::Utc::now().to_rfc3339();
    let effective_path_summary = snap.effective_path_summary(240);
    let env_source = snap.source.clone();

    let effective_updated_at = {
        let mut reg = registry.write().await;
        reg.profiles = new_profiles;
        reg.probe_meta = new_probe_meta;
        reg.last_rediscover_at = Some(Instant::now());
        reg.last_env_refresh_at = new_last_env_refresh_at;
        if changed || opts.force || reg.updated_at.is_none() {
            reg.updated_at = Some(now_ts.clone());
            now_ts
        } else {
            reg.updated_at.clone().unwrap_or(now_ts)
        }
    };

    ProfileRediscoverOutcome {
        executed: true,
        changed,
        profiles: new_infos,
        capability_tags,
        env_source,
        effective_path_summary,
        refreshed_at: effective_updated_at,
    }
}

/// Cooldown-gated on-demand profile rediscovery when a requested profile (or any profile)
/// is missing or currently marked unavailable (e.g. tool installed after Agent startup).
pub async fn refresh_profile_registry_if_needed(
    registry: &Arc<RwLock<AgentProfileRegistry>>,
    requested_id: Option<&str>,
    host_env: &crate::host_env::HostEnvCache,
) -> bool {
    reconcile_profile_registry(
        registry,
        RediscoverOptions {
            force: false,
            requested_id,
        },
        host_env,
    )
    .await
    .executed
}

pub async fn refresh_profile_registry_if_needed_detailed(
    registry: &Arc<RwLock<AgentProfileRegistry>>,
    opts: RediscoverOptions<'_>,
    host_env: &crate::host_env::HostEnvCache,
) -> ProfileRediscoverOutcome {
    reconcile_profile_registry(registry, opts, host_env).await
}

/// Detects an executable from the derived cached host environment `PATH` (if warm) or
/// current process `PATH`.
pub fn detect_executable_path(bin_name: &str) -> Option<PathBuf> {
    if let Some(snap) = crate::host_env::global_host_env().cached_snapshot_sync() {
        return snap.resolve_executable(bin_name, None);
    }
    let path_str = std::env::var("PATH").unwrap_or_default();
    let pathext = std::env::var("PATHEXT").ok();
    crate::host_env::resolve_executable_in_path(bin_name, &path_str, pathext.as_deref(), None)
}

#[cfg(test)]
mod tests {
    use super::{
        AgentProfileConfig, AgentProfileRegistry, read_agy_settings_default_model_from_path,
    };
    use crate::host_env::{HostEnvCache, HostEnvSnapshot};
    use std::collections::BTreeMap;
    use std::time::Instant;
    use taskflow_proto::AcpPermissionMode;

    #[tokio::test]
    async fn discover_resolves_profile_command_from_derived_host_env() {
        let tmp = tempfile::tempdir().unwrap();
        let derived_bin = tmp.path().join("derived-bin");
        std::fs::create_dir_all(&derived_bin).unwrap();

        #[cfg(windows)]
        let file_name = "__taskflow_probe_cli__.cmd";
        #[cfg(not(windows))]
        let file_name = "__taskflow_probe_cli__";
        let bin_path = derived_bin.join(file_name);
        #[cfg(windows)]
        std::fs::write(&bin_path, "@echo off\r\nexit /b 0\r\n").unwrap();
        #[cfg(not(windows))]
        std::fs::write(&bin_path, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&bin_path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&bin_path, perms).unwrap();
        }

        let host_env_missing = HostEnvCache::with_static_snapshot(HostEnvSnapshot {
            path: "/usr/bin".to_string(),
            inherited_vars: BTreeMap::new(),
            shell_proxy_vars: BTreeMap::new(),
            source: "test:minimal".to_string(),
            warning: None,
            captured_at: Instant::now(),
        });
        assert_eq!(
            host_env_missing
                .snapshot()
                .await
                .resolve_executable("__taskflow_probe_cli__", None),
            None
        );

        let host_env_derived = HostEnvCache::with_static_snapshot(HostEnvSnapshot {
            path: derived_bin.to_string_lossy().to_string(),
            inherited_vars: BTreeMap::new(),
            shell_proxy_vars: BTreeMap::new(),
            source: "test:derived".to_string(),
            warning: None,
            captured_at: Instant::now(),
        });
        let resolved_bin = host_env_derived
            .snapshot()
            .await
            .resolve_executable("__taskflow_probe_cli__", None)
            .expect("derived binary must resolve");
        #[cfg(windows)]
        assert!(
            resolved_bin
                .to_string_lossy()
                .eq_ignore_ascii_case(&bin_path.to_string_lossy()),
            "expected case-insensitive match: resolved={resolved_bin:?}, bin={bin_path:?}"
        );
        #[cfg(not(windows))]
        assert_eq!(resolved_bin, bin_path);

        // Even with non-ACP test binary failing handshake, discovery attempts probe without panicking
        // and configured profile stays inspectable.
        let cfg = AgentProfileConfig {
            id: "custom-probe".to_string(),
            name: Some("Custom Probe".to_string()),
            command: "__taskflow_probe_cli__".to_string(),
            args: vec![],
            env: BTreeMap::new(),
            default_permission_mode: AcpPermissionMode::AutoInWorkspace,
            default_model: None,
            default_thought_level: None,
            max_loops: None,
            enabled: true,
        };
        let reg =
            AgentProfileRegistry::discover(&[cfg], false, tmp.path(), &host_env_derived).await;
        assert!(reg.get("custom-probe").is_some());
    }

    #[tokio::test]
    async fn refresh_profile_registry_picks_up_late_auto_detected_agy() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        use tokio::sync::RwLock;

        let tmp = tempfile::tempdir().unwrap();
        let empty_dir = tmp.path().join("empty");
        let late_dir = tmp.path().join("late-bin");
        std::fs::create_dir_all(&empty_dir).unwrap();
        std::fs::create_dir_all(&late_dir).unwrap();

        #[cfg(windows)]
        let agy_name = "agy.cmd";
        #[cfg(not(windows))]
        let agy_name = "agy";
        let agy_bin = late_dir.join(agy_name);
        std::fs::write(&agy_bin, "echo not-acp\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&agy_bin).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&agy_bin, perms).unwrap();
        }

        let expose = Arc::new(AtomicBool::new(false));
        let expose_clone = Arc::clone(&expose);
        let empty_str = empty_dir.to_string_lossy().to_string();
        let late_str = late_dir.to_string_lossy().to_string();
        let cache = HostEnvCache::with_prober(
            Duration::from_secs(60),
            Duration::from_millis(10),
            move || {
                let p = if expose_clone.load(Ordering::SeqCst) {
                    late_str.clone()
                } else {
                    empty_str.clone()
                };
                Box::pin(async move {
                    HostEnvSnapshot {
                        path: p,
                        inherited_vars: BTreeMap::new(),
                        shell_proxy_vars: BTreeMap::new(),
                        source: "test:late_agy".to_string(),
                        warning: None,
                        captured_at: Instant::now(),
                    }
                })
            },
        );

        let mut initial = AgentProfileRegistry::discover(&[], true, tmp.path(), &cache).await;
        assert!(initial.get("agy").is_none());
        initial.set_rediscover_cooldown_for_test(Duration::from_millis(10));
        let registry = Arc::new(RwLock::new(initial));

        tokio::time::sleep(Duration::from_millis(20)).await;
        expose.store(true, Ordering::SeqCst);

        let refreshed =
            super::refresh_profile_registry_if_needed(&registry, Some("agy"), &cache).await;
        assert!(refreshed);
        let guard = registry.read().await;
        let agy = guard
            .get("agy")
            .expect("auto-detected agy must appear after refresh");
        assert_eq!(agy.config.command, "agy");
    }

    #[test]
    fn read_agy_settings_default_model_handles_valid_blank_missing_and_invalid_json() {
        let dir = tempfile::tempdir().unwrap();

        let valid = dir.path().join("valid.json");
        std::fs::write(&valid, r#"{"model": " Orchestrator (Neon) "}"#).unwrap();
        assert_eq!(
            read_agy_settings_default_model_from_path(&valid).as_deref(),
            Some("Orchestrator (Neon)")
        );

        let blank = dir.path().join("blank.json");
        std::fs::write(&blank, r#"{"model": "   "}"#).unwrap();
        assert_eq!(read_agy_settings_default_model_from_path(&blank), None);

        let invalid = dir.path().join("invalid.json");
        std::fs::write(&invalid, "{not valid json").unwrap();
        assert_eq!(read_agy_settings_default_model_from_path(&invalid), None);

        let missing = dir.path().join("does-not-exist.json");
        assert_eq!(read_agy_settings_default_model_from_path(&missing), None);
    }

    #[tokio::test]
    async fn discover_auto_detects_workorch_acp_flag_and_steering_capability() {
        let tmp = tempfile::tempdir().unwrap();
        let bin_dir = tmp.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        #[cfg(windows)]
        let file_name = "workorch.cmd";
        #[cfg(not(windows))]
        let file_name = "workorch";
        let bin_path = bin_dir.join(file_name);
        #[cfg(windows)]
        std::fs::write(&bin_path, "@echo off\r\necho not-acp\r\n").unwrap();
        #[cfg(not(windows))]
        std::fs::write(&bin_path, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&bin_path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&bin_path, perms).unwrap();
        }

        let host_env = HostEnvCache::with_static_snapshot(HostEnvSnapshot {
            path: bin_dir.to_string_lossy().to_string(),
            inherited_vars: BTreeMap::new(),
            shell_proxy_vars: BTreeMap::new(),
            source: "test:workorch".to_string(),
            warning: None,
            captured_at: Instant::now(),
        });
        let reg = AgentProfileRegistry::discover(&[], true, tmp.path(), &host_env).await;
        let wo = reg
            .get("workorch")
            .expect("auto_detect must register workorch when found in PATH");
        assert_eq!(wo.config.command, "workorch");
        assert_eq!(wo.config.args, vec!["--acp".to_string()]);
        assert_eq!(wo.info.source, "auto");
        assert_eq!(
            wo.config.default_permission_mode,
            AcpPermissionMode::AutoInWorkspace
        );
    }

    fn write_mock_acp_exec(
        dir: &std::path::Path,
        base_name: &str,
        py_bin: &std::path::Path,
        counter_path: &std::path::Path,
        version: &str,
        fail_handshake: bool,
    ) -> std::path::PathBuf {
        std::fs::create_dir_all(dir).unwrap();
        let py_script = dir.join(format!("{base_name}_mock.py"));
        let mode = if fail_handshake { "fail" } else { "ok" };
        let body = format!(
            r#"import json, sys
with open(r"{}", "a", encoding="utf-8") as f:
    f.write("probe\n")
if "{}" == "fail":
    sys.exit(2)
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    if req.get("method") == "initialize":
        resp = {{"jsonrpc": "2.0", "id": req.get("id"), "result": {{
            "protocolVersion": 1,
            "agentInfo": {{"name": "{}", "version": "{}"}},
            "agentCapabilities": {{"loadSession": True, "_meta": {{"steering": {{"supported": True}}}}}}
        }}}}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
"#,
            counter_path.to_string_lossy(),
            mode,
            base_name,
            version
        );
        std::fs::write(&py_script, body).unwrap();
        #[cfg(windows)]
        let exec_path = dir.join(format!("{base_name}.cmd"));
        #[cfg(not(windows))]
        let exec_path = dir.join(base_name);
        #[cfg(windows)]
        std::fs::write(
            &exec_path,
            format!(
                "@echo off\r\n\"{}\" -u \"{}\" %*\r\n",
                py_bin.to_string_lossy(),
                py_script.to_string_lossy()
            ),
        )
        .unwrap();
        #[cfg(not(windows))]
        {
            std::fs::write(
                &exec_path,
                format!(
                    "#!/bin/sh\nexec \"{}\" -u \"{}\" \"$@\"\n",
                    py_bin.to_string_lossy(),
                    py_script.to_string_lossy()
                ),
            )
            .unwrap();
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&exec_path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&exec_path, perms).unwrap();
        }
        exec_path
    }

    fn count_probe_lines(path: &std::path::Path) -> usize {
        std::fs::read_to_string(path)
            .map(|s| s.lines().count())
            .unwrap_or(0)
    }

    fn find_working_python() -> Option<std::path::PathBuf> {
        ["python3", "python"].into_iter().find_map(|bin| {
            let p = super::detect_executable_path(bin)?;
            std::process::Command::new(&p)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
                .then_some(p)
        })
    }

    #[tokio::test]
    async fn reconcile_discovers_late_workorch_reuses_fingerprint_reprobes_on_change_and_drops_removed()
     {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        use tokio::sync::RwLock;

        let Some(py_bin) = find_working_python() else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let agy_dir = tmp.path().join("agy-bin");
        let wo_dir = tmp.path().join("wo-bin");
        let agy_cnt = tmp.path().join("agy.cnt");
        let wo_cnt = tmp.path().join("wo.cnt");
        let _agy_bin = write_mock_acp_exec(&agy_dir, "agy", &py_bin, &agy_cnt, "1.0.0", false);

        let expose_wo = Arc::new(AtomicBool::new(false));
        let expose_wo_c = Arc::clone(&expose_wo);
        let agy_str = agy_dir.to_string_lossy().to_string();
        let wo_str = wo_dir.to_string_lossy().to_string();
        let cache = HostEnvCache::with_prober(
            Duration::from_secs(60),
            Duration::from_millis(5),
            move || {
                let p = if expose_wo_c.load(Ordering::SeqCst) {
                    std::env::join_paths([agy_str.as_str(), wo_str.as_str()])
                        .unwrap()
                        .to_string_lossy()
                        .to_string()
                } else {
                    agy_str.clone()
                };
                Box::pin(async move {
                    HostEnvSnapshot {
                        path: p,
                        inherited_vars: BTreeMap::new(),
                        shell_proxy_vars: BTreeMap::new(),
                        source: "test:reconcile".to_string(),
                        warning: None,
                        captured_at: Instant::now(),
                    }
                })
            },
        );

        // 1) Initial discover sees agy only.
        let mut initial = AgentProfileRegistry::discover(&[], true, tmp.path(), &cache).await;
        initial.set_rediscover_cooldown_for_test(Duration::from_millis(5));
        initial.set_env_refresh_interval_for_test(Duration::from_millis(5));
        initial.set_failed_probe_retry_interval_for_test(Duration::from_secs(60));
        assert!(initial.get("agy").is_some_and(|p| p.info.available));
        assert!(initial.get("workorch").is_none());
        assert_eq!(count_probe_lines(&agy_cnt), 1);

        let registry = Arc::new(RwLock::new(initial));

        // 2) Install workorch AFTER agy is already available -> requested_id: None must still discover it!
        tokio::time::sleep(Duration::from_millis(15)).await;
        let wo_bin = write_mock_acp_exec(&wo_dir, "workorch", &py_bin, &wo_cnt, "0.2.0", false);
        expose_wo.store(true, Ordering::SeqCst);

        let (o1, o2) = tokio::join!(
            super::reconcile_profile_registry(
                &registry,
                super::RediscoverOptions {
                    force: false,
                    requested_id: None,
                },
                &cache,
            ),
            super::reconcile_profile_registry(
                &registry,
                super::RediscoverOptions {
                    force: false,
                    requested_id: None,
                },
                &cache,
            )
        );
        assert!(o1.executed || o2.executed);
        assert!(o1.changed || o2.changed);
        assert_eq!(
            count_probe_lines(&agy_cnt),
            1,
            "unchanged agy must not re-probe"
        );
        assert_eq!(
            count_probe_lines(&wo_cnt),
            1,
            "single-flight must probe workorch once"
        );
        {
            let g = registry.read().await;
            let wo = g.get("workorch").expect("late workorch discovered");
            assert!(wo.info.available);
            assert_eq!(wo.info.version.as_deref(), Some("0.2.0"));
            assert!(wo.info.steering_supported);
        }

        // 3) Periodic tick with unchanged binaries spawns zero subprocesses.
        tokio::time::sleep(Duration::from_millis(15)).await;
        let o3 = super::reconcile_profile_registry(
            &registry,
            super::RediscoverOptions {
                force: false,
                requested_id: None,
            },
            &cache,
        )
        .await;
        assert!(o3.executed);
        assert!(!o3.changed);
        assert_eq!(
            Some(o3.refreshed_at.as_str()),
            registry.read().await.updated_at(),
            "outcome.refreshed_at must stay aligned with reg.updated_at when unchanged"
        );
        assert_eq!(count_probe_lines(&agy_cnt), 1);
        assert_eq!(count_probe_lines(&wo_cnt), 1);

        // 4) Replacing workorch with a newer version changes fingerprint -> re-probes workorch only.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _wo_bin2 = write_mock_acp_exec(
            &wo_dir,
            "workorch",
            &py_bin,
            &wo_cnt,
            "0.2.10-upgraded",
            false,
        );
        let o4 = super::reconcile_profile_registry(
            &registry,
            super::RediscoverOptions {
                force: false,
                requested_id: None,
            },
            &cache,
        )
        .await;
        assert!(o4.changed);
        assert_eq!(count_probe_lines(&agy_cnt), 1);
        assert_eq!(count_probe_lines(&wo_cnt), 2);
        assert_eq!(
            registry
                .read()
                .await
                .get("workorch")
                .and_then(|p| p.info.version.as_deref()),
            Some("0.2.10-upgraded")
        );

        // 5) Broken binary backs off on periodic tick, but force: true re-probes immediately.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _wo_bad = write_mock_acp_exec(&wo_dir, "workorch", &py_bin, &wo_cnt, "0.3.0", true);
        let o5 = super::reconcile_profile_registry(
            &registry,
            super::RediscoverOptions {
                force: false,
                requested_id: None,
            },
            &cache,
        )
        .await;
        assert!(o5.changed);
        assert_eq!(count_probe_lines(&wo_cnt), 3);
        assert!(
            !registry
                .read()
                .await
                .get("workorch")
                .unwrap()
                .info
                .available
        );

        tokio::time::sleep(Duration::from_millis(15)).await;
        let o6 = super::reconcile_profile_registry(
            &registry,
            super::RediscoverOptions {
                force: false,
                requested_id: None,
            },
            &cache,
        )
        .await;
        assert!(!o6.changed);
        assert_eq!(
            count_probe_lines(&wo_cnt),
            3,
            "unchanged broken binary must back off"
        );

        let _o7 = super::reconcile_profile_registry(
            &registry,
            super::RediscoverOptions {
                force: true,
                requested_id: None,
            },
            &cache,
        )
        .await;
        assert_eq!(
            count_probe_lines(&wo_cnt),
            4,
            "force: true must bypass backoff and fingerprint"
        );

        // 6) Uninstalling auto-detected workorch removes it from registry.
        std::fs::remove_file(&wo_bin).unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        let o8 = super::reconcile_profile_registry(
            &registry,
            super::RediscoverOptions {
                force: false,
                requested_id: None,
            },
            &cache,
        )
        .await;
        assert!(o8.changed);
        assert!(registry.read().await.get("workorch").is_none());
        assert!(
            registry
                .read()
                .await
                .get("agy")
                .is_some_and(|p| p.info.available)
        );
    }

    fn write_rendezvous_acp_exec(
        dir: &std::path::Path,
        name: &str,
        py_bin: &std::path::Path,
        self_marker: &std::path::Path,
        peer_marker: &std::path::Path,
    ) -> std::path::PathBuf {
        std::fs::create_dir_all(dir).unwrap();
        let py_script = dir.join(format!("{name}_rendezvous.py"));
        let script = format!(
            r#"import json, os, sys, time
self_m = r"{}"
peer_m = r"{}"
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    if req.get("method") == "initialize":
        with open(self_m, "w", encoding="utf-8") as f:
            f.write("1")
        deadline = time.monotonic() + 2.0
        while not os.path.exists(peer_m):
            if time.monotonic() >= deadline:
                sys.exit(2)
            time.sleep(0.02)
        resp = {{"jsonrpc": "2.0", "id": req.get("id"), "result": {{
            "protocolVersion": 1,
            "agentInfo": {{"name": "{name}", "version": "1.0.0"}},
            "agentCapabilities": {{"loadSession": True}}
        }}}}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    else:
        sys.stdout.write(json.dumps({{"jsonrpc": "2.0", "id": req.get("id"), "result": {{}}}}) + "\n")
        sys.stdout.flush()
"#,
            self_marker.to_string_lossy(),
            peer_marker.to_string_lossy(),
        );
        std::fs::write(&py_script, script).unwrap();
        #[cfg(windows)]
        let exec_path = dir.join(format!("{name}.cmd"));
        #[cfg(not(windows))]
        let exec_path = dir.join(name);
        #[cfg(windows)]
        std::fs::write(
            &exec_path,
            format!(
                "@echo off\r\n\"{}\" -u \"{}\" %*\r\n",
                py_bin.to_string_lossy(),
                py_script.to_string_lossy()
            ),
        )
        .unwrap();
        #[cfg(not(windows))]
        {
            std::fs::write(
                &exec_path,
                format!(
                    "#!/bin/sh\nexec \"{}\" -u \"{}\" \"$@\"\n",
                    py_bin.to_string_lossy(),
                    py_script.to_string_lossy()
                ),
            )
            .unwrap();
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&exec_path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&exec_path, perms).unwrap();
        }
        exec_path
    }

    #[tokio::test]
    async fn reconcile_probes_candidates_concurrently_and_scopes_backoff_to_requested_id() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        use tokio::sync::RwLock;

        let Some(py_bin) = find_working_python() else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();

        // Part A: Rendezvous test proves alpha & beta are probed concurrently (impossible serially).
        let a_dir = tmp.path().join("alpha-bin");
        let b_dir = tmp.path().join("beta-bin");
        let a_marker = tmp.path().join("alpha.started");
        let b_marker = tmp.path().join("beta.started");
        let a_bin = write_rendezvous_acp_exec(&a_dir, "alpha", &py_bin, &a_marker, &b_marker);
        let b_bin = write_rendezvous_acp_exec(&b_dir, "beta", &py_bin, &b_marker, &a_marker);
        let conc_cfgs = vec![
            AgentProfileConfig {
                id: "alpha".into(),
                name: Some("Alpha".into()),
                command: a_bin.to_string_lossy().to_string(),
                args: vec![],
                env: BTreeMap::new(),
                default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                default_model: None,
                default_thought_level: None,
                max_loops: None,
                enabled: true,
            },
            AgentProfileConfig {
                id: "beta".into(),
                name: Some("Beta".into()),
                command: b_bin.to_string_lossy().to_string(),
                args: vec![],
                env: BTreeMap::new(),
                default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                default_model: None,
                default_thought_level: None,
                max_loops: None,
                enabled: true,
            },
        ];
        let conc_cache =
            HostEnvCache::with_prober(Duration::from_secs(60), Duration::from_millis(5), || {
                Box::pin(async move {
                    HostEnvSnapshot {
                        path: String::new(),
                        inherited_vars: BTreeMap::new(),
                        shell_proxy_vars: BTreeMap::new(),
                        source: "test:concurrent".into(),
                        warning: None,
                        captured_at: Instant::now(),
                    }
                })
            });
        let conc_reg =
            AgentProfileRegistry::discover(&conc_cfgs, false, tmp.path(), &conc_cache).await;
        assert!(
            conc_reg.get("alpha").is_some_and(|p| p.info.available),
            "alpha probe must succeed concurrently with beta"
        );
        assert!(
            conc_reg.get("beta").is_some_and(|p| p.info.available),
            "beta probe must succeed concurrently with alpha"
        );

        // Part B: Requesting good-acp must NOT bypass backoff for unrelated broken-acp.
        let broken_dir = tmp.path().join("broken-bin");
        let good_dir = tmp.path().join("good-bin");
        let broken_cnt = tmp.path().join("broken.cnt");
        let good_cnt = tmp.path().join("good.cnt");
        let broken_bin = write_mock_acp_exec(
            &broken_dir,
            "broken-acp",
            &py_bin,
            &broken_cnt,
            "0.1.0",
            true,
        );
        let good_ready = Arc::new(AtomicBool::new(false));
        let good_ready_c = Arc::clone(&good_ready);
        let good_bin_path = good_dir.join(if cfg!(windows) {
            "good-acp.cmd"
        } else {
            "good-acp"
        });
        let backoff_cfgs = vec![
            AgentProfileConfig {
                id: "broken-acp".into(),
                name: Some("Broken".into()),
                command: broken_bin.to_string_lossy().to_string(),
                args: vec![],
                env: BTreeMap::new(),
                default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                default_model: None,
                default_thought_level: None,
                max_loops: None,
                enabled: true,
            },
            AgentProfileConfig {
                id: "good-acp".into(),
                name: Some("Good".into()),
                command: good_bin_path.to_string_lossy().to_string(),
                args: vec![],
                env: BTreeMap::new(),
                default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                default_model: None,
                default_thought_level: None,
                max_loops: None,
                enabled: true,
            },
        ];
        let backoff_cache = HostEnvCache::with_prober(
            Duration::from_secs(60),
            Duration::from_millis(5),
            move || {
                let _ = good_ready_c.load(Ordering::SeqCst);
                Box::pin(async move {
                    HostEnvSnapshot {
                        path: String::new(),
                        inherited_vars: BTreeMap::new(),
                        shell_proxy_vars: BTreeMap::new(),
                        source: "test:backoff".into(),
                        warning: None,
                        captured_at: Instant::now(),
                    }
                })
            },
        );
        let mut init =
            AgentProfileRegistry::discover(&backoff_cfgs, false, tmp.path(), &backoff_cache).await;
        init.set_rediscover_cooldown_for_test(Duration::from_millis(5));
        init.set_env_refresh_interval_for_test(Duration::from_millis(5));
        init.set_failed_probe_retry_interval_for_test(Duration::from_secs(60));
        assert_eq!(count_probe_lines(&broken_cnt), 1);
        assert!(!init.get("broken-acp").unwrap().info.available);
        assert!(!init.get("good-acp").unwrap().info.available);

        let reg = Arc::new(RwLock::new(init));
        tokio::time::sleep(Duration::from_millis(15)).await;
        let _good_bin =
            write_mock_acp_exec(&good_dir, "good-acp", &py_bin, &good_cnt, "2.0.0", false);
        good_ready.store(true, Ordering::SeqCst);

        let o_good = super::reconcile_profile_registry(
            &reg,
            super::RediscoverOptions {
                force: false,
                requested_id: Some("good-acp"),
            },
            &backoff_cache,
        )
        .await;
        assert!(o_good.executed);
        assert!(reg.read().await.get("good-acp").unwrap().info.available);
        assert_eq!(
            count_probe_lines(&broken_cnt),
            1,
            "requesting good-acp must not bypass backoff for broken-acp"
        );

        tokio::time::sleep(Duration::from_millis(15)).await;
        let o_broken = super::reconcile_profile_registry(
            &reg,
            super::RediscoverOptions {
                force: false,
                requested_id: Some("broken-acp"),
            },
            &backoff_cache,
        )
        .await;
        assert!(o_broken.executed);
        assert_eq!(
            count_probe_lines(&broken_cnt),
            2,
            "requesting broken-acp itself must bypass its backoff"
        );
    }

    #[test]
    fn normalize_acp_profile_version_strips_leading_v_for_numeric_versions() {
        assert_eq!(
            super::normalize_acp_profile_version(Some("v0.2.0".into())),
            Some("0.2.0".into())
        );
        assert_eq!(
            super::normalize_acp_profile_version(Some("V0.2.0-rc.1".into())),
            Some("0.2.0-rc.1".into())
        );
        assert_eq!(
            super::normalize_acp_profile_version(Some("vv0.2.0".into())),
            Some("0.2.0".into())
        );
        assert_eq!(
            super::normalize_acp_profile_version(Some("0.2.0".into())),
            Some("0.2.0".into())
        );
        assert_eq!(
            super::normalize_acp_profile_version(Some("dev".into())),
            Some("dev".into())
        );
        assert_eq!(
            super::normalize_acp_profile_version(Some("   ".into())),
            None
        );
        assert_eq!(super::normalize_acp_profile_version(None), None);
    }

    #[test]
    fn set_provider_injection_supported_syncs_is_workorch_and_resolved_helper() {
        use super::{AgentProfileConfig, AgentProfileRegistry, ResolvedAgentProfile};
        let mut prof = ResolvedAgentProfile {
            config: AgentProfileConfig {
                id: "wo-cn".into(),
                name: Some("WorkOrch CN".into()),
                command: "/opt/custom-agent".into(),
                args: vec!["acp".into()],
                env: BTreeMap::new(),
                default_permission_mode: taskflow_proto::AcpPermissionMode::AutoInWorkspace,
                default_model: None,
                default_thought_level: None,
                max_loops: None,
                enabled: true,
            },
            info: taskflow_proto::AgentProfileInfo {
                id: "wo-cn".into(),
                name: "WorkOrch CN".into(),
                available: true,
                is_workorch: false,
                provider_injection_supported: false,
                ..Default::default()
            },
        };
        assert!(!super::is_resolved_workorch_profile(&prof));

        prof.info.is_workorch = true;
        assert!(super::is_resolved_workorch_profile(&prof));
        prof.info.is_workorch = false;

        let mut reg = AgentProfileRegistry::default();
        reg.insert_for_test(prof);
        assert!(reg.set_provider_injection_supported("wo-cn", true));
        let updated = reg.get("wo-cn").unwrap();
        assert!(updated.info.provider_injection_supported);
        assert!(updated.info.is_workorch);
        assert!(super::is_resolved_workorch_profile(updated));
        assert!(!reg.set_provider_injection_supported("wo-cn", true));
    }
}
