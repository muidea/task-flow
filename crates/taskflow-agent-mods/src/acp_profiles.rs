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

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone)]
pub struct ResolvedAgentProfile {
    pub config: AgentProfileConfig,
    pub info: AgentProfileInfo,
}

#[derive(Debug, Clone)]
pub struct AgentProfileRegistry {
    profiles: BTreeMap<String, ResolvedAgentProfile>,
    configured: Vec<AgentProfileConfig>,
    auto_detect: bool,
    probe_cwd: Option<PathBuf>,
    last_rediscover_at: Option<Instant>,
    rediscover_cooldown: Duration,
}

impl Default for AgentProfileRegistry {
    fn default() -> Self {
        Self {
            profiles: BTreeMap::new(),
            configured: Vec::new(),
            auto_detect: false,
            probe_cwd: None,
            last_rediscover_at: None,
            rediscover_cooldown: Duration::from_secs(5),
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

impl AgentProfileRegistry {
    /// Loads explicit `agent_profiles` from config, optionally auto-detecting local `agy`,
    /// and probes each command with a bounded ACP `initialize` handshake.
    pub async fn discover(
        configured: &[AgentProfileConfig],
        auto_detect: bool,
        probe_cwd: &Path,
        host_env: &crate::host_env::HostEnvCache,
    ) -> Self {
        let mut snap = host_env.snapshot().await;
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

        if auto_detect && !seen.contains("agy") {
            let mut agy_opt = snap.resolve_executable("agy", None);
            if agy_opt.is_none() {
                let (refreshed, did_refresh) = host_env
                    .refresh_if_allowed(false, Some(snap.captured_at))
                    .await;
                if did_refresh {
                    snap = refreshed;
                    agy_opt = snap.resolve_executable("agy", None);
                }
            }
            if agy_opt.is_some() {
                ordered_configs.push((
                    AgentProfileConfig {
                        id: "agy".to_string(),
                        name: Some("Antigravity CLI (ACP)".to_string()),
                        command: "agy".to_string(),
                        args: vec!["acp".to_string()],
                        env: BTreeMap::new(),
                        default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                        default_model: detect_agy_settings_default_model(),
                        default_thought_level: None,
                        max_loops: None,
                        enabled: true,
                    },
                    "auto",
                ));
            } else {
                let path_summary = snap.effective_path_summary(240);
                let guidance = crate::host_env::build_missing_dependency_guidance(
                    "agy",
                    &snap.source,
                    &path_summary,
                );
                tracing::info!(
                    env_source = %snap.source,
                    effective_path = %path_summary,
                    guidance = %guidance,
                    "ACP agent 'agy' not found in derived host environment"
                );
            }
        }

        if auto_detect && !seen.contains("workorch") {
            let mut workorch_opt = snap.resolve_executable("workorch", None);
            if workorch_opt.is_none() {
                let (refreshed, did_refresh) = host_env
                    .refresh_if_allowed(false, Some(snap.captured_at))
                    .await;
                if did_refresh {
                    snap = refreshed;
                    workorch_opt = snap.resolve_executable("workorch", None);
                }
            }
            if workorch_opt.is_some() {
                ordered_configs.push((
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
                    "auto",
                ));
            } else {
                let path_summary = snap.effective_path_summary(240);
                let guidance = crate::host_env::build_missing_dependency_guidance(
                    "workorch",
                    &snap.source,
                    &path_summary,
                );
                tracing::info!(
                    env_source = %snap.source,
                    effective_path = %path_summary,
                    guidance = %guidance,
                    "ACP agent 'workorch' not found in derived host environment"
                );
            }
        }

        let probe_dir = if probe_cwd.exists() {
            probe_cwd.to_path_buf()
        } else {
            std::env::temp_dir()
        };

        let mut profiles = BTreeMap::new();
        for (cfg, source) in ordered_configs {
            let caller_supplied_path = cfg.env.keys().any(|k| k.eq_ignore_ascii_case("PATH"));
            let mut probe_env = cfg.env.clone();
            snap.inject_into_env(&mut probe_env);

            let mut resolved_bin = crate::host_env::resolve_executable_from_env_map(
                &cfg.command,
                &probe_env,
                Some(&probe_dir),
            );
            let mut did_refresh = false;
            if resolved_bin.is_none() && !caller_supplied_path {
                let (refreshed, refreshed_flag) = host_env
                    .refresh_if_allowed(false, Some(snap.captured_at))
                    .await;
                if refreshed_flag {
                    snap = refreshed;
                    did_refresh = true;
                    probe_env = cfg.env.clone();
                    snap.inject_into_env(&mut probe_env);
                    resolved_bin = crate::host_env::resolve_executable_from_env_map(
                        &cfg.command,
                        &probe_env,
                        Some(&probe_dir),
                    );
                }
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
            };

            if let Some(bin_path) = resolved_bin {
                let bin_str = bin_path.to_string_lossy().to_string();
                match probe_acp_server(&bin_str, &cfg.args, &probe_dir, &probe_env).await {
                    Ok(init) => {
                        info.available = true;
                        info.version = init.server_version;
                        if cfg.name.is_none() {
                            if let Some(sname) = init.server_name {
                                info.name = sname;
                            }
                        }
                        info.load_session = init.load_session;
                        info.resume_session = init.resume_session;
                        info.embedded_context = init.embedded_context;
                        info.steering_supported = init.mid_turn_append
                            != crate::acp_driver::AcpMidTurnAppendMode::Unsupported;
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
            } else {
                let banner = crate::host_env::format_preflight_missing_banner(
                    &format!("ACP 智能体：{}", cfg.id),
                    std::slice::from_ref(&cfg.command),
                    &snap,
                    did_refresh,
                );
                tracing::warn!(
                    profile_id = %cfg.id,
                    command = %cfg.command,
                    env_source = %snap.source,
                    banner = %banner,
                    "ACP agent command failed pre-use dependency preflight"
                );
            }

            profiles.insert(cfg.id.clone(), ResolvedAgentProfile { config: cfg, info });
        }

        Self {
            profiles,
            configured: configured.to_vec(),
            auto_detect,
            probe_cwd: Some(probe_cwd.to_path_buf()),
            last_rediscover_at: Some(Instant::now()),
            rediscover_cooldown: Duration::from_secs(5),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_rediscover_cooldown_for_test(&mut self, cooldown: Duration) {
        self.rediscover_cooldown = cooldown;
    }

    #[cfg(test)]
    pub(crate) fn insert_for_test(&mut self, profile: ResolvedAgentProfile) {
        self.profiles.insert(profile.config.id.clone(), profile);
    }

    pub fn list_infos(&self) -> Vec<AgentProfileInfo> {
        self.profiles.values().map(|p| p.info.clone()).collect()
    }

    pub fn get(&self, id: &str) -> Option<&ResolvedAgentProfile> {
        self.profiles.get(id)
    }

    pub fn capability_tags(&self) -> Vec<String> {
        self.profiles
            .values()
            .filter(|p| p.info.available)
            .map(|p| format!("acp:{}", p.info.id))
            .collect()
    }
}

/// Cooldown-gated on-demand profile rediscovery when a requested profile (or any profile)
/// is missing or currently marked unavailable (e.g. tool installed after Agent startup).
pub async fn refresh_profile_registry_if_needed(
    registry: &Arc<RwLock<AgentProfileRegistry>>,
    requested_id: Option<&str>,
    host_env: &crate::host_env::HostEnvCache,
) -> bool {
    let (configured, auto_detect, probe_cwd, cooldown) = {
        let reg = registry.read().await;
        let already_ready = match requested_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(id) => reg.get(id).is_some_and(|p| p.info.available),
            None => reg.profiles.values().any(|p| p.info.available),
        };
        if already_ready {
            return false;
        }
        if reg.configured.is_empty() && !reg.auto_detect {
            return false;
        }
        if reg
            .last_rediscover_at
            .is_some_and(|ts| ts.elapsed() < reg.rediscover_cooldown)
        {
            return false;
        }
        (
            reg.configured.clone(),
            reg.auto_detect,
            reg.probe_cwd.clone().unwrap_or_else(std::env::temp_dir),
            reg.rediscover_cooldown,
        )
    };

    let mut fresh =
        AgentProfileRegistry::discover(&configured, auto_detect, &probe_cwd, host_env).await;
    fresh.rediscover_cooldown = cooldown;
    *registry.write().await = fresh;
    true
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
}
