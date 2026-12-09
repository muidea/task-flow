use crate::acp_driver::probe_acp_server;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
};
use taskflow_proto::{AcpPermissionMode, AgentProfileInfo};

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

#[derive(Debug, Clone, Default)]
pub struct AgentProfileRegistry {
    profiles: BTreeMap<String, ResolvedAgentProfile>,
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
    ) -> Self {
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
            if let Some(agy_path) = detect_executable_path("agy") {
                ordered_configs.push((
                    AgentProfileConfig {
                        id: "agy".to_string(),
                        name: Some("Antigravity CLI (ACP)".to_string()),
                        command: agy_path.to_string_lossy().to_string(),
                        args: vec!["acp".to_string()],
                        env: BTreeMap::new(),
                        default_permission_mode: AcpPermissionMode::AutoInWorkspace,
                        default_model: detect_agy_settings_default_model(),
                        default_thought_level: None,
                        enabled: true,
                    },
                    "auto",
                ));
            }
        }

        let probe_dir = if probe_cwd.exists() {
            probe_cwd.to_path_buf()
        } else {
            std::env::temp_dir()
        };

        let mut profiles = BTreeMap::new();
        for (cfg, source) in ordered_configs {
            let cmd_resolved = resolve_command_exists(&cfg.command);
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
            };

            if cmd_resolved {
                match probe_acp_server(&cfg.command, &cfg.args, &probe_dir, &cfg.env).await {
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
                    }
                    Err(err) => {
                        tracing::warn!(
                            profile_id = %cfg.id,
                            command = %cfg.command,
                            error = %err,
                            "ACP agent profile probe failed; marking unavailable"
                        );
                    }
                }
            } else {
                tracing::debug!(
                    profile_id = %cfg.id,
                    command = %cfg.command,
                    "ACP agent command not found on host"
                );
            }

            profiles.insert(cfg.id.clone(), ResolvedAgentProfile { config: cfg, info });
        }

        Self { profiles }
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

fn resolve_command_exists(cmd: &str) -> bool {
    let p = Path::new(cmd);
    if p.components().count() > 1 {
        return p.is_file();
    }
    detect_executable_path(cmd).is_some()
}

pub fn detect_executable_path(bin_name: &str) -> Option<PathBuf> {
    let mut candidate_dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|v| std::env::split_paths(&v).collect())
        .unwrap_or_default();

    #[cfg(not(windows))]
    {
        if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
            candidate_dirs.push(home.join(".local/bin"));
            candidate_dirs.push(home.join("bin"));
        }
    }
    #[cfg(windows)]
    {
        if let Some(local_app) = std::env::var_os("LOCALAPPDATA").map(PathBuf::from) {
            candidate_dirs.push(local_app.join("Programs").join("agy"));
            candidate_dirs.push(local_app.join("bin"));
        }
    }

    #[cfg(windows)]
    let exts: Vec<String> = vec!["".into(), ".exe".into(), ".cmd".into(), ".bat".into()];
    #[cfg(not(windows))]
    let exts: Vec<String> = vec!["".into()];

    for dir in candidate_dirs {
        for ext in &exts {
            let candidate = dir.join(format!("{bin_name}{ext}"));
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::read_agy_settings_default_model_from_path;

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
}
