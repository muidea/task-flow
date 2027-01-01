//! OS-native host working-environment inheritance and pre-use dependency preflight.
//!
//! TaskFlow Agent automatically derives the host running user's real working environment
//! (such as interactive/login shell `PATH` on Unix or `HKLM`+`HKCU` Registry `PATH` on Windows)
//! so tools installed via official default installers (`cargo`, `node`/`nvm`, `go`, `make`,
//! `git`, `agy`, etc.) work consistently under `systemd`, `launchd`, Windows Services, and CLI
//! hosts without requiring special deployments or user-configured search directory lists.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use taskflow_proto::{PreflightMissingDependency, PreflightToolsRequest, PreflightToolsResponse};

pub const PREFLIGHT_MISSING_DEPENDENCY_TAG: &str = "[PREFLIGHT_MISSING_DEPENDENCY]";
const DEFAULT_ENV_CACHE_TTL: Duration = Duration::from_secs(300);
const DEFAULT_REFRESH_COOLDOWN: Duration = Duration::from_secs(5);
#[cfg(unix)]
const UNIX_SHELL_BEGIN_MARKER: &str = "__TF_HOST_ENV_BEGIN__";
#[cfg(unix)]
const UNIX_SHELL_END_MARKER: &str = "__TF_HOST_ENV_END__";
#[cfg(unix)]
const UNIX_INTERACTIVE_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(unix)]
const UNIX_LOGIN_FALLBACK_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(unix)]
const PROBE_STREAM_LIMIT_BYTES: usize = 512 * 1024;
#[cfg(unix)]
const UNIX_PROBE_STDERR_MAX_CHARS: usize = 256;

/// Non-secret runtime and toolchain environment keys safe to propagate from the host
/// working environment into managed execution environments when not explicitly overridden.
const SAFE_INHERITED_ENV_KEYS: &[&str] = &[
    "CARGO_HOME",
    "RUSTUP_HOME",
    "GOPATH",
    "GOROOT",
    "GOMODCACHE",
    "NVM_DIR",
    "NVM_BIN",
    "NVM_HOME",
    "NVM_SYMLINK",
    "FNM_DIR",
    "VOLTA_HOME",
    "PNPM_HOME",
    "BUN_INSTALL",
    "PYENV_ROOT",
    "ASDF_DIR",
    "ASDF_DATA_DIR",
    "MISE_DATA_DIR",
    "JAVA_HOME",
    "SDKMAN_DIR",
    "HOMEBREW_PREFIX",
    "HOMEBREW_CELLAR",
    "HOMEBREW_REPOSITORY",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "XDG_DATA_DIRS",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_DATA_HOME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NODE_EXTRA_CA_CERTS",
    "REQUESTS_CA_BUNDLE",
    "PATHEXT",
];

#[cfg(unix)]
fn scrub_sensitive_env_from_tokio_cmd(cmd: &mut tokio::process::Command) {
    for (k, _) in std::env::vars_os() {
        let key_str = k.to_string_lossy();
        if is_disallowed_env_key(&key_str) {
            cmd.env_remove(&k);
        }
    }
}

pub type BoxHostEnvFuture = Pin<Box<dyn Future<Output = HostEnvSnapshot> + Send>>;
type HostEnvProber = Arc<dyn Fn() -> BoxHostEnvFuture + Send + Sync>;

const SHELL_PROXY_ENV_KEYS: &[&str] = &[
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShellProxyDecision {
    Use(taskflow_updater::ResolvedOutboundProxy),
    Bypass { no_proxy: Option<String> },
    Unset,
}

#[derive(Debug, Clone)]
pub struct HostEnvSnapshot {
    pub path: String,
    pub inherited_vars: BTreeMap<String, String>,
    pub shell_proxy_vars: BTreeMap<String, String>,
    pub source: String,
    pub warning: Option<String>,
    pub captured_at: Instant,
}

impl HostEnvSnapshot {
    pub fn from_process_inherited(reason: Option<String>) -> Self {
        let path = std::env::var("PATH").unwrap_or_default();
        let mut inherited_vars = BTreeMap::new();
        for key in SAFE_INHERITED_ENV_KEYS {
            if let Ok(val) = std::env::var(key)
                && !val.trim().is_empty()
                && !is_disallowed_env_key(key)
            {
                inherited_vars.insert((*key).to_string(), val);
            }
        }
        let mut shell_proxy_vars = BTreeMap::new();
        for key in SHELL_PROXY_ENV_KEYS {
            if let Ok(val) = std::env::var(key)
                && !val.trim().is_empty()
            {
                shell_proxy_vars.insert((*key).to_string(), val);
            }
        }
        Self {
            path,
            inherited_vars,
            shell_proxy_vars,
            source: "process_inherited".to_string(),
            warning: reason,
            captured_at: Instant::now(),
        }
    }

    /// Merges and case-insensitively deduplicates `NO_PROXY` and `no_proxy` entries from the
    /// captured shell environment while preserving declaration order.
    pub fn merged_shell_no_proxy(&self) -> Option<String> {
        let mut entries: Vec<String> = Vec::new();
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        for np_key in ["NO_PROXY", "no_proxy"] {
            if let Some(bypass) = self.shell_proxy_vars.get(np_key) {
                for part in bypass.split([',', ';']) {
                    let trimmed = part.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let key = trimmed.to_ascii_lowercase();
                    if seen.insert(key) {
                        entries.push(trimmed.to_string());
                    }
                }
            }
        }
        if entries.is_empty() {
            None
        } else {
            Some(entries.join(","))
        }
    }

    pub fn resolve_shell_http_proxy_decision(&self, target_url: &str) -> ShellProxyDecision {
        let (scheme, host) = taskflow_updater::proxy::extract_scheme_and_host(target_url);
        let merged_no_proxy = self.merged_shell_no_proxy();
        if taskflow_updater::proxy::is_loopback_host(&host) {
            return ShellProxyDecision::Bypass {
                no_proxy: merged_no_proxy,
            };
        }
        if let Some(ref bypass) = merged_no_proxy
            && taskflow_updater::proxy::host_matches_bypass_list(&host, bypass)
        {
            return ShellProxyDecision::Bypass {
                no_proxy: merged_no_proxy,
            };
        }
        let keys: &[&str] = if scheme.eq_ignore_ascii_case("https") {
            &[
                "HTTPS_PROXY",
                "https_proxy",
                "HTTP_PROXY",
                "http_proxy",
                "ALL_PROXY",
                "all_proxy",
            ]
        } else {
            &[
                "HTTP_PROXY",
                "http_proxy",
                "HTTPS_PROXY",
                "https_proxy",
                "ALL_PROXY",
                "all_proxy",
            ]
        };
        for key in keys {
            if let Some(val) = self.shell_proxy_vars.get(*key)
                && let Some(proxy_url) = taskflow_updater::proxy::normalize_http_proxy_url(val)
            {
                return ShellProxyDecision::Use(taskflow_updater::ResolvedOutboundProxy {
                    proxy_url,
                    no_proxy: merged_no_proxy,
                });
            }
        }
        ShellProxyDecision::Unset
    }

    pub fn resolve_shell_http_proxy(
        &self,
        target_url: &str,
    ) -> Option<taskflow_updater::ResolvedOutboundProxy> {
        match self.resolve_shell_http_proxy_decision(target_url) {
            ShellProxyDecision::Use(resolved) => Some(resolved),
            ShellProxyDecision::Bypass { .. } | ShellProxyDecision::Unset => None,
        }
    }

    pub fn resolve_shell_socks5_proxy_decision(&self, target_host: &str) -> ShellProxyDecision {
        let merged_no_proxy = self.merged_shell_no_proxy();
        if taskflow_updater::proxy::is_loopback_host(target_host) {
            return ShellProxyDecision::Bypass {
                no_proxy: merged_no_proxy,
            };
        }
        if let Some(ref bypass) = merged_no_proxy
            && taskflow_updater::proxy::host_matches_bypass_list(target_host, bypass)
        {
            return ShellProxyDecision::Bypass {
                no_proxy: merged_no_proxy,
            };
        }
        for key in ["ALL_PROXY", "all_proxy"] {
            if let Some(raw) = self.shell_proxy_vars.get(key) {
                let val = raw.trim();
                let lower = val.to_ascii_lowercase();
                if lower.starts_with("socks5://") || lower.starts_with("socks5h://") {
                    return ShellProxyDecision::Use(taskflow_updater::ResolvedOutboundProxy {
                        proxy_url: val.to_string(),
                        no_proxy: merged_no_proxy,
                    });
                }
            }
        }
        ShellProxyDecision::Unset
    }

    pub fn resolve_shell_socks5_proxy(&self, target_host: &str) -> Option<String> {
        match self.resolve_shell_socks5_proxy_decision(target_host) {
            ShellProxyDecision::Use(resolved) => Some(resolved.proxy_url),
            ShellProxyDecision::Bypass { .. } | ShellProxyDecision::Unset => None,
        }
    }

    /// Injects derived `PATH` and safe allowlisted runtime variables without overwriting
    /// explicitly supplied keys in `env`.
    pub fn inject_into_env(&self, env: &mut BTreeMap<String, String>) {
        if !self.path.trim().is_empty() && !env.keys().any(|k| k.eq_ignore_ascii_case("PATH")) {
            env.insert("PATH".to_string(), self.path.clone());
        }
        for (k, v) in &self.inherited_vars {
            if is_disallowed_env_key(k) {
                continue;
            }
            if matches!(k.as_str(), "TMPDIR" | "TEMP" | "TMP" | "HOME") {
                continue;
            }
            let already_set = env.keys().any(|existing| {
                if cfg!(windows) {
                    existing.eq_ignore_ascii_case(k)
                } else {
                    existing == k
                }
            });
            if !already_set {
                env.insert(k.clone(), v.clone());
            }
        }
    }

    pub fn effective_path_summary(&self, max_chars: usize) -> String {
        let trimmed = self.path.trim();
        if trimmed.is_empty() {
            return "(empty)".to_string();
        }
        if max_chars == 0 || trimmed.chars().count() <= max_chars {
            return trimmed.to_string();
        }
        let keep = max_chars.saturating_sub(3);
        let prefix: String = trimmed.chars().take(keep).collect();
        format!("{prefix}...")
    }

    pub fn resolve_executable(&self, command: &str, cwd: Option<&Path>) -> Option<PathBuf> {
        let pathext = self
            .inherited_vars
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("PATHEXT"))
            .map(|(_, v)| v.as_str());
        resolve_executable_in_path(command, &self.path, pathext, cwd)
    }
}

pub struct HostEnvCache {
    cache: tokio::sync::RwLock<Option<HostEnvSnapshot>>,
    refresh_lock: tokio::sync::Mutex<()>,
    ttl: Duration,
    refresh_cooldown: Duration,
    prober: HostEnvProber,
}

impl HostEnvCache {
    pub fn new_system() -> Self {
        Self {
            cache: tokio::sync::RwLock::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
            ttl: DEFAULT_ENV_CACHE_TTL,
            refresh_cooldown: DEFAULT_REFRESH_COOLDOWN,
            prober: Arc::new(|| Box::pin(detect_host_working_env())),
        }
    }

    pub fn with_static_snapshot(snapshot: HostEnvSnapshot) -> Self {
        let fixed = snapshot.clone();
        Self {
            cache: tokio::sync::RwLock::new(Some(snapshot)),
            refresh_lock: tokio::sync::Mutex::new(()),
            ttl: DEFAULT_ENV_CACHE_TTL,
            refresh_cooldown: DEFAULT_REFRESH_COOLDOWN,
            prober: Arc::new(move || {
                let mut s = fixed.clone();
                s.captured_at = Instant::now();
                Box::pin(async move { s })
            }),
        }
    }

    pub fn with_prober<F>(ttl: Duration, refresh_cooldown: Duration, prober: F) -> Self
    where
        F: Fn() -> BoxHostEnvFuture + Send + Sync + 'static,
    {
        Self {
            cache: tokio::sync::RwLock::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
            ttl,
            refresh_cooldown,
            prober: Arc::new(prober),
        }
    }

    pub async fn snapshot(&self) -> HostEnvSnapshot {
        {
            let guard = self.cache.read().await;
            if let Some(snap) = guard.as_ref()
                && snap.captured_at.elapsed() < self.ttl
            {
                return snap.clone();
            }
        }
        let _refresh_guard = self.refresh_lock.lock().await;
        {
            let guard = self.cache.read().await;
            if let Some(snap) = guard.as_ref()
                && snap.captured_at.elapsed() < self.ttl
            {
                return snap.clone();
            }
        }
        let fresh = (self.prober)().await;
        *self.cache.write().await = Some(fresh.clone());
        fresh
    }

    pub fn cached_snapshot_sync(&self) -> Option<HostEnvSnapshot> {
        self.cache.try_read().ok().and_then(|g| g.clone())
    }

    /// Refreshes the cached snapshot if `force` is true or `refresh_cooldown` has elapsed.
    /// Returns `(snapshot, updated)` where `updated` is true when a fresh probe ran or
    /// when a concurrent caller already advanced the cached snapshot past `known_captured_at`.
    pub async fn refresh_if_allowed(
        &self,
        force: bool,
        known_captured_at: Option<Instant>,
    ) -> (HostEnvSnapshot, bool) {
        let _refresh_guard = self.refresh_lock.lock().await;
        if !force
            && let Some(existing) = self.cache.read().await.as_ref()
            && existing.captured_at.elapsed() < self.refresh_cooldown
        {
            let updated_by_peer = known_captured_at.is_some_and(|prev| existing.captured_at > prev);
            return (existing.clone(), updated_by_peer);
        }
        let fresh = (self.prober)().await;
        *self.cache.write().await = Some(fresh.clone());
        (fresh, true)
    }
}

pub fn global_host_env() -> &'static HostEnvCache {
    static GLOBAL: OnceLock<HostEnvCache> = OnceLock::new();
    GLOBAL.get_or_init(HostEnvCache::new_system)
}

fn is_disallowed_env_key(key: &str) -> bool {
    let upper = key.trim().to_ascii_uppercase();
    if upper.is_empty() {
        return true;
    }
    upper.starts_with("TASKFLOW_")
        || upper.contains("TOKEN")
        || upper.contains("SECRET")
        || upper.contains("PASSWORD")
        || upper.contains("PASSWD")
        || upper.ends_with("_KEY")
        || upper.contains("PRIVATE_KEY")
}

fn is_valid_env_key(key: &str) -> bool {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Filters raw environment pairs to non-secret allowlisted runtime variables.
pub fn filter_safe_inherited_vars(raw: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in raw {
        if v.trim().is_empty() || is_disallowed_env_key(k) {
            continue;
        }
        let allowed = SAFE_INHERITED_ENV_KEYS
            .iter()
            .any(|allow| k.eq_ignore_ascii_case(allow));
        if allowed {
            out.insert(k.clone(), v.clone());
        }
    }
    out
}

/// Extracts proxy variables separately so they never pollute `inherited_vars` or preflight banners.
pub fn filter_shell_proxy_vars(raw: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in raw {
        if v.trim().is_empty() {
            continue;
        }
        if SHELL_PROXY_ENV_KEYS.iter().any(|allow| k == allow) {
            out.insert(k.clone(), v.trim().to_string());
        }
    }
    out
}

/// Merges `primary` and `secondary` PATH strings, preserving `primary` order and deduplicating
/// repeated directories (case-insensitively on Windows).
pub fn merge_paths(primary: Option<&str>, secondary: Option<&str>) -> String {
    let mut ordered: Vec<PathBuf> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    let mut push_dir = |dir: PathBuf| {
        if dir.as_os_str().is_empty() {
            return;
        }
        let dedup_key = if cfg!(windows) {
            dir.to_string_lossy()
                .trim_end_matches(['\\', '/'])
                .to_ascii_lowercase()
        } else {
            let s = dir.to_string_lossy();
            if s == "/" {
                "/".to_string()
            } else {
                s.trim_end_matches('/').to_string()
            }
        };
        if seen.insert(dedup_key) {
            ordered.push(dir);
        }
    };

    for src in [primary, secondary].into_iter().flatten() {
        for dir in std::env::split_paths(src) {
            push_dir(dir);
        }
    }

    match std::env::join_paths(&ordered) {
        Ok(joined) => joined.to_string_lossy().to_string(),
        Err(_) => {
            let sep = if cfg!(windows) { ";" } else { ":" };
            ordered
                .into_iter()
                .map(|p| p.to_string_lossy().to_string())
                .collect::<Vec<_>>()
                .join(sep)
        }
    }
}

/// Parses stdout delimited by `__TF_HOST_ENV_BEGIN__` and `__TF_HOST_ENV_END__`,
/// discarding MOTD banners, extraneous trailing output, indented function bodies,
/// and multiline exported bash functions (`BASH_FUNC_*%%=() { ... }`).
pub fn parse_sentinel_env_output(
    stdout: &str,
    begin_marker: &str,
    end_marker: &str,
) -> Option<BTreeMap<String, String>> {
    let mut in_block = false;
    let mut found_end = false;
    let mut in_bash_func = false;
    let mut vars = BTreeMap::new();

    for raw_line in stdout.lines() {
        let line = raw_line.trim_end_matches('\r');
        if !in_block {
            if line.trim() == begin_marker {
                in_block = true;
            }
            continue;
        }
        if line.trim() == end_marker {
            found_end = true;
            break;
        }
        if in_bash_func {
            if line == "}" {
                in_bash_func = false;
            }
            continue;
        }
        if line.starts_with("BASH_FUNC_")
            && let Some((_, v)) = line.split_once('=')
        {
            let trimmed_v = v.trim();
            if trimmed_v.starts_with("()") && trimmed_v.ends_with('{') && !trimmed_v.contains('}') {
                in_bash_func = true;
            }
            continue;
        }
        if let Some((k, v)) = line.split_once('=')
            && is_valid_env_key(k)
        {
            vars.insert(k.to_string(), v.to_string());
        }
    }

    if in_block && found_end {
        Some(vars)
    } else {
        None
    }
}

fn insert_case_insensitive_env(map: &mut BTreeMap<String, String>, key: String, val: String) {
    let old_keys: Vec<String> = map
        .keys()
        .filter(|existing| existing.eq_ignore_ascii_case(&key))
        .cloned()
        .collect();
    for old_k in old_keys {
        map.remove(&old_k);
    }
    map.insert(key, val);
}

pub type WindowsRegistryScopes = (BTreeMap<String, String>, BTreeMap<String, String>);

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WindowsUserProfileEnv {
    pub sid: String,
    pub profile_path: String,
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WindowsRegistryProbeData {
    pub machine: BTreeMap<String, String>,
    pub user: BTreeMap<String, String>,
    pub user_profiles: Vec<WindowsUserProfileEnv>,
}

pub fn is_windows_user_profile_sid(sid: &str) -> bool {
    let s = sid.trim();
    s.starts_with("S-1-5-21-") || s.starts_with("S-1-12-1-")
}

pub fn is_windows_ignored_users_subdir(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "default"
            | "default user"
            | "public"
            | "all users"
            | "defaultapppool"
            | "wdagutilityaccount"
    )
}

/// Parses PowerShell registry JSON output, tolerating UTF-8 BOM emitted by PowerShell 5.1,
/// including optional interactive `profiles` array or single object.
pub fn parse_windows_registry_json_full(raw: &[u8]) -> Result<WindowsRegistryProbeData, String> {
    let stripped = raw.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(raw);
    let parsed: serde_json::Value = serde_json::from_slice(stripped)
        .map_err(|e| format!("parse powershell json failed: {e}"))?;
    let parse_env_obj = |val: Option<&serde_json::Value>| -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        if let Some(obj) = val.and_then(|v| v.as_object()) {
            for (k, v) in obj {
                if let Some(s) = v.as_str()
                    && !s.trim().is_empty()
                    && is_valid_env_key(k)
                {
                    map.insert(k.clone(), s.to_string());
                }
            }
        }
        map
    };
    let parse_profile = |val: &serde_json::Value| -> Option<WindowsUserProfileEnv> {
        let obj = val.as_object()?;
        let sid = obj
            .get("sid")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or_default()
            .to_string();
        let profile_path = obj
            .get("profile_path")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or_default()
            .to_string();
        if sid.is_empty() && profile_path.is_empty() {
            return None;
        }
        if !sid.is_empty() && !is_windows_user_profile_sid(&sid) {
            return None;
        }
        let env = parse_env_obj(obj.get("env"));
        Some(WindowsUserProfileEnv {
            sid,
            profile_path,
            env,
        })
    };
    let mut user_profiles = Vec::new();
    if let Some(profiles_val) = parsed.get("profiles") {
        if let Some(arr) = profiles_val.as_array() {
            for item in arr {
                if let Some(p) = parse_profile(item) {
                    user_profiles.push(p);
                }
            }
        } else if profiles_val.is_object()
            && let Some(p) = parse_profile(profiles_val)
        {
            user_profiles.push(p);
        }
    }
    Ok(WindowsRegistryProbeData {
        machine: parse_env_obj(parsed.get("machine")),
        user: parse_env_obj(parsed.get("user")),
        user_profiles,
    })
}

/// Parses PowerShell registry JSON output, tolerating UTF-8 BOM emitted by PowerShell 5.1.
pub fn parse_windows_registry_json(raw: &[u8]) -> Result<WindowsRegistryScopes, String> {
    let data = parse_windows_registry_json_full(raw)?;
    Ok((data.machine, data.user))
}

/// Case-insensitively merges HKLM -> HKCU raw registry variables (HKCU wins), optionally
/// overlays interactive user profile PATHs (expanded against each profile's own root, never
/// `LocalSystem`'s `systemprofile`) and fills missing safe toolchain variables.
pub fn merge_windows_registry_env_with_profiles(
    machine_vars: &BTreeMap<String, String>,
    user_vars: &BTreeMap<String, String>,
    user_profiles: &[WindowsUserProfileEnv],
    fallback_path: Option<&str>,
) -> (String, BTreeMap<String, String>) {
    let mut combined_lookup = BTreeMap::new();
    for (k, v) in machine_vars {
        insert_case_insensitive_env(&mut combined_lookup, k.clone(), v.clone());
    }
    for (k, v) in user_vars {
        insert_case_insensitive_env(&mut combined_lookup, k.clone(), v.clone());
    }

    let mut non_path_lookup = BTreeMap::new();
    for (k, v) in &combined_lookup {
        if !k.eq_ignore_ascii_case("Path") {
            non_path_lookup.insert(k.clone(), v.clone());
        }
    }
    let pass1_lookup = non_path_lookup.clone();
    for val in non_path_lookup.values_mut() {
        let once = expand_windows_percent_vars(val, &pass1_lookup);
        *val = expand_windows_percent_vars(&once, &pass1_lookup);
    }

    let expand_twice = |raw: &str| -> String {
        let once = expand_windows_percent_vars(raw, &non_path_lookup);
        expand_windows_percent_vars(&once, &non_path_lookup)
    };

    let machine_path = machine_vars
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("Path"))
        .map(|(_, v)| expand_twice(v));
    let user_path = user_vars
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("Path"))
        .map(|(_, v)| expand_twice(v));

    let mut merged_path = merge_paths(machine_path.as_deref(), user_path.as_deref());

    let mut raw_vars = BTreeMap::new();
    for (k, v) in &combined_lookup {
        if !k.eq_ignore_ascii_case("Path") {
            raw_vars.insert(k.clone(), expand_twice(v));
        }
    }

    // Prepare machine-only non-Path lookup for per-profile expansion so user profile paths like
    // %LOCALAPPDATA%\Programs\workorch expand against C:\Users\<User>, not LocalSystem.
    let mut machine_non_path = BTreeMap::new();
    for (k, v) in machine_vars {
        if !k.eq_ignore_ascii_case("Path") {
            insert_case_insensitive_env(&mut machine_non_path, k.clone(), v.clone());
        }
    }
    let mut sorted_profiles: Vec<&WindowsUserProfileEnv> = user_profiles.iter().collect();
    sorted_profiles.sort_by(|a, b| (&a.sid, &a.profile_path).cmp(&(&b.sid, &b.profile_path)));

    for profile in sorted_profiles {
        let mut p_lookup = machine_non_path.clone();
        let expanded_profile_path =
            expand_windows_profile_path(&profile.profile_path, &machine_non_path);
        let trimmed_root = expanded_profile_path.trim().trim_end_matches(['\\', '/']);
        if !trimmed_root.is_empty() {
            let local_app = format!(r"{trimmed_root}\AppData\Local");
            let roaming_app = format!(r"{trimmed_root}\AppData\Roaming");
            insert_case_insensitive_env(&mut p_lookup, "USERPROFILE".into(), trimmed_root.into());
            insert_case_insensitive_env(&mut p_lookup, "HOME".into(), trimmed_root.into());
            insert_case_insensitive_env(&mut p_lookup, "LOCALAPPDATA".into(), local_app);
            insert_case_insensitive_env(&mut p_lookup, "APPDATA".into(), roaming_app);
        }
        for (k, v) in &profile.env {
            if !k.eq_ignore_ascii_case("Path") {
                insert_case_insensitive_env(&mut p_lookup, k.clone(), v.clone());
            }
        }
        let p_pass1 = p_lookup.clone();
        for val in p_lookup.values_mut() {
            let once = expand_windows_percent_vars(val, &p_pass1);
            *val = expand_windows_percent_vars(&once, &p_pass1);
        }
        let expand_profile_twice = |raw: &str| -> String {
            let once = expand_windows_percent_vars(raw, &p_lookup);
            expand_windows_percent_vars(&once, &p_lookup)
        };
        if let Some((_, p_path)) = profile
            .env
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("Path"))
        {
            let expanded = expand_profile_twice(p_path);
            if !expanded.trim().is_empty() {
                merged_path = merge_paths(Some(&merged_path), Some(&expanded));
            }
        }
        let mut expanded_safe_raw = BTreeMap::new();
        for (k, v) in &profile.env {
            if k.eq_ignore_ascii_case("Path") {
                continue;
            }
            if matches!(
                k.to_ascii_uppercase().as_str(),
                "USERPROFILE" | "HOME" | "LOCALAPPDATA" | "APPDATA"
            ) {
                continue;
            }
            expanded_safe_raw.insert(k.clone(), expand_profile_twice(v));
        }
        for (k, v) in filter_safe_inherited_vars(&expanded_safe_raw) {
            if !raw_vars
                .keys()
                .any(|existing| existing.eq_ignore_ascii_case(&k))
            {
                raw_vars.insert(k, v);
            }
        }
    }

    let final_path = merge_paths(Some(&merged_path), fallback_path);
    (final_path, filter_safe_inherited_vars(&raw_vars))
}

/// Case-insensitively merges HKLM -> HKCU raw registry variables (HKCU wins), expands
/// `%VAR%` references against non-Path merged variables + process env fallback, and merges `PATH`.
pub fn merge_windows_registry_env(
    machine_vars: &BTreeMap<String, String>,
    user_vars: &BTreeMap<String, String>,
    fallback_path: Option<&str>,
) -> (String, BTreeMap<String, String>) {
    merge_windows_registry_env_with_profiles(machine_vars, user_vars, &[], fallback_path)
}

/// Parses `reg query` output lines (`REG_SZ` / `REG_EXPAND_SZ`) preserving spaces in values.
pub fn parse_reg_query_output(output: &str) -> BTreeMap<String, String> {
    let mut vars = BTreeMap::new();
    for raw_line in output.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with("HKEY_") {
            continue;
        }
        for reg_type in ["REG_EXPAND_SZ", "REG_SZ"] {
            if let Some(idx) = trimmed.find(reg_type) {
                let name = trimmed[..idx].trim();
                let val = trimmed[idx + reg_type.len()..].trim_start();
                if !name.is_empty() && !val.is_empty() && is_valid_env_key(name) {
                    vars.insert(name.to_string(), val.to_string());
                }
                break;
            }
        }
    }
    vars
}

/// Expands Windows `%VAR%` references using `lookup` and falls back to `std::env::var`.
pub fn expand_windows_percent_vars(raw: &str, lookup: &BTreeMap<String, String>) -> String {
    let mut out = String::with_capacity(raw.len());
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '%'
            && let Some(rel_end) = chars[i + 1..].iter().position(|c| *c == '%')
        {
            let end = i + 1 + rel_end;
            let var_name: String = chars[i + 1..end].iter().collect();
            if !var_name.is_empty() {
                let val_opt = lookup
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(&var_name))
                    .map(|(_, v)| v.clone())
                    .or_else(|| {
                        std::env::vars()
                            .find(|(k, _)| k.eq_ignore_ascii_case(&var_name))
                            .map(|(_, v)| v)
                    });
                if let Some(val) = val_opt {
                    out.push_str(&val);
                    i = end + 1;
                    continue;
                }
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

pub fn current_os_tag() -> &'static str {
    if cfg!(target_os = "windows") {
        "windows"
    } else if cfg!(target_os = "macos") {
        "macos"
    } else {
        "linux"
    }
}

pub fn current_platform_matches(platforms: &[String]) -> bool {
    if platforms.is_empty() {
        return true;
    }
    let os = current_os_tag();
    platforms.iter().any(|p| p.trim().eq_ignore_ascii_case(os))
}

#[cfg(unix)]
pub fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    match std::fs::metadata(path) {
        Ok(meta) => meta.is_file() && (meta.permissions().mode() & 0o111 != 0),
        Err(_) => false,
    }
}

#[cfg(not(unix))]
pub fn is_executable_file(path: &Path) -> bool {
    path.is_file()
}

fn resolve_actual_disk_path(candidate: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        if let (Some(parent), Some(target_name)) = (
            candidate.parent(),
            candidate.file_name().and_then(|s| s.to_str()),
        ) && let Ok(entries) = std::fs::read_dir(parent)
        {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str()
                    && name.eq_ignore_ascii_case(target_name)
                {
                    return parent.join(entry.file_name());
                }
            }
        }
        candidate.to_path_buf()
    }
    #[cfg(not(windows))]
    {
        candidate.to_path_buf()
    }
}

pub fn resolve_executable_in_path(
    command: &str,
    path_str: &str,
    pathext: Option<&str>,
    cwd: Option<&Path>,
) -> Option<PathBuf> {
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return None;
    }
    let candidate_exts = executable_extensions_for_name(trimmed, pathext);

    let has_separator = trimmed.contains('/') || (cfg!(windows) && trimmed.contains('\\'));
    if has_separator {
        let p = PathBuf::from(trimmed);
        let base = if p.is_absolute() {
            p
        } else if let Some(cwd_dir) = cwd {
            cwd_dir.join(p)
        } else {
            p
        };
        for ext in &candidate_exts {
            let cand = if ext.is_empty() {
                base.clone()
            } else {
                PathBuf::from(format!("{}{}", base.display(), ext))
            };
            if is_executable_file(&cand) {
                return Some(resolve_actual_disk_path(&cand));
            }
        }
        return None;
    }

    for dir in std::env::split_paths(path_str) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        for ext in &candidate_exts {
            let candidate = dir.join(format!("{trimmed}{ext}"));
            if is_executable_file(&candidate) {
                return Some(resolve_actual_disk_path(&candidate));
            }
        }
    }
    None
}

pub fn parse_windows_pathext(pathext: Option<&str>) -> Vec<String> {
    let mut exts: Vec<String> = pathext
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(".COM;.EXE;.BAT;.CMD")
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.starts_with('.') {
                s.to_string()
            } else {
                format!(".{s}")
            }
        })
        .collect();
    if exts.is_empty() {
        exts = vec![
            ".COM".to_string(),
            ".EXE".to_string(),
            ".BAT".to_string(),
            ".CMD".to_string(),
        ];
    }
    exts
}

pub fn windows_candidate_extensions_for_name(command: &str, pathext: Option<&str>) -> Vec<String> {
    let exts = parse_windows_pathext(pathext);
    if let Some(ext) = Path::new(command).extension() {
        let ext_str = ext.to_string_lossy();
        if exts.iter().any(|allowed| {
            allowed
                .trim_start_matches('.')
                .eq_ignore_ascii_case(&ext_str)
        }) {
            return vec![String::new()];
        }
    }
    exts
}

fn executable_extensions_for_name(command: &str, pathext: Option<&str>) -> Vec<String> {
    #[cfg(windows)]
    {
        windows_candidate_extensions_for_name(command, pathext)
    }
    #[cfg(not(windows))]
    {
        let _ = (command, pathext);
        vec![String::new()]
    }
}

/// Resolves `command` using the `PATH` (and optional `PATHEXT`) contained in `env`, falling back
/// to the current process environment only if `env` has no `PATH` entry.
pub fn resolve_executable_from_env_map(
    command: &str,
    env: &BTreeMap<String, String>,
    cwd: Option<&Path>,
) -> Option<PathBuf> {
    let path_val = env
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("PATH"))
        .map(|(_, v)| v.clone())
        .or_else(|| std::env::var("PATH").ok())
        .unwrap_or_default();
    let pathext_val = env
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("PATHEXT"))
        .map(|(_, v)| v.clone())
        .or_else(|| std::env::var("PATHEXT").ok());
    resolve_executable_in_path(command, &path_val, pathext_val.as_deref(), cwd)
}

pub fn is_command_not_found_exit(exit_code: Option<i32>) -> bool {
    match exit_code {
        Some(127) => true,
        #[cfg(windows)]
        Some(9009) => true,
        _ => false,
    }
}

/// Extracts concrete external executables required by a shell command string (e.g. a guard rule),
/// respecting quotes, chained commands (`&&`, `||`, `;`, `|`, `&`), leading `KEY=VAL` env
/// assignments, shell builtins, and transparent wrappers (`env`, `command`, `exec`, `nohup`, `time`).
pub fn extract_required_executables(command_line: &str) -> Vec<String> {
    extract_required_executables_inner(command_line, true)
}

/// Like [`extract_required_executables`], but omits relative paths (such as `./scripts/check.sh`)
/// so abstract node readiness probes can check installed global binaries without workspace checkouts.
pub fn extract_bare_or_abs_executables(command_line: &str) -> Vec<String> {
    extract_required_executables_inner(command_line, false)
}

/// Merges shell-extracted executables with explicitly declared `required_tools` (e.g. tools
/// invoked indirectly inside a `Makefile` or script), preserving order and platform-consistent
/// deduplication. Relative path entries are omitted when `include_relative_paths` is false.
pub fn merge_required_executables(
    extracted: Vec<String>,
    declared: &[String],
    include_relative_paths: bool,
) -> Vec<String> {
    let mut out = Vec::with_capacity(extracted.len() + declared.len());
    let mut seen = HashSet::new();
    let push_unique = |raw: &str, out: &mut Vec<String>, seen: &mut HashSet<String>| {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return;
        }
        let has_sep = trimmed.contains('/') || (cfg!(windows) && trimmed.contains('\\'));
        if has_sep && !Path::new(trimmed).is_absolute() && !include_relative_paths {
            return;
        }
        let key = if cfg!(windows) {
            trimmed.to_ascii_lowercase()
        } else {
            trimmed.to_string()
        };
        if seen.insert(key) {
            out.push(trimmed.to_string());
        }
    };
    for cmd in &extracted {
        let key = if cfg!(windows) {
            cmd.to_ascii_lowercase()
        } else {
            cmd.clone()
        };
        if seen.insert(key) {
            out.push(cmd.clone());
        }
    }
    for tool in declared {
        push_unique(tool, &mut out, &mut seen);
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SegmentConnector {
    Start,
    Seq,
    And,
    Or,
    Pipe,
    Background,
}

#[derive(Debug, Clone)]
struct ShellSegment {
    text: String,
    preceded_by: SegmentConnector,
    followed_by_or: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SegmentCommandHead {
    External(String),
    Probe,
    CwdChange,
    EnvMutation,
    CaseStart,
    CaseEnd,
    IfStart,
    IfEnd,
    BuiltinOther,
}

fn extract_required_executables_inner(
    command_line: &str,
    include_relative_paths: bool,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut in_case_depth: usize = 0;
    let mut in_if_depth: usize = 0;
    let mut seen_cwd_change = false;
    let mut seen_env_mutation = false;
    let mut prev_was_probe = false;

    for (seg_idx, segment) in split_shell_segments(command_line).into_iter().enumerate() {
        let tokens = tokenize_shell_segment(&segment.text);
        let head = extract_command_head_from_tokens(&tokens);

        match head {
            SegmentCommandHead::CaseStart => {
                in_case_depth += 1;
                prev_was_probe = false;
                continue;
            }
            SegmentCommandHead::CaseEnd => {
                in_case_depth = in_case_depth.saturating_sub(1);
                prev_was_probe = false;
                continue;
            }
            SegmentCommandHead::IfStart => {
                in_if_depth += 1;
                prev_was_probe = false;
                continue;
            }
            SegmentCommandHead::IfEnd => {
                in_if_depth = in_if_depth.saturating_sub(1);
                prev_was_probe = false;
                continue;
            }
            SegmentCommandHead::CwdChange => {
                seen_cwd_change = true;
                prev_was_probe = false;
                continue;
            }
            SegmentCommandHead::EnvMutation => {
                seen_env_mutation = true;
                prev_was_probe = false;
                continue;
            }
            SegmentCommandHead::Probe => {
                prev_was_probe = true;
                continue;
            }
            SegmentCommandHead::BuiltinOther => {
                prev_was_probe = false;
                continue;
            }
            SegmentCommandHead::External(cmd) => {
                let is_fallback_or =
                    segment.preceded_by == SegmentConnector::Or || segment.followed_by_or;
                let is_gated_by_probe =
                    prev_was_probe && segment.preceded_by == SegmentConnector::And;
                prev_was_probe = false;

                if in_case_depth > 0
                    || in_if_depth > 0
                    || seen_env_mutation
                    || is_fallback_or
                    || is_gated_by_probe
                {
                    continue;
                }

                let has_sep = cmd.contains('/') || (cfg!(windows) && cmd.contains('\\'));
                if has_sep
                    && !Path::new(&cmd).is_absolute()
                    && (!include_relative_paths || seen_cwd_change || seg_idx > 0)
                {
                    continue;
                }

                let dedup_key = if cfg!(windows) {
                    cmd.to_ascii_lowercase()
                } else {
                    cmd.clone()
                };
                if seen.insert(dedup_key) {
                    out.push(cmd);
                }
            }
        }
    }

    out
}

fn read_heredoc_delimiter(chars: &[char], start_idx: usize) -> Option<String> {
    let mut j = start_idx;
    while j < chars.len() && matches!(chars[j], ' ' | '\t') {
        j += 1;
    }
    let mut delim = String::new();
    let mut in_single = false;
    let mut in_double = false;
    while j < chars.len() {
        let c = chars[j];
        if !in_single
            && !in_double
            && (c.is_whitespace() || matches!(c, ';' | '|' | '&' | '<' | '>'))
        {
            break;
        }
        if !in_double && c == '\'' {
            in_single = !in_single;
            j += 1;
            continue;
        }
        if !in_single && c == '"' {
            in_double = !in_double;
            j += 1;
            continue;
        }
        if cfg!(not(windows)) && !in_single && c == '\\' && j + 1 < chars.len() {
            delim.push(chars[j + 1]);
            j += 2;
            continue;
        }
        delim.push(c);
        j += 1;
    }
    if delim.is_empty() { None } else { Some(delim) }
}

fn consume_heredoc_bodies(
    chars: &[char],
    mut i: usize,
    pending: &mut Vec<(String, bool)>,
) -> usize {
    while !pending.is_empty() && i < chars.len() {
        let (delim, strip_tabs) = pending.remove(0);
        while i < chars.len() {
            let line_start = i;
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            let raw_line: String = chars[line_start..i].iter().collect();
            if i < chars.len() && chars[i] == '\n' {
                i += 1;
            }
            let mut trimmed = raw_line.trim_end_matches('\r');
            if strip_tabs {
                trimmed = trimmed.trim_start_matches('\t');
            }
            if trimmed == delim {
                break;
            }
        }
    }
    pending.clear();
    i
}

fn split_shell_segments(command_line: &str) -> Vec<ShellSegment> {
    let mut segments: Vec<ShellSegment> = Vec::new();
    let mut cur = String::new();
    let mut preceded_by = SegmentConnector::Start;
    let mut pending_heredocs: Vec<(String, bool)> = Vec::new();
    let chars: Vec<char> = command_line.chars().collect();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;

    let push_segment = |segments: &mut Vec<ShellSegment>,
                        cur: &mut String,
                        preceded_by: &mut SegmentConnector,
                        next_conn: SegmentConnector| {
        if next_conn == SegmentConnector::Or
            && let Some(prev) = segments.last_mut()
            && cur.trim().is_empty()
        {
            prev.followed_by_or = true;
        }
        let text = std::mem::take(cur);
        if !text.trim().is_empty() {
            segments.push(ShellSegment {
                text,
                preceded_by: *preceded_by,
                followed_by_or: next_conn == SegmentConnector::Or,
            });
        }
        *preceded_by = next_conn;
    };

    while i < chars.len() {
        let c = chars[i];
        if cfg!(not(windows)) && !in_single && c == '\\' {
            cur.push(c);
            if i + 1 < chars.len() {
                cur.push(chars[i + 1]);
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if !in_double && c == '\'' {
            in_single = !in_single;
            cur.push(c);
            i += 1;
            continue;
        }
        if !in_single && c == '"' {
            in_double = !in_double;
            cur.push(c);
            i += 1;
            continue;
        }
        if !in_single && !in_double {
            // Skip Unix shell comments starting with unquoted '#' at word boundary.
            if c == '#'
                && (i == 0
                    || chars[i - 1].is_whitespace()
                    || matches!(chars[i - 1], ';' | '|' | '&' | '(' | '{' | '\n' | '\r'))
            {
                while i < chars.len() && chars[i] != '\n' {
                    i += 1;
                }
                continue;
            }
            // Skip Windows batch '::' comments at start of segment/line.
            if cfg!(windows) && c == ':' && chars.get(i + 1) == Some(&':') && cur.trim().is_empty()
            {
                while i < chars.len() && !matches!(chars[i], '\n' | '\r') {
                    i += 1;
                }
                continue;
            }
            // Track heredoc delimiter (<<EOF / <<-EOF), but leave here-strings (<<<) alone.
            if c == '<' && chars.get(i + 1) == Some(&'<') {
                if chars.get(i + 2) == Some(&'<') {
                    cur.push_str("<<<");
                    i += 3;
                    continue;
                }
                let strip_tabs = chars.get(i + 2) == Some(&'-');
                let delim_start = i + if strip_tabs { 3 } else { 2 };
                if let Some(delim) = read_heredoc_delimiter(&chars, delim_start) {
                    pending_heredocs.push((delim, strip_tabs));
                }
                cur.push_str("<<");
                if strip_tabs {
                    cur.push('-');
                    i += 3;
                } else {
                    i += 2;
                }
                continue;
            }
            // Preserve redirection operators like 2>&1, >&2, &>, <&0, >| without splitting on '&' or '|'.
            if (matches!(c, '>' | '<') && chars.get(i + 1) == Some(&'&'))
                || (c == '&' && chars.get(i + 1) == Some(&'>'))
                || (c == '>' && chars.get(i + 1) == Some(&'|'))
            {
                cur.push(c);
                cur.push(chars[i + 1]);
                i += 2;
                continue;
            }
            if c == '&' && chars.get(i + 1) == Some(&'&') {
                push_segment(
                    &mut segments,
                    &mut cur,
                    &mut preceded_by,
                    SegmentConnector::And,
                );
                i += 2;
                continue;
            }
            if c == '|' && chars.get(i + 1) == Some(&'|') {
                push_segment(
                    &mut segments,
                    &mut cur,
                    &mut preceded_by,
                    SegmentConnector::Or,
                );
                i += 2;
                continue;
            }
            if matches!(c, ';' | '|' | '&' | '\n' | '\r') {
                let conn = match c {
                    '|' => SegmentConnector::Pipe,
                    '&' => SegmentConnector::Background,
                    _ => SegmentConnector::Seq,
                };
                push_segment(&mut segments, &mut cur, &mut preceded_by, conn);
                i += 1;
                if c == '\n' && !pending_heredocs.is_empty() {
                    i = consume_heredoc_bodies(&chars, i, &mut pending_heredocs);
                }
                continue;
            }
        }
        cur.push(c);
        i += 1;
    }
    if !cur.trim().is_empty() {
        segments.push(ShellSegment {
            text: cur,
            preceded_by,
            followed_by_or: false,
        });
    }
    segments
}

#[derive(Debug, Clone)]
struct ShellToken {
    value: String,
    was_quoted: bool,
    key_was_quoted: bool,
}

fn tokenize_shell_segment(segment: &str) -> Vec<ShellToken> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut in_token = false;
    let mut was_quoted = false;
    let mut key_was_quoted = false;
    let mut in_single = false;
    let mut in_double = false;
    let chars: Vec<char> = segment.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];
        if cfg!(not(windows)) && !in_single && c == '\\' {
            in_token = true;
            if i + 1 < chars.len() {
                cur.push(chars[i + 1]);
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if !in_double && c == '\'' {
            in_token = true;
            was_quoted = true;
            if !cur.contains('=') {
                key_was_quoted = true;
            }
            in_single = !in_single;
            i += 1;
            continue;
        }
        if !in_single && c == '"' {
            in_token = true;
            was_quoted = true;
            if !cur.contains('=') {
                key_was_quoted = true;
            }
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double && c.is_whitespace() {
            if in_token {
                tokens.push(ShellToken {
                    value: std::mem::take(&mut cur),
                    was_quoted,
                    key_was_quoted,
                });
                in_token = false;
                was_quoted = false;
                key_was_quoted = false;
            }
            i += 1;
            continue;
        }
        in_token = true;
        cur.push(c);
        i += 1;
    }
    if in_token {
        tokens.push(ShellToken {
            value: cur,
            was_quoted,
            key_was_quoted,
        });
    }
    tokens
}

fn is_env_assignment_token(tok: &ShellToken) -> Option<&str> {
    if tok.key_was_quoted {
        return None;
    }
    let (k, _) = tok.value.split_once('=')?;
    if is_valid_env_key(k) { Some(k) } else { None }
}

fn is_redirection_token(tok: &str) -> Option<bool> {
    if let Some(after) = tok.strip_prefix("&>>").or_else(|| tok.strip_prefix("&>")) {
        return Some(after.is_empty());
    }
    let stripped = tok.trim_start_matches(|c: char| c.is_ascii_digit());
    if !(stripped.starts_with('>') || stripped.starts_with('<')) {
        return None;
    }
    if matches!(
        stripped,
        ">" | ">>" | ">|" | "<" | "<<" | "<<-" | "<<<" | "<>" | ">&" | "<&"
    ) {
        return Some(true);
    }
    Some(false)
}

fn is_dynamic_command_token(tok: &str) -> bool {
    tok.contains('$') || tok.contains('%') || tok.contains('`')
}

fn is_shell_builtin(cmd: &str) -> bool {
    #[cfg(not(windows))]
    {
        matches!(
            cmd,
            ":" | "."
                | "["
                | "[["
                | "]]"
                | "{"
                | "}"
                | "("
                | ")"
                | "!"
                | "alias"
                | "bg"
                | "break"
                | "builtin"
                | "case"
                | "cd"
                | "command"
                | "continue"
                | "declare"
                | "do"
                | "done"
                | "echo"
                | "elif"
                | "else"
                | "esac"
                | "eval"
                | "exec"
                | "exit"
                | "export"
                | "false"
                | "fg"
                | "fi"
                | "for"
                | "function"
                | "hash"
                | "if"
                | "in"
                | "jobs"
                | "local"
                | "popd"
                | "printf"
                | "pushd"
                | "pwd"
                | "read"
                | "readonly"
                | "return"
                | "select"
                | "set"
                | "shift"
                | "source"
                | "test"
                | "then"
                | "time"
                | "trap"
                | "true"
                | "type"
                | "typeset"
                | "ulimit"
                | "umask"
                | "unalias"
                | "unset"
                | "until"
                | "wait"
                | "while"
        )
    }
    #[cfg(windows)]
    {
        matches!(
            cmd.to_ascii_lowercase().as_str(),
            "assoc"
                | "break"
                | "call"
                | "cd"
                | "chdir"
                | "cls"
                | "color"
                | "copy"
                | "date"
                | "del"
                | "dir"
                | "do"
                | "echo"
                | "else"
                | "endlocal"
                | "erase"
                | "exit"
                | "for"
                | "ftype"
                | "goto"
                | "if"
                | "in"
                | "md"
                | "mkdir"
                | "mklink"
                | "move"
                | "path"
                | "pause"
                | "popd"
                | "prompt"
                | "pushd"
                | "rd"
                | "rem"
                | "ren"
                | "rename"
                | "rmdir"
                | "set"
                | "setlocal"
                | "shift"
                | "start"
                | "time"
                | "title"
                | "type"
                | "ver"
                | "verify"
                | "vol"
                | "true"
        )
    }
}

fn extract_command_head_from_tokens(tokens: &[ShellToken]) -> SegmentCommandHead {
    let mut i = 0;
    let mut saw_path_assign = false;

    while i < tokens.len() {
        let mut val = tokens[i].value.trim();
        let was_quoted = tokens[i].was_quoted;
        if val.is_empty() {
            i += 1;
            continue;
        }
        if let Some(env_key) = is_env_assignment_token(&tokens[i]) {
            if env_key == "PATH" || (cfg!(windows) && env_key.eq_ignore_ascii_case("PATH")) {
                saw_path_assign = true;
            }
            i += 1;
            continue;
        }
        if !was_quoted {
            if cfg!(windows) {
                while let Some(rest) = val.strip_prefix('@') {
                    val = rest.trim();
                }
                if val.is_empty() {
                    i += 1;
                    continue;
                }
            }
            if val.starts_with("((") {
                return SegmentCommandHead::BuiltinOther;
            }
            while let Some(rest) = val.strip_prefix('(').or_else(|| val.strip_prefix('{')) {
                val = rest.trim();
            }
            while let Some(rest) = val.strip_prefix('!') {
                val = rest.trim();
            }
            if val.is_empty() {
                i += 1;
                continue;
            }
            if cfg!(not(windows)) && val == "case" {
                return SegmentCommandHead::CaseStart;
            }
            if cfg!(not(windows)) && val == "esac" {
                return SegmentCommandHead::CaseEnd;
            }
            if cfg!(not(windows)) && val == "if" {
                return SegmentCommandHead::IfStart;
            }
            if cfg!(not(windows)) && val == "fi" {
                return SegmentCommandHead::IfEnd;
            }
            if cfg!(windows) && val.eq_ignore_ascii_case("if") {
                return SegmentCommandHead::BuiltinOther;
            }
            if matches!(val, "then" | "else") {
                i += 1;
                continue;
            }
            if cfg!(not(windows)) && val == "elif" {
                return SegmentCommandHead::BuiltinOther;
            }
            if matches!(val, "do" | "while" | "until") {
                i += 1;
                continue;
            }
            if matches!(val, "for" | "select" | "function") {
                return SegmentCommandHead::BuiltinOther;
            }
            if let Some(needs_next) = is_redirection_token(val) {
                i += if needs_next { 2 } else { 1 };
                continue;
            }
            if matches!(val, "cd" | "pushd" | "popd")
                || (cfg!(windows) && val.eq_ignore_ascii_case("chdir"))
            {
                return SegmentCommandHead::CwdChange;
            }
            if matches!(val, "source" | "." | "export")
                || (cfg!(windows) && matches!(val.to_ascii_lowercase().as_str(), "set" | "path"))
            {
                return SegmentCommandHead::EnvMutation;
            }
            if matches!(val, "which" | "type" | "hash") {
                return SegmentCommandHead::Probe;
            }
            if val == "env" {
                i += 1;
                while i < tokens.len() {
                    let arg = tokens[i].value.as_str();
                    if arg.starts_with('-') {
                        if matches!(arg, "-u" | "-C" | "-S") {
                            i += 2;
                        } else {
                            i += 1;
                        }
                    } else if let Some(env_key) = is_env_assignment_token(&tokens[i]) {
                        if env_key == "PATH"
                            || (cfg!(windows) && env_key.eq_ignore_ascii_case("PATH"))
                        {
                            saw_path_assign = true;
                        }
                        i += 1;
                    } else {
                        break;
                    }
                }
                continue;
            }
            if val == "command" {
                let mut is_probe = false;
                i += 1;
                while i < tokens.len() && tokens[i].value.starts_with('-') {
                    if tokens[i].value.contains('v') || tokens[i].value.contains('V') {
                        is_probe = true;
                    }
                    i += 1;
                }
                if is_probe {
                    return SegmentCommandHead::Probe;
                }
                continue;
            }
            if matches!(val, "exec" | "nohup" | "time") {
                i += 1;
                while i < tokens.len() && tokens[i].value.starts_with('-') {
                    i += 1;
                }
                continue;
            }
            if is_shell_builtin(val) {
                if cfg!(windows) && val.eq_ignore_ascii_case("call") {
                    i += 1;
                    continue;
                }
                return SegmentCommandHead::BuiltinOther;
            }
        }
        if is_dynamic_command_token(val) {
            return SegmentCommandHead::BuiltinOther;
        }
        let cleaned = val.trim_end_matches([')', '}']);
        if cleaned.is_empty() || is_shell_builtin(cleaned) || is_dynamic_command_token(cleaned) {
            return SegmentCommandHead::BuiltinOther;
        }
        if saw_path_assign {
            return SegmentCommandHead::EnvMutation;
        }
        return SegmentCommandHead::External(cleaned.to_string());
    }

    if saw_path_assign {
        SegmentCommandHead::EnvMutation
    } else {
        SegmentCommandHead::BuiltinOther
    }
}

fn tool_install_hint(command: &str) -> &'static str {
    let base = Path::new(command)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(command)
        .trim_end_matches(".exe")
        .trim_end_matches(".cmd")
        .trim_end_matches(".bat")
        .to_ascii_lowercase();
    match base.as_str() {
        "cargo" | "rustc" | "rustfmt" | "clippy-driver" => {
            "请使用 Rust 官方默认安装器 rustup 安装工具链（Linux/macOS 默认 ~/.cargo/bin；Windows 默认 %USERPROFILE%\\.cargo\\bin）"
        }
        "node" | "npm" | "npx" | "corepack" => {
            "请按 Node.js 官方默认方式安装（官方安装包或 nvm/fnm/volta 默认目录）"
        }
        "go" | "gofmt" => {
            "请按 Go 官方默认方式安装（Linux/macOS 默认 /usr/local/go/bin 或 ~/go/bin；Windows 默认安装包）"
        }
        "make" => {
            "请通过系统官方开发工具安装 make（Linux: build-essential；macOS: xcode-select --install；Windows: 官方安装路径）"
        }
        "git" => "请使用 Git 官方默认安装包安装，并确保在默认系统或用户 PATH 中可用",
        "python" | "python3" => "请使用 Python 官方默认安装包或系统包管理器安装",
        "agy" => "请按 Antigravity CLI 官方默认方式安装，并确认当前用户终端可执行 `agy --version`",
        "workorch" => {
            "请安装 WorkOrch（Linux/macOS: `curl -fsSL https://raw.githubusercontent.com/muidea/workorch/master/scripts/install.sh | sh`；Windows: `irm https://raw.githubusercontent.com/muidea/workorch/master/scripts/install.ps1 | iex`），并确认当前用户终端可执行 `workorch --version`"
        }
        _ => "请按该工具的官方默认安装方式部署，无需自定义额外搜索目录",
    }
}

pub fn build_missing_dependency_guidance(
    command: &str,
    env_source: &str,
    path_summary: &str,
) -> String {
    let install_tip = tool_install_hint(command);
    let verify_cmd = if cfg!(windows) {
        format!("where {command}")
    } else {
        format!("which {command}")
    };
    let account_tip = if cfg!(windows) {
        "若宿主机服务以 LocalSystem 运行而工具装在个人用户目录，请确认服务运行账户可访问默认系统或用户 PATH；若通过普通用户终端可找到工具，请核对系统/用户环境变量 PATH"
    } else {
        "若宿主机终端可执行但此处未找到，请在宿主机当前用户终端运行 `which` 核对路径，并确认环境初始化已由该用户默认登录 Shell 配置文件（~/.profile、~/.bashrc、~/.zshrc）加载；同时确认服务运行账户与工具安装账户一致"
    };
    format!(
        "1) 安装方式：{install_tip}（安装完成后无需重启 Agent，下次执行将自动复核识别）；\
         2) 排查核对：运行 `{verify_cmd}` 验证可用性；当前环境派生来源=`{env_source}`，生效 PATH=`{path_summary}`；\
         3) 权限与配置文件：{account_tip}。"
    )
}

pub fn format_preflight_missing_banner(
    context_label: &str,
    missing: &[String],
    snapshot: &HostEnvSnapshot,
    refreshed: bool,
) -> String {
    let missing_joined = if missing.is_empty() {
        "(unknown)".to_string()
    } else {
        missing.join(", ")
    };
    let primary_cmd = missing.first().map(String::as_str).unwrap_or("tool");
    let path_summary = snapshot.effective_path_summary(240);
    let refresh_note = if refreshed {
        "，已实时重派生复核 1 次"
    } else {
        ""
    };
    let warn_note = snapshot
        .warning
        .as_deref()
        .map(|w| format!("\n- 环境派生提示：{w}"))
        .unwrap_or_default();
    let guidance = build_missing_dependency_guidance(primary_cmd, &snapshot.source, &path_summary);
    format!(
        "{PREFLIGHT_MISSING_DEPENDENCY_TAG} 使用前依赖预检未通过（{context_label}）：当前托管节点缺少必需命令 `{missing_joined}`。\n\
         - 环境派生来源：自动继承当前宿主工作环境（`{}`{refresh_note}）\n\
         - 当前生效 PATH（节选）：`{path_summary}`{warn_note}\n\
         - 安装与排查指引：{guidance}",
        snapshot.source
    )
}

pub fn format_runtime_not_found_diagnostic(
    exit_code: Option<i32>,
    snapshot: &HostEnvSnapshot,
) -> Option<String> {
    if !is_command_not_found_exit(exit_code) {
        return None;
    }
    let code = exit_code.unwrap_or(127);
    let path_summary = snapshot.effective_path_summary(220);
    let verify = if cfg!(windows) {
        "where <缺失命令>"
    } else {
        "which <缺失命令>"
    };
    Some(format!(
        "{PREFLIGHT_MISSING_DEPENDENCY_TAG} 子脚本执行期间报告命令不存在 (exit={code})。\n\
         - 环境派生来源：`{}`；生效 PATH（节选）：`{path_summary}`\n\
         - 排查建议：请按对应工具官方默认方式安装后重试（无需重启 Agent），或在宿主机用户终端执行 `{verify}` 确认默认环境已正常加载。",
        snapshot.source
    ))
}

pub async fn preflight_tools_request(
    cache: &HostEnvCache,
    node_id: &str,
    req: &PreflightToolsRequest,
) -> PreflightToolsResponse {
    let mut tool_sources: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for rule in &req.rules {
        if !current_platform_matches(&rule.platforms) {
            continue;
        }
        let label = if rule.name.trim().is_empty() {
            rule.id.clone()
        } else {
            format!("{} ({})", rule.name.trim(), rule.id.trim())
        };
        for cmd in merge_required_executables(
            extract_bare_or_abs_executables(&rule.command),
            &rule.required_tools,
            false,
        ) {
            let entry = tool_sources.entry(cmd).or_default();
            if !entry.contains(&label) {
                entry.push(label.clone());
            }
        }
    }
    for extra in &req.extra_tools {
        let trimmed = extra.trim();
        if !trimmed.is_empty() {
            let entry = tool_sources.entry(trimmed.to_string()).or_default();
            let tag = "node_core".to_string();
            if !entry.contains(&tag) {
                entry.push(tag);
            }
        }
    }

    let mut snap = if req.refresh {
        cache.refresh_if_allowed(true, None).await.0
    } else {
        cache.snapshot().await
    };

    let mut checked_tools: Vec<String> = tool_sources.keys().cloned().collect();
    checked_tools.sort();

    let find_missing = |s: &HostEnvSnapshot| -> Vec<String> {
        checked_tools
            .iter()
            .filter(|cmd| s.resolve_executable(cmd, None).is_none())
            .cloned()
            .collect()
    };

    let mut missing_cmds = find_missing(&snap);
    if !missing_cmds.is_empty() && !req.refresh {
        let (refreshed_snap, did_refresh) = cache
            .refresh_if_allowed(false, Some(snap.captured_at))
            .await;
        if did_refresh {
            snap = refreshed_snap;
            missing_cmds = find_missing(&snap);
        }
    }

    let path_summary = snap.effective_path_summary(240);
    let missing: Vec<PreflightMissingDependency> = missing_cmds
        .iter()
        .map(|cmd| PreflightMissingDependency {
            command: cmd.clone(),
            required_by: tool_sources.get(cmd).cloned().unwrap_or_default(),
            guidance: build_missing_dependency_guidance(cmd, &snap.source, &path_summary),
        })
        .collect();

    let ok = missing.is_empty();
    let summary = if ok {
        if checked_tools.is_empty() {
            format!(
                "托管节点 {} 已自动继承工作环境（{}），当前规则无需额外外部工具预检",
                node_id, snap.source
            )
        } else {
            format!(
                "托管节点 {} 已自动继承工作环境（{}），门禁所需 {} 项工具均已就绪（{}）",
                node_id,
                snap.source,
                checked_tools.len(),
                checked_tools.join(", ")
            )
        }
    } else {
        let names: Vec<&str> = missing.iter().map(|m| m.command.as_str()).collect();
        format!(
            "托管节点 {} 执行前依赖预检发现 {} 项缺失工具：{}（环境来源：{}）",
            node_id,
            missing.len(),
            names.join(", "),
            snap.source
        )
    };

    PreflightToolsResponse {
        ok,
        node_id: node_id.to_string(),
        platform: current_os_tag().to_string(),
        env_source: snap.source,
        effective_path_summary: path_summary,
        checked_tools,
        missing,
        summary,
    }
}

async fn detect_host_working_env() -> HostEnvSnapshot {
    #[cfg(unix)]
    {
        detect_unix_host_working_env().await
    }
    #[cfg(windows)]
    {
        detect_windows_host_working_env().await
    }
    #[cfg(not(any(unix, windows)))]
    {
        HostEnvSnapshot::from_process_inherited(None)
    }
}

pub fn windows_profile_default_bin_dirs(profile_root: &Path) -> Vec<PathBuf> {
    let candidates = [
        profile_root
            .join("AppData")
            .join("Local")
            .join("Programs")
            .join("workorch"),
        profile_root.join(".local").join("bin"),
        profile_root.join(".cargo").join("bin"),
        profile_root.join("AppData").join("Roaming").join("npm"),
        profile_root.join("go").join("bin"),
        profile_root.join("scoop").join("shims"),
        profile_root
            .join("AppData")
            .join("Local")
            .join("Programs")
            .join("Antigravity")
            .join("resources")
            .join("app")
            .join("bin"),
        profile_root
            .join("AppData")
            .join("Local")
            .join("Programs")
            .join("antigravity-cli"),
    ];
    candidates.into_iter().filter(|p| p.is_dir()).collect()
}

#[cfg(windows)]
fn discover_windows_user_profile_dirs_fallback() -> Vec<PathBuf> {
    let sys_drive = std::env::var("SystemDrive")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "C:".to_string());
    let users_dir = PathBuf::from(format!(
        r"{}\Users",
        sys_drive.trim_end_matches(['\\', '/'])
    ));
    let Ok(entries) = std::fs::read_dir(&users_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if is_windows_ignored_users_subdir(&name) {
            continue;
        }
        out.push(path);
    }
    out.sort();
    out
}

pub fn default_acp_candidate_bin_dirs(
    home_dir: Option<&str>,
    extra_windows_profile_roots: &[PathBuf],
) -> Vec<PathBuf> {
    let mut extras: Vec<PathBuf> = Vec::new();
    #[cfg(unix)]
    {
        let _ = extra_windows_profile_roots;
        if let Some(home) = home_dir
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(PathBuf::from))
        {
            for cand in [
                home.join(".local").join("bin"),
                home.join(".cargo").join("bin"),
                home.join("bin"),
                home.join("go").join("bin"),
            ] {
                if cand.is_dir() {
                    extras.push(cand);
                }
            }
        }
        if cfg!(target_os = "macos") {
            let hb = PathBuf::from("/opt/homebrew/bin");
            if hb.is_dir() {
                extras.push(hb);
            }
        }
        let usr_local = PathBuf::from("/usr/local/bin");
        if usr_local.is_dir() {
            extras.push(usr_local);
        }
    }
    #[cfg(windows)]
    {
        let _ = home_dir;
        if let Some(local_app_data) = std::env::var_os("LOCALAPPDATA") {
            let base = PathBuf::from(local_app_data);
            for cand in [
                base.join("Programs").join("workorch"),
                base.join("Programs")
                    .join("Antigravity")
                    .join("resources")
                    .join("app")
                    .join("bin"),
                base.join("Programs").join("antigravity-cli"),
            ] {
                if cand.is_dir() {
                    extras.push(cand);
                }
            }
        }
        if let Some(user_profile) = std::env::var_os("USERPROFILE") {
            let base = PathBuf::from(user_profile);
            for cand in [
                base.join(".local").join("bin"),
                base.join(".cargo").join("bin"),
                base.join("go").join("bin"),
                base.join("scoop").join("shims"),
            ] {
                if cand.is_dir() {
                    extras.push(cand);
                }
            }
        }
        if let Some(app_data) = std::env::var_os("APPDATA") {
            let npm_dir = PathBuf::from(app_data).join("npm");
            if npm_dir.is_dir() {
                extras.push(npm_dir);
            }
        }
        if let Some(program_data) = std::env::var_os("ProgramData") {
            let choco_dir = PathBuf::from(program_data).join("chocolatey").join("bin");
            if choco_dir.is_dir() {
                extras.push(choco_dir);
            }
        }
        let mut seen_roots = HashSet::new();
        let mut roots: Vec<PathBuf> = extra_windows_profile_roots.to_vec();
        if is_windows_system_account() {
            roots.extend(discover_windows_user_profile_dirs_fallback());
        }
        for root in roots {
            let key = root
                .to_string_lossy()
                .trim_end_matches(['\\', '/'])
                .to_ascii_lowercase();
            if key.is_empty() || !seen_roots.insert(key) {
                continue;
            }
            extras.extend(windows_profile_default_bin_dirs(&root));
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (home_dir, extra_windows_profile_roots);
    }
    extras
}

pub fn append_default_acp_bin_dirs(
    path_str: &str,
    home_dir: Option<&str>,
    extra_windows_profile_roots: &[PathBuf],
) -> String {
    let extras = default_acp_candidate_bin_dirs(home_dir, extra_windows_profile_roots);
    if extras.is_empty() {
        return path_str.to_string();
    }
    let extra_str = match std::env::join_paths(&extras) {
        Ok(j) => j.to_string_lossy().to_string(),
        Err(_) => return path_str.to_string(),
    };
    merge_paths(Some(path_str), Some(&extra_str))
}

fn normalize_path_dir_key(dir: &Path) -> String {
    let s = dir.to_string_lossy();
    if cfg!(windows) {
        s.trim_end_matches(['\\', '/']).to_ascii_lowercase()
    } else if s == "/" {
        "/".to_string()
    } else {
        s.trim_end_matches('/').to_string()
    }
}

pub fn has_unindexed_default_acp_bin_dir(path_str: &str, home_dir: Option<&str>) -> bool {
    let present: HashSet<String> = std::env::split_paths(path_str)
        .filter(|d| !d.as_os_str().is_empty())
        .map(|d| normalize_path_dir_key(&d))
        .collect();
    default_acp_candidate_bin_dirs(home_dir, &[])
        .into_iter()
        .any(|cand| !present.contains(&normalize_path_dir_key(&cand)))
}

#[cfg(unix)]
async fn detect_unix_host_working_env() -> HostEnvSnapshot {
    let (shell, home_opt) = detect_unix_login_shell_and_home();
    let shell_disp = shell.to_string_lossy().to_string();
    let fallback_path = std::env::var("PATH").ok();

    match probe_unix_shell(
        &shell,
        home_opt.as_deref(),
        true,
        UNIX_INTERACTIVE_PROBE_TIMEOUT,
    )
    .await
    {
        Ok(raw) if raw.get("PATH").is_some_and(|p| !p.trim().is_empty()) => {
            let merged_path = append_default_acp_bin_dirs(
                &merge_paths(
                    raw.get("PATH").map(String::as_str),
                    fallback_path.as_deref(),
                ),
                home_opt.as_deref(),
                &[],
            );
            HostEnvSnapshot {
                path: merged_path,
                inherited_vars: filter_safe_inherited_vars(&raw),
                shell_proxy_vars: filter_shell_proxy_vars(&raw),
                source: format!("shell:{shell_disp} -lic"),
                warning: None,
                captured_at: Instant::now(),
            }
        }
        Err(inter_err) => {
            match probe_unix_shell(
                &shell,
                home_opt.as_deref(),
                false,
                UNIX_LOGIN_FALLBACK_TIMEOUT,
            )
            .await
            {
                Ok(raw) if raw.get("PATH").is_some_and(|p| !p.trim().is_empty()) => {
                    let merged_path = append_default_acp_bin_dirs(
                        &merge_paths(
                            raw.get("PATH").map(String::as_str),
                            fallback_path.as_deref(),
                        ),
                        home_opt.as_deref(),
                        &[],
                    );
                    HostEnvSnapshot {
                        path: merged_path,
                        inherited_vars: filter_safe_inherited_vars(&raw),
                        shell_proxy_vars: filter_shell_proxy_vars(&raw),
                        source: format!("shell:{shell_disp} -lc"),
                        warning: Some(format!(
                            "交互登录 Shell 探测降级为 `-lc`（原因为：{inter_err}）；若工具初始化位于 ~/.bashrc 交互分支，请核对 Shell 配置是否无阻塞返回"
                        )),
                        captured_at: Instant::now(),
                    }
                }
                Err(login_err) => {
                    let mut snap = HostEnvSnapshot::from_process_inherited(Some(format!(
                        "自动派生用户工作环境 `{shell_disp}` 失败（-lic: {inter_err}; -lc: {login_err}），已退回进程继承 PATH"
                    )));
                    snap.path = append_default_acp_bin_dirs(&snap.path, home_opt.as_deref(), &[]);
                    snap
                }
                Ok(_) => {
                    let mut snap = HostEnvSnapshot::from_process_inherited(Some(format!(
                        "自动派生用户工作环境 `{shell_disp}` 未返回有效 PATH（-lic: {inter_err}），已退回进程继承 PATH"
                    )));
                    snap.path = append_default_acp_bin_dirs(&snap.path, home_opt.as_deref(), &[]);
                    snap
                }
            }
        }
        Ok(_) => {
            if let Ok(raw) = probe_unix_shell(
                &shell,
                home_opt.as_deref(),
                false,
                UNIX_LOGIN_FALLBACK_TIMEOUT,
            )
            .await
                && raw.get("PATH").is_some_and(|p| !p.trim().is_empty())
            {
                let merged_path = append_default_acp_bin_dirs(
                    &merge_paths(
                        raw.get("PATH").map(String::as_str),
                        fallback_path.as_deref(),
                    ),
                    home_opt.as_deref(),
                    &[],
                );
                return HostEnvSnapshot {
                    path: merged_path,
                    inherited_vars: filter_safe_inherited_vars(&raw),
                    shell_proxy_vars: filter_shell_proxy_vars(&raw),
                    source: format!("shell:{shell_disp} -lc"),
                    warning: Some("交互登录 Shell 未返回非空 PATH，已降级使用 `-lc`".to_string()),
                    captured_at: Instant::now(),
                };
            }
            let mut snap = HostEnvSnapshot::from_process_inherited(Some(format!(
                "Shell `{shell_disp}` 探测未返回非空 PATH，已退回进程继承 PATH"
            )));
            snap.path = append_default_acp_bin_dirs(&snap.path, home_opt.as_deref(), &[]);
            snap
        }
    }
}

#[cfg(unix)]
fn is_nologin_shell(path: &Path) -> bool {
    let base = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    matches!(base.as_str(), "nologin" | "false" | "true")
}

#[cfg(unix)]
fn is_valid_unix_shell(path: &Path) -> bool {
    path.is_absolute() && is_executable_file(path) && !is_nologin_shell(path)
}

#[cfg(unix)]
fn read_current_euid() -> Option<u32> {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("Uid:")
                && let Some(euid_str) = rest.split_whitespace().nth(1)
                && let Ok(uid) = euid_str.parse::<u32>()
            {
                return Some(uid);
            }
        }
    }
    None
}

#[cfg(unix)]
fn parse_passwd_line(line: &str) -> Option<(String, String, Option<String>, Option<PathBuf>)> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    let parts: Vec<&str> = trimmed.split(':').collect();
    if parts.len() < 7 {
        return None;
    }
    let username = parts[0].trim().to_string();
    let uid = parts[2].trim().to_string();
    let home = {
        let h = parts[5].trim();
        if h.is_empty() {
            None
        } else {
            Some(h.to_string())
        }
    };
    let shell_str = parts[6].trim();
    let shell = if shell_str.is_empty() {
        None
    } else {
        Some(PathBuf::from(shell_str))
    };
    Some((username, uid, home, shell))
}

#[cfg(any(target_os = "macos", all(unix, test)))]
fn parse_macos_dscl_user_output(output: &str) -> (Option<PathBuf>, Option<String>) {
    let mut shell = None;
    let mut home = None;
    for line in output.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("UserShell:") {
            let s = rest.trim();
            if !s.is_empty() {
                shell = Some(PathBuf::from(s));
            }
        } else if let Some(rest) = trimmed.strip_prefix("NFSHomeDirectory:") {
            let h = rest.trim();
            if !h.is_empty() {
                home = Some(h.to_string());
            }
        }
    }
    (shell, home)
}

#[cfg(unix)]
fn detect_current_unix_username() -> Option<String> {
    std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::process::Command::new("id")
                .arg("-un")
                .output()
                .ok()
                .filter(|o| o.status.success())
                .and_then(|o| {
                    let s = String::from_utf8_lossy(&o.stdout).trim().to_string();
                    if s.is_empty() { None } else { Some(s) }
                })
        })
}

#[cfg(target_os = "macos")]
fn query_macos_dscl_entry(username: &str) -> (Option<PathBuf>, Option<String>) {
    let Ok(out) = std::process::Command::new("dscl")
        .args([
            ".",
            "-read",
            &format!("/Users/{username}"),
            "UserShell",
            "NFSHomeDirectory",
        ])
        .output()
    else {
        return (None, None);
    };
    if !out.status.success() {
        return (None, None);
    }
    let (shell_opt, home_opt) = parse_macos_dscl_user_output(&String::from_utf8_lossy(&out.stdout));
    (shell_opt.filter(|s| is_valid_unix_shell(s)), home_opt)
}

#[cfg(all(unix, not(target_os = "macos")))]
fn query_nss_passwd_entry(key: &str) -> (Option<String>, Option<PathBuf>) {
    let Ok(out) = std::process::Command::new("getent")
        .args(["passwd", key])
        .output()
    else {
        return (None, None);
    };
    if !out.status.success() {
        return (None, None);
    }
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        if let Some((_, _, home, shell_opt)) = parse_passwd_line(line) {
            return (home, shell_opt.filter(|s| is_valid_unix_shell(s)));
        }
    }
    (None, None)
}

#[cfg(unix)]
fn truncate_chars_with_ellipsis(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let keep = max_chars.saturating_sub(1);
    let prefix: String = s.chars().take(keep).collect();
    format!("{prefix}…")
}

#[cfg(unix)]
fn detect_unix_login_shell_and_home() -> (PathBuf, Option<String>) {
    let euid_str = read_current_euid().map(|u| u.to_string());
    let env_user = detect_current_unix_username();

    let mut passwd_home: Option<String> = None;
    let mut passwd_shell: Option<PathBuf> = None;

    #[cfg(target_os = "macos")]
    if let Some(ref user) = env_user {
        let (dscl_shell, dscl_home) = query_macos_dscl_entry(user);
        if dscl_home.is_some() {
            passwd_home = dscl_home;
        }
        if dscl_shell.is_some() {
            passwd_shell = dscl_shell;
        }
    }

    if (passwd_shell.is_none() || passwd_home.is_none())
        && let Ok(passwd) = std::fs::read_to_string("/etc/passwd")
    {
        for line in passwd.lines() {
            let Some((username, uid, home, shell_opt)) = parse_passwd_line(line) else {
                continue;
            };
            let uid_matches = euid_str.as_deref().is_some_and(|u| uid == u);
            let user_matches =
                euid_str.is_none() && env_user.as_deref().is_some_and(|u| username == u);
            if uid_matches || user_matches {
                if passwd_home.is_none() {
                    passwd_home = home;
                }
                if passwd_shell.is_none() {
                    passwd_shell = shell_opt.filter(|s| is_valid_unix_shell(s));
                }
                break;
            }
        }
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    if passwd_shell.is_none() || passwd_home.is_none() {
        let nss_key = euid_str.as_deref().or(env_user.as_deref());
        if let Some(key) = nss_key {
            let (nss_home, nss_shell) = query_nss_passwd_entry(key);
            if passwd_home.is_none() {
                passwd_home = nss_home;
            }
            if passwd_shell.is_none() {
                passwd_shell = nss_shell;
            }
        }
    }

    if let Some(shell) = passwd_shell {
        return (shell, passwd_home);
    }

    if let Ok(env_shell) = std::env::var("SHELL") {
        let p = PathBuf::from(env_shell.trim());
        if is_valid_unix_shell(&p) {
            return (p, passwd_home);
        }
    }

    let candidates: &[&str] = if cfg!(target_os = "macos") {
        &[
            "/bin/zsh",
            "/bin/bash",
            "/usr/bin/zsh",
            "/usr/bin/bash",
            "/bin/sh",
        ]
    } else {
        &[
            "/bin/bash",
            "/bin/zsh",
            "/usr/bin/bash",
            "/usr/bin/zsh",
            "/bin/sh",
        ]
    };
    for c in candidates {
        let p = PathBuf::from(c);
        if is_valid_unix_shell(&p) {
            return (p, passwd_home);
        }
    }

    (PathBuf::from("/bin/sh"), passwd_home)
}

#[cfg(unix)]
async fn read_bounded_stdout_until_marker<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    shared: Arc<tokio::sync::Mutex<Vec<u8>>>,
) {
    use tokio::io::AsyncReadExt;
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let done = {
                    let mut buf = shared.lock().await;
                    let total = buf.len() + n;
                    if total > PROBE_STREAM_LIMIT_BYTES {
                        let drop_len = (total - PROBE_STREAM_LIMIT_BYTES).min(buf.len());
                        if drop_len > 0 {
                            buf.drain(..drop_len);
                        }
                        let keep_n = n.min(PROBE_STREAM_LIMIT_BYTES);
                        buf.extend_from_slice(&chunk[n - keep_n..n]);
                    } else {
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    if buf
                        .windows(UNIX_SHELL_END_MARKER.len())
                        .any(|w| w == UNIX_SHELL_END_MARKER.as_bytes())
                    {
                        let text = String::from_utf8_lossy(&buf);
                        parse_sentinel_env_output(
                            &text,
                            UNIX_SHELL_BEGIN_MARKER,
                            UNIX_SHELL_END_MARKER,
                        )
                        .is_some()
                    } else {
                        false
                    }
                };
                if done {
                    break;
                }
            }
        }
    }
}

#[cfg(unix)]
async fn read_bounded_stderr<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    shared: Arc<tokio::sync::Mutex<Vec<u8>>>,
) {
    use tokio::io::AsyncReadExt;
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let mut buf = shared.lock().await;
                let remain = PROBE_STREAM_LIMIT_BYTES.saturating_sub(buf.len());
                if remain == 0 {
                    continue;
                }
                buf.extend_from_slice(&chunk[..n.min(remain)]);
            }
        }
    }
}

#[cfg(unix)]
pub async fn probe_unix_shell(
    shell: &Path,
    home_fallback: Option<&str>,
    interactive_login: bool,
    timeout: Duration,
) -> Result<BTreeMap<String, String>, String> {
    use std::process::Stdio;
    let script = format!("echo; echo {UNIX_SHELL_BEGIN_MARKER}; env; echo {UNIX_SHELL_END_MARKER}");
    let shell_name = shell
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let args: Vec<&str> = if matches!(shell_name.as_str(), "csh" | "tcsh") {
        if interactive_login {
            vec!["-ic", &script]
        } else {
            vec!["-c", &script]
        }
    } else if interactive_login {
        vec!["-lic", &script]
    } else {
        vec!["-lc", &script]
    };

    let mut cmd = tokio::process::Command::new(shell);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .process_group(0)
        .env("TERM", "dumb");
    scrub_sensitive_env_from_tokio_cmd(&mut cmd);
    if std::env::var_os("HOME").is_none_or(|v| v.is_empty())
        && let Some(home) = home_fallback.filter(|h| !h.trim().is_empty())
    {
        cmd.env("HOME", home);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {} failed: {e}", shell.display()))?;
    let pid_opt = child.id();
    let stdout_buf = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let stderr_buf = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let stdout_task = child.stdout.take().map(|s| {
        let buf = Arc::clone(&stdout_buf);
        tokio::spawn(read_bounded_stdout_until_marker(s, buf))
    });
    let stderr_task = child.stderr.take().map(|s| {
        let buf = Arc::clone(&stderr_buf);
        tokio::spawn(read_bounded_stderr(s, buf))
    });

    let status = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(st)) => st,
        Ok(Err(e)) => {
            if let Some(t) = stdout_task {
                t.abort();
            }
            if let Some(t) = stderr_task {
                t.abort();
            }
            return Err(format!("wait failed: {e}"));
        }
        Err(_) => {
            if let Some(pid) = pid_opt {
                crate::pty_driver::send_sigkill_group(pid).await;
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
            if let Some(t) = stdout_task {
                t.abort();
            }
            if let Some(t) = stderr_task {
                t.abort();
            }
            return Err(format!("timed out after {}ms", timeout.as_millis()));
        }
    };

    if let Some(mut t) = stdout_task {
        if tokio::time::timeout(Duration::from_millis(500), &mut t)
            .await
            .is_err()
        {
            t.abort();
        }
    }
    if let Some(mut t) = stderr_task {
        let stderr_wait = if status.success() {
            Duration::from_millis(50)
        } else {
            Duration::from_millis(500)
        };
        if tokio::time::timeout(stderr_wait, &mut t).await.is_err() {
            t.abort();
        }
    }

    let stdout_bytes = stdout_buf.lock().await.clone();
    let stderr_bytes = stderr_buf.lock().await.clone();

    let stdout_str = String::from_utf8_lossy(&stdout_bytes);
    if !status.success() {
        let stderr_raw = String::from_utf8_lossy(&stderr_bytes);
        let stderr_tail =
            truncate_chars_with_ellipsis(stderr_raw.trim(), UNIX_PROBE_STDERR_MAX_CHARS);
        return Err(format!(
            "exited {:?}{}",
            status.code(),
            if stderr_tail.is_empty() {
                String::new()
            } else {
                format!(": {stderr_tail}")
            }
        ));
    }

    parse_sentinel_env_output(&stdout_str, UNIX_SHELL_BEGIN_MARKER, UNIX_SHELL_END_MARKER)
        .ok_or_else(|| "sentinel environment block missing in shell stdout".to_string())
}

#[cfg(windows)]
fn is_windows_system_account() -> bool {
    let user = std::env::var("USERNAME").unwrap_or_default();
    let trimmed = user.trim();
    trimmed.eq_ignore_ascii_case("SYSTEM")
        || trimmed.eq_ignore_ascii_case("LOCAL SERVICE")
        || trimmed.eq_ignore_ascii_case("NETWORK SERVICE")
        || trimmed.ends_with('$')
}

fn expand_windows_profile_path(raw: &str, lookup: &BTreeMap<String, String>) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let once = expand_windows_percent_vars(trimmed, lookup);
    let twice = expand_windows_percent_vars(&once, lookup);
    twice.trim().to_string()
}

#[cfg(any(windows, test))]
fn resolve_windows_profile_roots(
    user_profiles: &[WindowsUserProfileEnv],
    machine_vars: &BTreeMap<String, String>,
) -> Vec<PathBuf> {
    let mut machine_non_path = BTreeMap::new();
    for (k, v) in machine_vars {
        if !k.eq_ignore_ascii_case("Path") {
            insert_case_insensitive_env(&mut machine_non_path, k.clone(), v.clone());
        }
    }
    user_profiles
        .iter()
        .map(|p| expand_windows_profile_path(&p.profile_path, &machine_non_path))
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .collect()
}

#[cfg(windows)]
async fn detect_windows_host_working_env() -> HostEnvSnapshot {
    let fallback_path = std::env::var("PATH").ok();
    let is_system_acct = is_windows_system_account();
    let probe_result = probe_windows_registry_native(is_system_acct).await;
    let (machine_vars, user_vars, user_profiles, method_note, err_note) = match probe_result {
        Ok(data) => {
            let source = if is_system_acct && !data.user_profiles.is_empty() {
                "windows_registry:HKLM+HKCU+UserProfiles"
            } else {
                "windows_registry:HKLM+HKCU"
            };
            (data.machine, data.user, data.user_profiles, source, None)
        }
        Err(reg_err) => {
            let mut snap = HostEnvSnapshot::from_process_inherited(Some(format!(
                "Windows 注册表环境派生失败（{reg_err}），已退回进程继承 PATH"
            )));
            snap.path = append_default_acp_bin_dirs(&snap.path, None, &[]);
            return snap;
        }
    };

    let profile_roots = resolve_windows_profile_roots(&user_profiles, &machine_vars);
    let (final_path, inherited_vars) = merge_windows_registry_env_with_profiles(
        &machine_vars,
        &user_vars,
        &user_profiles,
        fallback_path.as_deref(),
    );

    let mut warning = err_note;
    if is_system_acct {
        let sys_note = if !user_profiles.is_empty() {
            "当前服务以系统账户（如 LocalSystem）运行，已自动合并交互式用户 Profile 的注册表 PATH 与默认工具目录"
        } else {
            "当前服务以系统账户（如 LocalSystem）运行，HKCU 仅代表系统账户自身配置；已自动补充探测 Users 目录下的默认工具路径"
        };
        warning = Some(match warning {
            Some(prev) => format!("{prev}；{sys_note}"),
            None => sys_note.to_string(),
        });
    }

    HostEnvSnapshot {
        path: append_default_acp_bin_dirs(&final_path, None, &profile_roots),
        inherited_vars,
        shell_proxy_vars: BTreeMap::new(),
        source: method_note.to_string(),
        warning,
        captured_at: Instant::now(),
    }
}

#[cfg(any(windows, test))]
fn is_interactive_windows_profile_sid(sid: &str) -> bool {
    sid.starts_with("S-1-5-21-") || sid.starts_with("S-1-12-1-")
}

#[cfg(windows)]
async fn probe_windows_registry_native(
    include_user_profiles: bool,
) -> Result<WindowsRegistryProbeData, String> {
    tokio::task::spawn_blocking(move || {
        use crate::metrics::win_reg;
        use windows_sys::Win32::System::Registry::{
            HKEY_CURRENT_USER, HKEY_LOCAL_MACHINE, HKEY_USERS,
        };

        let machine_key = win_reg::open_read(
            HKEY_LOCAL_MACHINE,
            r"SYSTEM\CurrentControlSet\Control\Session Manager\Environment",
        )
        .ok_or_else(|| "open HKLM Environment registry key failed".to_string())?;
        let machine = win_reg::enum_string_values(machine_key.raw());

        let user = win_reg::open_read(HKEY_CURRENT_USER, "Environment")
            .map(|k| win_reg::enum_string_values(k.raw()))
            .unwrap_or_default();

        let mut user_profiles = Vec::new();
        if include_user_profiles
            && let Some(profile_list) = win_reg::open_read(
                HKEY_LOCAL_MACHINE,
                r"SOFTWARE\Microsoft\Windows NT\CurrentVersion\ProfileList",
            )
        {
            for sid in win_reg::enum_subkeys(profile_list.raw()) {
                if !is_interactive_windows_profile_sid(&sid) {
                    continue;
                }
                let subkey =
                    format!(r"SOFTWARE\Microsoft\Windows NT\CurrentVersion\ProfileList\{sid}");
                let Some(raw_prof_path) = win_reg::open_read(HKEY_LOCAL_MACHINE, &subkey)
                    .and_then(|k| win_reg::query_string(k.raw(), "ProfileImagePath"))
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let prof_path = expand_windows_profile_path(&raw_prof_path, &machine);
                if prof_path.is_empty() {
                    continue;
                }
                let env_subkey = format!(r"{sid}\Environment");
                let env = win_reg::open_read(HKEY_USERS, &env_subkey)
                    .map(|k| win_reg::enum_string_values(k.raw()))
                    .unwrap_or_default();
                user_profiles.push(WindowsUserProfileEnv {
                    sid,
                    profile_path: prof_path,
                    env,
                });
            }
        }

        Ok(WindowsRegistryProbeData {
            machine,
            user,
            user_profiles,
        })
    })
    .await
    .map_err(|e| format!("native registry probe join failed: {e}"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use taskflow_proto::PreflightCommandCheckItem;

    #[test]
    fn parse_sentinel_env_ignores_banner_and_filters_secrets_and_keeps_allowlist() {
        let raw_stdout = "\
Welcome to Ubuntu 24.04 LTS
Last login: Tue Dec 15 10:00:00 2026
__TF_HOST_ENV_BEGIN__
HOME=/home/tester
PATH=/home/tester/.nvm/versions/node/v24/bin:/home/tester/.cargo/bin:/usr/bin
CARGO_HOME=/home/tester/.cargo
NVM_DIR=/home/tester/.nvm
TASKFLOW_CLUSTER_TOKEN=top_secret_cluster
GITHUB_TOKEN=ghp_super_secret
MY_API_KEY=secret_api_key
AWS_SECRET_ACCESS_KEY=secret_aws
not_an_env_line
__TF_HOST_ENV_END__
trailing noise=ignored
";
        let parsed =
            parse_sentinel_env_output(raw_stdout, "__TF_HOST_ENV_BEGIN__", "__TF_HOST_ENV_END__")
                .expect("sentinel env block must parse");
        assert_eq!(
            parsed.get("PATH").map(String::as_str),
            Some("/home/tester/.nvm/versions/node/v24/bin:/home/tester/.cargo/bin:/usr/bin")
        );
        assert!(!parsed.contains_key("trailing noise"));

        let safe = filter_safe_inherited_vars(&parsed);
        assert_eq!(
            safe.get("CARGO_HOME").map(String::as_str),
            Some("/home/tester/.cargo")
        );
        assert_eq!(
            safe.get("NVM_DIR").map(String::as_str),
            Some("/home/tester/.nvm")
        );
        assert!(!safe.contains_key("TASKFLOW_CLUSTER_TOKEN"));
        assert!(!safe.contains_key("GITHUB_TOKEN"));
        assert!(!safe.contains_key("MY_API_KEY"));
        assert!(!safe.contains_key("AWS_SECRET_ACCESS_KEY"));
        assert!(!safe.contains_key("HOME"));
    }

    #[test]
    fn merge_paths_deduplicates_preserving_derived_priority() {
        let sep = if cfg!(windows) { ";" } else { ":" };
        let derived = if cfg!(windows) {
            r"C:\Tools\Node\;C:\Users\dev\.cargo\bin"
        } else {
            "/home/dev/.nvm/bin/:/home/dev/.cargo/bin:/usr/local/bin"
        };
        let process = if cfg!(windows) {
            r"c:\tools\node;C:\Windows\System32"
        } else {
            "/usr/local/bin/:/home/dev/.cargo/bin:/usr/bin"
        };
        let merged = merge_paths(Some(derived), Some(process));
        let parts: Vec<String> = merged.split(sep).map(ToString::to_string).collect();
        if cfg!(windows) {
            assert_eq!(
                parts,
                vec![
                    r"C:\Tools\Node\",
                    r"C:\Users\dev\.cargo\bin",
                    r"C:\Windows\System32"
                ]
            );
        } else {
            assert_eq!(
                parts,
                vec![
                    "/home/dev/.nvm/bin/",
                    "/home/dev/.cargo/bin",
                    "/usr/local/bin",
                    "/usr/bin"
                ]
            );
        }
    }

    #[test]
    fn parse_reg_query_and_expand_percent_vars() {
        let reg_out = "\
HKEY_LOCAL_MACHINE\\SYSTEM\\CurrentControlSet\\Control\\Session Manager\\Environment
    Path    REG_EXPAND_SZ    %SystemRoot%\\system32;C:\\Program Files\\Git\\cmd
    JAVA_HOME    REG_SZ    C:\\Program Files\\Eclipse Adoptium\\jdk-21
";
        let parsed = parse_reg_query_output(reg_out);
        assert_eq!(
            parsed.get("Path").map(String::as_str),
            Some(r"%SystemRoot%\system32;C:\Program Files\Git\cmd")
        );
        assert_eq!(
            parsed.get("JAVA_HOME").map(String::as_str),
            Some(r"C:\Program Files\Eclipse Adoptium\jdk-21")
        );

        let mut lookup = BTreeMap::new();
        lookup.insert("SystemRoot".to_string(), r"C:\Windows".to_string());
        assert_eq!(
            expand_windows_percent_vars(parsed.get("Path").unwrap(), &lookup),
            r"C:\Windows\system32;C:\Program Files\Git\cmd"
        );
    }

    #[test]
    fn extract_required_executables_handles_chains_quotes_env_assigns_builtins_and_wrappers() {
        assert_eq!(
            extract_required_executables("cargo fmt --all -- --check"),
            vec!["cargo"]
        );
        assert_eq!(
            extract_required_executables(
                "RUST_BACKTRACE=1 cargo clippy --workspace --all-targets -- -D warnings"
            ),
            vec!["cargo"]
        );
        assert_eq!(
            extract_required_executables(
                "node --check frontend/src/app.js && node frontend/tests/run.mjs"
            ),
            vec!["node"]
        );
        assert_eq!(
            extract_required_executables(
                "node -e \"const a = 'echo fake && missing_quoted'; process.exit(0);\""
            ),
            vec!["node"]
        );
        assert_eq!(
            extract_required_executables(
                "gofmt -l . && env CGO_ENABLED=0 go test ./... | tee out.log"
            ),
            vec!["gofmt", "go", "tee"]
        );
        assert_eq!(
            extract_required_executables("echo missing required token=abc; exit 1"),
            Vec::<String>::new()
        );
        assert_eq!(
            extract_required_executables("echo missing required & exit /b 1"),
            Vec::<String>::new()
        );
        assert_eq!(
            extract_bare_or_abs_executables("cd sub && ./scripts/check.sh && npm test"),
            vec!["npm"]
        );
        assert_eq!(
            extract_required_executables("cd sub && ./scripts/check.sh && npm test"),
            vec!["npm"]
        );
        assert_eq!(
            extract_required_executables("./scripts/check.sh && npm test"),
            vec!["./scripts/check.sh", "npm"]
        );
        // P1-2: quoted env assignments, comments, heredocs, arithmetic, redirections, fallbacks, conditionals, env mutations
        assert_eq!(
            extract_required_executables("RUSTFLAGS=\"-D warnings\" cargo clippy"),
            vec!["cargo"]
        );
        assert_eq!(
            extract_required_executables("# leading comment\ncargo test # inline comment"),
            vec!["cargo"]
        );
        assert_eq!(
            extract_required_executables(
                "cat <<'EOF'\nfake_heredoc_cmd arg\nEOF\ncargo fmt --check"
            ),
            vec!["cat", "cargo"]
        );
        assert_eq!(
            extract_required_executables("(( count++ )) && cargo test"),
            vec!["cargo"]
        );
        assert_eq!(
            extract_required_executables("&>out.log cmd_one <&0 >| out.txt && cmd_two"),
            vec!["cmd_one", "cmd_two"]
        );
        assert_eq!(
            extract_required_executables("command -v pnpm >/dev/null && pnpm test || npm test"),
            Vec::<String>::new()
        );
        assert_eq!(
            extract_required_executables("python3 -m pytest || python -m pytest"),
            Vec::<String>::new()
        );
        #[cfg(not(windows))]
        {
            assert_eq!(
                extract_required_executables(
                    "if [ -f Cargo.toml ]; then foo; else bar; fi && cargo test"
                ),
                vec!["cargo"]
            );
            assert_eq!(
                extract_required_executables("case $OS in Linux) foo;; esac && cargo fmt"),
                vec!["cargo"]
            );
            assert_eq!(
                extract_required_executables("[ -f Cargo.toml ] && cargo test"),
                vec!["cargo"]
            );
        }
        #[cfg(windows)]
        {
            assert_eq!(
                extract_required_executables("if exist Cargo.toml cargo test && cargo fmt"),
                vec!["cargo"]
            );
            assert_eq!(
                extract_required_executables(
                    "@echo off\r\n:: batch comment\r\n@cargo fmt && call cargo clippy"
                ),
                vec!["cargo"]
            );
            assert_eq!(
                extract_required_executables("set PATH=C:\\tools;%PATH% && mytool"),
                Vec::<String>::new()
            );
        }
        assert_eq!(
            extract_required_executables("cargo build && ./target/debug/tool"),
            vec!["cargo"]
        );
        assert_eq!(
            extract_required_executables("source .venv/bin/activate && pytest"),
            Vec::<String>::new()
        );
        assert_eq!(
            extract_required_executables("export PATH=\"$HOME/x:$PATH\" && mytool"),
            Vec::<String>::new()
        );
    }

    #[test]
    fn windows_pathext_and_registry_helpers_behave_accurately() {
        assert_eq!(
            windows_candidate_extensions_for_name("npm", None),
            vec![".COM", ".EXE", ".BAT", ".CMD"]
        );
        assert_eq!(
            windows_candidate_extensions_for_name("python3.12", None),
            vec![".COM", ".EXE", ".BAT", ".CMD"]
        );
        assert_eq!(
            windows_candidate_extensions_for_name("git.EXE", None),
            vec![""]
        );

        let mut raw_with_bom = vec![0xEF, 0xBB, 0xBF];
        raw_with_bom.extend_from_slice(
            br#"{"machine":{"JAVA_HOME":"%BASE_ROOT%/jdk-m","Path":"%JAVA_HOME%/bin"},"user":{"java_home":"/jdk-u","CARGO_HOME":"%BASE_ROOT%/cargo","Path":"%CARGO_HOME%/bin"}}"#,
        );
        let (machine, user) =
            parse_windows_registry_json(&raw_with_bom).expect("BOM JSON must parse cleanly");
        assert_eq!(
            machine.get("JAVA_HOME").map(String::as_str),
            Some("%BASE_ROOT%/jdk-m")
        );
        assert_eq!(user.get("java_home").map(String::as_str), Some("/jdk-u"));

        let mut machine_exp = BTreeMap::new();
        machine_exp.insert("JAVA_HOME".to_string(), "/machine-jdk".to_string());
        machine_exp.insert("Path".to_string(), "%JAVA_HOME%/bin".to_string());
        let mut user_exp = BTreeMap::new();
        user_exp.insert("java_home".to_string(), "/user-jdk".to_string());
        user_exp.insert("CARGO_HOME".to_string(), "%java_home%/cargo".to_string());
        let (_, safe_vars) = merge_windows_registry_env(&machine_exp, &user_exp, None);
        assert_eq!(
            safe_vars.get("java_home").map(String::as_str),
            Some("/user-jdk")
        );
        assert!(!safe_vars.contains_key("JAVA_HOME"));
        assert_eq!(
            safe_vars.get("CARGO_HOME").map(String::as_str),
            Some("/user-jdk/cargo")
        );
    }

    #[test]
    fn parse_sentinel_env_ignores_indented_lines_and_bash_funcs() {
        let raw = "\
__TF_HOST_ENV_BEGIN__
BASH_FUNC_evil%%=() {
PATH=/evil/bin
    CARGO_HOME=/evil
}
    PATH=/indented/evil
PATH=/real/bin
CARGO_HOME=/real/cargo
__TF_HOST_ENV_END__
";
        let parsed = parse_sentinel_env_output(raw, "__TF_HOST_ENV_BEGIN__", "__TF_HOST_ENV_END__")
            .expect("must parse");
        assert_eq!(parsed.get("PATH").map(String::as_str), Some("/real/bin"));
        assert_eq!(
            parsed.get("CARGO_HOME").map(String::as_str),
            Some("/real/cargo")
        );
    }

    #[cfg(unix)]
    #[test]
    fn unix_passwd_and_dscl_parsers_handle_nss_and_macos() {
        let (user, uid, home, shell) =
            parse_passwd_line("alice:x:1001:1001:Alice:/home/alice:/bin/zsh").unwrap();
        assert_eq!(user, "alice");
        assert_eq!(uid, "1001");
        assert_eq!(home.as_deref(), Some("/home/alice"));
        assert_eq!(shell.as_deref(), Some(Path::new("/bin/zsh")));

        let (dscl_shell, dscl_home) =
            parse_macos_dscl_user_output("UserShell: /bin/zsh\nNFSHomeDirectory: /Users/bob\n");
        assert_eq!(dscl_shell.as_deref(), Some(Path::new("/bin/zsh")));
        assert_eq!(dscl_home.as_deref(), Some("/Users/bob"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_probe_shell_handles_lingering_background_stdout_holder() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let shell_script = tmp.path().join("linger-shell.sh");
        let script = r#"#!/bin/sh
cmd="$2"
(sleep 5) >/dev/null 2>&1 &
(sleep 5) &
eval "$cmd"
"#;
        std::fs::write(&shell_script, script).unwrap();
        let mut perms = std::fs::metadata(&shell_script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&shell_script, perms).unwrap();

        let started = Instant::now();
        let ok = probe_unix_shell(&shell_script, None, false, Duration::from_secs(4))
            .await
            .expect("sentinel must succeed despite lingering child");
        assert!(ok.contains_key("PATH"));
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "should return promptly after sentinel end marker without waiting 5s"
        );
    }

    #[tokio::test]
    async fn refresh_if_allowed_notifies_concurrent_peer_waiters() {
        use std::sync::atomic::AtomicBool;
        let expose = Arc::new(AtomicBool::new(false));
        let expose_clone = Arc::clone(&expose);
        let cache = Arc::new(HostEnvCache::with_prober(
            Duration::from_secs(60),
            Duration::from_secs(30),
            move || {
                let flag = Arc::clone(&expose_clone);
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    let path = if flag.load(Ordering::SeqCst) {
                        "/new/bin".to_string()
                    } else {
                        "/old/bin".to_string()
                    };
                    HostEnvSnapshot {
                        path,
                        inherited_vars: BTreeMap::new(),
                        shell_proxy_vars: BTreeMap::new(),
                        source: "concurrent_test".to_string(),
                        warning: None,
                        captured_at: Instant::now(),
                    }
                })
            },
        ));

        let initial = cache.snapshot().await;
        assert_eq!(initial.path, "/old/bin");
        expose.store(true, Ordering::SeqCst);

        let c1 = Arc::clone(&cache);
        let c2 = Arc::clone(&cache);
        let prev = initial.captured_at;
        let (r1, r2) = tokio::join!(
            c1.refresh_if_allowed(true, Some(prev)),
            c2.refresh_if_allowed(false, Some(prev)),
        );
        assert_eq!(r1.0.path, "/new/bin");
        assert!(r1.1);
        assert_eq!(r2.0.path, "/new/bin");
        assert!(
            r2.1,
            "peer caller entering within cooldown must observe updated=true relative to stale snapshot"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_probe_shell_handles_banner_and_timeout_fallback() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let shell_script = tmp.path().join("mock-shell.sh");
        let script = r#"#!/bin/sh
mode="$1"
cmd="$2"
if [ "$mode" = "-lic" ]; then
  sleep 2
  exit 0
fi
echo "Welcome MOTD line with no equals"
eval "$cmd"
"#;
        std::fs::write(&shell_script, script).unwrap();
        let mut perms = std::fs::metadata(&shell_script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&shell_script, perms).unwrap();

        let err = probe_unix_shell(&shell_script, None, true, Duration::from_millis(120))
            .await
            .unwrap_err();
        assert!(err.contains("timed out"), "unexpected timeout err: {err}");

        let ok = probe_unix_shell(&shell_script, None, false, Duration::from_secs(4))
            .await
            .expect("fallback -lc probe must succeed");
        assert!(ok.contains_key("PATH"));
    }

    #[tokio::test]
    async fn preflight_refresh_on_miss_recovers_after_tool_installed() {
        use std::sync::atomic::AtomicBool;

        let tmp = tempfile::tempdir().unwrap();
        let empty_dir = tmp.path().join("empty-bin");
        let bin_dir = tmp.path().join("bin");
        std::fs::create_dir_all(&empty_dir).unwrap();
        std::fs::create_dir_all(&bin_dir).unwrap();

        #[cfg(windows)]
        let file_name = "__tf_late_tool__.cmd";
        #[cfg(not(windows))]
        let file_name = "__tf_late_tool__";
        let tool_path = bin_dir.join(file_name);
        std::fs::write(&tool_path, "echo ok\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&tool_path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&tool_path, perms).unwrap();
        }

        let probe_calls = Arc::new(AtomicUsize::new(0));
        let expose_new_bin_dir = Arc::new(AtomicBool::new(false));
        let empty_str = empty_dir.to_string_lossy().to_string();
        let bin_str = bin_dir.to_string_lossy().to_string();
        let probe_calls_clone = Arc::clone(&probe_calls);
        let expose_clone = Arc::clone(&expose_new_bin_dir);
        let cache = HostEnvCache::with_prober(
            Duration::from_secs(60),
            Duration::from_millis(10),
            move || {
                probe_calls_clone.fetch_add(1, Ordering::SeqCst);
                let p = if expose_clone.load(Ordering::SeqCst) {
                    bin_str.clone()
                } else {
                    empty_str.clone()
                };
                Box::pin(async move {
                    HostEnvSnapshot {
                        path: p,
                        inherited_vars: BTreeMap::new(),
                        shell_proxy_vars: BTreeMap::new(),
                        source: "test_prober".to_string(),
                        warning: None,
                        captured_at: Instant::now(),
                    }
                })
            },
        );

        let req = PreflightToolsRequest {
            rules: vec![PreflightCommandCheckItem {
                id: "late-rule".to_string(),
                name: "Late Tool Rule".to_string(),
                command: "__tf_late_tool__ --check".to_string(),
                platforms: vec![],
                required_tools: vec![],
            }],
            extra_tools: vec![],
            refresh: false,
        };

        let first = preflight_tools_request(&cache, "node-test", &req).await;
        assert!(!first.ok);
        assert_eq!(first.missing.len(), 1);
        assert_eq!(first.missing[0].command, "__tf_late_tool__");
        assert!(first.missing[0].guidance.contains("官方默认安装"));

        // Wait past cooldown, simulate a newly added tool directory (e.g. nvm/rustup installed after startup).
        tokio::time::sleep(Duration::from_millis(25)).await;
        expose_new_bin_dir.store(true, Ordering::SeqCst);

        let second = preflight_tools_request(&cache, "node-test", &req).await;
        assert!(
            second.ok,
            "expected tool to be picked up after refresh: {second:?}"
        );
        assert!(second.missing.is_empty());
        assert_eq!(second.checked_tools, vec!["__tf_late_tool__".to_string()]);
        assert!(probe_calls.load(Ordering::SeqCst) >= 2);
    }

    #[test]
    fn missing_dependency_guidance_gives_install_and_troubleshooting_tips() {
        let snap = HostEnvSnapshot {
            path: "/usr/local/bin:/usr/bin".to_string(),
            inherited_vars: BTreeMap::new(),
            shell_proxy_vars: BTreeMap::new(),
            source: "shell:/bin/bash -lic".to_string(),
            warning: None,
            captured_at: Instant::now(),
        };
        let banner = format_preflight_missing_banner(
            "规则：前端单元测试 (fe-syntax-and-tests)",
            &["node".to_string()],
            &snap,
            true,
        );
        assert!(banner.starts_with(PREFLIGHT_MISSING_DEPENDENCY_TAG));
        assert!(banner.contains("node"));
        assert!(banner.contains("无需重启 Agent"));
        assert!(banner.contains("shell:/bin/bash -lic"));
    }

    #[tokio::test]
    async fn preflight_tools_checks_explicit_required_tools_for_makefile_wrappers() {
        let dir = tempfile::tempdir().unwrap();
        let path_str = dir.path().to_string_lossy().to_string();
        let cache = HostEnvCache::with_static_snapshot(HostEnvSnapshot {
            path: path_str,
            inherited_vars: BTreeMap::new(),
            shell_proxy_vars: BTreeMap::new(),
            source: "test_static".to_string(),
            warning: None,
            captured_at: Instant::now(),
        });
        let req = PreflightToolsRequest {
            rules: vec![PreflightCommandCheckItem {
                id: "make-web".to_string(),
                name: "Web Check".to_string(),
                command: "make --no-print-directory node-test".to_string(),
                platforms: vec![],
                required_tools: vec![
                    "__tf_declared_indirect_tool__".to_string(),
                    "./rel/ignored-script.sh".to_string(),
                ],
            }],
            extra_tools: vec![],
            refresh: false,
        };
        let resp = preflight_tools_request(&cache, "node-test", &req).await;
        assert!(!resp.ok);
        let miss = resp
            .missing
            .iter()
            .find(|m| m.command == "__tf_declared_indirect_tool__")
            .expect("explicit required_tools entry must be preflighted");
        assert!(miss.required_by.iter().any(|r| r.contains("make-web")));
        assert!(
            !resp
                .checked_tools
                .iter()
                .any(|t| t == "./rel/ignored-script.sh"),
            "relative paths in required_tools must stay omitted from abstract node preflight"
        );
    }

    #[test]
    fn windows_user_profiles_json_and_per_profile_expansion_work_for_localsystem() {
        let mut raw_array = vec![0xEF, 0xBB, 0xBF];
        raw_array.extend_from_slice(
            br#"{
                "machine": {"Path": "C:\\Windows\\System32", "SYS_ROOT": "C:\\Sys"},
                "user": {"Path": "C:\\Windows\\system32\\config\\systemprofile\\bin"},
                "profiles": [
                    {
                        "sid": "S-1-5-21-1000-2000-3000-1001",
                        "profile_path": "C:\\Users\\Alice",
                        "env": {
                            "Path": "%LOCALAPPDATA%\\Programs\\workorch;%USERPROFILE%\\.cargo\\bin;%SYS_ROOT%\\tools",
                            "CARGO_HOME": "%USERPROFILE%\\.cargo",
                            "GOPATH": "%USERPROFILE%\\go",
                            "API_TOKEN": "must-be-stripped",
                            "TASKFLOW_SECRET": "must-be-stripped",
                            "OPENAI_API_KEY": "must-be-stripped"
                        }
                    },
                    {
                        "sid": "S-1-5-18",
                        "profile_path": "C:\\Windows\\system32\\config\\systemprofile",
                        "env": {"Path": "C:\\should-ignore"}
                    }
                ]
            }"#,
        );
        let parsed =
            parse_windows_registry_json_full(&raw_array).expect("array profiles JSON must parse");
        assert_eq!(parsed.user_profiles.len(), 1);
        assert_eq!(parsed.user_profiles[0].profile_path, r"C:\Users\Alice");

        let (merged_path, safe_vars) = merge_windows_registry_env_with_profiles(
            &parsed.machine,
            &parsed.user,
            &parsed.user_profiles,
            None,
        );
        // On Unix, std::env::split_paths splits on ':', separating Windows drive letters like "C:".
        // Verify exact drive-letter path on Windows and drive-agnostic path segment on Unix.
        #[cfg(windows)]
        {
            assert!(
                merged_path.contains(r"C:\Users\Alice\AppData\Local\Programs\workorch"),
                "got: {merged_path}"
            );
            assert!(
                merged_path.contains(r"C:\Users\Alice\.cargo\bin"),
                "got: {merged_path}"
            );
            assert!(
                merged_path.contains(r"C:\Sys\tools"),
                "machine var must expand inside user profile PATH: {merged_path}"
            );
        }
        #[cfg(not(windows))]
        {
            assert!(
                merged_path.contains(r"\Users\Alice\AppData\Local\Programs\workorch"),
                "got: {merged_path}"
            );
            assert!(
                merged_path.contains(r"\Users\Alice\.cargo\bin"),
                "got: {merged_path}"
            );
            assert!(
                merged_path.contains(r"\Sys\tools"),
                "machine var must expand inside user profile PATH: {merged_path}"
            );
        }
        assert!(
            !merged_path.contains(r"systemprofile\AppData\Local\Programs\workorch"),
            "must never expand against LocalSystem profile: {merged_path}"
        );
        assert_eq!(
            safe_vars.get("CARGO_HOME").map(String::as_str),
            Some(r"C:\Users\Alice\.cargo")
        );
        assert_eq!(
            safe_vars.get("GOPATH").map(String::as_str),
            Some(r"C:\Users\Alice\go")
        );
        assert!(!safe_vars.contains_key("API_TOKEN"));
        assert!(!safe_vars.contains_key("TASKFLOW_SECRET"));
        assert!(!safe_vars.contains_key("OPENAI_API_KEY"));
        assert!(!safe_vars.contains_key("USERPROFILE"));

        // PowerShell 5.1 collapses 1-element arrays into a single JSON object.
        let single_obj = br#"{"machine":{},"user":{},"profiles":{"sid":"S-1-12-1-999-1000","profile_path":"C:\\Users\\Bob","env":{"Path":"%LOCALAPPDATA%\\Programs\\workorch"}}}"#;
        let parsed_single =
            parse_windows_registry_json_full(single_obj).expect("single object profile must parse");
        assert_eq!(parsed_single.user_profiles.len(), 1);
        assert_eq!(parsed_single.user_profiles[0].profile_path, r"C:\Users\Bob");

        // Ignored Windows built-in profile directories.
        assert!(is_windows_ignored_users_subdir("Public"));
        assert!(is_windows_ignored_users_subdir("Default User"));
        assert!(!is_windows_ignored_users_subdir("Alice"));
    }

    #[test]
    fn default_acp_bin_dirs_and_unindexed_detection_work() {
        let tmp = tempfile::tempdir().unwrap();
        let fake_profile = tmp.path().join("Alice");
        let wo_dir = fake_profile
            .join("AppData")
            .join("Local")
            .join("Programs")
            .join("workorch");
        let cargo_dir = fake_profile.join(".cargo").join("bin");
        std::fs::create_dir_all(&wo_dir).unwrap();
        std::fs::create_dir_all(&cargo_dir).unwrap();
        let found = windows_profile_default_bin_dirs(&fake_profile);
        assert!(found.contains(&wo_dir));
        assert!(found.contains(&cargo_dir));

        #[cfg(unix)]
        {
            let home = tmp.path().join("unix-home");
            let local_bin = home.join(".local").join("bin");
            std::fs::create_dir_all(&local_bin).unwrap();
            let home_str = home.to_string_lossy().to_string();
            let base = "/usr/bin";
            assert!(has_unindexed_default_acp_bin_dir(base, Some(&home_str)));
            let merged = append_default_acp_bin_dirs(base, Some(&home_str), &[]);
            let parts: Vec<PathBuf> = std::env::split_paths(&merged).collect();
            assert_eq!(parts.first(), Some(&PathBuf::from("/usr/bin")));
            assert!(parts.contains(&local_bin));
            assert!(!has_unindexed_default_acp_bin_dir(&merged, Some(&home_str)));
        }
    }

    #[test]
    fn interactive_windows_profile_sid_filters_service_and_builtin_accounts() {
        assert!(is_interactive_windows_profile_sid(
            "S-1-5-21-1234567890-1234567890-1234567890-1001"
        ));
        assert!(is_interactive_windows_profile_sid(
            "S-1-12-1-1234567890-1234567890-1234567890-1001"
        ));
        assert!(!is_interactive_windows_profile_sid("S-1-5-18"));
        assert!(!is_interactive_windows_profile_sid("S-1-5-19"));
        assert!(!is_interactive_windows_profile_sid("S-1-5-20"));
    }

    #[test]
    fn windows_profile_image_path_expands_percent_vars_and_merges_profile_env() {
        let mut machine = BTreeMap::new();
        machine.insert("SystemDrive".to_string(), "C:".to_string());
        machine.insert(
            "PROFILES_DIR".to_string(),
            r"%SystemDrive%\Users".to_string(),
        );
        machine.insert("Path".to_string(), r"C:\Windows\System32".to_string());

        assert_eq!(
            expand_windows_profile_path(r"%SystemDrive%\Users\dev", &machine),
            r"C:\Users\dev"
        );
        assert_eq!(
            expand_windows_profile_path(r"%systemdrive%\Users\dev", &machine),
            r"C:\Users\dev"
        );
        assert_eq!(
            expand_windows_profile_path(r"%PROFILES_DIR%\dev", &machine),
            r"C:\Users\dev"
        );

        let mut prof_env = BTreeMap::new();
        prof_env.insert(
            "Path".to_string(),
            r"%LOCALAPPDATA%\Programs\workorch".to_string(),
        );
        prof_env.insert(
            "CARGO_HOME".to_string(),
            r"%USERPROFILE%\.cargo".to_string(),
        );
        let profiles = vec![WindowsUserProfileEnv {
            sid: "S-1-5-21-1001".to_string(),
            profile_path: r"%SystemDrive%\Users\dev".to_string(),
            env: prof_env,
        }];

        let roots = resolve_windows_profile_roots(&profiles, &machine);
        assert_eq!(roots, vec![PathBuf::from(r"C:\Users\dev")]);

        let (merged_path, safe_vars) =
            merge_windows_registry_env_with_profiles(&machine, &BTreeMap::new(), &profiles, None);
        // On Unix, std::env::split_paths splits on ':', separating Windows drive letters like "C:".
        // Verify exact drive-letter path on Windows and drive-agnostic path segment on Unix.
        #[cfg(windows)]
        assert!(
            merged_path.contains(r"C:\Users\dev\AppData\Local\Programs\workorch"),
            "merged PATH must contain expanded profile dir, got: {merged_path}"
        );
        #[cfg(not(windows))]
        assert!(
            merged_path.contains(r"\Users\dev\AppData\Local\Programs\workorch"),
            "merged PATH must contain expanded profile dir, got: {merged_path}"
        );
        assert!(
            !merged_path.contains("%SystemDrive%") && !merged_path.contains("%LOCALAPPDATA%"),
            "merged PATH must not retain unexpanded percent vars, got: {merged_path}"
        );
        assert_eq!(
            safe_vars.get("CARGO_HOME").map(String::as_str),
            Some(r"C:\Users\dev\.cargo")
        );
    }

    #[test]
    fn shell_proxy_vars_stay_isolated_from_inherited_vars_and_resolve_with_no_proxy() {
        let mut raw = BTreeMap::new();
        raw.insert("CARGO_HOME".to_string(), "/home/u/.cargo".to_string());
        raw.insert(
            "http_proxy".to_string(),
            "http://127.0.0.1:10809".to_string(),
        );
        raw.insert(
            "no_proxy".to_string(),
            "git-scm2.bluetron.cn,192.168.10.0/24".to_string(),
        );

        let inherited = filter_safe_inherited_vars(&raw);
        let shell_proxy = filter_shell_proxy_vars(&raw);
        assert!(inherited.contains_key("CARGO_HOME"));
        assert!(!inherited.contains_key("http_proxy"));
        assert!(!inherited.contains_key("no_proxy"));
        assert_eq!(
            shell_proxy.get("http_proxy").map(String::as_str),
            Some("http://127.0.0.1:10809")
        );

        let snap = HostEnvSnapshot {
            path: "/usr/bin".to_string(),
            inherited_vars: inherited,
            shell_proxy_vars: shell_proxy,
            source: "shell:/bin/bash -lic".to_string(),
            warning: None,
            captured_at: Instant::now(),
        };
        let mut out_env = BTreeMap::new();
        snap.inject_into_env(&mut out_env);
        assert!(!out_env.contains_key("http_proxy"));
        assert!(!out_env.contains_key("no_proxy"));

        assert_eq!(
            snap.resolve_shell_http_proxy("http://10.20.30.40/team/repo.git"),
            Some(taskflow_updater::ResolvedOutboundProxy {
                proxy_url: "http://127.0.0.1:10809".to_string(),
                no_proxy: Some("git-scm2.bluetron.cn,192.168.10.0/24".to_string()),
            })
        );
        assert_eq!(
            snap.resolve_shell_http_proxy("https://git-scm2.bluetron.cn/org/r.git"),
            None
        );
        assert_eq!(
            snap.resolve_shell_http_proxy("http://127.0.0.1:8080/r.git"),
            None
        );

        // Verify three-state ShellProxyDecision and NO_PROXY + no_proxy case-insensitive merge.
        let mut mixed_vars = BTreeMap::new();
        mixed_vars.insert(
            "HTTPS_PROXY".to_string(),
            "http://127.0.0.1:10809".to_string(),
        );
        mixed_vars.insert(
            "ALL_PROXY".to_string(),
            "socks5h://127.0.0.1:10808".to_string(),
        );
        mixed_vars.insert(
            "NO_PROXY".to_string(),
            "git-scm2.bluetron.cn,corp.internal".to_string(),
        );
        mixed_vars.insert(
            "no_proxy".to_string(),
            "CORP.INTERNAL;192.168.10.0/24".to_string(),
        );
        let mixed_snap = HostEnvSnapshot {
            path: "/usr/bin".to_string(),
            inherited_vars: BTreeMap::new(),
            shell_proxy_vars: mixed_vars,
            source: "shell:/bin/bash -lic".to_string(),
            warning: None,
            captured_at: Instant::now(),
        };
        let expected_merged =
            Some("git-scm2.bluetron.cn,corp.internal,192.168.10.0/24".to_string());
        assert_eq!(mixed_snap.merged_shell_no_proxy(), expected_merged);
        assert_eq!(
            mixed_snap.resolve_shell_http_proxy_decision("https://github.com/muidea/repo.git"),
            ShellProxyDecision::Use(taskflow_updater::ResolvedOutboundProxy {
                proxy_url: "http://127.0.0.1:10809".to_string(),
                no_proxy: expected_merged.clone(),
            })
        );
        assert_eq!(
            mixed_snap.resolve_shell_http_proxy_decision("https://git-scm2.bluetron.cn/a/b.git"),
            ShellProxyDecision::Bypass {
                no_proxy: expected_merged.clone(),
            }
        );
        assert_eq!(
            mixed_snap.resolve_shell_http_proxy_decision("http://127.0.0.1:9000/a.git"),
            ShellProxyDecision::Bypass {
                no_proxy: expected_merged.clone(),
            }
        );
        assert_eq!(
            mixed_snap.resolve_shell_socks5_proxy_decision("github.com"),
            ShellProxyDecision::Use(taskflow_updater::ResolvedOutboundProxy {
                proxy_url: "socks5h://127.0.0.1:10808".to_string(),
                no_proxy: expected_merged.clone(),
            })
        );
        assert_eq!(
            mixed_snap.resolve_shell_socks5_proxy_decision("git-scm2.bluetron.cn"),
            ShellProxyDecision::Bypass {
                no_proxy: expected_merged,
            }
        );
        let empty_snap = HostEnvSnapshot {
            path: "/usr/bin".to_string(),
            inherited_vars: BTreeMap::new(),
            shell_proxy_vars: BTreeMap::new(),
            source: "shell:/bin/bash -lic".to_string(),
            warning: None,
            captured_at: Instant::now(),
        };
        assert_eq!(
            empty_snap.resolve_shell_http_proxy_decision("https://github.com/a/b.git"),
            ShellProxyDecision::Unset
        );
        assert_eq!(
            empty_snap.resolve_shell_socks5_proxy_decision("github.com"),
            ShellProxyDecision::Unset
        );
    }
}
