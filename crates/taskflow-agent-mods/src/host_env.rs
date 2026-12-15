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
#[cfg(windows)]
const WINDOWS_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(unix)]
const PROBE_STREAM_LIMIT_BYTES: usize = 512 * 1024;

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
const SCRUB_SENSITIVE_PROBE_KEYS: &[&str] = &[
    "TASKFLOW_CLUSTER_TOKEN",
    "TASKFLOW_MASTER_KEY",
    "TASKFLOW_GITHUB_TOKEN",
    "TASKFLOW_GIT_TOKEN",
    "TASKFLOW_ORCHESTRATOR_TOKEN",
    "TASKFLOW_ADMIN_TOKEN",
];

pub type BoxHostEnvFuture = Pin<Box<dyn Future<Output = HostEnvSnapshot> + Send>>;
type HostEnvProber = Arc<dyn Fn() -> BoxHostEnvFuture + Send + Sync>;

#[derive(Debug, Clone)]
pub struct HostEnvSnapshot {
    pub path: String,
    pub inherited_vars: BTreeMap<String, String>,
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
        Self {
            path,
            inherited_vars,
            source: "process_inherited".to_string(),
            warning: reason,
            captured_at: Instant::now(),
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
    /// Returns `(snapshot, did_refresh)`.
    pub async fn refresh_if_allowed(&self, force: bool) -> (HostEnvSnapshot, bool) {
        let _refresh_guard = self.refresh_lock.lock().await;
        if !force
            && let Some(existing) = self.cache.read().await.as_ref()
            && existing.captured_at.elapsed() < self.refresh_cooldown
        {
            return (existing.clone(), false);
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

/// Merges `primary` and `secondary` PATH strings, preserving `primary` order and deduplicating
/// repeated directories (case-insensitively on Windows).
pub fn merge_paths(primary: Option<&str>, secondary: Option<&str>) -> String {
    let mut ordered: Vec<PathBuf> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for src in [primary, secondary].into_iter().flatten() {
        for dir in std::env::split_paths(src) {
            if dir.as_os_str().is_empty() {
                continue;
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
/// discarding MOTD banners or extraneous trailing output.
pub fn parse_sentinel_env_output(
    stdout: &str,
    begin_marker: &str,
    end_marker: &str,
) -> Option<BTreeMap<String, String>> {
    let mut in_block = false;
    let mut found_end = false;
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
        if let Some((k, v)) = line.split_once('=') {
            let key = k.trim();
            if is_valid_env_key(key) {
                vars.insert(key.to_string(), v.to_string());
            }
        }
    }

    if in_block && found_end {
        Some(vars)
    } else {
        None
    }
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
        if is_executable_file(&base) {
            return Some(base);
        }
        #[cfg(windows)]
        for ext in &candidate_exts {
            if !ext.is_empty() {
                let with_ext = PathBuf::from(format!("{}{}", base.display(), ext));
                if is_executable_file(&with_ext) {
                    return Some(with_ext);
                }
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
                return Some(candidate);
            }
        }
    }
    None
}

fn executable_extensions_for_name(command: &str, _pathext: Option<&str>) -> Vec<String> {
    #[cfg(windows)]
    {
        if Path::new(command).extension().is_some() {
            return vec![String::new()];
        }
        let mut exts: Vec<String> = _pathext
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
        exts.insert(0, String::new());
        exts
    }
    #[cfg(not(windows))]
    {
        let _ = command;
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

fn extract_required_executables_inner(
    command_line: &str,
    include_relative_paths: bool,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    for segment in split_shell_segments(command_line) {
        let tokens = tokenize_shell_segment(&segment);
        if let Some(cmd) = extract_command_head_from_tokens(&tokens) {
            if !include_relative_paths {
                let has_sep = cmd.contains('/') || (cfg!(windows) && cmd.contains('\\'));
                if has_sep && !Path::new(&cmd).is_absolute() {
                    continue;
                }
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

    out
}

fn split_shell_segments(command_line: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut cur = String::new();
    let chars: Vec<char> = command_line.chars().collect();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;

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
            // Preserve redirection operators like 2>&1, >&2, &>, >& instead of splitting on '&'
            if c == '>' && i + 1 < chars.len() && chars[i + 1] == '&' {
                cur.push(c);
                cur.push(chars[i + 1]);
                i += 2;
                continue;
            }
            if c == '&' && i + 1 < chars.len() && chars[i + 1] == '>' {
                cur.push(c);
                cur.push(chars[i + 1]);
                i += 2;
                continue;
            }
            if c == '&' && i + 1 < chars.len() && chars[i + 1] == '&' {
                if !cur.trim().is_empty() {
                    segments.push(std::mem::take(&mut cur));
                } else {
                    cur.clear();
                }
                i += 2;
                continue;
            }
            if c == '|' && i + 1 < chars.len() && chars[i + 1] == '|' {
                if !cur.trim().is_empty() {
                    segments.push(std::mem::take(&mut cur));
                } else {
                    cur.clear();
                }
                i += 2;
                continue;
            }
            if matches!(c, ';' | '|' | '&' | '\n' | '\r') {
                if !cur.trim().is_empty() {
                    segments.push(std::mem::take(&mut cur));
                } else {
                    cur.clear();
                }
                i += 1;
                continue;
            }
        }
        cur.push(c);
        i += 1;
    }
    if !cur.trim().is_empty() {
        segments.push(cur);
    }
    segments
}

#[derive(Debug, Clone)]
struct ShellToken {
    value: String,
    was_quoted: bool,
}

fn tokenize_shell_segment(segment: &str) -> Vec<ShellToken> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut in_token = false;
    let mut was_quoted = false;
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
            in_single = !in_single;
            i += 1;
            continue;
        }
        if !in_single && c == '"' {
            in_token = true;
            was_quoted = true;
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double && c.is_whitespace() {
            if in_token {
                tokens.push(ShellToken {
                    value: std::mem::take(&mut cur),
                    was_quoted,
                });
                in_token = false;
                was_quoted = false;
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
        });
    }
    tokens
}

fn is_env_assignment_token(tok: &str) -> bool {
    let Some((k, _)) = tok.split_once('=') else {
        return false;
    };
    is_valid_env_key(k)
}

fn is_redirection_token(tok: &str) -> Option<bool> {
    // Returns Some(needs_next_target_arg)
    let stripped = tok.trim_start_matches(|c: char| c.is_ascii_digit());
    if !(stripped.starts_with('>') || stripped.starts_with('<')) {
        return None;
    }
    if stripped == ">" || stripped == ">>" || stripped == "<" || stripped == "<<" {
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

fn extract_command_head_from_tokens(tokens: &[ShellToken]) -> Option<String> {
    let mut i = 0;
    while i < tokens.len() {
        let mut val = tokens[i].value.trim();
        let was_quoted = tokens[i].was_quoted;
        if val.is_empty() {
            i += 1;
            continue;
        }
        if !was_quoted {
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
            if matches!(
                val,
                "if" | "elif" | "else" | "then" | "do" | "while" | "until"
            ) {
                i += 1;
                continue;
            }
            if matches!(val, "for" | "case" | "select" | "function") {
                return None;
            }
            if let Some(needs_next) = is_redirection_token(val) {
                i += if needs_next { 2 } else { 1 };
                continue;
            }
            if is_env_assignment_token(val) {
                i += 1;
                continue;
            }
            if val == "env" {
                i += 1;
                while i < tokens.len() {
                    let arg = tokens[i].value.as_str();
                    if arg.starts_with('-') || is_env_assignment_token(arg) {
                        if matches!(arg, "-u" | "-C" | "-S") {
                            i += 2;
                        } else {
                            i += 1;
                        }
                    } else {
                        break;
                    }
                }
                continue;
            }
            if matches!(val, "exec" | "nohup" | "time" | "command") {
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
                return None;
            }
        }
        if is_dynamic_command_token(val) {
            return None;
        }
        let cleaned = val.trim_end_matches([')', '}']);
        if cleaned.is_empty() || is_shell_builtin(cleaned) || is_dynamic_command_token(cleaned) {
            return None;
        }
        return Some(cleaned.to_string());
    }
    None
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
        for cmd in extract_bare_or_abs_executables(&rule.command) {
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
        cache.refresh_if_allowed(true).await.0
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
        let (refreshed_snap, did_refresh) = cache.refresh_if_allowed(false).await;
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
            let merged_path = merge_paths(
                raw.get("PATH").map(String::as_str),
                fallback_path.as_deref(),
            );
            HostEnvSnapshot {
                path: merged_path,
                inherited_vars: filter_safe_inherited_vars(&raw),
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
                    let merged_path = merge_paths(
                        raw.get("PATH").map(String::as_str),
                        fallback_path.as_deref(),
                    );
                    HostEnvSnapshot {
                        path: merged_path,
                        inherited_vars: filter_safe_inherited_vars(&raw),
                        source: format!("shell:{shell_disp} -lc"),
                        warning: Some(format!(
                            "交互登录 Shell 探测降级为 `-lc`（原因为：{inter_err}）；若工具初始化位于 ~/.bashrc 交互分支，请核对 Shell 配置是否无阻塞返回"
                        )),
                        captured_at: Instant::now(),
                    }
                }
                Err(login_err) => HostEnvSnapshot::from_process_inherited(Some(format!(
                    "自动派生用户工作环境 `{shell_disp}` 失败（-lic: {inter_err}; -lc: {login_err}），已退回进程继承 PATH"
                ))),
                Ok(_) => HostEnvSnapshot::from_process_inherited(Some(format!(
                    "自动派生用户工作环境 `{shell_disp}` 未返回有效 PATH（-lic: {inter_err}），已退回进程继承 PATH"
                ))),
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
                let merged_path = merge_paths(
                    raw.get("PATH").map(String::as_str),
                    fallback_path.as_deref(),
                );
                return HostEnvSnapshot {
                    path: merged_path,
                    inherited_vars: filter_safe_inherited_vars(&raw),
                    source: format!("shell:{shell_disp} -lc"),
                    warning: Some("交互登录 Shell 未返回非空 PATH，已降级使用 `-lc`".to_string()),
                    captured_at: Instant::now(),
                };
            }
            HostEnvSnapshot::from_process_inherited(Some(format!(
                "Shell `{shell_disp}` 探测未返回非空 PATH，已退回进程继承 PATH"
            )))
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
fn detect_unix_login_shell_and_home() -> (PathBuf, Option<String>) {
    let euid_str = read_current_euid().map(|u| u.to_string());
    let env_user = std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let mut passwd_home: Option<String> = None;
    let mut passwd_shell: Option<PathBuf> = None;

    if let Ok(passwd) = std::fs::read_to_string("/etc/passwd") {
        for line in passwd.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = trimmed.split(':').collect();
            if parts.len() < 7 {
                continue;
            }
            let uid_matches = euid_str.as_deref().is_some_and(|uid| parts[2] == uid);
            let user_matches =
                euid_str.is_none() && env_user.as_deref().is_some_and(|u| parts[0] == u);
            if uid_matches || user_matches {
                let h = parts[5].trim();
                if !h.is_empty() {
                    passwd_home = Some(h.to_string());
                }
                let s = PathBuf::from(parts[6].trim());
                if is_valid_unix_shell(&s) {
                    passwd_shell = Some(s);
                }
                break;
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
async fn read_bounded_stream<R: tokio::io::AsyncRead + Unpin>(mut reader: R) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let remain = PROBE_STREAM_LIMIT_BYTES.saturating_sub(buf.len());
                if remain == 0 {
                    continue;
                }
                buf.extend_from_slice(&chunk[..n.min(remain)]);
            }
        }
    }
    buf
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
    for secret_key in SCRUB_SENSITIVE_PROBE_KEYS {
        cmd.env_remove(secret_key);
    }
    if std::env::var_os("HOME").is_none_or(|v| v.is_empty())
        && let Some(home) = home_fallback.filter(|h| !h.trim().is_empty())
    {
        cmd.env("HOME", home);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {} failed: {e}", shell.display()))?;
    let pid_opt = child.id();
    let stdout_task = child
        .stdout
        .take()
        .map(|s| tokio::spawn(read_bounded_stream(s)));
    let stderr_task = child
        .stderr
        .take()
        .map(|s| tokio::spawn(read_bounded_stream(s)));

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

    let stdout_bytes = match stdout_task {
        Some(t) => tokio::time::timeout(Duration::from_millis(500), t)
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default(),
        None => Vec::new(),
    };
    let stderr_bytes = match stderr_task {
        Some(t) => tokio::time::timeout(Duration::from_millis(500), t)
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default(),
        None => Vec::new(),
    };

    let stdout_str = String::from_utf8_lossy(&stdout_bytes);
    if !status.success() {
        let stderr_tail = String::from_utf8_lossy(&stderr_bytes).trim().to_string();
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

#[cfg(windows)]
async fn detect_windows_host_working_env() -> HostEnvSnapshot {
    let fallback_path = std::env::var("PATH").ok();
    let ps_result = probe_windows_registry_powershell(WINDOWS_PROBE_TIMEOUT).await;
    let (machine_vars, user_vars, method_note, err_note) = match ps_result {
        Ok((m, u)) => (m, u, "windows_registry:HKLM+HKCU", None),
        Err(ps_err) => match probe_windows_registry_reg_exe(WINDOWS_PROBE_TIMEOUT).await {
            Ok((m, u)) => (
                m,
                u,
                "windows_registry:reg_query",
                Some(format!("PowerShell 注册表读取降级为 reg.exe（{ps_err}）")),
            ),
            Err(reg_err) => {
                return HostEnvSnapshot::from_process_inherited(Some(format!(
                    "Windows 注册表环境派生失败（powershell: {ps_err}; reg: {reg_err}），已退回进程继承 PATH"
                )));
            }
        },
    };

    let mut combined_lookup = BTreeMap::new();
    for (k, v) in &machine_vars {
        combined_lookup.insert(k.clone(), v.clone());
    }
    for (k, v) in &user_vars {
        combined_lookup.insert(k.clone(), v.clone());
    }

    let machine_path = machine_vars
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("Path"))
        .map(|(_, v)| expand_windows_percent_vars(v, &combined_lookup));
    let user_path = user_vars
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("Path"))
        .map(|(_, v)| expand_windows_percent_vars(v, &combined_lookup));

    let reg_merged = merge_paths(machine_path.as_deref(), user_path.as_deref());
    let final_path = merge_paths(Some(&reg_merged), fallback_path.as_deref());

    let mut raw_vars = BTreeMap::new();
    for (k, v) in &combined_lookup {
        if !k.eq_ignore_ascii_case("Path") {
            raw_vars.insert(k.clone(), expand_windows_percent_vars(v, &combined_lookup));
        }
    }

    let mut warning = err_note;
    if is_windows_system_account() {
        let sys_note = "当前服务以系统账户（如 LocalSystem）运行，HKCU 仅代表系统账户自身配置而非普通登录用户目录";
        warning = Some(match warning {
            Some(prev) => format!("{prev}；{sys_note}"),
            None => sys_note.to_string(),
        });
    }

    HostEnvSnapshot {
        path: final_path,
        inherited_vars: filter_safe_inherited_vars(&raw_vars),
        source: method_note.to_string(),
        warning,
        captured_at: Instant::now(),
    }
}

#[cfg(windows)]
async fn probe_windows_registry_powershell(
    timeout: Duration,
) -> Result<(BTreeMap<String, String>, BTreeMap<String, String>), String> {
    use std::os::windows::process::CommandExt;
    use std::process::Stdio;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    let script = r#"[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$readScope = {
  param($scope)
  $out = @{}
  foreach ($entry in ([Environment]::GetEnvironmentVariables($scope)).GetEnumerator()) {
    $k = [string]$entry.Key
    $v = [string]$entry.Value
    if (-not [string]::IsNullOrWhiteSpace($k) -and -not [string]::IsNullOrWhiteSpace($v)) {
      $out[$k] = [Environment]::ExpandEnvironmentVariables($v)
    }
  }
  return $out
}
@{ machine = (& $readScope 'Machine'); user = (& $readScope 'User') } | ConvertTo-Json -Depth 3 -Compress"#;

    let mut std_cmd = std::process::Command::new("powershell.exe");
    std_cmd
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .creation_flags(CREATE_NO_WINDOW);
    let mut cmd = tokio::process::Command::from(std_cmd);
    cmd.kill_on_drop(true);

    let child = cmd
        .spawn()
        .map_err(|e| format!("spawn powershell failed: {e}"))?;
    let out = tokio::time::timeout(timeout, child.wait_with_output())
        .await
        .map_err(|_| format!("powershell timed out after {}ms", timeout.as_millis()))?
        .map_err(|e| format!("powershell wait failed: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "powershell exited {:?}: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }

    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout)
        .map_err(|e| format!("parse powershell json failed: {e}"))?;
    let parse_obj = |field: &str| -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        if let Some(obj) = parsed.get(field).and_then(|v| v.as_object()) {
            for (k, v) in obj {
                if let Some(s) = v.as_str()
                    && is_valid_env_key(k)
                {
                    map.insert(k.clone(), s.to_string());
                }
            }
        }
        map
    };
    Ok((parse_obj("machine"), parse_obj("user")))
}

#[cfg(windows)]
async fn probe_windows_registry_reg_exe(
    timeout: Duration,
) -> Result<(BTreeMap<String, String>, BTreeMap<String, String>), String> {
    use std::os::windows::process::CommandExt;
    use std::process::Stdio;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    async fn query_key(
        key_path: &str,
        timeout: Duration,
    ) -> Result<BTreeMap<String, String>, String> {
        let mut std_cmd = std::process::Command::new("reg");
        std_cmd
            .args(["query", key_path])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .creation_flags(CREATE_NO_WINDOW);
        let mut cmd = tokio::process::Command::from(std_cmd);
        cmd.kill_on_drop(true);
        let child = cmd.spawn().map_err(|e| format!("spawn reg failed: {e}"))?;
        let out = tokio::time::timeout(timeout, child.wait_with_output())
            .await
            .map_err(|_| format!("reg query timed out after {}ms", timeout.as_millis()))?
            .map_err(|e| format!("reg query wait failed: {e}"))?;
        if !out.status.success() {
            return Err(format!(
                "reg query {key_path} exited {:?}",
                out.status.code()
            ));
        }
        Ok(parse_reg_query_output(&String::from_utf8_lossy(
            &out.stdout,
        )))
    }

    let machine = query_key(
        r"HKLM\SYSTEM\CurrentControlSet\Control\Session Manager\Environment",
        timeout,
    )
    .await?;
    let user = query_key(r"HKCU\Environment", timeout)
        .await
        .unwrap_or_default();
    Ok((machine, user))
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
            vec!["./scripts/check.sh", "npm"]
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

        let ok = probe_unix_shell(&shell_script, None, false, Duration::from_secs(2))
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
}
