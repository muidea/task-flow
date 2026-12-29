use aho_corasick::{AhoCorasick, MatchKind};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use taskflow_proto::{
    EffectiveGovernancePolicy, MAX_WORKSPACE_SHARED_TOTAL_BYTES, ResolvedSecretEntry,
    ResolvedSharedContextPayload, ResolvedWorkspaceResourcesPayload, SHARED_INDEX_FILENAME,
    SHARED_MANIFEST_FILENAME, SharedContextManifest, SharedManifestBindingEntry,
    SharedManifestFileEntry, TaskFlowError, TaskFlowResult, compute_changed_heading_sections,
    extract_markdown_headings, validate_shared_materialization_rel_path,
};

pub const RUNTIME_DIR_REL: &str = "runtime";
pub const RUNTIME_STAGING_DIR_REL: &str = "runtime.staging";
pub const RUNTIME_OLD_DIR_REL: &str = "runtime.old";
pub const RUNTIME_SSH_DIR_REL: &str = "runtime/ssh";
pub const RUNTIME_PROFILES_DIR_REL: &str = "runtime/profiles";
pub const RUNTIME_SHARED_DIR_REL: &str = "runtime/shared";
pub const LEGACY_TASKFLOW_RUNTIME_DIR_REL: &str = ".taskflow/runtime";
pub const LEGACY_TASKFLOW_RUNTIME_STAGING_DIR_REL: &str = ".taskflow/runtime.staging";
pub const LEGACY_TASKFLOW_RUNTIME_OLD_DIR_REL: &str = ".taskflow/runtime.old";
pub const LEGACY_RUNTIME_DIR_REL: &str = "tmp/.taskflow-runtime";
pub const LEGACY_RUNTIME_STAGING_DIR_REL: &str = "tmp/.taskflow-runtime.staging";
pub const LEGACY_RUNTIME_OLD_DIR_REL: &str = "tmp/.taskflow-runtime.old";
pub const SSH_DIR_PLACEHOLDER: &str = "__TASKFLOW_RUNTIME_SSH_DIR__";
const MIN_REDACT_LEN: usize = 4;

/// Multi-secret output redactor applied across PTY/Process & ACP output streams.
#[derive(Default, Clone)]
pub struct SecretRedactor {
    /// Sorted by descending `secret.len()` so longer matches win over prefixes/substrings.
    rules: Vec<(String, String)>,
    max_secret_len: usize,
    matcher: Option<Arc<AhoCorasick>>,
    replacements: Vec<String>,
}

impl std::fmt::Debug for SecretRedactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretRedactor")
            .field("rule_count", &self.rules.len())
            .field("max_secret_len", &self.max_secret_len)
            .finish()
    }
}

impl SecretRedactor {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn from_entries(entries: &[ResolvedSecretEntry]) -> Self {
        let mut by_secret: BTreeMap<String, String> = BTreeMap::new();
        for entry in entries {
            if entry.value.len() < MIN_REDACT_LEN {
                continue;
            }
            let alias = if entry.alias.trim().is_empty() {
                "secret".to_string()
            } else {
                entry.alias.trim().to_string()
            };
            by_secret
                .entry(entry.value.clone())
                .or_insert_with(|| alias.clone());
            if entry.value.contains('\n') || entry.value.contains('\r') {
                let lf = entry.value.replace("\r\n", "\n").replace('\r', "\n");
                if lf.len() >= MIN_REDACT_LEN {
                    by_secret.entry(lf.clone()).or_insert_with(|| alias.clone());
                }
                let crlf = lf.replace('\n', "\r\n");
                if crlf.len() >= MIN_REDACT_LEN {
                    by_secret.entry(crlf).or_insert_with(|| alias.clone());
                }
                for line in lf.lines() {
                    let trimmed = line.trim();
                    if trimmed.len() >= 8 {
                        by_secret
                            .entry(trimmed.to_string())
                            .or_insert_with(|| alias.clone());
                    }
                    if line.len() >= 8 && line != trimmed {
                        by_secret
                            .entry(line.to_string())
                            .or_insert_with(|| alias.clone());
                    }
                }
            }
        }
        let rules: Vec<(String, String)> = by_secret
            .into_iter()
            .map(|(secret, alias)| (secret, format!("[REDACTED:{alias}]")))
            .collect();
        Self::from_rules(rules)
    }

    fn from_rules(mut rules: Vec<(String, String)>) -> Self {
        rules.retain(|(s, _)| s.len() >= MIN_REDACT_LEN);
        rules.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
        rules.dedup_by(|a, b| a.0 == b.0);
        let max_secret_len = rules.first().map(|(s, _)| s.len()).unwrap_or(0);
        if rules.is_empty() {
            return Self::default();
        }
        let patterns: Vec<&str> = rules.iter().map(|(s, _)| s.as_str()).collect();
        let replacements: Vec<String> = rules.iter().map(|(_, r)| r.clone()).collect();
        let matcher = AhoCorasick::builder()
            .match_kind(MatchKind::LeftmostLongest)
            .build(&patterns)
            .ok()
            .map(Arc::new);
        Self {
            rules,
            max_secret_len,
            matcher,
            replacements,
        }
    }

    /// Merges `self` and `newer` (preferring `newer` placeholders for identical secrets)
    /// so active runs keep redacting previous credentials until replaced cleanly.
    pub fn merge(&self, newer: &Self) -> Self {
        if self.rules.is_empty() {
            return newer.clone();
        }
        if newer.rules.is_empty() {
            return self.clone();
        }
        let mut merged: BTreeMap<String, String> = BTreeMap::new();
        for (secret, placeholder) in &self.rules {
            merged.insert(secret.clone(), placeholder.clone());
        }
        for (secret, placeholder) in &newer.rules {
            merged.insert(secret.clone(), placeholder.clone());
        }
        Self::from_rules(merged.into_iter().collect())
    }

    pub fn with_orchestrator_token(&self, token: Option<&str>) -> Self {
        self.with_extra_secret(token, "[REDACTED:orchestrator_token]")
    }

    pub fn with_extra_secret(&self, secret: Option<&str>, placeholder: &str) -> Self {
        let Some(tok) = secret.map(str::trim).filter(|t| t.len() >= MIN_REDACT_LEN) else {
            return self.clone();
        };
        let mut merged: BTreeMap<String, String> = BTreeMap::new();
        for (sec, ph) in &self.rules {
            merged.insert(sec.clone(), ph.clone());
        }
        merged
            .entry(tok.to_string())
            .or_insert_with(|| placeholder.to_string());
        Self::from_rules(merged.into_iter().collect())
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub fn rule_count(&self) -> usize {
        self.rules.len()
    }

    pub fn max_secret_len(&self) -> usize {
        self.max_secret_len
    }

    pub fn redact_str(&self, input: &str) -> String {
        if self.rules.is_empty() || input.is_empty() {
            return input.to_string();
        }
        if let Some(ref matcher) = self.matcher {
            return matcher.replace_all(input, &self.replacements);
        }
        let mut out = input.to_string();
        for (secret, placeholder) in &self.rules {
            if out.contains(secret.as_str()) {
                out = out.replace(secret.as_str(), placeholder);
            }
        }
        out
    }

    /// Redacts a string that may have been truncated at a buffer boundary.
    /// When `was_truncated` is true, drops any trailing substring that could be
    /// an incomplete prefix of a registered secret so no secret prefix leaks.
    pub fn redact_truncated_str(&self, input: &str, was_truncated: bool) -> String {
        if !was_truncated {
            return self.redact_str(input);
        }
        let (safe, pending) = self.redact_streaming_chunk(input);
        if pending.is_empty() {
            safe
        } else {
            format!("{safe}...")
        }
    }

    pub fn redact_json_value(&self, val: &mut Value) {
        if self.rules.is_empty() {
            return;
        }
        match val {
            Value::String(s) => {
                let redacted = self.redact_str(s);
                if redacted != *s {
                    *s = redacted;
                }
            }
            Value::Array(arr) => {
                for item in arr {
                    self.redact_json_value(item);
                }
            }
            Value::Object(map) => {
                for (_, v) in map.iter_mut() {
                    self.redact_json_value(v);
                }
            }
            _ => {}
        }
    }

    /// Redacts complete matches ending strictly before any trailing secret prefix.
    /// Returns `(emit_now, carry_over_pending)`.
    fn redact_streaming_chunk(&self, combined: &str) -> (String, String) {
        if self.rules.is_empty() || combined.is_empty() {
            return (combined.to_string(), String::new());
        }
        let hold_len = self.longest_trailing_secret_prefix_len(combined);
        let prefix_start = combined.len() - hold_len;
        let Some(ref matcher) = self.matcher else {
            let safe = self.redact_str(&combined[..prefix_start]);
            return (safe, combined[prefix_start..].to_string());
        };
        let mut out = String::new();
        let mut pos = 0usize;
        for m in matcher.find_iter(combined) {
            if m.end() > prefix_start {
                out.push_str(&combined[pos..m.start()]);
                return (out, combined[m.start()..].to_string());
            }
            out.push_str(&combined[pos..m.start()]);
            out.push_str(&self.replacements[m.pattern().as_usize()]);
            pos = m.end();
        }
        out.push_str(&combined[pos..prefix_start]);
        (out, combined[prefix_start..].to_string())
    }

    /// Returns the byte length of the longest trailing slice of `text` (at UTF-8 char boundary)
    /// that is a strict non-empty prefix of any registered secret.
    fn longest_trailing_secret_prefix_len(&self, text: &str) -> usize {
        if self.rules.is_empty() || text.is_empty() || self.max_secret_len <= 1 {
            return 0;
        }
        let mut start = text
            .len()
            .saturating_sub(self.max_secret_len.saturating_sub(1));
        while start < text.len() && !text.is_char_boundary(start) {
            start += 1;
        }
        for (rel_idx, _) in text[start..].char_indices() {
            let suffix = &text[start + rel_idx..];
            if self
                .rules
                .iter()
                .any(|(sec, _)| sec.len() > suffix.len() && sec.starts_with(suffix))
            {
                return suffix.len();
            }
        }
        0
    }
}

/// Cross-chunk streaming state that holds only trailing secret prefixes so secrets split across
/// PTY read boundaries never leak unredacted.
#[derive(Debug, Default)]
pub struct RedactorStreamState {
    pending: String,
}

impl RedactorStreamState {
    pub fn push_chunk(&mut self, redactor: &SecretRedactor, chunk: &str) -> String {
        if redactor.is_empty() {
            if self.pending.is_empty() {
                return chunk.to_string();
            }
            let mut out = std::mem::take(&mut self.pending);
            out.push_str(chunk);
            return out;
        }
        let mut combined = std::mem::take(&mut self.pending);
        combined.push_str(chunk);
        let (emit_now, next_pending) = redactor.redact_streaming_chunk(&combined);
        self.pending = next_pending;
        emit_now
    }

    pub fn flush(&mut self, redactor: &SecretRedactor) -> String {
        if self.pending.is_empty() {
            return String::new();
        }
        let tail = std::mem::take(&mut self.pending);
        redactor.redact_str(&tail)
    }
}

#[derive(Debug)]
pub struct MaterializedRuntimeResources {
    pub synced_digest: Option<String>,
    pub env_vars: BTreeMap<String, String>,
    pub acp_llm_env_vars: BTreeMap<String, String>,
    pub review_acp_llm_env_vars: BTreeMap<String, String>,
    pub acp_llm_provider_injection: Option<taskflow_proto::WorkOrchProviderInjectionBundle>,
    pub review_acp_llm_provider_injection: Option<taskflow_proto::WorkOrchProviderInjectionBundle>,
    pub materialized_files: Vec<String>,
    pub redactor: Arc<SecretRedactor>,
}

#[derive(Debug, Clone, Default)]
pub struct MaterializedSharedContext {
    pub synced_digest: Option<String>,
    pub materialized_file_count: usize,
    pub total_bytes: u64,
    pub anchor_entries: Vec<taskflow_proto::SharedContextAnchorEntry>,
    pub sync_warnings: Vec<String>,
    pub upstream_updates: Vec<String>,
    pub alias_versions: BTreeMap<String, String>,
    pub changed_sections_by_alias: BTreeMap<String, Vec<String>>,
}

fn zero_wipe_regular_file(path: &Path) {
    use std::io::{Seek as _, SeekFrom, Write as _};
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return;
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mut perms = meta.permissions();
        if perms.mode() & 0o200 == 0 {
            perms.set_mode(0o600);
            let _ = std::fs::set_permissions(path, perms);
        }
    }
    #[cfg(not(unix))]
    #[allow(clippy::permissions_set_readonly_false)]
    {
        let mut perms = meta.permissions();
        if perms.readonly() {
            perms.set_readonly(false);
            let _ = std::fs::set_permissions(path, perms);
        }
    }
    let len = (meta.len() as usize).min(4 * 1024 * 1024);
    if len == 0 {
        return;
    }
    let Ok(mut f) = std::fs::OpenOptions::new().write(true).open(path) else {
        return;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if let Ok(open_meta) = f.metadata() {
            if open_meta.dev() != meta.dev() || open_meta.ino() != meta.ino() {
                return;
            }
        }
    }
    let _ = f.seek(SeekFrom::Start(0));
    let zeros = vec![0u8; len.min(64 * 1024)];
    let mut remaining = len;
    while remaining > 0 {
        let n = remaining.min(zeros.len());
        if f.write_all(&zeros[..n]).is_err() {
            break;
        }
        remaining -= n;
    }
    let _ = f.flush();
}

fn remove_symlink_entry(path: &Path) {
    #[cfg(windows)]
    {
        if std::fs::remove_file(path).is_err() {
            let _ = std::fs::remove_dir(path);
        }
    }
    #[cfg(not(windows))]
    {
        let _ = std::fs::remove_file(path);
    }
}

fn safe_wipe_tree(root: &Path) {
    let Ok(meta) = std::fs::symlink_metadata(root) else {
        return;
    };
    if meta.file_type().is_symlink() {
        remove_symlink_entry(root);
        return;
    }
    if meta.file_type().is_file() {
        zero_wipe_regular_file(root);
        let _ = std::fs::remove_file(root);
        return;
    }
    if meta.file_type().is_dir() {
        if let Ok(entries) = std::fs::read_dir(root) {
            for entry in entries.flatten() {
                safe_wipe_tree(&entry.path());
            }
        }
        let _ = std::fs::remove_dir(root);
    }
}

/// Overwrites runtime files with zeros without following symlinks and removes `<tmp_dir>/runtime/`.
/// Also cleans up any legacy `.taskflow/runtime/` or `tmp/.taskflow-runtime/` leftovers if present.
pub fn wipe_runtime_resources(runtime_root: &Path) {
    if let Ok(root_meta) = std::fs::symlink_metadata(runtime_root)
        && !root_meta.file_type().is_symlink()
        && root_meta.file_type().is_dir()
    {
        safe_wipe_tree(&runtime_root.join(RUNTIME_STAGING_DIR_REL));
        safe_wipe_tree(&runtime_root.join(RUNTIME_OLD_DIR_REL));
        safe_wipe_tree(&runtime_root.join(RUNTIME_DIR_REL));
    }
    wipe_legacy_workspace_runtime_resources(runtime_root);
}

/// Scrubs any pre-upgrade runtime resource trees nested inside `ws_dir` (`.taskflow/runtime/`
/// and legacy `tmp/.taskflow-runtime/`).
pub fn wipe_legacy_workspace_runtime_resources(ws_dir: &Path) {
    let tf_dir = ws_dir.join(".taskflow");
    if let Ok(tf_meta) = std::fs::symlink_metadata(&tf_dir)
        && !tf_meta.file_type().is_symlink()
        && tf_meta.file_type().is_dir()
    {
        safe_wipe_tree(&ws_dir.join(LEGACY_TASKFLOW_RUNTIME_STAGING_DIR_REL));
        safe_wipe_tree(&ws_dir.join(LEGACY_TASKFLOW_RUNTIME_OLD_DIR_REL));
        safe_wipe_tree(&ws_dir.join(LEGACY_TASKFLOW_RUNTIME_DIR_REL));
    }
    let tmp_dir = ws_dir.join("tmp");
    if let Ok(tmp_meta) = std::fs::symlink_metadata(&tmp_dir)
        && !tmp_meta.file_type().is_symlink()
        && tmp_meta.file_type().is_dir()
    {
        safe_wipe_tree(&ws_dir.join(LEGACY_RUNTIME_STAGING_DIR_REL));
        safe_wipe_tree(&ws_dir.join(LEGACY_RUNTIME_OLD_DIR_REL));
        safe_wipe_tree(&ws_dir.join(LEGACY_RUNTIME_DIR_REL));
    }
}

fn validate_safe_key_filename(name: &str) -> TaskFlowResult<&str> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || !trimmed.ends_with(".key")
        || trimmed == ".key"
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "unsafe runtime ssh key filename '{trimmed}'"
        )));
    }
    Ok(trimmed)
}

fn validate_openssh_config(cfg: &str) -> TaskFlowResult<()> {
    const ALLOWED_DIRECTIVES: &[&str] = &[
        "host",
        "hostname",
        "port",
        "user",
        "identityfile",
        "identitiesonly",
        "proxyjump",
        "preferredauthentications",
        "stricthostkeychecking",
        "userknownhostsfile",
        "serveraliveinterval",
        "serveralivecountmax",
        "connecttimeout",
        "compression",
        "forwardagent",
        "controlmaster",
        "controlpath",
        "controlpersist",
    ];
    for raw_line in cfg.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.contains('\0')
            || trimmed.contains('`')
            || trimmed.contains("$(")
            || trimmed.contains(';')
        {
            return Err(TaskFlowError::InvalidRequest(
                "unsafe shell metacharacters in generated OpenSSH config".into(),
            ));
        }
        let mut parts = trimmed.split_whitespace();
        let Some(first) = parts.next() else {
            continue;
        };
        let directive = first
            .split('=')
            .next()
            .unwrap_or(first)
            .to_ascii_lowercase();
        if !ALLOWED_DIRECTIVES.contains(&directive.as_str()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "disallowed OpenSSH config directive '{directive}'"
            )));
        }
        if directive == "user" {
            let val = trimmed
                .split_once(|c: char| c.is_whitespace() || c == '=')
                .map(|(_, v)| v.trim())
                .unwrap_or("");
            taskflow_proto::validate_ssh_username(val)?;
        }
        if directive == "forwardagent" {
            let val = trimmed
                .split_once(|c: char| c.is_whitespace() || c == '=')
                .map(|(_, v)| v.trim().to_ascii_lowercase())
                .unwrap_or_default();
            if val != "no" {
                return Err(TaskFlowError::InvalidRequest(
                    "OpenSSH ForwardAgent must be 'no'".into(),
                ));
            }
        }
    }
    Ok(())
}

fn substitute_placeholder_in_json(val: &mut Value, ssh_dir_str: &str) {
    match val {
        Value::String(s) => {
            if s.contains(SSH_DIR_PLACEHOLDER) {
                *s = s.replace(SSH_DIR_PLACEHOLDER, ssh_dir_str);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                substitute_placeholder_in_json(item, ssh_dir_str);
            }
        }
        Value::Object(map) => {
            for (_, v) in map.iter_mut() {
                substitute_placeholder_in_json(v, ssh_dir_str);
            }
        }
        _ => {}
    }
}

fn wipe_runtime_resources_preserving_profiles(runtime_root: &Path) {
    if let Ok(root_meta) = std::fs::symlink_metadata(runtime_root)
        && !root_meta.file_type().is_symlink()
        && root_meta.file_type().is_dir()
    {
        safe_wipe_tree(&runtime_root.join(RUNTIME_STAGING_DIR_REL));
        safe_wipe_tree(&runtime_root.join(RUNTIME_OLD_DIR_REL));
        let runtime_dir = runtime_root.join(RUNTIME_DIR_REL);
        if let Ok(rt_meta) = std::fs::symlink_metadata(&runtime_dir) {
            if rt_meta.file_type().is_symlink() {
                remove_symlink_entry(&runtime_dir);
            } else if rt_meta.file_type().is_dir() {
                let mut has_preserved = false;
                if let Ok(entries) = std::fs::read_dir(&runtime_dir) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let path = entry.path();
                        if name == "profiles"
                            || name == "shared"
                            || (name == "guard_cache.json"
                                && is_safe_regular_guard_cache_file(&path))
                        {
                            has_preserved = true;
                        } else {
                            safe_wipe_tree(&path);
                        }
                    }
                }
                if !has_preserved {
                    let _ = std::fs::remove_dir(&runtime_dir);
                }
            }
        }
    }
    wipe_legacy_workspace_runtime_resources(runtime_root);
}

/// Scrubs all secrets, SSH keys, manifests, profiles, shared context, staging/old dirs, and
/// unsafe `guard_cache.json` entries (symlinks or >4 MiB), preserving only a safe regular
/// `guard_cache.json` file for restart recovery and reactivation.
pub fn wipe_runtime_resources_preserving_guard_cache(runtime_root: &Path) {
    if let Ok(root_meta) = std::fs::symlink_metadata(runtime_root)
        && !root_meta.file_type().is_symlink()
        && root_meta.file_type().is_dir()
    {
        safe_wipe_tree(&runtime_root.join(RUNTIME_STAGING_DIR_REL));
        safe_wipe_tree(&runtime_root.join(RUNTIME_OLD_DIR_REL));
        let runtime_dir = runtime_root.join(RUNTIME_DIR_REL);
        if let Ok(rt_meta) = std::fs::symlink_metadata(&runtime_dir) {
            if rt_meta.file_type().is_symlink() {
                remove_symlink_entry(&runtime_dir);
            } else if rt_meta.file_type().is_dir() {
                let mut has_preserved = false;
                if let Ok(entries) = std::fs::read_dir(&runtime_dir) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let path = entry.path();
                        if name == "guard_cache.json" && is_safe_regular_guard_cache_file(&path) {
                            has_preserved = true;
                        } else {
                            safe_wipe_tree(&path);
                        }
                    }
                }
                if !has_preserved {
                    let _ = std::fs::remove_dir(&runtime_dir);
                }
            }
        }
    }
    wipe_legacy_workspace_runtime_resources(runtime_root);
}

pub(crate) const MAX_GUARD_CACHE_FILE_BYTES: u64 = 4 * 1024 * 1024;

pub(crate) fn is_safe_regular_guard_cache_file(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|meta| {
        !meta.file_type().is_symlink()
            && meta.file_type().is_file()
            && meta.len() <= MAX_GUARD_CACHE_FILE_BYTES
    })
}

fn copy_guard_cache_file_into_staging(src: &Path, dst: &Path) {
    if !is_safe_regular_guard_cache_file(src) {
        return;
    }
    let Ok(bytes) = std::fs::read(src) else {
        return;
    };
    let _ = write_private_runtime_file(dst, &bytes);
}

fn copy_profiles_dir_into_staging(src_profiles: &Path, dst_profiles: &Path) -> TaskFlowResult<()> {
    let Ok(src_meta) = std::fs::symlink_metadata(src_profiles) else {
        return Ok(());
    };
    if src_meta.file_type().is_symlink() || !src_meta.file_type().is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dst_profiles).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed creating staging governance profiles dir {}: {e}",
            dst_profiles.display()
        ))
    })?;
    restrict_dir_permissions(dst_profiles)?;
    let entries = std::fs::read_dir(src_profiles).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed reading governance profiles dir {}: {e}",
            src_profiles.display()
        ))
    })?;
    for entry in entries.flatten() {
        let src_path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&src_path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            continue;
        }
        let name_lossy = entry.file_name().to_string_lossy().to_string();
        let Ok(safe_name) = validate_safe_profile_filename(&name_lossy) else {
            continue;
        };
        let bytes = std::fs::read(&src_path).map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed reading governance profile {}: {e}",
                src_path.display()
            ))
        })?;
        let dst_path = dst_profiles.join(safe_name);
        std::fs::write(&dst_path, &bytes).map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed copying governance profile {}: {e}",
                dst_path.display()
            ))
        })?;
        set_readonly_playbook_permissions(&dst_path)?;
    }
    Ok(())
}

fn copy_shared_dir_into_staging(src_shared: &Path, dst_shared: &Path) -> TaskFlowResult<()> {
    let Ok(src_meta) = std::fs::symlink_metadata(src_shared) else {
        return Ok(());
    };
    if src_meta.file_type().is_symlink() || !src_meta.file_type().is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dst_shared).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed creating staging shared context dir {}: {e}",
            dst_shared.display()
        ))
    })?;
    restrict_dir_permissions(dst_shared)?;
    let entries = std::fs::read_dir(src_shared).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed reading shared context dir {}: {e}",
            src_shared.display()
        ))
    })?;
    for entry in entries.flatten() {
        let src_path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&src_path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        let dst_path = dst_shared.join(entry.file_name());
        if meta.file_type().is_dir() {
            copy_shared_dir_into_staging(&src_path, &dst_path)?;
        } else if meta.file_type().is_file() {
            let bytes = std::fs::read(&src_path).map_err(|e| {
                TaskFlowError::Internal(format!(
                    "failed reading shared context file {}: {e}",
                    src_path.display()
                ))
            })?;
            std::fs::write(&dst_path, &bytes).map_err(|e| {
                TaskFlowError::Internal(format!(
                    "failed copying shared context file {}: {e}",
                    dst_path.display()
                ))
            })?;
            set_readonly_playbook_permissions(&dst_path)?;
        }
    }
    Ok(())
}

pub fn materialize_runtime_resources(
    runtime_root: &Path,
    payload: &ResolvedWorkspaceResourcesPayload,
) -> TaskFlowResult<MaterializedRuntimeResources> {
    for key_mat in &payload.ssh_keys {
        validate_safe_key_filename(&key_mat.file_name)?;
    }
    if !payload.ssh_config.trim().is_empty() {
        validate_openssh_config(&payload.ssh_config)?;
    }

    let has_regular_content = !payload.env_vars.is_empty()
        || !payload.ssh_keys.is_empty()
        || !payload.ssh_config.trim().is_empty();
    let has_acp_llm_content = !payload.acp_llm_env_vars.is_empty()
        || !payload.review_acp_llm_env_vars.is_empty()
        || payload
            .acp_llm_provider_injection
            .as_ref()
            .is_some_and(|b| !b.is_empty())
        || payload
            .review_acp_llm_provider_injection
            .as_ref()
            .is_some_and(|b| !b.is_empty());
    let has_content = payload.bundle_digest.is_some() || has_regular_content || has_acp_llm_content;

    let mut base_redaction_entries = payload.redaction_secrets.clone();
    if let Some(ref b) = payload.acp_llm_provider_injection {
        base_redaction_entries.extend(b.secret_entries("acp_llm"));
    }
    if let Some(ref b) = payload.review_acp_llm_provider_injection {
        base_redaction_entries.extend(b.secret_entries("review_acp_llm"));
    }

    if !has_content {
        wipe_runtime_resources_preserving_profiles(runtime_root);
        return Ok(MaterializedRuntimeResources {
            synced_digest: None,
            env_vars: BTreeMap::new(),
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
            materialized_files: Vec::new(),
            redactor: Arc::new(SecretRedactor::from_entries(&base_redaction_entries)),
        });
    }

    if !has_regular_content && has_acp_llm_content {
        wipe_runtime_resources_preserving_profiles(runtime_root);
        return Ok(MaterializedRuntimeResources {
            synced_digest: payload.bundle_digest.clone(),
            env_vars: BTreeMap::new(),
            acp_llm_env_vars: payload.acp_llm_env_vars.clone(),
            review_acp_llm_env_vars: payload.review_acp_llm_env_vars.clone(),
            acp_llm_provider_injection: payload.acp_llm_provider_injection.clone(),
            review_acp_llm_provider_injection: payload.review_acp_llm_provider_injection.clone(),
            materialized_files: Vec::new(),
            redactor: Arc::new(SecretRedactor::from_entries(&base_redaction_entries)),
        });
    }

    if let Ok(meta) = std::fs::symlink_metadata(runtime_root) {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(TaskFlowError::InvalidRequest(
                "workspace runtime root directory cannot be a symlink or non-directory".into(),
            ));
        }
    } else {
        std::fs::create_dir_all(runtime_root).map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed creating workspace runtime root {}: {e}",
                runtime_root.display()
            ))
        })?;
    }

    let canon_root =
        std::fs::canonicalize(runtime_root).unwrap_or_else(|_| runtime_root.to_path_buf());
    let final_runtime_dir = canon_root.join(RUNTIME_DIR_REL);
    let final_ssh_dir = canon_root.join(RUNTIME_SSH_DIR_REL);
    let ssh_dir_str = format_openssh_path(&final_ssh_dir);

    let staging_dir = runtime_root.join(RUNTIME_STAGING_DIR_REL);
    let staging_ssh_dir = staging_dir.join("ssh");
    safe_wipe_tree(&staging_dir);
    std::fs::create_dir_all(&staging_ssh_dir).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed creating staging runtime dir {}: {e}",
            staging_ssh_dir.display()
        ))
    })?;
    restrict_dir_permissions(&staging_dir)?;
    restrict_dir_permissions(&staging_ssh_dir)?;

    let mut materialized_files = Vec::new();
    let res: TaskFlowResult<(BTreeMap<String, String>, Arc<SecretRedactor>)> = (|| {
        for key_mat in &payload.ssh_keys {
            let safe_name = validate_safe_key_filename(&key_mat.file_name)?;
            let key_path = staging_ssh_dir.join(safe_name);
            let mut content = key_mat.private_key.clone();
            if !content.ends_with('\n') {
                content.push('\n');
            }
            write_private_runtime_file(&key_path, content.as_bytes())?;
            materialized_files.push(format!("{RUNTIME_SSH_DIR_REL}/{safe_name}"));
        }

        let mut final_env = BTreeMap::new();
        for (k, v) in &payload.env_vars {
            final_env.insert(k.clone(), v.replace(SSH_DIR_PLACEHOLDER, &ssh_dir_str));
        }

        let rendered_ssh_cfg = payload
            .ssh_config
            .replace(SSH_DIR_PLACEHOLDER, &ssh_dir_str);
        if !rendered_ssh_cfg.trim().is_empty() {
            let ssh_cfg_path = staging_ssh_dir.join("config");
            write_private_runtime_file(&ssh_cfg_path, rendered_ssh_cfg.as_bytes())?;
            final_env.insert(
                "TASKFLOW_SSH_CONFIG".into(),
                format_openssh_path(&final_ssh_dir.join("config")),
            );
            materialized_files.push(format!("{RUNTIME_SSH_DIR_REL}/config"));
        }

        let mut manifest_val = payload.resources_manifest.clone();
        substitute_placeholder_in_json(&mut manifest_val, &ssh_dir_str);
        let manifest_raw = serde_json::to_string_pretty(&manifest_val).map_err(|e| {
            TaskFlowError::Internal(format!("serialize resources.json failed: {e}"))
        })?;
        let manifest_path = staging_dir.join("resources.json");
        write_private_runtime_file(&manifest_path, manifest_raw.as_bytes())?;
        final_env.insert(
            "TASKFLOW_RESOURCES_FILE".into(),
            final_runtime_dir
                .join("resources.json")
                .to_string_lossy()
                .to_string(),
        );
        materialized_files.push(format!("{RUNTIME_DIR_REL}/resources.json"));

        let mut redaction_entries = base_redaction_entries.clone();
        for key_mat in &payload.ssh_keys {
            for line in key_mat.private_key.lines() {
                let trimmed = line.trim();
                if trimmed.len() >= 8
                    && !trimmed.starts_with("-----BEGIN")
                    && !trimmed.starts_with("-----END")
                {
                    redaction_entries.push(ResolvedSecretEntry {
                        alias: key_mat.file_name.clone(),
                        value: trimmed.to_string(),
                    });
                }
            }
            if let Some(ref pp) = key_mat.passphrase
                && pp.len() >= MIN_REDACT_LEN
            {
                redaction_entries.push(ResolvedSecretEntry {
                    alias: key_mat.file_name.clone(),
                    value: pp.clone(),
                });
            }
        }
        let redactor = Arc::new(SecretRedactor::from_entries(&redaction_entries));
        Ok((final_env, redactor))
    })();

    let (final_env, redactor) = match res {
        Ok(ok) => ok,
        Err(e) => {
            safe_wipe_tree(&staging_dir);
            return Err(e);
        }
    };

    let final_dir = runtime_root.join(RUNTIME_DIR_REL);
    let old_dir = runtime_root.join(RUNTIME_OLD_DIR_REL);
    let final_profiles_dir = final_dir.join("profiles");
    if let Err(e) =
        copy_profiles_dir_into_staging(&final_profiles_dir, &staging_dir.join("profiles"))
    {
        safe_wipe_tree(&staging_dir);
        return Err(e);
    }
    let final_shared_dir = final_dir.join("shared");
    if let Err(e) = copy_shared_dir_into_staging(&final_shared_dir, &staging_dir.join("shared")) {
        safe_wipe_tree(&staging_dir);
        return Err(e);
    }
    copy_guard_cache_file_into_staging(
        &final_dir.join("guard_cache.json"),
        &staging_dir.join("guard_cache.json"),
    );
    safe_wipe_tree(&old_dir);
    let moved_old = match std::fs::symlink_metadata(&final_dir) {
        Ok(meta) if meta.file_type().is_symlink() => {
            remove_symlink_entry(&final_dir);
            false
        }
        Ok(_) => {
            if let Err(e) = std::fs::rename(&final_dir, &old_dir) {
                safe_wipe_tree(&staging_dir);
                return Err(TaskFlowError::Internal(format!(
                    "failed rotating previous runtime resource directory: {e}"
                )));
            }
            true
        }
        Err(_) => false,
    };
    if let Err(e) = std::fs::rename(&staging_dir, &final_dir) {
        if moved_old {
            let _ = std::fs::rename(&old_dir, &final_dir);
        }
        safe_wipe_tree(&staging_dir);
        return Err(TaskFlowError::Internal(format!(
            "failed swapping runtime resource directory: {e}"
        )));
    }
    if moved_old {
        safe_wipe_tree(&old_dir);
    }

    Ok(MaterializedRuntimeResources {
        synced_digest: payload.bundle_digest.clone(),
        env_vars: final_env,
        acp_llm_env_vars: payload.acp_llm_env_vars.clone(),
        review_acp_llm_env_vars: payload.review_acp_llm_env_vars.clone(),
        acp_llm_provider_injection: payload.acp_llm_provider_injection.clone(),
        review_acp_llm_provider_injection: payload.review_acp_llm_provider_injection.clone(),
        materialized_files,
        redactor,
    })
}

fn validate_safe_profile_filename(rel: &str) -> TaskFlowResult<&str> {
    let trimmed = rel.trim();
    let is_policy_index = trimmed == taskflow_proto::GOVERNANCE_POLICY_INDEX_FILENAME;
    if (!is_policy_index && (trimmed.len() <= 3 || !trimmed.ends_with(".md")))
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.contains('\0')
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "unsafe governance profile materialization filename '{trimmed}'"
        )));
    }
    Ok(trimmed)
}

#[cfg(unix)]
fn set_readonly_playbook_permissions(path: &Path) -> TaskFlowResult<()> {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o444)).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed setting readonly mode on {}: {e}",
            path.display()
        ))
    })
}

#[cfg(not(unix))]
fn set_readonly_playbook_permissions(path: &Path) -> TaskFlowResult<()> {
    let mut perms = std::fs::metadata(path)
        .map_err(|e| TaskFlowError::Internal(format!("stat {}: {e}", path.display())))?
        .permissions();
    perms.set_readonly(true);
    std::fs::set_permissions(path, perms)
        .map_err(|e| TaskFlowError::Internal(format!("set readonly on {}: {e}", path.display())))
}

#[cfg(unix)]
fn reset_writable_for_replace(path: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    if let Ok(meta) = std::fs::symlink_metadata(path)
        && meta.file_type().is_file()
    {
        let mut perms = meta.permissions();
        if perms.mode() & 0o200 == 0 {
            perms.set_mode(0o600);
            let _ = std::fs::set_permissions(path, perms);
        }
    }
}

#[cfg(not(unix))]
#[allow(clippy::permissions_set_readonly_false)]
fn reset_writable_for_replace(path: &Path) {
    if let Ok(meta) = std::fs::symlink_metadata(path)
        && meta.file_type().is_file()
    {
        let mut perms = meta.permissions();
        if perms.readonly() {
            perms.set_readonly(false);
            let _ = std::fs::set_permissions(path, perms);
        }
    }
}

/// Atomically writes or clears `<tmp_dir>/runtime/profiles/*.md` without polluting workspace Git.
pub fn materialize_governance_profiles(
    tmp_dir: &Path,
    policy: Option<&EffectiveGovernancePolicy>,
) -> TaskFlowResult<()> {
    if let Ok(meta) = std::fs::symlink_metadata(tmp_dir)
        && (meta.file_type().is_symlink() || !meta.file_type().is_dir())
    {
        return Err(TaskFlowError::InvalidRequest(
            "workspace tmp directory cannot be a symlink or non-directory".into(),
        ));
    }
    let runtime_dir = tmp_dir.join(RUNTIME_DIR_REL);
    if let Ok(meta) = std::fs::symlink_metadata(&runtime_dir)
        && (meta.file_type().is_symlink() || !meta.file_type().is_dir())
    {
        return Err(TaskFlowError::InvalidRequest(
            "workspace runtime directory cannot be a symlink or non-directory".into(),
        ));
    }

    let Some(policy) = policy.filter(|p| !p.materializations.is_empty()) else {
        if let Ok(meta) = std::fs::symlink_metadata(&runtime_dir)
            && !meta.file_type().is_symlink()
            && meta.file_type().is_dir()
        {
            safe_wipe_tree(&runtime_dir.join("profiles"));
            safe_wipe_tree(&runtime_dir.join("profiles.staging"));
            safe_wipe_tree(&runtime_dir.join("profiles.old"));
        }
        return Ok(());
    };

    for mat in &policy.materializations {
        validate_safe_profile_filename(&mat.rel_path)?;
    }

    std::fs::create_dir_all(&runtime_dir).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed creating governance runtime dir {}: {e}",
            runtime_dir.display()
        ))
    })?;
    restrict_dir_permissions(&runtime_dir)?;

    let staging_dir = runtime_dir.join("profiles.staging");
    let old_dir = runtime_dir.join("profiles.old");
    let profiles_dir = runtime_dir.join("profiles");
    safe_wipe_tree(&staging_dir);
    std::fs::create_dir_all(&staging_dir).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed creating governance profiles staging dir {}: {e}",
            staging_dir.display()
        ))
    })?;
    restrict_dir_permissions(&staging_dir)?;

    for mat in &policy.materializations {
        let name = validate_safe_profile_filename(&mat.rel_path)?;
        let target = staging_dir.join(name);
        reset_writable_for_replace(&target);
        if let Err(e) = std::fs::write(&target, mat.content_markdown.as_bytes()) {
            safe_wipe_tree(&staging_dir);
            return Err(TaskFlowError::Internal(format!(
                "failed writing governance playbook {}: {e}",
                target.display()
            )));
        }
        if let Err(e) = set_readonly_playbook_permissions(&target) {
            safe_wipe_tree(&staging_dir);
            return Err(e);
        }
    }

    safe_wipe_tree(&old_dir);
    let moved_old = match std::fs::symlink_metadata(&profiles_dir) {
        Ok(meta) if meta.file_type().is_symlink() => {
            remove_symlink_entry(&profiles_dir);
            false
        }
        Ok(_) => {
            if let Err(e) = std::fs::rename(&profiles_dir, &old_dir) {
                safe_wipe_tree(&staging_dir);
                return Err(TaskFlowError::Internal(format!(
                    "failed rotating previous governance profiles dir: {e}"
                )));
            }
            true
        }
        Err(_) => false,
    };
    if let Err(e) = std::fs::rename(&staging_dir, &profiles_dir) {
        if moved_old {
            let _ = std::fs::rename(&old_dir, &profiles_dir);
        }
        safe_wipe_tree(&staging_dir);
        return Err(TaskFlowError::Internal(format!(
            "failed swapping governance profiles dir: {e}"
        )));
    }
    if moved_old {
        safe_wipe_tree(&old_dir);
    }
    Ok(())
}

/// Atomically writes or clears `<tmp_dir>/runtime/shared/` (0444 read-only) without polluting workspace Git.
pub fn materialize_shared_context(
    tmp_dir: &Path,
    payload: Option<&ResolvedSharedContextPayload>,
) -> TaskFlowResult<MaterializedSharedContext> {
    if let Ok(meta) = std::fs::symlink_metadata(tmp_dir)
        && (meta.file_type().is_symlink() || !meta.file_type().is_dir())
    {
        return Err(TaskFlowError::InvalidRequest(
            "workspace tmp directory cannot be a symlink or non-directory".into(),
        ));
    }
    let runtime_dir = tmp_dir.join(RUNTIME_DIR_REL);
    if let Ok(meta) = std::fs::symlink_metadata(&runtime_dir)
        && (meta.file_type().is_symlink() || !meta.file_type().is_dir())
    {
        return Err(TaskFlowError::InvalidRequest(
            "workspace runtime directory cannot be a symlink or non-directory".into(),
        ));
    }

    let Some(payload) = payload.filter(|p| {
        p.bundle_digest.is_some() || !p.files.is_empty() || !p.index_markdown.trim().is_empty()
    }) else {
        if let Ok(meta) = std::fs::symlink_metadata(&runtime_dir)
            && !meta.file_type().is_symlink()
            && meta.file_type().is_dir()
        {
            safe_wipe_tree(&runtime_dir.join("shared"));
            safe_wipe_tree(&runtime_dir.join("shared.staging"));
            safe_wipe_tree(&runtime_dir.join("shared.old"));
        }
        return Ok(MaterializedSharedContext::default());
    };

    let mut seen_paths = HashSet::new();
    let mut validated_files: Vec<(String, &[u8])> = Vec::with_capacity(payload.files.len());
    let mut total_bytes: u64 = payload.index_markdown.len() as u64;
    if total_bytes > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "shared context index exceeds max total size ({MAX_WORKSPACE_SHARED_TOTAL_BYTES} bytes)"
        )));
    }
    for f in &payload.files {
        let norm = validate_shared_materialization_rel_path(&f.rel_path)?;
        let key = norm.to_ascii_lowercase();
        if !seen_paths.insert(key) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "duplicate materialized shared path '{norm}'"
            )));
        }
        let bytes = f.content.as_bytes();
        total_bytes = total_bytes.saturating_add(bytes.len() as u64);
        if total_bytes > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64 {
            return Err(TaskFlowError::InvalidRequest(format!(
                "shared context payload exceeds max total size ({total_bytes} > {MAX_WORKSPACE_SHARED_TOTAL_BYTES} bytes)"
            )));
        }
        validated_files.push((norm, bytes));
    }

    std::fs::create_dir_all(&runtime_dir).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed creating shared context runtime dir {}: {e}",
            runtime_dir.display()
        ))
    })?;
    restrict_dir_permissions(&runtime_dir)?;

    let staging_dir = runtime_dir.join("shared.staging");
    let old_dir = runtime_dir.join("shared.old");
    let shared_dir = runtime_dir.join("shared");
    let prev_manifest: Option<SharedContextManifest> =
        std::fs::read_to_string(shared_dir.join(SHARED_MANIFEST_FILENAME))
            .ok()
            .and_then(|raw| serde_json::from_str(&raw).ok());
    let mut prev_files_by_rel: BTreeMap<String, SharedManifestFileEntry> = BTreeMap::new();
    if let Some(ref pm) = prev_manifest {
        for b in &pm.bindings {
            for f in &b.files {
                prev_files_by_rel.insert(f.rel_path.clone(), f.clone());
            }
        }
    }

    let extract_alias_from_rel = |rel: &str| -> String {
        let mut parts = rel.split('/');
        match (parts.next(), parts.next()) {
            (Some("packs") | Some("workspaces"), Some(alias)) if !alias.is_empty() => {
                alias.to_string()
            }
            _ => "default".to_string(),
        }
    };
    let mut manifest_files_by_alias: BTreeMap<String, Vec<SharedManifestFileEntry>> =
        BTreeMap::new();
    let mut changed_sections_by_alias: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for f in &payload.files {
        let norm = match validate_shared_materialization_rel_path(&f.rel_path) {
            Ok(n) => n,
            Err(_) => continue,
        };
        let alias = extract_alias_from_rel(&norm);
        let lower = norm.to_ascii_lowercase();
        let is_doc = lower.ends_with(".md")
            || lower.ends_with(".markdown")
            || lower.ends_with(".txt")
            || lower.ends_with(".rst");
        let headings = if is_doc {
            extract_markdown_headings(&f.content)
        } else {
            Vec::new()
        };
        let line_count = f.content.lines().count() as u32;
        let changed_sections = match prev_files_by_rel.get(&norm) {
            Some(prev_f) if prev_f.sha256 != f.sha256 => {
                let secs = compute_changed_heading_sections(&prev_f.headings, &headings);
                if secs.is_empty() {
                    vec!["(内容更新)".to_string()]
                } else {
                    secs
                }
            }
            None if prev_manifest.is_some() => vec!["(新增文件)".to_string()],
            _ => Vec::new(),
        };
        if !changed_sections.is_empty() {
            let short_file = norm.rsplit('/').next().unwrap_or(&norm);
            let dst = changed_sections_by_alias.entry(alias.clone()).or_default();
            for sec in &changed_sections {
                if dst.len() >= 4 {
                    break;
                }
                dst.push(format!("{short_file}[{sec}]"));
            }
        }
        manifest_files_by_alias
            .entry(alias)
            .or_default()
            .push(SharedManifestFileEntry {
                rel_path: norm,
                sha256: f.sha256.clone(),
                size_bytes: f.size_bytes,
                line_count,
                headings,
                changed_sections,
            });
    }
    let mut alias_versions: BTreeMap<String, String> = BTreeMap::new();
    let mut manifest_bindings: Vec<SharedManifestBindingEntry> = Vec::new();
    let mut covered_aliases = HashSet::new();
    for entry in &payload.anchor_entries {
        covered_aliases.insert(entry.alias.clone());
        let ver = entry
            .resolved_version
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| entry.source_label.clone());
        alias_versions.insert(entry.alias.clone(), ver);
        manifest_bindings.push(SharedManifestBindingEntry {
            alias: entry.alias.clone(),
            source_label: entry.source_label.clone(),
            resolved_version: entry.resolved_version.clone(),
            latest_version: entry.latest_version.clone(),
            upstream_newer_available: entry.upstream_newer_available,
            sync_health: entry.sync_health,
            materialization_mode: entry.materialization_mode,
            pointer_mount_path: entry.pointer_mount_path.clone(),
            warnings: entry.sync_warning.clone().into_iter().collect(),
            files: manifest_files_by_alias
                .remove(&entry.alias)
                .unwrap_or_default(),
        });
    }
    for cp in &payload.contract_pointers {
        let mut cp_files = Vec::with_capacity(cp.files.len());
        for f in &cp.files {
            let rel_key = format!(
                "pointer:{}/{}/{}",
                cp.alias, cp.consumer_mount_path, f.rel_path
            );
            let changed_sections = match prev_files_by_rel.get(&rel_key) {
                Some(prev_f) if prev_f.sha256 != f.sha256 => {
                    let secs = compute_changed_heading_sections(&prev_f.headings, &f.headings);
                    if secs.is_empty() {
                        vec!["(内容更新)".to_string()]
                    } else {
                        secs
                    }
                }
                None if prev_manifest.is_some() => vec!["(新增指针)".to_string()],
                _ => Vec::new(),
            };
            if !changed_sections.is_empty() {
                let short_file = f.rel_path.rsplit('/').next().unwrap_or(&f.rel_path);
                let dst = changed_sections_by_alias
                    .entry(cp.alias.clone())
                    .or_default();
                for sec in &changed_sections {
                    if dst.len() >= 4 {
                        break;
                    }
                    dst.push(format!("{short_file}[{sec}]"));
                }
            }
            cp_files.push(SharedManifestFileEntry {
                rel_path: rel_key,
                sha256: f.sha256.clone(),
                size_bytes: f.size_bytes,
                line_count: f.line_count,
                headings: f.headings.clone(),
                changed_sections,
            });
        }
        let mut cp_warnings: Vec<String> = cp
            .oversized_paths
            .iter()
            .map(|p| format!("EXPORT_FILE_EXCEEDS_LIMIT: {p}"))
            .collect();
        if let Some(existing) = manifest_bindings.iter_mut().find(|b| b.alias == cp.alias) {
            existing.materialization_mode =
                taskflow_proto::SharedMaterializationMode::ZeroCopyPointer;
            existing.pointer_mount_path = Some(cp.consumer_mount_path.clone());
            existing.warnings.append(&mut cp_warnings);
            existing.files.extend(cp_files);
        } else {
            covered_aliases.insert(cp.alias.clone());
            manifest_bindings.push(SharedManifestBindingEntry {
                alias: cp.alias.clone(),
                source_label: format!("ws:{}@{}", cp.source_workspace_id, cp.source_repo_id),
                resolved_version: cp.commit_sha.clone(),
                latest_version: None,
                upstream_newer_available: false,
                sync_health: taskflow_proto::SharedBindingSyncHealth::Ok,
                materialization_mode: taskflow_proto::SharedMaterializationMode::ZeroCopyPointer,
                pointer_mount_path: Some(cp.consumer_mount_path.clone()),
                warnings: cp_warnings,
                files: cp_files,
            });
        }
    }
    for (alias, rem_files) in manifest_files_by_alias {
        if !covered_aliases.contains(&alias) {
            if let Some(first) = payload.files.iter().find(|f| f.rel_path.contains(&alias)) {
                alias_versions.insert(alias.clone(), first.source_label.clone());
            }
            manifest_bindings.push(SharedManifestBindingEntry {
                alias,
                files: rem_files,
                ..Default::default()
            });
        }
    }
    let manifest_obj = SharedContextManifest {
        schema_version: "1".to_string(),
        bundle_digest: payload.bundle_digest.clone(),
        generated_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        bindings: manifest_bindings,
    };
    let manifest_json = serde_json::to_vec_pretty(&manifest_obj).map_err(|e| {
        TaskFlowError::Internal(format!("serialize shared context manifest failed: {e}"))
    })?;

    safe_wipe_tree(&staging_dir);
    std::fs::create_dir_all(&staging_dir).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed creating shared context staging dir {}: {e}",
            staging_dir.display()
        ))
    })?;
    restrict_dir_permissions(&staging_dir)?;

    let write_res: TaskFlowResult<()> = (|| {
        let index_path = staging_dir.join(SHARED_INDEX_FILENAME);
        reset_writable_for_replace(&index_path);
        std::fs::write(&index_path, payload.index_markdown.as_bytes()).map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed writing shared context index {}: {e}",
                index_path.display()
            ))
        })?;
        set_readonly_playbook_permissions(&index_path)?;

        let manifest_path = staging_dir.join(SHARED_MANIFEST_FILENAME);
        reset_writable_for_replace(&manifest_path);
        std::fs::write(&manifest_path, &manifest_json).map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed writing shared context manifest {}: {e}",
                manifest_path.display()
            ))
        })?;
        set_readonly_playbook_permissions(&manifest_path)?;

        for (norm, bytes) in &validated_files {
            let target = staging_dir.join(norm);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    TaskFlowError::Internal(format!(
                        "failed creating shared context subdir {}: {e}",
                        parent.display()
                    ))
                })?;
                restrict_dir_permissions(parent)?;
            }
            reset_writable_for_replace(&target);
            std::fs::write(&target, bytes).map_err(|e| {
                TaskFlowError::Internal(format!(
                    "failed writing shared context file {}: {e}",
                    target.display()
                ))
            })?;
            set_readonly_playbook_permissions(&target)?;
        }
        Ok(())
    })();

    if let Err(err) = write_res {
        safe_wipe_tree(&staging_dir);
        return Err(err);
    }

    safe_wipe_tree(&old_dir);
    let moved_old = match std::fs::symlink_metadata(&shared_dir) {
        Ok(meta) if meta.file_type().is_symlink() => {
            remove_symlink_entry(&shared_dir);
            false
        }
        Ok(_) => {
            if let Err(e) = std::fs::rename(&shared_dir, &old_dir) {
                safe_wipe_tree(&staging_dir);
                return Err(TaskFlowError::Internal(format!(
                    "failed rotating previous shared context dir: {e}"
                )));
            }
            true
        }
        Err(_) => false,
    };
    if let Err(e) = std::fs::rename(&staging_dir, &shared_dir) {
        if moved_old {
            let _ = std::fs::rename(&old_dir, &shared_dir);
        }
        safe_wipe_tree(&staging_dir);
        return Err(TaskFlowError::Internal(format!(
            "failed swapping shared context dir: {e}"
        )));
    }
    if moved_old {
        safe_wipe_tree(&old_dir);
    }

    Ok(MaterializedSharedContext {
        synced_digest: payload.bundle_digest.clone(),
        materialized_file_count: validated_files.len(),
        total_bytes,
        anchor_entries: payload.anchor_entries.clone(),
        sync_warnings: payload.sync_warnings.clone(),
        upstream_updates: payload.upstream_updates.clone(),
        alias_versions,
        changed_sections_by_alias,
    })
}

fn is_blocked_runtime_rel_path_with_bases(rel_path: &str, bases: &[&str]) -> bool {
    let trimmed = rel_path.trim().replace('\\', "/");
    let lower = trimmed
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    for base in bases {
        if lower == *base
            || lower == format!("{base}/ssh")
            || lower == format!("{base}/profiles")
            || lower == format!("{base}/shared")
        {
            return false;
        }
        if let Some(rest) = lower.strip_prefix(&format!("{base}/")) {
            return rest != "resources.json"
                && rest != "ssh/config"
                && !rest.starts_with("profiles/")
                && !rest.starts_with("shared/");
        }
        let staging = format!("{base}.staging");
        let old = format!("{base}.old");
        let shared_staging = format!("{base}/shared.staging");
        let shared_old = format!("{base}/shared.old");
        if lower == staging
            || lower.starts_with(&format!("{staging}/"))
            || lower == old
            || lower.starts_with(&format!("{old}/"))
            || lower == shared_staging
            || lower.starts_with(&format!("{shared_staging}/"))
            || lower == shared_old
            || lower.starts_with(&format!("{shared_old}/"))
        {
            return true;
        }
    }
    false
}

/// Returns `true` when `rel_path` in the isolated temp dir (`scope=tmp`) falls under
/// `runtime/` (or legacy `.taskflow/runtime/` / `tmp/.taskflow-runtime/`) and is not an
/// allowed non-secret descriptor (`resources.json` / `ssh/config`).
pub fn is_blocked_tmp_runtime_rel_path(rel_path: &str) -> bool {
    is_blocked_runtime_rel_path_with_bases(
        rel_path,
        &["runtime", ".taskflow/runtime", "tmp/.taskflow-runtime"],
    )
}

/// Returns `true` when `rel_path` in the workspace checkout (`scope=workspace`) falls under
/// legacy `.taskflow/runtime/` / `tmp/.taskflow-runtime/`, while leaving normal user
/// `runtime/*` workspace directories accessible.
pub fn is_blocked_workspace_runtime_rel_path(rel_path: &str) -> bool {
    is_blocked_runtime_rel_path_with_bases(
        rel_path,
        &[".taskflow/runtime", "tmp/.taskflow-runtime"],
    )
}

/// Returns `true` when `rel_path` falls under `runtime/` (under temp dir) or legacy
/// `.taskflow/runtime/` / `tmp/.taskflow-runtime/` and is not an allowed descriptor (`resources.json` / `ssh/config`).
pub fn is_blocked_runtime_rel_path(rel_path: &str) -> bool {
    is_blocked_tmp_runtime_rel_path(rel_path)
}

/// Returns `true` for control runtime metadata files (`.taskflow/runtime_state.json`).
pub fn is_blocked_control_runtime_rel_path(rel_path: &str) -> bool {
    let trimmed = rel_path.trim().replace('\\', "/");
    let lower = trimmed
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    lower == ".taskflow/runtime_state.json"
}

fn resolve_rel_path_under_ws(ws_dir: &Path, candidate: &Path) -> Option<String> {
    let cand_abs = if candidate.is_relative() {
        ws_dir.join(candidate)
    } else {
        candidate.to_path_buf()
    };
    let norm_ws = normalize_for_prefix(ws_dir);
    let norm_cand = normalize_for_prefix(&cand_abs);
    if let Ok(r) = norm_cand.strip_prefix(&norm_ws) {
        return Some(r.to_string_lossy().replace('\\', "/"));
    }
    if let Ok(canon_ws) = std::fs::canonicalize(ws_dir)
        && let Ok(canon_cand) = canonicalize_with_nonexistent_tail(&cand_abs)
        && let Ok(r) = canon_cand.strip_prefix(strip_win_verbatim(&canon_ws))
    {
        return Some(r.to_string_lossy().replace('\\', "/"));
    }
    None
}

/// Blocks file-read/download tools from reading private keys or secret bundles under
/// `<tmp_dir>/runtime/` (or legacy `<ws_dir>/.taskflow/runtime/` / `tmp/.taskflow-runtime/`).
/// Strict allowlist inside runtime dir: only `resources.json` and `ssh/config` remain readable.
pub fn is_blocked_runtime_secret_path(
    ws_dir: &Path,
    tmp_dir: Option<&Path>,
    candidate: &Path,
) -> bool {
    if let Some(tdir) = tmp_dir
        && let Some(rel_fwd) = resolve_rel_path_under_ws(tdir, candidate)
    {
        let lower = rel_fwd.to_ascii_lowercase();
        if lower == "runtime" || lower == "runtime/ssh" {
            return true;
        }
        if is_blocked_tmp_runtime_rel_path(&rel_fwd) {
            return true;
        }
    }
    let Some(rel_fwd) = resolve_rel_path_under_ws(ws_dir, candidate) else {
        return false;
    };
    let lower = rel_fwd.to_ascii_lowercase();
    if lower == ".taskflow/runtime"
        || lower == ".taskflow/runtime/ssh"
        || lower == "tmp/.taskflow-runtime"
        || lower == "tmp/.taskflow-runtime/ssh"
    {
        return true;
    }
    is_blocked_workspace_runtime_rel_path(&rel_fwd)
}

/// Blocks file-read/download tools from reading `.taskflow/runtime_state.json`.
pub fn is_blocked_control_runtime_file(ws_dir: &Path, candidate: &Path) -> bool {
    let Some(rel_fwd) = resolve_rel_path_under_ws(ws_dir, candidate) else {
        return false;
    };
    is_blocked_control_runtime_rel_path(&rel_fwd)
}

pub(crate) fn strip_win_verbatim(p: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let s = p.to_string_lossy();
        if let Some(rest) = s.strip_prefix(r"\\?\") {
            return PathBuf::from(rest);
        }
    }
    p.to_path_buf()
}

fn canonicalize_with_nonexistent_tail(p: &Path) -> std::io::Result<PathBuf> {
    let mut existing = Some(p);
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    while let Some(cur) = existing {
        if cur.exists() {
            let mut base = strip_win_verbatim(&std::fs::canonicalize(cur)?);
            for part in tail.into_iter().rev() {
                base.push(part);
            }
            return Ok(base);
        }
        if let Some(name) = cur.file_name() {
            tail.push(name.to_os_string());
        }
        existing = cur.parent();
    }
    Ok(strip_win_verbatim(p))
}

fn normalize_for_prefix(p: &Path) -> PathBuf {
    let abs = canonicalize_with_nonexistent_tail(p).unwrap_or_else(|_| strip_win_verbatim(p));
    let mut out = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => {
                #[cfg(windows)]
                {
                    if let Component::Prefix(pfx) = other {
                        out.push(pfx.as_os_str().to_string_lossy().to_ascii_lowercase());
                        continue;
                    }
                }
                out.push(other.as_os_str());
            }
        }
    }
    out
}

fn format_openssh_path(path: &Path) -> String {
    let raw = path.to_string_lossy().replace('\\', "/");
    #[cfg(windows)]
    {
        raw.strip_prefix("//?/").unwrap_or(&raw).to_string()
    }
    #[cfg(not(windows))]
    {
        raw
    }
}

fn write_private_runtime_file(path: &Path, bytes: &[u8]) -> TaskFlowResult<()> {
    use std::io::Write as _;
    let mut opts = std::fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let mut f = opts.open(path).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed creating runtime file {}: {e}",
            path.display()
        ))
    })?;
    f.write_all(bytes).and_then(|_| f.flush()).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed writing runtime file {}: {e}",
            path.display()
        ))
    })?;
    restrict_file_permissions(path)?;
    Ok(())
}

#[cfg(unix)]
fn restrict_dir_permissions(path: &Path) -> TaskFlowResult<()> {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed setting runtime dir permissions on {}: {e}",
            path.display()
        ))
    })
}

#[cfg(windows)]
fn restrict_dir_permissions(path: &Path) -> TaskFlowResult<()> {
    restrict_windows_acl(path, true)
}

#[cfg(not(any(unix, windows)))]
fn restrict_dir_permissions(_path: &Path) -> TaskFlowResult<()> {
    Ok(())
}

#[cfg(unix)]
fn restrict_file_permissions(path: &Path) -> TaskFlowResult<()> {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed setting runtime file permissions on {}: {e}",
            path.display()
        ))
    })
}

#[cfg(windows)]
fn restrict_file_permissions(path: &Path) -> TaskFlowResult<()> {
    restrict_windows_acl(path, false)
}

#[cfg(windows)]
fn resolve_windows_principal_subject() -> TaskFlowResult<String> {
    if let Ok(out) = std::process::Command::new("whoami")
        .args(["/user", "/fo", "csv", "/nh"])
        .output()
        && out.status.success()
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        if let Some(sid_raw) = stdout.trim().rsplit(',').next() {
            let sid = sid_raw.trim().trim_matches('"').trim();
            if sid.starts_with("S-1-") {
                return Ok(format!("*{sid}"));
            }
        }
    }
    let user = std::env::var("USERNAME")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            TaskFlowError::Internal("cannot resolve Windows SID or USERNAME for runtime ACL".into())
        })?;
    let principal = match std::env::var("USERDOMAIN") {
        Ok(dom) if !dom.trim().is_empty() => format!("{}\\{user}", dom.trim()),
        _ => user,
    };
    Ok(principal)
}

#[cfg(windows)]
fn restrict_windows_acl(path: &Path, is_dir: bool) -> TaskFlowResult<()> {
    let subject = resolve_windows_principal_subject()?;
    let grant = if is_dir {
        format!("{subject}:(OI)(CI)F")
    } else {
        format!("{subject}:F")
    };
    let out = std::process::Command::new("icacls")
        .arg(path)
        .args(["/inheritance:r", "/grant:r", &grant])
        .output()
        .map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed executing icacls for {}: {e}",
                path.display()
            ))
        })?;
    if !out.status.success() {
        return Err(TaskFlowError::Internal(format!(
            "icacls failed for {}: {}",
            path.display(),
            String::from_utf8_lossy(&out.stderr)
        )));
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn restrict_file_permissions(_path: &Path) -> TaskFlowResult<()> {
    Ok(())
}

pub fn collect_managed_env_keys(payload: &ResolvedWorkspaceResourcesPayload) -> HashSet<String> {
    payload.managed_env_keys.iter().cloned().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use taskflow_proto::ResolvedSshKeyMaterial;

    #[test]
    fn redactor_handles_multi_secret_and_chunk_boundaries() {
        let redactor = SecretRedactor::from_entries(&[
            ResolvedSecretEntry {
                alias: "cloudflare".into(),
                value: "cf-tok-secret-999".into(),
            },
            ResolvedSecretEntry {
                alias: "github".into(),
                value: "ghp_longtoken1234".into(),
            },
        ]);
        let mut st = RedactorStreamState::default();
        let part1 = st.push_chunk(&redactor, "curl -H 'Authorization: Bearer cf-tok-sec");
        let part2 = st.push_chunk(&redactor, "ret-999' && echo ghp_");
        let part3 = st.push_chunk(&redactor, "longtoken1234 done\n");
        let tail = st.flush(&redactor);
        let full = format!("{part1}{part2}{part3}{tail}");
        assert!(!full.contains("cf-tok-secret-999"));
        assert!(!full.contains("ghp_longtoken1234"));
        assert!(full.contains("[REDACTED:cloudflare]"));
        assert!(full.contains("[REDACTED:github]"));
    }

    #[test]
    fn materialize_and_wipe_and_secret_path_guard() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path();
        let payload = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-1".into(),
            bundle_digest: Some("abc123".into()),
            resources_manifest: json!({
                "schema_version": "2.2",
                "servers": [{
                    "alias": "prod_web_01",
                    "key_file": format!("{SSH_DIR_PLACEHOLDER}/prod_web_01_ssh.key")
                }]
            }),
            ssh_config: format!(
                "Host prod_web_01\n  HostName 10.0.0.1\n  IdentityFile \"{SSH_DIR_PLACEHOLDER}/prod_web_01_ssh.key\"\n"
            ),
            ssh_keys: vec![ResolvedSshKeyMaterial {
                file_name: "prod_web_01_ssh.key".into(),
                private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nsecretkeydata1234\n-----END OPENSSH PRIVATE KEY-----".into(),
                passphrase: None,
            }],
            env_vars: BTreeMap::from([(
                "TF_SRV_PROD_WEB_01_SSH_KEY_FILE".into(),
                format!("{SSH_DIR_PLACEHOLDER}/prod_web_01_ssh.key"),
            )]),
            managed_env_keys: vec!["TF_SRV_PROD_WEB_01_SSH_KEY_FILE".into()],
            redaction_secrets: vec![ResolvedSecretEntry {
                alias: "prod_ssh".into(),
                value: "secretkeydata1234".into(),
            }],
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };

        let mat = materialize_runtime_resources(ws, &payload).unwrap();
        assert_eq!(mat.synced_digest.as_deref(), Some("abc123"));
        assert!(mat.env_vars.contains_key("TASKFLOW_RESOURCES_FILE"));
        assert!(mat.env_vars.contains_key("TASKFLOW_SSH_CONFIG"));

        let key_path = ws.join(RUNTIME_SSH_DIR_REL).join("prod_web_01_ssh.key");
        let manifest_path = ws.join(RUNTIME_DIR_REL).join("resources.json");
        let ssh_cfg_path = ws.join(RUNTIME_SSH_DIR_REL).join("config");
        assert!(key_path.exists());
        assert!(manifest_path.exists());
        assert!(ssh_cfg_path.exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        assert!(is_blocked_runtime_secret_path(ws, Some(ws), &key_path));
        assert!(!is_blocked_runtime_secret_path(
            ws,
            Some(ws),
            &manifest_path
        ));
        assert!(!is_blocked_runtime_secret_path(ws, Some(ws), &ssh_cfg_path));

        wipe_runtime_resources(ws);
        assert!(!ws.join(RUNTIME_DIR_REL).exists());
    }

    #[test]
    fn wipe_is_symlink_safe_and_materialize_validates_ssh_and_paths() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let outside = dir.path().join("outside_secret.txt");
        std::fs::create_dir_all(ws.join(RUNTIME_SSH_DIR_REL)).unwrap();
        std::fs::write(&outside, b"KEEP_ME_INTACT_123").unwrap();

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside, ws.join(RUNTIME_SSH_DIR_REL).join("evil.key"))
                .unwrap();
            wipe_runtime_resources(&ws);
            assert!(!ws.join(RUNTIME_DIR_REL).exists());
            assert_eq!(
                std::fs::read(&outside).unwrap(),
                b"KEEP_ME_INTACT_123",
                "wipe must unlink symlinks without wiping external target"
            );
        }

        let bad_cmd_payload = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-BAD".into(),
            bundle_digest: Some("d1".into()),
            resources_manifest: json!({}),
            ssh_config: "Host bad\n  ProxyCommand /bin/sh -c id\n".into(),
            ssh_keys: vec![],
            env_vars: BTreeMap::new(),
            managed_env_keys: vec![],
            redaction_secrets: vec![],
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        assert!(matches!(
            materialize_runtime_resources(&ws, &bad_cmd_payload).unwrap_err(),
            TaskFlowError::InvalidRequest(_)
        ));

        let bad_key_payload = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-BAD-KEY".into(),
            bundle_digest: Some("d2".into()),
            resources_manifest: json!({}),
            ssh_config: String::new(),
            ssh_keys: vec![ResolvedSshKeyMaterial {
                file_name: "id_rsa.txt".into(),
                private_key: "secret".into(),
                passphrase: None,
            }],
            env_vars: BTreeMap::new(),
            managed_env_keys: vec![],
            redaction_secrets: vec![],
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        assert!(matches!(
            materialize_runtime_resources(&ws, &bad_key_payload).unwrap_err(),
            TaskFlowError::InvalidRequest(_)
        ));

        assert!(is_blocked_runtime_secret_path(
            &ws,
            None,
            &ws.join("tmp/.taskflow-runtime/extra_secret.txt")
        ));
        assert!(is_blocked_control_runtime_file(
            &ws,
            &ws.join(".taskflow/runtime_state.json")
        ));
        assert!(!is_blocked_runtime_secret_path(
            &ws,
            None,
            &ws.join("tmp/.taskflow-runtime/resources.json")
        ));
        assert!(!is_blocked_runtime_secret_path(
            &ws,
            None,
            &ws.join("tmp/.taskflow-runtime/ssh/config")
        ));
    }

    #[test]
    fn redactor_merge_and_four_char_secret() {
        let old = SecretRedactor::from_entries(&[ResolvedSecretEntry {
            alias: "legacy".into(),
            value: "old_tok_99".into(),
        }]);
        let new = SecretRedactor::from_entries(&[ResolvedSecretEntry {
            alias: "short".into(),
            value: "ab12".into(),
        }]);
        let merged = old.merge(&new);
        let redacted = merged.redact_str("old=old_tok_99 new=ab12");
        assert!(!redacted.contains("old_tok_99"));
        assert!(!redacted.contains("ab12"));
        assert!(redacted.contains("[REDACTED:legacy]"));
        assert!(redacted.contains("[REDACTED:short]"));
    }

    #[test]
    fn openssh_validator_accepts_preferred_authentications_for_password_ssh() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path();
        let payload = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-PASS".into(),
            bundle_digest: Some("pw123".into()),
            resources_manifest: json!({"schema_version": "2.2", "servers": []}),
            ssh_config: "Host bastion_pw\n  HostName 10.1.2.3\n  User ops\n  PreferredAuthentications password,keyboard-interactive\n  StrictHostKeyChecking accept-new\n".into(),
            ssh_keys: vec![],
            env_vars: BTreeMap::new(),
            managed_env_keys: vec![],
            redaction_secrets: vec![],
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        let mat = materialize_runtime_resources(ws, &payload).unwrap();
        assert!(mat.env_vars.contains_key("TASKFLOW_SSH_CONFIG"));
        wipe_runtime_resources(ws);
    }

    #[test]
    fn streaming_redactor_does_not_leak_longer_secret_when_shorter_prefix_splits_chunks() {
        let redactor = SecretRedactor::from_entries(&[
            ResolvedSecretEntry {
                alias: "short_prefix".into(),
                value: "admin".into(),
            },
            ResolvedSecretEntry {
                alias: "long_token".into(),
                value: "admin_prod_9f8e7d".into(),
            },
        ]);
        let mut st = RedactorStreamState::default();
        let p1 = st.push_chunk(&redactor, "tok=admin");
        let p2 = st.push_chunk(&redactor, "_prod_9f8e7d ok\n");
        let tail = st.flush(&redactor);
        let full = format!("{p1}{p2}{tail}");
        assert!(!full.contains("admin_prod_9f8e7d"));
        assert!(!full.contains("_prod_9f8e7d"));
        assert!(full.contains("tok=[REDACTED:long_token] ok"));
    }

    #[test]
    fn scope_aware_runtime_guard_allows_workspace_runtime_dir_and_redactor_masks_orch_token() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("workspace");
        let tmp = dir.path().join("tmp");
        std::fs::create_dir_all(ws.join("runtime")).unwrap();
        std::fs::create_dir_all(tmp.join("runtime/ssh")).unwrap();
        let ws_user_cfg = ws.join("runtime/config.json");
        let tmp_ssh_key = tmp.join("runtime/ssh/prod.key");
        std::fs::write(&ws_user_cfg, "{}").unwrap();
        std::fs::write(&tmp_ssh_key, "SECRET").unwrap();

        assert!(!is_blocked_workspace_runtime_rel_path(
            "runtime/config.json"
        ));
        assert!(is_blocked_tmp_runtime_rel_path("runtime/ssh/prod.key"));
        assert!(!is_blocked_runtime_secret_path(
            &ws,
            Some(&tmp),
            &ws_user_cfg
        ));
        assert!(is_blocked_runtime_secret_path(
            &ws,
            Some(&tmp),
            &tmp_ssh_key
        ));

        let redactor = SecretRedactor::empty().with_orchestrator_token(Some("orch_secret_abc123"));
        let masked = redactor.redact_str("Authorization: Bearer orch_secret_abc123");
        assert!(!masked.contains("orch_secret_abc123"));
        assert!(masked.contains("[REDACTED:orchestrator_token]"));
    }

    #[test]
    fn streaming_redactor_prefix_holdback_flushes_delimited_chunk_without_waiting_for_turn_end() {
        let redactor =
            SecretRedactor::empty().with_orchestrator_token(Some("Dabc_random_token_12345"));
        let mut st = RedactorStreamState::default();
        assert_eq!(st.push_chunk(&redactor, "SLOW_STARTED"), "SLOW_STARTE");
        assert_eq!(st.flush(&redactor), "D");

        let mut st2 = RedactorStreamState::default();
        assert_eq!(
            st2.push_chunk(&redactor, "SLOW_STARTED\n"),
            "SLOW_STARTED\n"
        );
        assert_eq!(st2.flush(&redactor), "");

        let mut st3 = RedactorStreamState::default();
        let p1 = st3.push_chunk(&redactor, "tok=Dabc_random");
        let p2 = st3.push_chunk(&redactor, "_token_12345\n");
        let tail = st3.flush(&redactor);
        let full = format!("{p1}{p2}{tail}");
        assert!(!full.contains("Dabc_random_token_12345"));
        assert!(full.contains("tok=[REDACTED:orchestrator_token]\n"));
    }

    #[test]
    fn materialize_governance_profiles_writes_readonly_and_allowlists_profiles_only() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let tmp = dir.path().join("tmp");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(tmp.join("runtime/ssh")).unwrap();
        let ssh_key = tmp.join("runtime/ssh/prod.key");
        std::fs::write(&ssh_key, "KEY").unwrap();

        let policy = EffectiveGovernancePolicy {
            workspace_id: "WS-1".into(),
            policy_revision: 1,
            compiled_hash: "abc".into(),
            materializations: vec![
                taskflow_proto::ProfileRuntimeMaterialization {
                    rel_path: "_effective_playbook.md".into(),
                    content_markdown: "# Effective\n".into(),
                },
                taskflow_proto::ProfileRuntimeMaterialization {
                    rel_path: "core-engineering.md".into(),
                    content_markdown: "# Core\n".into(),
                },
            ],
            ..Default::default()
        };
        materialize_governance_profiles(&tmp, Some(&policy)).unwrap();
        let playbook = tmp.join("runtime/profiles/_effective_playbook.md");
        assert!(playbook.exists());
        assert!(!is_blocked_tmp_runtime_rel_path(
            "runtime/profiles/_effective_playbook.md"
        ));
        assert!(!is_blocked_tmp_runtime_rel_path(
            "runtime/profiles/_effective_policy_index.json"
        ));
        assert!(validate_safe_profile_filename("_effective_policy_index.json").is_ok());
        assert!(validate_safe_profile_filename("../escape.md").is_err());
        assert!(validate_safe_profile_filename("evil.json").is_err());
        assert!(!is_blocked_runtime_secret_path(&ws, Some(&tmp), &playbook));
        assert!(is_blocked_runtime_secret_path(&ws, Some(&tmp), &ssh_key));

        // Overwrite with fewer files -> stale file pruned, remaining overwritten cleanly even when 0444.
        let policy2 = EffectiveGovernancePolicy {
            workspace_id: "WS-1".into(),
            policy_revision: 2,
            compiled_hash: "def".into(),
            materializations: vec![taskflow_proto::ProfileRuntimeMaterialization {
                rel_path: "_effective_playbook.md".into(),
                content_markdown: "# Effective v2\n".into(),
            }],
            ..Default::default()
        };
        materialize_governance_profiles(&tmp, Some(&policy2)).unwrap();
        assert_eq!(
            std::fs::read_to_string(&playbook).unwrap(),
            "# Effective v2\n"
        );
        assert!(!tmp.join("runtime/profiles/core-engineering.md").exists());

        // Clear removes directory.
        materialize_governance_profiles(&tmp, None).unwrap();
        assert!(!tmp.join("runtime/profiles").exists());

        // Invalid ".md" stem-less filename and symlink tmp_dir are rejected before mutation.
        let bad_policy = EffectiveGovernancePolicy {
            workspace_id: "WS-1".into(),
            policy_revision: 3,
            compiled_hash: "bad".into(),
            materializations: vec![taskflow_proto::ProfileRuntimeMaterialization {
                rel_path: ".md".into(),
                content_markdown: "# Bad\n".into(),
            }],
            ..Default::default()
        };
        assert!(materialize_governance_profiles(&tmp, Some(&bad_policy)).is_err());

        // Resource sync (both empty and non-empty) preserves runtime/profiles/*.md and cleans staging/old.
        materialize_governance_profiles(&tmp, Some(&policy2)).unwrap();
        let empty_res = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-1".into(),
            bundle_digest: None,
            resources_manifest: json!({}),
            ssh_config: String::new(),
            ssh_keys: Vec::new(),
            env_vars: BTreeMap::new(),
            managed_env_keys: Vec::new(),
            redaction_secrets: Vec::new(),
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        materialize_runtime_resources(&tmp, &empty_res).unwrap();
        assert_eq!(
            std::fs::read_to_string(&playbook).unwrap(),
            "# Effective v2\n"
        );
        let non_empty_res = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-1".into(),
            bundle_digest: Some("dig-1".into()),
            resources_manifest: json!({}),
            ssh_config: String::new(),
            ssh_keys: Vec::new(),
            env_vars: BTreeMap::from([("FOO".into(), "BAR".into())]),
            managed_env_keys: Vec::new(),
            redaction_secrets: Vec::new(),
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        materialize_runtime_resources(&tmp, &non_empty_res).unwrap();
        assert_eq!(
            std::fs::read_to_string(&playbook).unwrap(),
            "# Effective v2\n"
        );
        assert!(!tmp.join("runtime/profiles.staging").exists());
        assert!(!tmp.join("runtime/profiles.old").exists());

        #[cfg(unix)]
        {
            let link_tmp = dir.path().join("tmp-link");
            std::os::unix::fs::symlink(&tmp, &link_tmp).unwrap();
            assert!(materialize_governance_profiles(&link_tmp, Some(&policy2)).is_err());
        }
    }

    #[test]
    fn materialize_shared_context_readonly_swap_rollback_and_preserved_by_resources_sync() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().join("ws-tmp");
        std::fs::create_dir_all(&tmp).unwrap();

        let payload = ResolvedSharedContextPayload {
            bundle_digest: Some("sc-dig-1".into()),
            index_markdown: "# Shared Index\n- packs/adr/001.md\n".into(),
            files: vec![taskflow_proto::ResolvedSharedContextFile {
                rel_path: "packs/adr/001.md".into(),
                source_label: "pack:adr@r1".into(),
                sha256: taskflow_proto::compute_sha256_hex(b"# ADR 1\n"),
                size_bytes: 8,
                content: "# ADR 1\n".into(),
            }],
            anchor_hints: vec!["adr@r1: packs/adr/001.md".into()],
            anchor_entries: vec![],
            upstream_updates: vec![],
            sync_warnings: vec![],
            contract_pointers: vec![],
        };
        let mat = materialize_shared_context(&tmp, Some(&payload)).unwrap();
        assert_eq!(mat.synced_digest.as_deref(), Some("sc-dig-1"));
        assert_eq!(mat.materialized_file_count, 1);

        let idx_path = tmp.join("runtime/shared/_shared_index.md");
        let manifest_path = tmp.join("runtime/shared/_shared_manifest.json");
        let doc_path = tmp.join("runtime/shared/packs/adr/001.md");
        assert!(
            std::fs::read_to_string(&idx_path)
                .unwrap()
                .contains("# Shared Index")
        );
        assert!(manifest_path.is_file());
        assert!(!is_blocked_tmp_runtime_rel_path(
            "runtime/shared/_shared_manifest.json"
        ));
        let manifest_parsed: SharedContextManifest =
            serde_json::from_str(&std::fs::read_to_string(&manifest_path).unwrap()).unwrap();
        assert_eq!(manifest_parsed.bundle_digest.as_deref(), Some("sc-dig-1"));
        assert_eq!(
            manifest_parsed.bindings[0].files[0].headings[0].title,
            "ADR 1"
        );
        assert_eq!(std::fs::read_to_string(&doc_path).unwrap(), "# ADR 1\n");

        // Updating a file detects changed Markdown headings deterministically via previous manifest.
        let v2_text = "# ADR 1\n\n## Errors\n400 invalid\n";
        let payload_v2 = ResolvedSharedContextPayload {
            bundle_digest: Some("sc-dig-2".into()),
            index_markdown: "# Shared Index\n- packs/adr/001.md\n".into(),
            files: vec![taskflow_proto::ResolvedSharedContextFile {
                rel_path: "packs/adr/001.md".into(),
                source_label: "pack:adr@r2".into(),
                sha256: taskflow_proto::compute_sha256_hex(v2_text.as_bytes()),
                size_bytes: v2_text.len() as u64,
                content: v2_text.into(),
            }],
            anchor_hints: vec![],
            anchor_entries: vec![taskflow_proto::SharedContextAnchorEntry {
                alias: "adr".into(),
                source_label: "pack:adr@r2".into(),
                resolved_version: Some("r2".into()),
                ..Default::default()
            }],
            upstream_updates: vec![],
            sync_warnings: vec![],
            contract_pointers: vec![],
        };
        let mat_v2 = materialize_shared_context(&tmp, Some(&payload_v2)).unwrap();
        assert!(
            mat_v2
                .changed_sections_by_alias
                .get("adr")
                .is_some_and(|v| v.iter().any(|s| s.contains("+Errors (L3-L4)")))
        );
        // Restore v1 for the rollback assertion below.
        let _ = materialize_shared_context(&tmp, Some(&payload)).unwrap();
        assert!(!is_blocked_tmp_runtime_rel_path("runtime/shared"));
        assert!(!is_blocked_tmp_runtime_rel_path(
            "runtime/shared/_shared_index.md"
        ));
        assert!(!is_blocked_tmp_runtime_rel_path(
            "runtime/shared/packs/adr/001.md"
        ));
        assert!(is_blocked_tmp_runtime_rel_path(
            "runtime/shared.staging/packs/adr/001.md"
        ));
        assert!(is_blocked_tmp_runtime_rel_path(
            "runtime/shared.old/packs/adr/001.md"
        ));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(&idx_path).unwrap().permissions().mode() & 0o777,
                0o444
            );
            assert_eq!(
                std::fs::metadata(&doc_path).unwrap().permissions().mode() & 0o777,
                0o444
            );
        }

        // Invalid path leaves existing shared directory untouched (rollback / fail-closed).
        let bad_payload = ResolvedSharedContextPayload {
            bundle_digest: Some("sc-bad".into()),
            index_markdown: "# Bad\n".into(),
            files: vec![taskflow_proto::ResolvedSharedContextFile {
                rel_path: "../escape.md".into(),
                source_label: "bad".into(),
                sha256: "0".into(),
                size_bytes: 3,
                content: "bad".into(),
            }],
            ..Default::default()
        };
        assert!(materialize_shared_context(&tmp, Some(&bad_payload)).is_err());
        assert_eq!(std::fs::read_to_string(&doc_path).unwrap(), "# ADR 1\n");

        // Both empty and non-empty resources/sync preserve runtime/shared/.
        let empty_res = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-1".into(),
            bundle_digest: None,
            resources_manifest: json!({}),
            ssh_config: String::new(),
            ssh_keys: Vec::new(),
            env_vars: BTreeMap::new(),
            managed_env_keys: Vec::new(),
            redaction_secrets: Vec::new(),
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        materialize_runtime_resources(&tmp, &empty_res).unwrap();
        assert_eq!(std::fs::read_to_string(&doc_path).unwrap(), "# ADR 1\n");
        let non_empty_res = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-1".into(),
            bundle_digest: Some("res-dig-1".into()),
            resources_manifest: json!({}),
            ssh_config: String::new(),
            ssh_keys: Vec::new(),
            env_vars: BTreeMap::from([("KEY".into(), "VAL".into())]),
            managed_env_keys: Vec::new(),
            redaction_secrets: Vec::new(),
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        materialize_runtime_resources(&tmp, &non_empty_res).unwrap();
        assert_eq!(std::fs::read_to_string(&doc_path).unwrap(), "# ADR 1\n");
        assert!(!tmp.join("runtime/shared.staging").exists());
        assert!(!tmp.join("runtime/shared.old").exists());

        // Clearing shared context removes runtime/shared cleanly.
        materialize_shared_context(&tmp, None).unwrap();
        assert!(!tmp.join("runtime/shared").exists());
    }

    #[test]
    fn materialize_and_redactor_preserve_and_redact_special_char_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path();
        let special_user = r#"CORP\admin "ops" | $1 中文"#;
        let special_pw = r#"  p@$$w0rd "'`\ ~!#%^*() <tag> & 中文🔐  "#;
        let special_tok = r#"  tok "$'`\ #%&|;:<> 中文🔐  "#;
        let special_kv = " line1 \"'\\$`\nline2\t<tag> & 中文🔐 ";
        let special_pp = r#"  pass "'`\ $ 中文🔐  "#;

        let ssh_cfg = [
            "Host spec_srv",
            "  HostName 10.0.9.1",
            "  Port 22",
            r"  User CORP\ops$1",
            "  StrictHostKeyChecking accept-new",
        ]
        .join("\n");
        validate_openssh_config(&ssh_cfg).expect("expected CORP\\ops$1 User to pass OpenSSH check");
        for bad_cfg in [
            "Host x\n  User ops$(id)",
            "Host x\n  User ops;id",
            "Host x\n  User ops`id`",
            "Host x\n  User ops\0id",
            "Host x\n  User -oProxyCommand=id",
            "Host x\n  User \"ops\"",
            "Host x\n  User ops|sh",
            "Host x\n  User ops%r",
            "Host x\n  User ops#x",
            "Host x\n  User ops user",
        ] {
            assert!(
                validate_openssh_config(bad_cfg).is_err(),
                "expected OpenSSH config to reject {bad_cfg:?}"
            );
        }

        let payload = ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-SPEC".into(),
            bundle_digest: Some("dig-spec-1".into()),
            resources_manifest: json!({ "schema_version": "2.2", "workspace_id": "WS-SPEC" }),
            ssh_config: ssh_cfg,
            ssh_keys: vec![taskflow_proto::ResolvedSshKeyMaterial {
                file_name: "srv_spec_ssh.key".into(),
                private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nspec_key_body_12345\n-----END OPENSSH PRIVATE KEY-----".into(),
                passphrase: Some(special_pp.into()),
            }],
            env_vars: BTreeMap::from([
                ("TF_CRED_SPEC_USER".into(), special_user.into()),
                ("TF_CRED_SPEC_PASS".into(), special_pw.into()),
                ("TF_CRED_SPEC_TOK".into(), special_tok.into()),
                ("TF_CRED_SPEC_KV".into(), special_kv.into()),
            ]),
            managed_env_keys: vec![
                "TF_CRED_SPEC_USER".into(),
                "TF_CRED_SPEC_PASS".into(),
                "TF_CRED_SPEC_TOK".into(),
                "TF_CRED_SPEC_KV".into(),
            ],
            redaction_secrets: vec![
                ResolvedSecretEntry {
                    alias: "spec_pw".into(),
                    value: special_pw.into(),
                },
                ResolvedSecretEntry {
                    alias: "spec_tok".into(),
                    value: special_tok.into(),
                },
                ResolvedSecretEntry {
                    alias: "spec_kv".into(),
                    value: special_kv.into(),
                },
            ],
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };

        let dbg_payload = format!("{payload:?}");
        assert!(!dbg_payload.contains("p@$$w0rd"));
        assert!(!dbg_payload.contains("中文🔐"));
        let sync_req = taskflow_proto::SyncWorkspaceResourcesRequest {
            workspace_id: "WS-SPEC".into(),
            work_dir: None,
            epoch: 1,
            instance_token: "inst-1".into(),
            payload: payload.clone(),
        };
        let dbg_req = format!("{sync_req:?}");
        assert!(!dbg_req.contains("p@$$w0rd"));
        assert!(!dbg_req.contains("spec_key_body_12345"));

        let mat = materialize_runtime_resources(tmp, &payload).unwrap();
        assert_eq!(
            mat.env_vars.get("TF_CRED_SPEC_USER").map(String::as_str),
            Some(special_user)
        );
        assert_eq!(
            mat.env_vars.get("TF_CRED_SPEC_PASS").map(String::as_str),
            Some(special_pw)
        );
        assert_eq!(
            mat.env_vars.get("TF_CRED_SPEC_TOK").map(String::as_str),
            Some(special_tok)
        );
        assert_eq!(
            mat.env_vars.get("TF_CRED_SPEC_KV").map(String::as_str),
            Some(special_kv)
        );

        let full_out = format!("pw={special_pw} tok={special_tok} pp={special_pp} kv={special_kv}");
        let redacted = mat.redactor.redact_str(&full_out);
        assert!(!redacted.contains(special_pw));
        assert!(!redacted.contains(special_tok));
        assert!(!redacted.contains(special_pp));
        assert!(!redacted.contains(special_kv));
        assert!(redacted.contains("[REDACTED:spec_pw]"));
        assert!(redacted.contains("[REDACTED:spec_tok]"));
        assert!(redacted.contains("[REDACTED:spec_kv]"));

        // PTY ONLCR CRLF-translated multiline KV_SECRET and standalone lines must also be redacted.
        let kv_crlf = special_kv.replace('\n', "\r\n");
        let redacted_crlf = mat.redactor.redact_str(&format!("LEAK_KV={kv_crlf}"));
        assert_eq!(redacted_crlf, "LEAK_KV=[REDACTED:spec_kv]");
        let redacted_lines = mat
            .redactor
            .redact_str("a= line1 \"'\\$` b=line2\t<tag> & 中文🔐 ");
        assert!(!redacted_lines.contains("line1"));
        assert!(!redacted_lines.contains("line2"));
        assert!(redacted_lines.contains("[REDACTED:spec_kv]"));

        // Streaming redaction splits right inside a multi-byte UTF-8 secret without leaking.
        let mut stream = RedactorStreamState::default();
        let line = format!("start {special_pw} end");
        let split_at = line.find("中文").unwrap() + 3;
        let part1 = stream.push_chunk(&mat.redactor, &line[..split_at]);
        let part2 = stream.push_chunk(&mat.redactor, &line[split_at..]);
        let tail = stream.flush(&mat.redactor);
        let combined = format!("{part1}{part2}{tail}");
        assert_eq!(combined, "start [REDACTED:spec_pw] end");
    }

    #[test]
    fn guard_cache_json_survives_materialize_and_cleanup_and_ignores_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path();
        let rt_dir = tmp.join(RUNTIME_DIR_REL);
        std::fs::create_dir_all(&rt_dir).unwrap();
        let cache_path = rt_dir.join("guard_cache.json");
        let cache_bytes = br#"[{"rule_id":"rust-fmt","exit_code":0}]"#;
        std::fs::write(&cache_path, cache_bytes).unwrap();

        let payload = taskflow_proto::ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-CACHE".into(),
            bundle_digest: Some("sha256:cache-keep".into()),
            resources_manifest: json!({ "schema_version": "2.2", "workspace_id": "WS-CACHE" }),
            ssh_config: String::new(),
            ssh_keys: vec![],
            env_vars: BTreeMap::new(),
            managed_env_keys: vec![],
            redaction_secrets: vec![],
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        materialize_runtime_resources(tmp, &payload).unwrap();
        assert_eq!(std::fs::read(&cache_path).unwrap(), cache_bytes);

        wipe_runtime_resources_preserving_profiles(tmp);
        assert_eq!(std::fs::read(&cache_path).unwrap(), cache_bytes);

        #[cfg(unix)]
        {
            let outside = tmp.join("secret_outside.json");
            std::fs::write(&outside, b"outside-secret").unwrap();
            let _ = std::fs::remove_file(&cache_path);
            std::os::unix::fs::symlink(&outside, &cache_path).unwrap();
            materialize_runtime_resources(tmp, &payload).unwrap();
            assert!(!cache_path.exists());
            assert_eq!(std::fs::read(&outside).unwrap(), b"outside-secret");
        }
    }

    #[test]
    fn wipe_runtime_resources_preserving_guard_cache_keeps_valid_cache_and_scrubs_secrets_and_unsafe_cache()
     {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path();
        let rt_dir = tmp.join(RUNTIME_DIR_REL);
        std::fs::create_dir_all(rt_dir.join("ssh")).unwrap();
        std::fs::create_dir_all(rt_dir.join("profiles")).unwrap();
        std::fs::create_dir_all(rt_dir.join("shared")).unwrap();
        std::fs::create_dir_all(tmp.join(RUNTIME_STAGING_DIR_REL)).unwrap();
        std::fs::create_dir_all(tmp.join(RUNTIME_OLD_DIR_REL)).unwrap();

        let cache_path = rt_dir.join("guard_cache.json");
        let cache_bytes = br#"[{"rule_id":"rust-fmt","exit_code":0}]"#;
        std::fs::write(&cache_path, cache_bytes).unwrap();
        std::fs::write(rt_dir.join("ssh/id.key"), b"secret-key").unwrap();
        std::fs::write(rt_dir.join("resources.manifest.json"), b"{\"k\":\"v\"}").unwrap();
        std::fs::write(rt_dir.join("profiles/a.md"), b"profile").unwrap();
        std::fs::write(rt_dir.join("shared/b.md"), b"shared").unwrap();
        std::fs::write(tmp.join(RUNTIME_STAGING_DIR_REL).join("x"), b"stg").unwrap();
        std::fs::write(tmp.join(RUNTIME_OLD_DIR_REL).join("y"), b"old").unwrap();

        wipe_runtime_resources_preserving_guard_cache(tmp);
        assert_eq!(std::fs::read(&cache_path).unwrap(), cache_bytes);
        assert!(!rt_dir.join("ssh").exists());
        assert!(!rt_dir.join("resources.manifest.json").exists());
        assert!(!rt_dir.join("profiles").exists());
        assert!(!rt_dir.join("shared").exists());
        assert!(!tmp.join(RUNTIME_STAGING_DIR_REL).exists());
        assert!(!tmp.join(RUNTIME_OLD_DIR_REL).exists());

        let payload = taskflow_proto::ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-CACHE-REC".into(),
            bundle_digest: Some("sha256:cache-rec".into()),
            resources_manifest: json!({ "schema_version": "2.2", "workspace_id": "WS-CACHE-REC" }),
            ssh_config: String::new(),
            ssh_keys: vec![],
            env_vars: BTreeMap::new(),
            managed_env_keys: vec![],
            redaction_secrets: vec![],
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        materialize_runtime_resources(tmp, &payload).unwrap();
        assert_eq!(std::fs::read(&cache_path).unwrap(), cache_bytes);

        // Oversized (>4 MiB) guard_cache.json must be scrubbed by both preserving wipe helpers.
        let oversized = vec![b'a'; (MAX_GUARD_CACHE_FILE_BYTES as usize) + 1];
        std::fs::write(&cache_path, &oversized).unwrap();
        wipe_runtime_resources_preserving_profiles(tmp);
        assert!(std::fs::symlink_metadata(&cache_path).is_err());

        std::fs::create_dir_all(&rt_dir).unwrap();
        std::fs::write(&cache_path, &oversized).unwrap();
        wipe_runtime_resources_preserving_guard_cache(tmp);
        assert!(std::fs::symlink_metadata(&cache_path).is_err());

        // Symlink guard_cache.json must be removed without touching the target by both helpers.
        #[cfg(unix)]
        {
            let outside = tmp.join("outside_target.json");
            std::fs::write(&outside, b"keep-me").unwrap();
            std::fs::create_dir_all(&rt_dir).unwrap();
            std::os::unix::fs::symlink(&outside, &cache_path).unwrap();
            wipe_runtime_resources_preserving_profiles(tmp);
            assert!(std::fs::symlink_metadata(&cache_path).is_err());
            assert_eq!(std::fs::read(&outside).unwrap(), b"keep-me");

            std::fs::create_dir_all(&rt_dir).unwrap();
            std::os::unix::fs::symlink(&outside, &cache_path).unwrap();
            wipe_runtime_resources_preserving_guard_cache(tmp);
            assert!(std::fs::symlink_metadata(&cache_path).is_err());
            assert_eq!(std::fs::read(&outside).unwrap(), b"keep-me");
        }
    }
}
