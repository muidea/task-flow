use crate::messages::{WorkspaceGcMsg, WorkspacePrefetchMsg, reply_result};
use chrono::Utc;
use globset::{Glob, GlobSet, GlobSetBuilder};
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::{Read, Seek, SeekFrom},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use taskflow_proto::{
    ActivateWorkspaceRequest, ActiveExecutionContext, CommitReason, GcWorkspaceResponse,
    MigrationMode, PrefetchWorkspaceRequest, PrefetchWorkspaceResponse, TaskFlowError,
    TaskFlowResult, WorkspaceContextFile, WorkspaceFileContentResponse, WorkspaceFileEntry,
    WorkspaceFileSource, WorkspaceRetentionPolicy, build_content_disposition_attachment,
    classify_workspace_file_zone, decode_bounded_utf8_preview, detect_is_binary, guess_mime_type,
    normalize_and_validate_work_dir, normalize_and_validate_workspace_file_path,
    resolve_preview_mode_and_limit,
    topics::{AGENT_WORKSPACE_GC, AGENT_WORKSPACE_PREFETCH},
};
use tokio::{process::Command, sync::Mutex};

#[derive(Debug, Clone, Deserialize)]
pub struct GitWorkspaceConfig {
    #[serde(default = "default_workspace_root")]
    pub workspace_root: String,
    #[serde(default)]
    pub scratch_root: Option<String>,
    #[serde(default = "default_git_user_name")]
    pub git_user_name: String,
    #[serde(default = "default_git_user_email")]
    pub git_user_email: String,
}

fn default_workspace_root() -> String {
    "/var/lib/taskflow/workspaces".to_string()
}
fn default_git_user_name() -> String {
    "TaskFlow Agent".to_string()
}
fn default_git_user_email() -> String {
    "taskflow-agent@localhost".to_string()
}

impl Default for GitWorkspaceConfig {
    fn default() -> Self {
        Self {
            workspace_root: default_workspace_root(),
            scratch_root: None,
            git_user_name: default_git_user_name(),
            git_user_email: default_git_user_email(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CheckoutWorkspaceOutput {
    pub workspace_dir: PathBuf,
    pub git_branch: String,
    pub checked_out_sha: String,
    pub context_digest_sha256: String,
    pub context_file: WorkspaceContextFile,
}

#[derive(Debug, Clone)]
pub struct CheckpointPushOutput {
    pub git_branch: String,
    pub git_commit_sha: String,
    pub context_digest_sha256: String,
    pub context_file: WorkspaceContextFile,
    pub purged_ephemeral_count: u64,
    pub workspace_stats: Value,
}

#[derive(Debug, Clone, Default)]
pub struct SanitizeStats {
    pub purged_ephemeral_count: u64,
    pub retained_files_hashes: BTreeMap<String, String>,
    pub retained_total_bytes: u64,
}

pub struct WorkspaceSanitizer;

impl WorkspaceSanitizer {
    pub fn enforce(dir: &Path, policy: &WorkspaceRetentionPolicy) -> TaskFlowResult<SanitizeStats> {
        let (allow_set, deny_set, max_file_size, total_max_bytes, max_file_count) = match policy {
            WorkspaceRetentionPolicy::ContextOnly => (None, GlobSet::empty(), None, None, None),
            WorkspaceRetentionPolicy::GoalDeclaredFiles {
                allow_globs,
                deny_globs,
                max_file_size_bytes,
                total_max_bytes,
                max_file_count,
            } => {
                let allow = build_glob_set(allow_globs)?;
                let deny = build_glob_set(deny_globs)?;
                (
                    Some(allow),
                    deny,
                    *max_file_size_bytes,
                    *total_max_bytes,
                    *max_file_count,
                )
            }
        };

        let mut stats = SanitizeStats::default();
        let mut retained_count: u32 = 0;

        Self::scan_and_purge(
            dir,
            dir,
            allow_set.as_ref(),
            &deny_set,
            max_file_size,
            total_max_bytes,
            max_file_count,
            &mut retained_count,
            &mut stats,
        )?;

        Ok(stats)
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_and_purge(
        root: &Path,
        curr: &Path,
        allow_set: Option<&GlobSet>,
        deny_set: &GlobSet,
        max_file_size: Option<u64>,
        total_max_bytes: Option<u64>,
        max_file_count: Option<u32>,
        retained_count: &mut u32,
        stats: &mut SanitizeStats,
    ) -> TaskFlowResult<()> {
        let entries = fs::read_dir(curr)
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("read dir {:?}: {e}", curr)))?;

        for entry in entries {
            let entry = entry.map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)
                .map_err(|e| TaskFlowError::GitSyncFailed(format!("stat {:?}: {e}", path)))?;

            let rel = path
                .strip_prefix(root)
                .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?
                .to_string_lossy()
                .replace('\\', "/");

            if rel == ".git" || rel.starts_with(".git/") {
                continue;
            }

            // Never permit symlinks inside Workspace (security boundary against host leakage).
            if meta.file_type().is_symlink() {
                remove_symlink_or_entry(&path)?;
                stats.purged_ephemeral_count += 1;
                continue;
            }

            if meta.is_dir() {
                Self::scan_and_purge(
                    root,
                    &path,
                    allow_set,
                    deny_set,
                    max_file_size,
                    total_max_bytes,
                    max_file_count,
                    retained_count,
                    stats,
                )?;
                if rel != ".taskflow"
                    && !rel.starts_with(".taskflow/")
                    && rel != "tmp"
                    && !rel.starts_with("tmp/")
                    && rel != "artifacts"
                    && fs::read_dir(&path).is_ok_and(|mut it| it.next().is_none())
                {
                    let _ = fs::remove_dir(&path);
                }
                continue;
            }

            if rel == ".gitignore" || is_allowed_taskflow_file(&rel) {
                continue;
            }
            if rel.starts_with("tmp/") {
                // Agent-local persistent temporary files: kept untouched on disk, never synced to Git.
                continue;
            }
            if rel.starts_with(".taskflow/") {
                // Unknown stray file under .taskflow/ gets purged.
                let _ = fs::remove_file(&path);
                stats.purged_ephemeral_count += 1;
                continue;
            }

            let is_default_artifact = rel.starts_with("artifacts/");
            let keep = if deny_set.is_match(&rel) {
                false
            } else if is_default_artifact {
                true
            } else {
                allow_set.is_some_and(|allow| allow.is_match(&rel))
            };
            if !keep {
                fs::remove_file(&path).map_err(|e| {
                    TaskFlowError::GitSyncFailed(format!("purge ephemeral file '{rel}': {e}"))
                })?;
                stats.purged_ephemeral_count += 1;
                continue;
            }

            let size = meta.len();
            if let Some(limit) = max_file_size {
                if size > limit {
                    return Err(TaskFlowError::InsufficientDisk(format!(
                        "retained file '{rel}' ({size} bytes) exceeds max_file_size_bytes ({limit})"
                    )));
                }
            }
            *retained_count += 1;
            if let Some(max_cnt) = max_file_count {
                if *retained_count > max_cnt {
                    return Err(TaskFlowError::InsufficientDisk(format!(
                        "retained file count exceeds max_file_count ({max_cnt})"
                    )));
                }
            }
            stats.retained_total_bytes = stats.retained_total_bytes.saturating_add(size);
            if let Some(max_tot) = total_max_bytes {
                if stats.retained_total_bytes > max_tot {
                    return Err(TaskFlowError::InsufficientDisk(format!(
                        "retained total bytes ({}) exceeds total_max_bytes ({max_tot})",
                        stats.retained_total_bytes
                    )));
                }
            }

            let bytes = fs::read(&path)
                .map_err(|e| TaskFlowError::GitSyncFailed(format!("read retained '{rel}': {e}")))?;
            stats.retained_files_hashes.insert(rel, sha256_hex(&bytes));
        }

        Ok(())
    }
}

fn is_allowed_taskflow_file(rel: &str) -> bool {
    rel == ".taskflow/context.json"
        || rel == ".taskflow/runtime_state.json"
        || rel == ".taskflow/runtime_epoch"
        || (rel.starts_with(".taskflow/outcomes/") && rel.ends_with(".json"))
        || (rel.starts_with(".taskflow/sessions/")
            && (rel.ends_with(".json") || rel.ends_with(".jsonl")))
}

fn normalize_path_for_prefix_cmp(p: &Path) -> PathBuf {
    let raw = p.to_string_lossy();
    let stripped = if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{rest}")
    } else if let Some(rest) = raw.strip_prefix(r"\\?\") {
        rest.to_string()
    } else {
        raw.into_owned()
    };
    #[cfg(windows)]
    {
        PathBuf::from(stripped.to_ascii_lowercase())
    }
    #[cfg(not(windows))]
    {
        PathBuf::from(stripped)
    }
}

fn strip_contained_prefix(target: &Path, root: &Path) -> Option<String> {
    if let Ok(rel) = target.strip_prefix(root) {
        return Some(rel.to_string_lossy().replace('\\', "/"));
    }
    let norm_target = normalize_path_for_prefix_cmp(target);
    let norm_root = normalize_path_for_prefix_cmp(root);
    if let Ok(norm_rel) = norm_target.strip_prefix(&norm_root) {
        let comp_count = norm_root.components().count();
        let rel_from_orig: PathBuf = target.components().skip(comp_count).collect();
        let _ = norm_rel;
        return Some(rel_from_orig.to_string_lossy().replace('\\', "/"));
    }
    None
}

/// Validates and resolves an arbitrary (relative or absolute-within-workspace) file path inside
/// `ws_dir`, blocking `.git`, path traversal, and any existing symlink segments.
pub fn resolve_workspace_path_contained(
    ws_dir: &Path,
    raw_path: &str,
) -> TaskFlowResult<(String, PathBuf)> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "workspace file path cannot be empty".into(),
        ));
    }
    let canon_root = fs::canonicalize(ws_dir).map_err(|e| {
        TaskFlowError::NotFound(format!("workspace dir {:?} unavailable: {e}", ws_dir))
    })?;
    let p = Path::new(trimmed);
    let rel_str = if p.is_absolute() {
        if let Some(rel) =
            strip_contained_prefix(p, &canon_root).or_else(|| strip_contained_prefix(p, ws_dir))
        {
            rel
        } else {
            // Walk up ancestors so absolute paths to not-yet-created files still resolve safely.
            let mut tail_parts: Vec<std::ffi::OsString> = Vec::new();
            let mut cursor = Some(p);
            let mut matched_rel: Option<String> = None;
            while let Some(cur) = cursor {
                if fs::symlink_metadata(cur).is_ok() {
                    if let Ok(canon_anc) = fs::canonicalize(cur) {
                        if let Some(anc_rel) = strip_contained_prefix(&canon_anc, &canon_root) {
                            let mut combined = if anc_rel.is_empty() {
                                PathBuf::new()
                            } else {
                                PathBuf::from(anc_rel)
                            };
                            for part in tail_parts.iter().rev() {
                                combined.push(part);
                            }
                            matched_rel = Some(combined.to_string_lossy().replace('\\', "/"));
                        }
                    }
                    break;
                }
                if let Some(name) = cur.file_name() {
                    tail_parts.push(name.to_os_string());
                } else {
                    break;
                }
                cursor = cur.parent();
            }
            matched_rel.ok_or_else(|| {
                TaskFlowError::InvalidRequest(format!(
                    "absolute path '{trimmed}' escapes workspace root"
                ))
            })?
        }
    } else {
        trimmed.to_string()
    };

    let clean = normalize_and_validate_workspace_file_path(&rel_str)
        .map_err(TaskFlowError::InvalidRequest)?;
    let mut candidate = canon_root.clone();
    for seg in clean.split('/') {
        candidate.push(seg);
        if let Ok(meta) = fs::symlink_metadata(&candidate) {
            if meta.file_type().is_symlink() {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "symlink access is not permitted: '{clean}'"
                )));
            }
        }
    }
    Ok((clean, candidate))
}

fn remove_symlink_or_entry(path: &Path) -> TaskFlowResult<()> {
    if fs::remove_file(path).is_err() {
        fs::remove_dir_all(path)
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("remove symlink {:?}: {e}", path)))?;
    }
    Ok(())
}

fn build_glob_set(patterns: &[String]) -> TaskFlowResult<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for raw in patterns {
        let p = raw.trim();
        if p.is_empty()
            || p.starts_with('/')
            || p.starts_with('\\')
            || p.contains("..")
            || p.chars().nth(1) == Some(':')
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "unsafe or empty retention glob '{raw}'"
            )));
        }
        let glob = Glob::new(p).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid retention glob '{raw}': {e}"))
        })?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|e| TaskFlowError::InvalidRequest(format!("compile globset failed: {e}")))
}

/// Deterministic cross-OS SHA-256 digest over `.taskflow/` authoritative files + retained goal files.
/// Excludes `.git/`, `.taskflow/runtime_state.json`, and `.taskflow/runtime_epoch`.
pub fn compute_context_digest(dir: &Path) -> TaskFlowResult<String> {
    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    collect_digest_files(dir, dir, &mut entries)?;
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let mut hasher = Sha256::new();
    for (rel, path) in entries {
        let bytes = fs::read(&path)
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("hash file '{rel}': {e}")))?;
        hasher.update(rel.as_bytes());
        hasher.update([0u8]);
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update([0u8]);
        hasher.update(&bytes);
    }
    Ok(hex_encode_bytes(&hasher.finalize()))
}

fn collect_digest_files(
    root: &Path,
    curr: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> TaskFlowResult<()> {
    let rd = fs::read_dir(curr)
        .map_err(|e| TaskFlowError::GitSyncFailed(format!("read dir {:?}: {e}", curr)))?;
    for entry in rd {
        let entry = entry.map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("stat {:?}: {e}", path)))?;
        if meta.file_type().is_symlink() {
            continue;
        }
        let rel = path
            .strip_prefix(root)
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?
            .to_string_lossy()
            .replace('\\', "/");
        if rel == ".git"
            || rel.starts_with(".git/")
            || rel == ".taskflow/runtime_state.json"
            || rel == ".taskflow/runtime_epoch"
            || rel == "tmp"
            || rel.starts_with("tmp/")
        {
            continue;
        }
        if meta.is_dir() {
            collect_digest_files(root, &path, out)?;
        } else {
            out.push((rel, path));
        }
    }
    Ok(())
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex_encode_bytes(&Sha256::digest(bytes))
}

fn hex_encode_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

pub struct GitWorkspaceService {
    workspace_root: PathBuf,
    scratch_root: PathBuf,
    git_user_name: String,
    git_user_email: String,
    workspace_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

fn normalize_workspace_path(path: PathBuf) -> PathBuf {
    #[cfg(windows)]
    {
        let s = path.to_string_lossy();
        if let Some(stripped) = s.strip_prefix(r"\\?\") {
            return PathBuf::from(stripped);
        }
    }
    path
}

impl GitWorkspaceService {
    pub fn new(cfg: &GitWorkspaceConfig) -> Self {
        let raw_root = PathBuf::from(&cfg.workspace_root);
        let workspace_root = normalize_workspace_path(if raw_root.is_absolute() {
            raw_root
        } else if let Ok(abs) = std::fs::canonicalize(&raw_root) {
            abs
        } else if let Ok(cwd) = std::env::current_dir() {
            cwd.join(&raw_root)
        } else {
            raw_root
        });
        let scratch_root = match cfg.scratch_root.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(s) => {
                let p = PathBuf::from(s);
                if p.is_absolute() {
                    normalize_workspace_path(p)
                } else {
                    workspace_root.join(p)
                }
            }
            None => workspace_root.join(".scratch"),
        };
        Self {
            workspace_root,
            scratch_root,
            git_user_name: cfg.git_user_name.clone(),
            git_user_email: cfg.git_user_email.clone(),
            workspace_locks: Mutex::new(HashMap::new()),
        }
    }

    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    pub fn scratch_root(&self) -> &Path {
        &self.scratch_root
    }

    pub fn workspace_dir(&self, workspace_id: &str, work_dir: Option<&str>) -> PathBuf {
        let candidate = work_dir.map(str::trim).filter(|s| !s.is_empty());
        let rel = match candidate {
            Some(raw) => {
                normalize_and_validate_work_dir(raw).unwrap_or_else(|_| workspace_id.to_string())
            }
            None => workspace_id.to_string(),
        };
        let mut out = self.workspace_root.join("workspaces");
        for seg in rel.split('/') {
            out.push(seg);
        }
        out
    }

    pub fn active_dir(&self, workspace_id: &str) -> PathBuf {
        self.workspace_dir(workspace_id, None)
    }

    pub fn cache_dir(&self, workspace_id: &str) -> PathBuf {
        self.workspace_root.join(".cache").join(workspace_id)
    }

    pub fn scratch_attempt_dir(&self, workspace_id: &str, item_id: &str, attempt: u32) -> PathBuf {
        self.scratch_root
            .join("runs")
            .join(workspace_id)
            .join(item_id)
            .join(format!("attempt-{attempt}"))
    }

    async fn lock_for_workspace(&self, workspace_id: &str) -> Arc<Mutex<()>> {
        let mut map = self.workspace_locks.lock().await;
        map.entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn git_auth_env(git_repo_url: &str, token: Option<&str>) -> Vec<(&'static str, String)> {
        let mut envs = Vec::new();
        let is_loopback = git_repo_url.contains("://127.0.0.1")
            || git_repo_url.contains("://localhost")
            || git_repo_url.contains("://[::1]");
        if let Some(tok) = token {
            if !tok.is_empty()
                && (git_repo_url.starts_with("http://") || git_repo_url.starts_with("https://"))
            {
                envs.push(("GIT_CONFIG_COUNT", "1".to_string()));
                envs.push(("GIT_CONFIG_KEY_0", "http.extraheader".to_string()));
                envs.push(("GIT_CONFIG_VALUE_0", format!("Authorization: Bearer {tok}")));
                envs.push(("NO_PROXY", "*".to_string()));
                envs.push(("no_proxy", "*".to_string()));
                return envs;
            }
        }
        if is_loopback {
            envs.push(("NO_PROXY", "*".to_string()));
            envs.push(("no_proxy", "*".to_string()));
        }
        envs
    }

    async fn run_git(
        &self,
        cwd: &Path,
        extra_env: &[(&str, String)],
        args: &[&str],
    ) -> TaskFlowResult<String> {
        let mut cmd = Command::new("git");
        cmd.current_dir(cwd)
            .stdin(std::process::Stdio::null())
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "")
            .env("GCM_INTERACTIVE", "never");
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        for a in args {
            cmd.arg(a);
        }
        let out = cmd.output().await.map_err(|e| {
            TaskFlowError::GitSyncFailed(format!("failed spawning git {:?}: {e}", args))
        })?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
            return Err(TaskFlowError::GitSyncFailed(format!(
                "git {:?} failed ({}): {} {}",
                args, out.status, stderr, stdout
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    pub async fn prefetch(
        &self,
        req: &PrefetchWorkspaceRequest,
    ) -> TaskFlowResult<PrefetchWorkspaceResponse> {
        let started = Instant::now();
        let lock = self.lock_for_workspace(&req.workspace_id).await;
        let _guard = lock.lock().await;

        let cache = self.cache_dir(&req.workspace_id);
        tokio::fs::create_dir_all(&cache)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("create cache dir failed: {e}")))?;
        if !cache.join("HEAD").exists() {
            self.run_git(&cache, &[], &["init", "--bare"]).await?;
        }
        let _ = self
            .run_git(&cache, &[], &["remote", "remove", "origin"])
            .await;
        self.run_git(&cache, &[], &["remote", "add", "origin", &req.git_repo_url])
            .await?;

        let auth = Self::git_auth_env(&req.git_repo_url, req.scoped_git_token.as_deref());
        let refspec = format!(
            "refs/heads/{}:refs/heads/{}",
            req.source_branch, req.source_branch
        );
        if self
            .run_git(
                &cache,
                &auth,
                &["fetch", "--filter=blob:none", "origin", &refspec],
            )
            .await
            .is_err()
        {
            self.run_git(&cache, &auth, &["fetch", "origin", &refspec])
                .await?;
        }
        let sha = self
            .run_git(&cache, &[], &["rev-parse", &req.target_sha])
            .await
            .unwrap_or_else(|_| req.target_sha.clone());

        Ok(PrefetchWorkspaceResponse {
            workspace_id: req.workspace_id.clone(),
            fetched_sha: sha,
            duration_ms: started.elapsed().as_millis() as u64,
        })
    }

    pub async fn activate_workspace(
        &self,
        req: &ActivateWorkspaceRequest,
    ) -> TaskFlowResult<CheckoutWorkspaceOutput> {
        let lock = self.lock_for_workspace(&req.workspace_id).await;
        let _guard = lock.lock().await;

        let dir = self.workspace_dir(&req.workspace_id, req.runtime_spec.work_dir.as_deref());
        // Clean previous epoch leftovers on this fixed path before fresh checkout.
        if dir.exists() {
            tokio::fs::remove_dir_all(&dir).await.map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("clean fixed active dir failed: {e}"))
            })?;
        }
        tokio::fs::create_dir_all(&dir)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("create active dir failed: {e}")))?;

        let repo_url = &req.runtime_spec.git_repo_url;
        let auth = Self::git_auth_env(repo_url, req.scoped_git_token.as_deref());
        let dir_str = dir.to_string_lossy().to_string();
        let cache = self.cache_dir(&req.workspace_id);

        if cache.join("HEAD").exists() && req.mode != MigrationMode::ColdTakeover {
            let cache_str = cache.to_string_lossy().to_string();
            let _ = self
                .run_git(
                    self.workspace_root(),
                    &auth,
                    &[
                        "clone",
                        "-c",
                        "core.autocrlf=false",
                        "--reference-if-able",
                        &cache_str,
                        repo_url,
                        &dir_str,
                    ],
                )
                .await;
        }
        if !dir.join(".git").exists() {
            let parent = dir.parent().unwrap_or(&self.workspace_root);
            self.run_git(
                parent,
                &auth,
                &["clone", "-c", "core.autocrlf=false", repo_url, &dir_str],
            )
            .await?;
        }

        // Enforce deterministic line endings across Windows & Linux/WSL.
        self.run_git(&dir, &[], &["config", "core.autocrlf", "false"])
            .await?;
        self.run_git(&dir, &[], &["config", "core.quotepath", "false"])
            .await?;
        self.run_git(&dir, &[], &["config", "user.name", &self.git_user_name])
            .await?;
        self.run_git(&dir, &[], &["config", "user.email", &self.git_user_email])
            .await?;

        let branch = format!("ws/{}/epoch-{}", req.workspace_id, req.new_epoch);
        let has_sealed_commit = req.checkout_sha.as_deref().is_some_and(|s| !s.is_empty());

        if has_sealed_commit {
            let sha = req.checkout_sha.as_deref().unwrap();
            let _ = self
                .run_git(
                    &dir,
                    &auth,
                    &["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"],
                )
                .await;
            if let Some(ref src_branch) = req.source_branch {
                let refspec = format!("refs/heads/{src_branch}:refs/remotes/origin/{src_branch}");
                let _ = self
                    .run_git(&dir, &auth, &["fetch", "origin", &refspec])
                    .await;
            }
            self.run_git(&dir, &[], &["checkout", "-B", &branch, sha])
                .await?;
        } else {
            let base_ref = &req.runtime_spec.git_base_ref;
            let origin_ref = format!("origin/{base_ref}");
            if self
                .run_git(&dir, &[], &["checkout", "-B", &branch, &origin_ref])
                .await
                .is_err()
                && self
                    .run_git(&dir, &[], &["checkout", "-B", &branch, base_ref])
                    .await
                    .is_err()
            {
                // Empty initial repository: ensure orphan branch with initial `.taskflow/context.json`.
                self.run_git(&dir, &[], &["checkout", "--orphan", &branch])
                    .await?;
            }
        }

        Self::write_local_epoch_marker(&dir, req.new_epoch).await?;

        let has_head = self
            .run_git(&dir, &[], &["rev-parse", "HEAD"])
            .await
            .is_ok();
        if !has_head {
            Self::ensure_workspace_layout(&dir).await?;
            let init_ctx = WorkspaceContextFile {
                schema_version: "2.0".to_string(),
                workspace_id: req.workspace_id.clone(),
                epoch: req.new_epoch,
                context_revision: 0,
                common_goal: req.runtime_spec.common_goal.clone(),
                retention_policy: req.runtime_spec.retention_policy.clone(),
                shared_facts: json!({}),
                completed_task_refs: req.runtime_spec.completed_task_refs.clone(),
                active_execution: None,
                retained_files_hashes: BTreeMap::new(),
                updated_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            };
            Self::write_context_file_atomic(&dir, &init_ctx).await?;
            self.run_git(&dir, &[], &["add", "-A"]).await?;
            self.run_git(
                &dir,
                &[],
                &[
                    "commit",
                    "-m",
                    &format!("init workspace {}", req.workspace_id),
                ],
            )
            .await?;
            let refspec = format!("HEAD:refs/heads/{branch}");
            let _ = self
                .run_git(&dir, &auth, &["push", "origin", &refspec])
                .await;
        }

        let checked_out_sha = self.run_git(&dir, &[], &["rev-parse", "HEAD"]).await?;
        if let Some(expected_sha) = req.checkout_sha.as_deref().filter(|s| !s.is_empty()) {
            if checked_out_sha != expected_sha {
                return Err(TaskFlowError::DigestMismatch(format!(
                    "HEAD commit mismatch: expected {expected_sha}, got {checked_out_sha}"
                )));
            }
        }

        let context_file =
            Self::read_context_file(&dir)
                .await
                .unwrap_or_else(|_| WorkspaceContextFile {
                    schema_version: "2.0".to_string(),
                    workspace_id: req.workspace_id.clone(),
                    epoch: req.new_epoch,
                    context_revision: 0,
                    common_goal: req.runtime_spec.common_goal.clone(),
                    retention_policy: req.runtime_spec.retention_policy.clone(),
                    shared_facts: json!({}),
                    completed_task_refs: req.runtime_spec.completed_task_refs.clone(),
                    active_execution: None,
                    retained_files_hashes: BTreeMap::new(),
                    updated_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                });

        if let Some(expected_rev) = req.expected_context_revision {
            if expected_rev > 0 && context_file.context_revision != expected_rev {
                return Err(TaskFlowError::DigestMismatch(format!(
                    "context_revision mismatch: expected {expected_rev}, got {}",
                    context_file.context_revision
                )));
            }
        }

        let computed_digest = compute_context_digest(&dir)?;
        if let Some(expected_digest) = req
            .expected_context_digest
            .as_deref()
            .filter(|s| !s.is_empty())
        {
            if computed_digest != expected_digest {
                return Err(TaskFlowError::DigestMismatch(format!(
                    "context_digest_sha256 mismatch: expected {expected_digest}, got {computed_digest}"
                )));
            }
        }

        if has_head {
            // Upgrade workspace layout (e.g. `tmp/` dir and `.gitignore` entry) only after verifying
            // the committed tree digest so legacy commits remain compatible during reactivation.
            Self::ensure_workspace_layout(&dir).await?;
        }

        Ok(CheckoutWorkspaceOutput {
            workspace_dir: dir,
            git_branch: branch,
            checked_out_sha,
            context_digest_sha256: computed_digest,
            context_file,
        })
    }

    pub async fn ensure_workspace_layout(dir: &Path) -> TaskFlowResult<()> {
        tokio::fs::create_dir_all(dir.join(".taskflow").join("outcomes"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        tokio::fs::create_dir_all(dir.join("tmp"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        tokio::fs::create_dir_all(dir.join("artifacts"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;

        let gitignore_path = dir.join(".gitignore");
        let required_lines = [
            ".taskflow/runtime_state.json",
            ".taskflow/runtime_epoch",
            "tmp/",
        ];
        let mut existing = tokio::fs::read_to_string(&gitignore_path)
            .await
            .unwrap_or_default();
        let mut changed = false;
        for line in required_lines {
            if !existing.lines().any(|l| l.trim() == line) {
                if !existing.is_empty() && !existing.ends_with('\n') {
                    existing.push('\n');
                }
                existing.push_str(line);
                existing.push('\n');
                changed = true;
            }
        }
        if changed || !gitignore_path.exists() {
            tokio::fs::write(&gitignore_path, existing)
                .await
                .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        }
        Ok(())
    }

    pub async fn write_local_epoch_marker(dir: &Path, epoch: i64) -> TaskFlowResult<()> {
        tokio::fs::create_dir_all(dir.join(".taskflow"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        tokio::fs::write(dir.join(".taskflow/runtime_epoch"), epoch.to_string())
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))
    }

    pub async fn read_local_epoch_marker(dir: &Path) -> Option<i64> {
        tokio::fs::read_to_string(dir.join(".taskflow/runtime_epoch"))
            .await
            .ok()
            .and_then(|s| s.trim().parse::<i64>().ok())
    }

    pub async fn read_head_sha(&self, dir: &Path) -> Option<String> {
        self.run_git(dir, &[], &["rev-parse", "HEAD"])
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    pub async fn is_working_tree_clean(&self, dir: &Path) -> bool {
        self.run_git(dir, &[], &["status", "--porcelain"])
            .await
            .map(|s| s.trim().is_empty())
            .unwrap_or(false)
    }

    pub async fn read_context_file(dir: &Path) -> TaskFlowResult<WorkspaceContextFile> {
        let path = dir.join(".taskflow/context.json");
        let content = tokio::fs::read_to_string(&path).await.map_err(|e| {
            TaskFlowError::NotFound(format!("context.json not found at {:?}: {e}", path))
        })?;
        serde_json::from_str(&content).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid .taskflow/context.json: {e}"))
        })
    }

    pub async fn write_context_file_atomic(
        dir: &Path,
        ctx: &WorkspaceContextFile,
    ) -> TaskFlowResult<()> {
        tokio::fs::create_dir_all(dir.join(".taskflow"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        let final_path = dir.join(".taskflow/context.json");
        let tmp_path = dir.join(".taskflow/context.json.tmp");
        let bytes =
            serde_json::to_vec_pretty(ctx).map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        tokio::fs::write(&tmp_path, &bytes)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        tokio::fs::rename(&tmp_path, &final_path)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        Ok(())
    }

    pub async fn write_task_outcome_atomic(
        dir: &Path,
        task_id: &str,
        outcome_doc: &Value,
    ) -> TaskFlowResult<String> {
        tokio::fs::create_dir_all(dir.join(".taskflow").join("outcomes"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        let rel = format!(".taskflow/outcomes/{task_id}.json");
        let final_path = dir.join(&rel);
        let tmp_path = dir.join(format!(".taskflow/outcomes/{task_id}.json.tmp"));
        let bytes = serde_json::to_vec_pretty(outcome_doc)
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        tokio::fs::write(&tmp_path, &bytes)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        tokio::fs::rename(&tmp_path, &final_path)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        Ok(rel)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn checkpoint_push(
        &self,
        workspace_id: &str,
        workspace_dir: &Path,
        epoch: i64,
        context_revision: i64,
        common_goal: &str,
        retention_policy: &WorkspaceRetentionPolicy,
        shared_facts_patch: Option<&Value>,
        completed_task_refs_patch: Option<(&str, &str)>,
        active_execution: Option<ActiveExecutionContext>,
        reason: CommitReason,
        git_repo_url: &str,
        scoped_git_token: Option<&str>,
    ) -> TaskFlowResult<CheckpointPushOutput> {
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;

        let dir = workspace_dir.to_path_buf();
        Self::ensure_workspace_layout(&dir).await?;

        // 1) Sanitize workspace first (symlink purge + retention whitelist + quota check).
        let sanitize_stats = WorkspaceSanitizer::enforce(&dir, retention_policy)?;

        // 2) Merge authoritative `.taskflow/context.json`.
        let mut ctx_file = match Self::read_context_file(&dir).await {
            Ok(existing) => existing,
            Err(_) => WorkspaceContextFile {
                schema_version: "2.0".to_string(),
                workspace_id: workspace_id.to_string(),
                epoch,
                context_revision,
                common_goal: common_goal.to_string(),
                retention_policy: retention_policy.clone(),
                shared_facts: json!({}),
                completed_task_refs: BTreeMap::new(),
                active_execution: None,
                retained_files_hashes: BTreeMap::new(),
                updated_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            },
        };

        ctx_file.epoch = epoch;
        ctx_file.context_revision = context_revision;
        ctx_file.common_goal = common_goal.to_string();
        ctx_file.retention_policy = retention_policy.clone();
        ctx_file.retained_files_hashes = sanitize_stats.retained_files_hashes.clone();
        ctx_file.active_execution = active_execution;
        ctx_file.updated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();

        if let Some(patch) = shared_facts_patch {
            merge_json_objects(&mut ctx_file.shared_facts, patch);
        }
        if let Some((task_id, rel_outcome)) = completed_task_refs_patch {
            ctx_file
                .completed_task_refs
                .insert(task_id.to_string(), rel_outcome.to_string());
        }

        Self::write_context_file_atomic(&dir, &ctx_file).await?;

        // 3) Compute deterministic cross-OS digest.
        let context_digest_sha256 = compute_context_digest(&dir)?;

        // 4) Stage, commit, verify clean working tree, and push.
        self.run_git(&dir, &[], &["add", "-A"]).await?;
        let dirty = self.run_git(&dir, &[], &["status", "--porcelain"]).await?;
        if !dirty.trim().is_empty() {
            let msg = format!(
                "checkpoint({}): ws={} epoch={} rev={}",
                reason.as_str(),
                workspace_id,
                epoch,
                context_revision
            );
            self.run_git(&dir, &[], &["commit", "-m", &msg]).await?;
        }
        let after_dirty = self.run_git(&dir, &[], &["status", "--porcelain"]).await?;
        if !after_dirty.trim().is_empty() {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "dirty files remained after commit in {workspace_id}: {after_dirty}"
            )));
        }

        let sha = self.run_git(&dir, &[], &["rev-parse", "HEAD"]).await?;
        let branch = format!("ws/{workspace_id}/epoch-{epoch}");
        let refspec = format!("HEAD:refs/heads/{branch}");
        let auth = Self::git_auth_env(git_repo_url, scoped_git_token);
        self.run_git(&dir, &auth, &["push", "origin", &refspec])
            .await?;

        let workspace_stats = json!({
            "retained_file_count": sanitize_stats.retained_files_hashes.len(),
            "retained_total_bytes": sanitize_stats.retained_total_bytes,
            "purged_ephemeral_count": sanitize_stats.purged_ephemeral_count,
        });

        Ok(CheckpointPushOutput {
            git_branch: branch,
            git_commit_sha: sha,
            context_digest_sha256,
            context_file: ctx_file,
            purged_ephemeral_count: sanitize_stats.purged_ephemeral_count,
            workspace_stats,
        })
    }

    pub async fn gc_workspace(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        expected_epoch: i64,
    ) -> TaskFlowResult<GcWorkspaceResponse> {
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;

        let primary = self.workspace_dir(workspace_id, work_dir);
        let legacy = self.workspace_root.join("active").join(workspace_id);
        let mut dirs = vec![primary.clone()];
        if legacy != primary {
            dirs.push(legacy);
        }

        for dir in &dirs {
            if dir.exists() {
                if let Some(local_epoch) = Self::read_local_epoch_marker(dir).await {
                    if local_epoch > expected_epoch {
                        return Ok(GcWorkspaceResponse {
                            scheduled: false,
                            workspace_id: workspace_id.to_string(),
                            expected_epoch,
                            skipped_newer_epoch: true,
                        });
                    }
                }
            }
        }
        for dir in &dirs {
            if dir.exists() {
                tokio::fs::remove_dir_all(dir).await.map_err(|e| {
                    TaskFlowError::Internal(format!("gc remove {:?} failed: {e}", dir))
                })?;
            }
        }
        let cache = self.cache_dir(workspace_id);
        if cache.exists() {
            let _ = tokio::fs::remove_dir_all(&cache).await;
        }
        Ok(GcWorkspaceResponse {
            scheduled: true,
            workspace_id: workspace_id.to_string(),
            expected_epoch,
            skipped_newer_epoch: false,
        })
    }

    pub fn resolve_existing_workspace_dir(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
    ) -> TaskFlowResult<PathBuf> {
        let primary = self.workspace_dir(workspace_id, work_dir);
        if primary.is_dir() {
            return Ok(primary);
        }
        let legacy = self.workspace_root.join("active").join(workspace_id);
        if legacy.is_dir() {
            return Ok(legacy);
        }
        Err(TaskFlowError::NotFound(format!(
            "workspace directory for '{workspace_id}' does not exist on node"
        )))
    }

    fn resolve_safe_file_path(
        &self,
        ws_dir: &Path,
        rel_path: &str,
    ) -> TaskFlowResult<(String, PathBuf)> {
        let clean = normalize_and_validate_workspace_file_path(rel_path)
            .map_err(TaskFlowError::InvalidRequest)?;
        let canon_root = fs::canonicalize(ws_dir).map_err(|e| {
            TaskFlowError::NotFound(format!("workspace dir {:?} unavailable: {e}", ws_dir))
        })?;
        let mut candidate = ws_dir.to_path_buf();
        for seg in clean.split('/') {
            candidate.push(seg);
            let meta = fs::symlink_metadata(&candidate).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    TaskFlowError::NotFound(format!("file '{clean}' not found"))
                } else {
                    TaskFlowError::Internal(format!("stat '{clean}' failed: {e}"))
                }
            })?;
            if meta.file_type().is_symlink() {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "symlink access is not permitted: '{clean}'"
                )));
            }
        }
        let final_meta = fs::symlink_metadata(&candidate)
            .map_err(|e| TaskFlowError::NotFound(format!("file '{clean}' not found: {e}")))?;
        if final_meta.is_dir() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "path '{clean}' is a directory"
            )));
        }
        let canon_file = fs::canonicalize(&candidate)
            .map_err(|e| TaskFlowError::NotFound(format!("canonicalize '{clean}' failed: {e}")))?;
        if !canon_file.starts_with(&canon_root) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "path '{clean}' escapes workspace root"
            )));
        }
        Ok((clean, canon_file))
    }

    pub fn list_workspace_files_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        include_hidden: bool,
    ) -> TaskFlowResult<(PathBuf, Vec<WorkspaceFileEntry>, bool)> {
        const MAX_TREE_ENTRIES: usize = 5000;
        let ws_dir = self.resolve_existing_workspace_dir(workspace_id, work_dir)?;
        let mut entries = Vec::new();
        let mut truncated = false;
        let mut stack: Vec<(PathBuf, String)> = vec![(ws_dir.clone(), String::new())];

        while let Some((dir_path, rel_prefix)) = stack.pop() {
            let mut dir_items = Vec::new();
            let rd = fs::read_dir(&dir_path).map_err(|e| {
                TaskFlowError::Internal(format!("read_dir {:?} failed: {e}", dir_path))
            })?;
            for item in rd.flatten() {
                let Ok(ft) = item.file_type() else {
                    continue;
                };
                if ft.is_symlink() {
                    continue;
                }
                let name = item.file_name().to_string_lossy().to_string();
                if name.eq_ignore_ascii_case(".git") {
                    continue;
                }
                let rel_path = if rel_prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{rel_prefix}/{name}")
                };
                let (zone, hidden) = classify_workspace_file_zone(&rel_path);
                if hidden && !include_hidden {
                    continue;
                }
                dir_items.push((name, rel_path, item.path(), ft.is_dir(), zone, hidden));
            }
            dir_items.sort_by(|a, b| b.3.cmp(&a.3).then_with(|| a.0.cmp(&b.0)));

            let mut subdirs_to_push = Vec::new();
            for (name, rel_path, full_path, is_dir, zone, hidden) in dir_items {
                if entries.len() >= MAX_TREE_ENTRIES {
                    truncated = true;
                    break;
                }
                let meta = fs::symlink_metadata(&full_path).ok();
                let size_bytes = if is_dir {
                    0
                } else {
                    meta.as_ref().map(|m| m.len()).unwrap_or(0)
                };
                let mtime = meta.as_ref().and_then(|m| m.modified().ok()).map(|t| {
                    chrono::DateTime::<Utc>::from(t)
                        .format("%Y-%m-%d %H:%M:%S UTC")
                        .to_string()
                });
                entries.push(WorkspaceFileEntry {
                    name,
                    path: rel_path.clone(),
                    is_dir,
                    zone,
                    size_bytes,
                    mtime,
                    hidden,
                });
                if is_dir {
                    subdirs_to_push.push((full_path, rel_path));
                }
            }
            if truncated {
                break;
            }
            for sub in subdirs_to_push.into_iter().rev() {
                stack.push(sub);
            }
        }

        Ok((normalize_workspace_path(ws_dir), entries, truncated))
    }

    pub fn read_workspace_file_preview_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        rel_path: &str,
        mode: Option<&str>,
        max_bytes: Option<u64>,
    ) -> TaskFlowResult<WorkspaceFileContentResponse> {
        const MAX_BINARY_HASH_BYTES: u64 = 32 * 1024 * 1024;
        const MAX_TEXT_HASH_BYTES: u64 = 1024 * 1024;
        let ws_dir = self.resolve_existing_workspace_dir(workspace_id, work_dir)?;
        let (clean_rel, safe_path) = self.resolve_safe_file_path(&ws_dir, rel_path)?;
        let mut file = fs::File::open(&safe_path)
            .map_err(|e| TaskFlowError::Internal(format!("open '{clean_rel}' failed: {e}")))?;
        let meta = file
            .metadata()
            .map_err(|e| TaskFlowError::Internal(format!("metadata '{clean_rel}' failed: {e}")))?;
        let size_bytes = meta.len();
        let mtime = meta.modified().ok().map(|t| {
            chrono::DateTime::<Utc>::from(t)
                .format("%Y-%m-%d %H:%M:%S UTC")
                .to_string()
        });
        let (zone, _) = classify_workspace_file_zone(&clean_rel);
        let mime_type = guess_mime_type(&clean_rel).to_string();
        let (norm_mode, limit) = resolve_preview_mode_and_limit(mode, max_bytes);

        // Read bounded 8 KB head sample tolerating concurrent truncation by an active process.
        let mut sniff_buf = Vec::with_capacity((size_bytes as usize).min(8192));
        file.by_ref()
            .take(8192)
            .read_to_end(&mut sniff_buf)
            .map_err(|e| TaskFlowError::Internal(format!("sniff '{clean_rel}' failed: {e}")))?;

        let is_binary = detect_is_binary(&clean_rel, &sniff_buf);
        let hash_limit = if is_binary {
            MAX_BINARY_HASH_BYTES
        } else {
            MAX_TEXT_HASH_BYTES
        };
        let sha256 = if size_bytes <= hash_limit {
            file.seek(SeekFrom::Start(0)).map_err(|e| {
                TaskFlowError::Internal(format!("seek hash '{clean_rel}' failed: {e}"))
            })?;
            let mut hasher = Sha256::new();
            let mut hbuf = [0u8; 64 * 1024];
            let mut hashed_total = 0u64;
            loop {
                let n = file.read(&mut hbuf).map_err(|e| {
                    TaskFlowError::Internal(format!("hash read '{clean_rel}' failed: {e}"))
                })?;
                if n == 0 {
                    break;
                }
                hashed_total += n as u64;
                if hashed_total > hash_limit {
                    break;
                }
                hasher.update(&hbuf[..n]);
            }
            (hashed_total <= hash_limit).then(|| hex_encode_bytes(&hasher.finalize()))
        } else {
            None
        };

        if is_binary {
            return Ok(WorkspaceFileContentResponse {
                workspace_id: workspace_id.to_string(),
                path: clean_rel,
                zone,
                source: WorkspaceFileSource::AgentLive,
                size_bytes,
                mtime,
                mime_type,
                is_binary: true,
                sha256,
                mode: norm_mode.to_string(),
                truncated: false,
                preview_bytes: 0,
                content: None,
            });
        }

        let is_tail = norm_mode == "tail";
        let truncated = size_bytes > limit as u64;
        let start_offset = if is_tail && truncated {
            size_bytes - limit as u64
        } else {
            0
        };
        file.seek(SeekFrom::Start(start_offset)).map_err(|e| {
            TaskFlowError::Internal(format!("seek preview '{clean_rel}' failed: {e}"))
        })?;
        let mut preview_buf = Vec::with_capacity((size_bytes.min(limit as u64)) as usize);
        file.by_ref()
            .take(limit as u64)
            .read_to_end(&mut preview_buf)
            .map_err(|e| {
                TaskFlowError::Internal(format!("read preview '{clean_rel}' failed: {e}"))
            })?;
        let preview_bytes = preview_buf.len();
        let text =
            decode_bounded_utf8_preview(&preview_buf, is_tail && truncated, !is_tail && truncated);

        Ok(WorkspaceFileContentResponse {
            workspace_id: workspace_id.to_string(),
            path: clean_rel,
            zone,
            source: WorkspaceFileSource::AgentLive,
            size_bytes,
            mtime,
            mime_type,
            is_binary: false,
            sha256,
            mode: norm_mode.to_string(),
            truncated,
            preview_bytes,
            content: Some(text),
        })
    }

    pub fn open_workspace_file_for_download_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        rel_path: &str,
    ) -> TaskFlowResult<(PathBuf, String, String)> {
        let ws_dir = self.resolve_existing_workspace_dir(workspace_id, work_dir)?;
        let (clean_rel, safe_path) = self.resolve_safe_file_path(&ws_dir, rel_path)?;
        let content_disposition = build_content_disposition_attachment(&clean_rel);
        let mime_type = guess_mime_type(&clean_rel).to_string();
        Ok((safe_path, content_disposition, mime_type))
    }
}

fn merge_json_objects(target: &mut Value, patch: &Value) {
    match (target, patch) {
        (Value::Object(t), Value::Object(p)) => {
            for (k, v) in p {
                merge_json_objects(t.entry(k.clone()).or_insert(Value::Null), v);
            }
        }
        (t, p) => {
            if !p.is_null() {
                *t = p.clone();
            }
        }
    }
}

pub fn git_workspace_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::initiator("git-workspace"));
    desc.execution = ExecutionPolicy::Dynamic {
        max_lanes: NonZeroUsize::new(128).expect("non-zero"),
        idle_timeout: Duration::from_secs(300),
    };
    desc.failure = FailurePolicy::Restart {
        max_attempts: 3,
        backoff: Duration::from_secs(1),
    };
    desc
}

pub struct GitWorkspaceFactory;

impl InitiatorFactory for GitWorkspaceFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        git_workspace_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let cfg: GitWorkspaceConfig = serde_json::from_value(config.clone()).map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid git-workspace config: {e}"))
        })?;
        if cfg.workspace_root.trim().is_empty() {
            return Err(FrameworkError::InvalidConfig(
                "workspace_root cannot be empty".into(),
            ));
        }
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        let cfg = if config.is_null() {
            GitWorkspaceConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid git-workspace config: {e}"))
            })?
        };
        Ok(Box::new(GitWorkspaceInitiator {
            config: cfg,
            service: None,
            tasks: None,
        }))
    }
}

pub struct GitWorkspaceInitiator {
    config: GitWorkspaceConfig,
    service: Option<Arc<GitWorkspaceService>>,
    tasks: Option<TaskScheduler>,
}

#[async_trait]
impl Lifecycle for GitWorkspaceInitiator {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let svc = GitWorkspaceService::new(&self.config);
        tokio::fs::create_dir_all(svc.workspace_root())
            .await
            .map_err(|e| {
                FrameworkError::InvalidConfig(format!("failed creating workspace_root: {e}"))
            })?;
        tokio::fs::create_dir_all(svc.workspace_root().join("workspaces"))
            .await
            .map_err(|e| {
                FrameworkError::InvalidConfig(format!("failed creating workspaces dir: {e}"))
            })?;
        tokio::fs::create_dir_all(svc.scratch_root())
            .await
            .map_err(|e| {
                FrameworkError::InvalidConfig(format!("failed creating scratch_root: {e}"))
            })?;
        self.service = Some(Arc::new(svc));
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.service.take();
        self.tasks.take();
        Ok(())
    }
}

#[async_trait]
impl Initiator for GitWorkspaceInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        git_workspace_descriptor()
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let svc = self.service.as_ref().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("git-workspace service not initialized".into())
        })?;
        publisher.publish("git-workspace", svc.clone())
    }

    fn event_endpoint(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let svc = self.service.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("git-workspace service not initialized".into())
        })?;
        let tasks = self
            .tasks
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable("scheduler missing".into()))?;
        let target = ComponentRef::initiator("git-workspace");
        Ok(Some(HandlerRegistration::Dynamic {
            max_lanes: NonZeroUsize::new(128).expect("non-zero"),
            idle_timeout: Duration::from_secs(300),
            factory: Box::new(move |_lane| {
                Ok(Box::new(GitWorkspaceHandler {
                    service: svc.clone(),
                    tasks: tasks.clone(),
                }) as Box<dyn SerialHandler>)
            }),
            subscriptions: vec![
                SubscriptionSpec::new(1100, target.clone(), AGENT_WORKSPACE_PREFETCH),
                SubscriptionSpec::new(1101, target, AGENT_WORKSPACE_GC),
            ],
        }))
    }
}

struct GitWorkspaceHandler {
    service: Arc<GitWorkspaceService>,
    tasks: TaskScheduler,
}

#[async_trait]
impl SerialHandler for GitWorkspaceHandler {
    async fn handle(
        &mut self,
        _ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        match message.topic.as_str() {
            AGENT_WORKSPACE_PREFETCH => {
                let msg = message.payload::<WorkspacePrefetchMsg>()?;
                let res = self.service.prefetch(&msg.0).await;
                reply_result(res)
            }
            AGENT_WORKSPACE_GC => {
                let msg = message.payload::<WorkspaceGcMsg>()?;
                let svc = self.service.clone();
                let workspace_id = msg.0.workspace_id.clone();
                let work_dir = msg.0.work_dir.clone();
                let expected_epoch = msg.0.expected_epoch;
                let delay = Duration::from_secs(msg.0.retain_secs);
                if delay.is_zero() {
                    let res = svc
                        .gc_workspace(&workspace_id, work_dir.as_deref(), expected_epoch)
                        .await;
                    reply_result(res)
                } else {
                    let _ = self.tasks.delay(
                        delay,
                        Arc::new(move |_cancel| {
                            let svc = svc.clone();
                            let workspace_id = workspace_id.clone();
                            let work_dir = work_dir.clone();
                            Box::pin(async move {
                                let _ = svc
                                    .gc_workspace(
                                        &workspace_id,
                                        work_dir.as_deref(),
                                        expected_epoch,
                                    )
                                    .await;
                                Ok(())
                            })
                        }),
                    );
                    reply_result(Ok(GcWorkspaceResponse {
                        scheduled: true,
                        workspace_id: msg.0.workspace_id.clone(),
                        expected_epoch,
                        skipped_newer_epoch: false,
                    }))
                }
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}
